package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode

internal const val ZEROCLAW_CHECKPOINT_FORMAT = "zeroclaw-0.9.0-snapshot-v1"
private const val MAX_ZEROCLAW_HISTORY = 256
private const val ZEROCLAW_STATS = "demo__conversation_stats"
private val zeroClawCallId = Regex("[A-Za-z0-9_:-]{1,128}")
private val zeroClawCarrierReader = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)

internal fun validateZeroClawCheckpoint(state: JsonNode) {
    val version = state.path("version")
    val history = state.path("history")
    val trim = state.path("history_has_trim_breadcrumb")
    requireZeroClaw(state.zeroClawFields("format", "version", "history", "history_has_trim_breadcrumb") &&
        version.isIntegralNumber && version.canConvertToInt() && version.intValue() == 2 &&
        trim.isBoolean && !trim.booleanValue() && history.isArray && !history.isEmpty)
    if (history.size() > MAX_ZEROCLAW_HISTORY) throw HttpFailure(413, "ZeroClaw checkpoint contains too many frames")

    val outstanding = mutableMapOf<String, Int>()
    val seen = mutableSetOf<String>()
    var awaitingAssistant = false
    for (frame in history) {
        val content = frame.path("content").textValue()
        requireZeroClaw(frame.zeroClawFields("role", "content") && content != null)
        val text = checkNotNull(content)
        when (frame.path("role").textValue()) {
            "user" -> {
                requireZeroClaw(!awaitingAssistant)
                awaitingAssistant = true
            }
            "assistant" -> {
                requireZeroClaw(awaitingAssistant && outstanding.isEmpty())
                val carrier = zeroClawAssistantCarrier(text)
                if (carrier == null) {
                    requireZeroClaw(text.isNotBlank())
                    awaitingAssistant = false
                } else {
                    val calls = carrier.path("tool_calls")
                    val body = carrier.path("content")
                    requireZeroClaw(carrier.zeroClawFields("content", "tool_calls") && (body.isNull || body.isTextual) &&
                        calls.isArray && !calls.isEmpty)
                    for (call in calls) {
                        val (id, window) = zeroClawStatsCall(call)
                        requireZeroClaw(seen.add(id))
                        outstanding[id] = window
                    }
                }
            }
            "tool" -> {
                val carrier = parseZeroClawObject(text)
                val id = carrier.path("tool_call_id").textValue()
                val attachments = carrier.path("attachments")
                requireZeroClaw((carrier.zeroClawFields("tool_call_id", "content") ||
                    (carrier.zeroClawFields("tool_call_id", "content", "attachments") &&
                        attachments.isArray && attachments.isEmpty)) && id != null)
                val window = outstanding.remove(id)
                val encoded = carrier.path("content").textValue()
                requireZeroClaw(window != null && encoded != null && encoded.length in 1..256)
                val result = parseZeroClawObject(checkNotNull(encoded))
                requireZeroClaw(result.zeroClawFields("turns", "userMessages", "assistantMessages") &&
                    result.path("turns").zeroClawCounter(max = checkNotNull(window)) &&
                    result.path("userMessages").zeroClawCounter(max = 20) &&
                    result.path("assistantMessages").zeroClawCounter(max = 20))
            }
            else -> requireZeroClaw(false)
        }
    }
    requireZeroClaw(!awaitingAssistant && outstanding.isEmpty())
}

private fun zeroClawAssistantCarrier(text: String): JsonNode? {
    if (!text.trimStart().startsWith('{')) return null
    val parsed = try {
        conversationEventReader.readTree(text)
    } catch (_: JsonProcessingException) {
        val relaxed = try {
            zeroClawCarrierReader.readTree(text)
        } catch (_: JsonProcessingException) {
            null
        }
        // Rust's generic JSON parser accepts duplicate keys. A rejected carrier must not pass as reply text.
        requireZeroClaw(relaxed?.has("tool_calls") != true)
        return null
    }
    return parsed.takeIf { it.has("tool_calls") }
}

private fun zeroClawStatsCall(call: JsonNode): Pair<String, Int> {
    val id = call.path("id").textValue()
    val encoded = call.path("arguments").textValue()
    requireZeroClaw(call.zeroClawFields("id", "name", "arguments") && id?.let(zeroClawCallId::matches) == true &&
        call.path("name").textValue() == ZEROCLAW_STATS && encoded != null && encoded.length in 1..128)
    val args = parseZeroClawObject(checkNotNull(encoded))
    val window = args.path("last_n")
    requireZeroClaw(args.isEmpty || (args.zeroClawFields("last_n") &&
        window.isIntegralNumber && window.canConvertToInt() && window.intValue() in 1..20))
    return checkNotNull(id) to if (window.isMissingNode) 20 else window.intValue()
}

private fun JsonNode.zeroClawCounter(max: Int): Boolean =
    isIntegralNumber && canConvertToInt() && intValue() in 0..max

private fun parseZeroClawObject(text: String): JsonNode {
    val node: JsonNode? = try {
        conversationEventReader.readTree(text)
    } catch (_: JsonProcessingException) {
        null
    }
    requireZeroClaw(node?.isObject == true)
    return checkNotNull(node)
}

private fun JsonNode.zeroClawFields(vararg fields: String): Boolean =
    isObject && fieldNames().asSequence().toSet() == fields.toSet()

private fun requireZeroClaw(condition: Boolean) {
    require(condition) { "Invalid ZeroClaw checkpoint snapshot" }
}

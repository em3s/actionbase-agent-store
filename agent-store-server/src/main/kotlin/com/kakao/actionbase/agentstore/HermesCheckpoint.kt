package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.JsonNode

internal const val HERMES_CHECKPOINT_FORMAT = "hermes-1.0.0-snapshot-v1"
private const val MAX_HERMES_MESSAGES = 256
private const val STATS = "conversation_stats"

private val hermesSessionId = Regex("[0-9]{8}_[0-9]{6}_[0-9a-f]{6}")
private val hermesCallId = Regex("[A-Za-z0-9_:-]{1,128}")
private val hermesAssistantFields = arrayOf("role", "content", "finish_reason", "timestamp")

internal fun validateHermesCheckpoint(state: JsonNode) {
    val messages = state.path("messages")
    requireHermes(state.exactFields("format", "sessionId", "messages") &&
        state.path("sessionId").textValue()?.let(hermesSessionId::matches) == true &&
        messages.isArray && !messages.isEmpty)
    if (messages.size() > MAX_HERMES_MESSAGES) throw HttpFailure(413, "Hermes checkpoint contains too many messages")

    val outstanding = mutableSetOf<String>()
    var awaitingAssistant = false
    for (message in messages) {
        val timestamp = message.path("timestamp")
        requireHermes(timestamp.isNumber && timestamp.doubleValue().isFinite() && timestamp.doubleValue() >= 0)
        val content = message.path("content")
        when (message.path("role").textValue()) {
            "user" -> {
                requireHermes(!awaitingAssistant && message.exactFields("role", "content", "timestamp") && content.isTextual)
                awaitingAssistant = true
            }
            "assistant" -> {
                requireHermes(awaitingAssistant && outstanding.isEmpty())
                if (message.path("finish_reason").textValue() == "tool_calls") {
                    val calls = message.path("tool_calls")
                    requireHermes(message.exactFields(*hermesAssistantFields, "tool_calls") &&
                        content.isTextual && calls.isArray && !calls.isEmpty)
                    for (call in calls) requireHermes(outstanding.add(hermesStatsCall(call)))
                } else {
                    requireHermes(message.exactFields(*hermesAssistantFields) &&
                        message.path("finish_reason").textValue() == "stop" &&
                        content.textValue()?.isNotBlank() == true)
                    awaitingAssistant = false
                }
            }
            "tool" -> requireHermes(message.exactFields("role", "name", "tool_name", "content", "tool_call_id", "timestamp") &&
                message.path("name").textValue() == STATS && message.path("tool_name").textValue() == STATS &&
                content.isTextual && outstanding.remove(message.path("tool_call_id").textValue()))
            else -> requireHermes(false)
        }
    }
    requireHermes(!awaitingAssistant && outstanding.isEmpty())
}

private fun hermesStatsCall(call: JsonNode): String {
    val id = call.path("id").textValue()
    val function = call.path("function")
    val encoded = function.path("arguments").textValue()
    requireHermes(call.exactFields("id", "type", "function") && id?.let(hermesCallId::matches) == true &&
        call.path("type").textValue() == "function" && function.exactFields("name", "arguments") &&
        function.path("name").textValue() == STATS && encoded != null && encoded.isNotBlank() && encoded.length <= 128)
    val args = try {
        conversationEventReader.readTree(checkNotNull(encoded))
    } catch (_: JsonProcessingException) {
        throw IllegalArgumentException("Invalid Hermes tool arguments")
    }
    val window = args.path("last_n")
    requireHermes(args.isObject && (args.isEmpty ||
        (args.exactFields("last_n") && window.isIntegralNumber && window.canConvertToInt() && window.intValue() in 1..20)))
    return checkNotNull(id)
}

private fun JsonNode.exactFields(vararg fields: String): Boolean =
    isObject && fieldNames().asSequence().toSet() == fields.toSet()

private fun requireHermes(condition: Boolean) {
    require(condition) { "Invalid Hermes checkpoint snapshot" }
}

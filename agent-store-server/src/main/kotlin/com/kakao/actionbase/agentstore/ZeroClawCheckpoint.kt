package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import java.nio.charset.StandardCharsets.UTF_8
import java.time.DateTimeException
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.OffsetDateTime
import java.time.temporal.ChronoUnit

internal const val ZEROCLAW_CHECKPOINT_FORMAT = "zeroclaw-0.9.0-snapshot-v1"
internal const val ZEROCLAW_MEMORY_CHECKPOINT_FORMAT = "zeroclaw-0.9.0-memory-snapshot-v1"
internal const val ZEROCLAW_CALENDAR_CHECKPOINT_FORMAT = "zeroclaw-0.9.0-calendar-snapshot-v1"
internal const val ZEROCLAW_CALENDAR_APPROVAL_CHECKPOINT_FORMAT = "zeroclaw-0.9.0-calendar-approval-snapshot-v1"
private const val MAX_ZEROCLAW_HISTORY = 256
private const val ZEROCLAW_STATS = "demo__conversation_stats"
private const val ZEROCLAW_MEMORY_GET = "agent_store__memory_get"
private const val ZEROCLAW_CALENDAR_LIST = "app__calendar_list"
private const val ZEROCLAW_CALENDAR_PROPOSE = "app__calendar_propose"
private val zeroClawCallId = Regex("[A-Za-z0-9_:-]{1,128}")
private val calendarApprovalId = Regex("[0-9a-f]{32}")
private val zeroClawMedia = Regex("\\[(?:IMAGE|FILE|VIDEO|AUDIO):", RegexOption.IGNORE_CASE)
private val calendarDate = Regex("[0-9]{4}-[0-9]{2}-[0-9]{2}")
private val calendarTimestamp = Regex(
    "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}" +
        "(?:\\.[0-9]{1,9})?(?:Z|[+-](?:(?:0[0-9]|1[0-7]):[0-5][0-9]|18:00))",
)
private val zeroClawCarrierReader = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)

internal fun validateZeroClawCheckpoint(state: JsonNode, format: String) {
    val allowCalendarProposal = format == ZEROCLAW_CALENDAR_APPROVAL_CHECKPOINT_FORMAT
    val allowCalendar = format == ZEROCLAW_CALENDAR_CHECKPOINT_FORMAT || allowCalendarProposal
    val allowMemory = format == ZEROCLAW_MEMORY_CHECKPOINT_FORMAT || allowCalendar
    val version = state.path("version")
    val history = state.path("history")
    val trim = state.path("history_has_trim_breadcrumb")
    requireZeroClaw(state.zeroClawFields("format", "version", "history", "history_has_trim_breadcrumb") &&
        state.path("format").textValue() == format &&
        version.isIntegralNumber && version.canConvertToInt() && version.intValue() == 2 &&
        trim.isBoolean && !trim.booleanValue() && history.isArray && !history.isEmpty)
    if (history.size() > MAX_ZEROCLAW_HISTORY) throw HttpFailure(413, "ZeroClaw checkpoint contains too many frames")

    val outstanding = mutableMapOf<String, ZeroClawTool>()
    val seen = mutableSetOf<String>()
    var awaitingAssistant = false
    var called = false
    for (frame in history) {
        val content = frame.path("content").textValue()
        requireZeroClaw(frame.zeroClawFields("role", "content") && content != null)
        val text = checkNotNull(content)
        if (allowMemory) requireZeroClaw(UTF_8.newEncoder().canEncode(text))
        when (frame.path("role").textValue()) {
            "user" -> {
                requireZeroClaw(!awaitingAssistant)
                if (allowMemory) requireZeroClaw(text.isNotBlank() && !zeroClawMedia.containsMatchIn(text))
                awaitingAssistant = true
                called = false
            }
            "assistant" -> {
                requireZeroClaw(awaitingAssistant && outstanding.isEmpty())
                val carrier = zeroClawAssistantCarrier(text)
                if (carrier == null) {
                    requireZeroClaw(text.isNotBlank())
                    if (allowMemory) requireZeroClaw(!zeroClawMedia.containsMatchIn(text))
                    awaitingAssistant = false
                } else {
                    val calls = carrier.path("tool_calls")
                    val body = carrier.path("content")
                    requireZeroClaw(carrier.zeroClawFields("content", "tool_calls") && (body.isNull || body.isTextual) &&
                        calls.isArray && !calls.isEmpty)
                    if (allowMemory) {
                        requireZeroClaw(!called && calls.size() == 1 &&
                            (body.isNull || (!zeroClawMedia.containsMatchIn(body.textValue()) &&
                                UTF_8.newEncoder().canEncode(body.textValue()))))
                    }
                    called = true
                    for (call in calls) {
                        val (id, tool) = zeroClawToolCall(call, allowMemory, allowCalendar, allowCalendarProposal)
                        requireZeroClaw(seen.add(id))
                        outstanding[id] = tool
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
                val tool = outstanding.remove(id)
                val encoded = carrier.path("content").textValue()
                requireZeroClaw(tool != null && encoded != null)
                checkNotNull(tool).validate(checkNotNull(encoded))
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

private sealed interface ZeroClawTool {
    fun validate(text: String)

    data class Stats(val window: Int) : ZeroClawTool {
        override fun validate(text: String) {
            requireZeroClaw(text.length in 1..256)
            val result = parseZeroClawObject(text)
            requireZeroClaw(result.zeroClawFields("turns", "userMessages", "assistantMessages") &&
                result.path("turns").zeroClawCounter(max = window) &&
                result.path("userMessages").zeroClawCounter(max = 20) &&
                result.path("assistantMessages").zeroClawCounter(max = 20))
        }
    }

    data class Memory(val key: String) : ZeroClawTool {
        override fun validate(text: String) {
            val result = parseZeroClawObject(text)
            requireZeroClaw(result.path("key").textValue() == key)
            if (result.zeroClawFields("key", "missing")) {
                val missing = result.path("missing")
                requireZeroClaw(missing.isBoolean && missing.booleanValue())
            } else {
                requireZeroClaw(result.zeroClawFields("key", "content", "category") &&
                    result.path("content").isBoundedZeroClawText(16 * 1024) &&
                    result.path("category").isBoundedZeroClawText(256))
            }
        }
    }

    data object Calendar : ZeroClawTool {
        override fun validate(text: String) {
            val result = parseZeroClawObject(text)
            val events = result.path("events")
            requireZeroClaw(result.zeroClawFields("events") && events.isArray && events.size() <= 20)
            for (event in events) {
                requireZeroClaw(event.zeroClawFields("title", "start", "end") &&
                    event.path("title").isBoundedZeroClawText(256))
                val start = event.path("start").textValue()
                val end = event.path("end").textValue()
                requireZeroClaw(start != null && end != null)
                val left = checkNotNull(start)
                val right = checkNotNull(end)
                if (calendarDate.matches(left)) {
                    requireZeroClaw(parseCalendarDate(left) <= parseCalendarDate(right))
                } else {
                    requireZeroClaw(parseCalendarTimestamp(left) <= parseCalendarTimestamp(right))
                }
            }
        }
    }

    data object CalendarProposal : ZeroClawTool {
        override fun validate(text: String) {
            requireZeroClaw(UTF_8.newEncoder().canEncode(text) && text.toByteArray(UTF_8).size <= 512)
            val result = parseZeroClawObject(text)
            requireZeroClaw(result.zeroClawFields("status", "approvalId") &&
                result.path("status").textValue() == "approval_required" &&
                result.path("approvalId").textValue()?.let(calendarApprovalId::matches) == true)
        }
    }
}

private fun parseCalendarDate(text: String): LocalDate {
    requireZeroClaw(calendarDate.matches(text) && !text.startsWith("0000"))
    return try {
        LocalDate.parse(text)
    } catch (_: DateTimeException) {
        throw IllegalArgumentException("Invalid ZeroClaw checkpoint snapshot")
    }
}

private fun parseCalendarTimestamp(text: String): Instant {
    requireZeroClaw(calendarTimestamp.matches(text) && !text.startsWith("0000"))
    return try {
        OffsetDateTime.parse(text).toInstant()
    } catch (_: DateTimeException) {
        throw IllegalArgumentException("Invalid ZeroClaw checkpoint snapshot")
    }
}

private fun zeroClawToolCall(
    call: JsonNode, allowMemory: Boolean, allowCalendar: Boolean, allowCalendarProposal: Boolean,
): Pair<String, ZeroClawTool> {
    val id = call.path("id").textValue()
    val encoded = call.path("arguments").textValue()
    requireZeroClaw(call.zeroClawFields("id", "name", "arguments") && id?.let(zeroClawCallId::matches) == true &&
        encoded != null)
    val raw = checkNotNull(encoded)
    val name = call.path("name").textValue()
    if (allowCalendarProposal && name == ZEROCLAW_CALENDAR_PROPOSE) {
        requireZeroClaw(call.path("arguments").isBoundedZeroClawText(2048))
        val args = parseZeroClawObject(raw)
        val title = args.path("title")
        val start = args.path("start").textValue()
        val end = args.path("end").textValue()
        requireZeroClaw(args.zeroClawFields("title", "start", "end") && title.isBoundedZeroClawText(256) &&
            title.textValue().any { !it.isWhitespace() && it != '\u0085' } && start != null && end != null)
        val elapsed = Duration.between(parseCalendarTimestamp(checkNotNull(start)),
            parseCalendarTimestamp(checkNotNull(end)))
        requireZeroClaw(!elapsed.isZero && !elapsed.isNegative && elapsed <= Duration.ofDays(1))
        return checkNotNull(id) to ZeroClawTool.CalendarProposal
    }
    if (allowCalendar && name == ZEROCLAW_CALENDAR_LIST) {
        requireZeroClaw(call.path("arguments").isBoundedZeroClawText(256))
        val args = parseZeroClawObject(raw)
        val start = args.path("date_from").textValue()
        val end = args.path("date_to").textValue()
        requireZeroClaw(args.zeroClawFields("date_from", "date_to") && start != null && end != null)
        requireZeroClaw(ChronoUnit.DAYS.between(parseCalendarDate(checkNotNull(start)), parseCalendarDate(checkNotNull(end))) in 0..30)
        return checkNotNull(id) to ZeroClawTool.Calendar
    }
    if (allowMemory && name == ZEROCLAW_MEMORY_GET) {
        requireZeroClaw(call.path("arguments").isBoundedZeroClawText(2048))
        val args = parseZeroClawObject(raw)
        val key = args.path("key")
        requireZeroClaw(args.zeroClawFields("key") && key.isBoundedZeroClawText(256))
        val value = key.textValue()
        requireZeroClaw(value.isNotEmpty() && !value.startsWith("p|"))
        return checkNotNull(id) to ZeroClawTool.Memory(value)
    }
    requireZeroClaw(name == ZEROCLAW_STATS && raw.length in 1..128)
    val args = parseZeroClawObject(raw)
    val window = args.path("last_n")
    requireZeroClaw(args.isEmpty || (args.zeroClawFields("last_n") &&
        window.isIntegralNumber && window.canConvertToInt() && window.intValue() in 1..20))
    return checkNotNull(id) to ZeroClawTool.Stats(if (window.isMissingNode) 20 else window.intValue())
}

private fun JsonNode.isBoundedZeroClawText(max: Int): Boolean =
    textValue()?.let { UTF_8.newEncoder().canEncode(it) && it.toByteArray(UTF_8).size <= max } == true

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

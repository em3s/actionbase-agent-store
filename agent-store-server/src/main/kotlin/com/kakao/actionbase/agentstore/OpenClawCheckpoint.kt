package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.time.Instant

internal const val OPENCLAW_CHECKPOINT_FORMAT = "openclaw-2026.12.7-snapshot-v1"
private const val MAX_OPENCLAW_ENTRIES = 256

private val nativeIdPattern = Regex("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
private val toolCallIdPattern = Regex("[A-Za-z0-9_:-]{1,128}")
private val timestampPattern = Regex("""[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z""")
private const val MAX_SAFE_INTEGER = 9007199254740991L
private val usageCounters = arrayOf("input", "output", "cacheRead", "cacheWrite", "totalTokens")
private val costFields = arrayOf("input", "output", "cacheRead", "cacheWrite", "total")
private val managedFiles = setOf("MEMORY.md", "USER.md")

internal fun validateOpenClawCheckpoint(state: JsonNode) {
    val entries = state.path("entries")
    requireOpenClaw(state.hasOnlyFields("format", "entries") && entries.isArray && entries.size() > 1)
    if (entries.size() > MAX_OPENCLAW_ENTRIES) throw HttpFailure(413, "OpenClaw checkpoint contains too many entries")

    val header = entries[0]
    requireOpenClaw(header.hasOnlyFields("type", "version", "id", "timestamp", "cwd") &&
        header.path("type").textValue() == "session" && header.path("version").isNonnegativeLong() &&
        header.path("version").longValue() == 4L &&
        header.path("id").matches(nativeIdPattern) && header.path("timestamp").isInstant() &&
        header.path("cwd").textValue() == "/workspace")

    val ids = mutableSetOf<String>()
    val pendingCalls = mutableMapOf<String, String>()
    var parent: String? = null
    var completed = false
    for (entry in entries.drop(1)) {
        val id = entry.path("id").textValue()
        requireOpenClaw(id != null && nativeIdPattern.matches(id) && entry.path("timestamp").isInstant() &&
            if (parent == null) entry.path("parentId").isNull else entry.path("parentId").textValue() == parent)
        val entryId = checkNotNull(id)
        requireOpenClaw(entryId !in ids)
        when (entry.path("type").textValue()) {
            "model_change" -> requireOpenClaw(entry.hasEntryFields("provider", "modelId") &&
                entry.path("provider").textValue() == "local" && entry.path("modelId").textValue() == "demo-model")
            "thinking_level_change" -> requireOpenClaw(entry.hasEntryFields("thinkingLevel") &&
                entry.path("thinkingLevel").textValue() == "off")
            "compaction" -> requireOpenClaw(entry.hasEntryFields("summary", "firstKeptEntryId", "tokensBefore") &&
                entry.path("summary").isTextual && entry.path("firstKeptEntryId").textValue() in ids &&
                entry.path("tokensBefore").isNonnegativeLong() && pendingCalls.isEmpty())
            "message" -> {
                requireOpenClaw(entry.hasEntryFields("message"))
                completed = validateOpenClawMessage(entry.path("message"), pendingCalls)
            }
            else -> requireOpenClaw(false)
        }
        ids += entryId
        parent = entryId
    }
    requireOpenClaw(completed && pendingCalls.isEmpty())
}

private fun validateOpenClawMessage(message: JsonNode, pendingCalls: MutableMap<String, String>): Boolean {
    requireOpenClaw(message.path("timestamp").isNonnegativeLong())
    val content = message.path("content")
    when (message.path("role").textValue()) {
        "user" -> requireOpenClaw(pendingCalls.isEmpty() && message.hasOnlyFields("role", "content", "timestamp") &&
            content.isTextual)
        "assistant" -> {
            val usage = message.path("usage")
            val stop = message.path("stopReason").textValue()
            requireOpenClaw(
                pendingCalls.isEmpty() &&
                    message.hasOnlyFields("role", "content", "api", "provider", "model", "usage", "stopReason", "timestamp") &&
                    message.path("api").textValue() == "openai-completions" &&
                    message.path("provider").textValue() == "local" && message.path("model").textValue() == "demo-model" &&
                    usage.isOpenClawUsage() && content.isArray && stop in setOf("stop", "length", "toolUse")
            )
            for (block in content) {
                if (block.path("type").textValue() == "toolCall") {
                    val id = block.path("id")
                    val name = block.path("name").textValue()
                    requireOpenClaw(block.hasOnlyFields("type", "id", "name", "arguments") &&
                        id.matches(toolCallIdPattern) && name != null && validOpenClawArguments(name, block.path("arguments")))
                    requireOpenClaw(pendingCalls.put(id.textValue(), name) == null)
                } else {
                    requireOpenClaw(block.isTextBlock())
                }
            }
            requireOpenClaw((stop == "toolUse") == pendingCalls.isNotEmpty())
            return stop != "toolUse" && content.any { it.path("text").textValue()?.isNotBlank() == true }
        }
        "toolResult" -> {
            val id = message.path("toolCallId")
            val name = message.path("toolName").textValue()
            requireOpenClaw(message.hasOnlyFields("role", "toolCallId", "toolName", "content", "isError", "timestamp") &&
                id.matches(toolCallIdPattern) && name != null && name == pendingCalls.remove(id.textValue()) &&
                content.isOpenClawText() && message.path("isError").isBoolean)
        }
        else -> requireOpenClaw(false)
    }
    return false
}

private fun validOpenClawArguments(name: String, args: JsonNode): Boolean {
    if (!args.isObject) return false
    val keys = args.fieldNames().asSequence().toSet()
    if (name == "demo__conversation_stats") {
        return keys.isEmpty() || (keys == setOf("last_n") && args.path("last_n").isPositiveLong() && args.path("last_n").longValue() <= 20)
    }
    if (args.path("path").textValue() !in managedFiles) return false
    return when (name) {
        "demo__memory_get" -> keys.all { it in setOf("path", "from", "lines", "corpus") } &&
            (!args.has("from") || args.path("from").isPositiveLong()) &&
            (!args.has("lines") || args.path("lines").isPositiveLong()) &&
            (!args.has("corpus") || args.path("corpus").textValue() == "memory")
        "demo__write" -> args.hasOnlyFields("path", "content") && args.path("content").isTextual
        "demo__edit" -> args.hasOnlyFields("path", "edits") && args.path("edits").isArray &&
            !args.path("edits").isEmpty && args.path("edits").all {
                it.hasOnlyFields("oldText", "newText") && it.path("oldText").isTextual && it.path("newText").isTextual
            }
        else -> false
    }
}

private fun JsonNode.isOpenClawUsage(): Boolean {
    val cost = path("cost")
    return hasOnlyFields(*usageCounters, "cost") && usageCounters.all { path(it).isNonnegativeLong() } &&
        cost.hasOnlyFields(*costFields) && costFields.all {
            val entry = cost.path(it)
            entry.isNumber && entry.decimalValue().signum() >= 0
        }
}

private fun JsonNode.isOpenClawText(): Boolean = isArray && all { it.isTextBlock() }

private fun JsonNode.isTextBlock(): Boolean =
    hasOnlyFields("type", "text") && path("type").textValue() == "text" && path("text").isTextual

private fun JsonNode.hasEntryFields(vararg fields: String): Boolean =
    hasOnlyFields("type", "id", "parentId", "timestamp", *fields)

private fun JsonNode.hasOnlyFields(vararg fields: String): Boolean =
    isObject && fieldNames().asSequence().toSet() == fields.toSet()

private fun JsonNode.matches(pattern: Regex): Boolean = textValue()?.let(pattern::matches) == true

private fun JsonNode.isInstant(): Boolean =
    matches(timestampPattern) && runCatching { Instant.parse(textValue()) }.isSuccess

private fun JsonNode.isNonnegativeLong(): Boolean = isIntegralNumber && canConvertToLong() && longValue() in 0..MAX_SAFE_INTEGER

private fun JsonNode.isPositiveLong(): Boolean = isNonnegativeLong() && longValue() > 0

private fun requireOpenClaw(condition: Boolean) {
    require(condition) { "Invalid OpenClaw checkpoint snapshot" }
}

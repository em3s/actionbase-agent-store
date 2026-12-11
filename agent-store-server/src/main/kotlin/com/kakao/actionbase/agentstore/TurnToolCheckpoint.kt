package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode

internal const val MAX_TOOL_CHECKPOINT_REQUEST_BYTES = 128 * 1024
internal const val TURN_TOOL_CHECKPOINT_FORMAT = "nanobot-0.5.0-read-checkpoint-v1"

internal const val TURN_TOOL_WRITE_CHECKPOINT_FORMAT = "nanobot-0.5.0-write-checkpoint-v1"
internal const val TURN_TOOL_CHAIN_CHECKPOINT_FORMAT = "nanobot-0.5.0-read-write-checkpoint-v1"

internal val turnToolCheckpointFormats = setOf(
    TURN_TOOL_CHECKPOINT_FORMAT, TURN_TOOL_WRITE_CHECKPOINT_FORMAT, TURN_TOOL_CHAIN_CHECKPOINT_FORMAT,
)

internal data class ToolCheckpointWrite(val filename: String, val content: JsonNode)
internal data class ValidatedToolCheckpoint(val state: JsonNode, val write: ToolCheckpointWrite?)

private fun fields(node: JsonNode, vararg names: String) =
    node.isObject && node.fieldNames().asSequence().toSet() == names.toSet()

internal fun toolCheckpointState(
    state: JsonNode, eventId: String, format: String = TURN_TOOL_CHECKPOINT_FORMAT,
): ValidatedToolCheckpoint {
    require(format in turnToolCheckpointFormats)
    require(fields(state, "generation", "pendingUser", "runtimeCheckpoint") &&
        Regex("[0-9a-f]{32}").matches(state.text("generation")))
    val pending = state.path("pendingUser")
    val inputId = "user:$eventId"
    require(fields(pending, "role", "content", "timestamp", "input_id", "webui_turn_id") &&
        pending.text("role") == "user" && pending.path("content").isTextual &&
        pending.text("timestamp").length in 1..64 && pending.text("input_id") == inputId &&
        pending.text("webui_turn_id") == eventId)
    val checkpoint = state.path("runtimeCheckpoint")
    val iteration = checkpoint.path("iteration")
    val chain = format == TURN_TOOL_CHAIN_CHECKPOINT_FORMAT
    val write = validateToolFrames(checkpoint, inputId, format == TURN_TOOL_WRITE_CHECKPOINT_FORMAT ||
        (chain && iteration.isIntegralNumber && iteration.canConvertToInt() && iteration.intValue() == 1), chain)
    val canonical = state.canonicalCheckpointState()
    if (json.writeValueAsBytes(canonical).size > 64 * 1024) throw HttpFailure(413, "Tool checkpoint state is too large")
    return ValidatedToolCheckpoint(canonical, write)
}

private fun validateToolFrames(
    checkpoint: JsonNode, inputId: String, writing: Boolean, chain: Boolean,
): ToolCheckpointWrite? {
    require(fields(checkpoint, "phase", "iteration", "model", "assistant_message", "completed_tool_results",
        "pending_tool_calls", "preceding_messages", "consumed_followup_ids", "provider_state_checkpoint_version"))
    require(checkpoint.text("phase") == "tools_completed" && checkpoint.path("iteration").isIntegralNumber &&
        checkpoint.path("iteration").canConvertToInt() && checkpoint.path("iteration").intValue() == if (chain && writing) 1 else 0)
    require(checkpoint.text("model").length in 1..128 &&
        checkpoint.text("provider_state_checkpoint_version") == "v1")
    for (field in listOf("pending_tool_calls", "consumed_followup_ids")) {
        require(checkpoint.path(field).isArray && checkpoint.path(field).isEmpty)
    }
    val preceding = checkpoint.path("preceding_messages")
    require(preceding.isArray && preceding.size() == if (chain && writing) 2 else 0)
    if (chain && writing) validateToolPair(preceding.path(0), preceding.path(1), inputId, writing = false)
    val assistant = checkpoint.path("assistant_message")
    val results = checkpoint.path("completed_tool_results")
    require(results.isArray && results.size() == 1)
    if (chain && writing) require(assistant.path("tool_calls").path(0).text("id") !=
        preceding.path(0).path("tool_calls").path(0).text("id"))
    return validateToolPair(assistant, results.path(0), inputId, writing)
}

private fun validateToolPair(
    assistant: JsonNode, result: JsonNode, inputId: String, writing: Boolean,
): ToolCheckpointWrite? {
    val metadata = assistant.path("_meta")
    val ids = metadata.path("response_input_ids")
    val calls = assistant.path("tool_calls")
    require(fields(assistant, "role", "content", "tool_calls", "_meta") && assistant.text("role") == "assistant" &&
        (assistant.path("content").isTextual || assistant.path("content").isNull) &&
        fields(metadata, "response_input_ids") && ids.isArray && ids.size() == 1 &&
        ids.path(0).textValue() == inputId && calls.isArray && calls.size() == 1)
    val call = calls.path(0)
    val tool = if (writing) "write_file" else "read_file"
    val arguments = toolArguments(call, tool, writing)
    require(fields(result, "role", "name", "tool_call_id", "content") &&
        result.text("role") == "tool" && result.text("name") == tool && result.text("tool_call_id") == call.text("id") &&
        result.path("content").isTextual)
    if (!writing) return null
    val path = arguments.text("path")
    val content = arguments.path("content")
    val text = content.textValue()
    require(result.text("content") == "Successfully wrote ${text.codePointCount(0, text.length)} characters to $path")
    return ToolCheckpointWrite(if (path == "memory/MEMORY.md") "MEMORY.md" else path, content)
}

internal fun continuesToolCheckpoint(prior: JsonNode, next: JsonNode): Boolean {
    val read = prior.path("runtimeCheckpoint")
    val write = next.path("runtimeCheckpoint")
    return prior.path("generation") == next.path("generation") && prior.path("pendingUser") == next.path("pendingUser") &&
        read.path("iteration").intValue() == 0 && write.path("iteration").intValue() == 1 &&
        read.path("model") == write.path("model") &&
        read.path("assistant_message") == write.path("preceding_messages").path(0) &&
        read.path("completed_tool_results").path(0) == write.path("preceding_messages").path(1)
}

private fun toolArguments(call: JsonNode, tool: String, writing: Boolean): JsonNode {
    val function = call.path("function")
    require(fields(call, "type", "id", "function") && call.text("type") == "function" &&
        conversationEventIdPattern.matches(call.text("id")) && fields(function, "name", "arguments") &&
        function.text("name") == tool && function.text("arguments").length <= if (writing) 64 * 1024 else 512)
    val arguments = try {
        conversationEventReader.readTree(function.text("arguments"))
    } catch (_: Exception) {
        throw IllegalArgumentException("Invalid managed tool arguments")
    }
    require(arguments.text("path") in setOf("USER.md", "memory/MEMORY.md"))
    require(if (writing) fields(arguments, "path", "content") && arguments.path("content").isTextual
        else fields(arguments, "path"))
    return arguments
}

internal fun managedToolCheckpointSchema(): JsonNode = json.createObjectNode().apply {
    put("type", "edge")
    put("direction", "OUT")
    putObject("source").put("type", "long")
    putObject("target").put("type", "string")
    val properties = putArray("properties")
    for (name in listOf("event_id", "request_id", "input_hash", "format", "state")) {
        properties.addObject().put("name", name).put("type", "string")
    }
    properties.addObject().put("name", "through_turn").put("type", "long")
}

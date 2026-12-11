package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode

internal const val MAX_TOOL_CHECKPOINT_REQUEST_BYTES = 128 * 1024
internal const val TURN_TOOL_CHECKPOINT_FORMAT = "nanobot-0.5.0-read-checkpoint-v1"

internal const val TURN_TOOL_WRITE_CHECKPOINT_FORMAT = "nanobot-0.5.0-write-checkpoint-v1"

internal data class ToolCheckpointWrite(val filename: String, val content: JsonNode)
internal data class ValidatedToolCheckpoint(val state: JsonNode, val write: ToolCheckpointWrite?)

private fun fields(node: JsonNode, vararg names: String) =
    node.isObject && node.fieldNames().asSequence().toSet() == names.toSet()

internal fun toolCheckpointState(
    state: JsonNode, eventId: String, format: String = TURN_TOOL_CHECKPOINT_FORMAT,
): ValidatedToolCheckpoint {
    require(format == TURN_TOOL_CHECKPOINT_FORMAT || format == TURN_TOOL_WRITE_CHECKPOINT_FORMAT)
    val writing = format == TURN_TOOL_WRITE_CHECKPOINT_FORMAT
    require(fields(state, "generation", "pendingUser", "runtimeCheckpoint") &&
        Regex("[0-9a-f]{32}").matches(state.text("generation")))
    val pending = state.path("pendingUser")
    val inputId = "user:$eventId"
    require(fields(pending, "role", "content", "timestamp", "input_id", "webui_turn_id") &&
        pending.text("role") == "user" && pending.path("content").isTextual &&
        pending.text("timestamp").length in 1..64 && pending.text("input_id") == inputId &&
        pending.text("webui_turn_id") == eventId)
    val write = validateToolFrames(state.path("runtimeCheckpoint"), inputId, writing)
    val canonical = state.canonicalCheckpointState()
    if (json.writeValueAsBytes(canonical).size > 64 * 1024) throw HttpFailure(413, "Tool checkpoint state is too large")
    return ValidatedToolCheckpoint(canonical, write)
}

private fun validateToolFrames(checkpoint: JsonNode, inputId: String, writing: Boolean): ToolCheckpointWrite? {
    require(fields(checkpoint, "phase", "iteration", "model", "assistant_message", "completed_tool_results",
        "pending_tool_calls", "preceding_messages", "consumed_followup_ids", "provider_state_checkpoint_version"))
    require(checkpoint.text("phase") == "tools_completed" && checkpoint.path("iteration").isIntegralNumber &&
        checkpoint.path("iteration").bigIntegerValue().signum() == 0 && checkpoint.text("model").length in 1..128 &&
        checkpoint.text("provider_state_checkpoint_version") == "v1")
    for (field in listOf("pending_tool_calls", "preceding_messages", "consumed_followup_ids")) {
        require(checkpoint.path(field).isArray && checkpoint.path(field).isEmpty)
    }
    val assistant = checkpoint.path("assistant_message")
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
    val results = checkpoint.path("completed_tool_results")
    val result = results.path(0)
    require(results.isArray && results.size() == 1 && fields(result, "role", "name", "tool_call_id", "content") &&
        result.text("role") == "tool" && result.text("name") == tool && result.text("tool_call_id") == call.text("id") &&
        result.path("content").isTextual)
    if (!writing) return null
    val path = arguments.text("path")
    val content = arguments.path("content")
    val text = content.textValue()
    require(result.text("content") == "Successfully wrote ${text.codePointCount(0, text.length)} characters to $path")
    return ToolCheckpointWrite(if (path == "memory/MEMORY.md") "MEMORY.md" else path, content)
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

package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8

internal const val MAX_WORKSPACE_JSON_BYTES = 2 * 1024 * 1024

internal data class WorkspaceSnapshot(val revision: Long, val files: Map<String, String>)

internal class AgentWorkspace(private val storage: AgentStoreStorage) {
    fun read(member: String): WorkspaceSnapshot = decode(storage.get(key(positiveMemberId(member))))

    fun replace(member: String, request: JsonNode): WorkspaceSnapshot {
        val key = key(positiveMemberId(member))
        val requested = parse(request)
        val stored = storage.get(key)
        val current = decode(stored)
        if (current.revision != requested.revision) throw HttpFailure(409, "Workspace revision changed")
        if (current.revision == Long.MAX_VALUE) throw HttpFailure(409, "Workspace revision limit reached")
        val updated = WorkspaceSnapshot(current.revision + 1, requested.files)
        val row = StorageRow(key, json.writeValueAsBytes(updated))
        if (!storage.compareAndWrite(key, stored, listOf(row))) throw HttpFailure(409, "Workspace revision changed")
        return updated
    }

    private fun parse(document: JsonNode): WorkspaceSnapshot {
        val files = document.path("files")
        val revision = document.path("revision")
        require(document.isObject && document.size() == 2 && revision.isIntegralNumber &&
            revision.canConvertToLong() && revision.longValue() >= 0 && files.isObject
        ) { "Workspace update requires revision and files" }

        val content = files.properties().associate { (name, value) ->
            require(name in FILE_NAMES && value.isTextual) { "Invalid workspace filename or content" }
            val text = value.textValue()
            require(UTF_8.newEncoder().canEncode(text)) { "Workspace file must contain valid UTF-8 text" }
            require(text.toByteArray(UTF_8).size <= MAX_FILE_BYTES) { "Workspace file exceeds 65536 UTF-8 bytes" }
            name to text
        }
        return WorkspaceSnapshot(revision.longValue(), content)
    }

    private fun decode(bytes: ByteArray?): WorkspaceSnapshot {
        if (bytes == null) return WorkspaceSnapshot(0, emptyMap())
        return try {
            val stored: JsonNode = conversationEventReader.readTree(bytes)
            parse(stored).also { check(it.revision > 0) }
        } catch (_: Exception) {
            throw IllegalStateException("Invalid stored workspace snapshot")
        }
    }

    private fun key(member: Long): ByteArray =
        "agent-workspace\u0000".toByteArray(UTF_8) + ByteBuffer.allocate(Long.SIZE_BYTES).putLong(member).array()

    companion object {
        private const val MAX_FILE_BYTES = 65_536
        private val FILE_NAMES = setOf("SOUL.md", "MEMORY.md", "USER.md", "IDENTITY.md", "AGENTS.md")
    }
}

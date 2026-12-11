package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8

internal const val MAX_WORKSPACE_JSON_BYTES = 2 * 1024 * 1024
internal const val WORKSPACE_TARGET = "workspace"

private val workspaceProperties = mapOf(
    "SOUL.md" to "soul",
    "MEMORY.md" to "memory",
    "USER.md" to "user",
    "IDENTITY.md" to "identity",
    "AGENTS.md" to "agents",
)

internal fun managedWorkspaceSchema(): JsonNode = json.createObjectNode().apply {
    put("type", "edge")
    put("direction", "OUT")
    putObject("source").put("type", "long")
    putObject("target").put("type", "string")
    val properties = putArray("properties")
    workspaceProperties.values.forEach { name ->
        properties.addObject().put("name", name).put("type", "string").put("nullable", true)
    }
}

internal data class WorkspaceSnapshot(val revision: Long, val files: Map<String, String>)

internal class AgentWorkspace(
    private val storage: AgentStoreStorage,
    catalog: MetadataCatalog,
) {
    private val prefix = mutableEdgePrefix(catalog.table(MANAGED_DATABASE, MANAGED_WORKSPACE_TABLE), catalog.tenant)
    private val target = json.nodeFactory.textNode(WORKSPACE_TARGET)
    private val targetKey = scalarKey("string", target)

    fun read(member: String): WorkspaceSnapshot = load(positiveMemberId(member)).second

    fun prepareGraphSources(sources: List<String>) = sources.map(::positiveMemberId).forEach(::load)

    fun replace(member: String, request: JsonNode, effect: AdmissionEffect? = null): WorkspaceSnapshot {
        val id = positiveMemberId(member)
        val key = key(id)
        val requested = parse(request)
        val (stored, current) = load(id, effect)
        if (current.revision != requested.revision) throw HttpFailure(409, "Workspace revision changed")
        if (current.revision == Long.MAX_VALUE) throw HttpFailure(409, "Workspace revision limit reached")
        val updated = WorkspaceSnapshot(current.revision + 1, requested.files)
        val row = StorageRow(key, encode(id, updated))
        val rows = listOf(row)
        val replaced = effect?.compareAndWrite(storage, StorageGuard(key, stored), rows)
            ?: storage.compareAndWrite(key, stored, rows)
        if (!replaced) throw HttpFailure(409, "Workspace revision changed")
        return updated
    }

    data class PlannedWrite(val guard: StorageGuard, val row: StorageRow, val revision: Long)

    fun planSingleWrite(member: Long, expectedRevision: Long, file: String, value: JsonNode): PlannedWrite {
        require(file == "USER.md" || file == "MEMORY.md")
        val text = fileText(value)
        val key = key(member)
        val (stored, current) = load(member)
        if (current.revision != expectedRevision) throw HttpFailure(409, "Workspace revision changed")
        if (current.revision == Long.MAX_VALUE) throw HttpFailure(409, "Workspace revision limit reached")
        val updated = WorkspaceSnapshot(current.revision + 1, current.files + (file to text))
        return PlannedWrite(StorageGuard(key, stored), StorageRow(key, encode(member, updated)), updated.revision)
    }

    private fun load(member: Long, effect: AdmissionEffect? = null): Pair<ByteArray?, WorkspaceSnapshot> {
        val key = key(member)
        val legacyKey = legacyKey(member)
        repeat(32) {
            val stored = storage.get(key)
            if (stored != null) return stored to decode(member, stored)
            val legacy = storage.get(legacyKey)
            if (legacy == null) {
                // A concurrent migration may have removed the legacy row after our first read.
                val current = storage.get(key)
                return current to if (current == null) WorkspaceSnapshot(0, emptyMap()) else decode(member, current)
            }
            val snapshot = decodeLegacy(legacy)
            val encoded = encode(member, snapshot)
            val rows = listOf(StorageRow(key, encoded))
            val delete = listOf(legacyKey)
            val migrated = effect?.compareAndWrite(storage, StorageGuard(key, null), rows, delete, markEffect = false)
                ?: storage.compareAndWrite(key, null, rows, delete)
            if (migrated) return encoded to snapshot
        }
        throw HttpFailure(503, "Workspace migration changed concurrently, retry the request")
    }

    private fun encode(member: Long, snapshot: WorkspaceSnapshot): ByteArray {
        val properties = json.createObjectNode()
        workspaceProperties.forEach { (filename, name) -> properties.put(name, snapshot.files[filename]) }
        return json.writeValueAsBytes(mutableEdgeState(snapshot.revision, json.nodeFactory.numberNode(member), target, properties))
    }

    private fun parse(document: JsonNode): WorkspaceSnapshot {
        val files = document.path("files")
        val revision = document.path("revision")
        require(document.isObject && document.size() == 2 && revision.isIntegralNumber &&
            revision.canConvertToLong() && revision.longValue() >= 0 && files.isObject
        ) { "Workspace update requires revision and files" }

        val content = files.properties().associate { (name, value) ->
            require(name in workspaceProperties) { "Invalid workspace filename" }
            name to fileText(value)
        }
        return WorkspaceSnapshot(revision.longValue(), content)
    }

    private fun fileText(value: JsonNode): String {
        require(value.isTextual) { "Workspace file must be a string" }
        val text = value.textValue()
        require(UTF_8.newEncoder().canEncode(text)) { "Workspace file must contain valid UTF-8 text" }
        require(text.toByteArray(UTF_8).size <= MAX_FILE_BYTES) { "Workspace file exceeds 65536 UTF-8 bytes" }
        return text
    }

    private fun decode(member: Long, bytes: ByteArray): WorkspaceSnapshot =
        decodeStored(bytes) { stored ->
            val revision = stored.path("version")
            check(revision.isIntegralNumber && revision.canConvertToLong() && revision.longValue() > 0)
            val source = stored.path("source")
            check(source.isIntegralNumber && source.canConvertToLong() && source.longValue() == member && stored.path("target") == target)
            val properties = stored.path("properties")
            check(properties.isObject && properties.size() == workspaceProperties.size)
            val files = buildMap {
                workspaceProperties.forEach { (filename, name) ->
                    val value = checkNotNull(properties.get(name))
                    if (!value.isNull) put(filename, fileText(value))
                }
            }
            WorkspaceSnapshot(revision.longValue(), files)
        }

    private fun decodeLegacy(bytes: ByteArray): WorkspaceSnapshot =
        decodeStored(bytes) { stored ->
            parse(stored).also { check(it.revision > 0) }
        }

    private fun decodeStored(bytes: ByteArray, decode: (JsonNode) -> WorkspaceSnapshot): WorkspaceSnapshot =
        try {
            decode(conversationEventReader.readTree(bytes))
        } catch (_: Exception) {
            throw IllegalStateException("Invalid stored workspace snapshot")
        }

    private fun key(member: Long): ByteArray =
        prefix + scalarKey("long", json.nodeFactory.numberNode(member)) + targetKey

    private fun legacyKey(member: Long): ByteArray =
        "agent-workspace\u0000".toByteArray(UTF_8) + ByteBuffer.allocate(Long.SIZE_BYTES).putLong(member).array()

    companion object {
        private const val MAX_FILE_BYTES = 65_536
    }
}

package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.time.OffsetDateTime
import java.time.format.DateTimeParseException
import java.util.Locale

internal const val MAX_MEMORY_JSON_BYTES = 128 * 1024

internal fun managedMemorySchema(): JsonNode = json.createObjectNode().apply {
    put("type", "edge")
    put("direction", "OUT")
    putObject("source").put("type", "long")
    putObject("target").put("type", "string")
    val properties = putArray("properties")
    listOf("runtime", "key", "content", "category", "created_at", "updated_at").forEach { name ->
        properties.addObject().put("name", name).put("type", "string").put("nullable", false)
    }
}

internal data class MemoryEntry(
    val key: String,
    val content: String,
    val category: String,
    val createdAt: String,
    val updatedAt: String,
)

internal class AgentMemory(
    private val storage: AgentStoreStorage,
    catalog: MetadataCatalog,
) {
    private val prefix = mutableEdgePrefix(catalog.table(MANAGED_DATABASE, MANAGED_MEMORY_TABLE), catalog.tenant)

    fun store(member: String, params: Map<String, String>, body: JsonNode, effect: AdmissionEffect? = null): MemoryEntry {
        require(params.keys == setOf("runtime")) { "Store requires a runtime" }
        val scope = scope(member, params)
        require(body.isObject && body.has("key") && body.has("content") &&
            body.fieldNames().asSequence().all { it in writeFields }
        ) { "Store requires a key and content, with an optional category" }
        val key = memoryKey(body.text("key"))
        val content = boundedText(body.text("content"), MAX_CONTENT_BYTES, "Memory content")
        val category = boundedText(
            body.get("category")?.let {
                require(it.isTextual) { "Memory category must be a string" }
                it.textValue()
            } ?: "core",
            MAX_CATEGORY_BYTES,
            "Memory category",
        )
        val target = json.nodeFactory.textNode(scope.target(key))
        val rowKey = scope.rowKey(target)
        repeat(MAX_CAS_ATTEMPTS) {
            val before = storage.get(rowKey)
            val stored = before?.let { decode(it, scope) }
            val version = stored?.version ?: 0L
            if (version == Long.MAX_VALUE) throw HttpFailure(409, "Memory revision limit reached")
            val now = Instant.now()
            val updated = stored?.let { maxOf(now, it.updatedAt.plusNanos(1)) } ?: now
            val created = stored?.createdAt ?: updated
            val entry = MemoryEntry(key, content, category, created.toString(), updated.toString())
            val properties = json.createObjectNode()
                .put("runtime", scope.runtime)
                .put("key", key)
                .put("content", content)
                .put("category", category)
                .put("created_at", entry.createdAt)
                .put("updated_at", entry.updatedAt)
            val edge = mutableEdgeState(version + 1, scope.source, target, properties)
            val rows = listOf(StorageRow(rowKey, json.writeValueAsBytes(edge)))
            val written = effect?.compareAndWrite(storage, StorageGuard(rowKey, before), rows)
                ?: storage.compareAndWrite(rowKey, before, rows)
            if (written) return entry
        }
        throw HttpFailure(503, "Memory changed concurrently, retry the request")
    }

    fun recall(member: String, params: Map<String, String>): Map<String, List<MemoryEntry>> {
        if ("key" in params) {
            require(params.keys == setOf("runtime", "key")) { "Exact recall requires only runtime and key" }
            val scope = scope(member, params)
            val key = memoryKey(params.getValue("key"))
            val rowKey = scope.rowKey(json.nodeFactory.textNode(scope.target(key)))
            val entry = storage.get(rowKey)?.let { decode(it, scope).entry }
            check(entry == null || entry.key == key) { "Stored memory key does not match" }
            return mapOf("memories" to listOfNotNull(entry))
        }
        require(params.keys.all { it in recallFields }) { "Unexpected recall parameter" }
        val scope = scope(member, params)
        val limit = params["limit"]?.let {
            requireNotNull(it.toIntOrNull()) { "Invalid memory limit" }
        } ?: 5
        require(limit in 0..MAX_RECALL) { "Memory limit must be between 0 and $MAX_RECALL" }
        val query = boundedText(params["query"] ?: "", MAX_QUERY_BYTES, "Memory query").trim()
        val needle = query.takeUnless { it.isEmpty() || it == "*" }?.lowercase(Locale.ROOT)
        val since = params["since"]?.let { parseDate(it, "since") }
        val until = params["until"]?.let { parseDate(it, "until") }
        require(since == null || until == null || since < until) { "since must be before until" }
        if (limit == 0) return mapOf("memories" to emptyList())

        val rows = storage.scan(scope.runtimePrefix, null, MAX_SCAN + 1)
        if (rows.size > MAX_SCAN) throw HttpFailure(503, "Memory recall exceeds the scan limit")
        val matches = rows.asSequence()
            .map { decode(it.value, scope) }
            .filter { (since == null || it.createdAt >= since) && (until == null || it.createdAt <= until) }
            .filter { entry -> needle == null || entry.matches(needle) }
            .sortedWith(compareByDescending<StoredMemory> { it.updatedAt }.thenBy { it.entry.key })
            .take(limit)
            .map { it.entry }
            .toList()
        return mapOf("memories" to matches)
    }

    fun forget(member: String, params: Map<String, String>, effect: AdmissionEffect? = null): Map<String, Boolean> {
        require(params.keys == setOf("runtime", "key")) { "Forget requires a runtime and key" }
        val scope = scope(member, params)
        val key = memoryKey(params.getValue("key"))
        val rowKey = scope.rowKey(json.nodeFactory.textNode(scope.target(key)))
        repeat(MAX_CAS_ATTEMPTS) {
            val stored = storage.get(rowKey)
            if (stored == null && effect == null) return mapOf("removed" to false)
            val delete = if (stored == null) emptyList() else listOf(rowKey)
            val written = effect?.compareAndWrite(
                storage, StorageGuard(rowKey, stored), emptyList(), delete, markEffect = stored != null,
            ) ?: storage.compareAndWrite(rowKey, stored, emptyList(), delete)
            if (written) return mapOf("removed" to (stored != null))
        }
        throw HttpFailure(503, "Memory changed concurrently, retry the request")
    }

    private class Scope(val runtime: String, val source: JsonNode, private val memberPrefix: ByteArray) {
        val runtimePrefix = memberPrefix + "$runtime:".toByteArray(UTF_8)

        fun target(key: String): String = "$runtime:$key"

        fun rowKey(target: JsonNode): ByteArray = memberPrefix + scalarKey("string", target)
    }

    private fun scope(member: String, params: Map<String, String>): Scope {
        val id = positiveMemberId(member)
        val runtime = params["runtime"]
        require(runtime != null && runtimeName.matches(runtime)) { "Invalid memory runtime" }
        val source = json.nodeFactory.numberNode(id)
        return Scope(runtime, source, prefix + scalarKey("long", source))
    }

    private data class StoredMemory(
        val version: Long,
        val createdAt: Instant,
        val updatedAt: Instant,
        val entry: MemoryEntry,
    ) {
        fun matches(needle: String): Boolean =
            listOf(entry.key, entry.content, entry.category).any { it.lowercase(Locale.ROOT).contains(needle) }
    }

    private fun decode(bytes: ByteArray, scope: Scope): StoredMemory =
        try {
            val row = conversationEventReader.readTree(bytes)
            val properties = row.path("properties")
            val key = properties.text("key")
            check(row.path("source").longValue() == scope.source.longValue() &&
                row.path("target").asText() == scope.target(key) && properties.text("runtime") == scope.runtime
            )
            val version = row.path("version").longValue()
            val createdAt = properties.text("created_at")
            val updatedAt = properties.text("updated_at")
            val created = Instant.parse(createdAt)
            val updated = Instant.parse(updatedAt)
            check(version > 0 && created <= updated)
            val entry = MemoryEntry(key, properties.text("content"), properties.text("category"), createdAt, updatedAt)
            StoredMemory(version, created, updated, entry)
        } catch (_: Exception) {
            throw IllegalStateException("Invalid stored memory entry")
        }

    private fun parseDate(value: String, name: String): Instant {
        require(dateFormat.matches(value)) { "Invalid RFC 3339 $name date" }
        return try {
            OffsetDateTime.parse(value).toInstant()
        } catch (_: DateTimeParseException) {
            throw IllegalArgumentException("Invalid RFC 3339 $name date")
        }
    }

    private fun memoryKey(value: String): String {
        require(value.isNotEmpty() && !value.startsWith("p|")) { "Invalid memory key" }
        return boundedText(value, MAX_KEY_BYTES, "Memory key")
    }

    private fun boundedText(value: String, limit: Int, name: String): String {
        require(UTF_8.newEncoder().canEncode(value)) { "$name must contain valid UTF-8 text" }
        require(value.toByteArray(UTF_8).size <= limit) { "$name exceeds $limit UTF-8 bytes" }
        return value
    }

    companion object {
        private const val MAX_KEY_BYTES = 256
        private const val MAX_CONTENT_BYTES = 16 * 1024
        private const val MAX_CATEGORY_BYTES = 256
        private const val MAX_QUERY_BYTES = 1024
        private const val MAX_RECALL = 100
        private const val MAX_SCAN = 1024
        private const val MAX_CAS_ATTEMPTS = 32
        private val runtimeName = Regex("[a-z][a-z0-9_-]{0,31}")
        private val dateFormat = Regex("\\d{4}-\\d{2}-\\d{2}[Tt]\\d{2}:\\d{2}:\\d{2}(?:\\.\\d{1,9})?(?:[Zz]|[+-]\\d{2}:\\d{2})")
        private val writeFields = setOf("key", "content", "category")
        private val recallFields = setOf("runtime", "query", "limit", "since", "until")
    }
}

package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import java.io.ByteArrayOutputStream
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64

internal class ImmutableEdgeApi(
    private val storage: AgentStoreStorage,
    private val catalog: MetadataCatalog = MetadataCatalog(storage),
) {
    private data class MutationResult(val source: JsonNode, val target: JsonNode, val status: String, val count: Int)
    private data class AppendBatch(val rows: List<StorageRow>, val results: List<MutationResult>)
    fun append(descriptor: JsonNode, body: JsonNode): Any {
        val batch = prepareAppend(descriptor, body.requiredArray("mutations"))
        storage.write(batch.rows)
        return mapOf("results" to batch.results.sortedBy { "${it.source.asText()}:${it.target.asText()}" })
    }

    fun apply(bytes: ByteArray) {
        val event = eventReader.readTree(bytes)
        require(event.isObject && event.fieldNames().asSequence().toSet() == eventFields) { "Invalid Kafka event envelope" }
        val id = event.text("eventId")
        require(eventId.matches(id)) { "Invalid Kafka event ID" }
        val database = event.name("database")
        val table = event.name("table")
        requireManagedWritable(database)
        val mutations = event.requiredArray("mutations")
        require(mutations.isNotEmpty()) { "Kafka event must include mutations" }
        val batch = prepareAppend(catalog.activeTable(database, table), mutations)
        val fingerprint = MessageDigest.getInstance("SHA-256").digest(json.writeValueAsBytes(event.canonical()))
        val marker = StorageRow(key("event", catalog.tenant, id), fingerprint)
        storage.writeOnce(marker, batch.rows)
    }

    private fun JsonNode.canonical(): JsonNode = when {
        isObject -> json.createObjectNode().also { sorted ->
            fieldNames().asSequence().sorted().forEach { field -> sorted.set<JsonNode>(field, path(field).canonical()) }
        }
        isArray -> json.createArrayNode().also { array -> forEach { array.add(it.canonical()) } }
        else -> this
    }

    private fun prepareAppend(descriptor: JsonNode, mutations: List<JsonNode>): AppendBatch {
        require(descriptor.text("type") == "immutableEdge") { "Immutable edge table required" }
        val schema = descriptor.path("schema")
        val direction = schema.text("direction")
        val index = schema.optionalArray("indexes").singleOrNull()
        val properties = schema.optionalArray("properties").associateBy { it.name("name") }
        val rows = mutableListOf<StorageRow>()
        val results = mutations.map { mutation ->
            require(mutation.text("type") == "INSERT") { "Immutable edges only support INSERT" }
            val edge = mutation.path("edge")
            val version = edge.path("version")
            require(version.isIntegralNumber && version.canConvertToLong()) { "Invalid edge version" }
            val source = edge.path("source")
            val target = edge.path("target")
            val sourceKey = scalarKey(schema.path("source").scalarType(), source)
            val targetKey = scalarKey(schema.path("target").scalarType(), target)
            val requested = edge.get("properties") ?: json.createObjectNode()
            require(requested.isObject && requested.fieldNames().asSequence().all { it in properties }) { "Unknown edge properties" }
            val values = (requested as ObjectNode).deepCopy()
            for ((name, property) in properties) {
                val value = values.path(name)
                if (value.isMissingNode || value.isNull) {
                    require(property.path("nullable").asBoolean(false)) { "Missing required property: $name" }
                    values.putNull(name)
                } else {
                    scalarKey(property.scalarType(), value)
                }
            }
            val payload = edge.deepCopy<ObjectNode>()
            payload.set<JsonNode>("properties", values)
            payload.putObject("context")
            if (index != null) {
                val (start, end) = if (direction == "OUT") sourceKey to targetKey else targetKey to sourceKey
                val prefix = immutableIndexPrefix(
                    catalog.tenant, descriptor.text("database"), descriptor.text("table"),
                    descriptor.text("storage"), index.name("index"), direction, start,
                )
                val rowKey = ByteArrayOutputStream().apply {
                    write(prefix)
                    for (field in index.requiredArray("fields")) {
                        val name = field.name("field")
                        val value = values.path(name)
                        write(indexSegment(properties.getValue(name).scalarType(), value, field.text("order") == "DESC"))
                    }
                    write(end)
                }.toByteArray()
                rows += StorageRow(rowKey, json.writeValueAsBytes(payload))
            }
            MutationResult(source, target, "CREATED", if (index == null) 0 else 1)
        }
        return AppendBatch(rows, results)
    }

    private data class IndexScanSelection(
        val prefix: ByteArray,
        val range: IndexScanRange,
        val conversationMember: Long?,
    )

    fun scan(database: String, table: String, index: String, params: Map<String, String>): Any {
        val selected = selectIndexRange(database, table, index, params, delete = false)
        require(params.keys.all { it in setOf("start", "direction", "limit", "offset", "ranges") }) { "Unsupported scan parameter" }
        val limit = params["limit"]?.let { requireNotNull(it.toIntOrNull()) { "Invalid limit" } } ?: 10
        require(limit in 1..1000) { "Limit must be between 1 and 1000" }
        val after = params["offset"]?.let {
            Base64.getUrlDecoder().decode(it).also { decoded ->
                val prefix = selected.prefix
                require(decoded.size > prefix.size && decoded.copyOf(prefix.size).contentEquals(prefix)) { "Invalid offset" }
            }
        }
        val rows = selected.conversationMember?.let { member ->
            ConversationTurnTable(storage, catalog.tenant).scan(member, selected.range, after, limit + 1)
        } ?: storage.scanRange(selected.range.start, selected.range.stop, after, limit + 1)
        val page = rows.take(limit)
        val hasNext = rows.size > limit
        return mapOf(
            "edges" to page.map { json.readTree(it.value) },
            "count" to page.size,
            "total" to -1,
            "offset" to if (hasNext) Base64.getUrlEncoder().withoutPadding().encodeToString(page.last().key) else null,
            "hasNext" to hasNext,
            "context" to emptyMap<String, Any>(),
        )
    }

    fun scanDelete(database: String, table: String, index: String, params: Map<String, String>): Any {
        val rawLimit = requireNotNull(params["limit"]) { "Limit is required" }.filterNot(Char::isWhitespace)
        val limit = if (hexLimit.matchesAt(rawLimit, 0)) {
            try {
                Integer.decode(rawLimit)
            } catch (_: NumberFormatException) {
                throw IllegalArgumentException("Invalid limit")
            }
        } else {
            requireNotNull(rawLimit.toIntOrNull()) { "Invalid limit" }
        }
        require(limit in 1..1000) { "Limit must be between 1 and 1000" }
        val range = selectIndexRange(database, table, index, params, delete = true).range
        val candidates = storage.scanRange(range.start, range.stop, null, limit)
        val deleted = if (candidates.isEmpty()) 0 else storage.deleteMatching(candidates)
        return mapOf("database" to database, "table" to table, "index" to index, "deleted" to deleted)
    }

    private fun selectIndexRange(
        database: String,
        table: String,
        index: String,
        params: Map<String, String>,
        delete: Boolean,
    ): IndexScanSelection {
        val descriptor = catalog.activeTable(database, table)
        requirePublicEdgeRead(descriptor)
        val schema = descriptor.path("schema")
        val indexMetadata = requireNotNull(schema.optionalArray("indexes").find { it.name("index") == index }) {
            "Unknown index"
        }
        val direction = requireNotNull(params["direction"]) { "Direction is required" }
        require(direction == "OUT" || direction == "IN") { "Invalid scan direction" }
        if (!delete) require(schema.text("direction") == direction) { "Invalid scan direction" }
        val start = requireNotNull(params["start"]) { "Start is required" }
        val type = schema.path(if (direction == "OUT") "source" else "target").scalarType()
        val startValue = if (delete) indexQueryValue(type, start) else if (type == "string") {
            json.nodeFactory.textNode(start)
        } else {
            json.readTree(start)
        }
        val physicalDatabase = descriptor.text("database")
        val physicalTable = descriptor.text("table")
        val prefix = immutableIndexPrefix(
            catalog.tenant, physicalDatabase, physicalTable, descriptor.text("storage"),
            index, direction, scalarKey(type, startValue),
        )
        val range = params["ranges"]?.let { immutableIndexRange(prefix, indexMetadata, schema, it) }
            ?: IndexScanRange(prefix, prefixSuccessor(prefix))
        val conversationMember = if (physicalDatabase == MANAGED_DATABASE && physicalTable == MANAGED_CONVERSATION_TABLE) {
            startValue.longValue().takeIf { it > 0 }
        } else {
            null
        }
        return IndexScanSelection(prefix, range, conversationMember)
    }

    private companion object {
        val hexLimit = Regex("-?(?:0[xX]|#)")
        val eventId = Regex("[a-zA-Z0-9._:-]{1,128}")
        val eventFields = setOf("eventId", "database", "table", "mutations")
        val eventReader = json.reader()
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    }
}

internal fun immutableIndexPrefix(
    tenant: String,
    database: String,
    table: String,
    storage: String,
    index: String,
    direction: String,
    start: ByteArray,
): ByteArray {
    val address = URI.create(storage)
    return key("index", address.authority ?: "default", address.path, tenant, database, table, index, direction) + start
}

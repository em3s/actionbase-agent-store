package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import java.io.ByteArrayOutputStream
import java.net.URI
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64

internal class ImmutableEdgeApi(
    private val storage: AgentStoreStorage,
    private val catalog: MetadataCatalog = MetadataCatalog(storage),
) {
    private data class MutationResult(val source: JsonNode, val target: JsonNode, val status: String, val count: Int)
    private data class AppendBatch(val rows: List<StorageRow>, val results: List<MutationResult>)
    fun append(database: String, table: String, body: JsonNode): Any {
        val batch = prepareAppend(catalog.activeTable(database, table), body.requiredArray("mutations"))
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
                val prefix = indexPrefix(descriptor, index.name("index"), direction, start)
                val rowKey = ByteArrayOutputStream().apply {
                    write(prefix)
                    for (field in index.requiredArray("fields")) {
                        val name = field.name("field")
                        val value = values.path(name)
                        val segment = if (value.isNull || value.isMissingNode) byteArrayOf(0)
                            else byteArrayOf(1) + scalarKey(properties.getValue(name).scalarType(), value)
                        write(if (field.text("order") == "DESC") segment.map { it.toInt().inv().toByte() }.toByteArray() else segment)
                    }
                    write(end)
                }.toByteArray()
                rows += StorageRow(rowKey, json.writeValueAsBytes(payload))
            }
            MutationResult(source, target, "CREATED", if (index == null) 0 else 1)
        }
        return AppendBatch(rows, results)
    }

    fun scan(database: String, table: String, index: String, params: Map<String, String>): Any {
        val descriptor = catalog.activeTable(database, table)
        val schema = descriptor.path("schema")
        require(schema.optionalArray("indexes").any { it.name("index") == index }) { "Unknown index" }
        require(params.keys.all { it in setOf("start", "direction", "limit", "offset") }) { "Unsupported scan parameter" }
        val direction = requireNotNull(params["direction"]) { "Direction is required" }
        require(schema.text("direction") == direction) { "Invalid scan direction" }
        val limit = params["limit"]?.let { requireNotNull(it.toIntOrNull()) { "Invalid limit" } } ?: 10
        require(limit in 1..1000) { "Limit must be between 1 and 1000" }
        val start = requireNotNull(params["start"]) { "Start is required" }
        val type = schema.path(if (direction == "OUT") "source" else "target").scalarType()
        val startValue = if (type == "string") json.nodeFactory.textNode(start) else json.readTree(start)
        val prefix = indexPrefix(descriptor, index, direction, scalarKey(type, startValue))
        val after = params["offset"]?.let {
            Base64.getUrlDecoder().decode(it).also { decoded ->
                require(decoded.size > prefix.size && decoded.copyOf(prefix.size).contentEquals(prefix)) { "Invalid offset" }
            }
        }
        val rows = storage.scan(prefix, after, limit + 1)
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

    private fun indexPrefix(table: JsonNode, index: String, direction: String, start: ByteArray): ByteArray {
        val address = URI.create(table.text("storage"))
        return key(
            "index", address.authority ?: "default", address.path,
            catalog.tenant, table.text("database"), table.text("table"), index, direction,
        ) + start
    }

    private companion object {
        val eventId = Regex("[a-zA-Z0-9._:-]{1,128}")
        val eventFields = setOf("eventId", "database", "table", "mutations")
        val eventReader = json.reader()
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    }

    private fun scalarKey(type: String, value: JsonNode): ByteArray =
        when (type) {
            "string" -> {
                require(value.isTextual) { "Expected a string" }
                ByteArrayOutputStream().apply {
                    for (byte in value.textValue().toByteArray(UTF_8)) {
                        write(byte.toInt())
                        if (byte == 0.toByte()) write(255)
                    }
                    write(0)
                    write(0)
                }.toByteArray()
            }
            "long", "int" -> {
                val inRange = if (type == "int") value.canConvertToInt() else value.canConvertToLong()
                require(value.isIntegralNumber && inRange) { "Expected an integer in range" }
                ByteBuffer.allocate(Long.SIZE_BYTES).putLong(value.longValue() xor Long.MIN_VALUE).array()
            }
            "boolean" -> {
                require(value.isBoolean) { "Expected a Boolean" }
                byteArrayOf(if (value.booleanValue()) 1 else 0)
            }
            "float", "double" -> {
                require(value.isNumber && value.doubleValue().isFinite()) { "Expected a finite number" }
                val bits = (if (type == "float") value.floatValue().toDouble() else value.doubleValue()).toBits()
                val ordered = if (bits < 0) bits.inv() else bits xor Long.MIN_VALUE
                ByteBuffer.allocate(Long.SIZE_BYTES).putLong(ordered).array()
            }
            else -> error("Unsupported scalar type")
        }
}

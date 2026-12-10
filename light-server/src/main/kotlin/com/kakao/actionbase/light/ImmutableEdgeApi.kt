package com.kakao.actionbase.light

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import java.io.ByteArrayOutputStream
import java.net.URI
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import java.util.UUID

internal class ImmutableEdgeApi(
    private val storage: LightStorage,
    private val tenant: String = System.getenv("LIGHT_TENANT") ?: "local",
) {
    private data class MutationResult(val source: JsonNode, val target: JsonNode, val status: String, val count: Int)
    private data class AppendBatch(val rows: List<StorageRow>, val results: List<MutationResult>)
    private data class CatalogChange<T>(
        val result: T,
        val rows: List<StorageRow> = emptyList(),
        val delete: List<ByteArray> = emptyList(),
    )

    private val catalogRevision = key("catalog", "revision")

    private fun <T> changeCatalog(plan: () -> CatalogChange<T>): T {
        repeat(32) {
            val revision = storage.get(catalogRevision)
            val change = try {
                plan()
            } catch (failure: HttpFailure) {
                if (revision.contentEquals(storage.get(catalogRevision))) throw failure
                return@repeat
            }
            if (change.rows.isEmpty() && change.delete.isEmpty()) {
                if (revision.contentEquals(storage.get(catalogRevision))) return change.result
                return@repeat
            }
            val next = StorageRow(catalogRevision, UUID.randomUUID().toString().toByteArray(UTF_8))
            if (storage.compareAndWrite(catalogRevision, revision, change.rows + next, change.delete)) {
                return change.result
            }
        }
        throw HttpFailure(503, "Metadata changed concurrently, retry the request")
    }

    fun createDatabase(body: JsonNode): JsonNode {
        val name = body.name("database")
        val descriptor = descriptor(body).put("database", name)
        val databaseKey = key("database", name)
        return changeCatalog {
            if (storage.get(databaseKey) != null) throw HttpFailure(400, "Database already exists")
            CatalogChange(descriptor, rows = listOf(StorageRow(databaseKey, json.writeValueAsBytes(descriptor))))
        }
    }

    fun database(name: String): JsonNode =
        storage.get(key("database", name))?.let(json::readTree) ?: throw HttpFailure(404, "Unknown database")

    fun updateDatabase(name: String, body: JsonNode): JsonNode? {
        require(body.isObject) { "Database update must be a JSON object" }
        val active = body.get("active")?.takeUnless(JsonNode::isNull)?.let {
            require(it.isBoolean) { "active must be a boolean" }
            it.booleanValue()
        }
        val comment = body.get("comment")?.takeUnless(JsonNode::isNull)?.let {
            require(it.isTextual) { "comment must be a string" }
            it.textValue()
        }
        val databaseKey = key("database", name)
        return changeCatalog {
            val current = storage.get(databaseKey)?.let(json::readTree)
                ?: return@changeCatalog CatalogChange(null)
            if (active == false && metadataRows(key("table", name)).any { it.path("active").asBoolean() }) {
                throw HttpFailure(400, "Database has an active table")
            }
            val updated = current.deepCopy<ObjectNode>().apply {
                active?.let { put("active", it) }
                comment?.let { put("comment", it) }
            }
            if (updated == current) CatalogChange(updated)
            else CatalogChange(updated, rows = listOf(StorageRow(databaseKey, json.writeValueAsBytes(updated))))
        }
    }

    fun deleteDatabase(name: String) {
        val databaseKey = key("database", name)
        changeCatalog {
            val current = storage.get(databaseKey)?.let(json::readTree)
                ?: return@changeCatalog CatalogChange(Unit)
            if (current.path("active").asBoolean()) throw HttpFailure(400, "Database must be inactive before deletion")
            CatalogChange(Unit, delete = listOf(databaseKey))
        }
    }

    fun databases(status: String?): List<JsonNode> = listMetadata(key("database"), metadataStatus(status))

    fun tables(database: String, status: String?): List<JsonNode> {
        val active = metadataStatus(status)
        if (!entityName.matches(database)) return emptyList()
        return listMetadata(key("table", database), active)
    }

    private fun listMetadata(prefix: ByteArray, active: Boolean?): List<JsonNode> =
        metadataRows(prefix).filter { active == null || active == it.path("active").asBoolean() }.toList()

    private fun metadataRows(prefix: ByteArray): Sequence<JsonNode> = sequence {
        var after: ByteArray? = null
        do {
            val rows = storage.scan(prefix, after, metadataScanSize)
            for (row in rows) yield(json.readTree(row.value))
            after = rows.lastOrNull()?.key
        } while (rows.size == metadataScanSize)
    }

    private fun metadataStatus(status: String?): Boolean? =
        when (status?.takeUnless(String::isEmpty)?.trim()) {
            null, "ACTIVE" -> true
            "INACTIVE" -> false
            "ALL" -> null
            else -> throw HttpFailure(400, "Invalid metadata status")
        }

    fun createTable(database: String, body: JsonNode): JsonNode {
        val name = body.name("table")
        val schema = body.path("schema")
        require(schema.text("type").uppercase() in setOf("IMMUTABLE_EDGE", "IMMUTABLEEDGE")) { "Only immutable edges are supported" }
        require(schema.text("direction") in setOf("OUT", "IN")) { "Immutable edges require OUT or IN" }
        val indexes = schema.optionalArray("indexes")
        require(indexes.size <= 1) { "Immutable edges support at most one index" }
        val properties = schema.optionalArray("properties").associateBy { it.name("name") }
        require(properties.size == schema.optionalArray("properties").size) { "Duplicate property name" }
        schema.path("source").scalarType()
        schema.path("target").scalarType()
        properties.values.forEach { it.scalarType() }
        for (index in indexes) {
            index.name("index")
            val fields = index.optionalArray("fields")
            require(fields.isNotEmpty()) { "An index must have fields" }
            require(fields.map { it.name("field") }.toSet().size == fields.size) { "Duplicate index field" }
            fields.forEach {
                require(it.name("field") in properties) { "Unknown index field" }
                require(it.text("order") in setOf("ASC", "DESC")) { "Invalid index order" }
            }
        }
        require(schema.optionalArray("groups").isEmpty()) { "Aggregation is unavailable" }
        val address = body.text("storage")
        require(storageUri.matches(address)) { "Invalid datastore URI" }
        val mode = body.path("mode").asText("SYNC")
        require(mode == "SYNC") { "Only synchronous storage is supported" }
        val descriptor = descriptor(body)
            .put("type", "immutableEdge")
            .put("database", database)
            .put("table", name)
            .put("mode", mode)
            .put("storage", address)
        val normalizedSchema = (schema as ObjectNode).deepCopy().put("type", "immutableEdge")
        val normalizedIndexes = normalizedSchema.putArray("indexes")
        for (index in indexes) {
            normalizedIndexes.add(
                (index as ObjectNode).deepCopy()
                    .put("comment", index.path("comment").asText(""))
                    .put("primary", index.path("primary").asLong(-1))
                    .put("batch", index.path("batch").asLong(0)),
            )
        }
        if (!normalizedSchema.has("properties")) normalizedSchema.putArray("properties")
        if (!normalizedSchema.has("groups")) normalizedSchema.putArray("groups")
        descriptor.set<JsonNode>("schema", normalizedSchema)
        val tableKey = key("table", database, name)
        return changeCatalog {
            val parent = storage.get(key("database", database))?.let(json::readTree)
            if (parent == null || !parent.path("active").asBoolean()) {
                throw HttpFailure(400, "An active database is required")
            }
            if (storage.get(tableKey) != null) throw HttpFailure(400, "Table already exists")
            CatalogChange(descriptor, rows = listOf(StorageRow(tableKey, json.writeValueAsBytes(descriptor))))
        }
    }

    fun table(database: String, table: String): JsonNode =
        storage.get(key("table", database, table))?.let(json::readTree) ?: throw HttpFailure(404, "Unknown table")

    fun append(database: String, table: String, body: JsonNode): Any {
        val batch = prepareAppend(table(database, table), body.requiredArray("mutations"))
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
        val batch = prepareAppend(table(database, table), mutations)
        val fingerprint = MessageDigest.getInstance("SHA-256").digest(json.writeValueAsBytes(event.canonical()))
        val marker = StorageRow(key("event", tenant, id), fingerprint)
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
        val descriptor = table(database, table)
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
            tenant, table.text("database"), table.text("table"), index, direction,
        ) + start
    }

    private fun descriptor(body: JsonNode): ObjectNode =
        json.createObjectNode().apply {
            val comment = body.text("comment")
            require(comment.length <= 1000) { "Comment is too long" }
            put("tenant", tenant)
            put("active", true)
            put("comment", comment)
            put("revision", -1L)
            put("createdAt", -1L)
            put("createdBy", "")
            put("updatedAt", -1L)
            put("updatedBy", "")
        }

    private companion object {
        const val metadataScanSize = 256
        val entityName = Regex("[a-z][a-z0-9_]{0,63}")
        val storageUri = Regex("datastore://([a-z][a-z0-9_]*)?/[a-z][a-z0-9_]*")
        val eventId = Regex("[a-zA-Z0-9._:-]{1,128}")
        val eventFields = setOf("eventId", "database", "table", "mutations")
        val eventReader = json.reader()
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        val scalarTypes = setOf("string", "long", "int", "double", "float", "boolean")
    }

    private fun JsonNode.name(field: String): String = text(field).also {
        require(entityName.matches(it)) { "Invalid $field name" }
    }

    private fun JsonNode.scalarType(): String = text("type").lowercase().also {
        require(it in scalarTypes) { "Unsupported scalar type: $it" }
    }

    private fun JsonNode.text(field: String): String = path(field).let {
        require(it.isTextual) { "$field must be a string" }
        it.textValue()
    }

    private fun JsonNode.requiredArray(field: String): List<JsonNode> = path(field).let {
        require(it.isArray) { "$field must be an array" }
        it.toList()
    }

    private fun JsonNode.optionalArray(field: String): List<JsonNode> =
        if (has(field)) requiredArray(field) else emptyList()

    private fun key(vararg parts: String): ByteArray = parts.joinToString(separator = "\u0000", postfix = "\u0000").toByteArray(UTF_8)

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

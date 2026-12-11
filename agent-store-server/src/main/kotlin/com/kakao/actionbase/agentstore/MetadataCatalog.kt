package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID

internal class MetadataCatalog(
    private val storage: AgentStoreStorage,
    val tenant: String = System.getenv("ACTIONBASE_AGENT_STORE_TENANT") ?: "local",
) {
    private data class CatalogChange<out T>(
        val result: T,
        val rows: List<StorageRow> = emptyList(),
        val delete: List<ByteArray> = emptyList(),
    )

    private val catalogRevision = key("catalog", "revision")

    fun installManagedSchema() {
        val database = MANAGED_DATABASE
        val versionKey = key("catalog", "managed-schema", database)
        val initialVersion = "1".toByteArray(UTF_8)
        val memoryVersion = "2".toByteArray(UTF_8)
        val sessionVersion = "3".toByteArray(UTF_8)
        val admissionVersion = "4".toByteArray(UTF_8)
        val leaseVersion = "5".toByteArray(UTF_8)
        val version = "6".toByteArray(UTF_8)
        val definitions = mapOf(
            MANAGED_WORKSPACE_TABLE to managedWorkspaceSchema(),
            MANAGED_CONVERSATION_TABLE to managedConversationSchema(),
            MANAGED_MEMORY_TABLE to managedMemorySchema(),
            MANAGED_SESSION_TABLE to managedCheckpointSchema(),
            MANAGED_ADMISSION_TABLE to managedAdmissionSchema(),
            MANAGED_TOOL_CHECKPOINT_TABLE to managedToolCheckpointSchema(),
        )
        val databaseDefinition = descriptor(json.createObjectNode().put("comment", "Agent Store managed schema"))
            .put("database", database)
        fun tableRow(name: String, schema: JsonNode): StorageRow {
            val normalized = normalizeSchema(schema)
            val table = descriptor(json.createObjectNode().put("comment", "Agent Store managed table"))
                .put("type", normalized.text("type"))
                .put("database", database)
                .put("table", name)
                .put("mode", "SYNC")
                .put("storage", "datastore://$database/$name")
            table.set<JsonNode>("schema", normalized)
            return StorageRow(key("table", database, name), json.writeValueAsBytes(table))
        }
        val rows = listOf(StorageRow(key("database", database), json.writeValueAsBytes(databaseDefinition))) +
            definitions.map { (name, schema) -> tableRow(name, schema) }
        changeCatalog {
            val installed = storage.get(versionKey)
            if (installed == null) {
                if (storage.get(key("database", database)) != null ||
                    storage.scan(key("table", database), null, 1).isNotEmpty() ||
                    storage.scan(key("alias", database), null, 1).isNotEmpty()
                ) throw HttpFailure(409, "Managed database name conflicts with existing metadata")
                CatalogChange(Unit, rows = rows + StorageRow(versionKey, version))
            } else if (installed.contentEquals(admissionVersion) || installed.contentEquals(leaseVersion)) {
                val oldAdmission = tableRow(MANAGED_ADMISSION_TABLE, managedAdmissionSchema(includeLease = installed.contentEquals(leaseVersion), includeToolCheckpoint = false))
                val added = key("table", database, MANAGED_TOOL_CHECKPOINT_TABLE)
                val (updated, unchanged) = rows.partition { it.key.contentEquals(oldAdmission.key) || it.key.contentEquals(added) }
                if (storage.get(added) != null || (unchanged + oldAdmission).any { !storage.get(it.key).contentEquals(it.value) }) {
                    throw HttpFailure(409, "Managed schema version or metadata does not match")
                }
                CatalogChange(Unit, rows = updated + StorageRow(versionKey, version))
            } else if (installed.contentEquals(initialVersion) || installed.contentEquals(memoryVersion) ||
                installed.contentEquals(sessionVersion)
            ) {
                val newKeys = buildList {
                    add(key("table", database, MANAGED_ADMISSION_TABLE))
                    add(key("table", database, MANAGED_TOOL_CHECKPOINT_TABLE))
                    if (!installed.contentEquals(sessionVersion)) add(key("table", database, MANAGED_SESSION_TABLE))
                    if (installed.contentEquals(initialVersion)) add(key("table", database, MANAGED_MEMORY_TABLE))
                }
                val (additions, existing) = rows.partition { row -> newKeys.any { it.contentEquals(row.key) } }
                if (additions.any { storage.get(it.key) != null } ||
                    existing.any { !storage.get(it.key).contentEquals(it.value) }
                ) {
                    throw HttpFailure(409, "Managed schema version or metadata does not match")
                }
                CatalogChange(Unit, rows = additions + StorageRow(versionKey, version))
            } else {
                if (!installed.contentEquals(version) || rows.any { !storage.get(it.key).contentEquals(it.value) }) {
                    throw HttpFailure(409, "Managed schema version or metadata does not match")
                }
                CatalogChange(Unit)
            }
        }
    }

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
        requireManagedWritable(name)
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
        requireManagedWritable(name)
        require(body.isObject) { "Database update must be a JSON object" }
        val active = body.requestedActive()
        val comment = body.requestedText("comment")
        val databaseKey = key("database", name)
        return changeCatalog {
            val current = storage.get(databaseKey)?.let(json::readTree)
                ?: return@changeCatalog CatalogChange(null)
            if (active == false && metadataRows(key("table", name)).any { it.path("active").asBoolean() }) {
                throw HttpFailure(400, "Database has an active table")
            }
            updateDescriptor(databaseKey, current, active, comment)
        }
    }

    fun deleteDatabase(name: String) {
        requireManagedWritable(name)
        val databaseKey = key("database", name)
        changeCatalog {
            val current = storage.get(databaseKey)?.let(json::readTree)
                ?: return@changeCatalog CatalogChange(Unit)
            if (current.path("active").asBoolean()) throw HttpFailure(400, "Database must be inactive before deletion")
            CatalogChange(Unit, delete = listOf(databaseKey))
        }
    }

    fun databases(status: String?): List<JsonNode> = listMetadata(key("database"), metadataStatus(status))

    fun tables(database: String, status: String?): List<JsonNode> = databaseMetadata("table", database, status)

    fun aliases(database: String, status: String?): List<JsonNode> = databaseMetadata("alias", database, status)

    private fun databaseMetadata(type: String, database: String, status: String?): List<JsonNode> {
        val active = metadataStatus(status)
        if (!entityName.matches(database)) return emptyList()
        return listMetadata(key(type, database), active)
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
        requireManagedWritable(database)
        val name = body.name("table")
        val schema = normalizeSchema(body.path("schema"))
        val address = body.text("storage")
        require(storageUri.matches(address)) { "Invalid datastore URI" }
        val mode = body.path("mode").asText("SYNC")
        require(mode == "SYNC") { "Only synchronous storage is supported" }
        val descriptor = descriptor(body)
            .put("type", schema.text("type"))
            .put("database", database)
            .put("table", name)
            .put("mode", mode)
            .put("storage", address)
        descriptor.set<JsonNode>("schema", schema)
        val tableKey = key("table", database, name)
        return changeCatalog {
            if (!databaseIsActive(database)) throw HttpFailure(400, "An active database is required")
            if (storage.get(tableKey) != null) throw HttpFailure(400, "Table already exists")
            if (alias(database, name) != null) throw HttpFailure(400, "Name is already used by an alias")
            CatalogChange(descriptor, rows = listOf(StorageRow(tableKey, json.writeValueAsBytes(descriptor))))
        }
    }

    private fun normalizeSchema(schema: JsonNode): ObjectNode {
        val type = when (schema.text("type").uppercase()) {
            "IMMUTABLE_EDGE", "IMMUTABLEEDGE" -> "immutableEdge"
            "EDGE" -> "edge"
            else -> throw IllegalArgumentException("Unsupported edge schema")
        }
        val direction = schema.text("direction")
        val indexes = schema.optionalArray("indexes")
        if (type == "immutableEdge") {
            require(direction == "OUT" || direction == "IN") { "Immutable edges require OUT or IN" }
            require(indexes.size <= 1) { "Immutable edges support at most one index" }
        } else {
            require(direction in setOf("OUT", "IN", "BOTH")) { "Invalid edge direction" }
            require(indexes.isEmpty() && schema.optionalArray("caches").isEmpty()) {
                "Mutable edge indexes and caches are unavailable"
            }
        }
        val properties = schema.optionalArray("properties").associateBy { it.name("name") }
        require(properties.size == schema.optionalArray("properties").size) { "Duplicate property name" }
        val sourceType = schema.path("source").scalarType()
        val targetType = schema.path("target").scalarType()
        if (type == "edge") {
            require(sourceType in setOf("long", "string") && targetType in setOf("long", "string")) {
                "Mutable edge endpoints must be long or string"
            }
        }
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
        val normalizedSchema = (schema as ObjectNode).deepCopy().put("type", type)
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
        if (type == "edge" && !normalizedSchema.has("caches")) normalizedSchema.putArray("caches")
        return normalizedSchema
    }

    private fun tableDescriptor(database: String, table: String): JsonNode? =
        storage.get(key("table", database, table))?.let(json::readTree)

    fun table(database: String, table: String): JsonNode =
        tableDescriptor(database, table) ?: throw HttpFailure(404, "Unknown table")

    fun activeTable(database: String, table: String): JsonNode = changeCatalog {
        val descriptor = tableDescriptor(database, table)
            ?: alias(database, table)?.takeIf { it.path("active").asBoolean() }?.let {
                tableDescriptor(database, it.text("table"))
            }
        if (descriptor == null || !descriptor.path("active").asBoolean() || !databaseIsActive(database)) {
            throw HttpFailure(400, "No such label")
        }
        CatalogChange(descriptor)
    }

    fun updateTable(database: String, table: String, body: JsonNode): JsonNode? {
        requireManagedWritable(database)
        require(body.isObject) { "Table update must be a JSON object" }
        val active = body.requestedActive()
        val comment = body.requestedText("comment")
        require(comment == null || comment.length <= 1000) { "Comment is too long" }
        val schema = body.get("schema")?.takeUnless(JsonNode::isNull)?.let(::normalizeSchema)
        val mode = body.requestedText("mode")
        val tableKey = key("table", database, table)
        return changeCatalog {
            val current = storage.get(tableKey)?.let(json::readTree)
                ?: return@changeCatalog CatalogChange(null)
            if (schema != null && schema != normalizeSchema(current.path("schema"))) {
                throw HttpFailure(400, "Table schema changes are unavailable")
            }
            if (mode != null && mode != current.path("mode").asText()) {
                throw HttpFailure(400, "Table mode changes are unavailable")
            }
            if (active == false && hasActiveAlias(database, table)) throw HttpFailure(400, "Table has an active alias")
            updateDescriptor(tableKey, current, active, comment)
        }
    }

    fun deleteTable(database: String, table: String) {
        requireManagedWritable(database)
        val tableKey = key("table", database, table)
        changeCatalog {
            val current = storage.get(tableKey)?.let(json::readTree)
                ?: return@changeCatalog CatalogChange(Unit)
            if (current.path("active").asBoolean()) throw HttpFailure(400, "Table must be inactive before deletion")
            CatalogChange(Unit, delete = listOf(tableKey))
        }
    }

    private fun hasActiveAlias(database: String, table: String): Boolean =
        metadataRows(key("alias", database)).any { it.path("active").asBoolean() && it.text("table") == table }

    fun alias(database: String, alias: String): JsonNode? =
        storage.get(key("alias", database, alias))?.let(json::readTree)

    fun createAlias(database: String, body: JsonNode): JsonNode? {
        requireManagedWritable(database)
        val name = body.name("alias")
        val target = body.name("table")
        val aliasKey = key("alias", database, name)
        val descriptor = descriptor(body).put("database", database).put("alias", name).put("table", target)
        return changeCatalog {
            if (!databaseIsActive(database)) throw HttpFailure(400, "An active database is required")
            if (tableDescriptor(database, name) != null) throw HttpFailure(400, "Name is already used by a table")
            if (tableDescriptor(database, target) == null) throw HttpFailure(400, "Alias target table does not exist")
            if (storage.get(aliasKey) != null) return@changeCatalog CatalogChange(null)
            CatalogChange(descriptor, rows = listOf(StorageRow(aliasKey, json.writeValueAsBytes(descriptor))))
        }
    }

    fun updateAlias(database: String, alias: String, body: JsonNode): JsonNode? {
        requireManagedWritable(database)
        require(body.isObject) { "Alias update must be a JSON object" }
        val active = body.requestedActive()
        val comment = body.requestedText("comment")
        require(comment == null || comment.length <= 1000) { "Comment is too long" }
        val target = body.requestedText("table")
        require(target == null || entityName.matches(target)) { "Invalid table name" }
        val aliasKey = key("alias", database, alias)
        return changeCatalog {
            val current = storage.get(aliasKey)?.let(json::readTree)
                ?: return@changeCatalog CatalogChange(null)
            updateDescriptor(aliasKey, current, active, comment, target)
        }
    }

    fun deleteAlias(database: String, alias: String) {
        requireManagedWritable(database)
        val aliasKey = key("alias", database, alias)
        changeCatalog {
            val current = storage.get(aliasKey)?.let(json::readTree)
                ?: return@changeCatalog CatalogChange(Unit)
            if (current.path("active").asBoolean()) throw HttpFailure(400, "Alias must be inactive before deletion")
            CatalogChange(Unit, delete = listOf(aliasKey))
        }
    }

    private fun databaseIsActive(database: String): Boolean =
        storage.get(key("database", database))?.let(json::readTree)?.path("active")?.asBoolean() == true

    private fun updateDescriptor(
        key: ByteArray,
        current: JsonNode,
        active: Boolean?,
        comment: String?,
        target: String? = null,
    ): CatalogChange<JsonNode> {
        val updated = current.deepCopy<ObjectNode>().apply {
            active?.let { put("active", it) }
            comment?.let { put("comment", it) }
            target?.let { put("table", it) }
        }
        return if (updated == current) CatalogChange(updated)
        else CatalogChange(updated, rows = listOf(StorageRow(key, json.writeValueAsBytes(updated))))
    }

    private fun JsonNode.requestedActive(): Boolean? = get("active")?.takeUnless(JsonNode::isNull)?.let {
        require(it.isBoolean) { "active must be a boolean" }
        it.booleanValue()
    }

    private fun JsonNode.requestedText(field: String): String? =
        get(field)?.takeUnless(JsonNode::isNull)?.let {
            require(it.isTextual) { "$field must be a string" }
            it.textValue()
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
        val storageUri = Regex("datastore://([a-z][a-z0-9_]*)?/[a-z][a-z0-9_]*")
    }
}

internal const val MANAGED_DATABASE = "agent_store"
internal const val MANAGED_WORKSPACE_TABLE = "workspace"
internal const val MANAGED_CONVERSATION_TABLE = "conversation_turns"
internal const val MANAGED_MEMORY_TABLE = "memory_entries"
internal const val MANAGED_SESSION_TABLE = "session_checkpoints"
internal const val MANAGED_ADMISSION_TABLE = "turn_attempts"
internal const val MANAGED_TOOL_CHECKPOINT_TABLE = "turn_tool_checkpoints"

internal fun requireManagedWritable(database: String) {
    if (database == MANAGED_DATABASE) throw HttpFailure(403, "Use Agent Store APIs to change the managed database")
}

internal fun requirePublicEdgeRead(descriptor: JsonNode) {
    if (descriptor.text("database") == MANAGED_DATABASE) {
        when (descriptor.text("table")) {
            MANAGED_SESSION_TABLE -> throw HttpFailure(403, "Native session checkpoint rows are private")
            MANAGED_TOOL_CHECKPOINT_TABLE -> throw HttpFailure(403, "Tool checkpoint rows are private")
            MANAGED_ADMISSION_TABLE -> throw HttpFailure(403, "Turn attempt rows are private")
        }
    }
}

private val entityName = Regex("[a-z][a-z0-9_]{0,63}")
private val scalarTypes = setOf("string", "long", "int", "double", "float", "boolean")

internal fun JsonNode.name(field: String): String = text(field).also {
    require(entityName.matches(it)) { "Invalid $field name" }
}

internal fun JsonNode.scalarType(): String = text("type").lowercase().also {
    require(it in scalarTypes) { "Unsupported scalar type: $it" }
}

internal fun JsonNode.text(field: String): String = path(field).let {
    require(it.isTextual) { "$field must be a string" }
    it.textValue()
}

internal fun JsonNode.requiredArray(field: String): List<JsonNode> = path(field).let {
    require(it.isArray) { "$field must be an array" }
    it.toList()
}

internal fun JsonNode.optionalArray(field: String): List<JsonNode> =
    if (has(field)) requiredArray(field) else emptyList()

internal fun key(vararg parts: String): ByteArray = parts.joinToString(separator = "\u0000", postfix = "\u0000").toByteArray(UTF_8)

package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.net.URI

internal class MutableEdgeApi(
    private val storage: AgentStoreStorage,
    private val catalog: MetadataCatalog,
    private val workspaces: AgentWorkspace,
) {
    private data class EdgeEndpoints(val source: JsonNode, val target: JsonNode)
    private data class EdgeInsert(val endpoints: EdgeEndpoints, val version: Long, val payload: ByteArray)

    fun insert(descriptor: JsonNode, body: JsonNode): Any {
        requireManagedWritable(descriptor.text("database"))
        val schema = descriptor.path("schema")
        val sourceType = schema.path("source").scalarType()
        val targetType = schema.path("target").scalarType()
        val properties = schema.optionalArray("properties")
        val inserts = body.requiredArray("mutations").map {
            require(it.text("type") == "INSERT") { "Only INSERT is supported for mutable edges" }
            val edge = it.path("edge")
            val versionValue = edge.path("version")
            require(versionValue.isIntegralNumber && versionValue.canConvertToLong()) { "Invalid edge version" }
            val version = versionValue.longValue()
            val source = coerce(sourceType, edge.path("source"))
            val target = coerce(targetType, edge.path("target"))
            val input = edge.get("properties") ?: json.createObjectNode()
            require(input.isObject) { "Edge properties must be an object" }
            val typedProperties = json.createObjectNode()
            for (property in properties) {
                val name = property.name("name")
                val value = input.path(name)
                if (value.isNull || value.isMissingNode) {
                    require(property.path("nullable").asBoolean(false)) { "Missing required property: $name" }
                    typedProperties.putNull(name)
                } else {
                    typedProperties.set<JsonNode>(name, coerce(property.scalarType(), value))
                }
            }
            val payload = mutableEdgeState(version, source, target, typedProperties)
            EdgeInsert(EdgeEndpoints(source, target), version, json.writeValueAsBytes(payload))
        }

        val prefix = mutableEdgePrefix(descriptor, catalog.tenant)
        val results = inserts.groupBy(EdgeInsert::endpoints).entries
            .sortedBy { (endpoints, _) -> "${endpoints.source.asText()}:${endpoints.target.asText()}" }
            .map { (endpoints, events) ->
                val rowKey = edgeKey(prefix, sourceType, targetType, endpoints)
                // Mutations for the same pair run in version order, with input order breaking ties.
                val winner = events.sortedBy(EdgeInsert::version).last()
                mapOf(
                    "source" to endpoints.source,
                    "target" to endpoints.target,
                    "status" to insertState(rowKey, winner),
                    "count" to events.size,
                )
            }
        return mapOf("results" to results)
    }

    fun get(descriptor: JsonNode, body: JsonNode): Any {
        require(!body.hasNonNull("ranges")) { "ranges is not supported in point queries" }
        require(!body.hasNonNull("filters")) { "filters are unavailable in point queries" }
        require(body.optionalArray("features").isEmpty()) { "features are not supported in point queries" }
        val sources = body.edgePointValues("source")
        val targets = body.edgePointValues("target")
        if (descriptor.text("database") == MANAGED_DATABASE && descriptor.text("table") == MANAGED_WORKSPACE_TABLE &&
            WORKSPACE_TARGET in targets
        ) workspaces.prepareGraphSources(sources)
        val edges = if (sources.isEmpty() || targets.isEmpty()) emptyList() else readEdges(descriptor, sources, targets)
        return mapOf(
            "edges" to edges,
            "count" to edges.size,
            "total" to edges.size,
            "offset" to null,
            "hasNext" to false,
            "context" to emptyMap<String, Any>(),
        )
    }

    private fun readEdges(descriptor: JsonNode, sources: List<String>, targets: List<String>): List<JsonNode> {
        val schema = descriptor.path("schema")
        val sourceType = schema.path("source").scalarType()
        val targetType = schema.path("target").scalarType()
        val prefix = mutableEdgePrefix(descriptor, catalog.tenant)
        val sourceKeys = sources.map { scalarKey(sourceType, coerce(sourceType, json.nodeFactory.textNode(it))) }
        val targetKeys = targets.map { scalarKey(targetType, coerce(targetType, json.nodeFactory.textNode(it))) }
        return buildList {
            for (source in sourceKeys) {
                val pairPrefix = prefix + source
                for (target in targetKeys) {
                    storage.get(pairPrefix + target)?.let { add(json.readTree(it)) }
                }
            }
        }
    }

    private fun insertState(key: ByteArray, insert: EdgeInsert): String {
        repeat(32) {
            val current = storage.get(key)
            if (current != null) {
                val previousVersion = json.readTree(current).path("version").longValue()
                if (insert.version < previousVersion || current.contentEquals(insert.payload)) return "IDLE"
            }
            val row = StorageRow(key, insert.payload)
            if (storage.compareAndWrite(key, current, listOf(row))) return if (current == null) "CREATED" else "UPDATED"
        }
        throw HttpFailure(503, "Edge changed concurrently, retry the request")
    }

    private fun edgeKey(prefix: ByteArray, sourceType: String, targetType: String, endpoints: EdgeEndpoints): ByteArray =
        prefix + scalarKey(sourceType, endpoints.source) + scalarKey(targetType, endpoints.target)

    private fun coerce(type: String, value: JsonNode): JsonNode {
        require(!value.isNull && !value.isMissingNode) { "Expected a $type value" }
        val factory = json.nodeFactory
        return when {
            type == "string" -> factory.textNode(json.convertValue(value, Any::class.java).toString())
            type == "int" -> {
                val integer = if (value.isNumber) value.intValue() else {
                    val typed = indexQueryValue(type, value.asText())
                    require(typed.canConvertToInt()) { "Expected an integer in range" }
                    typed.intValue()
                }
                factory.numberNode(integer)
            }
            type == "long" && value.isNumber -> factory.numberNode(value.longValue())
            type == "boolean" -> factory.booleanNode(value.asText().toBoolean())
            else -> indexQueryValue(type, value.asText())
        }.also { scalarKey(type, it) }
    }
}

internal fun mutableEdgePrefix(descriptor: JsonNode, tenant: String): ByteArray {
    val address = URI.create(descriptor.text("storage"))
    return key(
        "edge-state", address.authority ?: "default", address.path,
        tenant, descriptor.text("database"), descriptor.text("table"),
    )
}

internal fun mutableEdgeState(version: Long, source: JsonNode, target: JsonNode, properties: JsonNode): JsonNode =
    json.createObjectNode().apply {
        put("version", version)
        set<JsonNode>("source", source)
        set<JsonNode>("target", target)
        set<JsonNode>("properties", properties)
        putObject("context")
    }

internal fun JsonNode.edgePointValues(field: String): List<String> =
    requiredArray(field).map {
        require(it.isValueNode && !it.isNull) { "$field keys must be scalar values" }
        it.asText()
    }.distinct()

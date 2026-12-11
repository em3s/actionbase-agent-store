package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.ObjectReader
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean

internal val json = ObjectMapper()
private val edgePointParameter = Regex("(source|target)(?:\\[\\d*\\])?")
internal class HttpFailure(val status: Int, message: String) : RuntimeException(message)

internal fun positiveMemberId(value: String): Long {
    val member = value.toLongOrNull()
    require(value.all { it in '0'..'9' } && member != null && member > 0) {
        "member must be a positive integer"
    }
    return member
}

fun main(args: Array<String>) {
    if (args.contentEquals(arrayOf("worker"))) {
        runAgentStoreWorker()
        return
    }
    require(args.isEmpty()) { "Expected no arguments, or worker" }
    val mode = System.getenv("ACTIONBASE_AGENT_STORE_STORAGE") ?: "memory"
    val externalRelay = when (System.getenv("ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE")) {
        null, "embedded" -> false
        "external" -> true
        else -> throw IllegalArgumentException("ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE must be embedded or external")
    }
    val relaySettings = RelaySettings.fromEnvironment(mode, required = externalRelay)
    val applyToken = if (externalRelay) {
        requireNotNull(System.getenv("ACTIONBASE_AGENT_STORE_APPLY_TOKEN")?.takeIf(String::isNotBlank)) {
            "ACTIONBASE_AGENT_STORE_APPLY_TOKEN is required in external relay mode"
        }
    } else null
    val conversationRedis = System.getenv("ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI")
    if (conversationRedis != null) {
        require(mode == "slatedb") { "Conversation reads require ACTIONBASE_AGENT_STORE_STORAGE=slatedb" }
        require(conversationRedis.isNotBlank()) { "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI must be nonblank" }
    }
    val writeSetting = System.getenv("ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED")
    require(writeSetting == null || writeSetting == "true" || writeSetting == "false") {
        "ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED must be true or false"
    }
    val conversationWrite = writeSetting == "true"
    val maxCachedTurns = if (conversationWrite) {
        require(conversationRedis != null && relaySettings != null) { "Conversation writes require Redis and Kafka configuration" }
        val value = System.getenv("ACTIONBASE_AGENT_STORE_CONVERSATION_MAX_TURNS") ?: "100"
        requireNotNull(value.toIntOrNull()?.takeIf { it in 1..10_000 }) {
            "ACTIONBASE_AGENT_STORE_CONVERSATION_MAX_TURNS must be between 1 and 10000"
        }
    } else 0
    val cacheTtlSeconds = if (conversationWrite) {
        val value = System.getenv("ACTIONBASE_AGENT_STORE_CONVERSATION_CACHE_TTL_SECONDS") ?: "3600"
        requireNotNull(value.toIntOrNull()?.takeIf { it > 0 }) {
            "ACTIONBASE_AGENT_STORE_CONVERSATION_CACHE_TTL_SECONDS must be positive"
        }
    } else 3600
    val storage = if (mode == "memory") MemoryAgentStoreStorage() else createStorage(mode)
    val executor = Executors.newVirtualThreadPerTaskExecutor()
    val server = HttpServer.create(InetSocketAddress(System.getenv("ACTIONBASE_AGENT_STORE_HOST") ?: "127.0.0.1", System.getenv("ACTIONBASE_AGENT_STORE_PORT")?.toInt() ?: 8080), 0)
    val catalog = MetadataCatalog(storage)
    catalog.installManagedSchema()
    val history = ConversationHistory(ConversationTurnTable(storage))
    val workspaces = AgentWorkspace(storage, catalog)
    val memories = AgentMemory(storage, catalog)
    val conversationHead = ConversationHead(storage, relaySettings?.let {
        KafkaConversationHead(it.bootstrapServers, it.topic, it.groupId)
    })
    val checkpointEndpoint = System.getenv(SESSION_TOKEN_SETTING)?.let { token ->
        require(token.isNotEmpty() && token.all { it in '!'..'~' }) { "$SESSION_TOKEN_SETTING must be a printable bearer token" }
        require(token != applyToken) { "Session checkpoint and relay apply tokens must be distinct" }
        SessionCheckpointEndpoint(token, storage, conversationHead)
    }
    val api = ImmutableEdgeApi(storage, catalog)
    val mutable = MutableEdgeApi(storage, catalog, workspaces)
    val conversationRead = conversationRedis?.let { ConversationRead(createConversationSources(it, storage)) }
    val ingress = if (conversationWrite) ConversationIngress(
        checkNotNull(relaySettings).bootstrapServers,
        relaySettings.topic,
        createConversationCache(checkNotNull(conversationRedis), maxCachedTurns, cacheTtlSeconds),
        cacheTtlSeconds,
    ) else null
    val admission = System.getenv(ADMISSION_TOKEN_SETTING)?.let { token ->
        require(token.isNotEmpty() && token.all { it in '!'..'~' }) { "$ADMISSION_TOKEN_SETTING must be a printable bearer token" }
        require(token != applyToken && token != System.getenv(SESSION_TOKEN_SETTING)) {
            "Turn admission, session checkpoint and relay apply tokens must be distinct"
        }
        val writer = requireNotNull(ingress) { "Turn admission requires Kafka conversation writes" }
        TurnAdmission(token, storage, catalog, workspaces, conversationHead, writer, checkpointEndpoint != null,
            configuredAdmissionLeaseMillis())
    }
    val relayFailed = AtomicBoolean(false)
    val apply: (ByteArray) -> Unit = { bytes -> applyRelayEvent(bytes, storage, api::apply) }
    val relay = relaySettings?.takeUnless { externalRelay }?.let {
        startKafkaRelay(it.bootstrapServers, it.topic, it.groupId, onFailure = { relayFailed.set(true) }, apply = apply)
    }
    val externalApply = applyToken?.let { token ->
        ExternalRelayApply(token, apply) { bytes -> applyRelayTurns(bytes, storage) }
    }
    server.executor = executor
    server.createContext("/") { exchange ->
        exchange.use {
            try {
                val response = route(
                    exchange, api, mutable, catalog, mode, relayFailed.get(), conversationRead,
                    ingress, externalApply, workspaces, memories, conversationHead, history, checkpointEndpoint, admission,
                )
                if (response is StatusResponse) {
                    val body = response.body
                    if (body == null) exchange.sendResponseHeaders(response.status, -1)
                    else exchange.respond(response.status, body)
                } else {
                    exchange.respond(200, response)
                }
            } catch (failure: HttpFailure) {
                if (failure.status == 503) exchange.responseHeaders.set("Retry-After", "1")
                exchange.respond(failure.status, mapOf("message" to failure.message))
            } catch (failure: JsonProcessingException) {
                exchange.respond(400, mapOf("message" to "Invalid JSON"))
            } catch (failure: IllegalArgumentException) {
                exchange.respond(400, mapOf("message" to failure.message))
            } catch (failure: Exception) {
                System.getLogger("ActionbaseAgentStore").log(System.Logger.Level.ERROR, "Request failed", failure)
                exchange.respond(500, mapOf("message" to "Request failed"))
            }
        }
    }
    Runtime.getRuntime().addShutdownHook(Thread {
        server.stop(2)
        executor.close()
        try {
            relay?.close()
        } finally {
            try {
                ingress?.close()
            } finally {
                try {
                    conversationRead?.close()
                } finally {
                    storage.close()
                }
            }
        }
    })
    server.start()
}

private data class RelaySettings(val bootstrapServers: String, val topic: String, val groupId: String) {
    companion object {
        fun fromEnvironment(mode: String, required: Boolean): RelaySettings? {
            val bootstrap = System.getenv("ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS")
            val topic = System.getenv("ACTIONBASE_AGENT_STORE_KAFKA_TOPIC")
            val group = System.getenv("ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID")
            if (!required && bootstrap == null && topic == null && group == null) return null
            require(mode == "slatedb") { "Kafka relay requires ACTIONBASE_AGENT_STORE_STORAGE=slatedb" }
            require(!bootstrap.isNullOrBlank()) { "ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS is required" }
            require(!topic.isNullOrBlank()) { "ACTIONBASE_AGENT_STORE_KAFKA_TOPIC is required" }
            require(!group.isNullOrBlank()) { "ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID is required" }
            return RelaySettings(bootstrap, topic, group)
        }
    }
}

private data class StatusResponse(val status: Int, val body: Any? = null)

private fun route(
    exchange: HttpExchange,
    api: ImmutableEdgeApi,
    mutable: MutableEdgeApi,
    catalog: MetadataCatalog,
    storageMode: String,
    relayFailed: Boolean,
    conversationRead: ConversationRead?,
    ingress: ConversationIngress?,
    externalApply: ExternalRelayApply?,
    workspaces: AgentWorkspace,
    memories: AgentMemory,
    conversationHead: ConversationHead,
    history: ConversationHistory,
    checkpointEndpoint: SessionCheckpointEndpoint?,
    admission: TurnAdmission?,
): Any {
    val path = exchange.requestURI.rawPath.split('/').drop(1).map { URLDecoder.decode(it.replace("+", "%2B"), UTF_8) }
    val method = exchange.requestMethod
    if (method == "GET" && path == listOf("health")) {
        if (relayFailed) throw HttpFailure(503, "Kafka relay stopped")
        return mapOf("status" to "UP")
    }
    if (path.size == 4 && path.take(3) == listOf("agent-store", "v1", "workspaces")) {
        exchange.responseHeaders.set("Cache-Control", "no-store")
        require(exchange.requestURI.rawQuery.isNullOrEmpty()) { "Unexpected query parameters" }
        return when (method) {
            "GET" -> workspaces.read(path[3])
            "PUT" -> workspaces.replace(path[3], exchange.body(conversationEventReader, MAX_WORKSPACE_JSON_BYTES))
            else -> throw HttpFailure(405, "Method not allowed")
        }
    }
    if (path.size == 4 && path.take(3) == listOf("agent-store", "v1", "memories")) {
        exchange.responseHeaders.set("Cache-Control", "no-store")
        val params = exchange.queryParameters(rejectDuplicates = true)
        return when (method) {
            "GET" -> memories.recall(path[3], params)
            "POST" -> memories.store(path[3], params, exchange.body(conversationEventReader, MAX_MEMORY_JSON_BYTES))
            "DELETE" -> memories.forget(path[3], params)
            else -> throw HttpFailure(405, "Method not allowed")
        }
    }
    if (path.size == 6 && path.take(4) == listOf("agent-store", "internal", "v1", "admission")) {
        val endpoint = admission ?: throw HttpFailure(404, "Unknown route")
        exchange.responseHeaders.set("Cache-Control", "no-store")
        if (!endpoint.authorized(exchange.requestHeaders["Authorization"]?.singleOrNull())) {
            exchange.responseHeaders.set("WWW-Authenticate", "Bearer")
            throw HttpFailure(401, "Authentication required")
        }
        val member = path[4]
        val action = path[5]
        try {
            if (action == "workspace" && method == "PUT") {
                require(exchange.requestURI.rawQuery.isNullOrEmpty()) { "Unexpected query parameters" }
                val body = exchange.body(conversationEventReader, MAX_WORKSPACE_JSON_BYTES)
                val effect = endpoint.prepareEffect(member, exchange.requestHeaders["X-Actionbase-Owner"]?.singleOrNull())
                return workspaces.replace(member, body, effect)
            }
            if (action == "memory" && (method == "POST" || method == "DELETE")) {
                val params = exchange.queryParameters(rejectDuplicates = true)
                val effect = endpoint.prepareEffect(member, exchange.requestHeaders["X-Actionbase-Owner"]?.singleOrNull())
                return if (method == "POST") {
                    memories.store(member, params, exchange.body(conversationEventReader, MAX_MEMORY_JSON_BYTES), effect)
                } else {
                    memories.forget(member, params, effect)
                }
            }
            if (method != "POST") throw HttpFailure(405, "Method not allowed")
            require(exchange.requestURI.rawQuery.isNullOrEmpty()) { "Unexpected query parameters" }
            if (relayFailed && action !in setOf("release", "stop", "receipt")) throw HttpFailure(503, "Kafka relay stopped")
            val toolCheckpoint = action == "tool-checkpoint-save" || action == "tool-checkpoint-read"
            val sessionAuthorized = (action == "tail" || action == "resume-checkpoint" || toolCheckpoint) &&
                checkpointEndpoint?.authorized(exchange.requestHeaders["X-Actionbase-Session"]?.singleOrNull()) == true
            val limit = if (toolCheckpoint) MAX_TOOL_CHECKPOINT_REQUEST_BYTES else MAX_ADMISSION_REQUEST_BYTES
            return endpoint.call(member, action, exchange.body(conversationEventReader, limit),
                sessionAuthorized)
        } catch (failure: HttpFailure) {
            throw failure
        } catch (_: JsonProcessingException) {
            throw HttpFailure(400, "Invalid turn admission JSON")
        } catch (_: IllegalArgumentException) {
            throw HttpFailure(400, "Invalid turn admission request")
        } catch (_: Exception) {
            throw HttpFailure(503, "Turn admission is temporarily unavailable")
        }
    }
    if (path.size == 6 && path.take(4) == listOf("agent-store", "internal", "v1", "sessions")) {
        val endpoint = checkpointEndpoint ?: throw HttpFailure(404, "Unknown route")
        exchange.responseHeaders.set("Cache-Control", "no-store")
        if (!endpoint.authorized(exchange.requestHeaders["Authorization"]?.singleOrNull())) {
            exchange.responseHeaders.set("WWW-Authenticate", "Bearer")
            throw HttpFailure(401, "Authentication required")
        }
        try {
            if (method == "GET" && path[5] == "checkpoint") {
                return endpoint.read(path[4], exchange.queryParameters(rejectDuplicates = true))
            }
            if (method == "GET" && path[5] == "nanobot-chain") {
                return endpoint.readNanobotChain(path[4], exchange.queryParameters(rejectDuplicates = true))
            }
            if (method == "POST" && path[5] == "turns") {
                if (admission != null) throw HttpFailure(403, "Turn admission is required")
                require(exchange.requestURI.rawQuery.isNullOrEmpty()) { "Unexpected query parameters" }
                val writer = ingress ?: throw HttpFailure(404, "Unknown route")
                if (relayFailed) throw HttpFailure(503, "Kafka relay stopped")
                val body = exchange.body(conversationEventReader, MAX_CHECKPOINT_EVENT_BYTES)
                return StatusResponse(202, writer.append(path[4], body, privateCheckpoint = true))
            }
            throw HttpFailure(404, "Unknown route")
        } catch (failure: HttpFailure) {
            throw failure
        } catch (_: JsonProcessingException) {
            throw HttpFailure(400, "Invalid native checkpoint JSON")
        } catch (_: IllegalArgumentException) {
            throw HttpFailure(400, "Invalid native checkpoint request")
        } catch (_: Exception) {
            throw HttpFailure(503, "Native checkpoint request is temporarily unavailable")
        }
    }
    if (method == "POST" && path.size == 4 && path.take(3) == listOf("agent-store", "internal", "v1") &&
        (path[3] == "apply" || path[3] == "apply-turns")
    ) {
        val endpoint = externalApply ?: throw HttpFailure(404, "Unknown route")
        if (!endpoint.authorized(exchange.requestHeaders["Authorization"]?.singleOrNull())) {
            exchange.responseHeaders.set("WWW-Authenticate", "Bearer")
            throw HttpFailure(401, "Authentication required")
        }
        endpoint.apply(exchange.bodyBytes(), batch = path[3] == "apply-turns")
        return StatusResponse(204)
    }
    if (path.size == 5 && path.take(3) == listOf("agent-store", "v1", "conversations") && path[4] == "turns") {
        if (method == "GET") {
            val reader = conversationRead ?: throw HttpFailure(404, "Unknown route")
            val traceTurn = if (ConversationTrace.enabled) {
                exchange.requestHeaders["X-Actionbase-Trace-Turn"]?.singleOrNull()
                    ?.takeIf { value -> value.all { it in '0'..'9' } }?.toLongOrNull()
            } else null
            return reader.read(path[3], exchange.queryParameters(rejectDuplicates = true), traceTurn)
        }
        if (method == "POST") {
            if (admission != null) throw HttpFailure(403, "Turn admission is required")
            val writer = ingress ?: throw HttpFailure(404, "Unknown route")
            if (relayFailed) throw HttpFailure(503, "Kafka relay stopped")
            require(exchange.requestURI.rawQuery.isNullOrEmpty()) { "Unexpected query parameters" }
            return StatusResponse(202, writer.append(path[3], exchange.body(conversationEventReader)))
        }
    }
    if (path.size == 5 && path.take(3) == listOf("agent-store", "v1", "conversations") && path[4] == "history") {
        exchange.responseHeaders.set("Cache-Control", "no-store")
        if (method != "GET") throw HttpFailure(405, "Method not allowed")
        return history.read(path[3], exchange.queryParameters(rejectDuplicates = true))
    }
    if (method == "GET" && path.size == 5 && path.take(3) ==
        listOf("agent-store", "v1", "conversations") && path[4] == "head"
    ) {
        exchange.responseHeaders.set("Cache-Control", "no-store")
        require(exchange.requestURI.rawQuery.isNullOrEmpty()) { "Unexpected query parameters" }
        return conversationHead.read(path[3])
    }
    if (method == "GET" && path == listOf("graph", "v3")) return mapOf("engine" to "v3")
    if (method == "GET" && path == listOf("graph", "v3", "datastore")) {
        return mapOf("type" to storageMode.uppercase(), "configuration" to emptyMap<String, Any>())
    }
    if (path.take(3) != listOf("graph", "v3", "databases")) throw HttpFailure(404, "Unknown route")
    if (path.size == 3 && method == "POST") return catalog.createDatabase(exchange.body())
    if (path.size == 3 && method == "GET") return catalog.databases(exchange.queryParameters()["status"])
    val database = path.getOrNull(3) ?: throw HttpFailure(404, "Unknown route")
    if (path.size == 4 && method == "GET") return catalog.database(database)
    if (path.size == 4 && method == "PUT") {
        return catalog.updateDatabase(database, exchange.body()) ?: StatusResponse(404)
    }
    if (path.size == 4 && method == "DELETE") {
        catalog.deleteDatabase(database)
        return StatusResponse(204)
    }
    if (path.getOrNull(4) == "aliases") return aliasRoute(exchange, path, database, catalog)
    if (path.getOrNull(4) != "tables") throw HttpFailure(404, "Unknown route")
    if (path.size == 5 && method == "POST") return catalog.createTable(database, exchange.body())
    if (path.size == 5 && method == "GET") return catalog.tables(database, exchange.queryParameters()["status"])
    val table = path.getOrNull(5) ?: throw HttpFailure(404, "Unknown route")
    if (path.size == 6 && method == "GET") return catalog.table(database, table)
    if (path.size == 6 && method == "PUT") {
        return catalog.updateTable(database, table, exchange.body()) ?: StatusResponse(404)
    }
    if (path.size == 6 && method == "DELETE") {
        catalog.deleteTable(database, table)
        return StatusResponse(204)
    }
    if (path.getOrNull(6) != "edges") throw HttpFailure(404, "Unknown route")
    val sync = path.size == 8 && path[7] == "sync"
    if ((path.size == 7 || sync) && method == "POST") {
        requireManagedWritable(database)
        if (sync) {
            val parameters = exchange.queryParts().groupBy({ it.first }, { it.second })
            parameters.validateOptionalBoolean("lock")
            parameters.validateOptionalBoolean("force")
        }
        val body = exchange.body()
        val descriptor = catalog.activeTable(database, table)
        return if (descriptor.text("type") == "edge") mutable.insert(descriptor, body) else api.append(descriptor, body)
    }
    if (path.size == 8 && path[7] == "get" && (method == "GET" || method == "POST")) {
        if (method == "GET") {
            val names = exchange.queryParts().mapNotNull { (name, value) ->
                value?.let { edgePointParameter.matchEntire(name)?.groupValues?.get(1) }
            }
            require("source" in names && "target" in names) { "source and target are required" }
        }
        val descriptor = catalog.activeTable(database, table)
        requirePublicEdgeRead(descriptor)
        if (descriptor.text("type") == "edge") {
            val query = if (method == "GET") exchange.edgePointQuery() else exchange.body()
            return mutable.get(descriptor, query)
        }
        throw HttpFailure(400, "point get is not supported on immutable edge tables; use scan")
    }
    if (path.size == 9 && path[7] == "scan") {
        if (method == "GET") return api.scan(database, table, path[8], exchange.queryParameters())
        if (method == "DELETE") {
            requireManagedWritable(database)
            return api.scanDelete(database, table, path[8], exchange.scanDeleteParameters())
        }
    }
    throw HttpFailure(404, "Unknown route")
}

private fun aliasRoute(exchange: HttpExchange, path: List<String>, database: String, catalog: MetadataCatalog): Any {
    val method = exchange.requestMethod
    if (path.size == 5 && method == "GET") return catalog.aliases(database, exchange.queryParameters()["status"])
    if (path.size == 5 && method == "POST") {
        return catalog.createAlias(database, exchange.body()) ?: StatusResponse(200)
    }
    if (path.size != 6) throw HttpFailure(404, "Unknown route")
    val alias = path[5]
    return when (method) {
        "GET" -> catalog.alias(database, alias) ?: StatusResponse(404)
        "PUT" -> catalog.updateAlias(database, alias, exchange.body()) ?: StatusResponse(404)
        "DELETE" -> {
            catalog.deleteAlias(database, alias)
            StatusResponse(204)
        }
        else -> throw HttpFailure(404, "Unknown route")
    }
}

private fun HttpExchange.queryParts(): List<Pair<String, String?>> =
    requestURI.rawQuery.orEmpty().split('&').filter(String::isNotEmpty).map { item ->
        val key = URLDecoder.decode(item.substringBefore('='), UTF_8)
        val value = item.indexOf('=').takeIf { it >= 0 }?.let {
            URLDecoder.decode(item.substring(it + 1), UTF_8)
        }
        key to value
    }

private fun HttpExchange.edgePointQuery(): JsonNode {
    val parts = queryParts()
    val grouped = parts.groupBy({ it.first }, { it.second })
    fun strings(name: String): List<String>? {
        grouped[name]?.let { values ->
            require(values.all { it != null }) { "Missing $name value" }
            val concrete = values.filterNotNull()
            return if (concrete.size == 1) concrete[0].splitPointValues() else concrete
        }
        grouped["$name[]"]?.let { values ->
            require(values.all { it != null }) { "Missing $name value" }
            return listOf(values.filterNotNull().joinToString(","))
        }
        val indexed = parts.mapNotNull { (key, value) ->
            val position = key.takeIf { it.startsWith("$name[") && it.endsWith("]") }
                ?.substring(name.length + 1, key.length - 1)?.toIntOrNull()
                ?: return@mapNotNull null
            position to requireNotNull(value) { "Missing $name value" }
        }.toMap().toSortedMap()
        if (indexed.isEmpty()) return null
        require(indexed.keys.toList() == (0 until indexed.size).toList()) { "Invalid $name array indexes" }
        return indexed.values.toList()
    }

    return json.createObjectNode().apply {
        for (field in listOf("source", "target", "features")) {
            strings(field)?.let { values -> putArray(field).also { array -> values.forEach { array.add(it) } } }
        }
        for (field in listOf("ranges", "filters")) {
            grouped[field]?.firstOrNull()?.let { put(field, it) }
        }
    }
}

private fun String.splitPointValues(): List<String> =
    if (isEmpty()) emptyList() else split(',').map { it.trim() }

private fun HttpExchange.scanDeleteParameters(): Map<String, String> {
    val arguments = queryParts().groupBy({ it.first }, { it.second })
    fun values(name: String): List<String?> = arguments[name] ?: arguments["$name[]"].orEmpty()
    return buildMap {
        for (name in listOf("start", "ranges")) {
            val parts = values(name)
            val value = if (parts.size <= 1) parts.firstOrNull() else parts.joinToString(",") { it.orEmpty() }
            value?.let { put(name, it) }
        }
        values("direction").firstOrNull()?.let { put("direction", it.trim { character -> character <= ' ' }) }
        values("limit").firstOrNull()?.let { put("limit", it) }
    }
}

private fun Map<String, List<String?>>.validateOptionalBoolean(name: String) {
    val values = this[name] ?: this["$name[]"] ?: return
    val first = values.first()
    if (first == null && values.size == 1) return
    val value = first?.trim { it <= ' ' }?.lowercase()
    require(value in setOf("true", "false", "on", "off", "yes", "no", "1", "0")) {
        "$name must be a boolean"
    }
}

private fun HttpExchange.queryParameters(rejectDuplicates: Boolean = false): Map<String, String> = buildMap {
    for ((key, value) in queryParts()) {
        require(!rejectDuplicates || !containsKey(key)) { "Duplicate query parameter" }
        put(key, value.orEmpty())
    }
}

private fun HttpExchange.body(reader: ObjectReader = json.reader(), maxBytes: Int = 1_048_576): JsonNode =
    requireNotNull(reader.readTree(bodyBytes(maxBytes))) { "Request body is required" }

private fun HttpExchange.bodyBytes(maxBytes: Int = 1_048_576): ByteArray = requestBody.use {
    val bytes = it.readNBytes(maxBytes + 1)
    if (bytes.size > maxBytes) throw HttpFailure(413, "Request body is too large")
    bytes
}

private fun HttpExchange.respond(status: Int, payload: Any) {
    val bytes = json.writeValueAsBytes(payload)
    responseHeaders.set("Content-Type", "application/json")
    sendResponseHeaders(status, bytes.size.toLong())
    responseBody.write(bytes)
}

package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.JsonNode
import java.io.ByteArrayOutputStream
import java.net.URI
import java.net.URISyntaxException
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.CompletableFuture

private const val APPLY_PATH = "/agent-store/internal/v1/apply"
private const val APPLY_TURNS_PATH = "/agent-store/internal/v1/apply-turns"
private const val MAX_APPLY_BYTES = 1_048_576

internal fun runAgentStoreWorker() {
    val bootstrap = workerSetting("ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS")
    val topic = workerSetting("ACTIONBASE_AGENT_STORE_KAFKA_TOPIC")
    val group = workerSetting("ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID")
    val endpoint = applyEndpoint(workerSetting("ACTIONBASE_AGENT_STORE_APPLY_URL"))
    val batchEndpoint = endpoint.resolve(APPLY_TURNS_PATH)
    val token = workerSetting("ACTIONBASE_AGENT_STORE_APPLY_TOKEN")
    require(token.all { it in '!'..'~' }) { "ACTIONBASE_AGENT_STORE_APPLY_TOKEN must be a printable bearer token" }
    val batchSize = kafkaBatchSize()
    val client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(3))
        .followRedirects(HttpClient.Redirect.NEVER)
        .proxy(HttpClient.Builder.NO_PROXY)
        .build()

    try {
        val failure = CompletableFuture<Throwable>()
        startKafkaPartitionRelay(bootstrap, topic, group, batchSize, onFailure = { failure.complete(it) }) { events ->
            if (batchSize == 1) {
                client.apply(endpoint, token, events.single())
            } else {
                applyPartition(
                    events,
                    applySingle = { client.apply(endpoint, token, it) },
                    applyTurns = { client.apply(batchEndpoint, token, it) },
                )
            }
        }.use { relay ->
            val runtime = Runtime.getRuntime()
            val shutdown = Thread({ relay.close() }, "agent-store-worker-shutdown")
            runtime.addShutdownHook(shutdown)
            try {
                throw IllegalStateException("Agent Store worker failed", failure.get())
            } finally {
                try {
                    runtime.removeShutdownHook(shutdown)
                } catch (_: IllegalStateException) {
                    // JVM shutdown has already started; the hook will close the relay.
                }
            }
        }
    } finally {
        client.shutdownNow()
    }
}

private fun kafkaBatchSize(): Int {
    val name = "ACTIONBASE_AGENT_STORE_KAFKA_BATCH_SIZE"
    val configured = System.getenv(name) ?: return 1
    val size = configured.toIntOrNull()
    require(size != null && size in 1..MAX_KAFKA_BATCH_SIZE) { "$name must be between 1 and $MAX_KAFKA_BATCH_SIZE" }
    return size
}

private fun HttpClient.apply(endpoint: URI, token: String, body: ByteArray) {
    val request = HttpRequest.newBuilder(endpoint)
        .timeout(Duration.ofSeconds(WORKER_APPLY_TIMEOUT_SECONDS))
        .header("Authorization", "Bearer $token")
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofByteArray(body))
        .build()
    val events = ConversationTrace.events(body)
    events.forEach { event ->
        event.record("Streaming worker", "apply.request") {
            mapOf("path" to endpoint.path, "batchSize" to events.size)
        }
    }
    val startedAt = System.nanoTime()
    var status: Int? = null
    try {
        val response = send(request, HttpResponse.BodyHandlers.ofInputStream())
        status = response.statusCode()
        response.body().use {
            check(status == 204) { "Internal apply returned HTTP $status" }
        }
    } finally {
        val duration = elapsedMillis(startedAt)
        events.forEach { event ->
            event.record("Streaming worker", "apply.http") {
                mapOf(
                    "path" to endpoint.path,
                    "batchSize" to events.size,
                    "status" to (status ?: "unavailable"),
                    "durationMs" to duration,
                )
            }
        }
    }
}

private fun applyPartition(
    events: List<ByteArray>,
    applySingle: (ByteArray) -> Unit,
    applyTurns: (ByteArray) -> Unit,
) {
    val parsed = events.map { bytes ->
        val payload: JsonNode = try {
            conversationEventReader.readTree(bytes)
        } catch (_: JsonProcessingException) {
            throw IllegalArgumentException("Kafka event is not valid JSON")
        }
        require(payload.isObject) { "Kafka event must be an object" }
        bytes.takeIf { payload.path("kind").textValue() == "conversation" }
    }
    val batch = ByteArrayOutputStream()
    fun flush() {
        if (batch.size() == 0) return
        batch.write(']'.code)
        applyTurns(batch.toByteArray())
        batch.reset()
    }
    for ((index, turn) in parsed.withIndex()) {
        if (turn == null || turn.size > MAX_APPLY_BYTES - 2) {
            flush()
            applySingle(events[index])
            continue
        }
        // Reserve a comma or opening bracket, plus the closing bracket.
        if (batch.size() + turn.size + 2 > MAX_APPLY_BYTES) flush()
        batch.write(if (batch.size() == 0) '['.code else ','.code)
        batch.write(turn)
    }
    flush()
}

private fun workerSetting(name: String): String =
    requireNotNull(System.getenv(name)?.takeUnless { it.isBlank() }) { "$name is required" }

private fun applyEndpoint(value: String): URI {
    val uri = try {
        URI(value)
    } catch (_: URISyntaxException) {
        throw IllegalArgumentException("ACTIONBASE_AGENT_STORE_APPLY_URL must be a valid URL")
    }
    val host = uri.host?.lowercase()
    val scheme = uri.scheme?.lowercase()
    val loopback = host in setOf("localhost", "127.0.0.1", "[::1]", "::1")
    require(host != null && uri.rawUserInfo == null && uri.rawQuery == null && uri.rawFragment == null &&
        (uri.port == -1 || uri.port in 1..65535) &&
        (scheme == "https" || (scheme == "http" && loopback)) &&
        uri.rawPath in setOf("", "/", APPLY_PATH)
    ) { "ACTIONBASE_AGENT_STORE_APPLY_URL must be HTTPS or loopback HTTP at the internal apply endpoint" }
    return uri.resolve(APPLY_PATH)
}

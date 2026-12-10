package com.kakao.actionbase.agentstore

import java.net.URI
import java.net.URISyntaxException
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.CompletableFuture

private const val APPLY_PATH = "/agent-store/internal/v1/apply"

internal fun runAgentStoreWorker() {
    val bootstrap = workerSetting("ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS")
    val topic = workerSetting("ACTIONBASE_AGENT_STORE_KAFKA_TOPIC")
    val group = workerSetting("ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID")
    val endpoint = applyEndpoint(workerSetting("ACTIONBASE_AGENT_STORE_APPLY_URL"))
    val token = workerSetting("ACTIONBASE_AGENT_STORE_APPLY_TOKEN")
    require(token.all { it in '!'..'~' }) { "ACTIONBASE_AGENT_STORE_APPLY_TOKEN must be a printable bearer token" }
    val client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(3))
        .followRedirects(HttpClient.Redirect.NEVER)
        .proxy(HttpClient.Builder.NO_PROXY)
        .build()

    try {
        val failure = CompletableFuture<Throwable>()
        startKafkaRelay(bootstrap, topic, group, onFailure = { failure.complete(it) }) { event ->
            val request = HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer $token")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(event))
                .build()
            val response = client.send(request, HttpResponse.BodyHandlers.ofInputStream())
            response.body().use {
                check(response.statusCode() == 204) { "Internal apply returned HTTP ${response.statusCode()}" }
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

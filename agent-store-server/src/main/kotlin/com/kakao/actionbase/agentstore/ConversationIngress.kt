package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.serialization.ByteArraySerializer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.Duration
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

internal val conversationEventReader = json.reader()
    .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
    .with(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)

internal class ConversationIngress(
    bootstrapServers: String,
    private val topic: String,
    private val cache: ConversationCache,
    private val cacheTtlSeconds: Int,
) : AutoCloseable {
    private val producer = KafkaProducer(
        mapOf(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
            ProducerConfig.ACKS_CONFIG to "all",
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
            ProducerConfig.MAX_BLOCK_MS_CONFIG to 3_000L,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG to 3_000,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG to 5_000,
            ProducerConfig.LINGER_MS_CONFIG to 0,
        ),
        ByteArraySerializer(),
        ByteArraySerializer(),
    )

    fun append(member: String, body: JsonNode, privateCheckpoint: Boolean = false): Map<String, Any> {
        val memberId = positiveMemberId(member)
        val event = ConversationEvent.fromRequest(memberId, body, privateCheckpoint)
        val bytes = event.encode()
        if (event.checkpoint != null && bytes.size > MAX_CHECKPOINT_EVENT_BYTES) {
            throw HttpFailure(413, "Native checkpoint event is too large")
        }
        val record = ProducerRecord(topic, memberId.toString().toByteArray(UTF_8), bytes)
        val trace = event.trace()
        trace.record("Actionbase", "append")
        val publishingAt = System.nanoTime()
        fun acknowledgementUnavailable(): Nothing {
            trace.record("Kafka", "publish.ack") {
                mapOf("status" to "unavailable", "durationMs" to elapsedMillis(publishingAt))
            }
            throw HttpFailure(503, "Kafka acknowledgement is unavailable")
        }
        val acknowledgement = try {
            producer.send(record).get(5, TimeUnit.SECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            acknowledgementUnavailable()
        } catch (_: ExecutionException) {
            acknowledgementUnavailable()
        } catch (_: TimeoutException) {
            acknowledgementUnavailable()
        } catch (_: KafkaException) {
            acknowledgementUnavailable()
        }
        trace.record("Kafka", "publish.ack") {
            mapOf(
                "status" to "acknowledged",
                "partition" to acknowledgement.partition(),
                "offset" to acknowledgement.offset(),
                "durationMs" to elapsedMillis(publishingAt),
            )
        }
        val cachingAt = System.nanoTime()
        val cached = try {
            cache.append(memberId, event.turnNumber, if (event.checkpoint == null) bytes else event.encode(includeCheckpoint = false))
        } catch (_: Exception) {
            trace.record("Redis", "cache.append") {
                mapOf("status" to "failed", "durationMs" to elapsedMillis(cachingAt))
            }
            throw HttpFailure(503, "Redis cache update failed after Kafka acknowledgement")
        }
        trace.record("Redis", "cache.append") {
            mapOf(
                "status" to if (cached) "cached" else "outside-window",
                "configuredTtlSeconds" to cacheTtlSeconds,
                "durationMs" to elapsedMillis(cachingAt),
            )
        }
        return mapOf("eventId" to event.eventId, "cached" to cached)
    }

    override fun close() {
        try {
            producer.close(Duration.ofSeconds(5))
        } finally {
            cache.close()
        }
    }
}

internal fun canonicalAdmissionEvent(member: Long, body: JsonNode, checkpointsEnabled: Boolean): JsonNode {
    val checkpoint = body.has("checkpoint")
    if (checkpoint && !checkpointsEnabled) throw HttpFailure(409, "Native checkpoint submission is disabled")
    val event = ConversationEvent.fromRequest(member, body, checkpoint)
    val encoded = event.encode()
    if (encoded.size > MAX_CHECKPOINT_EVENT_BYTES) throw HttpFailure(413, "Admitted event is too large")
    val canonical = conversationEventReader.readTree(encoded) as com.fasterxml.jackson.databind.node.ObjectNode
    canonical.remove(listOf("kind", "memberId"))
    return canonical
}

internal fun pendingConversationTurn(
    bytes: ByteArray,
    memberId: Long,
    turn: Long? = null,
    eventId: String? = null,
    expected: JsonNode? = null,
): Long {
    val payload: JsonNode = conversationEventReader.readTree(bytes)
    require(payload.isObject) { "Kafka event must be an object" }
    if (!payload.has("kind")) return 0L
    val event = ConversationEvent.fromEnvelope(payload)
    return if (event.memberId == memberId && (turn == null || event.turnNumber == turn) &&
        (eventId == null || event.eventId == eventId) &&
        (expected == null || event.encode().contentEquals(
            ConversationEvent.fromRequest(memberId, expected, expected.has("checkpoint")).encode()
        ))
    ) event.turnNumber else 0L
}

internal fun applyRelayEvent(
    bytes: ByteArray,
    storage: AgentStoreStorage,
    defaultApply: (ByteArray) -> Unit,
) {
    val payload: JsonNode = conversationEventReader.readTree(bytes)
    require(payload.isObject) { "Kafka event must be an object" }
    if (!payload.has("kind")) {
        defaultApply(bytes)
        return
    }
    val event = ConversationEvent.fromEnvelope(payload)
    val writes = event.immutableWrites(ConversationTurnTable(storage), SessionCheckpointTable(storage))
    persistTurns(listOf(event)) {
        if (writes.size == 1) {
            val write = writes.single()
            if (storage.writeOnce(write.marker, listOf(write.row), requireUnchangedRows = true)) "durable" else "replayed"
        } else {
            storage.writeImmutableBatch(writes)
            "durable"
        }
    }
}

internal fun applyRelayTurns(bytes: ByteArray, storage: AgentStoreStorage) {
    val payload: JsonNode = conversationEventReader.readTree(bytes)
    require(payload.isArray && payload.size() in 1..64) { "Apply turns requires an array of 1 to 64 events" }
    val events = payload.map { ConversationEvent.fromEnvelope(it) }
    val table = ConversationTurnTable(storage)
    val checkpoints = SessionCheckpointTable(storage)
    val writes = events.flatMap { it.immutableWrites(table, checkpoints) }
    persistTurns(events) {
        storage.writeImmutableBatch(writes)
        "durable"
    }
}

private inline fun persistTurns(events: List<ConversationEvent>, persist: () -> String) {
    val startedAt = System.nanoTime()
    var status = "failed"
    try {
        status = persist()
    } finally {
        if (ConversationTrace.enabled) {
            val duration = elapsedMillis(startedAt)
            events.forEach { event ->
                event.trace().record("SlateDB", "persist") {
                    mapOf("status" to status, "batchSize" to events.size, "durationMs" to duration)
                }
            }
        }
    }
}

private data class ConversationEvent(
    val eventId: String,
    val memberId: Long,
    val turnNumber: Long,
    val payload: JsonNode,
    val checkpoint: NativeCheckpoint?,
) {
    fun trace(): ConversationTraceEvent = ConversationTraceEvent(memberId, eventId, turnNumber)

    fun immutableWrites(table: ConversationTurnTable, checkpoints: SessionCheckpointTable): List<ImmutableWrite> {
        val encoded = encode()
        val marker = table.eventMarker(memberId, eventId, MessageDigest.getInstance("SHA-256").digest(encoded))
        val turn = table.write(memberId, ConversationTurn(eventId, turnNumber, payload.canonicalPayload()), marker)
        val native = checkpoint ?: return listOf(turn)
        return listOf(turn, ImmutableWrite(marker, checkpoints.row(memberId, turnNumber, eventId, native)))
    }

    fun encode(includeCheckpoint: Boolean = true): ByteArray = json.writeValueAsBytes(
        json.createObjectNode().apply {
            put("eventId", eventId)
            put("kind", "conversation")
            put("memberId", memberId)
            set<JsonNode>("payload", payload.canonicalPayload())
            put("turnNumber", turnNumber)
            if (includeCheckpoint && checkpoint != null) set<JsonNode>("checkpoint", checkpoint.jsonValue())
        },
    )

    companion object {
        private val requestFields = setOf("eventId", "turnNumber", "payload")
        private val envelopeFields = requestFields + setOf("kind", "memberId")

        fun fromRequest(memberId: Long, body: JsonNode, privateCheckpoint: Boolean): ConversationEvent {
            val fields = if (privateCheckpoint) requestFields + "checkpoint" else requestFields
            require(body.isObject && body.fieldNames().asSequence().toSet() == fields) { "Invalid conversation request" }
            return fromBody(memberId, body)
        }

        fun fromEnvelope(body: JsonNode): ConversationEvent {
            require(body.isObject &&
                body.fieldNames().asSequence().toSet() == (if (body.has("checkpoint")) envelopeFields + "checkpoint" else envelopeFields) &&
                body.path("kind").textValue() == "conversation"
            ) {
                "Invalid conversation event envelope"
            }
            return fromBody(body.positiveLong("memberId"), body)
        }

        private fun fromBody(memberId: Long, body: JsonNode): ConversationEvent {
            val id = body.path("eventId").textValue()
            require(id != null && conversationEventIdPattern.matches(id)) { "Invalid conversation event ID" }
            val payload = body.path("payload")
            val checkpoint = body.get("checkpoint")?.let(NativeCheckpoint::parse)
            require(checkpoint == null || payload.path("runtime").textValue() == checkpoint.runtime) {
                "Native checkpoint runtime does not match the conversation"
            }
            return ConversationEvent(id, memberId, body.positiveLong("turnNumber"), payload, checkpoint)
        }

        private fun JsonNode.positiveLong(field: String): Long {
            val value = path(field)
            require(value.isIntegralNumber && value.canConvertToLong() && value.longValue() > 0) {
                "$field must be a positive integer"
            }
            return value.longValue()
        }
    }
}

internal fun JsonNode.canonicalPayload(): JsonNode = when {
    isObject -> json.createObjectNode().also { sorted ->
        fieldNames().asSequence().sorted().forEach { field ->
            sorted.set<JsonNode>(field, path(field).canonicalPayload())
        }
    }
    isArray -> json.createArrayNode().also { array -> forEach { array.add(it.canonicalPayload()) } }
    isNumber -> json.nodeFactory.numberNode(decimalValue().stripTrailingZeros())
    else -> this
}

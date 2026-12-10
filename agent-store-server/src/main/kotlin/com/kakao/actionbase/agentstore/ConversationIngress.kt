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

    fun append(member: String, body: JsonNode): Any {
        val memberId = member.toLongOrNull()
        require(member.all { it in '0'..'9' } && memberId != null && memberId > 0) { "member must be a positive integer" }
        val event = ConversationEvent.fromRequest(memberId, body)
        val bytes = event.encode()
        val record = ProducerRecord(topic, memberId.toString().toByteArray(UTF_8), bytes)
        try {
            producer.send(record).get(5, TimeUnit.SECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            throw HttpFailure(503, "Kafka acknowledgement is unavailable")
        } catch (_: ExecutionException) {
            throw HttpFailure(503, "Kafka acknowledgement is unavailable")
        } catch (_: TimeoutException) {
            throw HttpFailure(503, "Kafka acknowledgement is unavailable")
        } catch (_: KafkaException) {
            throw HttpFailure(503, "Kafka acknowledgement is unavailable")
        }
        val cached = try {
            cache.append(memberId, event.turnNumber, bytes)
        } catch (_: Exception) {
            throw HttpFailure(503, "Redis cache update failed after Kafka acknowledgement")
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
    val write = ConversationEvent.fromEnvelope(payload).immutableWrite()
    storage.writeOnce(write.marker, listOf(write.row), requireUnchangedRows = true)
}

internal fun applyRelayTurns(bytes: ByteArray, storage: AgentStoreStorage) {
    val payload: JsonNode = conversationEventReader.readTree(bytes)
    require(payload.isArray && payload.size() in 1..64) { "Apply turns requires an array of 1 to 64 events" }
    val events = payload.map { ConversationEvent.fromEnvelope(it).immutableWrite() }
    storage.writeImmutableBatch(events)
}

private data class ConversationEvent(val eventId: String, val memberId: Long, val turnNumber: Long, val payload: JsonNode) {
    fun immutableWrite(): ImmutableWrite {
        val encoded = encode()
        val markerKey = ("conversation-event\u0000" + eventId + "\u0000").toByteArray(UTF_8)
        val marker = StorageRow(markerKey, MessageDigest.getInstance("SHA-256").digest(encoded))
        val row = StorageRow(conversationKey(memberId, turnNumber), encoded)
        return ImmutableWrite(marker, row)
    }

    fun encode(): ByteArray = json.writeValueAsBytes(
        json.createObjectNode().apply {
            put("eventId", eventId)
            put("kind", "conversation")
            put("memberId", memberId)
            set<JsonNode>("payload", payload.canonicalPayload())
            put("turnNumber", turnNumber)
        },
    )

    companion object {
        private val idPattern = Regex("[a-zA-Z0-9._:-]{1,128}")
        private val requestFields = setOf("eventId", "turnNumber", "payload")
        private val envelopeFields = requestFields + setOf("kind", "memberId")

        fun fromRequest(memberId: Long, body: JsonNode): ConversationEvent {
            require(body.isObject && body.fieldNames().asSequence().toSet() == requestFields) { "Invalid conversation request" }
            return fromBody(memberId, body)
        }

        fun fromEnvelope(body: JsonNode): ConversationEvent {
            require(body.isObject &&
                body.fieldNames().asSequence().toSet() == envelopeFields &&
                body.path("kind").textValue() == "conversation"
            ) {
                "Invalid conversation event envelope"
            }
            return fromBody(body.positiveLong("memberId"), body)
        }

        private fun fromBody(memberId: Long, body: JsonNode): ConversationEvent {
            val id = body.path("eventId").textValue()
            require(id != null && idPattern.matches(id)) { "Invalid conversation event ID" }
            return ConversationEvent(id, memberId, body.positiveLong("turnNumber"), body.path("payload"))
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

private fun JsonNode.canonicalPayload(): JsonNode = when {
    isObject -> json.createObjectNode().also { sorted ->
        fieldNames().asSequence().sorted().forEach { field ->
            sorted.set<JsonNode>(field, path(field).canonicalPayload())
        }
    }
    isArray -> json.createArrayNode().also { array -> forEach { array.add(it.canonicalPayload()) } }
    isNumber -> json.nodeFactory.numberNode(decimalValue().stripTrailingZeros())
    else -> this
}

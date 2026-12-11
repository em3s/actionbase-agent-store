package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import java.time.Duration

internal class ConversationHead(
    storage: AgentStoreStorage,
    private val queue: KafkaConversationHead?,
) {
    private val turns = ConversationTurnTable(storage)

    fun awaiting(memberId: Long, turn: Long, eventId: String): Boolean =
        queue?.pending(memberId, turn, eventId) == turn

    fun awaitingExact(memberId: Long, turn: Long, eventId: String, expected: JsonNode): Boolean =
        queue?.pending(memberId, turn, eventId, expected) == turn

    fun read(member: String): Map<String, Long> {
        val memberId = positiveMemberId(member)
        // A relay commits only after applying durable rows. Read those rows after observing
        // the offset snapshot so a concurrent commit cannot hide a turn from both sources.
        val accepted = queue?.pending(memberId) ?: 0L
        return mapOf("throughTurn" to maxOf(accepted, turns.head(memberId)))
    }
}

internal class KafkaConversationHead(bootstrapServers: String, private val topic: String, groupId: String) {
    private val config = mapOf(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
        ConsumerConfig.GROUP_ID_CONFIG to groupId,
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
        ConsumerConfig.ISOLATION_LEVEL_CONFIG to "read_committed",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "none",
        ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG to false,
        ConsumerConfig.FETCH_MAX_BYTES_CONFIG to MAX_RECOVERY_BYTES,
        ConsumerConfig.MAX_POLL_RECORDS_CONFIG to 64,
    )

    fun pending(memberId: Long, turn: Long? = null, eventId: String? = null, expected: JsonNode? = null): Long {
        val started = System.nanoTime()
        fun remaining(): Duration {
            val nanos = RECOVERY_TIME.toNanos() - (System.nanoTime() - started)
            check(nanos > 0) { "Kafka recovery deadline elapsed" }
            return Duration.ofNanos(nanos)
        }

        var consumer: KafkaConsumer<ByteArray, ByteArray>? = null
        try {
            val reader = KafkaConsumer(config, ByteArrayDeserializer(), ByteArrayDeserializer())
            consumer = reader
            val partitions = reader.partitionsFor(topic, remaining())
                .map { TopicPartition(it.topic(), it.partition()) }.toSet()
            check(partitions.isNotEmpty() && partitions.size <= MAX_PARTITIONS) { "Invalid Kafka recovery partitions" }
            val committed = reader.committed(partitions, remaining())
            val ends = reader.endOffsets(partitions, remaining())
            val beginnings = reader.beginningOffsets(partitions, remaining())
            val pending = mutableMapOf<TopicPartition, Long>()
            var budget = MAX_RECOVERY_RECORDS
            for (partition in partitions) {
                val first = committed[partition]?.offset() ?: 0L
                val end = ends.getValue(partition)
                check(first in beginnings.getValue(partition)..end) { "Kafka recovery offset gap" }
                val count = end - first
                check(count <= budget) { "Kafka recovery backlog exceeds bound" }
                budget -= count
                if (count > 0) pending[partition] = first
            }
            if (pending.isEmpty()) return 0L

            reader.assign(pending.keys.toList())
            pending.forEach { (partition, offset) -> reader.seek(partition, offset) }
            var head = 0L
            var readBytes = 0L
            while (pending.isNotEmpty()) {
                val records = reader.poll(minOf(remaining(), Duration.ofMillis(200)))
                for (partition in records.partitions()) {
                    var next = pending[partition] ?: continue
                    val end = ends.getValue(partition)
                    for (record in records.records(partition)) {
                        if (record.offset() >= end) break
                        check(record.offset() == next) { "Kafka recovery offset gap" }
                        val value = checkNotNull(record.value()) { "Kafka recovery requires event data" }
                        readBytes += value.size.toLong() + maxOf(0, record.serializedKeySize())
                        check(readBytes <= MAX_RECOVERY_BYTES) { "Kafka recovery bytes exceed bound" }
                        head = maxOf(head, pendingConversationTurn(value, memberId, turn, eventId, expected))
                        next++
                        remaining()
                    }
                    if (next == end) {
                        pending.remove(partition)
                        reader.pause(listOf(partition))
                    } else {
                        pending[partition] = next
                    }
                }
            }
            return head
        } catch (_: Exception) {
            throw HttpFailure(503, "Conversation head is temporarily unavailable")
        } finally {
            runCatching { consumer?.close(Duration.ZERO) }
        }
    }

    companion object {
        private val RECOVERY_TIME = Duration.ofSeconds(3)
        private const val MAX_PARTITIONS = 128
        private const val MAX_RECOVERY_RECORDS = 1_024L
        private const val MAX_RECOVERY_BYTES = 8 * 1024 * 1024
    }
}

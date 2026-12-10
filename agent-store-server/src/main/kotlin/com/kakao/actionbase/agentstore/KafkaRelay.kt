package com.kakao.actionbase.agentstore

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.errors.WakeupException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean

internal const val MAX_KAFKA_BATCH_SIZE = 64
internal const val WORKER_APPLY_TIMEOUT_SECONDS = 10L

/**
 * The callback must acknowledge only durable applications, including successful replays.
 * A rejected event stops this worker so no later offset can skip it.
 */
fun startKafkaRelay(
    bootstrapServers: String,
    topic: String,
    groupId: String,
    onFailure: (Throwable) -> Unit = {},
    apply: (ByteArray) -> Unit,
): AutoCloseable =
    startKafkaPartitionRelay(bootstrapServers, topic, groupId, 1, onFailure) { apply(it.single()) }

/** Applies an ordered partition slice before acknowledging its offsets. */
internal fun startKafkaPartitionRelay(
    bootstrapServers: String,
    topic: String,
    groupId: String,
    batchSize: Int,
    onFailure: (Throwable) -> Unit,
    apply: (List<ByteArray>) -> Unit,
): AutoCloseable {
    require(batchSize in 1..MAX_KAFKA_BATCH_SIZE)
    val config = mapOf(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
        ConsumerConfig.GROUP_ID_CONFIG to groupId,
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
        ConsumerConfig.ISOLATION_LEVEL_CONFIG to "read_committed",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
        ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG to false,
        ConsumerConfig.MAX_POLL_RECORDS_CONFIG to batchSize,
        // A poll of generic events can require one HTTP request per event.
        ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG to
            maxOf(300_000, (batchSize * WORKER_APPLY_TIMEOUT_SECONDS * 1_000).toInt() + 30_000),
    )
    val consumer = KafkaConsumer(config, ByteArrayDeserializer(), ByteArrayDeserializer())
    val stopping = AtomicBoolean(false)
    val worker = Thread({
        try {
            consumer.subscribe(listOf(topic))
            while (!stopping.get()) {
                val polled = consumer.poll(Duration.ofMillis(250))
                for (partition in polled.partitions()) {
                    if (stopping.get()) break
                    val records = polled.records(partition)
                    val traced = if (ConversationTrace.enabled) {
                        records.mapNotNull { record ->
                            ConversationTrace.events(record.value()).singleOrNull()?.let { it to record.offset() }
                        }
                    } else emptyList()
                    val nextOffset = records.last().offset() + 1
                    traced.forEach { (event, offset) ->
                        event.record("Kafka", "consume") {
                            mapOf("partition" to partition.partition(), "offset" to offset, "batchSize" to records.size)
                        }
                    }
                    try {
                        apply(records.map { requireNotNull(it.value()) { "Kafka event value is required" } })
                        consumer.commitSync(mapOf(partition to OffsetAndMetadata(nextOffset)))
                    } catch (failure: WakeupException) {
                        throw failure
                    } catch (failure: Exception) {
                        throw IllegalStateException("Kafka apply failed at $partition from offset ${records.first().offset()}", failure)
                    }
                    traced.forEach { (event, offset) ->
                        event.record("Kafka", "offset.commit") {
                            mapOf("partition" to partition.partition(), "offset" to offset, "nextOffset" to nextOffset)
                        }
                    }
                }
            }
        } catch (failure: Throwable) {
            if (!stopping.get() || failure !is WakeupException) {
                System.err.println("Kafka relay stopped: ${failure.message}")
                onFailure(failure)
            }
        } finally {
            consumer.close(Duration.ofSeconds(5))
        }
    }, "agent-store-kafka-relay")
    worker.start()
    return AutoCloseable {
        if (stopping.compareAndSet(false, true)) consumer.wakeup()
        if (Thread.currentThread() != worker) worker.join()
    }
}

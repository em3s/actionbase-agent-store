package com.kakao.actionbase.agentstore

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.WakeupException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean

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
): AutoCloseable {
    val config = mapOf(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
        ConsumerConfig.GROUP_ID_CONFIG to groupId,
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
        ConsumerConfig.ISOLATION_LEVEL_CONFIG to "read_committed",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
        ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG to false,
        ConsumerConfig.MAX_POLL_RECORDS_CONFIG to 1,
    )
    val consumer = KafkaConsumer(config, ByteArrayDeserializer(), ByteArrayDeserializer())
    val stopping = AtomicBoolean(false)
    val worker = Thread({
        try {
            consumer.subscribe(listOf(topic))
            while (!stopping.get()) {
                for (record in consumer.poll(Duration.ofMillis(250))) {
                    if (stopping.get()) break
                    val partition = TopicPartition(record.topic(), record.partition())
                    try {
                        apply(requireNotNull(record.value()) { "Kafka event value is required" })
                        consumer.commitSync(mapOf(partition to OffsetAndMetadata(record.offset() + 1)))
                    } catch (failure: WakeupException) {
                        throw failure
                    } catch (failure: Exception) {
                        throw IllegalStateException("Kafka apply failed at $partition offset ${record.offset()}", failure)
                    }
                }
            }
        } catch (failure: Exception) {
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

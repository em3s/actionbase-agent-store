package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Path
import java.nio.file.StandardOpenOption.APPEND
import java.nio.file.StandardOpenOption.CREATE
import java.nio.file.StandardOpenOption.WRITE
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

internal val conversationEventIdPattern = Regex("[a-zA-Z0-9._:-]{1,128}")

internal data class ConversationTraceEvent(val memberId: Long, val eventId: String, val turnNumber: Long) {
    fun record(component: String, action: String, detail: () -> Map<String, Any> = { emptyMap() }) {
        ConversationTrace.record(component, action, memberId, eventId) {
            detail() + ("turnNumber" to turnNumber)
        }
    }
}

/** Opt-in, best-effort trace for a local demo. File I/O stays off the request and relay threads. */
internal object ConversationTrace {
    private val sink = try {
        System.getenv("ACTIONBASE_AGENT_STORE_TRACE_FILE")?.takeIf(String::isNotBlank)?.let { TraceSink(Path.of(it)) }
    } catch (_: Exception) {
        null
    }

    val enabled: Boolean get() = sink != null

    fun record(
        component: String,
        action: String,
        memberId: Long,
        eventId: String? = null,
        at: Long = System.currentTimeMillis(),
        detail: () -> Map<String, Any>,
    ) {
        val writer = sink ?: return
        try {
            writer.add(buildMap {
                put("at", at)
                put("component", component)
                put("action", action)
                put("memberId", memberId.toString())
                if (eventId != null) put("eventId", eventId)
                put("detail", detail())
            })
        } catch (_: Exception) {
            // Tracing must never change the application result.
        }
    }

    fun events(bytes: ByteArray?): List<ConversationTraceEvent> {
        if (sink == null || bytes == null) return emptyList()
        return try {
            val body: JsonNode = conversationEventReader.readTree(bytes)
            if (body.isArray) body.mapNotNull(::event) else listOfNotNull(event(body))
        } catch (_: Exception) {
            emptyList()
        }
    }

    private fun event(body: JsonNode): ConversationTraceEvent? {
        if (body.path("kind").textValue() != "conversation") return null
        val member = body.path("memberId")
        val turn = body.path("turnNumber")
        val id = body.path("eventId").textValue() ?: return null
        if (!member.isIntegralNumber || !member.canConvertToLong() || member.longValue() <= 0 ||
            !turn.isIntegralNumber || !turn.canConvertToLong() || turn.longValue() <= 0 ||
            !conversationEventIdPattern.matches(id)
        ) return null
        return ConversationTraceEvent(member.longValue(), id, turn.longValue())
    }

    private class TraceSink(private val path: Path) {
        private val pending = ArrayBlockingQueue<Map<String, Any>>(2048)
        private val stopping = AtomicBoolean(false)
        private val writer = Thread.ofPlatform().daemon(true).name("conversation-trace").unstarted(::write)

        init {
            Runtime.getRuntime().addShutdownHook(Thread({
                stopping.set(true)
                writer.join(1_000)
            }, "conversation-trace-shutdown"))
            writer.start()
        }

        fun add(entry: Map<String, Any>) {
            pending.offer(entry)
        }

        private fun write() {
            while (!stopping.get() || pending.isNotEmpty()) {
                val first = pending.poll(100, TimeUnit.MILLISECONDS) ?: continue
                val entries = mutableListOf(first)
                pending.drainTo(entries, 31)
                try {
                    val lines = entries.joinToString(separator = "\n", postfix = "\n", transform = json::writeValueAsString)
                    val bytes = ByteBuffer.wrap(lines.toByteArray(Charsets.UTF_8))
                    FileChannel.open(path, CREATE, WRITE, APPEND).use { channel ->
                        channel.lock().use {
                            while (bytes.hasRemaining()) channel.write(bytes)
                        }
                    }
                } catch (_: Exception) {
                    // A missing or unwritable destination must not affect the service.
                }
            }
        }
    }
}

internal fun elapsedMillis(startedAt: Long, endedAt: Long = System.nanoTime()): Double =
    (endedAt - startedAt) / 1_000_000.0

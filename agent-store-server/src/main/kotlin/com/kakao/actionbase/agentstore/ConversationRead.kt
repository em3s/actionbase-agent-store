package com.kakao.actionbase.agentstore

import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

internal class ConversationRead(private val sources: ConversationSources) : AutoCloseable {
    private data class ReadResult(val rows: List<ConversationTurn>, val completedAt: Long)

    private val hotReads = readExecutor("conversation-redis")
    private val durableReads = readExecutor("conversation-slatedb")

    @JvmOverloads
    fun read(member: String, params: Map<String, String>, traceTurn: Long? = null): Map<String, List<ConversationTurn>> {
        require(params.keys == setOf("limit", "throughTurn")) { "limit and throughTurn are required" }
        val memberId = positiveLong(member, "member")
        val limit = positiveLong(params.getValue("limit"), "limit")
        require(limit <= 100) { "limit must be between 1 and 100" }
        val through = positiveLong(params.getValue("throughTurn"), "throughTurn")
        val from = maxOf(1L, through - limit + 1)
        val readId = if (ConversationTrace.enabled) UUID.randomUUID().toString() else ""
        val startedAt = System.nanoTime()
        val wallStart = System.currentTimeMillis()
        fun traceRead(component: String, action: String, endedAt: Long, detail: () -> Map<String, Any>) {
            val timestamp = wallStart + elapsedMillis(startedAt, endedAt).toLong()
            ConversationTrace.record(component, action, memberId, at = timestamp) {
                buildMap {
                    putAll(detail())
                    put("readId", readId)
                    put("fromTurn", from)
                    put("throughTurn", through)
                    if (traceTurn != null && traceTurn > 1L && traceTurn - 1L == through) put("turnNumber", traceTurn)
                }
            }
        }
        fun readWindow(component: String, future: Future<ReadResult>, timeout: Long): List<ConversationTurn>? {
            val result = try {
                await(future, startedAt, timeout)
            } catch (failure: Exception) {
                val endedAt = System.nanoTime()
                traceRead(component, "read", endedAt) {
                    mapOf("status" to "failed", "durationMs" to elapsedMillis(startedAt, endedAt))
                }
                throw failure
            }
            val endedAt = result?.completedAt ?: System.nanoTime()
            traceRead(component, "read", endedAt) {
                mapOf(
                    "status" to when {
                        result == null -> "timeout"
                        result.rows.isEmpty() -> "miss"
                        result.rows.size.toLong() == through - from + 1 -> "hit"
                        else -> "partial"
                    },
                    "rows" to (result?.rows?.size ?: 0),
                    "eventIds" to result?.rows.orEmpty().map(ConversationTurn::eventId),
                    "durationMs" to elapsedMillis(startedAt, endedAt),
                )
            }
            return result?.rows
        }

        val hot = submit(hotReads) { sources.readHot(memberId, from, through) }
        try {
            val durable = submit(durableReads) { sources.readDurable(memberId, from, through) }
            try {
                val durableRows = readWindow("SlateDB", durable, 50) ?: emptyList()
                val hotRows = readWindow("Redis", hot, 250)
                    ?: throw HttpFailure(503, "Recent turns are temporarily unavailable")
                val mergingAt = System.nanoTime()
                val merged = try {
                    combine(hotRows, durableRows, from, through)
                } catch (failure: HttpFailure) {
                    val endedAt = System.nanoTime()
                    traceRead("Actionbase", "merge", endedAt) {
                        mapOf("status" to failure.status, "durationMs" to elapsedMillis(mergingAt, endedAt))
                    }
                    throw failure
                }
                val endedAt = System.nanoTime()
                traceRead("Actionbase", "merge", endedAt) {
                    mapOf(
                        "status" to 200,
                        "rows" to merged.size,
                        "duplicates" to hotRows.size + durableRows.size - merged.size,
                        "servedFromRedis" to hotRows.size,
                        "servedFromSlateDB" to merged.size - hotRows.size,
                        "eventIds" to merged.map(ConversationTurn::eventId),
                        "durationMs" to elapsedMillis(mergingAt, endedAt),
                    )
                }
                return mapOf("turns" to merged)
            } finally {
                durable.cancel(true)
            }
        } finally {
            hot.cancel(true)
        }
    }

    private fun combine(
        hot: List<ConversationTurn>,
        durable: List<ConversationTurn>,
        from: Long,
        through: Long,
    ): List<ConversationTurn> {
        val byTurn = sortedMapOf<Long, ConversationTurn>()
        val byId = mutableMapOf<String, ConversationTurn>()
        for (row in hot + durable) {
            if (row.turn !in from..through || row.eventId.isBlank()) {
                throw HttpFailure(503, "Recent turns contain invalid data")
            }
            val sameTurn = byTurn.putIfAbsent(row.turn, row)
            val sameId = byId.putIfAbsent(row.eventId, row)
            if ((sameTurn != null && sameTurn != row) || (sameId != null && sameId != row)) {
                throw HttpFailure(503, "Recent turns contain conflicting data")
            }
        }
        if (byTurn.size.toLong() != through - from + 1) {
            throw HttpFailure(503, "Recent turns are temporarily incomplete")
        }
        return byTurn.values.toList()
    }

    private fun submit(executor: ThreadPoolExecutor, read: () -> List<ConversationTurn>): Future<ReadResult> =
        try {
            executor.submit(Callable { ReadResult(read(), System.nanoTime()) })
        } catch (_: RejectedExecutionException) {
            throw HttpFailure(503, "Recent turns are temporarily unavailable")
        }

    private fun await(
        future: Future<ReadResult>,
        startedAt: Long,
        timeoutMillis: Long,
    ): ReadResult? {
        val budget = TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
        val remaining = (budget - (System.nanoTime() - startedAt)).coerceAtLeast(0)
        return try {
            val result = future.get(remaining, TimeUnit.NANOSECONDS)
            result.takeIf { it.completedAt - startedAt <= budget }
        } catch (_: TimeoutException) {
            future.cancel(true)
            null
        } catch (_: ExecutionException) {
            throw HttpFailure(503, "Recent turns are temporarily unavailable")
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            throw HttpFailure(503, "Recent turns are temporarily unavailable")
        }
    }

    private fun positiveLong(value: String, field: String): Long {
        val number = value.toLongOrNull()
        require(value.all { it in '0'..'9' } && number != null && number > 0) {
            "$field must be a positive integer"
        }
        return number
    }

    private fun readExecutor(name: String) = ThreadPoolExecutor(
        4, 4, 0, TimeUnit.SECONDS, SynchronousQueue(),
        Thread.ofPlatform().daemon(true).name("$name-", 0).factory(),
    )

    override fun close() {
        hotReads.shutdownNow()
        durableReads.shutdownNow()
        val startedAt = System.nanoTime()
        val budget = TimeUnit.SECONDS.toNanos(1)
        try {
            hotReads.awaitTermination(budget, TimeUnit.NANOSECONDS)
            durableReads.awaitTermination((budget - (System.nanoTime() - startedAt)).coerceAtLeast(0), TimeUnit.NANOSECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        } finally {
            sources.close()
        }
    }
}

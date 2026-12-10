package com.kakao.actionbase.agentstore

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

    fun read(member: String, params: Map<String, String>): Map<String, List<ConversationTurn>> {
        require(params.keys == setOf("limit", "throughTurn")) { "limit and throughTurn are required" }
        val memberId = positiveLong(member, "member")
        val limit = positiveLong(params.getValue("limit"), "limit")
        require(limit <= 100) { "limit must be between 1 and 100" }
        val through = positiveLong(params.getValue("throughTurn"), "throughTurn")
        val from = maxOf(1L, through - limit + 1)
        val startedAt = System.nanoTime()
        val hot = submit(hotReads) { sources.readHot(memberId, from, through) }
        try {
            val durable = submit(durableReads) { sources.readDurable(memberId, from, through) }
            try {
                val durableRows = await(durable, startedAt, 50) ?: emptyList()
                val hotRows = await(hot, startedAt, 250)
                    ?: throw HttpFailure(503, "Recent turns are temporarily unavailable")
                return mapOf("turns" to combine(hotRows, durableRows, from, through))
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
    ): List<ConversationTurn>? {
        val budget = TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
        val remaining = (budget - (System.nanoTime() - startedAt)).coerceAtLeast(0)
        return try {
            val result = future.get(remaining, TimeUnit.NANOSECONDS)
            result.rows.takeIf { result.completedAt - startedAt <= budget }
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

package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import redis.clients.jedis.JedisPooled
import redis.clients.jedis.StreamEntryID
import java.net.URI
import java.nio.ByteBuffer

interface ConversationSources : AutoCloseable {
    fun readHot(member: Long, from: Long, through: Long): List<ConversationTurn>
    fun readDurable(member: Long, from: Long, through: Long): List<ConversationTurn>
}

data class ConversationTurn(val eventId: String, val turn: Long, val payload: JsonNode)

interface ConversationCache : AutoCloseable {
    /** Returns false when an older missing turn cannot be put back into the stream. */
    fun append(member: Long, turn: Long, canonicalEvent: ByteArray): Boolean
}

class ConversationCacheConflict : IllegalStateException("Conflicting cached conversation turn")

fun createConversationSources(redisUri: String, storage: AgentStoreStorage): ConversationSources {
    val prefix = redisConversationPrefix()
    return RedisAndSlateConversationSources(JedisPooled(URI.create(redisUri)), storage, prefix)
}

fun createConversationCache(redisUri: String, maxTurns: Int, ttlSeconds: Int): ConversationCache {
    require(maxTurns > 0) { "Conversation Redis window must be positive" }
    require(ttlSeconds > 0) { "Conversation Redis TTL must be positive" }
    val prefix = redisConversationPrefix()
    return RedisConversationCache(JedisPooled(URI.create(redisUri)), prefix, maxTurns, ttlSeconds)
}

private fun redisConversationPrefix(): String =
    (System.getenv("ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX") ?: "actionbase-agent-store:turns").also {
        require(it.isNotBlank()) { "Conversation Redis prefix must not be blank" }
    }

private fun conversationStream(redisPrefix: String, member: Long): String = "$redisPrefix:member:$member"

private class RedisConversationCache(
    private val redis: JedisPooled,
    private val redisPrefix: String,
    maxTurns: Int,
    ttlSeconds: Int,
) : ConversationCache {
    private val window = maxTurns.toString().toByteArray()
    private val ttl = ttlSeconds.toString().toByteArray()

    override fun append(member: Long, turn: Long, canonicalEvent: ByteArray): Boolean {
        require(member >= 0 && turn >= 0) { "Invalid conversation coordinate" }
        val keys = listOf(conversationStream(redisPrefix, member).toByteArray())
        val arguments = listOf("$turn-1".toByteArray(), canonicalEvent, window, ttl)
        return when (redis.eval(APPEND, keys, arguments)) {
            1L -> true
            0L -> false
            else -> throw ConversationCacheConflict()
        }
    }

    override fun close() = redis.close()

    companion object {
        private val APPEND = """
            local stream = KEYS[1]
            local id = ARGV[1]
            local matches = redis.call('XRANGE', stream, id, id, 'COUNT', 1)
            if #matches > 0 then
                local fields = matches[1][2]
                if #fields == 2 and fields[1] == 'event' and fields[2] == ARGV[2] then return 1 end
                return -1
            end
            if redis.call('EXISTS', stream) == 1 then
                local info = redis.call('XINFO', 'STREAM', stream)
                for i = 1, #info, 2 do
                    if info[i] == 'last-generated-id' then
                        local addedMs, addedSeq = string.match(info[i + 1], '(%d+)-(%d+)')
                        local turn = string.match(id, '(%d+)-1')
                        -- Compare decimal components without lossy Lua floating-point conversion.
                        if #turn < #addedMs or (#turn == #addedMs and turn < addedMs)
                            or (turn == addedMs and addedSeq ~= '0') then return 0 end
                        break
                    end
                end
            end
            redis.call('XADD', stream, 'MAXLEN', '=', ARGV[3], id, 'event', ARGV[2])
            redis.call('EXPIRE', stream, ARGV[4])
            return 1
        """.trimIndent().toByteArray()
    }
}

private class RedisAndSlateConversationSources(
    private val redis: JedisPooled,
    private val storage: AgentStoreStorage,
    private val redisPrefix: String,
) : ConversationSources {
    override fun readHot(member: Long, from: Long, through: Long): List<ConversationTurn> {
        val limit = rangeSize(member, from, through)
        val stream = conversationStream(redisPrefix, member)
        return redis.xrange(stream, StreamEntryID(from, 1), StreamEntryID(through, 1), limit).map { item ->
            val turn = item.id.time
            check(item.id == StreamEntryID(turn, 1)) { "Invalid conversation stream ID" }
            val content = checkNotNull(item.fields["event"]) { "Missing conversation stream event" }
            decodeTurn(conversationEventReader.readTree(content), member, turn)
        }
    }

    override fun readDurable(member: Long, from: Long, through: Long): List<ConversationTurn> {
        val limit = rangeSize(member, from, through)
        val prefix = conversationKeyPrefix(member)
        val after = if (from == 0L) null else conversationKey(member, from - 1)
        return storage.scan(prefix, after, limit).asSequence()
            .map { row ->
                check(row.key.size == prefix.size + Long.SIZE_BYTES) { "Invalid conversation storage key" }
                val turn = ByteBuffer.wrap(row.key, prefix.size, Long.SIZE_BYTES).long
                row to turn
            }
            .takeWhile { (_, turn) -> turn <= through }
            .map { (row, turn) ->
                check(turn >= from) { "Invalid conversation storage range" }
                decodeTurn(conversationEventReader.readTree(row.value), member, turn)
            }.toList()
    }

    override fun close() = redis.close()
}

/** Ordered by member then turn, using nonnegative 64-bit integers in big-endian order. */
internal fun conversationKey(member: Long, turn: Long): ByteArray {
    require(member >= 0 && turn >= 0) { "Invalid conversation coordinate" }
    return conversationKeyPrefix(member) + longKey(turn)
}

internal fun lastDurableTurn(storage: AgentStoreStorage, member: Long): Long {
    val prefix = conversationKeyPrefix(member)
    val row = storage.last(prefix) ?: return 0L
    return try {
        check(row.key.size == prefix.size + Long.SIZE_BYTES)
        val turn = ByteBuffer.wrap(row.key, prefix.size, Long.SIZE_BYTES).long
        check(turn > 0)
        decodeTurn(conversationEventReader.readTree(row.value), member, turn).turn
    } catch (_: Exception) {
        throw IllegalStateException("Invalid stored conversation head")
    }
}

private fun conversationKeyPrefix(member: Long): ByteArray =
    "conversation\u0000".toByteArray(Charsets.UTF_8) + longKey(member)

private fun longKey(value: Long): ByteArray = ByteBuffer.allocate(Long.SIZE_BYTES).putLong(value).array()

private fun rangeSize(member: Long, from: Long, through: Long): Int {
    require(member >= 0 && from >= 0 && through >= from && through - from < Int.MAX_VALUE) {
        "Invalid conversation range"
    }
    return (through - from + 1).toInt()
}

private fun decodeTurn(node: JsonNode, member: Long, turn: Long): ConversationTurn {
    val memberId = node.path("memberId")
    check(memberId.isIntegralNumber && memberId.canConvertToLong() && memberId.longValue() == member) {
        "Conversation member does not match its key"
    }
    val turnNumber = node.path("turnNumber")
    check(turnNumber.isIntegralNumber && turnNumber.canConvertToLong() && turnNumber.longValue() == turn) {
        "Conversation turn does not match its key"
    }
    val eventId = node.path("eventId")
    check(eventId.isTextual && eventId.textValue().isNotBlank()) { "Invalid conversation event ID" }
    val payload = checkNotNull(node.get("payload")) { "Missing conversation payload" }
    return ConversationTurn(eventId.textValue(), turn, payload)
}

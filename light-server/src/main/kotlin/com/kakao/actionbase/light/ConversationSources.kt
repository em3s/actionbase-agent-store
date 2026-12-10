package com.kakao.actionbase.light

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

fun createConversationSources(redisUri: String, storage: LightStorage): ConversationSources {
    val prefix = System.getenv("LIGHT_CONVERSATION_REDIS_PREFIX") ?: "actionbase-light:turns"
    require(prefix.isNotBlank()) { "Conversation Redis prefix must not be blank" }
    return RedisAndSlateConversationSources(JedisPooled(URI.create(redisUri)), storage, prefix)
}

private class RedisAndSlateConversationSources(
    private val redis: JedisPooled,
    private val storage: LightStorage,
    private val redisPrefix: String,
) : ConversationSources {
    override fun readHot(member: Long, from: Long, through: Long): List<ConversationTurn> {
        val limit = rangeSize(member, from, through)
        val stream = "$redisPrefix:member:$member"
        return redis.xrange(stream, StreamEntryID(from, 1), StreamEntryID(through, 1), limit).map { item ->
            val turn = item.id.time
            check(item.id == StreamEntryID(turn, 1)) { "Invalid conversation stream ID" }
            val content = checkNotNull(item.fields["event"]) { "Missing conversation stream event" }
            decodeTurn(json.readTree(content), member, turn)
        }
    }

    override fun readDurable(member: Long, from: Long, through: Long): List<ConversationTurn> {
        val limit = rangeSize(member, from, through)
        val prefix = conversationKeyPrefix(member)
        val after = if (from == 0L) null else prefix + longKey(from - 1)
        return storage.scan(prefix, after, limit).asSequence()
            .map { row ->
                check(row.key.size == prefix.size + Long.SIZE_BYTES) { "Invalid conversation storage key" }
                val turn = ByteBuffer.wrap(row.key, prefix.size, Long.SIZE_BYTES).long
                row to turn
            }
            .takeWhile { (_, turn) -> turn <= through }
            .map { (row, turn) ->
                check(turn >= from) { "Invalid conversation storage range" }
                decodeTurn(json.readTree(row.value), member, turn)
            }.toList()
    }

    override fun close() = redis.close()
}

/** Ordered by member then turn, using nonnegative 64-bit integers in big-endian order. */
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

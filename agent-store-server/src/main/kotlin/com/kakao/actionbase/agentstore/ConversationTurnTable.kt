package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.nio.ByteBuffer
import java.util.Arrays
import java.util.TreeMap

private const val CONVERSATION_STORAGE = "datastore://$MANAGED_DATABASE/$MANAGED_CONVERSATION_TABLE"
private const val TURN_INDEX = "by_turn"
private const val LEGACY_EVENT_PAGE_SIZE = 128

internal fun managedConversationSchema(): JsonNode = json.readTree(
    """
    {
      "type": "immutableEdge",
      "direction": "OUT",
      "source": {"type": "long"},
      "target": {"type": "long"},
      "properties": [
        {"name": "turn", "type": "long"},
        {"name": "event_id", "type": "string"},
        {"name": "payload", "type": "string"}
      ],
      "indexes": [{"index": "by_turn", "fields": [{"field": "turn", "order": "ASC"}]}]
    }
    """.trimIndent(),
)

internal class ConversationTurnTable(
    private val storage: AgentStoreStorage,
    private val tenant: String = System.getenv("ACTIONBASE_AGENT_STORE_TENANT") ?: "local",
) {
    fun eventMarker(member: Long, eventId: String, digest: ByteArray): StorageRow {
        val scopedKey = key("conversation-member-event", tenant, member.toString(), eventId)
        if (storage.get(scopedKey) == null) {
            val legacy = storage.get(key("conversation-event", eventId))
            // A legacy digest covers the member but cannot identify its owner without the turn rows.
            if (legacy != null && !legacy.contentEquals(digest)) {
                check(!containsEvent(member, eventId)) { "Conflicting legacy conversation event" }
            }
        }
        return StorageRow(scopedKey, digest)
    }

    private fun containsEvent(member: Long, eventId: String): Boolean {
        val last = head(member)
        if (last == 0L) return false

        val indexPrefix = prefix(member)
        val range = IndexScanRange(indexPrefix, prefixSuccessor(edgeKey(indexPrefix, last)))
        var after: ByteArray? = null
        while (true) {
            val page = scan(member, range, after, LEGACY_EVENT_PAGE_SIZE)
            if (page.any { decodeEdge(member, it).eventId == eventId }) return true
            if (page.size < LEGACY_EVENT_PAGE_SIZE) return false
            after = page.last().key
        }
    }

    /** Old deployments may already have the turn at the raw key. Validate it without creating a second copy. */
    fun write(member: Long, turn: ConversationTurn, marker: StorageRow): ImmutableWrite {
        val rawKey = legacyKey(member, turn.turn)
        val raw = storage.get(rawKey)
        val row = if (raw == null) {
            edgeRow(member, turn)
        } else {
            val existing = decodeTurn(conversationEventReader.readTree(raw), member, turn.turn)
            check(existing.eventId == turn.eventId && existing.payload.canonicalPayload() == turn.payload) {
                "Conflicting legacy conversation turn"
            }
            StorageRow(rawKey, raw)
        }
        return ImmutableWrite(marker, row)
    }

    fun read(member: Long, from: Long, through: Long): List<ConversationTurn> {
        val count = (through - from + 1).toInt()
        val indexPrefix = prefix(member)
        val first = edgeKey(indexPrefix, from)
        val stop = prefixSuccessor(edgeKey(indexPrefix, through))
        val current = storage.scanRange(first, stop, null, count)
        if (current.size == count) return current.map { decodeEdge(member, it) }

        val legacyStop = prefixSuccessor(legacyKey(member, through))
        val legacy = storage.scanRange(legacyKey(member, from), legacyStop, null, count)
        return merge(member, current, legacy, count).map { decodeEdge(member, it) }
    }

    fun head(member: Long): Long {
        val current = storage.last(prefix(member))?.let { decodeEdge(member, it).turn } ?: 0L
        val legacyPrefix = legacyPrefix(member)
        val legacy = storage.last(legacyPrefix)?.let { row -> decodeLegacy(member, row).turn } ?: 0L
        return maxOf(current, legacy)
    }

    /** Historical raw rows participate in v3 ranges and cursors as their equivalent edge keys. */
    fun scan(member: Long, range: IndexScanRange, after: ByteArray?, limit: Int): List<StorageRow> {
        val current = storage.scanRange(range.start, range.stop, after, limit)
        val indexPrefix = prefix(member)
        val first = firstTurn(indexPrefix, range.start, exclusive = false) ?: return current
        val afterTurn = after?.let { firstTurn(indexPrefix, it, exclusive = true) ?: return current }
        val from = maxOf(first, afterTurn ?: first)
        val upper = range.stop?.let { firstTurn(indexPrefix, it, exclusive = false) }
        if (upper != null && from >= upper) return current
        val legacy = storage.scanRange(
            legacyKey(member, from),
            upper?.let { legacyKey(member, it) } ?: prefixSuccessor(legacyPrefix(member)),
            null,
            limit,
        )
        return merge(member, current, legacy, limit)
    }

    private fun merge(
        member: Long,
        current: List<StorageRow>,
        legacy: List<StorageRow>,
        limit: Int,
    ): List<StorageRow> {
        val rows = TreeMap<ByteArray, StorageRow>(Arrays::compareUnsigned)
        for (row in current) rows[row.key] = row
        for (old in legacy) {
            val legacyTurn = decodeLegacy(member, old)
            val canonical = legacyTurn.copy(payload = legacyTurn.payload.canonicalPayload())
            val edge = edgeRow(member, canonical)
            val previous = rows.putIfAbsent(edge.key, edge)
            check(previous == null || previous.value.contentEquals(edge.value)) { "Conflicting durable conversation turn" }
        }
        return rows.values.take(limit)
    }

    private fun firstTurn(indexPrefix: ByteArray, boundary: ByteArray, exclusive: Boolean): Long? {
        fun meets(turn: Long): Boolean {
            val order = Arrays.compareUnsigned(edgeKey(indexPrefix, turn), boundary)
            return order > 0 || (!exclusive && order == 0)
        }
        if (!meets(Long.MAX_VALUE)) return null
        var low = 1L
        var high = Long.MAX_VALUE
        while (low < high) {
            val middle = low + (high - low) / 2
            if (meets(middle)) high = middle else low = middle + 1
        }
        return low
    }

    private fun edgeRow(member: Long, turn: ConversationTurn): StorageRow {
        val row = json.createObjectNode().apply {
            put("version", turn.turn)
            put("source", member)
            put("target", turn.turn)
            putObject("properties").apply {
                put("turn", turn.turn)
                put("event_id", turn.eventId)
                put("payload", json.writeValueAsString(turn.payload))
            }
            putObject("context")
        }
        return StorageRow(edgeKey(prefix(member), turn.turn), json.writeValueAsBytes(row))
    }

    private fun decodeEdge(member: Long, row: StorageRow): ConversationTurn {
        val edge = conversationEventReader.readTree(row.value)
        val turn = edge.path("target").longValue()
        val properties = edge.path("properties")
        check(turn > 0 && edge.path("source").longValue() == member &&
            edge.path("version").longValue() == turn && properties.path("turn").longValue() == turn &&
            row.key.contentEquals(edgeKey(prefix(member), turn))
        ) { "Invalid conversation edge" }
        val eventId = properties.text("event_id")
        check(eventId.isNotBlank()) { "Invalid conversation event ID" }
        return ConversationTurn(eventId, turn, conversationEventReader.readTree(properties.text("payload")))
    }

    private fun decodeLegacy(member: Long, row: StorageRow): ConversationTurn {
        val offset = legacyPrefix(member).size
        check(row.key.size == offset + Long.SIZE_BYTES) { "Invalid legacy conversation key" }
        val turn = ByteBuffer.wrap(row.key, offset, Long.SIZE_BYTES).long
        check(turn > 0) { "Invalid legacy conversation turn" }
        return decodeTurn(conversationEventReader.readTree(row.value), member, turn)
    }

    private fun prefix(member: Long): ByteArray = immutableIndexPrefix(
        tenant, MANAGED_DATABASE, MANAGED_CONVERSATION_TABLE, CONVERSATION_STORAGE,
        TURN_INDEX, "OUT", scalarKey("long", json.nodeFactory.numberNode(member)),
    )

    private fun edgeKey(indexPrefix: ByteArray, turn: Long): ByteArray {
        val value = json.nodeFactory.numberNode(turn)
        return indexPrefix + indexSegment("long", value, descending = false) + scalarKey("long", value)
    }

    private fun legacyPrefix(member: Long): ByteArray = key("conversation") + longKey(member)

    private fun legacyKey(member: Long, turn: Long): ByteArray = legacyPrefix(member) + longKey(turn)

    private fun longKey(value: Long): ByteArray = ByteBuffer.allocate(Long.SIZE_BYTES).putLong(value).array()
}

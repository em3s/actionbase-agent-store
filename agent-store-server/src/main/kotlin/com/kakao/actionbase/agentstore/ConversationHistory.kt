package com.kakao.actionbase.agentstore

private const val HISTORY_PAGE_TURNS = 16
private const val HISTORY_PAGE_BYTES = 1024 * 1024
private val historyFields = setOf("limit", "throughTurn", "beforeTurn")

/** A durable display-only page. The anchor stays fixed while the cursor moves backward. */
internal class ConversationHistory(private val turns: ConversationTurnTable) {
    fun read(member: String, params: Map<String, String>): Map<String, Any?> {
        val memberId = positiveMemberId(member)
        require(params.keys.all { it in historyFields }) { "Unknown conversation history parameter" }
        val limit = number(params, "limit") ?: HISTORY_PAGE_TURNS.toLong()
        val requested = number(params, "throughTurn")
        val before = number(params, "beforeTurn")
        require(limit in 1..HISTORY_PAGE_TURNS.toLong()) { "History limit must be between 1 and $HISTORY_PAGE_TURNS" }
        require(before == null || requested != null && before in 2..requested) { "Invalid history cursor" }

        val head = durable { turns.head(memberId) }
        val through = requested ?: head
        if (through > head) throw HttpFailure(503, "Durable conversation history is awaiting apply")
        if (through == 0L) return page(through, null, emptyList())

        val last = before?.minus(1) ?: through
        val first = maxOf(1L, last - limit + 1)
        val rows = durable { turns.read(memberId, first, last) }
        if (rows.size.toLong() != last - first + 1 || rows.withIndex().any { (offset, row) -> row.turn != first + offset }) {
            throw HttpFailure(503, "Durable conversation history is incomplete")
        }

        val newest = mutableListOf<ConversationTurn>()
        // Keep space for the response envelope and array punctuation.
        var remaining = HISTORY_PAGE_BYTES - 1024
        for (row in rows.asReversed()) {
            val bytes = json.writeValueAsBytes(row).size + 1
            if (bytes > remaining) {
                if (newest.isEmpty()) throw HttpFailure(413, "Durable conversation turn exceeds the history page limit")
                break
            }
            newest += row
            remaining -= bytes
        }
        val cursor = newest.last().turn.takeIf { it > 1 }
        return page(through, cursor, newest.asReversed())
    }

    private fun page(through: Long, before: Long?, rows: List<ConversationTurn>): Map<String, Any?> =
        mapOf("throughTurn" to through, "beforeTurn" to before, "turns" to rows)

    private fun number(params: Map<String, String>, field: String): Long? {
        val value = params[field] ?: return null
        val number = value.toLongOrNull()
        require(value.all { it in '0'..'9' } && number != null) { "Invalid history $field" }
        return number
    }

    private fun <T> durable(read: () -> T): T = try {
        read()
    } catch (_: Exception) {
        throw HttpFailure(503, "Durable conversation history is unavailable")
    }
}

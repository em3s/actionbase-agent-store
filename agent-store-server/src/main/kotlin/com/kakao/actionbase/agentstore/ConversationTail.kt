package com.kakao.actionbase.agentstore

private const val TAIL_PAGE_TURNS = 16
private const val TAIL_PAGE_BYTES = 1024 * 1024

/**
 * Read the newest matching checkpoint and its newer durable turns on one backwards page.
 * Older raw and indexed conversation rows share the same numeric cursor.
 */
internal fun readConversationTail(
    turns: ConversationTurnTable,
    checkpoints: SessionCheckpointTable,
    member: Long,
    through: Long,
    before: Long?,
    runtime: String,
    format: String,
): Map<String, Any?> {
    val durableHead = turns.head(member)
    if (durableHead < through) throw HttpFailure(503, "Durable conversation tail is awaiting apply")
    if (durableHead > through) throw HttpFailure(409, "Durable tail does not match its admission")

    val last = before?.minus(1) ?: through
    val first = maxOf(1, last - TAIL_PAGE_TURNS + 1)
    val page = if (last == 0L) emptyList() else turns.read(member, first, last)
    if (last > 0L && (page.size.toLong() != last - first + 1 ||
            page.withIndex().any { (offset, turn) -> turn.turn != first + offset })) {
        throw HttpFailure(503, "Durable conversation tail is incomplete")
    }

    val gap = mutableListOf<ConversationTurn>()
    var checkpoint: Map<String, Any>? = null
    var oldest = 0L
    // Leave room for the fixed response envelope and array punctuation.
    var remaining = TAIL_PAGE_BYTES - 1024
    for (turn in page.asReversed()) {
        val match = turn.payload.path("runtime").textValue() == runtime
        val candidate = if (match) checkpoints.read(member, turn.turn, turn.eventId, runtime, format) else null
        val size = json.writeValueAsBytes(candidate ?: turn).size + 1
        if (size > remaining) {
            if (oldest == 0L) throw HttpFailure(413, "Durable conversation turn exceeds the tail page limit")
            break
        }
        remaining -= size
        oldest = turn.turn
        if (candidate != null) {
            checkpoint = candidate
            break
        }
        gap += turn
    }

    return mapOf(
        "throughTurn" to through,
        "runtime" to runtime,
        "format" to format,
        "checkpoint" to checkpoint,
        "gap" to gap.asReversed(),
        "beforeTurn" to oldest.takeIf { it > 1 },
    )
}

package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.HexFormat

internal const val SESSION_TOKEN_SETTING = "ACTIONBASE_AGENT_STORE_SESSION_TOKEN"
internal const val MAX_CHECKPOINT_EVENT_BYTES = 512 * 1024
private const val MAX_CHECKPOINT_STATE_BYTES = 128 * 1024
private const val NANOBOT_CHECKPOINT_FORMAT = "nanobot-0.5.0-completed-v1"
private const val NANOBOT_CHAIN_PAGE_TURNS = 16
private const val NANOBOT_CHAIN_PAGE_BYTES = 1024 * 1024
private const val PICOCLAW_CHECKPOINT_FORMAT = "picoclaw-0.3.1-snapshot-v1"
private const val BROWSER_USE_CHECKPOINT_FORMAT = "browser-use-1.0.12-completed-v1"
private val BROWSER_USE_ITEM = Regex("[0-9a-f]{16}")
private val BROWSER_USE_STAGES = setOf("catalog", "details")
private const val MAX_PICOCLAW_MESSAGES = 1024
private val PICOCLAW_MESSAGE_ROLES = setOf("user", "assistant", "tool")
private const val CHECKPOINT_INDEX = "by_turn"
private const val CHECKPOINT_STORAGE = "datastore://$MANAGED_DATABASE/$MANAGED_SESSION_TABLE"

internal fun managedCheckpointSchema(): JsonNode = json.createObjectNode().apply {
    put("type", "immutableEdge")
    put("direction", "OUT")
    putObject("source").put("type", "long")
    putObject("target").put("type", "string")
    val properties = putArray("properties")
    properties.addObject().put("name", "turn").put("type", "long")
    listOf("event_id", "runtime", "format", "state", "sha256").forEach { property ->
        properties.addObject().put("name", property).put("type", "string")
    }
    putArray("indexes").addObject().put("index", CHECKPOINT_INDEX)
        .putArray("fields").addObject().put("field", "turn").put("order", "ASC")
}

internal data class NativeCheckpoint(val runtime: String, val format: String, val state: JsonNode) {
    fun jsonValue(): JsonNode = json.createObjectNode().apply {
        put("runtime", runtime)
        put("format", format)
        set<JsonNode>("state", state)
    }

    companion object {
        fun parse(value: JsonNode): NativeCheckpoint {
            require(value.isObject && value.fieldNames().asSequence().toSet() == setOf("runtime", "format", "state")) {
                "Invalid native checkpoint"
            }
            val runtime = value.text("runtime")
            val format = value.text("format")
            requireCheckpointScope(runtime, format)
            val state = value.path("state")
            validateCheckpointState(state, format)
            val canonical = state.canonicalCheckpointState()
            if (json.writeValueAsBytes(canonical).size > MAX_CHECKPOINT_STATE_BYTES) {
                throw HttpFailure(413, "Native checkpoint state is too large")
            }
            return NativeCheckpoint(runtime, format, canonical)
        }
    }
}

internal class SessionCheckpointTable(
    private val storage: AgentStoreStorage,
    private val tenant: String = System.getenv("ACTIONBASE_AGENT_STORE_TENANT") ?: "local",
) {
    fun row(member: Long, turn: Long, eventId: String, checkpoint: NativeCheckpoint): StorageRow {
        val state = json.writeValueAsString(checkpoint.state)
        val edge = json.createObjectNode().apply {
            put("version", turn)
            put("source", member)
            put("target", target(checkpoint.runtime, checkpoint.format))
            putObject("properties").apply {
                put("turn", turn)
                put("event_id", eventId)
                put("runtime", checkpoint.runtime)
                put("format", checkpoint.format)
                put("state", state)
                put("sha256", checkpointHash(state))
            }
            putObject("context")
        }
        return StorageRow(key(member, turn, checkpoint.runtime, checkpoint.format), json.writeValueAsBytes(edge))
    }

    fun read(member: Long, turn: Long, eventId: String, runtime: String, format: String): Map<String, Any> {
        val bytes = storage.get(key(member, turn, runtime, format))
            ?: throw HttpFailure(409, "Native checkpoint is unavailable for this turn")
        val properties: JsonNode
        val state: JsonNode
        try {
            val edge = conversationEventReader.readTree(bytes)
            properties = edge.path("properties")
            check(edge.path("version").longValue() == turn && edge.path("source").longValue() == member &&
                edge.path("target").textValue() == target(runtime, format) && properties.path("turn").longValue() == turn &&
                properties.text("runtime") == runtime && properties.text("format") == format)
            val encoded = properties.text("state")
            check(checkpointHash(encoded) == properties.text("sha256"))
            state = conversationEventReader.readTree(encoded)
            check(encoded.toByteArray(UTF_8).size <= MAX_CHECKPOINT_STATE_BYTES)
            validateCheckpointState(state, format)
        } catch (_: Exception) {
            throw HttpFailure(503, "Native checkpoint is temporarily unavailable")
        }
        if (properties.text("event_id") != eventId) throw HttpFailure(409, "Native checkpoint provenance does not match")
        return mapOf("runtime" to runtime, "format" to format, "turnNumber" to turn, "eventId" to eventId, "state" to state)
    }

    private fun key(member: Long, turn: Long, runtime: String, format: String): ByteArray {
        val memberKey = scalarKey("long", json.nodeFactory.numberNode(member))
        val prefix = immutableIndexPrefix(
            tenant, MANAGED_DATABASE, MANAGED_SESSION_TABLE, CHECKPOINT_STORAGE, CHECKPOINT_INDEX, "OUT", memberKey,
        )
        return prefix + indexSegment("long", json.nodeFactory.numberNode(turn), descending = false) +
            scalarKey("string", json.nodeFactory.textNode(target(runtime, format)))
    }

    private fun target(runtime: String, format: String): String = "$runtime:$format"
}

internal class SessionCheckpointEndpoint(
    token: String,
    storage: AgentStoreStorage,
    private val conversationHead: ConversationHead,
) {
    private val authorization = BearerAuthorization(token)
    private val turns = ConversationTurnTable(storage)
    private val checkpoints = SessionCheckpointTable(storage)

    fun authorized(header: String?): Boolean = authorization.authorized(header)

    fun read(member: String, params: Map<String, String>): Map<String, Any> {
        require(params.keys == setOf("runtime", "format", "throughTurn", "eventId")) {
            "Checkpoint read requires runtime, format, throughTurn and eventId"
        }
        val id = positiveMemberId(member)
        val runtime = params.getValue("runtime")
        val format = params.getValue("format")
        requireCheckpointScope(runtime, format)
        val turnText = params.getValue("throughTurn")
        val turn = turnText.toLongOrNull()
        require(turnText.all { it in '0'..'9' } && turn != null && turn > 0) { "Invalid checkpoint turn number" }
        val eventId = params.getValue("eventId")
        require(conversationEventIdPattern.matches(eventId)) { "Invalid checkpoint event ID" }

        fun durable(): ConversationTurn? = turns.read(id, turn, turn).singleOrNull()
        val stored = durable() ?: run {
            if (conversationHead.awaiting(id, turn, eventId)) {
                throw HttpFailure(503, "Native checkpoint turn is awaiting durable apply")
            }
            durable()
        }
        if (stored?.eventId != eventId || stored.payload.path("runtime").textValue() != runtime) {
            throw HttpFailure(409, "Native checkpoint provenance does not match a durable turn")
        }
        return checkpoints.read(id, turn, eventId, runtime, format)
    }

    fun readNanobotChain(member: String, params: Map<String, String>): Map<String, Any?> {
        val id = positiveMemberId(member)
        require(params.keys.all { it == "throughTurn" || it == "beforeTurn" }) { "Unknown native chain parameter" }
        val through = chainNumber(params, "throughTurn") ?: throw IllegalArgumentException("Missing native chain anchor")
        val before = chainNumber(params, "beforeTurn")
        require(before == null || before in 2..through) { "Invalid native chain cursor" }
        if (through == 0L) {
            return mapOf("throughTurn" to through, "beforeTurn" to null, "checkpoints" to emptyList<Any>())
        }

        if (readChainStorage { turns.head(id) } < through) {
            throw HttpFailure(503, "Native checkpoint turn is awaiting durable apply")
        }
        val last = before?.minus(1) ?: through
        val first = maxOf(1L, last - NANOBOT_CHAIN_PAGE_TURNS + 1)
        val rows = readChainStorage { turns.read(id, first, last) }
        if (rows.size.toLong() != last - first + 1 || rows.withIndex().any { (offset, row) -> row.turn != first + offset }) {
            throw HttpFailure(503, "Native checkpoint chain is incomplete")
        }

        val newest = mutableListOf<Map<String, Any>>()
        // Reserve space for the response envelope and array punctuation.
        var remaining = NANOBOT_CHAIN_PAGE_BYTES - 1024
        for (row in rows.asReversed()) {
            if (!conversationEventIdPattern.matches(row.eventId) || row.payload.path("runtime").textValue() != "nanobot") {
                throw HttpFailure(503, "Native checkpoint chain provenance does not match")
            }
            val checkpoint = readChainStorage {
                checkpoints.read(id, row.turn, row.eventId, "nanobot", NANOBOT_CHECKPOINT_FORMAT)
            }
            val size = json.writeValueAsBytes(checkpoint).size + 1
            if (size > remaining) {
                if (newest.isEmpty()) throw HttpFailure(413, "Native checkpoint exceeds the chain page limit")
                break
            }
            newest += checkpoint
            remaining -= size
        }
        val oldest = last - newest.size + 1
        return mapOf(
            "throughTurn" to through,
            "beforeTurn" to oldest.takeIf { it > 1 },
            "checkpoints" to newest.asReversed(),
        )
    }

    private fun chainNumber(params: Map<String, String>, field: String): Long? {
        val value = params[field] ?: return null
        val number = value.toLongOrNull()
        require(value.all { it in '0'..'9' } && number != null) { "Invalid native chain $field" }
        return number
    }

    private fun <T> readChainStorage(read: () -> T): T = try {
        read()
    } catch (_: Exception) {
        throw HttpFailure(503, "Native checkpoint chain is unavailable")
    }
}

private val zeroClawCheckpointFormats = setOf(
    ZEROCLAW_CHECKPOINT_FORMAT, ZEROCLAW_MEMORY_CHECKPOINT_FORMAT, ZEROCLAW_CALENDAR_CHECKPOINT_FORMAT,
    ZEROCLAW_CALENDAR_APPROVAL_CHECKPOINT_FORMAT,
)

internal fun requireCheckpointScope(runtime: String, format: String) {
    if (runtime == "zeroclaw" && format in zeroClawCheckpointFormats) return
    val supportedFormat = when (runtime) {
        "nanobot" -> NANOBOT_CHECKPOINT_FORMAT
        "picoclaw" -> PICOCLAW_CHECKPOINT_FORMAT
        "browser-use" -> BROWSER_USE_CHECKPOINT_FORMAT
        "openclaw" -> OPENCLAW_CHECKPOINT_FORMAT
        "hermes" -> HERMES_CHECKPOINT_FORMAT
        "zeroclaw" -> ZEROCLAW_CHECKPOINT_FORMAT
        else -> null
    }
    if (format != supportedFormat) {
        throw HttpFailure(409, "Native checkpoint format is not supported")
    }
}

private fun validateCheckpointState(state: JsonNode, format: String) {
    require(state.isObject) { "Native checkpoint state must be an object" }
    require(!state.has("format") || state.path("format").textValue() == format) {
        "Native checkpoint state format does not match"
    }
    if (format == PICOCLAW_CHECKPOINT_FORMAT) {
        val messages = state.path("messages")
        require(state.fieldNames().asSequence().toSet() == setOf("format", "messages", "summary") &&
            state.path("summary").isTextual && messages.isArray
        ) { "Invalid PicoClaw checkpoint snapshot" }
        if (messages.size() > MAX_PICOCLAW_MESSAGES) {
            throw HttpFailure(413, "PicoClaw checkpoint contains too many messages")
        }
        require(messages.all { message ->
            message.isObject && message.path("role").textValue() in PICOCLAW_MESSAGE_ROLES &&
                (!message.has("content") || message.path("content").isTextual) &&
                message.path("media").isEmptyOptionalArray() && message.path("attachments").isEmptyOptionalArray()
        }) { "Invalid PicoClaw checkpoint message" }
    } else if (format == BROWSER_USE_CHECKPOINT_FORMAT) {
        val task = state.path("task")
        val storage = state.path("storage")
        val item = task.path("selectedItem").textValue()
        require(
            state.fieldNames().asSequence().toSet() == setOf("format", "task", "storage") &&
                task.isObject && task.fieldNames().asSequence().toSet() == setOf("stage", "selectedItem") &&
                task.path("stage").textValue() in BROWSER_USE_STAGES &&
                storage.isObject && storage.fieldNames().asSequence().toSet() == setOf("selectedItem") &&
                item != null && BROWSER_USE_ITEM.matches(item) && storage.path("selectedItem").textValue() == item
        ) { "Invalid Browser Use checkpoint snapshot" }
    } else if (format == OPENCLAW_CHECKPOINT_FORMAT) {
        validateOpenClawCheckpoint(state)
    } else if (format == HERMES_CHECKPOINT_FORMAT) {
        validateHermesCheckpoint(state)
    } else if (format in zeroClawCheckpointFormats) {
        validateZeroClawCheckpoint(state, format)
    }
}

private fun JsonNode.isEmptyOptionalArray(): Boolean =
    isMissingNode || isNull || (isArray && isEmpty)

internal fun JsonNode.canonicalCheckpointState(): JsonNode = when {
    isObject -> json.createObjectNode().also { sorted ->
        fieldNames().asSequence().sorted().forEach { field ->
            sorted.set<JsonNode>(field, path(field).canonicalCheckpointState())
        }
    }
    isArray -> json.createArrayNode().also { array -> forEach { array.add(it.canonicalCheckpointState()) } }
    else -> this
}

private fun checkpointHash(text: String): String =
    HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.toByteArray(UTF_8)))

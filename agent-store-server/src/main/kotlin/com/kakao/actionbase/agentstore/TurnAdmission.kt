package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.security.MessageDigest
import java.time.Clock
import java.util.HexFormat
import java.util.UUID
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

internal const val ADMISSION_TOKEN_SETTING = "ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN"
internal const val ADMISSION_LEASE_SETTING = "ACTIONBASE_AGENT_STORE_ADMISSION_LEASE_SECONDS"
internal const val MAX_ADMISSION_REQUEST_BYTES = MAX_CHECKPOINT_EVENT_BYTES + 1024

internal fun managedAdmissionSchema(includeLease: Boolean = true, includeToolCheckpoint: Boolean = true): JsonNode = json.createObjectNode().apply {
    put("type", "edge")
    put("direction", "OUT")
    putObject("source").put("type", "long")
    putObject("target").put("type", "string")
    val properties = putArray("properties")
    for (field in listOf("status", "request_id", "input_hash", "event_id", "owner_token", "event")) {
        properties.addObject().put("name", field).put("type", "string")
            .put("nullable", field == "owner_token" || field == "event")
    }
    properties.addObject().put("name", "through_turn").put("type", "long").put("nullable", false)
    properties.addObject().put("name", "cached").put("type", "boolean").put("nullable", true)
    properties.addObject().put("name", "has_effects").put("type", "boolean").put("nullable", false)
    properties.addObject().put("name", "workspace_revision").put("type", "long").put("nullable", true)
    if (includeToolCheckpoint) properties.addObject().put("name", "tool_checkpoint_sha256").put("type", "string").put("nullable", true)
    if (includeLease) properties.addObject().put("name", "lease_deadline_ms").put("type", "long").put("nullable", true)
}

internal fun configuredAdmissionLeaseMillis(): Long {
    val raw = System.getenv(ADMISSION_LEASE_SETTING) ?: "75"
    val seconds = raw.toLongOrNull()
    require(seconds != null && seconds in 1..3600) { "$ADMISSION_LEASE_SETTING must be between 1 and 3600" }
    return seconds * 1000
}

internal class TurnAdmission(
    token: String,
    private val storage: AgentStoreStorage,
    catalog: MetadataCatalog,
    private val workspaces: AgentWorkspace,
    private val head: ConversationHead,
    private val ingress: ConversationIngress,
    private val checkpointsEnabled: Boolean,
    private val leaseDurationMillis: Long,
    private val clock: Clock = Clock.systemUTC(),
) {
    private val authorization = BearerAuthorization(token)
    private val prefix = mutableEdgePrefix(catalog.table(MANAGED_DATABASE, MANAGED_ADMISSION_TABLE), catalog.tenant)
    private val toolCheckpointPrefix = mutableEdgePrefix(catalog.table(MANAGED_DATABASE, MANAGED_TOOL_CHECKPOINT_TABLE), catalog.tenant)
    private val tenant = catalog.tenant
    private val turns = ConversationTurnTable(storage, tenant)
    private val checkpoints = SessionCheckpointTable(storage, tenant)
    // One HTTP authority owns publishing. This also avoids simultaneous exact
    // retries sending the same staged event while the first Kafka call is active.
    private val locks = Array(128) { ReentrantLock() }

    fun authorized(header: String?): Boolean = authorization.authorized(header)

    fun call(member: String, action: String, body: JsonNode, sessionAuthorized: Boolean = false): Map<String, Any?> {
        val id = positiveMemberId(member)
        val scope = Member(id)
        return locks[(id % locks.size).toInt()].withLock {
            when (action) {
                "claim" -> claim(scope, body)
                "recover" -> recover(scope, body)
                "settle" -> settle(scope, body)
                "resume-checkpoint" -> resumeCheckpoint(scope, body, sessionAuthorized)
                "stop" -> stop(scope, body)
                "receipt" -> receipt(scope, body)
                "start" -> start(scope, body)
                "renew" -> renew(scope, body)
                "tail" -> tail(scope, body, sessionAuthorized)
                "tool-checkpoint-save", "tool-checkpoint-read" -> toolCheckpoint(scope, body, sessionAuthorized,
                    save = action == "tool-checkpoint-save")
                "complete" -> complete(scope, body)
                "release" -> release(scope, body)
                else -> throw HttpFailure(404, "Unknown admission route")
            }
        }
    }

    fun prepareEffect(member: String, ownerToken: String?): AdmissionEffect {
        val id = positiveMemberId(member)
        val scope = Member(id)
        return locks[(id % locks.size).toInt()].withLock {
            val active = scope.load(CURRENT)
            if (ownerToken.isNullOrEmpty() || active == null || active.attempt.ownerToken != ownerToken ||
                active.attempt.status != Phase.RUNNING
            ) {
                throw HttpFailure(409, "Turn attempt owner is not running")
            }
            requireLiveLease(scope.lease(active))
            if (active.attempt.toolCheckpointDigest != null) throw HttpFailure(409, "Checkpointed tool turns cannot make more managed writes")
            scope.effect(active)
        }
    }

    private fun claim(scope: Member, body: JsonNode): Map<String, Any> {
        val request = claimRequest(body, allowUnseen = true)
        val (identity, expected) = request
        var record = scope.storedRequest(request)
        if (request.ifUnseen && record != null) pendingOutcome()
        record?.attempt?.terminalReceipt()?.let { return it }

        var active = scope.load(CURRENT)
        if (request.ifUnseen && active?.attempt?.identity?.requestId == identity.requestId) {
            checkRequest(active.attempt, request)
            pendingOutcome()
        }
        if (request.ifUnseen && active?.attempt?.status in unresolvedPhases) pendingOutcome()
        if (active?.attempt?.status == Phase.STAGED && active.attempt.identity.requestId != identity.requestId) {
            publish(scope, active, checkPreviouslyAccepted = true)
            active = scope.load(CURRENT)
        }
        if (active != null && active.attempt.status in renewablePhases) {
            val lease = scope.lease(active)
            if (lease != null && lease.deadline <= clock.millis()) {
                if (active.attempt.hasRecoverableWrite && active.attempt.identity.requestId == identity.requestId) {
                    checkRequest(active.attempt, request)
                    val renewed = active.attempt.copy(status = Phase.READY, ownerToken = newToken())
                    scope.save(active, renewed, leaseChange = LeaseChange(lease, nextDeadline()))
                    return withLease(renewed.grant())
                }
                active = retireExpired(scope, active, lease)
                val fenced = active.attempt
                if (fenced.identity.requestId == identity.requestId) {
                    checkRequest(fenced, request)
                    // The retirement changed the request row we are about to guard.
                    record = scope.storedRequest(request) ?: pendingOutcome()
                    record.attempt.terminalReceipt()?.let { return it }
                }
            }
        }
        if (active != null && active.attempt.status in unresolvedPhases) {
            if (active.attempt.identity.requestId != identity.requestId) {
                throw HttpFailure(409, "Another turn attempt is unresolved")
            }
            checkIdentity(active.attempt, identity)
            if (active.attempt.throughTurn != expected) changedIdentity()
            when (active.attempt.status) {
                Phase.STAGED -> return publish(scope, active, checkPreviouslyAccepted = true)
                Phase.RUNNING -> throw HttpFailure(409, "Turn attempt is already running")
                Phase.READY -> {
                    val renewed = active.attempt.copy(ownerToken = newToken())
                    scope.save(active, renewed, leaseChange = LeaseChange(scope.lease(active), nextDeadline()))
                    return withLease(renewed.grant())
                }
                else -> error("Unexpected turn attempt phase")
            }
        }

        val actual = head.read(scope.id.toString()).getValue("throughTurn")
        if (actual != expected) throw HttpFailure(409, "Conversation head changed")
        val priorDigest = active?.attempt?.takeIf { it.status == Phase.RELEASED && it.identity == identity }?.toolCheckpointDigest
        val attempt = Attempt(identity, expected, eventId(scope.id, identity.requestId), Phase.READY,
            ownerToken = newToken(), toolCheckpointDigest = priorDigest)
        scope.save(active, attempt, saveRequest = true, leaseChange = LeaseChange(null, nextDeadline()),
            conflictStatus = if (request.ifUnseen) 503 else 409, requestGuard = scope.requestGuard(identity, record))
        return withLease(attempt.grant())
    }

    private fun settle(scope: Member, body: JsonNode): Map<String, Any> {
        val request = claimRequest(body)
        val record = scope.storedRequest(request, validatePresence = true) ?: pendingOutcome()
        record.attempt.terminalReceipt()?.let { return it }
        val active = scope.load(CURRENT, validatePresence = true) ?: pendingOutcome()
        val attempt = active.attempt
        if (attempt.identity.requestId != request.identity.requestId) pendingOutcome()
        checkRequest(attempt, request)
        attempt.terminalReceipt()?.let { return it }
        if (attempt.eventId != record.attempt.eventId) pendingOutcome()

        if (attempt.status == Phase.STAGED) {
            val staged = attempt.event ?: pendingOutcome()
            try {
                check(canonicalAdmissionEvent(scope.id, staged, checkpointsEnabled) == staged &&
                    staged.text("eventId") == attempt.eventId && staged.path("turnNumber").longValue() == attempt.turnNumber &&
                    staged.path("payload").path("requestId").textValue() == request.identity.requestId)
            } catch (_: Exception) {
                pendingOutcome()
            }
            val actual = head.read(scope.id.toString()).getValue("throughTurn")
            if (actual !in attempt.throughTurn..attempt.turnNumber) changedIdentity()
            return publish(scope, active, checkPreviouslyAccepted = true)
        }
        if (attempt.toolCheckpointDigest != null || attempt.workspaceRevision != null) pendingOutcome()
        val lease = scope.lease(active)
        when (attempt.status) {
            Phase.READY, Phase.RUNNING -> if (lease == null || lease.deadline > clock.millis()) pendingOutcome()
            Phase.RELEASED -> if (lease != null) pendingOutcome()
            else -> pendingOutcome()
        }
        if (head.read(scope.id.toString()).getValue("throughTurn") != attempt.throughTurn) changedIdentity()
        val interrupted = attempt.copy(status = Phase.INTERRUPTED, ownerToken = null)
        scope.save(active, interrupted, saveRequest = true, leaseChange = LeaseChange(lease, null),
            conflictStatus = 503, requestGuard = scope.requestGuard(request.identity, record),
            requireEmptyToolCheckpoint = true)
        return interrupted.interrupted()
    }

    private fun resumeCheckpoint(scope: Member, body: JsonNode, authorized: Boolean): Map<String, Any> {
        if (!authorized) throw HttpFailure(401, "Session authentication required")
        requireFields(body, identityFields + setOf("throughTurn", "format"))
        val format = body.text("format")
        require(format in turnToolCheckpointFormats)
        val request = ClaimRequest(identity(body), throughTurn(body), ifUnseen = false)
        val stored = scope.storedRequest(request, validatePresence = true) ?: pendingOutcome()
        val recorded = stored.attempt
        recorded.terminalReceipt()?.let { return it }
        val active = scope.load(CURRENT, validatePresence = true) ?: pendingOutcome()
        val attempt = active.attempt
        if (attempt.identity.requestId != request.identity.requestId || attempt.eventId != recorded.eventId) pendingOutcome()
        checkRequest(attempt, request)
        attempt.terminalReceipt()?.let { return it }
        if (recorded.status !in renewablePhases && recorded.status != Phase.RELEASED) pendingOutcome()
        if (attempt.toolCheckpointDigest == null ||
            (recorded.toolCheckpointDigest != null && (recorded.toolCheckpointDigest != attempt.toolCheckpointDigest ||
                recorded.workspaceRevision != attempt.workspaceRevision))) pendingOutcome()

        val lease = scope.lease(active)
        when (attempt.status) {
            Phase.READY, Phase.RUNNING -> if (lease == null || lease.deadline > clock.millis()) pendingOutcome()
            Phase.RELEASED -> if (lease != null || attempt.hasEffects || attempt.workspaceRevision != null) pendingOutcome()
            else -> pendingOutcome()
        }
        val toolGuard = scope.resumeToolGuard(attempt, format)
        if (head.read(scope.id.toString()).getValue("throughTurn") != attempt.throughTurn) changedIdentity()

        val resumed = attempt.copy(status = Phase.READY, ownerToken = newToken())
        scope.save(active, resumed, saveRequest = true, leaseChange = LeaseChange(lease, nextDeadline()),
            conflictStatus = 503, requestGuard = scope.requestGuard(request.identity, stored), toolCheckpointGuard = toolGuard)
        return withLease(resumed.grant())
    }

    private fun stop(scope: Member, body: JsonNode): Map<String, Any> {
        val request = claimRequest(body)
        scope.requestRecord(request)?.terminalReceipt()?.let { return it }
        val active = scope.load(CURRENT)
        if (active == null || active.attempt.identity.requestId != request.identity.requestId) pendingOutcome()
        val attempt = active.attempt
        checkRequest(attempt, request)
        attempt.terminalReceipt()?.let { return it }
        if (attempt.status !in renewablePhases) pendingOutcome()
        val stopped = attempt.copy(status = Phase.STOPPED, ownerToken = null,
            toolCheckpointDigest = null, workspaceRevision = null)
        scope.save(active, stopped, saveRequest = true, leaseChange = LeaseChange(scope.lease(active), null),
            conflictStatus = 503)
        return stopped.stopped()
    }

    private fun receipt(scope: Member, body: JsonNode): Map<String, Any> {
        val presence = body.has("includeAdmission")
        requireFields(body, if (presence) setOf("requestId", "throughTurn", "includeAdmission") else setOf("requestId", "throughTurn"))
        if (presence) {
            val flag = body.path("includeAdmission")
            require(flag.isBoolean && flag.booleanValue()) { "includeAdmission must be true" }
        }
        val requestId = requestId(body)
        val through = throughTurn(body)
        val record = if (presence) scope.admissionRecord(requestId) else scope.requestRecord(requestId)
        if (record == null) {
            if (!presence) pendingOutcome()
            val actual = head.read(scope.id.toString()).getValue("throughTurn")
            if (actual != through) changedIdentity()
            return mapOf("status" to "unseen", "turnNumber" to through + 1)
        }
        if (record.throughTurn != through) changedIdentity()
        return record.terminalReceipt() ?: if (presence) {
            mapOf("status" to "recorded", "turnNumber" to record.turnNumber)
        } else pendingOutcome()
    }

    private fun pendingOutcome(): Nothing = throw HttpFailure(503, "Turn outcome is not confirmed")

    private fun recover(scope: Member, body: JsonNode): Map<String, Any> {
        val request = claimRequest(body)
        val record = scope.requestRecord(request)
        record?.terminalReceipt()?.let { return it }
        if (record?.status == Phase.RELEASED) return record.interrupted()
        val active = scope.load(CURRENT)
        if (active == null || active.attempt.identity.requestId != request.identity.requestId) {
            throw HttpFailure(409, "No matching turn attempt to recover")
        }
        checkRequest(active.attempt, request)
        return when (active.attempt.status) {
            Phase.COMPLETED -> active.attempt.receipt()
            Phase.INTERRUPTED, Phase.RELEASED -> active.attempt.interrupted()
            Phase.STOPPED -> active.attempt.stopped()
            Phase.STAGED -> publish(scope, active, checkPreviouslyAccepted = true)
            Phase.READY, Phase.RUNNING -> {
                val lease = scope.lease(active)
                if (lease != null && lease.deadline <= clock.millis()) {
                    if (active.attempt.hasRecoverableWrite) throw HttpFailure(409, "Another turn attempt is unresolved")
                    return retireExpired(scope, active, lease).attempt.interrupted()
                }
                if (active.attempt.status == Phase.RUNNING) throw HttpFailure(409, "Turn attempt is already running")
                throw HttpFailure(409, "Another turn attempt is unresolved")
            }
        }
    }

    private fun retireExpired(scope: Member, active: Stored, lease: Lease): Stored {
        val phase = if (active.attempt.hasEffects) Phase.INTERRUPTED else Phase.RELEASED
        val fenced = active.attempt.copy(status = phase, ownerToken = null,
            toolCheckpointDigest = active.attempt.toolCheckpointDigest.takeUnless { phase == Phase.INTERRUPTED })
        return scope.save(active, fenced, saveRequest = true, leaseChange = LeaseChange(lease, null))
    }

    private fun start(scope: Member, body: JsonNode): Map<String, Any> {
        requireFields(body, ownerFields)
        val active = scope.owned(body)
        val lease = scope.lease(active)
        when (active.attempt.status) {
            Phase.READY -> {
                if (lease != null) requireLiveLease(lease)
                scope.save(active, active.attempt.copy(status = Phase.RUNNING),
                    leaseChange = LeaseChange(lease, nextDeadline()))
            }
            // The exact owner may recover a lost response before running the model.
            Phase.RUNNING -> {
                requireLiveLease(lease)
                if (!scope.renew(active, lease, renewedDeadline(lease))) {
                    throw HttpFailure(409, "Turn admission changed concurrently")
                }
            }
            else -> throw HttpFailure(409, "Turn attempt cannot start")
        }
        return withLease(mapOf("status" to "running"))
    }

    private fun renew(scope: Member, body: JsonNode): Map<String, Any> {
        requireFields(body, ownerFields)
        repeat(32) {
            val active = scope.owned(body)
            val phase = active.attempt.status
            if (phase !in renewablePhases) throw HttpFailure(409, "Turn attempt cannot renew")
            val lease = scope.lease(active)
            // Missing leases are v4 state. Only its exact owner can establish a deadline.
            if (lease != null) requireLiveLease(lease)
            if (scope.renew(active, lease, renewedDeadline(lease))) {
                return withLease(mapOf("status" to phase.name.lowercase(java.util.Locale.ROOT)))
            }
        }
        throw HttpFailure(409, "Turn admission changed concurrently")
    }

    private fun tail(scope: Member, body: JsonNode, sessionAuthorized: Boolean): Map<String, Any?> {
        if (!checkpointsEnabled) throw HttpFailure(404, "Unknown route")
        val fields = ownerFields + setOf("throughTurn", "runtime", "format")
        requireFields(body, if (body.has("beforeTurn")) fields + "beforeTurn" else fields)
        val cursor = body.path("throughTurn")
        require(cursor.isIntegralNumber && cursor.canConvertToLong() && cursor.longValue() in 0 until Long.MAX_VALUE) {
            "Invalid admission turn cursor"
        }
        val through = cursor.longValue()
        val before = body.get("beforeTurn")?.let {
            require(it.isIntegralNumber && it.canConvertToLong() && it.longValue() in 2..through) {
                "Invalid durable tail cursor"
            }
            it.longValue()
        }
        val runtime = body.text("runtime")
        val format = body.text("format")

        fun requireOwner() {
            val active = scope.owned(body)
            if (active.attempt.status !in renewablePhases || active.attempt.throughTurn != through) {
                throw HttpFailure(409, "Durable tail does not match its admission")
            }
            requireLiveLease(scope.lease(active))
        }

        requireOwner()
        if (!sessionAuthorized) throw HttpFailure(401, "Session authentication required")
        requireCheckpointScope(runtime, format)
        val result = readConversationTail(turns, checkpoints, scope.id, through, before, runtime, format)
        requireOwner()
        return result
    }

    private fun toolCheckpoint(scope: Member, body: JsonNode, authorized: Boolean, save: Boolean): Map<String, Any> {
        if (!authorized) throw HttpFailure(401, "Session authentication required")
        val explicit = save && body.has("format")
        val format = if (explicit) body.text("format") else TURN_TOOL_CHECKPOINT_FORMAT
        if (explicit) require(format == TURN_TOOL_WRITE_CHECKPOINT_FORMAT || format == TURN_TOOL_CHAIN_CHECKPOINT_FORMAT)
        val write = format == TURN_TOOL_WRITE_CHECKPOINT_FORMAT || (explicit && body.has("workspaceRevision"))
        requireFields(body, when {
            write -> ownerFields + setOf("state", "format", "workspaceRevision")
            explicit -> ownerFields + setOf("state", "format")
            save -> ownerFields + "state"
            else -> ownerFields
        })
        val expected = if (write) {
            val revision = body.path("workspaceRevision")
            require(revision.isIntegralNumber && revision.canConvertToLong() && revision.longValue() >= 0)
            revision.longValue()
        } else null
        val active = scope.owned(body)
        if (active.attempt.status != Phase.RUNNING || (active.attempt.hasEffects && !active.attempt.hasRecoverableWrite)) {
            throw HttpFailure(409, "Turn does not authorize a tool checkpoint")
        }
        val lease = scope.lease(active)
        requireLiveLease(lease)
        return if (save) scope.saveToolCheckpoint(active, checkNotNull(lease), body.path("state"), format, expected)
        else scope.readToolCheckpoint(active, checkNotNull(lease))
    }

    private fun release(scope: Member, body: JsonNode): Map<String, Any> {
        val hasProof = body.has("noEffects")
        requireFields(body, if (hasProof) ownerFields + "noEffects" else ownerFields)
        require(!hasProof || body.path("noEffects").isBoolean) { "Invalid release proof" }
        val active = scope.owned(body)
        val phase = active.attempt.status
        val safeRunningRelease = phase == Phase.RUNNING && body.path("noEffects").booleanValue() && !active.attempt.hasEffects
        if (active.attempt.hasRecoverableWrite || (phase != Phase.READY && !safeRunningRelease)) {
            throw HttpFailure(409, "Turn attempt cannot be safely released")
        }
        val lease = scope.lease(active)
        if (lease != null) requireLiveLease(lease)
        scope.save(active, active.attempt.copy(status = Phase.RELEASED, ownerToken = null, toolCheckpointDigest = null), saveRequest = true,
            leaseChange = LeaseChange(lease, null))
        return mapOf("status" to "released")
    }

    private fun complete(scope: Member, body: JsonNode): Map<String, Any> {
        val hasRevision = body.has("workspaceRevision")
        requireFields(body, ownerFields + "event" + if (hasRevision) setOf("workspaceRevision") else emptySet())
        val workspaceRevision = body.get("workspaceRevision")?.let { revision ->
            require(revision.isIntegralNumber && revision.canConvertToLong() && revision.longValue() >= 0) {
                "Invalid workspace revision receipt"
            }
            revision.longValue()
        }
        val active = scope.owned(body)
        val attempt = active.attempt
        if (attempt.status != Phase.RUNNING && attempt.status != Phase.STAGED) {
            throw HttpFailure(409, "Turn attempt is not running")
        }
        if (attempt.hasRecoverableWrite && workspaceRevision != attempt.workspaceRevision) changedIdentity()
        val event = canonicalAdmissionEvent(scope.id, body.path("event"), checkpointsEnabled)
        if (event.text("eventId") != attempt.eventId || event.path("turnNumber").longValue() != attempt.turnNumber ||
            event.path("payload").path("requestId").textValue() != attempt.identity.requestId
        ) {
            throw HttpFailure(409, "Turn event does not match its admission")
        }
        if (attempt.status == Phase.STAGED) {
            if (attempt.event != event || attempt.workspaceRevision != workspaceRevision) changedIdentity()
            return publish(scope, active, checkPreviouslyAccepted = true)
        }

        val lease = scope.lease(active)
        requireLiveLease(lease)
        val staged = scope.save(active, attempt.copy(status = Phase.STAGED, event = event, workspaceRevision = workspaceRevision, toolCheckpointDigest = null),
            leaseChange = LeaseChange(lease, null))
        return publish(scope, staged, checkPreviouslyAccepted = false)
    }

    private fun publish(scope: Member, stored: Stored, checkPreviouslyAccepted: Boolean): Map<String, Any> {
        val attempt = stored.attempt
        val event = checkNotNull(attempt.event)
        val accepted = checkPreviouslyAccepted && acceptedAlready(scope.id, attempt, event)
        val cached = if (accepted) {
            false // No cache availability claim can be made from durable or queued evidence alone.
        } else {
            ingress.append(scope.id.toString(), event, privateCheckpoint = event.has("checkpoint")).getValue("cached") as Boolean
        }
        val completed = attempt.copy(status = Phase.COMPLETED, event = null, ownerToken = null, cached = cached)
        scope.save(stored, completed, saveRequest = true)
        return completed.receipt()
    }

    private fun acceptedAlready(member: Long, attempt: Attempt, event: JsonNode): Boolean {
        fun durable(): Boolean {
            val stored = turns.read(member, attempt.turnNumber, attempt.turnNumber).singleOrNull() ?: return false
            if (stored.eventId != attempt.eventId || stored.payload.canonicalPayload() != event.path("payload").canonicalPayload()) {
                throw HttpFailure(409, "Durable turn does not match its admission")
            }
            event.get("checkpoint")?.let { node ->
                val checkpoint = NativeCheckpoint.parse(node)
                val persisted = checkpoints.read(member, attempt.turnNumber, attempt.eventId, checkpoint.runtime, checkpoint.format)
                if (persisted["state"] != checkpoint.state) throw HttpFailure(409, "Durable checkpoint does not match its admission")
            }
            return true
        }
        if (durable() || head.awaitingExact(member, attempt.turnNumber, attempt.eventId, event)) return true
        // The worker may have committed the queued record between the reads.
        if (durable()) return true
        if (head.read(member.toString()).getValue("throughTurn") >= attempt.turnNumber) {
            throw HttpFailure(503, "Cannot verify the admitted turn acknowledgement")
        }
        return false
    }

    private enum class Phase { READY, RUNNING, STAGED, COMPLETED, RELEASED, INTERRUPTED, STOPPED }

    private data class Identity(val requestId: String, val inputHash: String)

    private data class ClaimRequest(val identity: Identity, val throughTurn: Long, val ifUnseen: Boolean)

    private fun claimRequest(body: JsonNode, allowUnseen: Boolean = false): ClaimRequest {
        val ifUnseen = allowUnseen && body.has("ifUnseen")
        requireFields(body, identityFields + "throughTurn" + if (ifUnseen) setOf("ifUnseen") else emptySet())
        if (ifUnseen) {
            val flag = body.path("ifUnseen")
            require(flag.isBoolean && flag.booleanValue()) { "ifUnseen must be true" }
        }
        return ClaimRequest(identity(body), throughTurn(body), ifUnseen)
    }

    private fun throughTurn(body: JsonNode): Long {
        val through = body.path("throughTurn")
        require(through.isIntegralNumber && through.canConvertToLong() && through.longValue() in 0 until Long.MAX_VALUE) {
            "Invalid admission turn cursor"
        }
        return through.longValue()
    }

    private fun checkRequest(attempt: Attempt, request: ClaimRequest) {
        checkIdentity(attempt, request.identity)
        if (attempt.throughTurn != request.throughTurn) changedIdentity()
    }

    private data class Attempt(
        val identity: Identity,
        val throughTurn: Long,
        val eventId: String,
        val status: Phase,
        val ownerToken: String? = null,
        val event: JsonNode? = null,
        val cached: Boolean? = null,
        val hasEffects: Boolean = false,
        val workspaceRevision: Long? = null,
        val toolCheckpointDigest: String? = null,
    ) {
        val turnNumber get() = throughTurn + 1
        val hasRecoverableWrite get() = hasEffects && toolCheckpointDigest != null && workspaceRevision != null

        fun grant(): Map<String, Any> = mapOf(
            "status" to "ready", "ownerToken" to checkNotNull(ownerToken), "eventId" to eventId, "turnNumber" to turnNumber,
        )

        fun interrupted(): Map<String, Any> = mapOf("status" to "interrupted", "turnNumber" to turnNumber, "hasEffects" to hasEffects)

        fun stopped(): Map<String, Any> =
            mapOf("status" to "stopped", "turnNumber" to turnNumber, "hasEffects" to hasEffects)

        fun terminalReceipt(): Map<String, Any>? = when (status) {
            Phase.COMPLETED -> receipt()
            Phase.INTERRUPTED -> interrupted()
            Phase.STOPPED -> stopped()
            else -> null
        }

        fun receipt(): Map<String, Any> = buildMap {
            put("status", "completed")
            put("eventId", eventId)
            put("turnNumber", turnNumber)
            put("cached", checkNotNull(cached))
            workspaceRevision?.let { put("workspaceRevision", it) }
        }
    }

    private data class Stored(val attempt: Attempt, val version: Long, val bytes: ByteArray)

    private data class Lease(val deadline: Long, val bytes: ByteArray)

    /** Null deadline clears the lease. Null prior lease compares as an absent row. */
    private data class LeaseChange(val prior: Lease?, val deadline: Long?)

    private fun nextDeadline(): Long = clock.millis() + leaseDurationMillis

    private fun renewedDeadline(lease: Lease?): Long = maxOf(nextDeadline(), lease?.deadline ?: 0L)

    private fun requireLiveLease(lease: Lease?) {
        if (lease == null) throw HttpFailure(409, "Turn attempt lease must be renewed")
        if (lease.deadline <= clock.millis()) throw HttpFailure(409, "Turn attempt lease expired")
    }

    private fun withLease(response: Map<String, Any>): Map<String, Any> = response + mapOf(
        "leaseDurationMs" to leaseDurationMillis, "renewAfterMs" to leaseDurationMillis / 3,
    )

    private inner class Member(val id: Long) {
        private val source = json.nodeFactory.numberNode(id)
        private val memberPrefix = prefix + scalarKey("long", source)
        private val currentKey = rowKey(CURRENT)
        private val leaseKey = rowKey(LEASE)
        private val toolTarget = json.nodeFactory.textNode("active")
        private val toolKey = toolCheckpointPrefix + scalarKey("long", source) + scalarKey("string", toolTarget)

        private fun requestTarget(requestId: String): String = "request:$requestId"

        fun requestRecord(requestId: String): Attempt? = load(requestTarget(requestId))?.attempt

        fun admissionRecord(requestId: String): Attempt? {
            val target = requestTarget(requestId)
            // Current claims write the request row atomically. A legacy current row
            // without that index must still prevent a false "unseen" result.
            load(target, validatePresence = true)?.let { return it.attempt }
            val current = load(CURRENT, validatePresence = true)?.attempt ?: return null
            if (current.identity.requestId == requestId) return current
            if (current.status in unresolvedPhases) pendingOutcome()
            return null
        }

        fun requestRecord(request: ClaimRequest): Attempt? = requestRecord(request.identity.requestId)
            ?.also { checkRequest(it, request) }

        fun storedRequest(request: ClaimRequest, validatePresence: Boolean = false): Stored? =
            load(requestTarget(request.identity.requestId), validatePresence)?.also { checkRequest(it.attempt, request) }

        fun requestGuard(identity: Identity, record: Stored?): StorageGuard =
            StorageGuard(rowKey(requestTarget(identity.requestId)), record?.bytes)

        fun owned(body: JsonNode): Stored {
            val identity = identity(body)
            val active = load(CURRENT)
            if (active?.attempt?.identity?.requestId != identity.requestId) {
                val saved = load(requestTarget(identity.requestId))?.attempt
                if (saved?.identity == identity && saved.status in setOf(Phase.INTERRUPTED, Phase.STOPPED)) {
                    rejectedExecution(saved.status)
                }
            }
            if (active == null) throw HttpFailure(409, "No active turn attempt")
            checkIdentity(active.attempt, identity)
            if (active.attempt.status in setOf(Phase.INTERRUPTED, Phase.STOPPED)) rejectedExecution(active.attempt.status)
            if (active.attempt.ownerToken != body.text("ownerToken")) throw HttpFailure(409, "Turn attempt owner changed")
            return active
        }

        private fun rejectedExecution(phase: Phase): Nothing =
            throw HttpFailure(409, if (phase == Phase.STOPPED) "Turn attempt was stopped" else "Turn attempt was interrupted")

        fun load(target: String, validatePresence: Boolean = false): Stored? {
            val bytes = storage.get(rowKey(target)) ?: return null
            return try {
                val edge = conversationEventReader.readTree(bytes)
                val properties = edge.path("properties")
                check(edge.path("source").longValue() == id && edge.path("target").textValue() == target)
                fun optional(name: String): JsonNode? = properties.get(name)?.takeUnless(JsonNode::isNull)
                val through = properties.path("through_turn")
                val attempt = Attempt(
                    Identity(properties.text("request_id"), properties.text("input_hash")),
                    through.longValue(), properties.text("event_id"),
                    Phase.valueOf(properties.text("status")), optional("owner_token")?.textValue(),
                    optional("event")?.let { conversationEventReader.readTree(it.textValue()) }, optional("cached")?.booleanValue(),
                    properties.path("has_effects").booleanValue(), optional("workspace_revision")?.longValue(),
                    optional("tool_checkpoint_sha256")?.textValue(),
                )
                if (validatePresence) {
                    val revision = optional("workspace_revision")
                    val digest = optional("tool_checkpoint_sha256")
                    check(through.isIntegralNumber && through.canConvertToLong() && attempt.throughTurn in 0 until Long.MAX_VALUE &&
                        conversationEventIdPattern.matches(attempt.identity.requestId) && hashPattern.matches(attempt.identity.inputHash) &&
                        conversationEventIdPattern.matches(attempt.eventId) &&
                        (target == CURRENT || target == requestTarget(attempt.identity.requestId)) &&
                        (revision == null || revision.isIntegralNumber && revision.canConvertToLong() && revision.longValue() >= 0) &&
                        (digest == null || digest.textValue()?.let(hashPattern::matches) == true) &&
                        (attempt.status != Phase.COMPLETED || optional("cached")?.isBoolean == true) &&
                        properties.path("has_effects").isBoolean)
                }
                Stored(attempt, edge.path("version").longValue(), bytes)
            } catch (_: Exception) {
                throw HttpFailure(503, "Stored turn admission is unavailable")
            }
        }

        fun lease(active: Stored): Lease? {
            val bytes = storage.get(leaseKey) ?: return null
            return try {
                val edge = conversationEventReader.readTree(bytes)
                val properties = edge.path("properties")
                val deadline = properties.path("lease_deadline_ms")
                check(edge.path("source").longValue() == id && edge.path("target").textValue() == LEASE &&
                    properties.text("status") == LEASE &&
                    properties.text("request_id") == active.attempt.identity.requestId &&
                    properties.text("owner_token") == active.attempt.ownerToken &&
                    deadline.isIntegralNumber && deadline.canConvertToLong() && deadline.longValue() > 0)
                Lease(deadline.longValue(), bytes)
            } catch (_: Exception) {
                throw HttpFailure(503, "Stored turn lease is unavailable")
            }
        }

        fun renew(active: Stored, lease: Lease?, deadline: Long): Boolean =
            storage.compareAndWrite(
                listOf(StorageGuard(currentKey, active.bytes), StorageGuard(leaseKey, lease?.bytes)),
                listOf(encodeLease(active.attempt, deadline)),
            )

        fun effect(active: Stored): AdmissionEffect {
            val row = encode(CURRENT, active.version + 1, active.attempt.copy(hasEffects = true))
            return AdmissionEffect(StorageGuard(currentKey, active.bytes), row)
        }

        fun saveToolCheckpoint(
            active: Stored, lease: Lease, value: JsonNode, format: String, expectedRevision: Long?,
        ): Map<String, Any> {
            val attempt = active.attempt
            val validated = toolCheckpointState(value, attempt.eventId, format)
            val state = validated.state
            require((validated.write != null) == (expectedRevision != null))
            val chain = format == TURN_TOOL_CHAIN_CHECKPOINT_FORMAT
            val priorBytes = if (attempt.toolCheckpointDigest == null) null else storage.get(toolKey)
            if (attempt.toolCheckpointDigest != null) {
                val prior = decodeToolCheckpoint(attempt, priorBytes)
                if (prior["format"] != format) changedIdentity()
                if (prior["state"] == state && attempt.workspaceRevision?.minus(1) == expectedRevision) {
                    verifyToolLease(active, lease)
                    return savedToolReceipt(attempt.workspaceRevision)
                }
                if (!chain || attempt.workspaceRevision != null || validated.write == null ||
                    !continuesToolCheckpoint(prior.getValue("state") as JsonNode, state)) changedIdentity()
            } else if (chain && validated.write != null) {
                changedIdentity()
            }
            val write = validated.write
            val plan = write?.let { workspaces.planSingleWrite(id, checkNotNull(expectedRevision), it.filename, it.content) }
            val revision = plan?.revision
            val encoded = json.writeValueAsString(state)
            val digest = toolCheckpointHash(encoded, revision, format)
            val properties = json.createObjectNode().put("event_id", attempt.eventId)
                .put("request_id", attempt.identity.requestId).put("input_hash", attempt.identity.inputHash)
                .put("through_turn", attempt.throughTurn).put("format", format).put("state", encoded)
            val row = mutableEdgeState(attempt.turnNumber, source, toolTarget, properties)
            val nextAttempt = attempt.copy(
                toolCheckpointDigest = digest, hasEffects = plan != null, workspaceRevision = revision,
            )
            val version = active.version + 1
            val next = encode(CURRENT, version, nextAttempt)
            val request = if (chain) {
                val recorded = storedRequest(ClaimRequest(attempt.identity, attempt.throughTurn, ifUnseen = false),
                    validatePresence = true) ?: pendingOutcome()
                val previous = recorded.attempt
                if (previous.eventId != attempt.eventId || previous.status !in renewablePhases ||
                    previous.toolCheckpointDigest != attempt.toolCheckpointDigest ||
                    previous.workspaceRevision != attempt.workspaceRevision || previous.hasEffects != attempt.hasEffects) {
                    pendingOutcome()
                }
                recorded
            } else null
            val guards = listOf(StorageGuard(currentKey, active.bytes), StorageGuard(leaseKey, lease.bytes),
                StorageGuard(toolKey, priorBytes)) + listOfNotNull(plan?.guard, request?.let { requestGuard(attempt.identity, it) })
            val requestRow = request?.let {
                encode(requestTarget(attempt.identity.requestId), version, nextAttempt.copy(ownerToken = null))
            }
            val rows = listOf(next, StorageRow(toolKey, json.writeValueAsBytes(row))) + listOfNotNull(plan?.row, requestRow)
            requireLiveLease(lease)
            if (!storage.compareAndWrite(guards, rows)) {
                if (plan != null && !storage.get(plan.guard.key).contentEquals(plan.guard.expected)) {
                    throw HttpFailure(409, "Workspace revision changed")
                }
                throw HttpFailure(409, "Turn admission changed concurrently")
            }
            return savedToolReceipt(revision)
        }

        private fun savedToolReceipt(revision: Long?): Map<String, Any> = buildMap {
            put("status", "saved")
            revision?.let { put("workspaceRevision", it) }
        }

        private fun toolCheckpointHash(encoded: String, revision: Long?, format: String): String {
            val value = if (revision == null) encoded else "$revision:$encoded"
            val material = if (format == TURN_TOOL_CHAIN_CHECKPOINT_FORMAT) "$format:${revision ?: 0}:$encoded" else value
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(material.toByteArray(Charsets.UTF_8)))
        }

        fun readToolCheckpoint(active: Stored, lease: Lease): Map<String, Any> {
            val result = decodeToolCheckpoint(active.attempt, storage.get(toolKey))
            verifyToolLease(active, lease)
            return result
        }

        private fun verifyToolLease(active: Stored, lease: Lease) {
            requireLiveLease(lease)
            if (!storage.get(currentKey).contentEquals(active.bytes) || !storage.get(leaseKey).contentEquals(lease.bytes)) {
                throw HttpFailure(409, "Turn admission changed concurrently")
            }
        }

        fun resumeToolGuard(attempt: Attempt, format: String): StorageGuard {
            val bytes = storage.get(toolKey) ?: pendingOutcome()
            val state = decodeToolCheckpoint(attempt, bytes)
            if (state["format"] != format) changedIdentity()
            if (attempt.hasRecoverableWrite) {
                val revision = attempt.workspaceRevision ?: pendingOutcome()
                if (revision <= 0 || workspaces.read(id.toString()).revision < revision) pendingOutcome()
            } else if (attempt.hasEffects || attempt.workspaceRevision != null) pendingOutcome()
            return StorageGuard(toolKey, bytes)
        }

        private fun decodeToolCheckpoint(attempt: Attempt, bytes: ByteArray?): Map<String, Any> {
            val digest = attempt.toolCheckpointDigest
            return try {
                if (digest == null) {
                    check(bytes == null)
                    mapOf("status" to "absent")
                } else {
                    val row = conversationEventReader.readTree(checkNotNull(bytes))
                    val props = row.path("properties")
                    val state = props.text("state")
                    val revision = attempt.workspaceRevision
                    val format = props.text("format")
                    val legacy = if (attempt.hasRecoverableWrite) TURN_TOOL_WRITE_CHECKPOINT_FORMAT else TURN_TOOL_CHECKPOINT_FORMAT
                    check(format == legacy || format == TURN_TOOL_CHAIN_CHECKPOINT_FORMAT)
                    val through = props.path("through_turn")
                    check(row.path("source").longValue() == id && row.path("target") == toolTarget &&
                        row.path("version").longValue() == attempt.turnNumber &&
                        props.text("event_id") == attempt.eventId && props.text("request_id") == attempt.identity.requestId &&
                        props.text("input_hash") == attempt.identity.inputHash && through.isIntegralNumber &&
                        through.canConvertToLong() && through.longValue() == attempt.throughTurn &&
                        toolCheckpointHash(state, revision, format) == digest)
                    val validated = toolCheckpointState(conversationEventReader.readTree(state), attempt.eventId, format)
                    check((validated.write != null) == attempt.hasRecoverableWrite)
                    buildMap {
                        put("format", format)
                        put("state", validated.state)
                        revision?.let { put("workspaceRevision", it) }
                    }
                }
            } catch (_: Exception) {
                throw HttpFailure(503, "Stored tool checkpoint is unavailable")
            }
        }

        fun save(
            before: Stored?,
            attempt: Attempt,
            saveRequest: Boolean = false,
            leaseChange: LeaseChange? = null,
            conflictStatus: Int = 409,
            requestGuard: StorageGuard? = null,
            requireEmptyToolCheckpoint: Boolean = false,
            toolCheckpointGuard: StorageGuard? = null,
        ): Stored {
            val version = (before?.version ?: 0) + 1
            val current = encode(CURRENT, version, attempt)
            val clearTool = before?.attempt?.toolCheckpointDigest != null && attempt.toolCheckpointDigest == null
            val toolBytes = if (clearTool) storage.get(toolKey) else null
            val rows = buildList {
                add(current)
                if (saveRequest) add(encode(requestTarget(attempt.identity.requestId), version, attempt.copy(ownerToken = null)))
                leaseChange?.deadline?.let { add(encodeLease(attempt, it)) }
            }
            val guards = buildList {
                add(StorageGuard(currentKey, before?.bytes))
                requestGuard?.let { add(it) }
                toolCheckpointGuard?.let { add(it) }
                if (requireEmptyToolCheckpoint) add(StorageGuard(toolKey, null))
                if (leaseChange != null) add(StorageGuard(leaseKey, leaseChange.prior?.bytes))
                if (clearTool) add(StorageGuard(toolKey, toolBytes))
            }
            val delete = buildList {
                if (leaseChange != null && leaseChange.deadline == null && leaseChange.prior != null) add(leaseKey)
                if (clearTool) add(toolKey)
            }
            if (!storage.compareAndWrite(guards, rows, delete)) {
                throw HttpFailure(conflictStatus, "Turn admission changed concurrently")
            }
            return Stored(attempt, version, current.value)
        }

        private fun encodeLease(attempt: Attempt, deadline: Long): StorageRow =
            encode(LEASE, deadline, attempt, leaseDeadline = deadline)

        private fun rowKey(target: String): ByteArray =
            memberPrefix + scalarKey("string", json.nodeFactory.textNode(target))

        private fun encode(target: String, version: Long, attempt: Attempt, leaseDeadline: Long? = null): StorageRow {
            val properties = json.createObjectNode()
                .put("request_id", attempt.identity.requestId)
                .put("input_hash", attempt.identity.inputHash)
                .put("through_turn", attempt.throughTurn)
                .put("event_id", attempt.eventId)
                .put("status", if (leaseDeadline == null) attempt.status.name else LEASE)
                .put("owner_token", attempt.ownerToken)
                .put("event", attempt.event?.let(json::writeValueAsString))
                .put("has_effects", attempt.hasEffects)
                .put("tool_checkpoint_sha256", attempt.toolCheckpointDigest)
            if (attempt.cached == null) properties.putNull("cached") else properties.put("cached", attempt.cached)
            if (attempt.workspaceRevision == null) properties.putNull("workspace_revision")
            else properties.put("workspace_revision", attempt.workspaceRevision)
            if (leaseDeadline == null) properties.putNull("lease_deadline_ms")
            else properties.put("lease_deadline_ms", leaseDeadline)
            val edge = mutableEdgeState(version, source, json.nodeFactory.textNode(target), properties)
            return StorageRow(rowKey(target), json.writeValueAsBytes(edge))
        }
    }

    private fun eventId(member: Long, requestId: String): String {
        val digest = MessageDigest.getInstance("SHA-256").digest(key(tenant, member.toString(), requestId))
        return "attempt:" + HexFormat.of().formatHex(digest)
    }

    private fun newToken(): String = UUID.randomUUID().toString()

    private fun requestId(body: JsonNode): String = body.text("requestId").also { request ->
        require(conversationEventIdPattern.matches(request)) { "Invalid turn request identity" }
    }

    private fun identity(body: JsonNode): Identity {
        val request = requestId(body)
        val hash = body.text("inputHash")
        require(hashPattern.matches(hash)) { "Invalid turn request identity" }
        return Identity(request, hash)
    }

    private fun checkIdentity(attempt: Attempt, requested: Identity) {
        if (attempt.identity != requested) changedIdentity()
    }

    private fun changedIdentity(): Nothing = throw HttpFailure(409, "Turn request identity does not match")

    private fun requireFields(body: JsonNode, fields: Set<String>) {
        require(body.isObject && body.fieldNames().asSequence().toSet() == fields) { "Invalid turn admission request" }
    }

    companion object {
        private const val CURRENT = "current"
        private const val LEASE = "lease"
        private val identityFields = setOf("requestId", "inputHash")
        private val ownerFields = identityFields + "ownerToken"
        private val hashPattern = Regex("[0-9a-f]{64}")
        private val renewablePhases = setOf(Phase.READY, Phase.RUNNING)
        private val unresolvedPhases = renewablePhases + Phase.STAGED
    }
}

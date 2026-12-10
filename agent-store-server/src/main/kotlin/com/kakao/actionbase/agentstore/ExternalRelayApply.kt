package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.core.JsonProcessingException
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest

internal class ExternalRelayApply(
    token: String,
    private val applyEvent: (ByteArray) -> Unit,
    private val applyTurns: (ByteArray) -> Unit,
) {
    private val tokenHash = hash(token)

    fun authorized(header: String?): Boolean {
        if (header == null || !header.substringBefore(' ').equals("Bearer", ignoreCase = true)) return false
        val supplied = header.substringAfter(' ', missingDelimiterValue = "").trimStart(' ')
        return MessageDigest.isEqual(tokenHash, hash(supplied))
    }

    fun apply(bytes: ByteArray, batch: Boolean) {
        try {
            if (batch) applyTurns(bytes) else applyEvent(bytes)
        } catch (_: JsonProcessingException) {
            throw HttpFailure(400, "Invalid apply event JSON")
        } catch (_: IllegalArgumentException) {
            throw HttpFailure(400, "Invalid apply event")
        } catch (failure: HttpFailure) {
            throw HttpFailure(failure.status, "Apply event rejected")
        } catch (_: Exception) {
            throw HttpFailure(503, "Durable apply failed")
        }
    }

    private fun hash(text: String): ByteArray = MessageDigest.getInstance("SHA-256").digest(text.toByteArray(UTF_8))
}

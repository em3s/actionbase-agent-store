package com.kakao.actionbase.agentstore

import com.fasterxml.jackson.databind.JsonNode
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Arrays

internal data class IndexScanRange(val start: ByteArray, val stop: ByteArray?)

internal fun immutableIndexRange(
    prefix: ByteArray,
    index: JsonNode,
    schema: JsonNode,
    ranges: String,
): IndexScanRange {
    val predicates = ranges.split(';').distinct()
    val fields = index.requiredArray("fields")
    require(predicates.size <= fields.size) { "Ranges must follow the leading index fields" }
    val properties = schema.optionalArray("properties").associateBy { it.name("name") }
    var base = prefix
    for ((position, predicate) in predicates.withIndex()) {
        val parts = predicate.split(':')
        require(parts.size == 3) { "Invalid range; expected field:operator:value" }
        val (field, operator, value) = parts
        val indexField = fields[position]
        require(field == indexField.name("field")) { "Ranges must follow the leading index fields" }
        require(position == predicates.lastIndex || operator == "eq") { "Only the final range may use an inequality" }
        val type = properties.getValue(field).scalarType()
        val descending = indexField.text("order") == "DESC"
        if (operator == "bt") {
            val endpoints = value.split(',')
            require(endpoints.size == 2) { "Between requires two range values" }
            val first = indexSegment(type, indexQueryValue(type, endpoints[0]), descending)
            val last = indexSegment(type, indexQueryValue(type, endpoints[1]), descending)
            val (lower, upper) = if (descending) last to first else first to last
            require(Arrays.compareUnsigned(lower, upper) <= 0) { "Between endpoints must be in ascending value order" }
            return IndexScanRange(base + lower, prefixSuccessor(base + upper))
        }
        val bound = base + indexSegment(type, indexQueryValue(type, value), descending)
        if (operator == "eq") {
            base = bound
            continue
        }
        // The successor skips every row sharing this field value, including all ties.
        val afterBound = checkNotNull(prefixSuccessor(bound))
        val afterBase = prefixSuccessor(base)
        when (operator) {
            "gte" -> return if (descending) IndexScanRange(base, afterBound) else IndexScanRange(bound, afterBase)
            "gt" -> return if (descending) IndexScanRange(base, bound) else IndexScanRange(afterBound, afterBase)
            "lte" -> return if (descending) IndexScanRange(bound, afterBase) else IndexScanRange(base, afterBound)
            "lt" -> return if (descending) IndexScanRange(afterBound, afterBase) else IndexScanRange(base, bound)
            else -> throw IllegalArgumentException("Unsupported range operator: $operator")
        }
    }
    return IndexScanRange(base, prefixSuccessor(base))
}

internal fun indexQueryValue(type: String, value: String): JsonNode {
    val factory = json.nodeFactory
    return when (type) {
        "string" -> factory.textNode(value)
        "long", "int" -> value.toLongOrNull()?.let(factory::numberNode)
        "double" -> value.toDoubleOrNull()?.takeIf(Double::isFinite)?.let(factory::numberNode)
        "float" -> value.toFloatOrNull()?.takeIf(Float::isFinite)?.let(factory::numberNode)
        "boolean" -> value.lowercase().toBooleanStrictOrNull()?.let(factory::booleanNode)
        else -> null
    } ?: throw IllegalArgumentException("Invalid range value for $type")
}

internal fun indexSegment(type: String, value: JsonNode, descending: Boolean): ByteArray {
    val segment = if (value.isNull || value.isMissingNode) byteArrayOf(0) else byteArrayOf(1) + scalarKey(type, value)
    return if (descending) segment.map { it.toInt().inv().toByte() }.toByteArray() else segment
}

internal fun scalarKey(type: String, value: JsonNode): ByteArray =
    when (type) {
        "string" -> {
            require(value.isTextual) { "Expected a string" }
            ByteArrayOutputStream().apply {
                for (byte in value.textValue().toByteArray(UTF_8)) {
                    write(byte.toInt())
                    if (byte == 0.toByte()) write(255)
                }
                write(0)
                write(0)
            }.toByteArray()
        }
        "long", "int" -> {
            val inRange = if (type == "int") value.canConvertToInt() else value.canConvertToLong()
            require(value.isIntegralNumber && inRange) { "Expected an integer in range" }
            ByteBuffer.allocate(Long.SIZE_BYTES).putLong(value.longValue() xor Long.MIN_VALUE).array()
        }
        "boolean" -> {
            require(value.isBoolean) { "Expected a Boolean" }
            byteArrayOf(if (value.booleanValue()) 1 else 0)
        }
        "float", "double" -> {
            require(value.isNumber && value.doubleValue().isFinite()) { "Expected a finite number" }
            val bits = (if (type == "float") value.floatValue().toDouble() else value.doubleValue()).toBits()
            val ordered = if (bits < 0) bits.inv() else bits xor Long.MIN_VALUE
            ByteBuffer.allocate(Long.SIZE_BYTES).putLong(ordered).array()
        }
        else -> error("Unsupported scalar type")
    }

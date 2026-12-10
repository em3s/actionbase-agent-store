package com.kakao.actionbase.light

import java.util.Arrays
import java.util.TreeMap

data class StorageRow(val key: ByteArray, val value: ByteArray)

interface LightStorage : AutoCloseable {
    fun get(key: ByteArray): ByteArray?
    fun putIfAbsent(key: ByteArray, value: ByteArray): Boolean
    fun write(rows: List<StorageRow>, delete: List<ByteArray> = emptyList())
    /** Returns false for a matching replay; a conflicting marker is an error. */
    fun writeOnce(marker: StorageRow, rows: List<StorageRow>): Boolean
    fun scan(prefix: ByteArray, after: ByteArray?, limit: Int): List<StorageRow>
}

internal class MemoryLightStorage : LightStorage {
    private val entries = TreeMap<ByteArray, ByteArray>(Arrays::compareUnsigned)

    @Synchronized
    override fun get(key: ByteArray): ByteArray? = entries[key]?.copyOf()

    @Synchronized
    override fun putIfAbsent(key: ByteArray, value: ByteArray): Boolean =
        entries.putIfAbsent(key.copyOf(), value.copyOf()) == null

    @Synchronized
    override fun write(rows: List<StorageRow>, delete: List<ByteArray>) {
        delete.forEach(entries::remove)
        rows.forEach { entries[it.key.copyOf()] = it.value.copyOf() }
    }

    @Synchronized
    override fun writeOnce(marker: StorageRow, rows: List<StorageRow>): Boolean {
        checkDistinctMarker(marker, rows)
        val previous = entries[marker.key]
        if (previous != null) {
            check(previous.contentEquals(marker.value)) { "Conflicting replay marker" }
            return false
        }
        write(rows + marker)
        return true
    }

    @Synchronized
    override fun scan(prefix: ByteArray, after: ByteArray?, limit: Int): List<StorageRow> =
        entries.tailMap(after ?: prefix, after == null).entries.asSequence()
            .takeWhile { it.key.size >= prefix.size && Arrays.mismatch(it.key, 0, prefix.size, prefix, 0, prefix.size) == -1 }
            .take(limit)
            .map { StorageRow(it.key.copyOf(), it.value.copyOf()) }
            .toList()

    override fun close() = Unit
}

internal fun checkDistinctMarker(marker: StorageRow, rows: List<StorageRow>) {
    require(rows.none { it.key.contentEquals(marker.key) }) { "Replay marker cannot be a data row" }
}

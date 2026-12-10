package com.kakao.actionbase.agentstore

import java.util.Arrays
import java.util.TreeMap

data class StorageRow(val key: ByteArray, val value: ByteArray)

interface AgentStoreStorage : AutoCloseable {
    fun get(key: ByteArray): ByteArray?
    fun putIfAbsent(key: ByteArray, value: ByteArray): Boolean
    fun write(rows: List<StorageRow>, delete: List<ByteArray> = emptyList())
    /** Returns false for a matching replay. Strict mode also rejects replacing different row bytes. */
    fun writeOnce(marker: StorageRow, rows: List<StorageRow>, requireUnchangedRows: Boolean = false): Boolean
    /** Atomically applies the batch only if guard bytes match; null means the guard must be absent. */
    fun compareAndWrite(
        guardKey: ByteArray,
        expected: ByteArray?,
        rows: List<StorageRow>,
        delete: List<ByteArray> = emptyList(),
    ): Boolean
    fun scan(prefix: ByteArray, after: ByteArray?, limit: Int): List<StorageRow>
}

internal class MemoryAgentStoreStorage : AgentStoreStorage {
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
    override fun writeOnce(marker: StorageRow, rows: List<StorageRow>, requireUnchangedRows: Boolean): Boolean {
        checkWriteOnceRows(marker, rows, requireUnchangedRows)
        val previous = entries[marker.key]
        if (previous != null) {
            check(previous.contentEquals(marker.value)) { "Conflicting replay marker" }
            return false
        }
        if (requireUnchangedRows) {
            for (row in rows) checkUnchangedRow(entries[row.key], row)
        }
        write(rows + marker)
        return true
    }

    @Synchronized
    override fun compareAndWrite(
        guardKey: ByteArray,
        expected: ByteArray?,
        rows: List<StorageRow>,
        delete: List<ByteArray>,
    ): Boolean {
        if (!entries[guardKey].contentEquals(expected)) return false
        write(rows, delete)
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

internal fun checkWriteOnceRows(marker: StorageRow, rows: List<StorageRow>, requireUnchangedRows: Boolean) {
    require(rows.none { it.key.contentEquals(marker.key) }) { "Replay marker cannot be a data row" }
    if (requireUnchangedRows && rows.size > 1) {
        val incoming = TreeMap<ByteArray, ByteArray>(Arrays::compareUnsigned)
        for (row in rows) checkUnchangedRow(incoming.put(row.key, row.value), row)
    }
}

internal fun checkUnchangedRow(previous: ByteArray?, row: StorageRow) {
    check(previous == null || previous.contentEquals(row.value)) { "Conflicting replay row" }
}

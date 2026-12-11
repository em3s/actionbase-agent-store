package com.kakao.actionbase.agentstore

import java.util.Arrays
import java.util.TreeMap

data class StorageRow(val key: ByteArray, val value: ByteArray)

data class StorageGuard(val key: ByteArray, val expected: ByteArray?)

data class ImmutableWrite(val marker: StorageRow, val row: StorageRow)

internal data class AdmissionEffect(val guard: StorageGuard, val row: StorageRow) {
    fun compareAndWrite(
        storage: AgentStoreStorage,
        target: StorageGuard,
        rows: List<StorageRow>,
        delete: List<ByteArray> = emptyList(),
        markEffect: Boolean = true,
    ): Boolean {
        val updated = storage.compareAndWrite(listOf(guard, target), if (markEffect) rows + row else rows, delete)
        // The transaction has already failed. This read only distinguishes a stale attempt from a target conflict.
        if (!updated && !storage.get(guard.key).contentEquals(guard.expected)) {
            throw HttpFailure(409, "Turn attempt changed before the managed effect")
        }
        return updated
    }
}

interface AgentStoreStorage : AutoCloseable {
    fun get(key: ByteArray): ByteArray?
    fun putIfAbsent(key: ByteArray, value: ByteArray): Boolean
    fun write(rows: List<StorageRow>, delete: List<ByteArray> = emptyList())
    /** Returns false for a matching replay. Strict mode also rejects replacing different row bytes. */
    fun writeOnce(marker: StorageRow, rows: List<StorageRow>, requireUnchangedRows: Boolean = false): Boolean
    /** Atomically stores all marker/row pairs; any byte mismatch aborts the entire batch. */
    fun writeImmutableBatch(events: List<ImmutableWrite>)

    /** Atomically applies the batch only if guard bytes match; null means the guard must be absent. */
    fun compareAndWrite(
        guardKey: ByteArray,
        expected: ByteArray?,
        rows: List<StorageRow>,
        delete: List<ByteArray> = emptyList(),
    ): Boolean = compareAndWrite(listOf(StorageGuard(guardKey, expected)), rows, delete)

    /** Atomically applies the batch only if every guard matches. A null expectation requires absence. */
    fun compareAndWrite(
        guards: List<StorageGuard>,
        rows: List<StorageRow>,
        delete: List<ByteArray> = emptyList(),
    ): Boolean
    /** Removes candidates whose current bytes still match, returning the number actually removed. */
    fun deleteMatching(rows: List<StorageRow>): Int

    fun scan(prefix: ByteArray, after: ByteArray?, limit: Int): List<StorageRow> =
        scanRange(prefix, prefixSuccessor(prefix), after, limit)

    /** Returns the last row under the prefix in unsigned byte order. */
    fun last(prefix: ByteArray): StorageRow?

    /** Scans in unsigned byte order. The optional pagination cursor is exclusive. */
    fun scanRange(
        startInclusive: ByteArray,
        stopExclusive: ByteArray?,
        after: ByteArray?,
        limit: Int,
    ): List<StorageRow>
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
    override fun writeImmutableBatch(events: List<ImmutableWrite>) {
        val missing = immutableBatchRows(events).filter { row ->
            val previous = entries[row.key]
            checkUnchangedRow(previous, row)
            previous == null
        }
        write(missing)
    }

    @Synchronized
    override fun compareAndWrite(
        guards: List<StorageGuard>,
        rows: List<StorageRow>,
        delete: List<ByteArray>,
    ): Boolean {
        if (guards.any { !entries[it.key].contentEquals(it.expected) }) return false
        write(rows, delete)
        return true
    }

    @Synchronized
    override fun deleteMatching(rows: List<StorageRow>): Int {
        var removed = 0
        for ((key, value) in rows) {
            if (entries[key].contentEquals(value)) {
                entries.remove(key)
                removed++
            }
        }
        return removed
    }

    @Synchronized
    override fun scanRange(
        startInclusive: ByteArray,
        stopExclusive: ByteArray?,
        after: ByteArray?,
        limit: Int,
    ): List<StorageRow> {
        val bounds = ScanBounds.of(startInclusive, stopExclusive, after, limit) ?: return emptyList()
        val tail = entries.tailMap(bounds.start, bounds.includeStart)
        val window = bounds.stop?.let { tail.headMap(it, false) } ?: tail
        return window.entries.asSequence()
            .take(limit)
            .map { StorageRow(it.key.copyOf(), it.value.copyOf()) }
            .toList()
    }

    @Synchronized
    override fun last(prefix: ByteArray): StorageRow? {
        val tail = entries.tailMap(prefix, true)
        val stop = prefixSuccessor(prefix)
        val row = (if (stop == null) tail else tail.headMap(stop, false)).lastEntry() ?: return null
        return StorageRow(row.key.copyOf(), row.value.copyOf())
    }

    override fun close() = Unit
}

internal fun immutableBatchRows(events: List<ImmutableWrite>): List<StorageRow> {
    val rows = TreeMap<ByteArray, ByteArray>(Arrays::compareUnsigned)
    for ((marker, row) in events) {
        require(!marker.key.contentEquals(row.key)) { "Replay marker cannot be a data row" }
        checkUnchangedRow(rows.putIfAbsent(marker.key, marker.value), marker)
        checkUnchangedRow(rows.putIfAbsent(row.key, row.value), row)
    }
    return rows.map { (key, value) -> StorageRow(key, value) }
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

internal data class ScanBounds(val start: ByteArray, val includeStart: Boolean, val stop: ByteArray?) {
    companion object {
        fun of(
            startInclusive: ByteArray,
            stopExclusive: ByteArray?,
            after: ByteArray?,
            limit: Int,
        ): ScanBounds? {
            require(limit >= 0) { "Scan limit must be nonnegative" }
            if (stopExclusive != null) {
                val comparison = Arrays.compareUnsigned(startInclusive, stopExclusive)
                require(comparison <= 0) { "Scan start must not exceed stop" }
                if (comparison == 0) return null
            }
            if (limit == 0) return null
            if (after == null || Arrays.compareUnsigned(after, startInclusive) < 0) {
                return ScanBounds(startInclusive, true, stopExclusive)
            }
            if (stopExclusive != null && Arrays.compareUnsigned(after, stopExclusive) >= 0) return null
            return ScanBounds(after, false, stopExclusive)
        }
    }
}

internal fun prefixSuccessor(prefix: ByteArray): ByteArray? {
    val last = prefix.indexOfLast { it != 0xff.toByte() }
    if (last < 0) return null
    return prefix.copyOf(last + 1).apply { this[last] = (this[last] + 1).toByte() }
}

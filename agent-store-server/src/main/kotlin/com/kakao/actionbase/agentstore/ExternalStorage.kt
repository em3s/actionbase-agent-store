package com.kakao.actionbase.agentstore

import io.slatedb.uniffi.Db
import io.slatedb.uniffi.DbBuilder
import io.slatedb.uniffi.DurabilityLevel
import io.slatedb.uniffi.IsolationLevel
import io.slatedb.uniffi.IterationOrder
import io.slatedb.uniffi.KeyRange
import io.slatedb.uniffi.ObjectStore
import io.slatedb.uniffi.ObjectStoreBuilder
import io.slatedb.uniffi.ObjectStoreType
import io.slatedb.uniffi.ScanOptions
import io.slatedb.uniffi.WriteBatch
import redis.clients.jedis.JedisPooled
import java.net.URI
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.write

fun createStorage(mode: String): AgentStoreStorage =
    when (mode) {
        "redis" -> RedisStorage(
            URI.create(System.getenv("ACTIONBASE_AGENT_STORE_REDIS_URI") ?: "redis://127.0.0.1:16379"),
            System.getenv("ACTIONBASE_AGENT_STORE_REDIS_KEYSPACE") ?: "actionbase-agent-store",
        )
        "slatedb" -> SlateStorage.open(
            requireNotNull(System.getenv("ACTIONBASE_AGENT_STORE_SLATE_URL")) { "ACTIONBASE_AGENT_STORE_SLATE_URL is required" },
            System.getenv("ACTIONBASE_AGENT_STORE_SLATE_PATH") ?: "actionbase-agent-store",
        )
        else -> error("Unsupported external storage mode: $mode")
    }

private class RedisStorage(uri: URI, keyspace: String) : AgentStoreStorage {
    init {
        require(keyspace.isNotEmpty() && '{' !in keyspace && '}' !in keyspace)
    }

    private val redis = JedisPooled(uri)
    private val valuesKey = "{$keyspace}:values".toByteArray()
    private val keys = listOf(valuesKey, "{$keyspace}:keys".toByteArray())

    override fun get(key: ByteArray): ByteArray? = redis.hget(valuesKey, key)

    override fun putIfAbsent(key: ByteArray, value: ByteArray): Boolean =
        redis.eval(PUT_IF_ABSENT, keys, listOf(key, value)) == 1L

    override fun write(rows: List<StorageRow>, delete: List<ByteArray>) {
        redis.eval(WRITE, keys, batchArguments(rows, delete))
    }

    override fun compareAndWrite(
        guards: List<StorageGuard>,
        rows: List<StorageRow>,
        delete: List<ByteArray>,
    ): Boolean {
        val arguments = buildList {
            add(guards.size.toString().toByteArray())
            for ((key, expected) in guards) {
                add(key)
                add(if (expected == null) "0".toByteArray() else "1".toByteArray())
                add(expected ?: byteArrayOf())
            }
            addAll(batchArguments(rows, delete))
        }
        return redis.eval(COMPARE_AND_WRITE, keys, arguments) == 1L
    }

    private fun batchArguments(rows: List<StorageRow>, delete: List<ByteArray>): List<ByteArray> = buildList {
        add(delete.size.toString().toByteArray())
        addAll(delete)
        for (row in rows) {
            add(row.key)
            add(row.value)
        }
    }

    override fun writeOnce(marker: StorageRow, rows: List<StorageRow>, requireUnchangedRows: Boolean): Boolean {
        checkWriteOnceRows(marker, rows, requireUnchangedRows)
        val arguments = buildList {
            add(marker.key)
            add(marker.value)
            add(if (requireUnchangedRows) "1".toByteArray() else "0".toByteArray())
            for (row in rows) {
                add(row.key)
                add(row.value)
            }
        }
        return when (redis.eval(WRITE_ONCE, keys, arguments)) {
            1L -> true
            0L -> false
            -1L -> error("Conflicting replay marker")
            else -> error("Conflicting replay row")
        }
    }

    override fun writeImmutableBatch(events: List<ImmutableWrite>) {
        if (events.isEmpty()) return
        val arguments = buildList {
            for ((key, value) in immutableBatchRows(events)) {
                add(key)
                add(value)
            }
        }
        check(redis.eval(WRITE_IMMUTABLE_BATCH, keys, arguments) == 1L) { "Conflicting immutable batch row" }
    }

    override fun deleteMatching(rows: List<StorageRow>): Int {
        if (rows.isEmpty()) return 0
        val arguments = buildList {
            for ((key, value) in rows) {
                add(key)
                add(value)
            }
        }
        return (redis.eval(DELETE_MATCHING, keys, arguments) as Long).toInt()
    }

    override fun scanRange(
        startInclusive: ByteArray,
        stopExclusive: ByteArray?,
        after: ByteArray?,
        limit: Int,
    ): List<StorageRow> {
        val bounds = ScanBounds.of(startInclusive, stopExclusive, after, limit) ?: return emptyList()
        val start = byteArrayOf(if (bounds.includeStart) '['.code.toByte() else '('.code.toByte()) + bounds.start
        val stop = bounds.stop?.let { byteArrayOf('('.code.toByte()) + it } ?: "+".toByteArray()
        @Suppress("UNCHECKED_CAST")
        val results = redis.eval(SCAN, keys, listOf(start, stop, limit.toString().toByteArray())) as List<ByteArray>
        return results.chunked(2).map { (key, value) -> StorageRow(key, value) }
    }

    override fun last(prefix: ByteArray): StorageRow? {
        val start = byteArrayOf('['.code.toByte()) + prefix
        val stop = prefixSuccessor(prefix)?.let { byteArrayOf('('.code.toByte()) + it } ?: "+".toByteArray()
        @Suppress("UNCHECKED_CAST")
        val result = redis.eval(LAST, keys, listOf(stop, start)) as List<ByteArray>
        return if (result.isEmpty()) null else StorageRow(result[0], result[1])
    }

    override fun close() = redis.close()

    companion object {
        // Both keys share the same Redis Cluster slot. Each script holds a consistent view of the index and rows.
        private val LAST = """
            local rows = redis.call('ZREVRANGEBYLEX', KEYS[2], ARGV[1], ARGV[2], 'LIMIT', 0, 1)
            if #rows == 0 then return {} end
            local value = redis.call('HGET', KEYS[1], rows[1])
            if not value then return redis.error_reply('Missing indexed storage row') end
            return {rows[1], value}
        """.trimIndent().toByteArray()

        private val PUT_IF_ABSENT = """
            local inserted = redis.call('HSETNX', KEYS[1], ARGV[1], ARGV[2])
            if inserted == 1 then redis.call('ZADD', KEYS[2], 0, ARGV[1]) end
            return inserted
        """.trimIndent().toByteArray()

        private val WRITE_ROWS = """
            local deletes = tonumber(ARGV[start])
            for i = start + 1, start + deletes do
                redis.call('HDEL', KEYS[1], ARGV[i])
                redis.call('ZREM', KEYS[2], ARGV[i])
            end
            for i = start + deletes + 1, #ARGV, 2 do
                redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
                redis.call('ZADD', KEYS[2], 0, ARGV[i])
            end
            return 1
        """.trimIndent()

        private val WRITE = ("local start = 1\n" + WRITE_ROWS).toByteArray()

        private val COMPARE_AND_WRITE = """
            local start = 2 + 3 * tonumber(ARGV[1])
            for i = 2, start - 1, 3 do
                local current = redis.call('HGET', KEYS[1], ARGV[i])
                if ARGV[i + 1] == '0' then
                    if current then return 0 end
                elseif current ~= ARGV[i + 2] then
                    return 0
                end
            end
            if #ARGV == start and ARGV[start] == '0' then return 1 end
            local index_type = redis.call('TYPE', KEYS[2]).ok
            if index_type ~= 'none' and index_type ~= 'zset' then
                return redis.error_reply('Invalid storage index type')
            end
            $WRITE_ROWS
        """.trimIndent().toByteArray()

        private val WRITE_ONCE = """
            local previous = redis.call('HGET', KEYS[1], ARGV[1])
            if previous then
                if previous == ARGV[2] then return 0 end
                return -1
            end
            if ARGV[3] == '1' then
                for i = 4, #ARGV, 2 do
                    local current = redis.call('HGET', KEYS[1], ARGV[i])
                    if current and current ~= ARGV[i + 1] then return -2 end
                end
            end
            redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
            redis.call('ZADD', KEYS[2], 0, ARGV[1])
            for i = 4, #ARGV, 2 do
                redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
                redis.call('ZADD', KEYS[2], 0, ARGV[i])
            end
            return 1
        """.trimIndent().toByteArray()

        private val WRITE_IMMUTABLE_BATCH = """
            local pending = {}
            for i = 1, #ARGV, 2 do
                local current = redis.call('HGET', KEYS[1], ARGV[i])
                if current then
                    if current ~= ARGV[i + 1] then return 0 end
                else
                    table.insert(pending, i)
                end
            end
            local index_type = redis.call('TYPE', KEYS[2]).ok
            if index_type ~= 'none' and index_type ~= 'zset' then
                return redis.error_reply('Invalid storage index type')
            end
            for _, i in ipairs(pending) do
                redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
                redis.call('ZADD', KEYS[2], 0, ARGV[i])
            end
            return 1
        """.trimIndent().toByteArray()

        private val DELETE_MATCHING = """
            local removed = 0
            for i = 1, #ARGV, 2 do
                if redis.call('HGET', KEYS[1], ARGV[i]) == ARGV[i + 1] then
                    removed = removed + redis.call('HDEL', KEYS[1], ARGV[i])
                    redis.call('ZREM', KEYS[2], ARGV[i])
                end
            end
            return removed
        """.trimIndent().toByteArray()

        private val SCAN = """
            local result = {}
            local keys = redis.call('ZRANGEBYLEX', KEYS[2], ARGV[1], ARGV[2], 'LIMIT', 0, ARGV[3])
            for _, key in ipairs(keys) do
                table.insert(result, key)
                table.insert(result, redis.call('HGET', KEYS[1], key))
            end
            return result
        """.trimIndent().toByteArray()
    }
}

private class SlateStorage(private val store: ObjectStore, private val db: Db) : AgentStoreStorage {
    private val lifecycle = ReentrantReadWriteLock()
    private var closed = false

    override fun get(key: ByteArray): ByteArray? = lifecycle.read {
        checkOpen()
        db.get(key).join()
    }

    override fun putIfAbsent(key: ByteArray, value: ByteArray): Boolean = lifecycle.write {
        checkOpen()
        db.begin(IsolationLevel.SERIALIZABLE_SNAPSHOT).join().use { transaction ->
            if (transaction.get(key).join() != null) {
                transaction.rollback().join()
                return@write false
            }
            transaction.put(key, value).join()
            transaction.commit().join().use { it.awaitDurable().join() }
            true
        }
    }

    override fun write(rows: List<StorageRow>, delete: List<ByteArray>) = lifecycle.write {
        checkOpen()
        if (rows.isEmpty() && delete.isEmpty()) return@write
        WriteBatch().use { batch ->
            for (key in delete) batch.delete(key)
            for (row in rows) batch.put(row.key, row.value)
            db.write(batch).join().use { it.awaitDurable().join() }
        }
        Unit
    }

    override fun writeOnce(marker: StorageRow, rows: List<StorageRow>, requireUnchangedRows: Boolean): Boolean = lifecycle.write {
        checkOpen()
        checkWriteOnceRows(marker, rows, requireUnchangedRows)
        db.begin(IsolationLevel.SERIALIZABLE_SNAPSHOT).join().use { transaction ->
            val previous = transaction.get(marker.key).join()
            if (previous != null) {
                transaction.rollback().join()
                check(previous.contentEquals(marker.value)) { "Conflicting replay marker" }
                // A prior durability wait may have failed after making the marker visible.
                db.flush().join()
                return@write false
            }
            for (row in rows) {
                if (requireUnchangedRows) checkUnchangedRow(transaction.get(row.key).join(), row)
                transaction.put(row.key, row.value).join()
            }
            transaction.put(marker.key, marker.value).join()
            transaction.commit().join().use { it.awaitDurable().join() }
            true
        }
    }

    override fun writeImmutableBatch(events: List<ImmutableWrite>) = lifecycle.write {
        checkOpen()
        if (events.isEmpty()) return@write
        val rows = immutableBatchRows(events)
        db.begin(IsolationLevel.SERIALIZABLE_SNAPSHOT).join().use { transaction ->
            val missing = rows.filter { row ->
                val previous = transaction.get(row.key).join()
                checkUnchangedRow(previous, row)
                previous == null
            }
            if (missing.isEmpty()) {
                transaction.rollback().join()
                // A prior apply may have made the rows visible before acknowledging durability.
                db.flush().join()
            } else {
                for ((key, value) in missing) transaction.put(key, value).join()
                transaction.commit().join().use { it.awaitDurable().join() }
            }
        }
        Unit
    }

    override fun compareAndWrite(
        guards: List<StorageGuard>,
        rows: List<StorageRow>,
        delete: List<ByteArray>,
    ): Boolean = lifecycle.write {
        checkOpen()
        db.begin(IsolationLevel.SERIALIZABLE_SNAPSHOT).join().use { transaction ->
            val matches = guards.all { transaction.get(it.key).join().contentEquals(it.expected) }
            if (!matches || (rows.isEmpty() && delete.isEmpty())) {
                transaction.rollback().join()
                return@write matches
            }
            for (key in delete) transaction.delete(key).join()
            for (row in rows) transaction.put(row.key, row.value).join()
            transaction.commit().join().use { it.awaitDurable().join() }
            true
        }
    }

    override fun deleteMatching(rows: List<StorageRow>): Int = lifecycle.write {
        checkOpen()
        if (rows.isEmpty()) return@write 0
        db.begin(IsolationLevel.SERIALIZABLE_SNAPSHOT).join().use { transaction ->
            var removed = 0
            for ((key, value) in rows) {
                if (transaction.get(key).join().contentEquals(value)) {
                    transaction.delete(key).join()
                    removed++
                }
            }
            if (removed == 0) {
                transaction.rollback().join()
            } else {
                transaction.commit().join().use { it.awaitDurable().join() }
            }
            removed
        }
    }

    override fun scanRange(
        startInclusive: ByteArray,
        stopExclusive: ByteArray?,
        after: ByteArray?,
        limit: Int,
    ): List<StorageRow> = lifecycle.read {
        checkOpen()
        val bounds = ScanBounds.of(startInclusive, stopExclusive, after, limit) ?: return@read emptyList()
        val range = KeyRange(bounds.start, bounds.includeStart, bounds.stop, false)
        db.scan(range).join().use { iterator ->
            iterator.nextBatch(limit).join().map { StorageRow(it.key(), it.value()) }
        }
    }

    override fun last(prefix: ByteArray): StorageRow? = lifecycle.read {
        checkOpen()
        val range = KeyRange(prefix, true, prefixSuccessor(prefix), false)
        val options = ScanOptions(DurabilityLevel.REMOTE, false, 64 * 1024L, true, 1, IterationOrder.DESCENDING, null, null)
        db.scanWithOptions(range, options).join().use { iterator ->
            iterator.nextBatch(1).join().firstOrNull()?.let { StorageRow(it.key(), it.value()) }
        }
    }

    override fun close() = lifecycle.write {
        if (closed) return@write
        closed = true
        store.use {
            db.use { db.shutdown().join() }
        }
        Unit
    }

    private fun checkOpen() = check(!closed) { "SlateDB storage is closed" }

    companion object {
        fun open(url: String, path: String): SlateStorage {
            SlateNativeLibrary.prepare()
            val store = if (url.startsWith("s3://")) {
                ObjectStoreBuilder.fromEnv(ObjectStoreType.S3).use { builder ->
                    builder.withUrl(url)
                    builder.build()
                }
            } else {
                ObjectStore.resolve(url)
            }
            return try {
                DbBuilder(path, store).use { builder -> SlateStorage(store, builder.build().join()) }
            } catch (failure: Throwable) {
                store.close()
                throw failure
            }
        }
    }
}

private object SlateNativeLibrary {
    private const val LIBRARY_OVERRIDE = "uniffi.component.slatedb.libraryOverride"

    @Synchronized
    fun prepare() {
        if (System.getProperty(LIBRARY_OVERRIDE) != null) return

        val os = System.getProperty("os.name").lowercase()
        val platform = when {
            os.startsWith("mac") -> "darwin"
            os.startsWith("linux") -> "linux"
            os.startsWith("windows") -> "win32"
            else -> error("SlateDB native library is unavailable for $os")
        }
        val architecture = when (val arch = System.getProperty("os.arch")) {
            "aarch64", "arm64" -> "aarch64"
            "amd64", "x86_64" -> "x86-64"
            else -> error("SlateDB native library is unavailable for $arch")
        }
        val library = System.mapLibraryName("slatedb_uniffi")
        val resource = "/$platform-$architecture/$library"

        // UniFFI 0.18.1 ships the binary in its JAR but loads it through System.load.
        val directory = Files.createTempDirectory("actionbase-slate-").also { it.toFile().deleteOnExit() }
        val libraryFile = directory.resolve(library).also { it.toFile().deleteOnExit() }
        requireNotNull(Db::class.java.getResourceAsStream(resource)) {
            "Missing SlateDB native library resource $resource"
        }.use { Files.copy(it, libraryFile, StandardCopyOption.REPLACE_EXISTING) }
        System.setProperty(LIBRARY_OVERRIDE, libraryFile.toAbsolutePath().toString())
    }
}

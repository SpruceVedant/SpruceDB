package io.sprucedb;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import org.junit.jupiter.api.Test;

public final class SpruceDatabaseIntegrationTest {
    @Test
    void persistenceAndTombstones() throws Exception {
        Path databasePath = newDatabasePath("persistence");
        DatabaseConfig config = DatabaseConfig.builder().path(databasePath).build();

        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            assertEquals(1L, database.putUtf8("name", "Vedant"), "first record ID");
            assertEquals(2L, database.putUtf8("name", "SpruceDB"), "duplicate-key record ID");
            assertEquals("SpruceDB", database.getUtf8("name").orElseThrow(), "latest value");
            assertEquals(3L, database.delete("name"), "delete record ID");
            assertTrue(database.getUtf8("name").isEmpty(), "tombstone must hide the value");
        }

        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            assertTrue(database.getUtf8("name").isEmpty(), "tombstone must survive restart");
            assertEquals(4L, database.putUtf8("name", "restarted"), "restored record ID");
            assertEquals("restarted", database.getUtf8("name").orElseThrow(), "value after restart");
        }
    }

    @Test
    void batchCompactionAndSnapshots() throws Exception {
        Path databasePath = newDatabasePath("compaction");
        DatabaseConfig config = DatabaseConfig.builder().path(databasePath).build();

        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            database.putUtf8("a", "a0");
            database.putUtf8("b", "b0");

            try (ReadSnapshot snapshot = database.createSnapshot()) {
                WriteBatch batch = database.createWriteBatch()
                        .put("a", bytes("a1"))
                        .put("b", bytes("b1"))
                        .put("c", bytes("c1"));
                BatchCommitResult committed = database.commit(batch);
                assertEquals(3, committed.operationCount(), "committed mutation count");
                database.putUtf8("a", "a2");

                CompactionResult compacted = database.compact();
                assertTrue(compacted.recordsAfter() <= compacted.recordsBefore(),
                        "compaction must not add visible versions");
                assertSnapshotValue(snapshot, "a", "a0");
                assertSnapshotValue(snapshot, "b", "b0");
                assertTrue(snapshot.get("c").isEmpty(), "snapshot must not see a later key");
                assertEquals("a2", database.getUtf8("a").orElseThrow(), "current a");
                assertEquals("b1", database.getUtf8("b").orElseThrow(), "current b");
                assertEquals("c1", database.getUtf8("c").orElseThrow(), "current c");
            }

            database.compact();
            database.putUtf8("b", "b2");
            WriteBatch nextBatch = database.createWriteBatch()
                    .delete("b")
                    .put("d", bytes("d1"));
            BatchCommitResult nextCommit = database.commit(nextBatch);
            assertEquals(2L, nextCommit.batchId(), "batch high-water after compaction");
            database.compact();
        }

        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            assertEquals("a2", database.getUtf8("a").orElseThrow(), "compacted a after restart");
            assertTrue(database.getUtf8("b").isEmpty(), "batch tombstone after restart");
            assertEquals("c1", database.getUtf8("c").orElseThrow(), "compacted c after restart");
            assertEquals("d1", database.getUtf8("d").orElseThrow(), "second batch after restart");
            assertEquals(3L, database.info().activeKeys(), "active key count");
        }
    }

    @Test
    void exclusiveOwnership() throws Exception {
        Path databasePath = newDatabasePath("locking");
        DatabaseConfig config = DatabaseConfig.builder().path(databasePath).build();
        try (SpruceDatabase owner = SpruceDatabase.open(config)) {
            assertEquals(0L, owner.info().activeKeys(), "new database active key count");
            try {
                SpruceDatabase.open(config).close();
                throw new AssertionError("second owner unexpectedly acquired the database");
            } catch (DatabaseAlreadyOpenException expected) {
                // Expected: the lifetime lock is held until the first database closes.
            }
        }
        try (SpruceDatabase reopened = SpruceDatabase.open(config)) {
            reopened.putUtf8("lock", "released");
        }
    }

    @Test
    void compactionWithNonContiguousBatchSubset() throws Exception {
        Path databasePath = newDatabasePath("batch-subset");
        DatabaseConfig config = DatabaseConfig.builder().path(databasePath).build();
        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            database.commit(database.createWriteBatch()
                    .put("first", bytes("batch-first"))
                    .put("middle", bytes("batch-middle"))
                    .put("last", bytes("batch-last")));
            database.putUtf8("middle", "newer-middle");
            database.compact();
        }

        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            assertEquals("batch-first", database.getUtf8("first").orElseThrow(),
                    "first retained batch mutation");
            assertEquals("newer-middle", database.getUtf8("middle").orElseThrow(),
                    "superseding ordinary mutation");
            assertEquals("batch-last", database.getUtf8("last").orElseThrow(),
                    "non-contiguous retained batch mutation");
        }
    }

    @Test
    void interruptedBatchRecovery() throws Exception {
        Path databasePath = newDatabasePath("interrupted-batch");
        try (StorageEngine database = new StorageEngine(
                databasePath,
                DurabilityMode.SYNC,
                100,
                1024 * 1024,
                channel -> channel.force(true),
                (point, mutationIndex) -> {
                    if (point == StorageEngine.BatchWritePoint.AFTER_MUTATION && mutationIndex == 1) {
                        throw new IOException("simulated process interruption");
                    }
                })) {
            assertEquals(1L, database.put("stable", "yes"), "stable record ID");
            try {
                database.commitBatch(List.of(
                        BatchOperation.put("partial-a", bytes("a")),
                        BatchOperation.put("partial-b", bytes("b"))));
                throw new AssertionError("interrupted batch unexpectedly committed");
            } catch (IOException expected) {
                assertTrue(expected.getMessage().contains("outcome is uncertain"),
                        "interrupted batch should poison the current engine");
            }
        }

        try (StorageEngine recovered = new StorageEngine(databasePath)) {
            assertEquals("yes", recovered.get("stable").orElseThrow(), "stable value after recovery");
            assertTrue(recovered.get("partial-a").isEmpty(), "uncommitted mutation must stay invisible");
            assertTrue(recovered.get("partial-b").isEmpty(), "unwritten mutation must stay invisible");
            assertEquals(4L, recovered.put("after-recovery", "ok"),
                    "record IDs consumed by an interrupted batch must not be reused");
        }
    }

    @Test
    void incompleteTailRecovery() throws Exception {
        Path databasePath = newDatabasePath("partial-tail");
        try (StorageEngine database = new StorageEngine(databasePath)) {
            database.put("stable", "yes");
        }
        Files.write(databasePath, new byte[] {0, 0}, StandardOpenOption.APPEND);

        try (StorageEngine recovered = new StorageEngine(databasePath)) {
            assertEquals("yes", recovered.get("stable").orElseThrow(), "value before partial tail");
            assertEquals(2L, recovered.put("after-tail", "ok"), "record ID after partial tail");
        }
        try (StorageEngine reopened = new StorageEngine(databasePath)) {
            assertEquals("ok", reopened.get("after-tail").orElseThrow(), "value after tail truncation");
        }
    }

    @Test
    void checksumFailure() throws Exception {
        Path databasePath = newDatabasePath("checksum");
        try (StorageEngine database = new StorageEngine(databasePath)) {
            database.put("key", "value");
        }
        byte[] bytes = Files.readAllBytes(databasePath);
        bytes[bytes.length - 1] ^= 1;
        Files.write(databasePath, bytes);

        try {
            new StorageEngine(databasePath).close();
            throw new AssertionError("checksum corruption was not detected");
        } catch (CorruptDatabaseException expected) {
            assertTrue(expected.frameOffset() >= BinaryFormat.HEADER_SIZE,
                    "corruption should identify its frame offset");
        }
    }

    @Test
    void legacyMigration() throws Exception {
        Path databasePath = newDatabasePath("legacy");
        Files.writeString(
                databasePath,
                "PUT|1|name|old\nmalformed\nPUT|2|name|new\nDELETE|3|gone|\n",
                StandardCharsets.UTF_8);

        try (SpruceDatabase database = SpruceDatabase.open(
                DatabaseConfig.builder().path(databasePath).build())) {
            assertEquals("new", database.getUtf8("name").orElseThrow(), "migrated duplicate key");
            assertTrue(database.getUtf8("gone").isEmpty(), "migrated tombstone");
            assertEquals(4L, database.putUtf8("after-migration", "ok"), "migrated high-water ID");
            assertEquals("SpruceDB Binary v4", database.info().format(), "migrated format");
        }
        Path backup = databasePath.resolveSibling(databasePath.getFileName() + ".legacy.bak");
        assertTrue(Files.exists(backup), "legacy source backup should be preserved");
    }

    private static Path newDatabasePath(String name) throws IOException {
        return Files.createTempDirectory("sprucedb-" + name + "-").resolve("spruce.db");
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static void assertSnapshotValue(ReadSnapshot snapshot, String key, String expected)
            throws IOException {
        String actual = new String(snapshot.get(key).orElseThrow(), StandardCharsets.UTF_8);
        assertEquals(expected, actual, "snapshot value for " + key);
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void assertEquals(Object expected, Object actual, String message) {
        if (!expected.equals(actual)) {
            throw new AssertionError(message + ": expected=" + expected + ", actual=" + actual);
        }
    }
}

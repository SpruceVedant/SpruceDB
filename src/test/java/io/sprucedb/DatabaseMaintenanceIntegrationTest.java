package io.sprucedb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import org.junit.jupiter.api.Test;

final class DatabaseMaintenanceIntegrationTest {
    @Test
    void verifiesWithoutChangingDatabaseBytes() throws Exception {
        Path databasePath = createDatabase("verify");
        byte[] before = Files.readAllBytes(databasePath);

        VerificationResult result = DatabaseMaintenance.verify(databasePath);

        assertTrue(result.clean());
        assertEquals(2L, result.frameCount());
        assertEquals(2L, result.activeKeys());
        assertEquals(2L, result.highWaterRecordId());
        assertEquals(result.fileSize(), result.validBytes());
        assertArrayEquals(before, Files.readAllBytes(databasePath));
    }

    @Test
    void repairsOnlyAnIncompleteTailAndPreservesTheOriginal() throws Exception {
        Path databasePath = createDatabase("tail-repair");
        long cleanSize = Files.size(databasePath);
        Files.write(databasePath, new byte[] {0, 0, 0}, StandardOpenOption.APPEND);

        VerificationResult before = DatabaseMaintenance.verify(databasePath);
        assertFalse(before.clean());
        assertTrue(before.incompleteTail());
        assertEquals(3L, before.trailingBytes());

        TailRepairResult repaired = DatabaseMaintenance.repairIncompleteTail(databasePath);

        assertTrue(repaired.repaired());
        assertEquals(3L, repaired.bytesRemoved());
        assertEquals(cleanSize, Files.size(databasePath));
        Path backup = repaired.backupPath().orElseThrow();
        assertEquals(cleanSize + 3, Files.size(backup));
        assertTrue(DatabaseMaintenance.verify(databasePath).clean());
    }

    @Test
    void refusesToRepairChecksumCorruption() throws Exception {
        Path databasePath = createDatabase("corrupt-repair");
        byte[] bytes = Files.readAllBytes(databasePath);
        bytes[bytes.length - 1] ^= 1;
        Files.write(databasePath, bytes);

        assertThrows(CorruptDatabaseException.class, () -> DatabaseMaintenance.verify(databasePath));
        assertThrows(CorruptDatabaseException.class,
                () -> DatabaseMaintenance.repairIncompleteTail(databasePath));
        assertFalse(Files.exists(databasePath.resolveSibling(
                databasePath.getFileName() + ".tail-repair.bak")));
    }

    @Test
    void backupAndRestoreRoundTripAreValidated() throws Exception {
        Path directory = Files.createTempDirectory("sprucedb-maintenance-roundtrip-");
        Path databasePath = directory.resolve("spruce.db");
        Path backupPath = directory.resolve("daily.spruce-backup");
        DatabaseConfig config = DatabaseConfig.builder().path(databasePath).build();

        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            database.putUtf8("name", "before-backup");
        }
        BackupResult backup = DatabaseMaintenance.backup(databasePath, backupPath);
        assertTrue(backup.verification().clean());

        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            database.putUtf8("name", "after-backup");
        }
        RestoreResult restore = DatabaseMaintenance.restore(databasePath, backupPath);

        assertTrue(restore.verification().clean());
        assertTrue(restore.replacedDatabaseBackupPath().isPresent());
        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            assertEquals("before-backup", database.getUtf8("name").orElseThrow());
        }
    }

    @Test
    void maintenanceRefusesAnOpenDatabase() throws Exception {
        Path databasePath = Files.createTempDirectory("sprucedb-maintenance-lock-")
                .resolve("spruce.db");
        DatabaseConfig config = DatabaseConfig.builder().path(databasePath).build();

        try (SpruceDatabase database = SpruceDatabase.open(config)) {
            assertEquals(0L, database.info().activeKeys());
            assertThrows(DatabaseAlreadyOpenException.class,
                    () -> DatabaseMaintenance.verify(databasePath));
        }
    }

    @Test
    void rejectsMalformedHeaderAndInternalTruncation() throws Exception {
        Path databasePath = createDatabase("structural-corruption");
        byte[] original = Files.readAllBytes(databasePath);

        byte[] badHeader = original.clone();
        badHeader[0] ^= 1;
        Files.write(databasePath, badHeader);
        assertThrows(IOException.class, () -> DatabaseMaintenance.verify(databasePath));

        Files.write(databasePath, original);
        byte[] truncated = java.util.Arrays.copyOf(original, BinaryFormat.HEADER_SIZE + 8);
        Files.write(databasePath, truncated);
        VerificationResult partial = DatabaseMaintenance.verify(databasePath);
        assertTrue(partial.incompleteTail());
        assertEquals(BinaryFormat.HEADER_SIZE, partial.validBytes());
    }

    @Test
    void everyPartialByteOfTheFinalFrameIsRepairable() throws Exception {
        Path originalPath = createDatabase("byte-truncation");
        byte[] original = Files.readAllBytes(originalPath);
        long finalFrameOffset;
        try (RandomAccessFile reader = new RandomAccessFile(originalPath.toFile(), "r")) {
            BinaryFormat.validateCurrentHeader(reader);
            reader.seek(BinaryFormat.HEADER_SIZE);
            finalFrameOffset = BinaryFormat.readNext(reader).nextOffset();
        }

        for (int length = Math.toIntExact(finalFrameOffset + 1); length < original.length; length++) {
            Path candidate = Files.createTempDirectory("sprucedb-truncated-frame-")
                    .resolve("spruce.db");
            Files.write(candidate, java.util.Arrays.copyOf(original, length));

            VerificationResult verification = DatabaseMaintenance.verify(candidate);
            assertTrue(verification.incompleteTail(), "expected incomplete tail at byte " + length);
            TailRepairResult repair = DatabaseMaintenance.repairIncompleteTail(candidate);
            assertTrue(repair.repaired(), "expected repair at byte " + length);
            assertTrue(repair.verification().clean(), "expected clean repair at byte " + length);
            assertEquals(finalFrameOffset, repair.bytesAfter());
        }
    }

    private static Path createDatabase(String name) throws Exception {
        Path databasePath = Files.createTempDirectory("sprucedb-maintenance-" + name + "-")
                .resolve("spruce.db");
        try (SpruceDatabase database = SpruceDatabase.open(
                DatabaseConfig.builder().path(databasePath).build())) {
            database.putUtf8("name", "SpruceDB");
            database.putUtf8("language", "Java");
        }
        return databasePath;
    }
}

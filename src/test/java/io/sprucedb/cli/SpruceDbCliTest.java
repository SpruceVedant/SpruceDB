package io.sprucedb.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

final class SpruceDbCliTest {
    @Test
    void operatesOnAnExplicitDatabasePath() throws Exception {
        Path databasePath = Files.createTempDirectory("sprucedb-cli-").resolve("custom.db");

        Invocation put = invoke("--database", databasePath.toString(), "put", "name", "Vedant");
        Invocation get = invoke("--database", databasePath.toString(), "get", "name");
        Invocation info = invoke("--database", databasePath.toString(), "info");

        assertEquals(0, put.exitCode());
        assertEquals("PUT 1" + System.lineSeparator(), put.output());
        assertEquals(0, get.exitCode());
        assertEquals("Vedant" + System.lineSeparator(), get.output());
        assertEquals(0, info.exitCode());
        assertTrue(info.output().contains("Format: SpruceDB Binary v4"));
        assertTrue(info.output().contains("High-water commit sequence: 1"));
    }

    @Test
    void printsHelpWithoutOpeningADatabase() {
        Invocation invocation = invoke("--help");
        assertEquals(0, invocation.exitCode());
        assertTrue(invocation.output().startsWith("Usage:"));
        assertEquals("", invocation.error());
    }

    @Test
    void rejectsInvalidArguments() {
        Invocation invocation = invoke("--database", "only-a-path");
        assertEquals(2, invocation.exitCode());
        assertTrue(invocation.error().contains("requires a path followed by a command"));
    }

    @Test
    void verifiesBacksUpRepairsAndRestores() throws Exception {
        Path directory = Files.createTempDirectory("sprucedb-cli-maintenance-");
        Path databasePath = directory.resolve("spruce.db");
        Path backupPath = directory.resolve("spruce.backup");
        assertEquals(0, invoke("--database", databasePath.toString(), "put", "name", "Vedant").exitCode());

        Invocation verify = invoke("--database", databasePath.toString(), "verify");
        assertEquals(0, verify.exitCode());
        assertTrue(verify.output().contains("Verification completed: CLEAN"));

        Invocation backup = invoke(
                "--database", databasePath.toString(), "backup", backupPath.toString());
        assertEquals(0, backup.exitCode());
        assertTrue(backup.output().contains("Backup completed and verified."));

        Files.write(databasePath, new byte[] {0, 0}, java.nio.file.StandardOpenOption.APPEND);
        Invocation repair = invoke(
                "--database", databasePath.toString(), "repair", "--truncate-tail");
        assertEquals(0, repair.exitCode());
        assertTrue(repair.output().contains("Bytes removed: 2"));

        assertEquals(0, invoke("--database", databasePath.toString(), "put", "name", "changed").exitCode());
        Invocation restore = invoke(
                "--database", databasePath.toString(), "restore", backupPath.toString());
        assertEquals(0, restore.exitCode());
        assertTrue(restore.output().contains("Restore completed and verified."));
        assertEquals("Vedant" + System.lineSeparator(),
                invoke("--database", databasePath.toString(), "get", "name").output());
    }

    private static Invocation invoke(String... arguments) {
        ByteArrayOutputStream outputBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream errorBytes = new ByteArrayOutputStream();
        try (PrintStream output = new PrintStream(outputBytes, true, StandardCharsets.UTF_8);
                PrintStream error = new PrintStream(errorBytes, true, StandardCharsets.UTF_8)) {
            int exitCode = SpruceDbCli.run(arguments, output, error);
            return new Invocation(
                    exitCode,
                    outputBytes.toString(StandardCharsets.UTF_8),
                    errorBytes.toString(StandardCharsets.UTF_8));
        }
    }

    private record Invocation(int exitCode, String output, String error) {
    }
}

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

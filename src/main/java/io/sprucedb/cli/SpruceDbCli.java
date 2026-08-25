package io.sprucedb.cli;

import io.sprucedb.BackupResult;
import io.sprucedb.CompactionResult;
import io.sprucedb.DatabaseConfig;
import io.sprucedb.DatabaseInfo;
import io.sprucedb.DatabaseMaintenance;
import io.sprucedb.RestoreResult;
import io.sprucedb.SpruceDatabase;
import io.sprucedb.TailRepairResult;
import io.sprucedb.VerificationResult;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;

/** Command-line entry point for a local SpruceDB database. */
public final class SpruceDbCli {
    private static final String DEFAULT_DATABASE_FILE = "spruce.db";

    private SpruceDbCli() {
    }

    /**
     * Runs the command-line client.
     *
     * @param args command-line arguments
     */
    public static void main(String[] args) {
        int exitCode = run(args, System.out, System.err);
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    static int run(String[] args, PrintStream output, PrintStream error) {
        ParsedArguments parsed;
        try {
            parsed = parseArguments(args);
        } catch (IllegalArgumentException exception) {
            error.println(exception.getMessage());
            printUsage(error);
            return 2;
        }

        if (parsed.help()) {
            printUsage(output);
            return 0;
        }

        try {
            if (executeMaintenance(parsed.databasePath(), parsed.commandArguments(), output)) {
                return 0;
            }
            DatabaseConfig config = DatabaseConfig.builder().path(parsed.databasePath()).build();
            try (SpruceDatabase database = SpruceDatabase.open(config)) {
                execute(database, parsed.commandArguments(), output);
            }
            return 0;
        } catch (IllegalArgumentException exception) {
            error.println(exception.getMessage());
            printUsage(error);
            return 2;
        } catch (IOException exception) {
            error.println("Database error: " + exception.getMessage());
            return 1;
        }
    }

    private static boolean executeMaintenance(Path databasePath, String[] args, PrintStream output)
            throws IOException {
        String command = args[0].toLowerCase(Locale.ROOT);
        switch (command) {
            case "verify" -> {
                requireArgumentCount(args, 1);
                printVerification(DatabaseMaintenance.verify(databasePath), output);
                return true;
            }
            case "repair" -> {
                requireArgumentCount(args, 2);
                if (!"--truncate-tail".equals(args[1])) {
                    throw new IllegalArgumentException("repair requires --truncate-tail");
                }
                printRepair(DatabaseMaintenance.repairIncompleteTail(databasePath), output);
                return true;
            }
            case "backup" -> {
                requireArgumentCount(args, 2);
                printBackup(DatabaseMaintenance.backup(databasePath, Path.of(args[1])), output);
                return true;
            }
            case "restore" -> {
                requireArgumentCount(args, 2);
                printRestore(DatabaseMaintenance.restore(databasePath, Path.of(args[1])), output);
                return true;
            }
            default -> {
                return false;
            }
        }
    }

    private static void execute(SpruceDatabase database, String[] args, PrintStream output)
            throws IOException {
        String command = args[0].toLowerCase(Locale.ROOT);
        switch (command) {
            case "put" -> {
                requireArgumentCount(args, 3);
                output.println("PUT " + database.putUtf8(args[1], args[2]));
            }
            case "get" -> {
                requireArgumentCount(args, 2);
                output.println(database.getUtf8(args[1]).orElse("(not found)"));
            }
            case "delete" -> {
                requireArgumentCount(args, 2);
                output.println("DELETE " + database.delete(args[1]));
            }
            case "compact" -> {
                requireArgumentCount(args, 1);
                CompactionResult result = database.compact();
                output.println("Compaction completed.");
                output.println("Records before: " + result.recordsBefore());
                output.println("Records after: " + result.recordsAfter());
                output.println("Bytes before: " + result.bytesBefore());
                output.println("Bytes after: " + result.bytesAfter());
            }
            case "info" -> {
                requireArgumentCount(args, 1);
                printInfo(database.info(), output);
            }
            default -> throw new IllegalArgumentException("Unknown command: " + args[0]);
        }
    }

    private static ParsedArguments parseArguments(String[] args) {
        if (args.length == 1 && ("--help".equals(args[0]) || "-h".equals(args[0]))) {
            return new ParsedArguments(Path.of(DEFAULT_DATABASE_FILE), new String[0], true);
        }

        Path databasePath = Path.of(DEFAULT_DATABASE_FILE);
        int commandIndex = 0;
        if (args.length > 0 && "--database".equals(args[0])) {
            if (args.length < 3) {
                throw new IllegalArgumentException("--database requires a path followed by a command");
            }
            databasePath = Path.of(args[1]);
            commandIndex = 2;
        }
        if (commandIndex >= args.length) {
            throw new IllegalArgumentException("A command is required");
        }
        return new ParsedArguments(
                databasePath,
                Arrays.copyOfRange(args, commandIndex, args.length),
                false);
    }

    private static void printInfo(DatabaseInfo info, PrintStream output) {
        output.println("Format: " + info.format());
        output.println("Checksums: " + info.checksums());
        output.println("Durability: " + info.durability());
        output.println("File size: " + info.fileSize() + " bytes");
        output.println("Active keys: " + info.activeKeys());
        output.println("High-water record ID: " + info.highWaterRecordId());
        output.println("High-water batch ID: " + info.highWaterBatchId());
        output.println("High-water commit sequence: " + info.highWaterCommitSequence());
        output.println("Active snapshots: " + info.activeSnapshotCount());
        output.println("Oldest snapshot sequence: "
                + (info.oldestActiveSnapshotSequence().isPresent()
                        ? info.oldestActiveSnapshotSequence().getAsLong()
                        : "(none)"));
    }

    private static void printVerification(VerificationResult result, PrintStream output) {
        output.println(result.clean() ? "Verification completed: CLEAN" : "Verification completed: REPAIRABLE TAIL");
        output.println("Format: " + result.format());
        output.println("Checksums: " + result.checksums());
        output.println("File size: " + result.fileSize() + " bytes");
        output.println("Valid bytes: " + result.validBytes());
        output.println("Frames: " + result.frameCount());
        output.println("Active keys: " + result.activeKeys());
        output.println("High-water record ID: " + result.highWaterRecordId());
        output.println("High-water batch ID: " + result.highWaterBatchId());
        output.println("High-water commit sequence: " + result.highWaterCommitSequence());
        output.println("Trailing bytes: " + result.trailingBytes());
    }

    private static void printRepair(TailRepairResult result, PrintStream output) {
        output.println(result.repaired() ? "Tail repair completed." : "No repair needed.");
        output.println("Bytes before: " + result.bytesBefore());
        output.println("Bytes after: " + result.bytesAfter());
        output.println("Bytes removed: " + result.bytesRemoved());
        output.println("Backup: " + result.backupPath().map(Path::toString).orElse("(none)"));
    }

    private static void printBackup(BackupResult result, PrintStream output) {
        output.println("Backup completed and verified.");
        output.println("Source: " + result.databasePath());
        output.println("Backup: " + result.backupPath());
        output.println("Bytes copied: " + result.bytesCopied());
    }

    private static void printRestore(RestoreResult result, PrintStream output) {
        output.println("Restore completed and verified.");
        output.println("Source backup: " + result.backupPath());
        output.println("Database: " + result.databasePath());
        output.println("Bytes restored: " + result.bytesRestored());
        output.println("Replaced database backup: "
                + result.replacedDatabaseBackupPath().map(Path::toString).orElse("(none)"));
    }

    private static void requireArgumentCount(String[] args, int expected) {
        if (args.length != expected) {
            throw new IllegalArgumentException("Invalid number of arguments for " + args[0]);
        }
    }

    private static void printUsage(PrintStream output) {
        output.println("Usage: java -jar sprucedb.jar [--database <path>] put <key> <value>");
        output.println("       java -jar sprucedb.jar [--database <path>] get <key>");
        output.println("       java -jar sprucedb.jar [--database <path>] delete <key>");
        output.println("       java -jar sprucedb.jar [--database <path>] compact");
        output.println("       java -jar sprucedb.jar [--database <path>] info");
        output.println("       java -jar sprucedb.jar [--database <path>] verify");
        output.println("       java -jar sprucedb.jar [--database <path>] repair --truncate-tail");
        output.println("       java -jar sprucedb.jar [--database <path>] backup <destination>");
        output.println("       java -jar sprucedb.jar [--database <path>] restore <backup>");
    }

    private record ParsedArguments(Path databasePath, String[] commandArguments, boolean help) {
    }
}

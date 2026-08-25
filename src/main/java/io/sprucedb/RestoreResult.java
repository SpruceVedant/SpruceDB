package io.sprucedb;

import java.nio.file.Path;
import java.util.Optional;

/**
 * Outcome of restoring a validated backup into a closed database path.
 *
 * @param backupPath normalized restore source
 * @param databasePath normalized restored database path
 * @param replacedDatabaseBackupPath preserved replaced database, or empty for a new target
 * @param bytesRestored restored file size
 * @param verification clean restored-database verification
 */
public record RestoreResult(
        Path backupPath,
        Path databasePath,
        Optional<Path> replacedDatabaseBackupPath,
        long bytesRestored,
        VerificationResult verification) {
}

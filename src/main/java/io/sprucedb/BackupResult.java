package io.sprucedb;

import java.nio.file.Path;

/**
 * Outcome of creating and validating a database backup.
 *
 * @param databasePath normalized source database path
 * @param backupPath normalized backup destination
 * @param bytesCopied copied file size
 * @param verification clean backup verification
 */
public record BackupResult(
        Path databasePath,
        Path backupPath,
        long bytesCopied,
        VerificationResult verification) {
}

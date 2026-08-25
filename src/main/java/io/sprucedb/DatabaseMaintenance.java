package io.sprucedb;

import java.io.IOException;
import java.nio.file.Path;

/** Offline integrity, repair, backup, and restore operations for SpruceDB files. */
public final class DatabaseMaintenance {
    private DatabaseMaintenance() {
    }

    /**
     * Scans a current-format database without modifying its bytes.
     *
     * @param databasePath closed database file to verify
     * @return complete verification measurements
     * @throws IOException if the file cannot be locked, read, or validated
     */
    public static VerificationResult verify(Path databasePath) throws IOException {
        return StorageEngine.verifyDatabase(databasePath);
    }

    /**
     * Removes only an incomplete trailing frame after preserving the original file.
     *
     * @param databasePath closed database file to repair
     * @return repair measurements and backup location
     * @throws IOException if corruption is not a repairable tail or repair cannot complete safely
     */
    public static TailRepairResult repairIncompleteTail(Path databasePath) throws IOException {
        return StorageEngine.repairIncompleteTail(databasePath);
    }

    /**
     * Copies a clean, closed database to a new path and validates the copy.
     *
     * @param databasePath source database
     * @param backupPath destination that must not already exist
     * @return validated backup measurements
     * @throws IOException if either path is unsafe or the backup cannot be validated
     */
    public static BackupResult backup(Path databasePath, Path backupPath) throws IOException {
        return StorageEngine.backupDatabase(databasePath, backupPath);
    }

    /**
     * Replaces a closed database with a clean backup, preserving the replaced file.
     *
     * @param databasePath target database path
     * @param backupPath clean backup source
     * @return restore measurements and optional replaced-file backup location
     * @throws IOException if locking, validation, or replacement fails
     */
    public static RestoreResult restore(Path databasePath, Path backupPath) throws IOException {
        return StorageEngine.restoreDatabase(databasePath, backupPath);
    }
}

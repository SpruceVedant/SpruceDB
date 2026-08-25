package io.sprucedb;

import java.nio.file.Path;
import java.util.Optional;

/**
 * Outcome of an explicit incomplete-tail repair.
 *
 * @param databasePath normalized repaired database path
 * @param backupPath original-file backup, or empty when no repair was required
 * @param bytesBefore file size before repair
 * @param bytesAfter file size after repair
 * @param verification clean post-repair verification
 */
public record TailRepairResult(
        Path databasePath,
        Optional<Path> backupPath,
        long bytesBefore,
        long bytesAfter,
        VerificationResult verification) {

    /**
     * Returns whether any database bytes were removed.
     *
     * @return true when an incomplete tail was removed
     */
    public boolean repaired() {
        return bytesAfter < bytesBefore;
    }

    /**
     * Returns the number of bytes removed from the incomplete tail.
     *
     * @return removed byte count
     */
    public long bytesRemoved() {
        return bytesBefore - bytesAfter;
    }
}

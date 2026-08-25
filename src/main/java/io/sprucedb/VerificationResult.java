package io.sprucedb;

import java.nio.file.Path;

/**
 * Results from a complete read-only scan of a SpruceDB binary file.
 *
 * @param databasePath normalized database path
 * @param format detected storage format
 * @param checksums checksum algorithm
 * @param fileSize total file size in bytes
 * @param validBytes bytes through the final complete frame
 * @param frameCount complete frames scanned
 * @param activeKeys keys whose latest committed version is a value
 * @param highWaterRecordId greatest allocated record ID
 * @param highWaterBatchId greatest allocated batch ID
 * @param highWaterCommitSequence greatest committed sequence
 * @param incompleteTail whether bytes after the valid boundary form an incomplete frame
 */
public record VerificationResult(
        Path databasePath,
        String format,
        String checksums,
        long fileSize,
        long validBytes,
        long frameCount,
        long activeKeys,
        long highWaterRecordId,
        long highWaterBatchId,
        long highWaterCommitSequence,
        boolean incompleteTail) {

    /**
     * Returns whether every byte belongs to a complete, valid frame.
     *
     * @return true when the complete file validates cleanly
     */
    public boolean clean() {
        return !incompleteTail && validBytes == fileSize;
    }

    /**
     * Returns the number of bytes after the final valid frame.
     *
     * @return trailing byte count
     */
    public long trailingBytes() {
        return fileSize - validBytes;
    }
}

package io.sprucedb;

/**
 * Visible record and file-size measurements from a completed compaction.
 *
 * @param recordsBefore visible versions before compaction
 * @param recordsAfter retained visible versions after compaction
 * @param bytesBefore database file size before compaction
 * @param bytesAfter database file size after compaction
 */
public record CompactionResult(
        long recordsBefore,
        long recordsAfter,
        long bytesBefore,
        long bytesAfter) {
}

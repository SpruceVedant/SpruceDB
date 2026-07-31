package io.sprucedb;

import java.util.OptionalLong;

/**
 * A point-in-time view of storage format and high-water metadata.
 *
 * @param format storage format name
 * @param checksums checksum algorithm name
 * @param durability configured durability mode
 * @param fileSize current database file size in bytes
 * @param activeKeys number of keys whose latest version is not a tombstone
 * @param highWaterRecordId greatest allocated record identifier
 * @param highWaterBatchId greatest allocated batch identifier
 * @param highWaterCommitSequence greatest committed sequence
 * @param activeSnapshotCount number of open read snapshots
 * @param oldestActiveSnapshotSequence oldest sequence still protected by a snapshot
 */
public record DatabaseInfo(
        String format,
        String checksums,
        DurabilityMode durability,
        long fileSize,
        long activeKeys,
        long highWaterRecordId,
        long highWaterBatchId,
        long highWaterCommitSequence,
        long activeSnapshotCount,
        OptionalLong oldestActiveSnapshotSequence) {
}

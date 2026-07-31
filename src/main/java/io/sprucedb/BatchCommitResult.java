package io.sprucedb;

/**
 * Identifiers allocated while committing an atomic write batch.
 *
 * @param batchId the durable batch identifier
 * @param operationCount the number of mutations in the batch
 * @param firstRecordId the batch-begin record identifier
 * @param commitRecordId the batch-commit record identifier
 */
public record BatchCommitResult(
        long batchId,
        int operationCount,
        long firstRecordId,
        long commitRecordId) {
}

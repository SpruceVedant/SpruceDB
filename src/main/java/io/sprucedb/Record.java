package io.sprucedb;

import java.util.Objects;
import java.util.Optional;
import java.nio.charset.StandardCharsets;

final class Record {
    private static final String DELIMITER = "|";

    private final OperationType operation;
    private final long id;
    private final long batchId;
    private final long commitSequence;
    private final int batchOperationCount;
    private final String key;
    private final byte[] value;

    private Record(
            OperationType operation,
            long id,
            long batchId,
            long commitSequence,
            int batchOperationCount,
            String key,
            byte[] value) {
        this.operation = Objects.requireNonNull(operation, "operation");
        this.id = id;
        this.batchId = batchId;
        this.commitSequence = commitSequence;
        this.batchOperationCount = batchOperationCount;
        this.key = Objects.requireNonNull(key, "key");
        this.value = Objects.requireNonNull(value, "value").clone();
    }

    public static Record put(long id, String key, String value) {
        Objects.requireNonNull(value, "value");
        return put(id, key, value.getBytes(StandardCharsets.UTF_8));
    }

    public static Record put(long id, String key, byte[] value) {
        validateId(id);
        validateKey(key);
        validateValue(value);
        return new Record(OperationType.PUT, id, 0, 0, 0, key, value);
    }

    static Record committedPut(long id, long commitSequence, String key, byte[] value) {
        validateCommitSequence(commitSequence);
        Record legacy = put(id, key, value);
        return new Record(OperationType.PUT, id, 0, commitSequence, 0, legacy.key, legacy.value);
    }

    public static Record delete(long id, String key) {
        validateId(id);
        validateKey(key);
        return new Record(OperationType.DELETE, id, 0, 0, 0, key, new byte[0]);
    }

    static Record committedDelete(long id, long commitSequence, String key) {
        validateCommitSequence(commitSequence);
        Record legacy = delete(id, key);
        return new Record(OperationType.DELETE, id, 0, commitSequence, 0, legacy.key, legacy.value);
    }

    public static Record highWater(long id) {
        return highWater(id, 0);
    }

    public static Record highWater(long id, long batchId) {
        return highWater(id, batchId, 0);
    }

    public static Record highWater(long id, long batchId, long commitSequence) {
        validateId(id);
        if (batchId < 0) {
            throw new IllegalArgumentException("Batch high-water ID must not be negative");
        }
        if (commitSequence < 0) {
            throw new IllegalArgumentException("Commit high-water must not be negative");
        }
        return new Record(OperationType.HIGH_WATER, id, batchId, commitSequence, 0, "", new byte[0]);
    }

    static Record batchBegin(long id, long batchId, long commitSequence, int operationCount) {
        validateBatchMetadata(batchId, operationCount);
        validateCommitSequence(commitSequence);
        return new Record(
                OperationType.BATCH_BEGIN, id, batchId, commitSequence, operationCount, "", new byte[0]);
    }

    static Record v3BatchBegin(long id, long batchId, int operationCount) {
        validateBatchMetadata(batchId, operationCount);
        return new Record(OperationType.BATCH_BEGIN, id, batchId, 0, operationCount, "", new byte[0]);
    }

    static Record batchPut(long id, long batchId, long commitSequence, String key, byte[] value) {
        validateId(id);
        validateBatchId(batchId);
        validateCommitSequence(commitSequence);
        validateKey(key);
        validateValue(value);
        return new Record(OperationType.BATCH_PUT, id, batchId, commitSequence, 0, key, value);
    }

    static Record v3BatchPut(long id, long batchId, String key, byte[] value) {
        validateId(id);
        validateBatchId(batchId);
        validateKey(key);
        validateValue(value);
        return new Record(OperationType.BATCH_PUT, id, batchId, 0, 0, key, value);
    }

    static Record batchDelete(long id, long batchId, long commitSequence, String key) {
        validateId(id);
        validateBatchId(batchId);
        validateCommitSequence(commitSequence);
        validateKey(key);
        return new Record(OperationType.BATCH_DELETE, id, batchId, commitSequence, 0, key, new byte[0]);
    }

    static Record v3BatchDelete(long id, long batchId, String key) {
        validateId(id);
        validateBatchId(batchId);
        validateKey(key);
        return new Record(OperationType.BATCH_DELETE, id, batchId, 0, 0, key, new byte[0]);
    }

    static Record batchCommit(long id, long batchId, long commitSequence, int operationCount) {
        validateBatchMetadata(batchId, operationCount);
        validateCommitSequence(commitSequence);
        return new Record(
                OperationType.BATCH_COMMIT, id, batchId, commitSequence, operationCount, "", new byte[0]);
    }

    static Record v3BatchCommit(long id, long batchId, int operationCount) {
        validateBatchMetadata(batchId, operationCount);
        return new Record(OperationType.BATCH_COMMIT, id, batchId, 0, operationCount, "", new byte[0]);
    }

    public static Optional<Record> parseLegacy(String line) {
        if (line == null) {
            return Optional.empty();
        }

        String[] fields = line.split("\\|", 4);
        if (fields.length != 4) {
            return Optional.empty();
        }

        try {
            OperationType operation = OperationType.valueOf(fields[0]);
            long id = Long.parseLong(fields[1]);

            return switch (operation) {
                case PUT -> Optional.of(put(id, fields[2], fields[3]));
                case DELETE -> fields[3].isEmpty()
                        ? Optional.of(delete(id, fields[2]))
                        : Optional.empty();
                case HIGH_WATER -> fields[2].isEmpty() && fields[3].isEmpty()
                        ? Optional.of(highWater(id))
                        : Optional.empty();
                case BATCH_BEGIN, BATCH_PUT, BATCH_DELETE, BATCH_COMMIT -> Optional.empty();
            };
        } catch (IllegalArgumentException exception) {
            return Optional.empty();
        }
    }

    public String serializeLegacy() {
        return operation + DELIMITER + id + DELIMITER + key + DELIMITER + valueAsUtf8();
    }

    byte[] encode() throws java.io.IOException {
        return BinaryFormat.encode(this);
    }

    public OperationType operation() {
        return operation;
    }

    public long id() {
        return id;
    }

    public long batchId() {
        return batchId;
    }

    public long commitSequence() {
        return commitSequence;
    }

    public int batchOperationCount() {
        return batchOperationCount;
    }

    public String key() {
        return key;
    }

    public byte[] value() {
        return value.clone();
    }

    public String valueAsUtf8() {
        return new String(value, StandardCharsets.UTF_8);
    }

    private static void validateId(long id) {
        if (id < 1) {
            throw new IllegalArgumentException("Record ID must be positive");
        }
    }

    private static void validateKey(String key) {
        Objects.requireNonNull(key, "key");
        if (key.isEmpty()) {
            throw new IllegalArgumentException("Key must not be empty");
        }
    }

    private static void validateValue(byte[] value) {
        Objects.requireNonNull(value, "value");
    }

    private static void validateBatchMetadata(long batchId, int operationCount) {
        validateId(batchId);
        if (operationCount < 1) {
            throw new IllegalArgumentException("Batch operation count must be positive");
        }
    }

    private static void validateBatchId(long batchId) {
        if (batchId < 1) {
            throw new IllegalArgumentException("Batch ID must be positive");
        }
    }

    private static void validateCommitSequence(long commitSequence) {
        if (commitSequence < 1) {
            throw new IllegalArgumentException("Commit sequence must be positive");
        }
    }
}

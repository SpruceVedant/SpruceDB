package io.sprucedb;

import java.util.Objects;

final class BatchOperation {
    private final BatchOperationType type;
    private final String key;
    private final byte[] value;

    private BatchOperation(BatchOperationType type, String key, byte[] value) {
        this.type = Objects.requireNonNull(type, "type");
        this.key = Objects.requireNonNull(key, "key");
        this.value = Objects.requireNonNull(value, "value").clone();
    }

    static BatchOperation put(String key, byte[] value) {
        return new BatchOperation(BatchOperationType.PUT, key, value);
    }

    static BatchOperation delete(String key) {
        return new BatchOperation(BatchOperationType.DELETE, key, new byte[0]);
    }

    BatchOperationType type() {
        return type;
    }

    String key() {
        return key;
    }

    byte[] value() {
        return value.clone();
    }
}

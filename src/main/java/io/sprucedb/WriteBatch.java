package io.sprucedb;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** A mutable set of operations that becomes immutable when commit begins. */
public final class WriteBatch {
    private final SpruceDatabase owner;
    private final List<BatchOperation> operations = new ArrayList<>();
    private State state = State.OPEN;

    WriteBatch(SpruceDatabase owner) {
        this.owner = Objects.requireNonNull(owner, "owner");
    }

    /**
     * Adds a binary PUT mutation.
     *
     * @param key non-empty key
     * @param value value bytes
     * @return this batch
     */
    public synchronized WriteBatch put(String key, byte[] value) {
        ensureOpen();
        Objects.requireNonNull(value, "value");
        Record.put(1, key, value);
        operations.add(BatchOperation.put(key, value));
        return this;
    }

    /**
     * Adds a tombstone mutation.
     *
     * @param key non-empty key
     * @return this batch
     */
    public synchronized WriteBatch delete(String key) {
        ensureOpen();
        Record.delete(1, key);
        operations.add(BatchOperation.delete(key));
        return this;
    }

    /**
     * Returns the current batch size.
     *
     * @return number of queued mutations
     */
    public synchronized int size() {
        return operations.size();
    }

    synchronized List<BatchOperation> freezeForCommit(SpruceDatabase committingDatabase) {
        if (owner != committingDatabase) {
            throw new IllegalArgumentException("Write batch belongs to a different SpruceDatabase instance");
        }
        ensureOpen();
        if (operations.isEmpty()) {
            throw new IllegalStateException("Write batch must contain at least one operation");
        }
        state = State.COMMITTING;
        return List.copyOf(operations);
    }

    synchronized void markCommitted() {
        if (state != State.COMMITTING) {
            throw new IllegalStateException("Write batch is not being committed");
        }
        state = State.COMMITTED;
    }

    private void ensureOpen() {
        if (state != State.OPEN) {
            throw new IllegalStateException("Write batch is immutable after commit begins");
        }
    }

    private enum State {
        OPEN,
        COMMITTING,
        COMMITTED
    }
}

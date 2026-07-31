package io.sprucedb;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/** A closeable, stable read view pinned to one committed database sequence. */
public final class ReadSnapshot implements AutoCloseable {
    private final SpruceDatabase owner;
    private final long commitSequence;
    private final AtomicBoolean closed = new AtomicBoolean();

    ReadSnapshot(SpruceDatabase owner, long commitSequence) {
        this.owner = owner;
        this.commitSequence = commitSequence;
    }

    /**
     * Reads a key as it existed when this snapshot was created.
     *
     * @param key non-empty key
     * @return value bytes, or empty when absent or deleted at this sequence
     * @throws IOException if the snapshot is closed or storage cannot be read safely
     */
    public Optional<byte[]> get(String key) throws IOException {
        ensureOpen();
        return owner.getAtSnapshot(this, key, commitSequence);
    }

    /**
     * Returns the stable sequence read by this snapshot.
     *
     * @return commit sequence visible to this snapshot
     */
    public long commitSequence() {
        return commitSequence;
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            owner.closeSnapshot(this, commitSequence);
        }
    }

    void invalidateFromOwner() {
        closed.set(true);
    }

    private void ensureOpen() throws IOException {
        if (closed.get()) {
            throw new IOException("Read snapshot is closed");
        }
    }
}

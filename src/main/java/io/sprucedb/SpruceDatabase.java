package io.sprucedb;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Optional;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/** Thread-safe embedded database API backed by one append-only SpruceDB file. */
public final class SpruceDatabase implements AutoCloseable {
    private final StorageEngine storage;
    private final Set<ReadSnapshot> snapshots = Collections.newSetFromMap(new IdentityHashMap<>());
    private boolean closed;

    private SpruceDatabase(StorageEngine storage) {
        this.storage = storage;
    }

    /**
     * Opens or creates a database and acquires exclusive ownership of its path.
     *
     * @param config database configuration
     * @return an open database
     * @throws IOException if the database cannot be opened, recovered, or locked
     */
    public static SpruceDatabase open(DatabaseConfig config) throws IOException {
        Objects.requireNonNull(config, "config");
        return new SpruceDatabase(new StorageEngine(
                config.path(),
                config.durabilityMode(),
                config.maxBatchOperations(),
                config.maxEncodedBatchBytes()));
    }

    /**
     * Appends a binary value.
     *
     * @param key non-empty key
     * @param value value bytes
     * @return allocated record identifier
     * @throws IOException if the write cannot be completed durably
     */
    public synchronized long put(String key, byte[] value) throws IOException {
        ensureOpen();
        return storage.put(key, value);
    }

    /**
     * Reads the latest binary value.
     *
     * @param key non-empty key
     * @return the latest value, or empty when absent or deleted
     * @throws IOException if indexed storage cannot be read safely
     */
    public synchronized Optional<byte[]> get(String key) throws IOException {
        ensureOpen();
        return storage.getBytes(key);
    }

    /**
     * Appends a tombstone for a key.
     *
     * @param key non-empty key
     * @return allocated record identifier
     * @throws IOException if the tombstone cannot be completed durably
     */
    public synchronized long delete(String key) throws IOException {
        ensureOpen();
        return storage.delete(key);
    }

    /**
     * Creates an empty batch owned by this database instance.
     *
     * @return mutable write batch
     * @throws IOException if this database is closed
     */
    public synchronized WriteBatch createWriteBatch() throws IOException {
        ensureOpen();
        return new WriteBatch(this);
    }

    /**
     * Atomically commits every mutation in a batch.
     *
     * @param batch non-empty batch created by this database
     * @return allocated batch metadata
     * @throws IOException if commit outcome is uncertain
     */
    public synchronized BatchCommitResult commit(WriteBatch batch) throws IOException {
        ensureOpen();
        Objects.requireNonNull(batch, "batch");
        var operations = batch.freezeForCommit(this);
        BatchCommitResult result = storage.commitBatch(operations);
        batch.markCommitted();
        return result;
    }

    /**
     * Opens a stable read view at the current commit sequence.
     *
     * @return closeable read snapshot
     * @throws IOException if this database is unavailable
     */
    public synchronized ReadSnapshot createSnapshot() throws IOException {
        ensureOpen();
        long sequence = storage.registerSnapshot();
        ReadSnapshot snapshot = new ReadSnapshot(this, sequence);
        snapshots.add(snapshot);
        return snapshot;
    }

    synchronized Optional<byte[]> getAtSnapshot(
            ReadSnapshot snapshot, String key, long commitSequence) throws IOException {
        ensureOpen();
        if (!snapshots.contains(snapshot)) {
            throw new IOException("Read snapshot is not active for this database");
        }
        return storage.getBytesAtSequence(key, commitSequence);
    }

    synchronized void closeSnapshot(ReadSnapshot snapshot, long commitSequence) {
        if (snapshots.remove(snapshot)) {
            storage.unregisterSnapshot(commitSequence);
        }
    }

    /**
     * Encodes and appends a UTF-8 value.
     *
     * @param key non-empty key
     * @param value text value
     * @return allocated record identifier
     * @throws IOException if the write cannot be completed durably
     */
    public synchronized long putUtf8(String key, String value) throws IOException {
        Objects.requireNonNull(value, "value");
        return put(key, value.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Reads and strictly decodes the latest value as UTF-8.
     *
     * @param key non-empty key
     * @return decoded value, or empty when absent or deleted
     * @throws IOException if storage cannot be read or the value is invalid UTF-8
     */
    public synchronized Optional<String> getUtf8(String key) throws IOException {
        Optional<byte[]> value = get(key);
        if (value.isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(value.get()))
                    .toString());
        } catch (CharacterCodingException exception) {
            throw new IOException("Stored value is not valid UTF-8", exception);
        }
    }

    /**
     * Rewrites the database with only versions required by current reads and snapshots.
     *
     * @return compaction measurements
     * @throws IOException if a validated replacement cannot be produced
     */
    public synchronized CompactionResult compact() throws IOException {
        ensureOpen();
        return storage.compact();
    }

    /**
     * Returns current storage and high-water metadata.
     *
     * @return database information
     * @throws IOException if metadata cannot be read safely
     */
    public synchronized DatabaseInfo info() throws IOException {
        ensureOpen();
        return storage.info();
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        for (ReadSnapshot snapshot : snapshots) {
            snapshot.invalidateFromOwner();
        }
        snapshots.clear();
        storage.close();
    }

    private void ensureOpen() throws IOException {
        if (closed) {
            throw new IOException("SpruceDatabase is closed");
        }
    }
}

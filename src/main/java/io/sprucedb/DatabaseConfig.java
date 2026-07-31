package io.sprucedb;

import java.nio.file.Path;
import java.util.Objects;

/** Immutable configuration used to open a {@link SpruceDatabase}. */
public final class DatabaseConfig {
    /** Default maximum number of mutations accepted in one write batch. */
    public static final int DEFAULT_MAX_BATCH_OPERATIONS = 10_000;
    /** Default maximum encoded size of one write batch. */
    public static final long DEFAULT_MAX_ENCODED_BATCH_BYTES = 128L * 1024 * 1024;

    private final Path path;
    private final DurabilityMode durabilityMode;
    private final int maxBatchOperations;
    private final long maxEncodedBatchBytes;

    private DatabaseConfig(Builder builder) {
        path = Objects.requireNonNull(builder.path, "Database path is required")
                .toAbsolutePath()
                .normalize();
        durabilityMode = Objects.requireNonNull(builder.durabilityMode, "durabilityMode");
        if (builder.maxBatchOperations < 1) {
            throw new IllegalArgumentException("Maximum batch operations must be positive");
        }
        if (builder.maxEncodedBatchBytes < 1) {
            throw new IllegalArgumentException("Maximum encoded batch bytes must be positive");
        }
        maxBatchOperations = builder.maxBatchOperations;
        maxEncodedBatchBytes = builder.maxEncodedBatchBytes;
    }

    /**
     * Starts a database configuration.
     *
     * @return a new configuration builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Returns the configured database location.
     *
     * @return normalized absolute database path
     */
    public Path path() {
        return path;
    }

    /**
     * Returns the configured durability guarantee.
     *
     * @return configured durability mode
     */
    public DurabilityMode durabilityMode() {
        return durabilityMode;
    }

    /**
     * Returns the batch operation limit.
     *
     * @return maximum mutations accepted in one batch
     */
    public int maxBatchOperations() {
        return maxBatchOperations;
    }

    /**
     * Returns the encoded batch-size limit.
     *
     * @return maximum encoded batch size in bytes
     */
    public long maxEncodedBatchBytes() {
        return maxEncodedBatchBytes;
    }

    /** Builds a validated database configuration. */
    public static final class Builder {
        private Path path;
        private DurabilityMode durabilityMode = DurabilityMode.SYNC;
        private int maxBatchOperations = DEFAULT_MAX_BATCH_OPERATIONS;
        private long maxEncodedBatchBytes = DEFAULT_MAX_ENCODED_BATCH_BYTES;

        private Builder() {
        }

        /**
         * Sets the database file path.
         *
         * @param path database file path
         * @return this builder
         */
        public Builder path(Path path) {
            this.path = Objects.requireNonNull(path, "path");
            return this;
        }

        /**
         * Sets write durability.
         *
         * @param durabilityMode durability mode
         * @return this builder
         */
        public Builder durabilityMode(DurabilityMode durabilityMode) {
            this.durabilityMode = Objects.requireNonNull(durabilityMode, "durabilityMode");
            return this;
        }

        /**
         * Sets the maximum mutations accepted in one batch.
         *
         * @param maxBatchOperations positive mutation limit
         * @return this builder
         */
        public Builder maxBatchOperations(int maxBatchOperations) {
            this.maxBatchOperations = maxBatchOperations;
            return this;
        }

        /**
         * Sets the maximum encoded size of one batch.
         *
         * @param maxEncodedBatchBytes positive byte limit
         * @return this builder
         */
        public Builder maxEncodedBatchBytes(long maxEncodedBatchBytes) {
            this.maxEncodedBatchBytes = maxEncodedBatchBytes;
            return this;
        }

        /**
         * Creates the configured value.
         *
         * @return an immutable validated configuration
         */
        public DatabaseConfig build() {
            return new DatabaseConfig(this);
        }
    }
}

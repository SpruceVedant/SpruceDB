package io.sprucedb;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;

final class StorageEngine implements AutoCloseable {
    public static final String DEFAULT_DATABASE_FILE = "spruce.db";

    private final Path databaseFile;
    private final Path lockFile;
    private final FileChannel lockChannel;
    private final FileLock ownershipLock;
    private final DurabilityMode durabilityMode;
    private final ForceOperation forceOperation;
    private final BatchWriteObserver batchWriteObserver;
    private final int maxBatchOperations;
    private final long maxEncodedBatchBytes;
    private final Map<String, NavigableMap<Long, VersionPointer>> versionIndex = new HashMap<>();
    private final NavigableMap<Long, Integer> activeSnapshots = new TreeMap<>();
    private long lastRecordId;
    private long lastBatchId;
    private long lastCommitSequence;
    private long lastValidOffset;
    private boolean requiresReopen;
    private boolean closed;

    public StorageEngine() throws IOException {
        this(Path.of(DEFAULT_DATABASE_FILE), DurabilityMode.SYNC);
    }

    public StorageEngine(Path databaseFile) throws IOException {
        this(databaseFile, DurabilityMode.SYNC);
    }

    public StorageEngine(Path databaseFile, DurabilityMode durabilityMode) throws IOException {
        this(
                databaseFile,
                durabilityMode,
                DatabaseConfig.DEFAULT_MAX_BATCH_OPERATIONS,
                DatabaseConfig.DEFAULT_MAX_ENCODED_BATCH_BYTES);
    }

    public StorageEngine(
            Path databaseFile,
            DurabilityMode durabilityMode,
            int maxBatchOperations,
            long maxEncodedBatchBytes) throws IOException {
        this(databaseFile, durabilityMode, maxBatchOperations, maxEncodedBatchBytes, channel -> channel.force(true));
    }

    StorageEngine(Path databaseFile, DurabilityMode durabilityMode, ForceOperation forceOperation) throws IOException {
        this(
                databaseFile,
                durabilityMode,
                DatabaseConfig.DEFAULT_MAX_BATCH_OPERATIONS,
                DatabaseConfig.DEFAULT_MAX_ENCODED_BATCH_BYTES,
                forceOperation,
                (point, mutationIndex) -> { });
    }

    StorageEngine(
            Path databaseFile,
            DurabilityMode durabilityMode,
            int maxBatchOperations,
            long maxEncodedBatchBytes,
            ForceOperation forceOperation) throws IOException {
        this(
                databaseFile,
                durabilityMode,
                maxBatchOperations,
                maxEncodedBatchBytes,
                forceOperation,
                (point, mutationIndex) -> { });
    }

    StorageEngine(
            Path databaseFile,
            DurabilityMode durabilityMode,
            int maxBatchOperations,
            long maxEncodedBatchBytes,
            ForceOperation forceOperation,
            BatchWriteObserver batchWriteObserver) throws IOException {
        this.databaseFile = normalizeDatabasePath(Objects.requireNonNull(databaseFile, "databaseFile"));
        this.durabilityMode = Objects.requireNonNull(durabilityMode, "durabilityMode");
        this.forceOperation = Objects.requireNonNull(forceOperation, "forceOperation");
        this.batchWriteObserver = Objects.requireNonNull(batchWriteObserver, "batchWriteObserver");
        if (maxBatchOperations < 1 || maxEncodedBatchBytes < 1) {
            throw new IllegalArgumentException("Batch limits must be positive");
        }
        this.maxBatchOperations = maxBatchOperations;
        this.maxEncodedBatchBytes = maxEncodedBatchBytes;
        Ownership ownership = acquireOwnership(this.databaseFile);
        this.lockFile = ownership.lockFile();
        this.lockChannel = ownership.channel();
        this.ownershipLock = ownership.lock();

        try {
            openDatabaseFile();
            prepareBinaryDatabase();
            applyScanState(rebuildIndex());
        } catch (IOException | RuntimeException | Error exception) {
            releaseOwnership(exception);
            closed = true;
            throw exception;
        }
    }

    public synchronized long put(String key, String value) throws IOException {
        Objects.requireNonNull(value, "value");
        return put(key, value.getBytes(StandardCharsets.UTF_8));
    }

    public synchronized long put(String key, byte[] value) throws IOException {
        ensureUsable();
        long id = nextRecordId();
        long commitSequence = nextCommitSequence();
        Record record = Record.committedPut(id, commitSequence, key, value);
        long recordOffset = append(record);
        addVersion(versionIndex, record, recordOffset);
        lastRecordId = id;
        lastCommitSequence = commitSequence;
        return id;
    }

    public synchronized Optional<String> get(String key) throws IOException {
        Optional<byte[]> value = getBytes(key);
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

    public synchronized Optional<byte[]> getBytes(String key) throws IOException {
        return getBytesAtSequence(key, lastCommitSequence);
    }

    synchronized Optional<byte[]> getBytesAtSequence(String key, long commitSequence) throws IOException {
        ensureUsable();
        validateLookupKey(key);
        NavigableMap<Long, VersionPointer> versions = versionIndex.get(key);
        Map.Entry<Long, VersionPointer> selected = versions == null ? null : versions.floorEntry(commitSequence);
        if (selected == null) {
            return Optional.empty();
        }

        try {
            VersionPointer pointer = selected.getValue();
            Record record = readRecordAt(databaseFile, pointer.frameOffset());
            if (!record.key().equals(key)
                    || record.commitSequence() != selected.getKey()
                    || record.id() != pointer.recordId()
                    || record.operation() != pointer.operation()) {
                throw new IOException(
                        "Index entry for key '" + key
                                + "' points to an inconsistent frame at byte " + pointer.frameOffset());
            }
            return pointer.operation() == OperationType.DELETE
                            || pointer.operation() == OperationType.BATCH_DELETE
                    ? Optional.empty()
                    : Optional.of(record.value());
        } catch (IOException exception) {
            requiresReopen = true;
            throw exception;
        }
    }

    public synchronized long delete(String key) throws IOException {
        ensureUsable();
        long id = nextRecordId();
        long commitSequence = nextCommitSequence();
        Record record = Record.committedDelete(id, commitSequence, key);
        long offset = append(record);
        addVersion(versionIndex, record, offset);
        lastRecordId = id;
        lastCommitSequence = commitSequence;
        return id;
    }

    synchronized long registerSnapshot() throws IOException {
        ensureUsable();
        long sequence = lastCommitSequence;
        activeSnapshots.merge(sequence, 1, Math::addExact);
        return sequence;
    }

    synchronized void unregisterSnapshot(long sequence) {
        Integer count = activeSnapshots.get(sequence);
        if (count == null) {
            return;
        }
        if (count == 1) {
            activeSnapshots.remove(sequence);
        } else {
            activeSnapshots.put(sequence, count - 1);
        }
    }

    synchronized BatchCommitResult commitBatch(List<BatchOperation> operations) throws IOException {
        ensureUsable();
        Objects.requireNonNull(operations, "operations");
        if (operations.isEmpty()) {
            throw new IllegalArgumentException("Write batch must contain at least one operation");
        }
        if (operations.size() > maxBatchOperations) {
            throw new IllegalArgumentException(
                    "Write batch contains " + operations.size()
                            + " operations; maximum is " + maxBatchOperations);
        }
        if (lastBatchId == Long.MAX_VALUE) {
            throw new IOException("Batch ID space exhausted");
        }
        long commitSequence = nextCommitSequence();
        long requiredRecordIds = operations.size() + 2L;
        if (lastRecordId > Long.MAX_VALUE - requiredRecordIds) {
            throw new IOException("Record ID space exhausted");
        }

        long batchId = lastBatchId + 1;
        long beginId = lastRecordId + 1;
        List<EncodedBatchFrame> frames = new ArrayList<>(operations.size() + 2);
        long encodedBytes = 0;
        long nextId = beginId;
        encodedBytes = addBatchFrame(
                frames,
                Record.batchBegin(nextId++, batchId, commitSequence, operations.size()),
                null,
                encodedBytes);
        for (BatchOperation operation : operations) {
            Objects.requireNonNull(operation, "batch operation");
            Record record = operation.type() == BatchOperationType.PUT
                    ? Record.batchPut(nextId++, batchId, commitSequence, operation.key(), operation.value())
                    : Record.batchDelete(nextId++, batchId, commitSequence, operation.key());
            encodedBytes = addBatchFrame(frames, record, operation, encodedBytes);
        }
        long commitId = nextId;
        encodedBytes = addBatchFrame(
                frames,
                Record.batchCommit(commitId, batchId, commitSequence, operations.size()),
                null,
                encodedBytes);
        try {
            Math.addExact(lastValidOffset, encodedBytes);
        } catch (ArithmeticException exception) {
            throw new IOException("Database offset overflow", exception);
        }

        long currentSize = Files.size(databaseFile);
        if (currentSize < lastValidOffset) {
            throw new IOException("Database file was truncated outside this storage engine");
        }
        long offset = lastValidOffset;
        Map<String, NavigableMap<Long, VersionPointer>> updatedIndex = copyVersionIndex();
        try (FileChannel channel = FileChannel.open(databaseFile, StandardOpenOption.WRITE)) {
            if (currentSize != lastValidOffset) {
                channel.truncate(lastValidOffset);
            }
            channel.position(lastValidOffset);
            int mutationIndex = 0;
            for (EncodedBatchFrame frame : frames) {
                long frameOffset = offset;
                BinaryFormat.writeFully(channel, ByteBuffer.wrap(frame.bytes()));
                offset = Math.addExact(offset, frame.bytes().length);
                if (frame.operation() != null) {
                    mutationIndex++;
                    if (frame.operation().type() == BatchOperationType.PUT) {
                        addVersion(updatedIndex, frame.record(), frameOffset);
                    } else {
                        addVersion(updatedIndex, frame.record(), frameOffset);
                    }
                }
                OperationType frameType = frame.record().operation();
                BatchWritePoint point = switch (frameType) {
                    case BATCH_BEGIN -> BatchWritePoint.AFTER_BATCH_BEGIN;
                    case BATCH_PUT, BATCH_DELETE -> BatchWritePoint.AFTER_MUTATION;
                    case BATCH_COMMIT -> BatchWritePoint.AFTER_BATCH_COMMIT;
                    default -> throw new IllegalStateException("Unexpected batch frame type " + frameType);
                };
                batchWriteObserver.observe(point, mutationIndex);
            }
            if (durabilityMode == DurabilityMode.SYNC) {
                forceOperation.force(channel);
                batchWriteObserver.observe(BatchWritePoint.AFTER_FORCE, mutationIndex);
            }
        } catch (IOException | ArithmeticException exception) {
            requiresReopen = true;
            throw new IOException(
                    "Batch commit outcome is uncertain; close and reopen the storage engine",
                    exception);
        }

        versionIndex.clear();
        versionIndex.putAll(updatedIndex);
        lastRecordId = commitId;
        lastBatchId = batchId;
        lastCommitSequence = commitSequence;
        lastValidOffset = offset;
        return new BatchCommitResult(batchId, operations.size(), beginId, commitId);
    }

    public synchronized List<Record> readAllRecords() throws IOException {
        ensureUsable();
        List<Record> records = new ArrayList<>();
        scanDatabaseFile(databaseFile, new HashMap<>(), records);
        return List.copyOf(records);
    }

    public synchronized CompactionResult compact() throws IOException {
        ensureUsable();
        long recordsBefore = readAllRecords().size();
        long bytesBefore = Files.size(databaseFile);
        List<Record> retainedRecords = readRecordsForCompaction();
        int retainedVersionCount = countIndexedVersions(retainedRecords);
        long expectedHighWater = lastRecordId;
        long expectedBatchHighWater = lastBatchId;
        long expectedCommitHighWater = lastCommitSequence;
        Path temporaryFile = compactionTemporaryFile();
        boolean replacementCompleted = false;

        try {
            removeStaleFile(temporaryFile, "compaction");
            writeBinaryDatabase(
                    temporaryFile,
                    retainedRecords,
                    expectedHighWater,
                    expectedBatchHighWater,
                    expectedCommitHighWater);
            validateGeneratedDatabase(
                    temporaryFile,
                    retainedVersionCount,
                    expectedHighWater,
                    expectedBatchHighWater,
                    expectedCommitHighWater);
            replaceDatabaseFile(temporaryFile);
            replacementCompleted = true;

            try {
                ScanState rebuilt = rebuildIndex();
                if (rebuilt.highestRecordId() != expectedHighWater
                        || rebuilt.highestBatchId() != expectedBatchHighWater
                        || rebuilt.highestCommitSequence() != expectedCommitHighWater
                        || totalVersionCount() != retainedVersionCount) {
                    throw new IOException("Compacted database failed post-replacement validation");
                }
                applyScanState(rebuilt);
            } catch (IOException exception) {
                versionIndex.clear();
                requiresReopen = true;
                throw new IOException("Database was compacted but its index could not be rebuilt", exception);
            }

            return new CompactionResult(
                    recordsBefore,
                    retainedVersionCount,
                    bytesBefore,
                    Files.size(databaseFile));
        } catch (IOException exception) {
            requiresReopen = true;
            if (!replacementCompleted) {
                deleteTemporaryFile(temporaryFile, exception);
            }
            throw exception;
        }
    }

    public synchronized DatabaseInfo info() throws IOException {
        ensureUsable();
        return new DatabaseInfo(
                BinaryFormat.formatName(),
                "CRC32C",
                durabilityMode,
                Files.size(databaseFile),
                activeKeyCount(),
                lastRecordId,
                lastBatchId,
                lastCommitSequence,
                activeSnapshotCount(),
                activeSnapshots.isEmpty()
                        ? OptionalLong.empty()
                        : OptionalLong.of(activeSnapshots.firstKey()));
    }

    public Path databaseFile() {
        return databaseFile;
    }

    @SuppressWarnings("try")
    static VerificationResult verifyDatabase(Path configuredPath) throws IOException {
        Path file = normalizeDatabasePath(Objects.requireNonNull(configuredPath, "databasePath"));
        try (Ownership ownership = acquireOwnership(file)) {
            return verifyLockedDatabase(file);
        }
    }

    @SuppressWarnings("try")
    static TailRepairResult repairIncompleteTail(Path configuredPath) throws IOException {
        Path file = normalizeDatabasePath(Objects.requireNonNull(configuredPath, "databasePath"));
        try (Ownership ownership = acquireOwnership(file)) {
            VerificationResult before = verifyLockedDatabase(file);
            if (before.clean()) {
                return new TailRepairResult(
                        file, Optional.empty(), before.fileSize(), before.fileSize(), before);
            }
            if (!before.incompleteTail()) {
                throw new IOException("Database is not repairable by truncating an incomplete tail");
            }

            Path backup = file.resolveSibling(file.getFileName() + ".tail-repair.bak");
            if (Files.exists(backup)) {
                throw new IOException("Tail-repair backup already exists; refusing to overwrite it: " + backup);
            }
            Files.copy(file, backup, StandardCopyOption.COPY_ATTRIBUTES);
            forceFile(backup);

            try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
                channel.truncate(before.validBytes());
                channel.force(true);
            } catch (IOException exception) {
                exception.addSuppressed(new IOException("Original database is preserved at " + backup));
                throw exception;
            }

            VerificationResult after = verifyLockedDatabase(file);
            if (!after.clean()) {
                throw new IOException("Tail repair did not produce a clean database; original is at " + backup);
            }
            return new TailRepairResult(
                    file, Optional.of(backup), before.fileSize(), after.fileSize(), after);
        }
    }

    @SuppressWarnings("try")
    static BackupResult backupDatabase(Path configuredSource, Path configuredBackup) throws IOException {
        Path source = normalizeDatabasePath(Objects.requireNonNull(configuredSource, "databasePath"));
        Path backup = normalizeDatabasePath(Objects.requireNonNull(configuredBackup, "backupPath"));
        requireDifferentPaths(source, backup);
        if (Files.exists(backup)) {
            throw new IOException("Backup destination already exists; refusing to overwrite it: " + backup);
        }

        try (Ownership ownership = acquireOwnership(source)) {
            VerificationResult sourceVerification = verifyLockedDatabase(source);
            if (!sourceVerification.clean()) {
                throw new IOException("Refusing to back up a database with an incomplete tail; repair it first");
            }
            try {
                Files.copy(source, backup, StandardCopyOption.COPY_ATTRIBUTES);
                forceFile(backup);
                VerificationResult backupVerification = verifyFile(backup);
                if (!backupVerification.clean()) {
                    throw new IOException("Backup validation found an incomplete tail");
                }
                return new BackupResult(source, backup, Files.size(backup), backupVerification);
            } catch (IOException exception) {
                deleteTemporaryFile(backup, exception);
                throw exception;
            }
        }
    }

    @SuppressWarnings("try")
    static RestoreResult restoreDatabase(Path configuredTarget, Path configuredBackup) throws IOException {
        Path target = normalizeDatabasePath(Objects.requireNonNull(configuredTarget, "databasePath"));
        Path backup = normalizeDatabasePath(Objects.requireNonNull(configuredBackup, "backupPath"));
        requireDifferentPaths(target, backup);

        Path first = target.compareTo(backup) <= 0 ? target : backup;
        Path second = first.equals(target) ? backup : target;
        try (Ownership firstOwnership = acquireOwnership(first);
                Ownership secondOwnership = acquireOwnership(second)) {
            VerificationResult backupVerification = verifyFile(backup);
            if (!backupVerification.clean()) {
                throw new IOException("Refusing to restore a backup with an incomplete tail");
            }

            Path temporary = target.resolveSibling(target.getFileName() + ".restoring");
            Path replaced = target.resolveSibling(target.getFileName() + ".restore-backup");
            if (Files.exists(temporary)) {
                throw new IOException("Restore temporary file already exists: " + temporary);
            }
            if (Files.exists(target) && Files.exists(replaced)) {
                throw new IOException("Restore backup already exists; refusing to overwrite it: " + replaced);
            }

            Optional<Path> replacedPath = Optional.empty();
            boolean replacementCompleted = false;
            try {
                Files.copy(backup, temporary, StandardCopyOption.COPY_ATTRIBUTES);
                forceFile(temporary);
                VerificationResult copied = verifyFile(temporary);
                if (!copied.clean()) {
                    throw new IOException("Copied restore source did not validate cleanly");
                }
                if (Files.exists(target)) {
                    Files.copy(target, replaced, StandardCopyOption.COPY_ATTRIBUTES);
                    forceFile(replaced);
                    replacedPath = Optional.of(replaced);
                }
                moveReplacing(temporary, target);
                replacementCompleted = true;
                VerificationResult restored = verifyFile(target);
                if (!restored.clean()) {
                    throw new IOException("Restored database failed validation");
                }
                return new RestoreResult(backup, target, replacedPath, restored.fileSize(), restored);
            } catch (IOException exception) {
                deleteTemporaryFile(temporary, exception);
                if (replacedPath.isPresent()) {
                    try {
                        Files.copy(replaced, target, StandardCopyOption.REPLACE_EXISTING);
                        forceFile(target);
                    } catch (IOException rollbackFailure) {
                        exception.addSuppressed(rollbackFailure);
                    }
                } else if (replacementCompleted) {
                    try {
                        Files.deleteIfExists(target);
                    } catch (IOException rollbackFailure) {
                        exception.addSuppressed(rollbackFailure);
                    }
                }
                throw exception;
            }
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        activeSnapshots.clear();

        IOException failure = null;
        try {
            if (ownershipLock.isValid()) {
                ownershipLock.release();
            }
        } catch (IOException exception) {
            failure = exception;
        }
        try {
            lockChannel.close();
        } catch (IOException exception) {
            if (failure == null) {
                failure = exception;
            } else {
                failure.addSuppressed(exception);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static Path normalizeDatabasePath(Path configuredPath) throws IOException {
        Path absolute = configuredPath.toAbsolutePath().normalize();
        Path fileName = absolute.getFileName();
        Path parent = absolute.getParent();
        if (fileName == null || parent == null) {
            throw new IOException("Database path must name a file: " + absolute);
        }
        Files.createDirectories(parent);
        return parent.toRealPath().resolve(fileName).normalize();
    }

    private static VerificationResult verifyLockedDatabase(Path file) throws IOException {
        if (!Files.isRegularFile(file)) {
            throw new IOException("Database path is not a regular file: " + file);
        }
        return verifyFile(file);
    }

    private static VerificationResult verifyFile(Path file) throws IOException {
        Map<String, NavigableMap<Long, VersionPointer>> index = new HashMap<>();
        ScanState state = scanDatabaseFile(file, index, null);
        long activeKeys = 0;
        for (NavigableMap<Long, VersionPointer> versions : index.values()) {
            if (!versions.isEmpty() && isPut(versions.lastEntry().getValue().operation())) {
                activeKeys++;
            }
        }
        return new VerificationResult(
                file,
                BinaryFormat.formatName(),
                "CRC32C",
                Files.size(file),
                state.lastValidOffset(),
                state.frameCount(),
                activeKeys,
                state.highestRecordId(),
                state.highestBatchId(),
                state.highestCommitSequence(),
                state.incompleteTail());
    }

    private static void requireDifferentPaths(Path first, Path second) throws IOException {
        if (first.equals(second)) {
            throw new IOException("Source and destination must be different files: " + first);
        }
    }

    private static void moveReplacing(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException exception) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static Ownership acquireOwnership(Path databaseFile) throws IOException {
        Path lockFile = databaseFile.resolveSibling(databaseFile.getFileName() + ".lock");
        FileChannel channel = null;
        try {
            channel = FileChannel.open(
                    lockFile,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE);
            FileLock lock;
            try {
                lock = channel.tryLock();
            } catch (OverlappingFileLockException exception) {
                throw new DatabaseAlreadyOpenException(databaseFile, lockFile);
            }
            if (lock == null) {
                throw new DatabaseAlreadyOpenException(databaseFile, lockFile);
            }
            return new Ownership(lockFile, channel, lock);
        } catch (IOException | RuntimeException | Error exception) {
            if (channel != null) {
                try {
                    channel.close();
                } catch (IOException cleanupFailure) {
                    exception.addSuppressed(cleanupFailure);
                }
            }
            throw exception;
        }
    }

    private void releaseOwnership(Throwable originalFailure) {
        try {
            if (ownershipLock.isValid()) {
                ownershipLock.release();
            }
        } catch (IOException cleanupFailure) {
            originalFailure.addSuppressed(cleanupFailure);
        }
        try {
            lockChannel.close();
        } catch (IOException cleanupFailure) {
            originalFailure.addSuppressed(cleanupFailure);
        }
    }

    private void openDatabaseFile() throws IOException {
        Path parent = databaseFile.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        if (Files.notExists(databaseFile)) {
            Files.createFile(databaseFile);
        }
        if (!Files.isRegularFile(databaseFile)) {
            throw new IOException("Database path is not a regular file: " + databaseFile);
        }
    }

    private void prepareBinaryDatabase() throws IOException {
        if (Files.size(databaseFile) == 0) {
            BinaryFormat.initialize(databaseFile);
            return;
        }

        if (BinaryFormat.startsWithMagicPrefix(databaseFile)) {
            int version;
            try (RandomAccessFile reader = new RandomAccessFile(databaseFile.toFile(), "r")) {
                version = BinaryFormat.readHeaderVersion(reader);
            }
            if (version == BinaryFormat.VERSION) {
                return;
            }
            if (version == BinaryFormat.BINARY_V3_VERSION) {
                migrateV3Database();
                return;
            }
            if (version == BinaryFormat.BINARY_V2_VERSION) {
                migrateV2Database();
                return;
            }
            if (version == BinaryFormat.LEGACY_BINARY_VERSION) {
                migrateV1Database();
                return;
            }
            throw new IOException(
                    "Unsupported SpruceDB format version " + version
                            + "; supported versions are 1, 2, and 3 (migration), and " + BinaryFormat.VERSION);
        }

        migrateLegacyDatabase();
    }

    private void migrateLegacyDatabase() throws IOException {
        LegacyData legacy = readLegacyDatabase();
        MigrationData migrated = assignOrdinaryCommitSequences(legacy);
        Path temporaryFile = databaseFile.resolveSibling(databaseFile.getFileName() + ".migrating");
        Path backupFile = databaseFile.resolveSibling(databaseFile.getFileName() + ".legacy.bak");
        boolean replacementCompleted = false;

        if (Files.exists(backupFile)) {
            throw new IOException("Legacy backup already exists; refusing to overwrite it: " + backupFile);
        }

        try {
            removeStaleFile(temporaryFile, "migration");
            writeBinaryDatabase(
                    temporaryFile,
                    migrated.records(),
                    migrated.highWaterRecordId(),
                    migrated.highWaterBatchId(),
                    migrated.highWaterCommitSequence());
            validateGeneratedDatabase(
                    temporaryFile,
                    migrated.records().size(),
                    migrated.highWaterRecordId(),
                    migrated.highWaterBatchId(),
                    migrated.highWaterCommitSequence());

            Files.copy(databaseFile, backupFile, StandardCopyOption.COPY_ATTRIBUTES);
            forceFile(backupFile);
            replaceDatabaseFile(temporaryFile);
            replacementCompleted = true;

            try (RandomAccessFile reader = new RandomAccessFile(databaseFile.toFile(), "r")) {
                BinaryFormat.validateCurrentHeader(reader);
            }
        } catch (IOException exception) {
            if (!replacementCompleted) {
                deleteTemporaryFile(temporaryFile, exception);
            }
            throw new IOException("Legacy database migration failed", exception);
        }
    }

    private void migrateV1Database() throws IOException {
        LegacyData v1 = readV1Database();
        MigrationData migrated = assignOrdinaryCommitSequences(v1);
        Path temporaryFile = databaseFile.resolveSibling(databaseFile.getFileName() + ".v4.migrating");
        Path backupFile = databaseFile.resolveSibling(databaseFile.getFileName() + ".v1.bak");
        boolean replacementCompleted = false;

        if (Files.exists(backupFile)) {
            throw new IOException("Binary v1 backup already exists; refusing to overwrite it: " + backupFile);
        }

        try {
            removeStaleFile(temporaryFile, "Binary v1 migration");
            writeBinaryDatabase(
                    temporaryFile,
                    migrated.records(),
                    migrated.highWaterRecordId(),
                    migrated.highWaterBatchId(),
                    migrated.highWaterCommitSequence());
            validateGeneratedDatabase(
                    temporaryFile,
                    migrated.records().size(),
                    migrated.highWaterRecordId(),
                    migrated.highWaterBatchId(),
                    migrated.highWaterCommitSequence());
            Files.copy(databaseFile, backupFile, StandardCopyOption.COPY_ATTRIBUTES);
            forceFile(backupFile);
            replaceDatabaseFile(temporaryFile);
            replacementCompleted = true;

            try (RandomAccessFile reader = new RandomAccessFile(databaseFile.toFile(), "r")) {
                BinaryFormat.validateCurrentHeader(reader);
            }
        } catch (IOException exception) {
            if (!replacementCompleted) {
                deleteTemporaryFile(temporaryFile, exception);
            }
            throw new IOException("Binary v1 to v4 migration failed", exception);
        }
    }

    private void migrateV2Database() throws IOException {
        LegacyData v2 = readV2Database();
        MigrationData migrated = assignOrdinaryCommitSequences(v2);
        Path temporaryFile = databaseFile.resolveSibling(databaseFile.getFileName() + ".v4.migrating");
        Path backupFile = databaseFile.resolveSibling(databaseFile.getFileName() + ".v2.bak");
        boolean replacementCompleted = false;

        if (Files.exists(backupFile)) {
            throw new IOException("Binary v2 backup already exists; refusing to overwrite it: " + backupFile);
        }
        try {
            removeStaleFile(temporaryFile, "Binary v2 migration");
            writeBinaryDatabase(
                    temporaryFile,
                    migrated.records(),
                    migrated.highWaterRecordId(),
                    migrated.highWaterBatchId(),
                    migrated.highWaterCommitSequence());
            validateGeneratedDatabase(
                    temporaryFile,
                    migrated.records().size(),
                    migrated.highWaterRecordId(),
                    migrated.highWaterBatchId(),
                    migrated.highWaterCommitSequence());
            Files.copy(databaseFile, backupFile, StandardCopyOption.COPY_ATTRIBUTES);
            forceFile(backupFile);
            replaceDatabaseFile(temporaryFile);
            replacementCompleted = true;
            try (RandomAccessFile reader = new RandomAccessFile(databaseFile.toFile(), "r")) {
                BinaryFormat.validateCurrentHeader(reader);
            }
        } catch (IOException exception) {
            if (!replacementCompleted) {
                deleteTemporaryFile(temporaryFile, exception);
            }
            throw new IOException("Binary v2 to v4 migration failed", exception);
        }
    }

    private void migrateV3Database() throws IOException {
        MigrationData migrated = readV3MigrationData();
        Path temporaryFile = databaseFile.resolveSibling(databaseFile.getFileName() + ".v4.migrating");
        Path backupFile = databaseFile.resolveSibling(databaseFile.getFileName() + ".v3.bak");
        boolean replacementCompleted = false;

        if (Files.exists(backupFile)) {
            throw new IOException("Binary v3 backup already exists; refusing to overwrite it: " + backupFile);
        }
        try {
            removeStaleFile(temporaryFile, "Binary v3 migration");
            writeBinaryDatabase(
                    temporaryFile,
                    migrated.records(),
                    migrated.highWaterRecordId(),
                    migrated.highWaterBatchId(),
                    migrated.highWaterCommitSequence());
            validateGeneratedDatabase(
                    temporaryFile,
                    countIndexedVersions(migrated.records()),
                    migrated.highWaterRecordId(),
                    migrated.highWaterBatchId(),
                    migrated.highWaterCommitSequence());
            Files.copy(databaseFile, backupFile, StandardCopyOption.COPY_ATTRIBUTES);
            forceFile(backupFile);
            replaceDatabaseFile(temporaryFile);
            replacementCompleted = true;
            try (RandomAccessFile reader = new RandomAccessFile(databaseFile.toFile(), "r")) {
                BinaryFormat.validateCurrentHeader(reader);
            }
        } catch (IOException exception) {
            if (!replacementCompleted) {
                deleteTemporaryFile(temporaryFile, exception);
            }
            throw new IOException("Binary v3 to v4 migration failed", exception);
        }
    }

    private MigrationData readV3MigrationData() throws IOException {
        List<Record> migrated = new ArrayList<>();
        long recordHighWater = 0;
        long batchHighWater = 0;
        long commitSequence = 0;
        long lastIssuedId = 0;
        V3Batch pending = null;

        try (RandomAccessFile reader = new RandomAccessFile(databaseFile.toFile(), "r")) {
            int version = BinaryFormat.readHeaderVersion(reader);
            if (version != BinaryFormat.BINARY_V3_VERSION) {
                throw new IOException("Expected Binary v3 database, found version " + version);
            }
            reader.seek(BinaryFormat.HEADER_SIZE);
            while (true) {
                BinaryFormat.FrameRead frame = BinaryFormat.readNextV3(reader);
                if (frame.end() || frame.incomplete()) {
                    break;
                }
                Record record = frame.record();
                switch (record.operation()) {
                    case PUT -> {
                        pending = null;
                        validateRecordIdProgression(record, frame.frameOffset(), lastIssuedId);
                        commitSequence++;
                        migrated.add(Record.committedPut(
                                record.id(), commitSequence, record.key(), record.value()));
                    }
                    case DELETE -> {
                        pending = null;
                        validateRecordIdProgression(record, frame.frameOffset(), lastIssuedId);
                        commitSequence++;
                        migrated.add(Record.committedDelete(record.id(), commitSequence, record.key()));
                    }
                    case HIGH_WATER -> {
                        pending = null;
                        if (record.id() < lastIssuedId || record.batchId() < batchHighWater) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "v3 HIGH_WATER metadata regresses");
                        }
                    }
                    case BATCH_BEGIN -> {
                        if (pending != null && pending.batchId() == record.batchId()) {
                            throw new CorruptDatabaseException(frame.frameOffset(), "duplicate v3 BATCH_BEGIN");
                        }
                        validateRecordIdProgression(record, frame.frameOffset(), lastIssuedId);
                        if (record.batchId() <= batchHighWater) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "reused or regressing v3 batch ID");
                        }
                        pending = new V3Batch(
                                record.batchId(),
                                record.id(),
                                record.batchOperationCount(),
                                new ArrayList<>());
                    }
                    case BATCH_PUT, BATCH_DELETE -> {
                        if (pending == null || record.batchId() != pending.batchId()) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "v3 batch mutation has no matching begin");
                        }
                        validateContiguousRecordId(record, frame.frameOffset(), lastIssuedId);
                        if (pending.mutations().size() >= pending.expectedOperationCount()) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "v3 batch exceeds declared mutation count");
                        }
                        pending.mutations().add(record);
                    }
                    case BATCH_COMMIT -> {
                        if (pending == null || record.batchId() != pending.batchId()) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "v3 BATCH_COMMIT has no matching begin");
                        }
                        validateContiguousRecordId(record, frame.frameOffset(), lastIssuedId);
                        if (record.batchOperationCount() != pending.expectedOperationCount()
                                || pending.mutations().size() != pending.expectedOperationCount()
                                || record.id() != pending.beginRecordId()
                                        + pending.expectedOperationCount() + 1L) {
                            throw new CorruptDatabaseException(frame.frameOffset(), "invalid v3 committed batch");
                        }
                        commitSequence++;
                        migrated.add(Record.batchBegin(
                                pending.beginRecordId(),
                                pending.batchId(),
                                commitSequence,
                                pending.expectedOperationCount()));
                        for (Record mutation : pending.mutations()) {
                            migrated.add(mutation.operation() == OperationType.BATCH_PUT
                                    ? Record.batchPut(
                                            mutation.id(), mutation.batchId(), commitSequence,
                                            mutation.key(), mutation.value())
                                    : Record.batchDelete(
                                            mutation.id(), mutation.batchId(), commitSequence, mutation.key()));
                        }
                        migrated.add(Record.batchCommit(
                                record.id(), record.batchId(), commitSequence, record.batchOperationCount()));
                        pending = null;
                    }
                }
                recordHighWater = Math.max(recordHighWater, record.id());
                batchHighWater = Math.max(batchHighWater, record.batchId());
                lastIssuedId = Math.max(lastIssuedId, record.id());
            }
        }
        return new MigrationData(
                List.copyOf(migrated), recordHighWater, batchHighWater, commitSequence);
    }

    private static MigrationData assignOrdinaryCommitSequences(LegacyData legacy) {
        List<Record> migrated = new ArrayList<>(legacy.records().size());
        long sequence = 0;
        for (Record record : legacy.records()) {
            sequence++;
            migrated.add(record.operation() == OperationType.PUT
                    ? Record.committedPut(record.id(), sequence, record.key(), record.value())
                    : Record.committedDelete(record.id(), sequence, record.key()));
        }
        return new MigrationData(List.copyOf(migrated), legacy.highWaterRecordId(), 0, sequence);
    }

    private static int countIndexedVersions(List<Record> records) {
        Map<String, Map<Long, Boolean>> versions = new HashMap<>();
        for (Record record : records) {
            if (record.operation() == OperationType.PUT
                    || record.operation() == OperationType.DELETE
                    || record.operation() == OperationType.BATCH_PUT
                    || record.operation() == OperationType.BATCH_DELETE) {
                versions.computeIfAbsent(record.key(), ignored -> new HashMap<>())
                        .put(record.commitSequence(), Boolean.TRUE);
            }
        }
        int count = 0;
        for (Map<Long, Boolean> keyVersions : versions.values()) {
            count += keyVersions.size();
        }
        return count;
    }

    private LegacyData readV2Database() throws IOException {
        return readLegacyBinaryDatabase(BinaryFormat.BINARY_V2_VERSION, false);
    }

    private LegacyData readV1Database() throws IOException {
        return readLegacyBinaryDatabase(BinaryFormat.LEGACY_BINARY_VERSION, true);
    }

    private LegacyData readLegacyBinaryDatabase(int expectedVersion, boolean versionOne) throws IOException {
        List<Record> records = new ArrayList<>();
        long highWater = 0;
        try (RandomAccessFile reader = new RandomAccessFile(databaseFile.toFile(), "r")) {
            int version = BinaryFormat.readHeaderVersion(reader);
            if (version != expectedVersion) {
                throw new IOException("Expected Binary v" + expectedVersion + " database, found version " + version);
            }
            reader.seek(BinaryFormat.HEADER_SIZE);
            while (true) {
                BinaryFormat.FrameRead frame = versionOne
                        ? BinaryFormat.readNextV1(reader)
                        : BinaryFormat.readNextV2(reader);
                if (frame.end() || frame.incomplete()) {
                    break;
                }
                Record record = frame.record();
                highWater = Math.max(highWater, record.id());
                if (record.operation() != OperationType.HIGH_WATER) {
                    records.add(record);
                }
            }
        }
        return new LegacyData(List.copyOf(records), highWater);
    }

    private LegacyData readLegacyDatabase() throws IOException {
        List<Record> records = new ArrayList<>();
        long highWater = 0;
        int validRecords = 0;
        var decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(Files.newInputStream(databaseFile), decoder))) {
            String line;
            while ((line = reader.readLine()) != null) {
                Optional<Record> parsed = Record.parseLegacy(line);
                if (parsed.isEmpty()) {
                    continue;
                }
                Record record = parsed.get();
                validRecords++;
                highWater = Math.max(highWater, record.id());
                if (record.operation() != OperationType.HIGH_WATER) {
                    records.add(record);
                }
            }
        } catch (IOException exception) {
            throw new IOException("File is neither SpruceDB binary nor valid UTF-8 legacy text", exception);
        }

        if (validRecords == 0) {
            throw new IOException(
                    "Non-empty file has no binary header and no valid legacy records; refusing automatic migration");
        }
        return new LegacyData(List.copyOf(records), highWater);
    }

    private ScanState rebuildIndex() throws IOException {
        versionIndex.clear();
        return scanDatabaseFile(databaseFile, versionIndex, null);
    }

    private static ScanState scanDatabaseFile(
            Path file,
            Map<String, NavigableMap<Long, VersionPointer>> index,
            List<Record> visibleRecords) throws IOException {
        long highestRecordId = 0;
        long highestBatchId = 0;
        long highestCommitSequence = 0;
        long frameCount = 0;
        long validBoundary = BinaryFormat.HEADER_SIZE;
        boolean incompleteTail = false;
        OperationType lastOperation = null;
        long lastFrameId = 0;
        long lastFrameBatchId = 0;
        long lastFrameCommitSequence = 0;
        long lastFrameOffset = BinaryFormat.HEADER_SIZE;
        long lastIssuedId = 0;
        BatchRecovery pendingBatch = null;

        try (RandomAccessFile reader = new RandomAccessFile(file.toFile(), "r")) {
            BinaryFormat.validateCurrentHeader(reader);
            reader.seek(BinaryFormat.HEADER_SIZE);
            while (true) {
                BinaryFormat.FrameRead frame = BinaryFormat.readNext(reader);
                if (frame.end()) {
                    break;
                }
                if (frame.incomplete()) {
                    incompleteTail = true;
                    break;
                }

                Record record = frame.record();
                frameCount++;
                switch (record.operation()) {
                    case PUT, DELETE -> {
                        pendingBatch = null;
                        validateRecordIdProgression(record, frame.frameOffset(), lastIssuedId);
                        if (record.commitSequence() <= highestCommitSequence) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(),
                                    "ordinary operation reuses or regresses commit sequence "
                                            + record.commitSequence());
                        }
                        applyVisibleOperation(record, frame.frameOffset(), index, visibleRecords);
                    }
                    case HIGH_WATER -> {
                        pendingBatch = null;
                        if (record.id() < lastIssuedId) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(),
                                    "HIGH_WATER ID " + record.id()
                                            + " is lower than the preceding issued ID " + lastIssuedId);
                        }
                        if (record.batchId() < highestBatchId) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(),
                                    "HIGH_WATER batch ID " + record.batchId()
                                            + " is lower than preceding batch ID " + highestBatchId);
                        }
                        if (record.commitSequence() < highestCommitSequence) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(),
                                    "HIGH_WATER commit sequence " + record.commitSequence()
                                            + " is lower than preceding sequence " + highestCommitSequence);
                        }
                    }
                    case BATCH_BEGIN -> {
                        if (pendingBatch != null && record.batchId() == pendingBatch.batchId()) {
                            throw new CorruptDatabaseException(frame.frameOffset(), "duplicate BATCH_BEGIN");
                        }
                        validateRecordIdProgression(record, frame.frameOffset(), lastIssuedId);
                        if (record.batchId() <= highestBatchId) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "reused or regressing batch ID " + record.batchId());
                        }
                        if (record.commitSequence() <= highestCommitSequence) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(),
                                    "batch reuses or regresses commit sequence " + record.commitSequence());
                        }
                        pendingBatch = new BatchRecovery(
                                record.batchId(),
                                record.commitSequence(),
                                record.id(),
                                record.batchOperationCount(),
                                new ArrayList<>());
                    }
                    case BATCH_PUT, BATCH_DELETE -> {
                        if (pendingBatch == null) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "batch mutation has no matching BATCH_BEGIN");
                        }
                        if (record.batchId() != pendingBatch.batchId()) {
                            throw new CorruptDatabaseException(frame.frameOffset(), "batch mutation has wrong batch ID");
                        }
                        if (record.commitSequence() != pendingBatch.commitSequence()) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "batch mutation has inconsistent commit sequence");
                        }
                        validateBatchRecordIdProgression(record, frame.frameOffset(), lastIssuedId);
                        if (pendingBatch.mutations().size() >= pendingBatch.expectedOperationCount()) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "batch contains more mutations than declared");
                        }
                        pendingBatch.mutations().add(new PendingMutation(record, frame.frameOffset()));
                    }
                    case BATCH_COMMIT -> {
                        if (pendingBatch == null) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "BATCH_COMMIT has no matching BATCH_BEGIN");
                        }
                        if (record.batchId() != pendingBatch.batchId()) {
                            throw new CorruptDatabaseException(frame.frameOffset(), "BATCH_COMMIT has wrong batch ID");
                        }
                        if (record.commitSequence() != pendingBatch.commitSequence()) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "BATCH_COMMIT has inconsistent commit sequence");
                        }
                        validateBatchRecordIdProgression(record, frame.frameOffset(), lastIssuedId);
                        if (record.batchOperationCount() != pendingBatch.expectedOperationCount()
                                || pendingBatch.mutations().size() != pendingBatch.expectedOperationCount()) {
                            throw new CorruptDatabaseException(
                                    frame.frameOffset(), "BATCH_COMMIT mutation count does not match BATCH_BEGIN");
                        }
                        for (PendingMutation mutation : pendingBatch.mutations()) {
                            applyVisibleOperation(
                                    mutation.record(), mutation.frameOffset(), index, visibleRecords);
                        }
                        pendingBatch = null;
                    }
                }
                highestRecordId = Math.max(highestRecordId, record.id());
                highestBatchId = Math.max(highestBatchId, record.batchId());
                highestCommitSequence = Math.max(highestCommitSequence, record.commitSequence());
                lastIssuedId = Math.max(lastIssuedId, record.id());
                lastOperation = record.operation();
                lastFrameId = record.id();
                lastFrameBatchId = record.batchId();
                lastFrameCommitSequence = record.commitSequence();
                lastFrameOffset = frame.frameOffset();
                validBoundary = frame.nextOffset();
            }
        }
        if (lastOperation == OperationType.HIGH_WATER) {
            if (lastFrameId < highestRecordId) {
                throw new CorruptDatabaseException(
                        lastFrameOffset,
                        "final HIGH_WATER ID " + lastFrameId
                                + " is lower than decoded record ID " + highestRecordId);
            }
            if (lastFrameBatchId < highestBatchId) {
                throw new CorruptDatabaseException(
                        lastFrameOffset,
                        "final HIGH_WATER batch ID " + lastFrameBatchId
                                + " is lower than decoded batch ID " + highestBatchId);
            }
            if (lastFrameCommitSequence < highestCommitSequence) {
                throw new CorruptDatabaseException(
                        lastFrameOffset,
                        "final HIGH_WATER commit sequence " + lastFrameCommitSequence
                                + " is lower than decoded sequence " + highestCommitSequence);
            }
        }
        return new ScanState(
                highestRecordId,
                highestBatchId,
                highestCommitSequence,
                validBoundary,
                frameCount,
                incompleteTail);
    }

    private static void applyVisibleOperation(
            Record record,
            long frameOffset,
            Map<String, NavigableMap<Long, VersionPointer>> index,
            List<Record> visibleRecords) {
        addVersion(index, record, frameOffset);
        if (visibleRecords != null) {
            visibleRecords.add(isPut(record.operation())
                    ? Record.committedPut(
                            record.id(), record.commitSequence(), record.key(), record.value())
                    : Record.committedDelete(record.id(), record.commitSequence(), record.key()));
        }
    }

    private static void validateContiguousRecordId(Record record, long frameOffset, long lastIssuedId)
            throws CorruptDatabaseException {
        if (lastIssuedId == Long.MAX_VALUE || record.id() != lastIssuedId + 1) {
            throw new CorruptDatabaseException(
                    frameOffset,
                    "batch record ID " + record.id() + " is not contiguous after " + lastIssuedId);
        }
    }

    private static void validateBatchRecordIdProgression(
            Record record, long frameOffset, long lastIssuedId) throws CorruptDatabaseException {
        if (record.id() <= lastIssuedId) {
            throw new CorruptDatabaseException(
                    frameOffset,
                    "batch record ID " + record.id()
                            + " does not increase beyond preceding issued ID " + lastIssuedId);
        }
    }

    private static void validateRecordIdProgression(Record record, long frameOffset, long lastIssuedId)
            throws CorruptDatabaseException {
        if (record.id() <= lastIssuedId) {
            throw new CorruptDatabaseException(
                    frameOffset,
                    "public record ID " + record.id()
                            + " does not increase beyond preceding issued ID " + lastIssuedId);
        }
    }

    private void applyScanState(ScanState state) {
        lastRecordId = state.highestRecordId();
        lastBatchId = state.highestBatchId();
        lastCommitSequence = state.highestCommitSequence();
        lastValidOffset = state.lastValidOffset();
    }

    private long nextRecordId() throws IOException {
        if (lastRecordId == Long.MAX_VALUE) {
            throw new IOException("Record ID space exhausted");
        }
        return lastRecordId + 1;
    }

    private long nextCommitSequence() throws IOException {
        if (lastCommitSequence == Long.MAX_VALUE) {
            throw new IOException("Commit sequence space exhausted");
        }
        return lastCommitSequence + 1;
    }

    private static void addVersion(
            Map<String, NavigableMap<Long, VersionPointer>> index,
            Record record,
            long frameOffset) {
        index.computeIfAbsent(record.key(), ignored -> new TreeMap<>())
                .put(
                        record.commitSequence(),
                        new VersionPointer(frameOffset, record.operation(), record.id()));
    }

    private Map<String, NavigableMap<Long, VersionPointer>> copyVersionIndex() {
        Map<String, NavigableMap<Long, VersionPointer>> copy = new HashMap<>();
        for (Map.Entry<String, NavigableMap<Long, VersionPointer>> entry : versionIndex.entrySet()) {
            copy.put(entry.getKey(), new TreeMap<>(entry.getValue()));
        }
        return copy;
    }

    private long activeKeyCount() {
        long count = 0;
        for (NavigableMap<Long, VersionPointer> versions : versionIndex.values()) {
            if (!versions.isEmpty() && isPut(versions.lastEntry().getValue().operation())) {
                count++;
            }
        }
        return count;
    }

    private long activeSnapshotCount() {
        long count = 0;
        for (int references : activeSnapshots.values()) {
            count += references;
        }
        return count;
    }

    private long totalVersionCount() {
        long count = 0;
        for (NavigableMap<Long, VersionPointer> versions : versionIndex.values()) {
            count += versions.size();
        }
        return count;
    }

    private static boolean isPut(OperationType operation) {
        return operation == OperationType.PUT || operation == OperationType.BATCH_PUT;
    }

    private long addBatchFrame(
            List<EncodedBatchFrame> frames,
            Record record,
            BatchOperation operation,
            long encodedBytes) throws IOException {
        byte[] encoded = record.encode();
        long newSize;
        try {
            newSize = Math.addExact(encodedBytes, encoded.length);
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException("Encoded batch size overflow", exception);
        }
        if (newSize > maxEncodedBatchBytes) {
            throw new IllegalArgumentException(
                    "Encoded batch size " + newSize
                            + " exceeds maximum " + maxEncodedBatchBytes + " bytes");
        }
        frames.add(new EncodedBatchFrame(encoded, operation, record));
        return newSize;
    }

    private long append(Record record) throws IOException {
        byte[] encoded = record.encode();
        long currentSize = Files.size(databaseFile);
        if (currentSize < lastValidOffset) {
            throw new IOException("Database file was truncated outside this storage engine");
        }
        long completedFrameEnd;
        try {
            completedFrameEnd = Math.addExact(lastValidOffset, encoded.length);
        } catch (ArithmeticException exception) {
            throw new IOException("Database offset overflow", exception);
        }

        try (FileChannel channel = FileChannel.open(databaseFile, StandardOpenOption.WRITE)) {
            if (currentSize != lastValidOffset) {
                channel.truncate(lastValidOffset);
            }
            channel.position(lastValidOffset);
            BinaryFormat.writeFully(channel, ByteBuffer.wrap(encoded));
            if (durabilityMode == DurabilityMode.SYNC) {
                forceOperation.force(channel);
            }
        } catch (IOException exception) {
            requiresReopen = true;
            throw new IOException(
                    "Append outcome is uncertain; this storage engine must be closed and reopened",
                    exception);
        }

        long recordOffset = lastValidOffset;
        lastValidOffset = completedFrameEnd;
        return recordOffset;
    }

    private List<Record> readRecordsForCompaction() throws IOException {
        Long oldestSnapshot = activeSnapshots.isEmpty() ? null : activeSnapshots.firstKey();
        List<RetainedVersion> retained = new ArrayList<>();
        for (Map.Entry<String, NavigableMap<Long, VersionPointer>> keyEntry : versionIndex.entrySet()) {
            NavigableMap<Long, VersionPointer> versions = keyEntry.getValue();
            if (versions.isEmpty()) {
                continue;
            }
            if (oldestSnapshot == null) {
                Map.Entry<Long, VersionPointer> newest = versions.lastEntry();
                retained.add(new RetainedVersion(keyEntry.getKey(), newest.getKey(), newest.getValue()));
            } else {
                Map.Entry<Long, VersionPointer> floor = versions.floorEntry(oldestSnapshot);
                if (floor != null) {
                    retained.add(new RetainedVersion(keyEntry.getKey(), floor.getKey(), floor.getValue()));
                }
                for (Map.Entry<Long, VersionPointer> newer : versions.tailMap(oldestSnapshot, false).entrySet()) {
                    retained.add(new RetainedVersion(keyEntry.getKey(), newer.getKey(), newer.getValue()));
                }
            }
        }
        retained.sort(Comparator
                .comparingLong(RetainedVersion::commitSequence)
                .thenComparingLong(item -> item.pointer().frameOffset()));

        List<Record> visibleRecords = new ArrayList<>(retained.size());
        for (RetainedVersion retainedVersion : retained) {
            VersionPointer pointer = retainedVersion.pointer();
            Record record = readRecordAt(databaseFile, pointer.frameOffset());
            if (!record.key().equals(retainedVersion.key())
                    || record.commitSequence() != retainedVersion.commitSequence()
                    || record.id() != pointer.recordId()
                    || record.operation() != pointer.operation()) {
                throw new IOException(
                        "Version index for key '" + retainedVersion.key()
                                + "' is inconsistent at byte " + pointer.frameOffset());
            }
            visibleRecords.add(record);
        }
        return encodeCompactionCommitGroups(visibleRecords);
    }

    private static List<Record> encodeCompactionCommitGroups(List<Record> visibleRecords) throws IOException {
        List<Record> encoded = new ArrayList<>(visibleRecords.size());
        int groupStart = 0;
        while (groupStart < visibleRecords.size()) {
            long commitSequence = visibleRecords.get(groupStart).commitSequence();
            int groupEnd = groupStart + 1;
            while (groupEnd < visibleRecords.size()
                    && visibleRecords.get(groupEnd).commitSequence() == commitSequence) {
                groupEnd++;
            }

            int groupSize = groupEnd - groupStart;
            if (groupSize == 1) {
                Record record = visibleRecords.get(groupStart);
                encoded.add(isPut(record.operation())
                        ? Record.committedPut(
                                record.id(), record.commitSequence(), record.key(), record.value())
                        : Record.committedDelete(record.id(), record.commitSequence(), record.key()));
            } else {
                encodeCompactedBatch(visibleRecords, groupStart, groupEnd, encoded);
            }
            groupStart = groupEnd;
        }
        return encoded;
    }

    private static void encodeCompactedBatch(
            List<Record> visibleRecords, int groupStart, int groupEnd, List<Record> encoded)
            throws IOException {
        Record first = visibleRecords.get(groupStart);
        Record last = visibleRecords.get(groupEnd - 1);
        long batchId = first.batchId();
        if (batchId < 1 || first.id() <= 1 || last.id() == Long.MAX_VALUE) {
            throw new IOException("Cannot preserve compacted batch metadata for commit sequence "
                    + first.commitSequence());
        }

        int operationCount = groupEnd - groupStart;
        encoded.add(Record.batchBegin(
                first.id() - 1, batchId, first.commitSequence(), operationCount));
        for (int index = groupStart; index < groupEnd; index++) {
            Record record = visibleRecords.get(index);
            if (record.batchId() != batchId
                    || record.commitSequence() != first.commitSequence()
                    || (record.operation() != OperationType.BATCH_PUT
                            && record.operation() != OperationType.BATCH_DELETE)) {
                throw new IOException("Commit sequence " + first.commitSequence()
                        + " does not represent one recoverable batch");
            }
            encoded.add(isPut(record.operation())
                    ? Record.batchPut(
                            record.id(), batchId, record.commitSequence(), record.key(), record.value())
                    : Record.batchDelete(
                            record.id(), batchId, record.commitSequence(), record.key()));
        }
        encoded.add(Record.batchCommit(
                last.id() + 1, batchId, first.commitSequence(), operationCount));
    }

    private Path compactionTemporaryFile() {
        return databaseFile.resolveSibling(databaseFile.getFileName() + ".compacting");
    }

    private Path compactionBackupFile() {
        return databaseFile.resolveSibling(databaseFile.getFileName() + ".compaction-backup");
    }

    private static void removeStaleFile(Path temporaryFile, String purpose) throws IOException {
        try {
            Files.deleteIfExists(temporaryFile);
        } catch (IOException exception) {
            throw new IOException("Could not remove stale " + purpose + " file: " + temporaryFile, exception);
        }
    }

    private static void writeBinaryDatabase(
            Path file,
            List<Record> records,
            long highWater,
            long batchHighWater,
            long commitHighWater) throws IOException {
        try (FileChannel channel = FileChannel.open(
                file,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE)) {
            BinaryFormat.writeHeader(channel);
            for (Record record : records) {
                BinaryFormat.writeFully(channel, ByteBuffer.wrap(record.encode()));
            }
            if (highWater > 0) {
                BinaryFormat.writeFully(
                        channel,
                        ByteBuffer.wrap(
                                Record.highWater(highWater, batchHighWater, commitHighWater).encode()));
            }
            channel.force(true);
        }
    }

    private static void validateGeneratedDatabase(
            Path file,
            int expectedVersionCount,
            long expectedHighWater,
            long expectedBatchHighWater,
            long expectedCommitHighWater)
            throws IOException {
        Map<String, NavigableMap<Long, VersionPointer>> index = new HashMap<>();
        ScanState state = scanDatabaseFile(file, index, null);
        if (state.incompleteTail() || state.lastValidOffset() != Files.size(file)) {
            throw new IOException("Generated binary database contains an incomplete frame");
        }
        if (state.highestRecordId() != expectedHighWater) {
            throw new IOException(
                    "Generated database did not preserve record ID " + expectedHighWater
                            + "; found " + state.highestRecordId());
        }
        if (state.highestBatchId() != expectedBatchHighWater) {
            throw new IOException(
                    "Generated database did not preserve batch ID " + expectedBatchHighWater
                            + "; found " + state.highestBatchId());
        }
        if (state.highestCommitSequence() != expectedCommitHighWater) {
            throw new IOException(
                    "Generated database did not preserve commit sequence " + expectedCommitHighWater
                            + "; found " + state.highestCommitSequence());
        }
        long versionCount = 0;
        for (Map.Entry<String, NavigableMap<Long, VersionPointer>> keyEntry : index.entrySet()) {
            versionCount += keyEntry.getValue().size();
            for (Map.Entry<Long, VersionPointer> version : keyEntry.getValue().entrySet()) {
                Record record = readRecordAt(file, version.getValue().frameOffset());
                if (!record.key().equals(keyEntry.getKey())
                        || record.commitSequence() != version.getKey()) {
                    throw new IOException(
                            "Generated database has an invalid index entry for key '" + keyEntry.getKey() + "'");
                }
            }
        }
        if (versionCount != expectedVersionCount) {
            throw new IOException(
                    "Generated database contains " + versionCount
                            + " versions; expected " + expectedVersionCount);
        }
    }

    private void replaceDatabaseFile(Path temporaryFile) throws IOException {
        try {
            Files.move(
                    temporaryFile,
                    databaseFile,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException exception) {
            replaceDatabaseFileWithBackup(temporaryFile);
        }
    }

    private void replaceDatabaseFileWithBackup(Path temporaryFile) throws IOException {
        Path backupFile = compactionBackupFile();
        Files.deleteIfExists(backupFile);
        Files.copy(
                databaseFile,
                backupFile,
                StandardCopyOption.REPLACE_EXISTING,
                StandardCopyOption.COPY_ATTRIBUTES);
        forceFile(backupFile);

        try {
            Files.move(temporaryFile, databaseFile, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException replacementFailure) {
            if (Files.notExists(databaseFile)) {
                try {
                    Files.move(backupFile, databaseFile, StandardCopyOption.REPLACE_EXISTING);
                } catch (IOException restoreFailure) {
                    replacementFailure.addSuppressed(restoreFailure);
                }
            }
            throw replacementFailure;
        }

        try {
            Files.deleteIfExists(backupFile);
        } catch (IOException ignored) {
            // The active database is complete; a leftover backup remains recoverable.
        }
    }

    private static void forceFile(Path file) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    private static void deleteTemporaryFile(Path file, IOException originalFailure) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException cleanupFailure) {
            originalFailure.addSuppressed(cleanupFailure);
        }
    }

    private static Record readRecordAt(Path file, long recordOffset) throws IOException {
        try (RandomAccessFile reader = new RandomAccessFile(file.toFile(), "r")) {
            BinaryFormat.validateCurrentHeader(reader);
            return BinaryFormat.readAt(reader, recordOffset).record();
        }
    }

    private void ensureUsable() throws IOException {
        if (closed) {
            throw new IOException("Storage engine is closed");
        }
        if (requiresReopen) {
            throw new IOException("Storage engine is unusable after an uncertain write; close and reopen it");
        }
    }

    private static void validateLookupKey(String key) {
        Record.delete(1, key);
    }

    private record ScanState(
            long highestRecordId,
            long highestBatchId,
            long highestCommitSequence,
            long lastValidOffset,
            long frameCount,
            boolean incompleteTail) {
    }

    private record LegacyData(List<Record> records, long highWaterRecordId) {
    }

    private record MigrationData(
            List<Record> records,
            long highWaterRecordId,
            long highWaterBatchId,
            long highWaterCommitSequence) {
    }

    private record V3Batch(
            long batchId,
            long beginRecordId,
            int expectedOperationCount,
            List<Record> mutations) {
    }

    private record Ownership(Path lockFile, FileChannel channel, FileLock lock) implements AutoCloseable {
        @Override
        public void close() throws IOException {
            IOException failure = null;
            try {
                if (lock.isValid()) {
                    lock.release();
                }
            } catch (IOException exception) {
                failure = exception;
            }
            try {
                channel.close();
            } catch (IOException exception) {
                if (failure == null) {
                    failure = exception;
                } else {
                    failure.addSuppressed(exception);
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }

    private record EncodedBatchFrame(byte[] bytes, BatchOperation operation, Record record) {
    }

    private record VersionPointer(long frameOffset, OperationType operation, long recordId) {
    }

    private record RetainedVersion(String key, long commitSequence, VersionPointer pointer) {
    }

    private record BatchRecovery(
            long batchId,
            long commitSequence,
            long beginRecordId,
            int expectedOperationCount,
            List<PendingMutation> mutations) {
    }

    private record PendingMutation(Record record, long frameOffset) {
    }

    @FunctionalInterface
    interface ForceOperation {
        void force(FileChannel channel) throws IOException;
    }

    enum BatchWritePoint {
        AFTER_BATCH_BEGIN,
        AFTER_MUTATION,
        AFTER_BATCH_COMMIT,
        AFTER_FORCE
    }

    @FunctionalInterface
    interface BatchWriteObserver {
        void observe(BatchWritePoint point, int mutationIndex) throws IOException;
    }
}

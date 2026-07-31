package io.sprucedb;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.CharBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.zip.CRC32C;

/** Centralized encoding and validation for SpruceDB binary files. */
final class BinaryFormat {
    static final int HEADER_SIZE = 16;
    static final int VERSION = 4;
    static final int BINARY_V3_VERSION = 3;
    static final int BINARY_V2_VERSION = 2;
    static final int LEGACY_BINARY_VERSION = 1;
    static final int FLAGS = 0;
    static final int V1_MINIMUM_PAYLOAD_SIZE = 17;
    static final int V2_MINIMUM_PAYLOAD_SIZE = 21;
    static final int V3_MINIMUM_PAYLOAD_SIZE = 33;
    static final int MINIMUM_PAYLOAD_SIZE = 41;
    static final int MAXIMUM_KEY_SIZE = 1024 * 1024;
    static final int MAXIMUM_VALUE_SIZE = 64 * 1024 * 1024;
    static final int MAXIMUM_PAYLOAD_SIZE = MINIMUM_PAYLOAD_SIZE + MAXIMUM_KEY_SIZE + MAXIMUM_VALUE_SIZE;
    static final int V2_MAXIMUM_PAYLOAD_SIZE = V2_MINIMUM_PAYLOAD_SIZE
            + MAXIMUM_KEY_SIZE + MAXIMUM_VALUE_SIZE;
    static final int V3_MAXIMUM_PAYLOAD_SIZE = V3_MINIMUM_PAYLOAD_SIZE
            + MAXIMUM_KEY_SIZE + MAXIMUM_VALUE_SIZE;
    static final int V1_MAXIMUM_PAYLOAD_SIZE = V1_MINIMUM_PAYLOAD_SIZE
            + MAXIMUM_KEY_SIZE + MAXIMUM_VALUE_SIZE;

    private static final byte[] MAGIC = "SPRUCE01".getBytes(StandardCharsets.US_ASCII);

    private BinaryFormat() {
    }

    static byte[] magic() {
        return MAGIC.clone();
    }

    static String formatName() {
        return "SpruceDB Binary v" + VERSION;
    }

    static boolean startsWithMagicPrefix(Path file) throws IOException {
        long size = java.nio.file.Files.size(file);
        if (size == 0) {
            return false;
        }
        int bytesToRead = (int) Math.min(size, MAGIC.length);
        byte[] prefix = new byte[bytesToRead];
        try (RandomAccessFile reader = new RandomAccessFile(file.toFile(), "r")) {
            reader.readFully(prefix);
        }
        for (int i = 0; i < prefix.length; i++) {
            if (prefix[i] != MAGIC[i]) {
                return false;
            }
        }
        return true;
    }

    static void initialize(Path file) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(0);
            writeHeader(channel);
            channel.force(true);
        }
    }

    static void writeHeader(FileChannel channel) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE).order(ByteOrder.BIG_ENDIAN);
        header.put(MAGIC);
        header.putInt(VERSION);
        header.putInt(FLAGS);
        header.flip();
        writeFully(channel, header);
    }

    static int readHeaderVersion(RandomAccessFile reader) throws IOException {
        if (reader.length() < HEADER_SIZE) {
            throw new IOException("Incomplete SpruceDB binary header: expected 16 bytes, found " + reader.length());
        }
        reader.seek(0);
        byte[] discoveredMagic = new byte[MAGIC.length];
        reader.readFully(discoveredMagic);
        if (!Arrays.equals(MAGIC, discoveredMagic)) {
            throw new IOException("Invalid SpruceDB binary magic header");
        }
        int version = reader.readInt();
        int flags = reader.readInt();
        if (flags != FLAGS) {
            throw new IOException("Unsupported SpruceDB header flags: " + flags);
        }
        return version;
    }

    static void validateCurrentHeader(RandomAccessFile reader) throws IOException {
        int version = readHeaderVersion(reader);
        if (version != VERSION) {
            throw new IOException(
                    "Unsupported SpruceDB format version " + version + "; supported version is " + VERSION);
        }
    }

    static byte[] encode(Record record) throws IOException {
        byte[] key = encodeUtf8(record.key(), "key");
        byte[] value = record.value();
        if (value.length > MAXIMUM_VALUE_SIZE) {
            throw new IOException("value exceeds maximum size of " + MAXIMUM_VALUE_SIZE + " bytes");
        }
        validateV4Operation(record, key.length, value.length, -1);

        int payloadLength;
        try {
            payloadLength = Math.addExact(MINIMUM_PAYLOAD_SIZE, Math.addExact(key.length, value.length));
        } catch (ArithmeticException exception) {
            throw new IOException("Record length overflow", exception);
        }
        if (payloadLength > MAXIMUM_PAYLOAD_SIZE) {
            throw new IOException("Record payload exceeds maximum size of " + MAXIMUM_PAYLOAD_SIZE + " bytes");
        }

        ByteBuffer frame = ByteBuffer.allocate(Integer.BYTES + payloadLength).order(ByteOrder.BIG_ENDIAN);
        frame.putInt(payloadLength);
        frame.put((byte) record.operation().diskCode());
        frame.putLong(record.id());
        frame.putLong(record.batchId());
        frame.putLong(record.commitSequence());
        frame.putInt(record.batchOperationCount());
        frame.putInt(key.length);
        frame.putInt(value.length);
        frame.put(key);
        frame.put(value);
        appendChecksum(frame);
        return frame.array();
    }

    static FrameRead readNext(RandomAccessFile reader) throws IOException {
        long frameOffset = reader.getFilePointer();
        int payloadLength = readAndValidatePayloadLength(
                reader, frameOffset, MINIMUM_PAYLOAD_SIZE, MAXIMUM_PAYLOAD_SIZE);
        if (payloadLength == Integer.MIN_VALUE) {
            return reader.length() == frameOffset ? FrameRead.end(frameOffset) : FrameRead.incomplete(frameOffset);
        }
        long frameEnd = frameOffset + Integer.BYTES + (long) payloadLength;
        if (frameEnd > reader.length()) {
            return FrameRead.incomplete(frameOffset);
        }

        int operationCode = reader.readUnsignedByte();
        long id = reader.readLong();
        long batchId = reader.readLong();
        long commitSequence = reader.readLong();
        int batchOperationCount = reader.readInt();
        int keyLength = reader.readInt();
        int valueLength = reader.readInt();
        validateGenericLengths(frameOffset, payloadLength, keyLength, valueLength, MINIMUM_PAYLOAD_SIZE);
        byte[] keyBytes = new byte[keyLength];
        byte[] valueBytes = new byte[valueLength];
        reader.readFully(keyBytes);
        reader.readFully(valueBytes);
        int storedChecksum = reader.readInt();
        int calculatedChecksum = calculateV4Checksum(
                payloadLength, operationCode, id, batchId, commitSequence, batchOperationCount,
                keyLength, valueLength, keyBytes, valueBytes);
        validateChecksum(frameOffset, id, storedChecksum, calculatedChecksum);

        OperationType operation = decodeOperation(operationCode, frameOffset);
        Record record = decodeV4Record(
                operation, id, batchId, commitSequence,
                batchOperationCount, keyBytes, valueBytes, frameOffset);
        validateV4Operation(record, keyLength, valueLength, frameOffset);
        return FrameRead.record(record, frameOffset, frameEnd);
    }

    /** Migration-only reader for checksummed Binary v3 frames. */
    static FrameRead readNextV3(RandomAccessFile reader) throws IOException {
        long frameOffset = reader.getFilePointer();
        int payloadLength = readAndValidatePayloadLength(
                reader, frameOffset, V3_MINIMUM_PAYLOAD_SIZE, V3_MAXIMUM_PAYLOAD_SIZE);
        if (payloadLength == Integer.MIN_VALUE) {
            return reader.length() == frameOffset ? FrameRead.end(frameOffset) : FrameRead.incomplete(frameOffset);
        }
        long frameEnd = frameOffset + Integer.BYTES + (long) payloadLength;
        if (frameEnd > reader.length()) {
            return FrameRead.incomplete(frameOffset);
        }
        int operationCode = reader.readUnsignedByte();
        long id = reader.readLong();
        long batchId = reader.readLong();
        int batchOperationCount = reader.readInt();
        int keyLength = reader.readInt();
        int valueLength = reader.readInt();
        validateGenericLengths(frameOffset, payloadLength, keyLength, valueLength, V3_MINIMUM_PAYLOAD_SIZE);
        byte[] keyBytes = new byte[keyLength];
        byte[] valueBytes = new byte[valueLength];
        reader.readFully(keyBytes);
        reader.readFully(valueBytes);
        int storedChecksum = reader.readInt();
        int calculatedChecksum = calculateV3Checksum(
                payloadLength, operationCode, id, batchId, batchOperationCount,
                keyLength, valueLength, keyBytes, valueBytes);
        validateChecksum(frameOffset, id, storedChecksum, calculatedChecksum);
        OperationType operation = decodeOperation(operationCode, frameOffset);
        Record record = decodeV3Record(
                operation, id, batchId, batchOperationCount, keyBytes, valueBytes, frameOffset);
        validateV3Operation(record, keyLength, valueLength, frameOffset);
        return FrameRead.record(record, frameOffset, frameEnd);
    }

    /** Migration-only reader for checksummed Binary v2 frames. */
    static FrameRead readNextV2(RandomAccessFile reader) throws IOException {
        long frameOffset = reader.getFilePointer();
        int payloadLength = readAndValidatePayloadLength(
                reader, frameOffset, V2_MINIMUM_PAYLOAD_SIZE, V2_MAXIMUM_PAYLOAD_SIZE);
        if (payloadLength == Integer.MIN_VALUE) {
            return reader.length() == frameOffset ? FrameRead.end(frameOffset) : FrameRead.incomplete(frameOffset);
        }
        long frameEnd = frameOffset + Integer.BYTES + (long) payloadLength;
        if (frameEnd > reader.length()) {
            return FrameRead.incomplete(frameOffset);
        }
        int operationCode = reader.readUnsignedByte();
        long id = reader.readLong();
        int keyLength = reader.readInt();
        int valueLength = reader.readInt();
        validateGenericLengths(frameOffset, payloadLength, keyLength, valueLength, V2_MINIMUM_PAYLOAD_SIZE);
        byte[] keyBytes = new byte[keyLength];
        byte[] valueBytes = new byte[valueLength];
        reader.readFully(keyBytes);
        reader.readFully(valueBytes);
        int storedChecksum = reader.readInt();
        int calculatedChecksum = calculateV2Checksum(
                payloadLength, operationCode, id, keyLength, valueLength, keyBytes, valueBytes);
        validateChecksum(frameOffset, id, storedChecksum, calculatedChecksum);
        Record record = decodeLegacyRecord(operationCode, id, keyBytes, valueBytes, frameOffset);
        return FrameRead.record(record, frameOffset, frameEnd);
    }

    /** Migration-only reader for checksum-free Binary v1 frames. */
    static FrameRead readNextV1(RandomAccessFile reader) throws IOException {
        long frameOffset = reader.getFilePointer();
        int payloadLength = readAndValidatePayloadLength(
                reader, frameOffset, V1_MINIMUM_PAYLOAD_SIZE, V1_MAXIMUM_PAYLOAD_SIZE);
        if (payloadLength == Integer.MIN_VALUE) {
            return reader.length() == frameOffset ? FrameRead.end(frameOffset) : FrameRead.incomplete(frameOffset);
        }
        long frameEnd = frameOffset + Integer.BYTES + (long) payloadLength;
        if (frameEnd > reader.length()) {
            return FrameRead.incomplete(frameOffset);
        }
        int operationCode = reader.readUnsignedByte();
        long id = reader.readLong();
        int keyLength = reader.readInt();
        int valueLength = reader.readInt();
        validateGenericLengths(frameOffset, payloadLength, keyLength, valueLength, V1_MINIMUM_PAYLOAD_SIZE);
        byte[] keyBytes = new byte[keyLength];
        byte[] valueBytes = new byte[valueLength];
        reader.readFully(keyBytes);
        reader.readFully(valueBytes);
        Record record = decodeLegacyRecord(operationCode, id, keyBytes, valueBytes, frameOffset);
        return FrameRead.record(record, frameOffset, frameEnd);
    }

    static FrameRead readAt(RandomAccessFile reader, long frameOffset) throws IOException {
        if (frameOffset < HEADER_SIZE || frameOffset >= reader.length()) {
            throw new IOException("Record offset lies outside the database file: " + frameOffset);
        }
        reader.seek(frameOffset);
        FrameRead frame = readNext(reader);
        if (frame.incomplete()) {
            throw new IOException("Indexed record is an incomplete frame at byte " + frameOffset);
        }
        if (frame.end()) {
            throw new IOException("Indexed record is missing at byte " + frameOffset);
        }
        return frame;
    }

    static void writeFully(FileChannel channel, ByteBuffer bytes) throws IOException {
        while (bytes.hasRemaining()) {
            channel.write(bytes);
        }
    }

    private static Record decodeV4Record(
            OperationType operation,
            long id,
            long batchId,
            long commitSequence,
            int batchOperationCount,
            byte[] keyBytes,
            byte[] valueBytes,
            long offset) throws IOException {
        if (id < 1) {
            throw corruption(offset, "record ID must be positive");
        }
        String key = decodeUtf8(keyBytes, offset, "key");
        try {
            return switch (operation) {
                case PUT -> Record.committedPut(id, commitSequence, key, valueBytes);
                case DELETE -> Record.committedDelete(id, commitSequence, key);
                case HIGH_WATER -> Record.highWater(id, batchId, commitSequence);
                case BATCH_BEGIN -> Record.batchBegin(id, batchId, commitSequence, batchOperationCount);
                case BATCH_PUT -> Record.batchPut(id, batchId, commitSequence, key, valueBytes);
                case BATCH_DELETE -> Record.batchDelete(id, batchId, commitSequence, key);
                case BATCH_COMMIT -> Record.batchCommit(id, batchId, commitSequence, batchOperationCount);
            };
        } catch (IllegalArgumentException exception) {
            throw corruption(offset, exception.getMessage());
        }
    }

    private static Record decodeV3Record(
            OperationType operation,
            long id,
            long batchId,
            int batchOperationCount,
            byte[] keyBytes,
            byte[] valueBytes,
            long offset) throws IOException {
        if (id < 1) {
            throw corruption(offset, "record ID must be positive");
        }
        String key = decodeUtf8(keyBytes, offset, "key");
        try {
            return switch (operation) {
                case PUT -> Record.put(id, key, valueBytes);
                case DELETE -> Record.delete(id, key);
                case HIGH_WATER -> Record.highWater(id, batchId);
                case BATCH_BEGIN -> Record.v3BatchBegin(id, batchId, batchOperationCount);
                case BATCH_PUT -> Record.v3BatchPut(id, batchId, key, valueBytes);
                case BATCH_DELETE -> Record.v3BatchDelete(id, batchId, key);
                case BATCH_COMMIT -> Record.v3BatchCommit(id, batchId, batchOperationCount);
            };
        } catch (IllegalArgumentException exception) {
            throw corruption(offset, exception.getMessage());
        }
    }

    private static void validateV4Operation(Record record, int keyLength, int valueLength, long offset)
            throws IOException {
        String commitError = record.operation() == OperationType.HIGH_WATER
                ? record.commitSequence() < 0 ? "HIGH_WATER commit sequence must not be negative" : null
                : record.commitSequence() < 1 ? record.operation() + " commit sequence must be positive" : null;
        if (commitError != null) {
            if (offset >= 0) {
                throw corruption(offset, commitError);
            }
            throw new IOException(commitError);
        }
        validateV3Operation(record, keyLength, valueLength, offset);
    }

    private static Record decodeLegacyRecord(
            int operationCode, long id, byte[] keyBytes, byte[] valueBytes, long offset) throws IOException {
        OperationType operation = decodeOperation(operationCode, offset);
        if (operation != OperationType.PUT
                && operation != OperationType.DELETE
                && operation != OperationType.HIGH_WATER) {
            throw corruption(offset, "batch operation is invalid before Binary v3");
        }
        if (id < 1) {
            throw corruption(offset, "record ID must be positive");
        }
        String key = decodeUtf8(keyBytes, offset, "key");
        validateLegacyOperation(operation, keyBytes.length, valueBytes.length, offset);
        return switch (operation) {
            case PUT -> Record.put(id, key, valueBytes);
            case DELETE -> Record.delete(id, key);
            case HIGH_WATER -> Record.highWater(id);
            default -> throw corruption(offset, "unsupported legacy operation");
        };
    }

    private static void validateV3Operation(Record record, int keyLength, int valueLength, long offset)
            throws IOException {
        OperationType operation = record.operation();
        String error = switch (operation) {
            case PUT -> record.batchId() != 0 || record.batchOperationCount() != 0
                    ? "PUT batch metadata must be zero"
                    : keyLength == 0 ? "PUT key must not be empty" : null;
            case DELETE -> record.batchId() != 0 || record.batchOperationCount() != 0
                    ? "DELETE batch metadata must be zero"
                    : keyLength == 0 ? "DELETE key must not be empty"
                    : valueLength != 0 ? "DELETE value length must be zero" : null;
            case HIGH_WATER -> record.batchId() < 0 || record.batchOperationCount() != 0
                    ? "HIGH_WATER metadata is invalid"
                    : keyLength != 0 || valueLength != 0
                            ? "HIGH_WATER key and value lengths must be zero" : null;
            case BATCH_BEGIN, BATCH_COMMIT -> record.batchId() < 1 || record.batchOperationCount() < 1
                    ? operation + " metadata must be positive"
                    : keyLength != 0 || valueLength != 0
                            ? operation + " key and value lengths must be zero" : null;
            case BATCH_PUT -> record.batchId() < 1 || record.batchOperationCount() != 0
                    ? "BATCH_PUT metadata is invalid"
                    : keyLength == 0 ? "BATCH_PUT key must not be empty" : null;
            case BATCH_DELETE -> record.batchId() < 1 || record.batchOperationCount() != 0
                    ? "BATCH_DELETE metadata is invalid"
                    : keyLength == 0 ? "BATCH_DELETE key must not be empty"
                    : valueLength != 0 ? "BATCH_DELETE value length must be zero" : null;
        };
        if (error != null) {
            if (offset >= 0) {
                throw corruption(offset, error);
            }
            throw new IOException(error);
        }
    }

    private static void validateLegacyOperation(
            OperationType operation, int keyLength, int valueLength, long offset) throws IOException {
        String error = switch (operation) {
            case PUT -> keyLength == 0 ? "PUT key must not be empty" : null;
            case DELETE -> keyLength == 0 ? "DELETE key must not be empty"
                    : valueLength != 0 ? "DELETE value length must be zero" : null;
            case HIGH_WATER -> keyLength != 0 || valueLength != 0
                    ? "HIGH_WATER key and value lengths must be zero" : null;
            default -> "batch operation is invalid before Binary v3";
        };
        if (error != null) {
            throw corruption(offset, error);
        }
    }

    private static int readAndValidatePayloadLength(
            RandomAccessFile reader, long frameOffset, int minimum, int maximum) throws IOException {
        long remaining = reader.length() - frameOffset;
        if (remaining == 0 || remaining < Integer.BYTES) {
            return Integer.MIN_VALUE;
        }
        int payloadLength = reader.readInt();
        if (payloadLength < minimum) {
            throw corruption(frameOffset, "invalid payload length " + payloadLength);
        }
        if (payloadLength > maximum) {
            throw corruption(frameOffset, "payload length " + payloadLength + " exceeds maximum " + maximum);
        }
        return payloadLength;
    }

    private static void validateGenericLengths(
            long offset, int payloadLength, int keyLength, int valueLength, int fixedPayloadSize) throws IOException {
        if (keyLength < 0 || keyLength > MAXIMUM_KEY_SIZE) {
            throw corruption(offset, "invalid key length " + keyLength);
        }
        if (valueLength < 0 || valueLength > MAXIMUM_VALUE_SIZE) {
            throw corruption(offset, "invalid value length " + valueLength);
        }
        long expectedPayload = fixedPayloadSize + (long) keyLength + valueLength;
        if (expectedPayload != payloadLength) {
            throw corruption(offset, "payload length does not match key and value lengths");
        }
    }

    private static int calculateV3Checksum(
            int payloadLength,
            int operationCode,
            long id,
            long batchId,
            int batchOperationCount,
            int keyLength,
            int valueLength,
            byte[] key,
            byte[] value) {
        ByteBuffer fixed = ByteBuffer.allocate(Integer.BYTES + V3_MINIMUM_PAYLOAD_SIZE - Integer.BYTES)
                .order(ByteOrder.BIG_ENDIAN);
        fixed.putInt(payloadLength).put((byte) operationCode).putLong(id).putLong(batchId)
                .putInt(batchOperationCount).putInt(keyLength).putInt(valueLength);
        return calculateChecksum(fixed, key, value);
    }

    private static int calculateV4Checksum(
            int payloadLength,
            int operationCode,
            long id,
            long batchId,
            long commitSequence,
            int batchOperationCount,
            int keyLength,
            int valueLength,
            byte[] key,
            byte[] value) {
        ByteBuffer fixed = ByteBuffer.allocate(Integer.BYTES + MINIMUM_PAYLOAD_SIZE - Integer.BYTES)
                .order(ByteOrder.BIG_ENDIAN);
        fixed.putInt(payloadLength).put((byte) operationCode).putLong(id).putLong(batchId)
                .putLong(commitSequence).putInt(batchOperationCount).putInt(keyLength).putInt(valueLength);
        return calculateChecksum(fixed, key, value);
    }

    private static int calculateV2Checksum(
            int payloadLength,
            int operationCode,
            long id,
            int keyLength,
            int valueLength,
            byte[] key,
            byte[] value) {
        ByteBuffer fixed = ByteBuffer.allocate(Integer.BYTES + V1_MINIMUM_PAYLOAD_SIZE)
                .order(ByteOrder.BIG_ENDIAN);
        fixed.putInt(payloadLength).put((byte) operationCode).putLong(id)
                .putInt(keyLength).putInt(valueLength);
        return calculateChecksum(fixed, key, value);
    }

    private static int calculateChecksum(ByteBuffer fixed, byte[] key, byte[] value) {
        CRC32C checksum = new CRC32C();
        checksum.update(fixed.array(), 0, fixed.position());
        checksum.update(key, 0, key.length);
        checksum.update(value, 0, value.length);
        return (int) checksum.getValue();
    }

    private static void appendChecksum(ByteBuffer frame) {
        int checksumOffset = frame.position();
        CRC32C checksum = new CRC32C();
        checksum.update(frame.array(), 0, checksumOffset);
        frame.putInt((int) checksum.getValue());
    }

    private static void validateChecksum(long offset, long id, int stored, int calculated)
            throws CorruptDatabaseException {
        if (stored != calculated) {
            throw corruption(offset, "CRC32C mismatch for record ID " + id
                    + "; stored=" + Integer.toUnsignedLong(stored)
                    + ", calculated=" + Integer.toUnsignedLong(calculated));
        }
    }

    private static OperationType decodeOperation(int operationCode, long offset) throws IOException {
        try {
            return OperationType.fromDiskCode(operationCode);
        } catch (IllegalArgumentException exception) {
            throw corruption(offset, exception.getMessage());
        }
    }

    private static byte[] encodeUtf8(String value, String field) throws IOException {
        try {
            ByteBuffer encoded = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .encode(CharBuffer.wrap(value));
            byte[] bytes = new byte[encoded.remaining()];
            encoded.get(bytes);
            if (bytes.length > MAXIMUM_KEY_SIZE) {
                throw new IOException(field + " exceeds maximum UTF-8 size of " + MAXIMUM_KEY_SIZE + " bytes");
            }
            return bytes;
        } catch (CharacterCodingException exception) {
            throw new IOException(field + " is not valid UTF-8 text", exception);
        }
    }

    private static String decodeUtf8(byte[] bytes, long offset, String field) throws IOException {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException exception) {
            throw corruption(offset, field + " contains invalid UTF-8");
        }
    }

    private static CorruptDatabaseException corruption(long offset, String detail) {
        return new CorruptDatabaseException(offset, detail);
    }

    record FrameRead(Record record, long frameOffset, long nextOffset, boolean incomplete) {
        static FrameRead record(Record record, long frameOffset, long nextOffset) {
            return new FrameRead(record, frameOffset, nextOffset, false);
        }

        static FrameRead incomplete(long frameOffset) {
            return new FrameRead(null, frameOffset, frameOffset, true);
        }

        static FrameRead end(long frameOffset) {
            return new FrameRead(null, frameOffset, frameOffset, false);
        }

        boolean end() {
            return record == null && !incomplete;
        }
    }
}

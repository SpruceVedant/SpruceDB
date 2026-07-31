package io.sprucedb;

enum OperationType {
    PUT(1),
    DELETE(2),
    HIGH_WATER(3),
    BATCH_BEGIN(4),
    BATCH_PUT(5),
    BATCH_DELETE(6),
    BATCH_COMMIT(7);

    private final int diskCode;

    OperationType(int diskCode) {
        this.diskCode = diskCode;
    }

    public int diskCode() {
        return diskCode;
    }

    public static OperationType fromDiskCode(int diskCode) {
        return switch (diskCode) {
            case 1 -> PUT;
            case 2 -> DELETE;
            case 3 -> HIGH_WATER;
            case 4 -> BATCH_BEGIN;
            case 5 -> BATCH_PUT;
            case 6 -> BATCH_DELETE;
            case 7 -> BATCH_COMMIT;
            default -> throw new IllegalArgumentException("Unknown operation code: " + diskCode);
        };
    }
}

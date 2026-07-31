package io.sprucedb;

/** Controls when completed writes are forced to stable storage. */
public enum DurabilityMode {
    /** Return after writing to operating-system buffers. */
    OS_BUFFERED,
    /** Force completed operations to stable storage before returning. */
    SYNC
}

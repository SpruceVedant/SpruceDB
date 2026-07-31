package io.sprucedb;

import java.io.IOException;

/** Indicates a checksum or structural failure in a database frame. */
public final class CorruptDatabaseException extends IOException {
    private static final long serialVersionUID = 1L;

    /** Byte offset of the corrupt frame. */
    private final long frameOffset;

    /**
     * Creates a corruption error.
     *
     * @param frameOffset byte offset at which validation failed
     * @param detail validation failure description
     */
    public CorruptDatabaseException(long frameOffset, String detail) {
        super("Corrupt SpruceDB frame at byte " + frameOffset + ": " + detail);
        this.frameOffset = frameOffset;
    }

    /**
     * Returns the corrupt frame location.
     *
     * @return byte offset at which validation failed
     */
    public long frameOffset() {
        return frameOffset;
    }
}

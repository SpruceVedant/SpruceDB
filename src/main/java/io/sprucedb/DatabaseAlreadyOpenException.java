package io.sprucedb;

import java.io.IOException;
import java.nio.file.Path;

/** Thrown when another process or database instance owns the requested database path. */
public final class DatabaseAlreadyOpenException extends IOException {
    private static final long serialVersionUID = 1L;

    /**
     * Creates an ownership error for the requested database.
     *
     * @param databasePath requested database path
     * @param lockPath ownership lock path
     */
    public DatabaseAlreadyOpenException(Path databasePath, Path lockPath) {
        super("SpruceDB database is already open: " + databasePath
                + System.lineSeparator() + "Ownership lock: " + lockPath);
    }
}

# SpruceDB

SpruceDB is an embedded, persistent key-value database written in Java. It uses an append-only binary log, CRC32C checksums, tombstone deletes, an in-memory version index, atomic write batches, read snapshots, and online compaction.

The project is currently a **0.1.0 developer preview**. It is suitable for local evaluation and integration testing, but the file format and API are not yet covered by compatibility guarantees.

## Project website

The static landing page lives in [`docs/`](docs/) and is ready for GitHub Pages. Preview it locally with:

```sh
python3 -m http.server 8765 --directory docs
```

Then open `http://127.0.0.1:8765/`.

Detailed installation, API, durability, recovery, and storage-format guidance is available in [`docs/details.html`](docs/details.html).

## Requirements

- JDK 17 or newer
- Maven 3.9 or newer
- No runtime dependencies

## Build

```sh
mvn verify
```

This creates the runnable binary, sources, and Javadocs under `target/`:

- `sprucedb-0.1.0.jar`
- `sprucedb-0.1.0-sources.jar`
- `sprucedb-0.1.0-javadoc.jar`

Install the developer preview into your local Maven repository with `mvn install`, then use:

```xml
<dependency>
    <groupId>io.sprucedb</groupId>
    <artifactId>sprucedb</artifactId>
    <version>0.1.0</version>
</dependency>
```

The coordinates are local until a public Maven repository release is configured.

## Command-line usage

The CLI stores data in `spruce.db` in the current directory.

```sh
java -jar target/sprucedb-0.1.0.jar put name Vedant
java -jar target/sprucedb-0.1.0.jar get name
java -jar target/sprucedb-0.1.0.jar delete name
java -jar target/sprucedb-0.1.0.jar compact
java -jar target/sprucedb-0.1.0.jar info
java -jar target/sprucedb-0.1.0.jar verify
```

Use `--database <path>` before the command to select another file. Each command opens the database, obtains its ownership lock, performs one operation, and closes it. PUT and DELETE print their allocated record IDs.

## Embedded Java API

```java
import io.sprucedb.DatabaseConfig;
import io.sprucedb.DurabilityMode;
import io.sprucedb.ReadSnapshot;
import io.sprucedb.SpruceDatabase;
import io.sprucedb.WriteBatch;
import java.nio.file.Path;

DatabaseConfig config = DatabaseConfig.builder()
        .path(Path.of("data", "spruce.db"))
        .durabilityMode(DurabilityMode.SYNC)
        .build();

try (SpruceDatabase database = SpruceDatabase.open(config)) {
    database.putUtf8("name", "Vedant");
    String name = database.getUtf8("name").orElse("missing");

    WriteBatch batch = database.createWriteBatch()
            .put("language", "Java".getBytes(java.nio.charset.StandardCharsets.UTF_8))
            .delete("name");
    database.commit(batch);

    try (ReadSnapshot snapshot = database.createSnapshot()) {
        snapshot.get("language");
    }

    database.compact();
}
```

`SYNC` is the default durability mode and forces completed writes to stable storage before returning. `OS_BUFFERED` is faster but relies on the operating system to flush writes.

Only one `SpruceDatabase` instance may own a database path at a time. A sibling `spruce.db.lock` file coordinates ownership across JVMs.

## Offline maintenance

Maintenance commands acquire the same exclusive path lock as the embedded API. Close every database instance before running them.

```sh
# Read-only full scan. Validates the header, frames, IDs, batches, and CRC32C.
java -jar target/sprucedb-0.1.0.jar --database data/spruce.db verify

# Remove only an incomplete final frame. Preserves the original as *.tail-repair.bak.
java -jar target/sprucedb-0.1.0.jar --database data/spruce.db repair --truncate-tail

# Create a new backup and validate every copied frame before reporting success.
java -jar target/sprucedb-0.1.0.jar --database data/spruce.db backup backups/spruce.db

# Validate a backup, preserve the replaced database, then restore it.
java -jar target/sprucedb-0.1.0.jar --database data/spruce.db restore backups/spruce.db
```

`verify` never changes database bytes and reports incomplete trailing bytes separately from internal corruption. Tail repair refuses checksum or structural corruption. Backup destinations must not already exist. Restore preserves an existing target as `spruce.db.restore-backup` and refuses to overwrite an earlier restore backup.

Applications can call the same operations through `DatabaseMaintenance.verify`, `repairIncompleteTail`, `backup`, and `restore`.

## Test

```sh
mvn test
```

The integration suite covers duplicate keys, tombstones, restart recovery, snapshots, multi-key atomic batches, compaction across batch commit groups, high-water restoration, exclusive ownership, corruption detection, byte-level tail truncation, repair, backup, and restore.

## Current storage format

- File header: `SPRUCE01`, format version 4
- Per-frame CRC32C checksum
- Increasing record IDs, batch IDs, and commit sequences
- PUT appends a value record
- DELETE appends a tombstone
- Atomic batches use begin, mutation, and commit frames
- Incomplete batch tails are not published during recovery
- Compaction preserves versions required by the oldest active snapshot

## License

SpruceDB is licensed under the Apache License 2.0. See `LICENSE`.

## Before a stable release

SpruceDB still needs a documented compatibility policy, expanded fuzz and fault-injection coverage, publication to a Maven repository, and the planned WAL/memtable/SSTable architecture. Do not treat the current v4 format as permanent.

# Contributing to SpruceDB

SpruceDB is a storage engine, so correctness and recoverability take priority over API breadth or benchmark results.

## Development setup

Use JDK 17 or newer and Maven 3.9 or newer.

```sh
mvn verify
```

Every change must compile with all configured `javac` warnings treated as errors, pass the integration suite, and produce warning-free Javadocs.

## Storage changes

- Preserve append-only PUT and DELETE behavior.
- Never reuse record, batch, or commit-sequence identifiers.
- Keep incomplete batches invisible during recovery.
- Validate generated files before replacing the active database.
- Add a restart or fault-injection test for changes to writes, recovery, migration, or compaction.
- Do not introduce runtime dependencies without a concrete storage requirement.

## Pull requests

Keep changes focused. Explain the storage invariant being changed, the failure mode, and the command used for verification. Format or architectural rewrites should be submitted separately from storage behavior changes.

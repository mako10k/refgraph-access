# LocalNamespaceRepository recovery runbook

This runbook defines the recovery preconditions for the Proposed Linux single-host backend. It does
not authorize production use, recovery against a live repository, root mutation, purge, or GC.

## Fixed inputs

Record these before any operation:

- exact repository path and `coreRepositoryId`;
- exact `AccessDatabaseIdentity` including database epoch;
- exact persisted `LocalNamespaceRepositoryLimits`;
- quarantine action/reference covering the core/access pair;
- core integrity-check result and access/publication reconciliation plan;
- for restore, the verified backup-state SHA-256 and read-back external `EpochLedgerEntry`.

Do not manually delete `writer.lock` or `mutation.marker`. An elapsed deadline or old timestamp is
not proof that a writer is dead.

## Ordinary closed snapshot

1. Stop admission and close the coordinator and repository.
2. Call `inspectClosedSnapshot` with the expected identity and limits. It takes the exclusive writer
   lock while reading, rejects a recovery marker, validates canonical state, and returns the exact
   generation and state SHA-256.
3. Back up the exact state plus its inspection record using the deployment's separately accepted
   encrypted/authenticated backup, retention, and key-recovery procedure.
4. Read back and verify the stored artifact. This package does not copy, encrypt, retain, or schedule
   backups.

## Mutation or writer-lock recovery

1. Quarantine the exact core/access pair and prove that no coordinator admission path is active.
2. Run core integrity checks and prepare access/publication reconciliation. Record both references.
3. Call `inspectRecovery` with exact identity and limits.
4. Interpret writer state conservatively:

   - `active`: recovery is forbidden;
   - `unknown`: recovery is forbidden until liveness becomes provable;
   - `stale`: only the exact inspected token may be cleared;
   - `absent`: no writer-lock removal is needed.

   A mutation marker identifies a possibly committed operation. Its exact operation ID is required;
   recovery never declares that operation rolled back.

5. Call `recover` once with the inspected lock token and/or marker operation ID plus quarantine,
   core-integrity, and reconciliation references.
6. Re-inspect a closed snapshot. Reconcile the observed generation and namespace/outbox state before
   reopening ordinary mutation admission.

## Disaster restore and epoch rebind

1. Restore a verified state file into an isolated, quarantined repository path. Do not start an
   ordinary coordinator.
2. Verify the external append-only EpochLedger and allocate/read back a fresh entry for the same
   core/access pair. Its sequence must be greater and its 128-bit nonce must differ from the restored
   database epoch.
3. Run `inspectClosedSnapshot` against the restored old identity/limits and compare its SHA-256 with
   the verified backup record.
4. Call `rebindRestoredEpoch` with that exact SHA-256, the fresh identity, the matching read-back
   `EpochLedgerEntry`, and backup/quarantine/integrity/reconciliation references.
5. Inspect another closed snapshot using the fresh identity. Preserve both before/after SHA-256
   values and the restore receipt.
6. Reconcile manifests/publication state and take a new verified backup before reopening admission.

The numeric fencing counter may restart in the new epoch; `FencingToken` includes the database epoch,
so every pre-restore token remains invalid.

## Operating-limit response

- Namespace, outbox, state-byte, and lease-duration overflow rejects before replacement and leaves
  canonical state unchanged.
- A mutation-duration overrun does not interrupt I/O. The state may already be committed; the
  durable marker fences reopen until the mutation-recovery procedure completes.
- The state file has a 64 MiB absolute read ceiling in addition to the lower required persisted
  `maxStateBytes`.
- Outbox entries are not pruned. Plan a reviewed migration before any configured count/byte limit is
  reached; limit exhaustion grants no deletion or compaction authority.

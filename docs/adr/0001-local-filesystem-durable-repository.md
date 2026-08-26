# ADR-0001: Use a Linux local-filesystem repository as the initial durability backend

- Status: Proposed
- Date: 2026-08-26
- Decision Owner: refgraph-access maintainer
- Related Claims: C-ACCESS-DUR-001 through C-ACCESS-DUR-007
- Related Evidence: E-ACCESS-DUR-001 through E-ACCESS-DUR-008
- Related Reviews: none
- Supersedes: None
- Superseded by: None

## Context

The `refgraph` portfolio storage ownership ADR-0003 requires namespace revision CAS, an atomic
retention outbox, access-database identity, an external epoch ledger, coordinator lease/fencing,
deterministic second-writer rejection, and fail-closed durability boundaries. It deliberately does
not select SQLite, PostgreSQL, a local state file, or a deployment topology.

`refgraph-access` previously had only `MemoryNamespaceRepository` and unconditional replacement.
The active integration slice needs executable reopen and failure-boundary evidence without
claiming that product storage, backup, restore, purge, root mutation, or GC is authorized.

Evidence:

- E-ACCESS-DUR-001: The accepted portfolio ADR defines the semantics above and explicitly leaves
  the backend unspecified.
- E-ACCESS-DUR-002: `src/types.ts` defines revision CAS, atomic-outbox, durable lease/fencing, exact
  core/access identity, and recovery-only `EpochLedger` ports.
- E-ACCESS-DUR-003: `src/local-repository.ts` implements the proposed Linux adapter with explicit
  create/open, exclusive writer locking, atomic replacement, canonical reopen validation, and
  fail-closed handling of ambiguous post-rename failure.
- E-ACCESS-DUR-004: `test/local-repository.test.ts` covers second-writer rejection, one CAS winner,
  state/outbox atomicity, exact reopen, composition and epoch mismatch, lease expiry, monotonic
  fencing, stale-token rejection, and pre/post-rename failures.
- E-ACCESS-DUR-005: On 2026-08-26 the decision owner selected `LocalNamespaceRepository` as the
  initial single-host backend candidate and explicitly required this ADR and the implementation task
  to remain open until finite operating limits and recovery conditions are implemented and verified.
- E-ACCESS-DUR-006: `src/local-repository.ts` requires and persists byte, namespace, outbox,
  mutation-duration, and lease-duration limits; open requires exact identity and limit readback.
- E-ACCESS-DUR-007: The adapter uses a durable mutation marker, boot-ID/process-start writer
  liveness, evidence-bound offline recovery, closed-snapshot hashing, and external-EpochLedger-bound
  restore epoch rebinding.
- E-ACCESS-DUR-008: `test/local-repository.test.ts` contains limit exhaustion, timeout fencing,
  active/stale lock, recovery marker, closed snapshot, restore hash, epoch rebinding, and old-epoch
  fencing tests. `npm run check` passed on 2026-08-26 with all 19 tests, build, and installed-package
  smoke. Exact-commit readback is recorded in the external portfolio orchestration repository to
  avoid a self-referential commit identifier in this ADR.

Claims:

- C-ACCESS-DUR-001: One canonical replacement containing namespace state and outbox history makes
  partial state/outbox commit unrepresentable in this adapter. References: E-ACCESS-DUR-002,
  E-ACCESS-DUR-003, E-ACCESS-DUR-004.
- C-ACCESS-DUR-002: Exclusive writer creation plus durable lease-token checks deterministically
  rejects a second local writer and stale mutation attempts. References: E-ACCESS-DUR-003,
  E-ACCESS-DUR-004.
- C-ACCESS-DUR-003: Binding the persisted identity and lease to one core repository prevents an
  access database from silently moving between core compositions; epoch allocation remains outside
  the restored database. References: E-ACCESS-DUR-001, E-ACCESS-DUR-002, E-ACCESS-DUR-004.
- C-ACCESS-DUR-004: Passing tests can establish the candidate's implemented behavior, but cannot
  accept this physical backend or its unchosen operational limits. References: E-ACCESS-DUR-001.
- C-ACCESS-DUR-005: Required persisted limits prevent a deployment from silently running this O(N)
  adapter with an unbounded state, namespace/outbox count, lease, or mutation duration. References:
  E-ACCESS-DUR-005, E-ACCESS-DUR-006, E-ACCESS-DUR-008.
- C-ACCESS-DUR-006: An active or unprovable writer is never unlocked; a provably stale lock or
  durable mutation marker is cleared only by exact offline recovery evidence and readback.
  References: E-ACCESS-DUR-001, E-ACCESS-DUR-007, E-ACCESS-DUR-008.
- C-ACCESS-DUR-007: Restore cannot silently reuse a pre-disaster fencing domain because the backup
  bytes, composition, fresh epoch, and external ledger entry must match, and fencing tokens include
  the database epoch. References: E-ACCESS-DUR-001, E-ACCESS-DUR-007, E-ACCESS-DUR-008.

## Decision

Propose `LocalNamespaceRepository` as the initial bounded, single-host durable adapter:

1. It supports Linux local filesystems only and holds an `O_EXCL` writer lock for the open
   repository lifetime. It never auto-breaks a lock.
2. It persists canonical namespace records, monotonic revisions, the complete outbox, database
   identity/epoch, last fencing token, and current lease in one versioned state file.
3. A mutation must match the current, unexpired fencing token. Lease acquisition is bound to the
   persisted `coreRepositoryId` and increments the token monotonically.
4. A mutation publishes a fully written and fsynced temporary file with atomic rename and directory
   fsync. Failure before rename leaves the prior state usable. Failure after rename is ambiguous and
   fences the open instance; only close and verified reopen are allowed.
5. The adapter receives an epoch already allocated by a separately protected recovery-only
   `EpochLedger`; it neither generates nor advances epochs.
6. The candidate does not implement bindings, receipts, tombstones, retention manifests,
   publication, purge, root mutation, or GC.
7. Repository creation requires finite `maxStateBytes`, `maxNamespaces`, `maxOutboxRecords`,
   `maxMutationDurationMs`, and `maxLeaseDurationMs`. They are persisted and must match on every
   open. `maxStateBytes` also has a non-configurable 64 MiB absolute read ceiling.
8. Count, byte, and lease-duration overflow rejects before state replacement. A mutation-duration
   overrun does not interrupt the write or claim rollback: it leaves a durable recovery marker,
   returns `RECOVERY_REQUIRED`, and fences the open instance.
9. Offline recovery validates canonical state, exact identity/limits, mutation operation ID, and
   writer liveness using Linux boot ID plus process start ticks. `active` and `unknown` locks are
   never cleared. Recovery requires quarantine, core-integrity, and reconciliation evidence
   references. Restore epoch rebinding additionally requires the exact closed-snapshot SHA-256 and
   a matching read-back `EpochLedgerEntry` for a higher fresh epoch.

This remains Proposed until the maintainer accepts the physical backend and its bounded operating
envelope. No milestone, release, deployment, repository creation, or production activation follows
from this proposal alone.

## Alternatives

- SQLite with WAL and transactional rows: likely improves mutation complexity and recovery tooling,
  but adds a native/runtime dependency and still needs an accepted durability/backup profile.
- PostgreSQL: provides mature transactions and leases for multi-process deployments, but chooses a
  service topology and operational dependency not yet required or accepted.
- Ports only with no adapter: preserves neutrality but cannot produce the required reopen and
  failure-boundary evidence.
- Treat multiple local writers as undefined: rejected by the accepted storage ownership contract.

## Consequences

Good:

- The required CAS, atomic outbox, identity, lease, and fencing contracts are executable without an
  external database dependency.
- Canonical-byte validation and explicit failure injection make reopen/corruption boundaries
  testable.
- The access/core composition is persisted rather than supplied only by process configuration.

Bad / Risk:

- Each mutation rewrites the entire state and outbox, so time, memory, and storage cost remain O(N).
- The implementation requires finite values but does not select one deployment's values; capacity
  measurement and owner acceptance are still required for each operating envelope.
- Outbox exhaustion is fail-closed. There is no compaction/pruning contract; migration to a newly
  accepted backend is required before the configured limit is reached.
- Backup encryption/authentication, schedule, retention, RPO/RTO, external EpochLedger storage, and
  restore drills remain deployment responsibilities and have not been accepted.
- A crashed process leaves a lock requiring offline quarantine and integrity verification.
- The adapter exposes no concurrent read-only open mode.

Neutral:

- The external `EpochLedger` is a port only; composition and protected storage are future work.
- The schema is an initial candidate and has no migration compatibility promise while this ADR is
  Proposed.

## Implementation Notes

- `NamespaceRepository` now exposes `create` and `compareAndSwap`; unconditional `put` is removed.
- `NamespaceAccess` increments revisions exactly once and attaches the coordinator fencing token.
- `MemoryNamespaceRepository` remains the fast reference adapter and implements the same CAS/outbox
  contract without durable lease requirements.
- `FencingToken` contains the database epoch and numeric token; restore rebind starts a distinct
  epoch domain so a pre-restore token is rejected even if its number is reused.
- `docs/runbooks/local-repository-recovery.md` is the normative operator sequence. The API does not
  itself prove external quarantine, core fsck, reconciliation, backup protection, or ledger access;
  it requires their exact references and keeps those controls outside ordinary service roles.
- Required candidate verification is `npm run check` plus the failure tests in
  `test/local-repository.test.ts`.
- Before acceptance, review the exact implementation candidate and select/measure one deployment's
  finite values; otherwise replace this adapter with an accepted transactional backend.

## Review

- Specialist review: the bounded recovery revision passed formatting, lint, typecheck, all 19
  tests, build, and installed-package smoke on 2026-08-26. Exact-commit readback is maintained by
  the portfolio orchestration record.
- Non-specialist review: the owner selected this as the initial single-host candidate, not as an
  Accepted backend. Exact bounded-contract review remains pending.
- Root-chain review: implementation is linked to the accepted portfolio storage contract, while
  backend acceptance and downstream lifecycle/facade/GC authority remain separate.

## Actions

- A-ACCESS-DUR-001 [executed]: Implemented and tested the candidate CAS/outbox/identity/lease
  boundary. References: C-ACCESS-DUR-001, C-ACCESS-DUR-002, C-ACCESS-DUR-003.
- A-ACCESS-DUR-002 [executed owner selection]: Selected this Linux state-file adapter as the initial
  single-host backend candidate while retaining Proposed/incomplete status. References:
  C-ACCESS-DUR-004, E-ACCESS-DUR-005.
- A-ACCESS-DUR-003 [executed implementation candidate]: Added required persisted limits, durable
  timeout markers, exact offline stale-lock recovery, closed snapshot hashing, epoch-scoped fencing,
  and external-ledger restore rebinding. References: C-ACCESS-DUR-005, C-ACCESS-DUR-006,
  C-ACCESS-DUR-007.
- A-ACCESS-DUR-004 [verification and external binding executed; owner review pending]: Full
  repository checks passed and the orchestration record binds the candidate commit; review whether
  the bounded contract may become Accepted.
  References: C-ACCESS-DUR-004, C-ACCESS-DUR-005, C-ACCESS-DUR-006, C-ACCESS-DUR-007.

## Follow-ups

- Complete the owner-review portion of A-ACCESS-DUR-004 without changing this ADR from Proposed
  automatically.
- Keep the integration task active or suspended, not complete, until the backend decision and exact
  acceptance evidence are recorded.
- Do not start receipt/facade/lifecycle work, production repository creation, root mutation, purge,
  GC, release, or deployment from this Proposed ADR.

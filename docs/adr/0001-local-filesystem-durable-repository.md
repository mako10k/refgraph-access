# ADR-0001: Use a Linux local-filesystem repository as the initial durability backend

- Status: Proposed
- Date: 2026-08-26
- Decision Owner: refgraph-access maintainer
- Related Claims: C-ACCESS-DUR-001 through C-ACCESS-DUR-004
- Related Evidence: E-ACCESS-DUR-001 through E-ACCESS-DUR-004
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

- Each mutation rewrites the entire state and outbox, so time, memory, and storage cost are O(N).
- No accepted maximum state size, mutation duration, compaction policy, backup schedule, RPO/RTO,
  or restore drill exists yet.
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
- Required candidate verification is `npm run check` plus the failure tests in
  `test/local-repository.test.ts`.
- Before acceptance, choose finite state-size and mutation-duration limits or replace this adapter
  with an accepted transactional backend.

## Review

- Specialist review: `npm run check` passed on 2026-08-26 with formatting, lint, typecheck, 14
  tests, build, and installed-package smoke.
- Non-specialist review: pending maintainer decision on the backend and operating envelope.
- Root-chain review: implementation is linked to the accepted portfolio storage contract, while
  backend acceptance and downstream lifecycle/facade/GC authority remain separate.

## Actions

- A-ACCESS-DUR-001 [executed]: Implemented and tested the candidate CAS/outbox/identity/lease
  boundary. References: C-ACCESS-DUR-001, C-ACCESS-DUR-002, C-ACCESS-DUR-003.
- A-ACCESS-DUR-002 [pending owner decision]: Accept this Linux state-file adapter as the initial
  bounded backend, or select SQLite/PostgreSQL before declaring access durability ready. Reference:
  C-ACCESS-DUR-004.
- A-ACCESS-DUR-003 [pending]: Define and test finite size/duration, backup, and restore constraints
  for the accepted backend. Reference: C-ACCESS-DUR-004.

## Follow-ups

- Obtain the maintainer decision recorded in A-ACCESS-DUR-002.
- Keep the integration task active or suspended, not complete, until the backend decision and exact
  acceptance evidence are recorded.
- Do not start receipt/facade/lifecycle work, production repository creation, root mutation, purge,
  GC, release, or deployment from this Proposed ADR.

# refgraph-access

`refgraph-access` is the principal-aware namespace and authorization layer above
`refgraph-semantic`. It implements stable namespace identity, caller-relative user roots, shared
project roots, hierarchical aliases, permission inheritance, restricted child policies, and
explicit ephemeral lifecycle operations.

This package follows the access-layer portion of
[`llmthink#26`](https://github.com/mako10k/llmthink/issues/26). It deliberately excludes OAuth token
validation, HTTP/MCP adapters, DSLQL evaluation, search indexes, and physical purge workers. Those
belong to application/server layers.

```ts
import { MemoryNamespaceRepository, NamespaceAccess, principalId } from '@mako10k/refgraph-access'

const access = new NamespaceAccess(new MemoryNamespaceRepository())
const caller = principalId('oauth-subject')
const root = await access.provisionUserRoot(caller)
const scratch = await access.createNamespace(caller, root.id, {
  slug: 'scratch',
  lifecycle: { kind: 'ephemeral' },
})

await access.resolve(caller, 'user:/scratch', 'write')
await access.promote(caller, scratch.id)
```

## Durable repository candidate

`LocalNamespaceRepository` is a Linux local-filesystem candidate for the first bounded,
single-host deployment. It explicitly creates or opens a repository, binds the access database to
one core repository and externally allocated database epoch, rejects a second writer, and requires
the current coordinator fencing token for every mutation. Namespace CAS and its outbox record are
published by one atomic state-file replacement.

The adapter is not an epoch allocator. A recovery-only `EpochLedger` implementation outside the
access-database restore set must allocate and verify the supplied identity. No production use,
backup policy, restore procedure, or backend selection is accepted by the presence of this
candidate; see repository ADR-0001, `docs/adr/0001-local-filesystem-durable-repository.md`.

Creation requires finite state-byte, namespace, outbox, mutation-duration, and lease-duration
limits. They are persisted and exact-limit readback is required on open. Timeout or ambiguous
post-rename results leave a durable recovery marker; active or unprovable writer locks are never
removed. The offline snapshot, stale-lock, and external-ledger epoch-rebind sequence is documented
in `docs/runbooks/local-repository-recovery.md`.

## Security invariants

- `user:/...` is resolved relative to the authenticated principal supplied by the host.
- Namespace aliases are display/input names; `NamespaceID` remains stable across rename.
- Authorization is evaluated by stable ID after alias lookup.
- Denied and expired aliases return the same `NAMESPACE_NOT_FOUND` result as absent aliases.
- Child grants cannot exceed the same principal's permissions on the parent.
- Reads do not extend TTL. Renewal and promotion are explicit writes.
- The in-memory repository is a test/reference adapter, not a durable authorization store.
- The durable candidate rejects unleased, expired, foreign-composition, and stale-token writes.
- Fencing tokens include the database epoch, so disaster restore cannot reuse an old token domain.
- An uncertain post-rename durability result fences the open repository until it is closed and
  recovered from canonical state using exact external evidence.

## Next boundaries

- verify and explicitly accept or replace the bounded durable candidate; select measured deployment
  limits and an external backup/EpochLedger operating policy
- Principal-bound object staging receipts and authorized semantic query facade
- expiry scan/tombstone/idempotent purge port
- server-owned OAuth, project membership, audit logging, budgets, HTTP, and MCP integration

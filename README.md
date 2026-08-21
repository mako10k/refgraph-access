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

## Security invariants

- `user:/...` is resolved relative to the authenticated principal supplied by the host.
- Namespace aliases are display/input names; `NamespaceID` remains stable across rename.
- Authorization is evaluated by stable ID after alias lookup.
- Denied and expired aliases return the same `NAMESPACE_NOT_FOUND` result as absent aliases.
- Child grants cannot exceed the same principal's permissions on the parent.
- Reads do not extend TTL. Renewal and promotion are explicit writes.
- The in-memory repository is a test/reference adapter, not a durable authorization store.

## Next boundaries

- durable transactional repository and compare-and-swap mutation contract
- Principal-bound object staging receipts and authorized semantic query facade
- expiry scan/tombstone/idempotent purge port
- server-owned OAuth, project membership, audit logging, budgets, HTTP, and MCP integration

# Contributor guardrails

- Keep authentication and transport outside this package; callers provide an already resolved
  `PrincipalID`.
- Authorize stable `NamespaceID` values, never path strings.
- Return the same not-found diagnostic for absent, denied, and expired namespace lookups.
- Child policy may narrow parent authority but must never expand it.
- Reads must not renew TTL. Renew, promote, and purge remain explicit operations.
- Keep OAuth tokens, request metadata, DSL documents, and semantic object content out of grants.
- Do not infer object-introduction authority from block existence. Add Principal-bound staging
  receipts before exposing `ObjectsIntroducedByPrincipal`.
- Keep access roots separate from `refgraph-core` GC roots until safe root reconstruction is
  designed and accepted.
- Material architecture changes require explicit maintainer acceptance.

declare const principalIdBrand: unique symbol
declare const namespaceIdBrand: unique symbol
declare const fencingTokenBrand: unique symbol

export type PrincipalID = string & { readonly [principalIdBrand]: true }
export type NamespaceID = string & { readonly [namespaceIdBrand]: true }
export type FencingToken = number & { readonly [fencingTokenBrand]: true }

export const PERMISSIONS = ['read', 'write', 'query', 'manage_namespace', 'manage_members'] as const
export type Permission = (typeof PERMISSIONS)[number]

export interface Grant {
  readonly principal: PrincipalID
  readonly permissions: readonly Permission[]
}

export type NamespaceLifecycle =
  { readonly kind: 'persistent' } | { readonly kind: 'ephemeral'; readonly expiresAt: string }

export interface NamespaceRecord {
  readonly id: NamespaceID
  readonly revision: number
  readonly parentId: NamespaceID | null
  readonly rootKind: 'user' | 'project'
  readonly rootId: string
  readonly slug: string
  readonly accessPolicy: 'inherit' | 'restricted'
  readonly lifecycle: NamespaceLifecycle
  readonly grants: readonly Grant[]
}

export type NamespaceMutationKind =
  'namespace_created' | 'namespace_renamed' | 'namespace_renewed' | 'namespace_promoted'

export interface NamespaceMutationContext {
  readonly kind: NamespaceMutationKind
  readonly fencingToken?: FencingToken
}

export interface NamespaceOutboxRecord {
  readonly id: string
  readonly generation: number
  readonly namespaceId: NamespaceID
  readonly previousRevision: number | null
  readonly revision: number
  readonly kind: NamespaceMutationKind
  readonly record: NamespaceRecord
}

export interface NamespaceRepository {
  get(id: NamespaceID): Promise<NamespaceRecord | undefined>
  list(): Promise<readonly NamespaceRecord[]>
  create(record: NamespaceRecord, context: NamespaceMutationContext): Promise<void>
  compareAndSwap(
    expectedRevision: number,
    record: NamespaceRecord,
    context: NamespaceMutationContext,
  ): Promise<void>
  readOutbox(afterGeneration?: number): Promise<readonly NamespaceOutboxRecord[]>
}

export interface DatabaseEpoch {
  readonly sequence: number
  readonly nonce: string
}

export interface AccessDatabaseIdentity {
  readonly coreRepositoryId: string
  readonly databaseId: string
  readonly epoch: DatabaseEpoch
}

export interface EpochLedgerEntry {
  readonly coreRepositoryId: string
  readonly accessDatabaseId: string
  readonly epoch: DatabaseEpoch
  readonly priorEntryHash: string | null
  readonly entryHash: string
  readonly actionId: string
}

export interface EpochLedgerAppend {
  readonly coreRepositoryId: string
  readonly accessDatabaseId: string
  readonly epoch: DatabaseEpoch
  readonly actionId: string
}

/**
 * Recovery-only port. Implementations live outside the access database restore set and must
 * provide their own canonical encoding, hash verification, authorization, backup, and readback.
 */
export interface EpochLedger {
  readChain(
    coreRepositoryId: string,
    accessDatabaseId: string,
  ): Promise<readonly EpochLedgerEntry[]>
  compareAndAppend(
    expectedLatestEntryHash: string | null,
    entry: EpochLedgerAppend,
  ): Promise<EpochLedgerEntry>
}

export interface CoordinatorLease {
  readonly coreRepositoryId: string
  readonly holderId: string
  readonly fencingToken: FencingToken
  readonly expiresAt: string
}

export interface CoordinatorLeaseRequest {
  readonly coreRepositoryId: string
  readonly holderId: string
  readonly expiresAt: string
}

export interface DurableNamespaceRepository extends NamespaceRepository {
  readonly identity: AccessDatabaseIdentity
  acquireCoordinatorLease(request: CoordinatorLeaseRequest): Promise<CoordinatorLease>
  renewCoordinatorLease(
    fencingToken: FencingToken,
    holderId: string,
    expiresAt: string,
  ): Promise<CoordinatorLease>
  releaseCoordinatorLease(fencingToken: FencingToken, holderId: string): Promise<void>
  close(): Promise<void>
}

export interface NamespaceView {
  readonly id: NamespaceID
  readonly alias: string
  readonly lifecycle: NamespaceLifecycle
  readonly permissions: readonly Permission[]
}

export interface AccessOptions {
  readonly now?: () => Date
  readonly createId?: () => NamespaceID
  readonly defaultTtlMs?: number
  readonly maximumTtlMs?: number
  readonly fencingToken?: FencingToken
}

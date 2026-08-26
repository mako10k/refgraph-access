export { AccessError } from './errors.js'
export type { AccessErrorCode } from './errors.js'
export {
  LOCAL_NAMESPACE_ABSOLUTE_MAX_STATE_BYTES,
  LocalNamespaceRepository,
} from './local-repository.js'
export type {
  LocalNamespaceRepositoryCreateOptions,
  LocalNamespaceRepositoryLimits,
  LocalNamespaceRepositoryOpenOptions,
  LocalRepositoryRecoveryInspection,
  LocalRepositoryRecoveryReceipt,
  LocalRepositoryRecoveryRequest,
  LocalRepositoryRestoreReceipt,
  LocalRepositoryRestoreRequest,
  LocalRepositorySnapshotInspection,
  LocalWriterLockState,
} from './local-repository.js'
export { MemoryNamespaceRepository } from './memory-repository.js'
export { namespaceId, NamespaceAccess, principalId } from './namespace-access.js'
export { PERMISSIONS } from './types.js'
export type {
  AccessOptions,
  AccessDatabaseIdentity,
  CoordinatorLease,
  CoordinatorLeaseRequest,
  DatabaseEpoch,
  DurableNamespaceRepository,
  EpochLedger,
  EpochLedgerAppend,
  EpochLedgerEntry,
  FencingToken,
  Grant,
  NamespaceID,
  NamespaceLifecycle,
  NamespaceMutationContext,
  NamespaceMutationKind,
  NamespaceOutboxRecord,
  NamespaceRecord,
  NamespaceRepository,
  NamespaceView,
  Permission,
  PrincipalID,
} from './types.js'

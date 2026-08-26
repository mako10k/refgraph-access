import { createHash, randomUUID } from 'node:crypto'
import { constants, type Stats } from 'node:fs'
import { lstat, mkdir, open, readFile, rename, unlink, type FileHandle } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { performance } from 'node:perf_hooks'

import { AccessError } from './errors.js'
import { assertCreate, assertReplacement } from './memory-repository.js'
import {
  PERMISSIONS,
  type AccessDatabaseIdentity,
  type CoordinatorLease,
  type CoordinatorLeaseRequest,
  type DurableNamespaceRepository,
  type EpochLedgerEntry,
  type FencingToken,
  type Grant,
  type NamespaceID,
  type NamespaceLifecycle,
  type NamespaceMutationContext,
  type NamespaceMutationKind,
  type NamespaceOutboxRecord,
  type NamespaceRecord,
  type Permission,
  type PrincipalID,
} from './types.js'

const STATE_SCHEMA = 'refgraph-access/local-namespace-state/v1'
const LOCK_SCHEMA = 'refgraph-access/local-writer-lock/v1'
const STATE_FILENAME = 'state.json'
const LOCK_FILENAME = 'writer.lock'
const MUTATION_MARKER_FILENAME = 'mutation.marker'
const DIRECTORY_MODE = 0o700
const FILE_MODE = 0o600
export const LOCAL_NAMESPACE_ABSOLUTE_MAX_STATE_BYTES = 64 * 1024 * 1024
const NONCE = /^[0-9a-f]{32}$/u
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u
const PROCESS_TICKS = /^[0-9]+$/u
const SHA256 = /^sha256:[0-9a-f]{64}$/u
const MUTATION_KINDS: ReadonlySet<string> = new Set([
  'namespace_created',
  'namespace_renamed',
  'namespace_renewed',
  'namespace_promoted',
])

interface PersistedLease {
  readonly coreRepositoryId: string
  readonly holderId: string
  readonly fencingToken: number
  readonly issuedAt: string
  readonly expiresAt: string
}

interface PersistedState {
  readonly schema: typeof STATE_SCHEMA
  readonly identity: AccessDatabaseIdentity
  readonly limits: LocalNamespaceRepositoryLimits
  readonly generation: number
  readonly lastFencingToken: number
  readonly lease: PersistedLease | null
  readonly records: readonly NamespaceRecord[]
  readonly outbox: readonly NamespaceOutboxRecord[]
}

interface WriterLockRecord {
  readonly schema: typeof LOCK_SCHEMA
  readonly token: string
  readonly pid: number
  readonly bootId: string
  readonly processStartTicks: string
}

interface HeldWriterLock {
  readonly record: WriterLockRecord
  readonly handle: FileHandle
  readonly metadata: Stats
}

interface MutationMarkerRecord {
  readonly schema: 'refgraph-access/local-mutation-marker/v1'
  readonly operationId: string
  readonly nextGeneration: number
}

const MUTATION_MARKER_SCHEMA = 'refgraph-access/local-mutation-marker/v1'

export interface LocalNamespaceRepositoryLimits {
  readonly maxStateBytes: number
  readonly maxNamespaces: number
  readonly maxOutboxRecords: number
  readonly maxMutationDurationMs: number
  readonly maxLeaseDurationMs: number
}

interface LocalNamespaceRepositoryRuntimeOptions {
  readonly now?: () => Date
  /** Failure-injection seam for durability tests. Production callers must omit it. */
  readonly monotonicNow?: () => number
  /** Failure-injection seam for durability tests. Production callers must omit it. */
  readonly beforeStateReplace?: (nextState: Uint8Array) => void | Promise<void>
  /** Failure-injection seam for ambiguous post-rename failures. Production callers must omit it. */
  readonly afterStateRename?: () => void | Promise<void>
}

export interface LocalNamespaceRepositoryCreateOptions extends LocalNamespaceRepositoryRuntimeOptions {
  readonly limits: LocalNamespaceRepositoryLimits
}

export interface LocalNamespaceRepositoryOpenOptions extends LocalNamespaceRepositoryRuntimeOptions {
  readonly expectedIdentity: AccessDatabaseIdentity
  readonly expectedLimits: LocalNamespaceRepositoryLimits
}

export type LocalWriterLockState = 'absent' | 'active' | 'stale' | 'unknown'

export interface LocalRepositoryRecoveryInspection {
  readonly identity: AccessDatabaseIdentity
  readonly limits: LocalNamespaceRepositoryLimits
  readonly generation: number
  readonly stateSha256: string
  readonly writerLock: {
    readonly state: LocalWriterLockState
    readonly token?: string
    readonly reason: string
  }
  readonly mutationMarker: {
    readonly present: boolean
    readonly operationId?: string
    readonly nextGeneration?: number
  }
  readonly recoverable: boolean
}

export interface LocalRepositoryRecoveryRequest {
  readonly expectedIdentity: AccessDatabaseIdentity
  readonly expectedLimits: LocalNamespaceRepositoryLimits
  readonly expectedWriterLockToken?: string
  readonly expectedMutationOperationId?: string
  readonly quarantineReference: string
  readonly coreIntegrityReference: string
  readonly reconciliationReference: string
}

export interface LocalRepositoryRecoveryReceipt {
  readonly identity: AccessDatabaseIdentity
  readonly generation: number
  readonly stateSha256: string
  readonly clearedStaleWriterLock: boolean
  readonly clearedMutationMarker: boolean
  readonly quarantineReference: string
  readonly coreIntegrityReference: string
  readonly reconciliationReference: string
}

export interface LocalRepositorySnapshotInspection {
  readonly identity: AccessDatabaseIdentity
  readonly limits: LocalNamespaceRepositoryLimits
  readonly generation: number
  readonly stateSha256: string
}

export interface LocalRepositoryRestoreRequest {
  readonly expectedIdentity: AccessDatabaseIdentity
  readonly expectedLimits: LocalNamespaceRepositoryLimits
  readonly expectedStateSha256: string
  readonly newIdentity: AccessDatabaseIdentity
  readonly epochLedgerEntry: EpochLedgerEntry
  readonly backupReference: string
  readonly quarantineReference: string
  readonly coreIntegrityReference: string
  readonly reconciliationReference: string
}

export interface LocalRepositoryRestoreReceipt {
  readonly previousIdentity: AccessDatabaseIdentity
  readonly newIdentity: AccessDatabaseIdentity
  readonly previousStateSha256: string
  readonly newStateSha256: string
  readonly epochLedgerEntryHash: string
  readonly backupReference: string
  readonly quarantineReference: string
  readonly coreIntegrityReference: string
  readonly reconciliationReference: string
}

class StateReplacementRecoveryRequiredError extends AccessError {
  constructor(cause: unknown) {
    const detail = cause instanceof Error ? cause.message : String(cause)
    super('RECOVERY_REQUIRED', `state replacement requires offline recovery: ${detail}`)
  }
}

export class LocalNamespaceRepository implements DurableNamespaceRepository {
  readonly repositoryPath: string
  readonly identity: AccessDatabaseIdentity
  readonly limits: LocalNamespaceRepositoryLimits
  readonly #now: () => Date
  readonly #monotonicNow: () => number
  readonly #beforeStateReplace: ((nextState: Uint8Array) => void | Promise<void>) | undefined
  readonly #afterStateRename: (() => void | Promise<void>) | undefined
  readonly #writerLock: HeldWriterLock
  #state: PersistedState
  #tail: Promise<void> = Promise.resolve()
  #closed = false
  #recoveryRequired = false

  private constructor(
    repositoryPath: string,
    state: PersistedState,
    writerLock: HeldWriterLock,
    options: LocalNamespaceRepositoryRuntimeOptions,
  ) {
    this.repositoryPath = repositoryPath
    this.identity = cloneIdentity(state.identity)
    this.limits = cloneLimits(state.limits)
    this.#state = state
    this.#writerLock = writerLock
    this.#now = options.now ?? (() => new Date())
    this.#monotonicNow = options.monotonicNow ?? (() => performance.now())
    this.#beforeStateReplace = options.beforeStateReplace
    this.#afterStateRename = options.afterStateRename
  }

  static async create(
    repositoryPath: string,
    identity: AccessDatabaseIdentity,
    options: LocalNamespaceRepositoryCreateOptions,
  ): Promise<LocalNamespaceRepository> {
    assertLinux()
    assertIdentity(identity)
    const limits = validateLimits(options.limits)
    const resolved = resolve(repositoryPath)
    try {
      await mkdir(resolved, { mode: DIRECTORY_MODE })
    } catch (error) {
      throw durabilityError('repository creation', error)
    }
    const writerLock = await acquireWriterLock(resolved)
    const state: PersistedState = {
      schema: STATE_SCHEMA,
      identity: cloneIdentity(identity),
      limits,
      generation: 0,
      lastFencingToken: 0,
      lease: null,
      records: [],
      outbox: [],
    }
    const repository = new LocalNamespaceRepository(resolved, state, writerLock, options)
    try {
      await repository.#replaceState(state)
      return repository
    } catch (error) {
      await releaseWriterLock(resolved, writerLock).catch(() => undefined)
      throw error
    }
  }

  static async open(
    repositoryPath: string,
    options: LocalNamespaceRepositoryOpenOptions,
  ): Promise<LocalNamespaceRepository> {
    assertLinux()
    assertIdentity(options.expectedIdentity)
    const expectedLimits = validateLimits(options.expectedLimits)
    const resolved = resolve(repositoryPath)
    await requireDirectory(resolved)
    const writerLock = await acquireWriterLock(resolved)
    try {
      const state = await readState(resolved)
      assertSameIdentity(options.expectedIdentity, state.identity)
      assertSameLimits(expectedLimits, state.limits)
      if ((await readMutationMarker(resolved)) !== undefined) {
        throw new AccessError(
          'RECOVERY_REQUIRED',
          'an incomplete or over-duration state replacement requires offline recovery',
        )
      }
      return new LocalNamespaceRepository(resolved, state, writerLock, options)
    } catch (error) {
      await releaseWriterLock(resolved, writerLock).catch(() => undefined)
      throw error
    }
  }

  static async inspectRecovery(
    repositoryPath: string,
    options: Pick<LocalNamespaceRepositoryOpenOptions, 'expectedIdentity' | 'expectedLimits'>,
  ): Promise<LocalRepositoryRecoveryInspection> {
    assertLinux()
    const resolved = resolve(repositoryPath)
    await requireDirectory(resolved)
    const state = await readState(resolved)
    assertSameIdentity(options.expectedIdentity, state.identity)
    assertSameLimits(options.expectedLimits, state.limits)
    const writerLock = await inspectWriterLock(resolved)
    const mutationMarker = await readMutationMarker(resolved)
    return {
      identity: cloneIdentity(state.identity),
      limits: cloneLimits(state.limits),
      generation: state.generation,
      stateSha256: hashState(encodeState(state)),
      writerLock,
      mutationMarker:
        mutationMarker === undefined
          ? { present: false }
          : {
              present: true,
              operationId: mutationMarker.operationId,
              nextGeneration: mutationMarker.nextGeneration,
            },
      recoverable:
        writerLock.state !== 'active' &&
        writerLock.state !== 'unknown' &&
        (writerLock.state === 'stale' || mutationMarker !== undefined),
    }
  }

  static async recover(
    repositoryPath: string,
    request: LocalRepositoryRecoveryRequest,
  ): Promise<LocalRepositoryRecoveryReceipt> {
    assertRecoveryReference(request.quarantineReference, 'quarantine reference')
    assertRecoveryReference(request.coreIntegrityReference, 'core integrity reference')
    assertRecoveryReference(request.reconciliationReference, 'reconciliation reference')
    const resolved = resolve(repositoryPath)
    const inspection = await this.inspectRecovery(resolved, request)
    if (!inspection.recoverable) {
      throw new AccessError(
        inspection.writerLock.state === 'active' ? 'REPOSITORY_BUSY' : 'RECOVERY_REQUIRED',
        `repository is not recoverable: ${inspection.writerLock.reason}`,
      )
    }

    if (inspection.writerLock.state === 'stale') {
      if (
        request.expectedWriterLockToken === undefined ||
        request.expectedWriterLockToken !== inspection.writerLock.token
      ) {
        throw new AccessError('RECOVERY_REQUIRED', 'stale writer lock token does not match')
      }
    } else if (request.expectedWriterLockToken !== undefined) {
      throw new AccessError('RECOVERY_REQUIRED', 'no stale writer lock matches the request')
    }

    if (inspection.mutationMarker.present) {
      if (
        request.expectedMutationOperationId === undefined ||
        request.expectedMutationOperationId !== inspection.mutationMarker.operationId
      ) {
        throw new AccessError('RECOVERY_REQUIRED', 'mutation marker operation does not match')
      }
    } else if (request.expectedMutationOperationId !== undefined) {
      throw new AccessError('RECOVERY_REQUIRED', 'no mutation marker matches the request')
    }

    let clearedStaleWriterLock = false
    if (inspection.writerLock.state === 'stale' && request.expectedWriterLockToken !== undefined) {
      await clearStaleWriterLock(resolved, request.expectedWriterLockToken)
      clearedStaleWriterLock = true
    }

    const recoveryLock = await acquireWriterLock(resolved)
    try {
      const currentState = await readState(resolved)
      assertSameIdentity(inspection.identity, currentState.identity)
      assertSameLimits(inspection.limits, currentState.limits)
      if (hashState(encodeState(currentState)) !== inspection.stateSha256) {
        throw new AccessError('RECOVERY_REQUIRED', 'repository state changed during recovery')
      }
      const currentMarker = await readMutationMarker(resolved)
      let clearedMutationMarker = false
      if (inspection.mutationMarker.present) {
        if (
          currentMarker === undefined ||
          currentMarker.operationId !== request.expectedMutationOperationId
        ) {
          throw new AccessError('RECOVERY_REQUIRED', 'mutation marker changed during recovery')
        }
        await clearMutationMarker(resolved, currentMarker.operationId)
        clearedMutationMarker = true
      } else if (currentMarker !== undefined) {
        throw new AccessError('RECOVERY_REQUIRED', 'a mutation marker appeared during recovery')
      }

      return {
        identity: cloneIdentity(inspection.identity),
        generation: inspection.generation,
        stateSha256: inspection.stateSha256,
        clearedStaleWriterLock,
        clearedMutationMarker,
        quarantineReference: request.quarantineReference,
        coreIntegrityReference: request.coreIntegrityReference,
        reconciliationReference: request.reconciliationReference,
      }
    } finally {
      await releaseWriterLock(resolved, recoveryLock)
    }
  }

  static async inspectClosedSnapshot(
    repositoryPath: string,
    options: Pick<LocalNamespaceRepositoryOpenOptions, 'expectedIdentity' | 'expectedLimits'>,
  ): Promise<LocalRepositorySnapshotInspection> {
    assertLinux()
    const resolved = resolve(repositoryPath)
    await requireDirectory(resolved)
    const writerLock = await acquireWriterLock(resolved)
    try {
      const state = await readState(resolved)
      assertSameIdentity(options.expectedIdentity, state.identity)
      assertSameLimits(options.expectedLimits, state.limits)
      if ((await readMutationMarker(resolved)) !== undefined) {
        throw new AccessError('RECOVERY_REQUIRED', 'snapshot inspection found a mutation marker')
      }
      return {
        identity: cloneIdentity(state.identity),
        limits: cloneLimits(state.limits),
        generation: state.generation,
        stateSha256: hashState(encodeState(state)),
      }
    } finally {
      await releaseWriterLock(resolved, writerLock)
    }
  }

  static async rebindRestoredEpoch(
    repositoryPath: string,
    request: LocalRepositoryRestoreRequest,
  ): Promise<LocalRepositoryRestoreReceipt> {
    assertLinux()
    assertIdentity(request.expectedIdentity)
    assertIdentity(request.newIdentity)
    const expectedLimits = validateLimits(request.expectedLimits)
    assertRestoreIdentity(request.expectedIdentity, request.newIdentity)
    assertEpochLedgerEntry(request.epochLedgerEntry, request.newIdentity)
    if (!SHA256.test(request.expectedStateSha256)) {
      throw new AccessError('RECOVERY_REQUIRED', 'expected backup state SHA-256 is invalid')
    }
    assertRecoveryReference(request.backupReference, 'backup reference')
    assertRecoveryReference(request.quarantineReference, 'quarantine reference')
    assertRecoveryReference(request.coreIntegrityReference, 'core integrity reference')
    assertRecoveryReference(request.reconciliationReference, 'reconciliation reference')

    const resolved = resolve(repositoryPath)
    await requireDirectory(resolved)
    const writerLock = await acquireWriterLock(resolved)
    let repository: LocalNamespaceRepository | undefined
    try {
      const state = await readState(resolved)
      assertSameIdentity(request.expectedIdentity, state.identity)
      assertSameLimits(expectedLimits, state.limits)
      if ((await readMutationMarker(resolved)) !== undefined) {
        throw new AccessError('RECOVERY_REQUIRED', 'restore rebind found a mutation marker')
      }
      const previousBytes = encodeState(state)
      const previousStateSha256 = hashState(previousBytes)
      if (previousStateSha256 !== request.expectedStateSha256) {
        throw new AccessError(
          'RECOVERY_REQUIRED',
          'restored state does not match the verified backup SHA-256',
        )
      }
      repository = new LocalNamespaceRepository(resolved, state, writerLock, {})
      const rebound: PersistedState = {
        ...state,
        identity: cloneIdentity(request.newIdentity),
        lastFencingToken: 0,
        lease: null,
      }
      await repository.#replaceState(rebound)
      return {
        previousIdentity: cloneIdentity(state.identity),
        newIdentity: cloneIdentity(rebound.identity),
        previousStateSha256,
        newStateSha256: hashState(encodeState(rebound)),
        epochLedgerEntryHash: request.epochLedgerEntry.entryHash,
        backupReference: request.backupReference,
        quarantineReference: request.quarantineReference,
        coreIntegrityReference: request.coreIntegrityReference,
        reconciliationReference: request.reconciliationReference,
      }
    } finally {
      if (repository === undefined) {
        await releaseWriterLock(resolved, writerLock)
      } else {
        await repository.close()
      }
    }
  }

  get(id: NamespaceID): Promise<NamespaceRecord | undefined> {
    return this.#exclusive(() => {
      const record = this.#state.records.find((candidate) => candidate.id === id)
      return record === undefined ? undefined : cloneRecord(record)
    })
  }

  list(): Promise<readonly NamespaceRecord[]> {
    return this.#exclusive(() => this.#state.records.map(cloneRecord))
  }

  create(record: NamespaceRecord, context: NamespaceMutationContext): Promise<void> {
    return this.#exclusive(async () => {
      this.#assertFence(context.fencingToken)
      const records = toRecordMap(this.#state.records)
      assertCreate(records, record)
      records.set(record.id, cloneRecord(record))
      await this.#commitMutation(records, record, null, context)
    })
  }

  compareAndSwap(
    expectedRevision: number,
    record: NamespaceRecord,
    context: NamespaceMutationContext,
  ): Promise<void> {
    return this.#exclusive(async () => {
      this.#assertFence(context.fencingToken)
      const records = toRecordMap(this.#state.records)
      assertReplacement(records, records.get(record.id), expectedRevision, record)
      records.set(record.id, cloneRecord(record))
      await this.#commitMutation(records, record, expectedRevision, context)
    })
  }

  readOutbox(afterGeneration = 0): Promise<readonly NamespaceOutboxRecord[]> {
    return this.#exclusive(() => {
      assertNonNegativeInteger(afterGeneration, 'outbox generation')
      return this.#state.outbox
        .filter((record) => record.generation > afterGeneration)
        .map(cloneOutboxRecord)
    })
  }

  acquireCoordinatorLease(request: CoordinatorLeaseRequest): Promise<CoordinatorLease> {
    return this.#exclusive(async () => {
      assertNonEmpty(request.coreRepositoryId, 'core repository ID')
      if (request.coreRepositoryId !== this.identity.coreRepositoryId) {
        throw new AccessError(
          'DATABASE_IDENTITY_MISMATCH',
          'coordinator core repository does not match the registered database identity',
        )
      }
      assertNonEmpty(request.holderId, 'lease holder ID')
      const now = this.#now()
      const expiresAt = requireFutureInstant(request.expiresAt, now, this.limits.maxLeaseDurationMs)
      const current = this.#state.lease
      if (current !== null && Date.parse(current.expiresAt) > now.getTime()) {
        throw new AccessError('REPOSITORY_BUSY', 'coordinator lease is already active')
      }
      const nextToken = this.#state.lastFencingToken + 1
      if (!Number.isSafeInteger(nextToken)) {
        throw new AccessError('DURABILITY_ERROR', 'fencing token space is exhausted')
      }
      const lease: PersistedLease = {
        coreRepositoryId: request.coreRepositoryId,
        holderId: request.holderId,
        fencingToken: nextToken,
        issuedAt: now.toISOString(),
        expiresAt,
      }
      await this.#replaceState({
        ...this.#state,
        lastFencingToken: nextToken,
        lease,
      })
      return publicLease(lease, this.identity)
    })
  }

  renewCoordinatorLease(
    fencingToken: FencingToken,
    holderId: string,
    expiresAt: string,
  ): Promise<CoordinatorLease> {
    return this.#exclusive(async () => {
      assertNonEmpty(holderId, 'lease holder ID')
      const current = this.#requireCurrentLease(fencingToken, holderId)
      const now = this.#now()
      const renewed: PersistedLease = {
        ...current,
        issuedAt: now.toISOString(),
        expiresAt: requireFutureInstant(expiresAt, now, this.limits.maxLeaseDurationMs),
      }
      await this.#replaceState({ ...this.#state, lease: renewed })
      return publicLease(renewed, this.identity)
    })
  }

  releaseCoordinatorLease(fencingToken: FencingToken, holderId: string): Promise<void> {
    return this.#exclusive(async () => {
      assertNonEmpty(holderId, 'lease holder ID')
      const current = this.#state.lease
      if (
        current === null ||
        !tokenMatches(fencingToken, current.fencingToken, this.identity.epoch) ||
        current.holderId !== holderId
      ) {
        throw new AccessError('FENCED_WRITER', 'coordinator lease is not owned by this writer')
      }
      await this.#replaceState({ ...this.#state, lease: null })
    })
  }

  close(): Promise<void> {
    return this.#exclusive(async () => {
      if (this.#closed) return
      this.#closed = true
      await releaseWriterLock(this.repositoryPath, this.#writerLock)
    }, true)
  }

  async #commitMutation(
    records: ReadonlyMap<NamespaceID, NamespaceRecord>,
    record: NamespaceRecord,
    previousRevision: number | null,
    context: NamespaceMutationContext,
  ): Promise<void> {
    const generation = this.#state.generation + 1
    if (!Number.isSafeInteger(generation)) {
      throw new AccessError('DURABILITY_ERROR', 'outbox generation space is exhausted')
    }
    const event: NamespaceOutboxRecord = {
      id: `outbox_${String(generation)}`,
      generation,
      namespaceId: record.id,
      previousRevision,
      revision: record.revision,
      kind: context.kind,
      record: cloneRecord(record),
    }
    await this.#replaceState({
      ...this.#state,
      generation,
      records: [...records.values()].sort(compareRecordId),
      outbox: [...this.#state.outbox, event],
    })
  }

  #assertFence(fencingToken: FencingToken | undefined): void {
    if (fencingToken === undefined) {
      throw new AccessError('FENCED_WRITER', 'a fencing token is required for durable mutation')
    }
    const lease = this.#state.lease
    if (
      lease === null ||
      !tokenMatches(fencingToken, lease.fencingToken, this.identity.epoch) ||
      Date.parse(lease.expiresAt) <= this.#now().getTime()
    ) {
      throw new AccessError('FENCED_WRITER', 'coordinator lease is absent, expired, or stale')
    }
  }

  #requireCurrentLease(fencingToken: FencingToken, holderId: string): PersistedLease {
    const lease = this.#state.lease
    if (
      lease === null ||
      !tokenMatches(fencingToken, lease.fencingToken, this.identity.epoch) ||
      lease.holderId !== holderId ||
      Date.parse(lease.expiresAt) <= this.#now().getTime()
    ) {
      throw new AccessError('FENCED_WRITER', 'coordinator lease is absent, expired, or stale')
    }
    return lease
  }

  async #replaceState(next: PersistedState): Promise<void> {
    try {
      await this.#persist(next)
    } catch (error) {
      if (error instanceof AccessError && error.code === 'RECOVERY_REQUIRED') {
        this.#recoveryRequired = true
      }
      throw error
    }
    this.#state = next
  }

  #persist(next: PersistedState): Promise<void> {
    const bytes = encodeState(next)
    assertStateWithinLimits(next, bytes.byteLength)
    return replaceStateFile(
      this.repositoryPath,
      bytes,
      next.generation,
      this.limits.maxMutationDurationMs,
      this.#monotonicNow,
      this.#beforeStateReplace,
      this.#afterStateRename,
    )
  }

  #exclusive<T>(operation: () => T | Promise<T>, allowClosed = false): Promise<T> {
    const run = this.#tail.then(async () => {
      if (this.#closed && !allowClosed) {
        throw new AccessError('DURABILITY_ERROR', 'repository is closed')
      }
      if (this.#recoveryRequired && !allowClosed) {
        throw new AccessError(
          'RECOVERY_REQUIRED',
          'repository is fenced until offline recovery is completed',
        )
      }
      return operation()
    })
    this.#tail = run.then(
      () => undefined,
      () => undefined,
    )
    return run
  }
}

async function readState(repositoryPath: string): Promise<PersistedState> {
  const statePath = join(repositoryPath, STATE_FILENAME)
  let handle: FileHandle | undefined
  try {
    handle = await open(statePath, constants.O_RDONLY | constants.O_NOFOLLOW)
    const metadata = await handle.stat()
    if (!metadata.isFile()) throw new Error('state path is not a regular file')
    if (metadata.size < 1 || metadata.size > LOCAL_NAMESPACE_ABSOLUTE_MAX_STATE_BYTES) {
      throw new AccessError(
        'OPERATING_LIMIT_EXCEEDED',
        'state file is empty or exceeds the absolute read limit',
      )
    }
    const bytes = new Uint8Array(await handle.readFile())
    const state = decodeState(bytes)
    assertStateWithinLimits(state, bytes.byteLength)
    return state
  } catch (error) {
    if (error instanceof AccessError) throw error
    throw durabilityError('state read', error)
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined)
  }
}

async function replaceStateFile(
  repositoryPath: string,
  bytes: Uint8Array,
  nextGeneration: number,
  maxMutationDurationMs: number,
  monotonicNow: () => number,
  beforeStateReplace: ((nextState: Uint8Array) => void | Promise<void>) | undefined,
  afterStateRename: (() => void | Promise<void>) | undefined,
): Promise<void> {
  const statePath = join(repositoryPath, STATE_FILENAME)
  const temporaryPath = join(repositoryPath, `.state.${randomUUID()}.tmp`)
  const operationId = randomUUID()
  let handle: FileHandle | undefined
  let markerCreated = false
  let published = false
  const startedAt = monotonicNow()
  if (!Number.isFinite(startedAt)) {
    throw new AccessError('DURABILITY_ERROR', 'monotonic clock returned a non-finite value')
  }
  try {
    await createMutationMarker(repositoryPath, { operationId, nextGeneration })
    markerCreated = true
    const existing = await lstat(statePath).catch((error: unknown) => {
      if (isNodeError(error, 'ENOENT')) return undefined
      throw error
    })
    if (existing !== undefined && !existing.isFile()) {
      throw new Error('state path is not a regular file')
    }
    handle = await open(
      temporaryPath,
      constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY | constants.O_NOFOLLOW,
      FILE_MODE,
    )
    await handle.writeFile(bytes)
    await handle.sync()
    await handle.close()
    handle = undefined
    await beforeStateReplace?.(bytes)
    await rename(temporaryPath, statePath)
    published = true
    await afterStateRename?.()
    await syncDirectory(repositoryPath)
  } catch (error) {
    if (published) throw new StateReplacementRecoveryRequiredError(error)
    if (markerCreated) {
      try {
        await clearMutationMarker(repositoryPath, operationId)
      } catch (cleanupError) {
        throw new StateReplacementRecoveryRequiredError(cleanupError)
      }
    }
    if (error instanceof AccessError) throw error
    throw durabilityError('atomic state replacement', error)
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined)
    if (!published) await unlink(temporaryPath).catch(() => undefined)
  }

  const finishedAt = monotonicNow()
  const elapsed = finishedAt - startedAt
  if (!Number.isFinite(finishedAt) || elapsed < 0 || elapsed > maxMutationDurationMs) {
    throw new StateReplacementRecoveryRequiredError(
      `committed state replacement exceeded ${String(maxMutationDurationMs)}ms`,
    )
  }
  try {
    await clearMutationMarker(repositoryPath, operationId)
  } catch (error) {
    throw new StateReplacementRecoveryRequiredError(error)
  }
}

async function acquireWriterLock(repositoryPath: string): Promise<HeldWriterLock> {
  const lockPath = join(repositoryPath, LOCK_FILENAME)
  let record: WriterLockRecord
  try {
    record = {
      schema: LOCK_SCHEMA,
      token: randomUUID(),
      pid: process.pid,
      bootId: await readBootId(),
      processStartTicks: await readProcessStartTicks(process.pid),
    }
  } catch (error) {
    throw durabilityError('writer process identity', error)
  }
  let handle: FileHandle | undefined
  try {
    handle = await open(
      lockPath,
      constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY | constants.O_NOFOLLOW,
      FILE_MODE,
    )
    await handle.writeFile(encodeWriterLock(record))
    await handle.sync()
    await syncDirectory(repositoryPath)
    return { record, handle, metadata: await handle.stat() }
  } catch (error) {
    if (handle !== undefined) await handle.close().catch(() => undefined)
    if (isNodeError(error, 'EEXIST')) {
      throw new AccessError('REPOSITORY_BUSY', 'local namespace repository already has a writer')
    }
    await unlink(lockPath).catch(() => undefined)
    throw durabilityError('writer lock acquisition', error)
  }
}

async function releaseWriterLock(
  repositoryPath: string,
  writerLock: HeldWriterLock,
): Promise<void> {
  const lockPath = join(repositoryPath, LOCK_FILENAME)
  let inspection: FileHandle | undefined
  try {
    inspection = await open(lockPath, constants.O_RDONLY | constants.O_NOFOLLOW)
    const metadata = await inspection.stat()
    const record = decodeWriterLock(await inspection.readFile({ encoding: 'utf8' }))
    if (
      !sameFile(metadata, writerLock.metadata) ||
      record.token !== writerLock.record.token ||
      record.pid !== writerLock.record.pid ||
      record.bootId !== writerLock.record.bootId ||
      record.processStartTicks !== writerLock.record.processStartTicks
    ) {
      throw new Error('writer lock ownership changed')
    }
    await unlink(lockPath)
    await syncDirectory(repositoryPath)
  } catch (error) {
    throw durabilityError('writer lock release', error)
  } finally {
    if (inspection !== undefined) await inspection.close().catch(() => undefined)
    await writerLock.handle.close().catch(() => undefined)
  }
}

async function inspectWriterLock(
  repositoryPath: string,
): Promise<LocalRepositoryRecoveryInspection['writerLock']> {
  const lockPath = join(repositoryPath, LOCK_FILENAME)
  let handle: FileHandle | undefined
  try {
    handle = await open(lockPath, constants.O_RDONLY | constants.O_NOFOLLOW)
    const metadata = await handle.stat()
    if (!metadata.isFile()) {
      return { state: 'unknown', reason: 'writer lock is not a regular file' }
    }
    const record = decodeWriterLock(await handle.readFile({ encoding: 'utf8' }))
    return await classifyWriterLock(record)
  } catch (error) {
    if (isNodeError(error, 'ENOENT')) {
      return { state: 'absent', reason: 'writer lock is absent' }
    }
    const detail = error instanceof Error ? error.message : String(error)
    return { state: 'unknown', reason: `writer lock cannot be verified: ${detail}` }
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined)
  }
}

async function classifyWriterLock(
  record: WriterLockRecord,
): Promise<LocalRepositoryRecoveryInspection['writerLock']> {
  try {
    const currentBootId = await readBootId()
    if (record.bootId !== currentBootId) {
      return {
        state: 'stale',
        token: record.token,
        reason: 'writer lock was created during a different system boot',
      }
    }
    let currentStartTicks: string
    try {
      currentStartTicks = await readProcessStartTicks(record.pid)
    } catch (error) {
      if (isNodeError(error, 'ENOENT') || isNodeError(error, 'ESRCH')) {
        return {
          state: 'stale',
          token: record.token,
          reason: 'writer process no longer exists',
        }
      }
      throw error
    }
    if (currentStartTicks !== record.processStartTicks) {
      return {
        state: 'stale',
        token: record.token,
        reason: 'writer PID has been reused by a different process',
      }
    }
    return {
      state: 'active',
      token: record.token,
      reason: 'writer process identity is still live',
    }
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error)
    return {
      state: 'unknown',
      token: record.token,
      reason: `writer process liveness is unknown: ${detail}`,
    }
  }
}

async function clearStaleWriterLock(repositoryPath: string, expectedToken: string): Promise<void> {
  const lockPath = join(repositoryPath, LOCK_FILENAME)
  let handle: FileHandle | undefined
  try {
    handle = await open(lockPath, constants.O_RDONLY | constants.O_NOFOLLOW)
    const metadata = await handle.stat()
    if (!metadata.isFile()) throw new Error('writer lock is not a regular file')
    const record = decodeWriterLock(await handle.readFile({ encoding: 'utf8' }))
    if (record.token !== expectedToken) {
      throw new AccessError('RECOVERY_REQUIRED', 'writer lock changed during recovery')
    }
    const classification = await classifyWriterLock(record)
    if (classification.state !== 'stale') {
      throw new AccessError(
        classification.state === 'active' ? 'REPOSITORY_BUSY' : 'RECOVERY_REQUIRED',
        `writer lock is no longer provably stale: ${classification.reason}`,
      )
    }
    await unlink(lockPath)
    await syncDirectory(repositoryPath)
  } catch (error) {
    if (error instanceof AccessError) throw error
    throw durabilityError('stale writer lock recovery', error)
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined)
  }
}

function encodeWriterLock(record: WriterLockRecord): string {
  return `${JSON.stringify(record)}\n`
}

function decodeWriterLock(text: string): WriterLockRecord {
  let value: unknown
  try {
    value = JSON.parse(text)
  } catch (error) {
    throw durabilityError('writer lock decode', error)
  }
  if (!isObject(value) || value['schema'] !== LOCK_SCHEMA) {
    throw new AccessError('DURABILITY_ERROR', 'writer lock schema is invalid')
  }
  const token = value['token']
  const pid = value['pid']
  const bootId = value['bootId']
  const processStartTicks = value['processStartTicks']
  if (
    typeof token !== 'string' ||
    !UUID.test(token) ||
    !Number.isSafeInteger(pid) ||
    (pid as number) < 1 ||
    typeof bootId !== 'string' ||
    !UUID.test(bootId) ||
    typeof processStartTicks !== 'string' ||
    !PROCESS_TICKS.test(processStartTicks)
  ) {
    throw new AccessError('DURABILITY_ERROR', 'writer lock fields are invalid')
  }
  const record: WriterLockRecord = {
    schema: LOCK_SCHEMA,
    token,
    pid: pid as number,
    bootId,
    processStartTicks,
  }
  if (text !== encodeWriterLock(record)) {
    throw new AccessError('DURABILITY_ERROR', 'writer lock bytes are not canonical')
  }
  return record
}

async function readBootId(): Promise<string> {
  const bootId = (await readFile('/proc/sys/kernel/random/boot_id', 'utf8')).trim()
  if (!UUID.test(bootId)) throw new Error('Linux boot ID is invalid')
  return bootId
}

async function readProcessStartTicks(pid: number): Promise<string> {
  const stat = await readFile(`/proc/${String(pid)}/stat`, 'utf8')
  const commandEnd = stat.lastIndexOf(')')
  if (commandEnd < 0) throw new Error('process stat command field is invalid')
  const fields = stat
    .slice(commandEnd + 1)
    .trim()
    .split(/\s+/u)
  const startTicks = fields[19]
  if (startTicks === undefined || !PROCESS_TICKS.test(startTicks)) {
    throw new Error('process start ticks are invalid')
  }
  return startTicks
}

async function createMutationMarker(
  repositoryPath: string,
  input: Pick<MutationMarkerRecord, 'operationId' | 'nextGeneration'>,
): Promise<void> {
  const markerPath = join(repositoryPath, MUTATION_MARKER_FILENAME)
  const record: MutationMarkerRecord = { schema: MUTATION_MARKER_SCHEMA, ...input }
  let handle: FileHandle | undefined
  try {
    handle = await open(
      markerPath,
      constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY | constants.O_NOFOLLOW,
      FILE_MODE,
    )
    await handle.writeFile(encodeMutationMarker(record))
    await handle.sync()
    await handle.close()
    handle = undefined
    await syncDirectory(repositoryPath)
  } catch (error) {
    if (isNodeError(error, 'EEXIST')) {
      throw new AccessError('RECOVERY_REQUIRED', 'a prior mutation marker requires recovery')
    }
    if (error instanceof AccessError) throw error
    throw durabilityError('mutation marker creation', error)
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined)
  }
}

async function readMutationMarker(
  repositoryPath: string,
): Promise<MutationMarkerRecord | undefined> {
  const markerPath = join(repositoryPath, MUTATION_MARKER_FILENAME)
  let handle: FileHandle | undefined
  try {
    handle = await open(markerPath, constants.O_RDONLY | constants.O_NOFOLLOW)
    const metadata = await handle.stat()
    if (!metadata.isFile()) throw new Error('mutation marker is not a regular file')
    return decodeMutationMarker(await handle.readFile({ encoding: 'utf8' }))
  } catch (error) {
    if (isNodeError(error, 'ENOENT')) return undefined
    if (error instanceof AccessError) throw error
    throw durabilityError('mutation marker read', error)
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined)
  }
}

async function clearMutationMarker(
  repositoryPath: string,
  expectedOperationId: string,
): Promise<void> {
  const markerPath = join(repositoryPath, MUTATION_MARKER_FILENAME)
  let handle: FileHandle | undefined
  try {
    handle = await open(markerPath, constants.O_RDONLY | constants.O_NOFOLLOW)
    const metadata = await handle.stat()
    if (!metadata.isFile()) throw new Error('mutation marker is not a regular file')
    const marker = decodeMutationMarker(await handle.readFile({ encoding: 'utf8' }))
    if (marker.operationId !== expectedOperationId) {
      throw new AccessError('RECOVERY_REQUIRED', 'mutation marker changed during recovery')
    }
    await unlink(markerPath)
    await syncDirectory(repositoryPath)
  } catch (error) {
    if (error instanceof AccessError) throw error
    throw durabilityError('mutation marker removal', error)
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined)
  }
}

function encodeMutationMarker(record: MutationMarkerRecord): string {
  return `${JSON.stringify(record)}\n`
}

function decodeMutationMarker(text: string): MutationMarkerRecord {
  let value: unknown
  try {
    value = JSON.parse(text)
  } catch (error) {
    throw durabilityError('mutation marker decode', error)
  }
  if (!isObject(value) || value['schema'] !== MUTATION_MARKER_SCHEMA) {
    throw new AccessError('DURABILITY_ERROR', 'mutation marker schema is invalid')
  }
  const operationId = value['operationId']
  const nextGeneration = value['nextGeneration']
  if (
    typeof operationId !== 'string' ||
    !UUID.test(operationId) ||
    !Number.isSafeInteger(nextGeneration) ||
    (nextGeneration as number) < 0
  ) {
    throw new AccessError('DURABILITY_ERROR', 'mutation marker fields are invalid')
  }
  const marker: MutationMarkerRecord = {
    schema: MUTATION_MARKER_SCHEMA,
    operationId,
    nextGeneration: nextGeneration as number,
  }
  if (text !== encodeMutationMarker(marker)) {
    throw new AccessError('DURABILITY_ERROR', 'mutation marker bytes are not canonical')
  }
  return marker
}

function encodeState(state: PersistedState): Uint8Array {
  const canonical = {
    schema: STATE_SCHEMA,
    identity: cloneIdentity(state.identity),
    limits: cloneLimits(state.limits),
    generation: state.generation,
    lastFencingToken: state.lastFencingToken,
    lease: state.lease === null ? null : { ...state.lease },
    records: state.records.map(cloneRecord).sort(compareRecordId),
    outbox: state.outbox.map(cloneOutboxRecord),
  }
  return new TextEncoder().encode(`${JSON.stringify(canonical)}\n`)
}

function decodeState(bytes: Uint8Array): PersistedState {
  let value: unknown
  try {
    const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes)
    value = JSON.parse(text)
  } catch (error) {
    throw durabilityError('state decode', error)
  }
  const state = validateState(value)
  if (!bytesEqual(bytes, encodeState(state))) {
    throw new AccessError('DURABILITY_ERROR', 'state bytes are not canonical')
  }
  return state
}

function validateState(value: unknown): PersistedState {
  if (!isObject(value) || value['schema'] !== STATE_SCHEMA) {
    throw new AccessError('DURABILITY_ERROR', 'state schema is invalid')
  }
  const identity = validateIdentity(value['identity'])
  const limits = validateLimits(value['limits'])
  const generation = requireNonNegativeInteger(value['generation'], 'generation')
  const lastFencingToken = requireNonNegativeInteger(
    value['lastFencingToken'],
    'last fencing token',
  )
  const recordsValue = value['records']
  const outboxValue = value['outbox']
  if (!Array.isArray(recordsValue) || !Array.isArray(outboxValue)) {
    throw new AccessError('DURABILITY_ERROR', 'records and outbox must be arrays')
  }
  const records = recordsValue.map(validateRecord).sort(compareRecordId)
  validateRecordGraph(records)
  const outbox = outboxValue.map(validateOutboxRecord)
  if (outbox.length !== generation) {
    throw new AccessError('DURABILITY_ERROR', 'outbox length does not match generation')
  }
  outbox.forEach((record, index) => {
    const expected = index + 1
    if (record.generation !== expected || record.id !== `outbox_${String(expected)}`) {
      throw new AccessError('DURABILITY_ERROR', 'outbox generations are not contiguous')
    }
  })
  const lease = validateLease(value['lease'], lastFencingToken, limits)
  if (lease !== null && lease.coreRepositoryId !== identity.coreRepositoryId) {
    throw new AccessError('DURABILITY_ERROR', 'lease core repository does not match identity')
  }
  const state: PersistedState = {
    schema: STATE_SCHEMA,
    identity,
    limits,
    generation,
    lastFencingToken,
    lease,
    records,
    outbox,
  }
  assertStateWithinLimits(state)
  return state
}

function validateIdentity(value: unknown): AccessDatabaseIdentity {
  if (!isObject(value)) throw new AccessError('DURABILITY_ERROR', 'database identity is invalid')
  const coreRepositoryId = value['coreRepositoryId']
  const databaseId = value['databaseId']
  const epoch = value['epoch']
  if (typeof coreRepositoryId !== 'string' || typeof databaseId !== 'string') {
    throw new AccessError('DURABILITY_ERROR', 'database ID is invalid')
  }
  assertNonEmpty(coreRepositoryId, 'core repository ID')
  assertNonEmpty(databaseId, 'database ID')
  if (!isObject(epoch)) throw new AccessError('DURABILITY_ERROR', 'database epoch is invalid')
  const sequence = requireNonNegativeInteger(epoch['sequence'], 'database epoch sequence')
  const nonce = epoch['nonce']
  if (sequence < 1 || typeof nonce !== 'string' || !NONCE.test(nonce)) {
    throw new AccessError('DURABILITY_ERROR', 'database epoch must have sequence and 128-bit nonce')
  }
  return { coreRepositoryId, databaseId, epoch: { sequence, nonce } }
}

function validateRecord(value: unknown): NamespaceRecord {
  if (!isObject(value)) throw new AccessError('DURABILITY_ERROR', 'namespace record is invalid')
  const id = value['id']
  const revision = requireNonNegativeInteger(value['revision'], 'namespace revision')
  const parentId = value['parentId']
  const rootKind = value['rootKind']
  const rootId = value['rootId']
  const slug = value['slug']
  const accessPolicy = value['accessPolicy']
  const grantsValue = value['grants']
  if (
    typeof id !== 'string' ||
    id.length === 0 ||
    revision < 1 ||
    (parentId !== null && typeof parentId !== 'string') ||
    (rootKind !== 'user' && rootKind !== 'project') ||
    typeof rootId !== 'string' ||
    typeof slug !== 'string' ||
    (accessPolicy !== 'inherit' && accessPolicy !== 'restricted') ||
    !Array.isArray(grantsValue)
  ) {
    throw new AccessError('DURABILITY_ERROR', 'namespace record fields are invalid')
  }
  return {
    id: id as NamespaceID,
    revision,
    parentId: parentId as NamespaceID | null,
    rootKind,
    rootId,
    slug,
    accessPolicy,
    lifecycle: validateLifecycle(value['lifecycle']),
    grants: grantsValue.map(validateGrant),
  }
}

function validateLifecycle(value: unknown): NamespaceLifecycle {
  if (!isObject(value)) throw new AccessError('DURABILITY_ERROR', 'lifecycle is invalid')
  if (value['kind'] === 'persistent') return { kind: 'persistent' }
  const expiresAt = value['expiresAt']
  if (value['kind'] !== 'ephemeral' || typeof expiresAt !== 'string') {
    throw new AccessError('DURABILITY_ERROR', 'lifecycle is invalid')
  }
  requireInstant(expiresAt, 'lifecycle expiry')
  return { kind: 'ephemeral', expiresAt }
}

function validateGrant(value: unknown): Grant {
  if (!isObject(value) || typeof value['principal'] !== 'string') {
    throw new AccessError('DURABILITY_ERROR', 'grant is invalid')
  }
  const permissions = value['permissions']
  if (
    !Array.isArray(permissions) ||
    permissions.some(
      (permission) =>
        typeof permission !== 'string' || !PERMISSIONS.includes(permission as Permission),
    )
  ) {
    throw new AccessError('DURABILITY_ERROR', 'grant permissions are invalid')
  }
  return {
    principal: value['principal'] as PrincipalID,
    permissions: permissions as Permission[],
  }
}

function validateOutboxRecord(value: unknown): NamespaceOutboxRecord {
  if (!isObject(value)) throw new AccessError('DURABILITY_ERROR', 'outbox record is invalid')
  const id = value['id']
  const generation = requireNonNegativeInteger(value['generation'], 'outbox generation')
  const namespaceId = value['namespaceId']
  const previousRevision = value['previousRevision']
  const revision = requireNonNegativeInteger(value['revision'], 'outbox revision')
  const kind = value['kind']
  if (
    typeof id !== 'string' ||
    generation < 1 ||
    typeof namespaceId !== 'string' ||
    (previousRevision !== null &&
      (!Number.isSafeInteger(previousRevision) || (previousRevision as number) < 1)) ||
    revision < 1 ||
    typeof kind !== 'string' ||
    !MUTATION_KINDS.has(kind)
  ) {
    throw new AccessError('DURABILITY_ERROR', 'outbox record fields are invalid')
  }
  const record = validateRecord(value['record'])
  if (record.id !== namespaceId || record.revision !== revision) {
    throw new AccessError('DURABILITY_ERROR', 'outbox record snapshot does not match its identity')
  }
  return {
    id,
    generation,
    namespaceId: namespaceId as NamespaceID,
    previousRevision: previousRevision as number | null,
    revision,
    kind: kind as NamespaceMutationKind,
    record,
  }
}

function validateLease(
  value: unknown,
  lastFencingToken: number,
  limits: LocalNamespaceRepositoryLimits,
): PersistedLease | null {
  if (value === null) return null
  if (!isObject(value)) throw new AccessError('DURABILITY_ERROR', 'lease is invalid')
  const coreRepositoryId = value['coreRepositoryId']
  const holderId = value['holderId']
  const fencingToken = requireNonNegativeInteger(value['fencingToken'], 'fencing token')
  const issuedAt = value['issuedAt']
  const expiresAt = value['expiresAt']
  if (
    typeof coreRepositoryId !== 'string' ||
    typeof holderId !== 'string' ||
    fencingToken < 1 ||
    fencingToken > lastFencingToken ||
    typeof issuedAt !== 'string' ||
    typeof expiresAt !== 'string'
  ) {
    throw new AccessError('DURABILITY_ERROR', 'lease fields are invalid')
  }
  assertNonEmpty(coreRepositoryId, 'core repository ID')
  assertNonEmpty(holderId, 'lease holder ID')
  const issued = requireInstant(issuedAt, 'lease issue time')
  const expiry = requireInstant(expiresAt, 'lease expiry')
  if (expiry <= issued || expiry - issued > limits.maxLeaseDurationMs) {
    throw new AccessError('DURABILITY_ERROR', 'persisted lease exceeds its operating limit')
  }
  return { coreRepositoryId, holderId, fencingToken, issuedAt, expiresAt }
}

function validateRecordGraph(records: readonly NamespaceRecord[]): void {
  const byId = toRecordMap(records)
  if (byId.size !== records.length) {
    throw new AccessError('DURABILITY_ERROR', 'namespace IDs are duplicated')
  }
  const roots = new Set<string>()
  const siblings = new Set<string>()
  for (const record of records) {
    if (record.parentId === null) {
      const rootKey = `${record.rootKind}\0${record.rootId}`
      if (roots.has(rootKey))
        throw new AccessError('DURABILITY_ERROR', 'root identity is duplicated')
      roots.add(rootKey)
    } else {
      const parent = byId.get(record.parentId)
      if (
        parent === undefined ||
        parent.rootKind !== record.rootKind ||
        parent.rootId !== record.rootId
      ) {
        throw new AccessError('DURABILITY_ERROR', 'namespace parent ownership is invalid')
      }
      const siblingKey = `${record.parentId}\0${record.slug}`
      if (siblings.has(siblingKey)) {
        throw new AccessError('DURABILITY_ERROR', 'sibling alias is duplicated')
      }
      siblings.add(siblingKey)
    }
    const visited = new Set<NamespaceID>()
    let cursor: NamespaceRecord | undefined = record
    while (cursor.parentId !== null) {
      if (visited.has(cursor.id)) throw new AccessError('DURABILITY_ERROR', 'namespace cycle found')
      visited.add(cursor.id)
      cursor = byId.get(cursor.parentId)
      if (cursor === undefined) break
    }
  }
}

function cloneIdentity(identity: AccessDatabaseIdentity): AccessDatabaseIdentity {
  return {
    coreRepositoryId: identity.coreRepositoryId,
    databaseId: identity.databaseId,
    epoch: { ...identity.epoch },
  }
}

function cloneLimits(limits: LocalNamespaceRepositoryLimits): LocalNamespaceRepositoryLimits {
  return { ...limits }
}

function cloneRecord(record: NamespaceRecord): NamespaceRecord {
  return {
    ...record,
    lifecycle: { ...record.lifecycle },
    grants: record.grants.map((grant) => ({
      principal: grant.principal,
      permissions: [...grant.permissions],
    })),
  }
}

function cloneOutboxRecord(record: NamespaceOutboxRecord): NamespaceOutboxRecord {
  return { ...record, record: cloneRecord(record.record) }
}

function publicLease(lease: PersistedLease, identity: AccessDatabaseIdentity): CoordinatorLease {
  return {
    coreRepositoryId: lease.coreRepositoryId,
    holderId: lease.holderId,
    fencingToken: { epoch: { ...identity.epoch }, value: lease.fencingToken },
    expiresAt: lease.expiresAt,
  }
}

function tokenMatches(
  token: FencingToken,
  value: number,
  epoch: AccessDatabaseIdentity['epoch'],
): boolean {
  return (
    token.value === value &&
    token.epoch.sequence === epoch.sequence &&
    token.epoch.nonce === epoch.nonce
  )
}

function toRecordMap(records: readonly NamespaceRecord[]): Map<NamespaceID, NamespaceRecord> {
  return new Map(records.map((record) => [record.id, record]))
}

function compareRecordId(left: NamespaceRecord, right: NamespaceRecord): number {
  return left.id.localeCompare(right.id)
}

function assertIdentity(identity: AccessDatabaseIdentity): void {
  validateIdentity(identity)
}

function validateLimits(value: unknown): LocalNamespaceRepositoryLimits {
  if (!isObject(value)) {
    throw new AccessError('DURABILITY_ERROR', 'repository operating limits are invalid')
  }
  const limits: LocalNamespaceRepositoryLimits = {
    maxStateBytes: requirePositiveInteger(value['maxStateBytes'], 'maximum state bytes'),
    maxNamespaces: requirePositiveInteger(value['maxNamespaces'], 'maximum namespaces'),
    maxOutboxRecords: requirePositiveInteger(value['maxOutboxRecords'], 'maximum outbox records'),
    maxMutationDurationMs: requirePositiveInteger(
      value['maxMutationDurationMs'],
      'maximum mutation duration',
    ),
    maxLeaseDurationMs: requirePositiveInteger(
      value['maxLeaseDurationMs'],
      'maximum lease duration',
    ),
  }
  if (limits.maxStateBytes > LOCAL_NAMESPACE_ABSOLUTE_MAX_STATE_BYTES) {
    throw new AccessError(
      'DURABILITY_ERROR',
      `maximum state bytes must not exceed ${String(LOCAL_NAMESPACE_ABSOLUTE_MAX_STATE_BYTES)}`,
    )
  }
  return limits
}

function assertSameLimits(
  expected: LocalNamespaceRepositoryLimits,
  actual: LocalNamespaceRepositoryLimits,
): void {
  const validated = validateLimits(expected)
  if (
    validated.maxStateBytes !== actual.maxStateBytes ||
    validated.maxNamespaces !== actual.maxNamespaces ||
    validated.maxOutboxRecords !== actual.maxOutboxRecords ||
    validated.maxMutationDurationMs !== actual.maxMutationDurationMs ||
    validated.maxLeaseDurationMs !== actual.maxLeaseDurationMs
  ) {
    throw new AccessError(
      'OPERATING_LIMIT_MISMATCH',
      'configured operating limits do not match the persisted repository limits',
    )
  }
}

function assertRestoreIdentity(
  previous: AccessDatabaseIdentity,
  next: AccessDatabaseIdentity,
): void {
  if (
    next.coreRepositoryId !== previous.coreRepositoryId ||
    next.databaseId !== previous.databaseId ||
    next.epoch.sequence <= previous.epoch.sequence ||
    next.epoch.nonce === previous.epoch.nonce
  ) {
    throw new AccessError(
      'RECOVERY_REQUIRED',
      'restore identity must preserve composition and advance to a fresh epoch',
    )
  }
}

function assertEpochLedgerEntry(entry: EpochLedgerEntry, identity: AccessDatabaseIdentity): void {
  if (
    entry.coreRepositoryId !== identity.coreRepositoryId ||
    entry.accessDatabaseId !== identity.databaseId ||
    entry.epoch.sequence !== identity.epoch.sequence ||
    entry.epoch.nonce !== identity.epoch.nonce ||
    !SHA256.test(entry.entryHash) ||
    (entry.priorEntryHash !== null && !SHA256.test(entry.priorEntryHash))
  ) {
    throw new AccessError(
      'RECOVERY_REQUIRED',
      'epoch ledger entry does not match the restored database identity',
    )
  }
  assertRecoveryReference(entry.actionId, 'epoch ledger action ID')
}

function hashState(bytes: Uint8Array): string {
  return `sha256:${createHash('sha256').update(bytes).digest('hex')}`
}

function assertStateWithinLimits(state: PersistedState, encodedBytes?: number): void {
  if (state.records.length > state.limits.maxNamespaces) {
    throw new AccessError('OPERATING_LIMIT_EXCEEDED', 'namespace count exceeds operating limit')
  }
  if (state.outbox.length > state.limits.maxOutboxRecords) {
    throw new AccessError('OPERATING_LIMIT_EXCEEDED', 'outbox count exceeds operating limit')
  }
  if (encodedBytes !== undefined && encodedBytes > state.limits.maxStateBytes) {
    throw new AccessError('OPERATING_LIMIT_EXCEEDED', 'state bytes exceed operating limit')
  }
}

function assertSameIdentity(
  expected: AccessDatabaseIdentity,
  actual: AccessDatabaseIdentity,
): void {
  assertIdentity(expected)
  if (
    expected.coreRepositoryId !== actual.coreRepositoryId ||
    expected.databaseId !== actual.databaseId ||
    expected.epoch.sequence !== actual.epoch.sequence ||
    expected.epoch.nonce !== actual.epoch.nonce
  ) {
    throw new AccessError('DATABASE_IDENTITY_MISMATCH', 'database identity or epoch does not match')
  }
}

function requireFutureInstant(value: string, now: Date, maximumDurationMs: number): string {
  if (!Number.isFinite(now.getTime())) {
    throw new AccessError('DURABILITY_ERROR', 'current time is invalid')
  }
  const instant = requireInstant(value, 'lease expiry')
  const duration = instant - now.getTime()
  if (duration <= 0) {
    throw new AccessError('DURABILITY_ERROR', 'lease expiry must be in the future')
  }
  if (duration > maximumDurationMs) {
    throw new AccessError('OPERATING_LIMIT_EXCEEDED', 'lease duration exceeds operating limit')
  }
  return value
}

function requireInstant(value: string, name: string): number {
  const instant = Date.parse(value)
  if (!Number.isFinite(instant) || new Date(instant).toISOString() !== value) {
    throw new AccessError('DURABILITY_ERROR', `${name} must be a canonical ISO instant`)
  }
  return instant
}

function assertNonEmpty(value: string, name: string): void {
  if (value.length === 0) throw new AccessError('DURABILITY_ERROR', `${name} must not be empty`)
}

function assertNonNegativeInteger(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new AccessError('DURABILITY_ERROR', `${name} must be a non-negative safe integer`)
  }
}

function requireNonNegativeInteger(value: unknown, name: string): number {
  if (!Number.isSafeInteger(value) || (value as number) < 0) {
    throw new AccessError('DURABILITY_ERROR', `${name} must be a non-negative safe integer`)
  }
  return value as number
}

function requirePositiveInteger(value: unknown, name: string): number {
  if (!Number.isSafeInteger(value) || (value as number) < 1) {
    throw new AccessError('DURABILITY_ERROR', `${name} must be a positive safe integer`)
  }
  return value as number
}

function assertRecoveryReference(value: string, name: string): void {
  if (value.length < 1 || value.length > 512) {
    throw new AccessError('RECOVERY_REQUIRED', `${name} must contain 1 to 512 characters`)
  }
}

async function requireDirectory(path: string): Promise<void> {
  try {
    const metadata = await lstat(path)
    if (!metadata.isDirectory()) throw new Error('repository path is not a directory')
  } catch (error) {
    throw durabilityError('repository inspection', error)
  }
}

async function syncDirectory(path: string): Promise<void> {
  let handle: FileHandle | undefined
  try {
    handle = await open(path, constants.O_RDONLY)
    await handle.sync()
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined)
  }
}

function sameFile(left: Stats, right: Stats): boolean {
  return left.dev === right.dev && left.ino === right.ino
}

function bytesEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.byteLength !== right.byteLength) return false
  return left.every((value, index) => value === right[index])
}

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function isNodeError(error: unknown, code: string): boolean {
  return isObject(error) && error['code'] === code
}

function durabilityError(operation: string, cause: unknown): AccessError {
  const detail = cause instanceof Error ? cause.message : String(cause)
  return new AccessError('DURABILITY_ERROR', `${operation} failed: ${detail}`)
}

function assertLinux(): void {
  if (process.platform !== 'linux') {
    throw new AccessError(
      'DURABILITY_ERROR',
      'LocalNamespaceRepository supports Linux local filesystems only',
    )
  }
}

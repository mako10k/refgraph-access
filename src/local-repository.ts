import { randomUUID } from 'node:crypto'
import { constants, type Stats } from 'node:fs'
import { lstat, mkdir, open, rename, unlink, type FileHandle } from 'node:fs/promises'
import { join, resolve } from 'node:path'

import { AccessError } from './errors.js'
import { assertCreate, assertReplacement } from './memory-repository.js'
import {
  PERMISSIONS,
  type AccessDatabaseIdentity,
  type CoordinatorLease,
  type CoordinatorLeaseRequest,
  type DurableNamespaceRepository,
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
const DIRECTORY_MODE = 0o700
const FILE_MODE = 0o600
const NONCE = /^[0-9a-f]{32}$/u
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
  readonly expiresAt: string
}

interface PersistedState {
  readonly schema: typeof STATE_SCHEMA
  readonly identity: AccessDatabaseIdentity
  readonly generation: number
  readonly lastFencingToken: number
  readonly lease: PersistedLease | null
  readonly records: readonly NamespaceRecord[]
  readonly outbox: readonly NamespaceOutboxRecord[]
}

interface HeldWriterLock {
  readonly token: string
  readonly handle: FileHandle
  readonly metadata: Stats
}

export interface LocalNamespaceRepositoryOptions {
  readonly expectedIdentity?: AccessDatabaseIdentity
  readonly now?: () => Date
  /** Failure-injection seam for durability tests. Production callers must omit it. */
  readonly beforeStateReplace?: (nextState: Uint8Array) => void | Promise<void>
  /** Failure-injection seam for ambiguous post-rename failures. Production callers must omit it. */
  readonly afterStateRename?: () => void | Promise<void>
}

class StateReplacementUncertainError extends AccessError {
  constructor(cause: unknown) {
    const detail = cause instanceof Error ? cause.message : String(cause)
    super('DURABILITY_ERROR', `atomic state replacement outcome is uncertain: ${detail}`)
  }
}

export class LocalNamespaceRepository implements DurableNamespaceRepository {
  readonly repositoryPath: string
  readonly identity: AccessDatabaseIdentity
  readonly #now: () => Date
  readonly #beforeStateReplace: ((nextState: Uint8Array) => void | Promise<void>) | undefined
  readonly #afterStateRename: (() => void | Promise<void>) | undefined
  readonly #writerLock: HeldWriterLock
  #state: PersistedState
  #tail: Promise<void> = Promise.resolve()
  #closed = false
  #uncertain = false

  private constructor(
    repositoryPath: string,
    state: PersistedState,
    writerLock: HeldWriterLock,
    options: LocalNamespaceRepositoryOptions,
  ) {
    this.repositoryPath = repositoryPath
    this.identity = cloneIdentity(state.identity)
    this.#state = state
    this.#writerLock = writerLock
    this.#now = options.now ?? (() => new Date())
    this.#beforeStateReplace = options.beforeStateReplace
    this.#afterStateRename = options.afterStateRename
  }

  static async create(
    repositoryPath: string,
    identity: AccessDatabaseIdentity,
    options: LocalNamespaceRepositoryOptions = {},
  ): Promise<LocalNamespaceRepository> {
    assertLinux()
    assertIdentity(identity)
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
      generation: 0,
      lastFencingToken: 0,
      lease: null,
      records: [],
      outbox: [],
    }
    const repository = new LocalNamespaceRepository(resolved, state, writerLock, options)
    try {
      await repository.#persist(state)
      return repository
    } catch (error) {
      await releaseWriterLock(resolved, writerLock).catch(() => undefined)
      throw error
    }
  }

  static async open(
    repositoryPath: string,
    options: LocalNamespaceRepositoryOptions = {},
  ): Promise<LocalNamespaceRepository> {
    assertLinux()
    const resolved = resolve(repositoryPath)
    await requireDirectory(resolved)
    const writerLock = await acquireWriterLock(resolved)
    try {
      const state = await readState(resolved)
      if (options.expectedIdentity !== undefined) {
        assertSameIdentity(options.expectedIdentity, state.identity)
      }
      return new LocalNamespaceRepository(resolved, state, writerLock, options)
    } catch (error) {
      await releaseWriterLock(resolved, writerLock).catch(() => undefined)
      throw error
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
      const expiresAt = requireFutureInstant(request.expiresAt, this.#now())
      const current = this.#state.lease
      if (current !== null && Date.parse(current.expiresAt) > this.#now().getTime()) {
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
        expiresAt,
      }
      await this.#replaceState({
        ...this.#state,
        lastFencingToken: nextToken,
        lease,
      })
      return publicLease(lease)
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
      const renewed: PersistedLease = {
        ...current,
        expiresAt: requireFutureInstant(expiresAt, this.#now()),
      }
      await this.#replaceState({ ...this.#state, lease: renewed })
      return publicLease(renewed)
    })
  }

  releaseCoordinatorLease(fencingToken: FencingToken, holderId: string): Promise<void> {
    return this.#exclusive(async () => {
      assertNonEmpty(holderId, 'lease holder ID')
      const current = this.#state.lease
      if (
        current === null ||
        current.fencingToken !== fencingToken ||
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
      lease.fencingToken !== fencingToken ||
      Date.parse(lease.expiresAt) <= this.#now().getTime()
    ) {
      throw new AccessError('FENCED_WRITER', 'coordinator lease is absent, expired, or stale')
    }
  }

  #requireCurrentLease(fencingToken: FencingToken, holderId: string): PersistedLease {
    const lease = this.#state.lease
    if (
      lease === null ||
      lease.fencingToken !== fencingToken ||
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
      if (error instanceof StateReplacementUncertainError) this.#uncertain = true
      throw error
    }
    this.#state = next
  }

  #persist(next: PersistedState): Promise<void> {
    return replaceStateFile(
      this.repositoryPath,
      encodeState(next),
      this.#beforeStateReplace,
      this.#afterStateRename,
    )
  }

  #exclusive<T>(operation: () => T | Promise<T>, allowClosed = false): Promise<T> {
    const run = this.#tail.then(async () => {
      if (this.#closed && !allowClosed) {
        throw new AccessError('DURABILITY_ERROR', 'repository is closed')
      }
      if (this.#uncertain && !allowClosed) {
        throw new AccessError(
          'DURABILITY_ERROR',
          'repository is fenced after an uncertain state replacement',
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
    return decodeState(new Uint8Array(await handle.readFile()))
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
  beforeStateReplace: ((nextState: Uint8Array) => void | Promise<void>) | undefined,
  afterStateRename: (() => void | Promise<void>) | undefined,
): Promise<void> {
  const statePath = join(repositoryPath, STATE_FILENAME)
  const temporaryPath = join(repositoryPath, `.state.${randomUUID()}.tmp`)
  let handle: FileHandle | undefined
  let published = false
  try {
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
    if (published) throw new StateReplacementUncertainError(error)
    throw durabilityError('atomic state replacement', error)
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined)
    if (!published) await unlink(temporaryPath).catch(() => undefined)
  }
}

async function acquireWriterLock(repositoryPath: string): Promise<HeldWriterLock> {
  const lockPath = join(repositoryPath, LOCK_FILENAME)
  const token = randomUUID()
  let handle: FileHandle | undefined
  try {
    handle = await open(
      lockPath,
      constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY | constants.O_NOFOLLOW,
      FILE_MODE,
    )
    const record = `${JSON.stringify({ schema: LOCK_SCHEMA, token, pid: process.pid })}\n`
    await handle.writeFile(record)
    await handle.sync()
    await syncDirectory(repositoryPath)
    return { token, handle, metadata: await handle.stat() }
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
    const record = JSON.parse(await inspection.readFile({ encoding: 'utf8' })) as unknown
    if (
      !sameFile(metadata, writerLock.metadata) ||
      !isObject(record) ||
      record['schema'] !== LOCK_SCHEMA ||
      record['token'] !== writerLock.token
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

function encodeState(state: PersistedState): Uint8Array {
  const canonical = {
    schema: STATE_SCHEMA,
    identity: cloneIdentity(state.identity),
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
  const lease = validateLease(value['lease'], lastFencingToken)
  return {
    schema: STATE_SCHEMA,
    identity,
    generation,
    lastFencingToken,
    lease,
    records,
    outbox,
  }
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

function validateLease(value: unknown, lastFencingToken: number): PersistedLease | null {
  if (value === null) return null
  if (!isObject(value)) throw new AccessError('DURABILITY_ERROR', 'lease is invalid')
  const coreRepositoryId = value['coreRepositoryId']
  const holderId = value['holderId']
  const fencingToken = requireNonNegativeInteger(value['fencingToken'], 'fencing token')
  const expiresAt = value['expiresAt']
  if (
    typeof coreRepositoryId !== 'string' ||
    typeof holderId !== 'string' ||
    fencingToken < 1 ||
    fencingToken > lastFencingToken ||
    typeof expiresAt !== 'string'
  ) {
    throw new AccessError('DURABILITY_ERROR', 'lease fields are invalid')
  }
  assertNonEmpty(coreRepositoryId, 'core repository ID')
  assertNonEmpty(holderId, 'lease holder ID')
  requireInstant(expiresAt, 'lease expiry')
  return { coreRepositoryId, holderId, fencingToken, expiresAt }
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

function publicLease(lease: PersistedLease): CoordinatorLease {
  return { ...lease, fencingToken: lease.fencingToken as FencingToken }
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

function requireFutureInstant(value: string, now: Date): string {
  const instant = requireInstant(value, 'lease expiry')
  if (instant <= now.getTime()) {
    throw new AccessError('DURABILITY_ERROR', 'lease expiry must be in the future')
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

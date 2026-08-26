import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { afterEach, describe, expect, it } from 'vitest'

import {
  LocalNamespaceRepository,
  NamespaceAccess,
  namespaceId,
  principalId,
  type AccessDatabaseIdentity,
  type LocalNamespaceRepositoryLimits,
  type NamespaceRecord,
} from '../src/index.js'

const alice = principalId('alice')
const identity: AccessDatabaseIdentity = {
  coreRepositoryId: 'core-test',
  databaseId: 'access-test-db',
  epoch: { sequence: 1, nonce: '00112233445566778899aabbccddeeff' },
}
const limits: LocalNamespaceRepositoryLimits = {
  maxStateBytes: 4 * 1024 * 1024,
  maxNamespaces: 1_000,
  maxOutboxRecords: 5_000,
  maxMutationDurationMs: 5_000,
  maxLeaseDurationMs: 120_000,
}
const temporaryRoots: string[] = []

afterEach(async () => {
  await Promise.all(
    temporaryRoots.splice(0).map((path) => rm(path, { force: true, recursive: true })),
  )
})

async function repositoryPath(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), 'refgraph-access-local-test.'))
  temporaryRoots.push(root)
  return join(root, 'repository')
}

function future(now: Date, milliseconds = 60_000): string {
  return new Date(now.getTime() + milliseconds).toISOString()
}

describe('LocalNamespaceRepository', () => {
  it('reopens exact records and atomic outbox history with a monotonic fencing token', async () => {
    const path = await repositoryPath()
    const now = new Date('2026-08-26T08:00:00.000Z')
    const repository = await LocalNamespaceRepository.create(path, identity, {
      limits,
      now: () => now,
    })
    await expect(
      repository.acquireCoordinatorLease({
        coreRepositoryId: 'foreign-core',
        holderId: 'wrong-composition',
        expiresAt: future(now),
      }),
    ).rejects.toMatchObject({ code: 'DATABASE_IDENTITY_MISMATCH' })
    const lease = await repository.acquireCoordinatorLease({
      coreRepositoryId: 'core-test',
      holderId: 'writer-one',
      expiresAt: future(now),
    })
    let sequence = 0
    const access = new NamespaceAccess(repository, {
      fencingToken: lease.fencingToken,
      createId: () => namespaceId(`ns_${++sequence}`),
    })

    const root = await access.provisionUserRoot(alice)
    const child = await access.createNamespace(alice, root.id, { slug: 'draft' })
    const renamed = await access.rename(alice, child.id, 'accepted')

    expect(root.revision).toBe(1)
    expect(renamed.revision).toBe(2)
    expect(await repository.readOutbox()).toMatchObject([
      { generation: 1, previousRevision: null, revision: 1, kind: 'namespace_created' },
      { generation: 2, previousRevision: null, revision: 1, kind: 'namespace_created' },
      { generation: 3, previousRevision: 1, revision: 2, kind: 'namespace_renamed' },
    ])

    await repository.releaseCoordinatorLease(lease.fencingToken, 'writer-one')
    await repository.close()

    const reopened = await LocalNamespaceRepository.open(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
      now: () => now,
    })
    await expect(reopened.get(child.id)).resolves.toMatchObject({ slug: 'accepted', revision: 2 })
    await expect(reopened.readOutbox(1)).resolves.toHaveLength(2)

    const nextLease = await reopened.acquireCoordinatorLease({
      coreRepositoryId: 'core-test',
      holderId: 'writer-two',
      expiresAt: future(now),
    })
    expect(nextLease.fencingToken.value).toBeGreaterThan(lease.fencingToken.value)

    const staleAccess = new NamespaceAccess(reopened, { fencingToken: lease.fencingToken })
    await expect(staleAccess.rename(alice, child.id, 'stale')).rejects.toMatchObject({
      code: 'FENCED_WRITER',
    })
    const currentAccess = new NamespaceAccess(reopened, { fencingToken: nextLease.fencingToken })
    await expect(currentAccess.rename(alice, child.id, 'current')).resolves.toMatchObject({
      revision: 3,
    })
    await reopened.releaseCoordinatorLease(nextLease.fencingToken, 'writer-two')
    await reopened.close()
  })

  it('rejects a second local writer and releases only the owned lock', async () => {
    const path = await repositoryPath()
    const first = await LocalNamespaceRepository.create(path, identity, { limits })

    await expect(
      LocalNamespaceRepository.open(path, {
        expectedIdentity: identity,
        expectedLimits: limits,
      }),
    ).rejects.toMatchObject({ code: 'REPOSITORY_BUSY' })

    const activeInspection = await LocalNamespaceRepository.inspectRecovery(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    expect(activeInspection).toMatchObject({
      writerLock: { state: 'active' },
      mutationMarker: { present: false },
      recoverable: false,
    })
    await expect(
      LocalNamespaceRepository.recover(path, {
        expectedIdentity: identity,
        expectedLimits: limits,
        expectedWriterLockToken: activeInspection.writerLock.token!,
        quarantineReference: 'quarantine:active-writer',
        coreIntegrityReference: 'core-fsck:active-writer',
        reconciliationReference: 'reconcile:active-writer',
      }),
    ).rejects.toMatchObject({ code: 'REPOSITORY_BUSY' })

    await first.close()
    const second = await LocalNamespaceRepository.open(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    await second.close()
  })

  it('commits one CAS winner with its outbox record and rejects the stale revision', async () => {
    const path = await repositoryPath()
    const now = new Date('2026-08-26T08:00:00.000Z')
    const repository = await LocalNamespaceRepository.create(path, identity, {
      limits,
      now: () => now,
    })
    const lease = await repository.acquireCoordinatorLease({
      coreRepositoryId: 'core-test',
      holderId: 'writer',
      expiresAt: future(now),
    })
    let sequence = 0
    const access = new NamespaceAccess(repository, {
      fencingToken: lease.fencingToken,
      createId: () => namespaceId(`ns_${++sequence}`),
    })
    const root = await access.provisionUserRoot(alice)
    const child = await access.createNamespace(alice, root.id, { slug: 'one' })
    const winner: NamespaceRecord = { ...child, slug: 'winner', revision: 2 }
    const stale: NamespaceRecord = { ...child, slug: 'stale', revision: 2 }

    await repository.compareAndSwap(1, winner, {
      kind: 'namespace_renamed',
      fencingToken: lease.fencingToken,
    })
    await expect(
      repository.compareAndSwap(1, stale, {
        kind: 'namespace_renamed',
        fencingToken: lease.fencingToken,
      }),
    ).rejects.toMatchObject({ code: 'REVISION_CONFLICT' })

    await expect(repository.get(child.id)).resolves.toMatchObject({ slug: 'winner', revision: 2 })
    const events = await repository.readOutbox()
    expect(events).toHaveLength(3)
    expect(events.at(-1)).toMatchObject({
      previousRevision: 1,
      revision: 2,
      kind: 'namespace_renamed',
      record: { slug: 'winner' },
    })
    await repository.releaseCoordinatorLease(lease.fencingToken, 'writer')
    await repository.close()
  })

  it('leaves both namespace state and outbox unchanged when atomic replacement fails', async () => {
    const path = await repositoryPath()
    const now = new Date('2026-08-26T08:00:00.000Z')
    let failReplacement = false
    const repository = await LocalNamespaceRepository.create(path, identity, {
      limits,
      now: () => now,
      beforeStateReplace: () => {
        if (failReplacement) throw new Error('injected replacement failure')
      },
    })
    const lease = await repository.acquireCoordinatorLease({
      coreRepositoryId: 'core-test',
      holderId: 'writer',
      expiresAt: future(now),
    })
    let sequence = 0
    const access = new NamespaceAccess(repository, {
      fencingToken: lease.fencingToken,
      createId: () => namespaceId(`ns_${++sequence}`),
    })
    const root = await access.provisionUserRoot(alice)
    const child = await access.createNamespace(alice, root.id, { slug: 'before' })
    const beforeBytes = await readFile(join(path, 'state.json'))

    failReplacement = true
    await expect(access.rename(alice, child.id, 'after')).rejects.toMatchObject({
      code: 'DURABILITY_ERROR',
    })
    expect(await readFile(join(path, 'state.json'))).toEqual(beforeBytes)
    await expect(repository.get(child.id)).resolves.toMatchObject({ slug: 'before', revision: 1 })
    await expect(repository.readOutbox()).resolves.toHaveLength(2)

    failReplacement = false
    await repository.releaseCoordinatorLease(lease.fencingToken, 'writer')
    await repository.close()
    const reopened = await LocalNamespaceRepository.open(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    await expect(reopened.get(child.id)).resolves.toMatchObject({ slug: 'before', revision: 1 })
    await expect(reopened.readOutbox()).resolves.toHaveLength(2)
    await reopened.close()
  })

  it('fences the open repository when failure occurs after atomic rename', async () => {
    const path = await repositoryPath()
    const now = new Date('2026-08-26T08:00:00.000Z')
    let failAfterRename = false
    const repository = await LocalNamespaceRepository.create(path, identity, {
      limits,
      now: () => now,
      afterStateRename: () => {
        if (failAfterRename) throw new Error('injected post-rename failure')
      },
    })
    const lease = await repository.acquireCoordinatorLease({
      coreRepositoryId: identity.coreRepositoryId,
      holderId: 'writer',
      expiresAt: future(now),
    })
    let sequence = 0
    const access = new NamespaceAccess(repository, {
      fencingToken: lease.fencingToken,
      createId: () => namespaceId(`ns_${++sequence}`),
    })
    const root = await access.provisionUserRoot(alice)
    const child = await access.createNamespace(alice, root.id, { slug: 'before' })

    failAfterRename = true
    await expect(access.rename(alice, child.id, 'after')).rejects.toMatchObject({
      code: 'RECOVERY_REQUIRED',
    })
    await expect(repository.get(child.id)).rejects.toMatchObject({ code: 'RECOVERY_REQUIRED' })

    failAfterRename = false
    await repository.close()
    const inspection = await LocalNamespaceRepository.inspectRecovery(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    expect(inspection).toMatchObject({
      writerLock: { state: 'absent' },
      mutationMarker: { present: true },
      recoverable: true,
    })
    await LocalNamespaceRepository.recover(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
      expectedMutationOperationId: inspection.mutationMarker.operationId!,
      quarantineReference: 'quarantine:test-post-rename',
      coreIntegrityReference: 'core-fsck:test-post-rename',
      reconciliationReference: 'reconcile:test-post-rename',
    })
    const reopened = await LocalNamespaceRepository.open(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    await expect(reopened.get(child.id)).resolves.toMatchObject({ slug: 'after', revision: 2 })
    await expect(reopened.readOutbox()).resolves.toHaveLength(3)
    await reopened.close()
  })

  it('persists and enforces namespace, outbox, state-byte, and lease-duration limits', async () => {
    const now = new Date('2026-08-26T08:00:00.000Z')

    const namespacePath = await repositoryPath()
    const namespaceLimits = { ...limits, maxNamespaces: 1 }
    const namespaceRepository = await LocalNamespaceRepository.create(namespacePath, identity, {
      limits: namespaceLimits,
      now: () => now,
    })
    const namespaceLease = await namespaceRepository.acquireCoordinatorLease({
      coreRepositoryId: identity.coreRepositoryId,
      holderId: 'namespace-limit',
      expiresAt: future(now),
    })
    const namespaceAccess = new NamespaceAccess(namespaceRepository, {
      fencingToken: namespaceLease.fencingToken,
      createId: (() => {
        let sequence = 0
        return () => namespaceId(`ns_limit_${++sequence}`)
      })(),
    })
    const namespaceRoot = await namespaceAccess.provisionUserRoot(alice)
    await expect(
      namespaceAccess.createNamespace(alice, namespaceRoot.id, { slug: 'overflow' }),
    ).rejects.toMatchObject({ code: 'OPERATING_LIMIT_EXCEEDED' })
    await namespaceRepository.releaseCoordinatorLease(
      namespaceLease.fencingToken,
      'namespace-limit',
    )
    await namespaceRepository.close()

    const outboxPath = await repositoryPath()
    const outboxLimits = { ...limits, maxOutboxRecords: 1 }
    const outboxRepository = await LocalNamespaceRepository.create(outboxPath, identity, {
      limits: outboxLimits,
      now: () => now,
    })
    const outboxLease = await outboxRepository.acquireCoordinatorLease({
      coreRepositoryId: identity.coreRepositoryId,
      holderId: 'outbox-limit',
      expiresAt: future(now),
    })
    let outboxSequence = 0
    const outboxAccess = new NamespaceAccess(outboxRepository, {
      fencingToken: outboxLease.fencingToken,
      createId: () => namespaceId(`ns_outbox_${++outboxSequence}`),
    })
    const outboxRoot = await outboxAccess.provisionUserRoot(alice)
    await expect(
      outboxAccess.createNamespace(alice, outboxRoot.id, { slug: 'overflow' }),
    ).rejects.toMatchObject({ code: 'OPERATING_LIMIT_EXCEEDED' })
    await outboxRepository.releaseCoordinatorLease(outboxLease.fencingToken, 'outbox-limit')
    await outboxRepository.close()

    const bytePath = await repositoryPath()
    const byteLimits = { ...limits, maxStateBytes: 4_096 }
    const byteRepository = await LocalNamespaceRepository.create(bytePath, identity, {
      limits: byteLimits,
      now: () => now,
    })
    const byteLease = await byteRepository.acquireCoordinatorLease({
      coreRepositoryId: identity.coreRepositoryId,
      holderId: 'byte-limit',
      expiresAt: future(now),
    })
    let byteSequence = 0
    const byteAccess = new NamespaceAccess(byteRepository, {
      fencingToken: byteLease.fencingToken,
      createId: () => namespaceId(`ns_byte_${++byteSequence}`),
    })
    const byteRoot = await byteAccess.provisionUserRoot(alice)
    let byteLimitReached = false
    for (let index = 0; index < 100; index += 1) {
      try {
        await byteAccess.createNamespace(alice, byteRoot.id, { slug: `child-${String(index)}` })
      } catch (error) {
        expect(error).toMatchObject({ code: 'OPERATING_LIMIT_EXCEEDED' })
        byteLimitReached = true
        break
      }
    }
    expect(byteLimitReached).toBe(true)
    await byteRepository.releaseCoordinatorLease(byteLease.fencingToken, 'byte-limit')
    await byteRepository.close()

    const leasePath = await repositoryPath()
    const leaseLimits = { ...limits, maxLeaseDurationMs: 1_000 }
    const leaseRepository = await LocalNamespaceRepository.create(leasePath, identity, {
      limits: leaseLimits,
      now: () => now,
    })
    await expect(
      leaseRepository.acquireCoordinatorLease({
        coreRepositoryId: identity.coreRepositoryId,
        holderId: 'lease-limit',
        expiresAt: future(now, 1_001),
      }),
    ).rejects.toMatchObject({ code: 'OPERATING_LIMIT_EXCEEDED' })
    const boundedLease = await leaseRepository.acquireCoordinatorLease({
      coreRepositoryId: identity.coreRepositoryId,
      holderId: 'lease-limit',
      expiresAt: future(now, 1_000),
    })
    await leaseRepository.releaseCoordinatorLease(boundedLease.fencingToken, 'lease-limit')
    await leaseRepository.close()
  })

  it('persists a recovery marker and fences reopen after mutation duration overrun', async () => {
    const path = await repositoryPath()
    const now = new Date('2026-08-26T08:00:00.000Z')
    const durationLimits = { ...limits, maxMutationDurationMs: 10 }
    let monotonicTime = 0
    let overrun = false
    const repository = await LocalNamespaceRepository.create(path, identity, {
      limits: durationLimits,
      now: () => now,
      monotonicNow: () => monotonicTime,
      afterStateRename: () => {
        if (overrun) monotonicTime = 11
      },
    })
    const lease = await repository.acquireCoordinatorLease({
      coreRepositoryId: identity.coreRepositoryId,
      holderId: 'duration-writer',
      expiresAt: future(now),
    })
    let sequence = 0
    const access = new NamespaceAccess(repository, {
      fencingToken: lease.fencingToken,
      createId: () => namespaceId(`ns_duration_${++sequence}`),
    })
    const root = await access.provisionUserRoot(alice)
    const child = await access.createNamespace(alice, root.id, { slug: 'before' })

    overrun = true
    await expect(access.rename(alice, child.id, 'after')).rejects.toMatchObject({
      code: 'RECOVERY_REQUIRED',
    })
    await repository.close()
    await expect(
      LocalNamespaceRepository.open(path, {
        expectedIdentity: identity,
        expectedLimits: durationLimits,
      }),
    ).rejects.toMatchObject({ code: 'RECOVERY_REQUIRED' })

    const inspection = await LocalNamespaceRepository.inspectRecovery(path, {
      expectedIdentity: identity,
      expectedLimits: durationLimits,
    })
    const receipt = await LocalNamespaceRepository.recover(path, {
      expectedIdentity: identity,
      expectedLimits: durationLimits,
      expectedMutationOperationId: inspection.mutationMarker.operationId!,
      quarantineReference: 'quarantine:duration-overrun',
      coreIntegrityReference: 'core-fsck:duration-overrun',
      reconciliationReference: 'reconcile:duration-overrun',
    })
    expect(receipt).toMatchObject({
      clearedStaleWriterLock: false,
      clearedMutationMarker: true,
    })
    const reopened = await LocalNamespaceRepository.open(path, {
      expectedIdentity: identity,
      expectedLimits: durationLimits,
    })
    await expect(reopened.get(child.id)).resolves.toMatchObject({ slug: 'after', revision: 2 })
    await reopened.close()
  })

  it('recovers only a provably stale exact writer lock with offline evidence', async () => {
    const path = await repositoryPath()
    const repository = await LocalNamespaceRepository.create(path, identity, { limits })
    await repository.close()
    const staleToken = '11111111-1111-4111-8111-111111111111'
    await writeFile(
      join(path, 'writer.lock'),
      `${JSON.stringify({
        schema: 'refgraph-access/local-writer-lock/v1',
        token: staleToken,
        pid: 1,
        bootId: '00000000-0000-0000-0000-000000000000',
        processStartTicks: '1',
      })}\n`,
      { flag: 'wx', mode: 0o600 },
    )

    const inspection = await LocalNamespaceRepository.inspectRecovery(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    expect(inspection).toMatchObject({
      writerLock: { state: 'stale', token: staleToken },
      mutationMarker: { present: false },
      recoverable: true,
    })
    await expect(
      LocalNamespaceRepository.recover(path, {
        expectedIdentity: identity,
        expectedLimits: limits,
        expectedWriterLockToken: '22222222-2222-4222-8222-222222222222',
        quarantineReference: 'quarantine:stale-lock',
        coreIntegrityReference: 'core-fsck:stale-lock',
        reconciliationReference: 'reconcile:stale-lock',
      }),
    ).rejects.toMatchObject({ code: 'RECOVERY_REQUIRED' })
    const receipt = await LocalNamespaceRepository.recover(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
      expectedWriterLockToken: staleToken,
      quarantineReference: 'quarantine:stale-lock',
      coreIntegrityReference: 'core-fsck:stale-lock',
      reconciliationReference: 'reconcile:stale-lock',
    })
    expect(receipt).toMatchObject({
      clearedStaleWriterLock: true,
      clearedMutationMarker: false,
    })
    const reopened = await LocalNamespaceRepository.open(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    await reopened.close()
  })

  it('fails closed when writer liveness cannot be proved', async () => {
    const path = await repositoryPath()
    const repository = await LocalNamespaceRepository.create(path, identity, { limits })
    await repository.close()
    await writeFile(join(path, 'writer.lock'), '{"schema":"corrupt"}\n', {
      flag: 'wx',
      mode: 0o600,
    })

    const inspection = await LocalNamespaceRepository.inspectRecovery(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    expect(inspection).toMatchObject({
      writerLock: { state: 'unknown' },
      recoverable: false,
    })
    await expect(
      LocalNamespaceRepository.recover(path, {
        expectedIdentity: identity,
        expectedLimits: limits,
        quarantineReference: 'quarantine:unknown-lock',
        coreIntegrityReference: 'core-fsck:unknown-lock',
        reconciliationReference: 'reconcile:unknown-lock',
      }),
    ).rejects.toMatchObject({ code: 'RECOVERY_REQUIRED' })
  })

  it('rebinds a verified closed backup to a fresh external-ledger epoch', async () => {
    const path = await repositoryPath()
    const now = new Date('2026-08-26T08:00:00.000Z')
    const repository = await LocalNamespaceRepository.create(path, identity, {
      limits,
      now: () => now,
    })
    const oldLease = await repository.acquireCoordinatorLease({
      coreRepositoryId: identity.coreRepositoryId,
      holderId: 'pre-restore',
      expiresAt: future(now),
    })
    let sequence = 0
    const access = new NamespaceAccess(repository, {
      fencingToken: oldLease.fencingToken,
      createId: () => namespaceId(`ns_restore_${++sequence}`),
    })
    const root = await access.provisionUserRoot(alice)
    const child = await access.createNamespace(alice, root.id, { slug: 'before' })
    await repository.releaseCoordinatorLease(oldLease.fencingToken, 'pre-restore')
    await repository.close()

    const snapshot = await LocalNamespaceRepository.inspectClosedSnapshot(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    expect(snapshot.stateSha256).toMatch(/^sha256:[0-9a-f]{64}$/u)
    const restoredIdentity: AccessDatabaseIdentity = {
      ...identity,
      epoch: { sequence: 2, nonce: 'ffeeddccbbaa99887766554433221100' },
    }
    const restoreRequest = {
      expectedIdentity: identity,
      expectedLimits: limits,
      expectedStateSha256: snapshot.stateSha256,
      newIdentity: restoredIdentity,
      epochLedgerEntry: {
        coreRepositoryId: identity.coreRepositoryId,
        accessDatabaseId: identity.databaseId,
        epoch: restoredIdentity.epoch,
        priorEntryHash: `sha256:${'a'.repeat(64)}`,
        entryHash: `sha256:${'b'.repeat(64)}`,
        actionId: 'restore:test-epoch-rebind',
      },
      backupReference: 'backup:test-epoch-rebind',
      quarantineReference: 'quarantine:test-epoch-rebind',
      coreIntegrityReference: 'core-fsck:test-epoch-rebind',
      reconciliationReference: 'reconcile:test-epoch-rebind',
    } as const
    await expect(
      LocalNamespaceRepository.rebindRestoredEpoch(path, {
        ...restoreRequest,
        epochLedgerEntry: {
          ...restoreRequest.epochLedgerEntry,
          accessDatabaseId: 'foreign-access-database',
        },
      }),
    ).rejects.toMatchObject({ code: 'RECOVERY_REQUIRED' })
    await expect(
      LocalNamespaceRepository.rebindRestoredEpoch(path, {
        ...restoreRequest,
        expectedStateSha256: `sha256:${'c'.repeat(64)}`,
      }),
    ).rejects.toMatchObject({ code: 'RECOVERY_REQUIRED' })
    const receipt = await LocalNamespaceRepository.rebindRestoredEpoch(path, restoreRequest)
    expect(receipt).toMatchObject({
      previousIdentity: identity,
      newIdentity: restoredIdentity,
      previousStateSha256: snapshot.stateSha256,
      epochLedgerEntryHash: `sha256:${'b'.repeat(64)}`,
    })

    await expect(
      LocalNamespaceRepository.open(path, {
        expectedIdentity: identity,
        expectedLimits: limits,
      }),
    ).rejects.toMatchObject({ code: 'DATABASE_IDENTITY_MISMATCH' })
    const reboundSnapshot = await LocalNamespaceRepository.inspectClosedSnapshot(path, {
      expectedIdentity: restoredIdentity,
      expectedLimits: limits,
    })
    expect(reboundSnapshot.stateSha256).toBe(receipt.newStateSha256)

    const reopened = await LocalNamespaceRepository.open(path, {
      expectedIdentity: restoredIdentity,
      expectedLimits: limits,
      now: () => now,
    })
    const newLease = await reopened.acquireCoordinatorLease({
      coreRepositoryId: restoredIdentity.coreRepositoryId,
      holderId: 'post-restore',
      expiresAt: future(now),
    })
    const staleAccess = new NamespaceAccess(reopened, { fencingToken: oldLease.fencingToken })
    await expect(staleAccess.rename(alice, child.id, 'stale')).rejects.toMatchObject({
      code: 'FENCED_WRITER',
    })
    const currentAccess = new NamespaceAccess(reopened, { fencingToken: newLease.fencingToken })
    await expect(currentAccess.rename(alice, child.id, 'after')).resolves.toMatchObject({
      revision: 2,
    })
    await reopened.releaseCoordinatorLease(newLease.fencingToken, 'post-restore')
    await reopened.close()
  })

  it('fences an expired lease and persists a newer token', async () => {
    const path = await repositoryPath()
    let now = new Date('2026-08-26T08:00:00.000Z')
    const repository = await LocalNamespaceRepository.create(path, identity, {
      limits,
      now: () => now,
    })
    const first = await repository.acquireCoordinatorLease({
      coreRepositoryId: 'core-test',
      holderId: 'writer-one',
      expiresAt: future(now, 1_000),
    })
    const access = new NamespaceAccess(repository, {
      fencingToken: first.fencingToken,
      createId: () => namespaceId('ns_root'),
    })
    await access.provisionUserRoot(alice)

    now = new Date(now.getTime() + 1_001)
    await expect(
      access.createNamespace(alice, namespaceId('ns_root'), { slug: 'stale' }),
    ).rejects.toMatchObject({ code: 'FENCED_WRITER' })

    const second = await repository.acquireCoordinatorLease({
      coreRepositoryId: 'core-test',
      holderId: 'writer-two',
      expiresAt: future(now),
    })
    expect(second.fencingToken.value).toBeGreaterThan(first.fencingToken.value)
    const current = new NamespaceAccess(repository, {
      fencingToken: second.fencingToken,
      createId: () => namespaceId('ns_current'),
    })
    await expect(
      current.createNamespace(alice, namespaceId('ns_root'), { slug: 'current' }),
    ).resolves.toMatchObject({ revision: 1 })
    await repository.releaseCoordinatorLease(second.fencingToken, 'writer-two')
    await repository.close()
  })

  it('fails closed when the expected database epoch does not match', async () => {
    const path = await repositoryPath()
    const repository = await LocalNamespaceRepository.create(path, identity, { limits })
    await repository.close()

    await expect(
      LocalNamespaceRepository.open(path, {
        expectedIdentity: {
          coreRepositoryId: identity.coreRepositoryId,
          databaseId: identity.databaseId,
          epoch: { sequence: 2, nonce: 'ffeeddccbbaa99887766554433221100' },
        },
        expectedLimits: limits,
      }),
    ).rejects.toMatchObject({ code: 'DATABASE_IDENTITY_MISMATCH' })

    await expect(
      LocalNamespaceRepository.open(path, {
        expectedIdentity: identity,
        expectedLimits: { ...limits, maxNamespaces: limits.maxNamespaces - 1 },
      }),
    ).rejects.toMatchObject({ code: 'OPERATING_LIMIT_MISMATCH' })

    const reopened = await LocalNamespaceRepository.open(path, {
      expectedIdentity: identity,
      expectedLimits: limits,
    })
    await reopened.close()
  })
})

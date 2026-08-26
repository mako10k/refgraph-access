import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { afterEach, describe, expect, it } from 'vitest'

import {
  LocalNamespaceRepository,
  NamespaceAccess,
  namespaceId,
  principalId,
  type AccessDatabaseIdentity,
  type NamespaceRecord,
} from '../src/index.js'

const alice = principalId('alice')
const identity: AccessDatabaseIdentity = {
  coreRepositoryId: 'core-test',
  databaseId: 'access-test-db',
  epoch: { sequence: 1, nonce: '00112233445566778899aabbccddeeff' },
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
    const repository = await LocalNamespaceRepository.create(path, identity, { now: () => now })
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
      now: () => now,
    })
    await expect(reopened.get(child.id)).resolves.toMatchObject({ slug: 'accepted', revision: 2 })
    await expect(reopened.readOutbox(1)).resolves.toHaveLength(2)

    const nextLease = await reopened.acquireCoordinatorLease({
      coreRepositoryId: 'core-test',
      holderId: 'writer-two',
      expiresAt: future(now),
    })
    expect(nextLease.fencingToken).toBeGreaterThan(lease.fencingToken)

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
    const first = await LocalNamespaceRepository.create(path, identity)

    await expect(LocalNamespaceRepository.open(path)).rejects.toMatchObject({
      code: 'REPOSITORY_BUSY',
    })

    await first.close()
    const second = await LocalNamespaceRepository.open(path, { expectedIdentity: identity })
    await second.close()
  })

  it('commits one CAS winner with its outbox record and rejects the stale revision', async () => {
    const path = await repositoryPath()
    const now = new Date('2026-08-26T08:00:00.000Z')
    const repository = await LocalNamespaceRepository.create(path, identity, { now: () => now })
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
    const reopened = await LocalNamespaceRepository.open(path, { expectedIdentity: identity })
    await expect(reopened.get(child.id)).resolves.toMatchObject({ slug: 'before', revision: 1 })
    await expect(reopened.readOutbox()).resolves.toHaveLength(2)
    await reopened.close()
  })

  it('fences the open repository when failure occurs after atomic rename', async () => {
    const path = await repositoryPath()
    const now = new Date('2026-08-26T08:00:00.000Z')
    let failAfterRename = false
    const repository = await LocalNamespaceRepository.create(path, identity, {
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
      code: 'DURABILITY_ERROR',
    })
    await expect(repository.get(child.id)).rejects.toMatchObject({ code: 'DURABILITY_ERROR' })

    failAfterRename = false
    await repository.close()
    const reopened = await LocalNamespaceRepository.open(path, { expectedIdentity: identity })
    await expect(reopened.get(child.id)).resolves.toMatchObject({ slug: 'after', revision: 2 })
    await expect(reopened.readOutbox()).resolves.toHaveLength(3)
    await reopened.close()
  })

  it('fences an expired lease and persists a newer token', async () => {
    const path = await repositoryPath()
    let now = new Date('2026-08-26T08:00:00.000Z')
    const repository = await LocalNamespaceRepository.create(path, identity, { now: () => now })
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
    expect(second.fencingToken).toBeGreaterThan(first.fencingToken)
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
    const repository = await LocalNamespaceRepository.create(path, identity)
    await repository.close()

    await expect(
      LocalNamespaceRepository.open(path, {
        expectedIdentity: {
          coreRepositoryId: identity.coreRepositoryId,
          databaseId: identity.databaseId,
          epoch: { sequence: 2, nonce: 'ffeeddccbbaa99887766554433221100' },
        },
      }),
    ).rejects.toMatchObject({ code: 'DATABASE_IDENTITY_MISMATCH' })

    const reopened = await LocalNamespaceRepository.open(path, { expectedIdentity: identity })
    await reopened.close()
  })
})

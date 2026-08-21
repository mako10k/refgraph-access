import { describe, expect, it } from 'vitest'

import {
  AccessError,
  MemoryNamespaceRepository,
  NamespaceAccess,
  namespaceId,
  principalId,
  type NamespaceID,
} from '../src/index.js'

const alice = principalId('alice')
const bob = principalId('bob')
const manager = principalId('manager')

function fixture(now = new Date('2026-08-21T00:00:00.000Z')): {
  readonly access: NamespaceAccess
  readonly advance: (milliseconds: number) => void
} {
  let current = now
  let sequence = 0
  return {
    access: new NamespaceAccess(new MemoryNamespaceRepository(), {
      now: () => current,
      createId: () => namespaceId(`ns_${++sequence}`),
    }),
    advance: (milliseconds) => {
      current = new Date(current.getTime() + milliseconds)
    },
  }
}

describe('NamespaceAccess', () => {
  it('provisions a stable user root and resolves user: relative to the caller', async () => {
    const { access } = fixture()
    const root = await access.provisionUserRoot(alice)
    const sameRoot = await access.provisionUserRoot(alice)
    const research = await access.createNamespace(alice, root.id, { slug: 'research' })

    expect(sameRoot.id).toBe(root.id)
    await expect(access.resolve(alice, 'user:/research')).resolves.toMatchObject({
      id: research.id,
    })
    await expect(access.resolve(bob, 'user:/research')).rejects.toMatchObject({
      code: 'NAMESPACE_NOT_FOUND',
    })
  })

  it('keeps stable identity when an alias is renamed', async () => {
    const { access } = fixture()
    const root = await access.provisionUserRoot(alice)
    const child = await access.createNamespace(alice, root.id, { slug: 'old-name' })

    const renamed = await access.rename(alice, child.id, 'new-name')

    expect(renamed.id).toBe(child.id)
    expect(await access.alias(child.id)).toBe('user:/new-name')
    await expect(access.resolve(alice, 'user:/old-name')).rejects.toMatchObject({
      code: 'NAMESPACE_NOT_FOUND',
    })
  })

  it('shares project namespaces by grants and hides denied namespaces', async () => {
    const { access } = fixture()
    const root = await access.createProjectRoot('sealgraph', manager, [
      { principal: manager, permissions: ['read', 'write', 'query', 'manage_namespace'] },
      { principal: alice, permissions: ['read', 'query'] },
    ])
    const design = await access.createNamespace(manager, root.id, { slug: 'design' })

    await expect(access.resolve(alice, 'project:sealgraph/design', 'query')).resolves.toMatchObject(
      {
        id: design.id,
      },
    )
    await expect(access.resolve(bob, 'project:sealgraph/design')).rejects.toMatchObject({
      code: 'NAMESPACE_NOT_FOUND',
    })
    expect((await access.listVisible(bob)).map((entry) => entry.alias)).toEqual([])
  })

  it('allows restricted children to narrow but never expand parent authority', async () => {
    const { access } = fixture()
    const root = await access.createProjectRoot('project', manager, [
      { principal: manager, permissions: ['read', 'manage_namespace'] },
      { principal: alice, permissions: ['read'] },
    ])
    const privateChild = await access.createNamespace(manager, root.id, {
      slug: 'private',
      accessPolicy: 'restricted',
      grants: [{ principal: manager, permissions: ['read', 'manage_namespace'] }],
    })

    await expect(access.resolve(alice, 'project:project/private')).rejects.toMatchObject({
      code: 'NAMESPACE_NOT_FOUND',
    })
    await expect(
      access.createNamespace(manager, root.id, {
        slug: 'invalid',
        accessPolicy: 'restricted',
        grants: [{ principal: alice, permissions: ['write'] }],
      }),
    ).rejects.toMatchObject({ code: 'INVALID_GRANT' })
    await expect(access.resolve(manager, 'project:project/private')).resolves.toMatchObject({
      id: privateChild.id,
    })
  })

  it('expires without read renewal and supports explicit renew and promote', async () => {
    const { access, advance } = fixture()
    const root = await access.provisionUserRoot(alice)
    const scratch = await access.createNamespace(alice, root.id, {
      slug: 'scratch',
      lifecycle: { kind: 'ephemeral', ttlMs: 1000 },
    })

    await access.resolve(alice, 'user:/scratch')
    advance(1001)
    await expect(access.resolve(alice, 'user:/scratch')).rejects.toMatchObject({
      code: 'NAMESPACE_NOT_FOUND',
    })

    const renewed = await access.renew(alice, scratch.id, 2000)
    expect(renewed.lifecycle.kind).toBe('ephemeral')
    const promoted = await access.promote(alice, scratch.id)
    expect(promoted.lifecycle).toEqual({ kind: 'persistent' })
    advance(10_000)
    await expect(access.resolve(alice, 'user:/scratch')).resolves.toMatchObject({ id: scratch.id })
  })

  it('rejects conflicting sibling aliases and malformed paths', async () => {
    const { access } = fixture()
    const root = await access.provisionUserRoot(alice)
    await access.createNamespace(alice, root.id, { slug: 'one' })

    await expect(access.createNamespace(alice, root.id, { slug: 'one' })).rejects.toBeInstanceOf(
      AccessError,
    )
    await expect(access.resolve(alice, 'user:/bad//path')).rejects.toMatchObject({
      code: 'INVALID_ALIAS',
    })
  })

  it('fails closed for unknown namespace IDs', async () => {
    const { access } = fixture()
    const missing: NamespaceID = namespaceId('ns_missing')
    await expect(access.alias(missing)).rejects.toMatchObject({ code: 'NAMESPACE_NOT_FOUND' })
  })
})

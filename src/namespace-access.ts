import { randomUUID } from 'node:crypto'

import { AccessError } from './errors.js'
import {
  PERMISSIONS,
  type AccessOptions,
  type FencingToken,
  type Grant,
  type NamespaceID,
  type NamespaceLifecycle,
  type NamespaceMutationContext,
  type NamespaceMutationKind,
  type NamespaceRecord,
  type NamespaceRepository,
  type NamespaceView,
  type Permission,
  type PrincipalID,
} from './types.js'

const DAY_MS = 24 * 60 * 60 * 1000
const ALL_PERMISSIONS: ReadonlySet<Permission> = new Set(PERMISSIONS)

export function principalId(value: string): PrincipalID {
  if (value.length === 0) throw new AccessError('INVALID_ALIAS', 'principal ID must not be empty')
  return value as PrincipalID
}

export function namespaceId(value: string): NamespaceID {
  if (value.length === 0) throw new AccessError('INVALID_ALIAS', 'namespace ID must not be empty')
  return value as NamespaceID
}

export class NamespaceAccess {
  readonly #now: () => Date
  readonly #createId: () => NamespaceID
  readonly #defaultTtlMs: number
  readonly #maximumTtlMs: number
  readonly #fencingToken: FencingToken | undefined

  constructor(
    readonly repository: NamespaceRepository,
    options: AccessOptions = {},
  ) {
    this.#now = options.now ?? (() => new Date())
    this.#createId = options.createId ?? (() => namespaceId(`ns_${randomUUID()}`))
    this.#defaultTtlMs = options.defaultTtlMs ?? DAY_MS
    this.#maximumTtlMs = options.maximumTtlMs ?? 30 * DAY_MS
    this.#fencingToken = options.fencingToken
  }

  async provisionUserRoot(owner: PrincipalID): Promise<NamespaceRecord> {
    const existing = (await this.repository.list()).find(
      (record) => record.parentId === null && record.rootKind === 'user' && record.rootId === owner,
    )
    if (existing) return existing
    return this.#createRoot('user', owner, owner)
  }

  async createProjectRoot(
    projectId: string,
    actor: PrincipalID,
    grants: readonly Grant[],
  ): Promise<NamespaceRecord> {
    if (projectId.length === 0)
      throw new AccessError('INVALID_ALIAS', 'project ID must not be empty')
    if (
      (await this.repository.list()).some(
        (record) =>
          record.parentId === null && record.rootKind === 'project' && record.rootId === projectId,
      )
    ) {
      throw new AccessError('NAMESPACE_CONFLICT', `project root already exists: ${projectId}`)
    }
    const normalized = normalizeGrants(grants)
    if (!hasGrant(normalized, actor, 'manage_namespace')) {
      throw new AccessError('INVALID_GRANT', 'project creator must receive manage_namespace')
    }
    const record: NamespaceRecord = {
      id: this.#createId(),
      revision: 1,
      parentId: null,
      rootKind: 'project',
      rootId: projectId,
      slug: '',
      accessPolicy: 'restricted',
      lifecycle: { kind: 'persistent' },
      grants: normalized,
    }
    await this.repository.create(record, this.#mutationContext('namespace_created'))
    return record
  }

  async createNamespace(
    actor: PrincipalID,
    parentId: NamespaceID,
    input: {
      readonly slug: string
      readonly accessPolicy?: 'inherit' | 'restricted'
      readonly grants?: readonly Grant[]
      readonly lifecycle?:
        { readonly kind: 'persistent' } | { readonly kind: 'ephemeral'; readonly ttlMs?: number }
    },
  ): Promise<NamespaceRecord> {
    const parent = await this.#requireActive(parentId)
    await this.#requirePermission(actor, parent, 'manage_namespace')
    validateSlug(input.slug)
    const siblings = await this.#children(parent.id)
    if (siblings.some((child) => child.slug === input.slug)) {
      throw new AccessError('NAMESPACE_CONFLICT', `namespace slug already exists: ${input.slug}`)
    }
    const grants = normalizeGrants(input.grants ?? [])
    for (const grant of grants) {
      const parentPermissions = await this.#effectivePermissions(grant.principal, parent)
      if (grant.permissions.some((permission) => !parentPermissions.has(permission))) {
        throw new AccessError('INVALID_GRANT', 'child grant cannot exceed parent permissions')
      }
    }
    const record: NamespaceRecord = {
      id: this.#createId(),
      revision: 1,
      parentId: parent.id,
      rootKind: parent.rootKind,
      rootId: parent.rootId,
      slug: input.slug,
      accessPolicy: input.accessPolicy ?? 'inherit',
      lifecycle: this.#createLifecycle(input.lifecycle),
      grants,
    }
    await this.repository.create(record, this.#mutationContext('namespace_created'))
    return record
  }

  async rename(actor: PrincipalID, id: NamespaceID, slug: string): Promise<NamespaceRecord> {
    const record = await this.#requireActive(id)
    if (record.parentId === null) {
      throw new AccessError('INVALID_ALIAS', 'root namespace cannot be renamed')
    }
    await this.#requirePermission(actor, record, 'manage_namespace')
    validateSlug(slug)
    const siblings = await this.#children(record.parentId)
    if (siblings.some((sibling) => sibling.id !== id && sibling.slug === slug)) {
      throw new AccessError('NAMESPACE_CONFLICT', `namespace slug already exists: ${slug}`)
    }
    const renamed = { ...record, revision: record.revision + 1, slug }
    await this.repository.compareAndSwap(
      record.revision,
      renamed,
      this.#mutationContext('namespace_renamed'),
    )
    return renamed
  }

  async renew(
    actor: PrincipalID,
    id: NamespaceID,
    ttlMs = this.#defaultTtlMs,
  ): Promise<NamespaceRecord> {
    const record = await this.#require(id)
    await this.#requirePermission(actor, record, 'manage_namespace')
    if (record.lifecycle.kind !== 'ephemeral') {
      throw new AccessError('INVALID_LIFECYCLE', 'only ephemeral namespaces can be renewed')
    }
    const renewed = {
      ...record,
      revision: record.revision + 1,
      lifecycle: this.#ephemeralLifecycle(ttlMs),
    }
    await this.repository.compareAndSwap(
      record.revision,
      renewed,
      this.#mutationContext('namespace_renewed'),
    )
    return renewed
  }

  async promote(actor: PrincipalID, id: NamespaceID): Promise<NamespaceRecord> {
    const record = await this.#requireActive(id)
    await this.#requirePermission(actor, record, 'manage_namespace')
    if (record.lifecycle.kind !== 'ephemeral') return record
    const promoted = {
      ...record,
      revision: record.revision + 1,
      lifecycle: { kind: 'persistent' } as const,
    }
    await this.repository.compareAndSwap(
      record.revision,
      promoted,
      this.#mutationContext('namespace_promoted'),
    )
    return promoted
  }

  async resolve(
    actor: PrincipalID,
    alias: string,
    permission: Permission = 'read',
  ): Promise<NamespaceRecord> {
    const record = await this.#resolveAlias(actor, alias)
    if (!record || !(await this.#isActive(record))) {
      throw new AccessError('NAMESPACE_NOT_FOUND', 'namespace not found')
    }
    const permissions = await this.#effectivePermissions(actor, record)
    if (!permissions.has(permission)) {
      throw new AccessError('NAMESPACE_NOT_FOUND', 'namespace not found')
    }
    return record
  }

  async listVisible(
    actor: PrincipalID,
    permission: Permission = 'read',
  ): Promise<readonly NamespaceView[]> {
    const records = await this.repository.list()
    const visible: NamespaceView[] = []
    for (const record of records) {
      if (!(await this.#isActive(record))) continue
      const permissions = await this.#effectivePermissions(actor, record)
      if (!permissions.has(permission)) continue
      visible.push({
        id: record.id,
        alias: await this.alias(record.id),
        lifecycle: record.lifecycle,
        permissions: PERMISSIONS.filter((candidate) => permissions.has(candidate)),
      })
    }
    return visible.sort((left, right) => left.alias.localeCompare(right.alias))
  }

  async alias(id: NamespaceID): Promise<string> {
    const record = await this.#require(id)
    const slugs: string[] = []
    let cursor = record
    while (cursor.parentId !== null) {
      slugs.unshift(cursor.slug)
      cursor = await this.#require(cursor.parentId)
    }
    const root = cursor.rootKind === 'user' ? 'user:' : `project:${cursor.rootId}`
    return `${root}/${slugs.join('/')}`
  }

  async #createRoot(
    rootKind: 'user' | 'project',
    rootId: string,
    owner: PrincipalID,
  ): Promise<NamespaceRecord> {
    const record: NamespaceRecord = {
      id: this.#createId(),
      revision: 1,
      parentId: null,
      rootKind,
      rootId,
      slug: '',
      accessPolicy: 'restricted',
      lifecycle: { kind: 'persistent' },
      grants: [{ principal: owner, permissions: PERMISSIONS }],
    }
    await this.repository.create(record, this.#mutationContext('namespace_created'))
    return record
  }

  #mutationContext(kind: NamespaceMutationKind): NamespaceMutationContext {
    return this.#fencingToken === undefined ? { kind } : { kind, fencingToken: this.#fencingToken }
  }

  #createLifecycle(
    input:
      | { readonly kind: 'persistent' }
      | { readonly kind: 'ephemeral'; readonly ttlMs?: number }
      | undefined,
  ): NamespaceLifecycle {
    if (!input || input.kind === 'persistent') return { kind: 'persistent' }
    return this.#ephemeralLifecycle(input.ttlMs ?? this.#defaultTtlMs)
  }

  #ephemeralLifecycle(ttlMs: number): NamespaceLifecycle {
    if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0 || ttlMs > this.#maximumTtlMs) {
      throw new AccessError(
        'INVALID_LIFECYCLE',
        'TTL must be positive and within the server maximum',
      )
    }
    return { kind: 'ephemeral', expiresAt: new Date(this.#now().getTime() + ttlMs).toISOString() }
  }

  async #resolveAlias(actor: PrincipalID, alias: string): Promise<NamespaceRecord | undefined> {
    const parsed = parseAlias(alias)
    const records = await this.repository.list()
    let cursor = records.find(
      (record) =>
        record.parentId === null &&
        record.rootKind === parsed.rootKind &&
        record.rootId === (parsed.rootKind === 'user' ? actor : parsed.rootId),
    )
    for (const slug of parsed.slugs) {
      if (!cursor) return undefined
      const parentId: NamespaceID = cursor.id
      cursor = records.find((record) => record.parentId === parentId && record.slug === slug)
    }
    return cursor
  }

  async #effectivePermissions(
    principal: PrincipalID,
    record: NamespaceRecord,
  ): Promise<ReadonlySet<Permission>> {
    const direct = grantPermissions(record.grants, principal)
    if (record.parentId === null) return direct
    const parent = await this.#require(record.parentId)
    const inherited = await this.#effectivePermissions(principal, parent)
    if (record.accessPolicy === 'inherit') return inherited
    return new Set([...direct].filter((permission) => inherited.has(permission)))
  }

  async #requirePermission(
    principal: PrincipalID,
    record: NamespaceRecord,
    permission: Permission,
  ): Promise<void> {
    if (!(await this.#effectivePermissions(principal, record)).has(permission)) {
      throw new AccessError('ACCESS_DENIED', `permission required: ${permission}`)
    }
  }

  async #isActive(record: NamespaceRecord): Promise<boolean> {
    if (
      record.lifecycle.kind === 'ephemeral' &&
      Date.parse(record.lifecycle.expiresAt) <= this.#now().getTime()
    ) {
      return false
    }
    return record.parentId === null || this.#isActive(await this.#require(record.parentId))
  }

  async #children(parentId: NamespaceID): Promise<readonly NamespaceRecord[]> {
    return (await this.repository.list()).filter((record) => record.parentId === parentId)
  }

  async #require(id: NamespaceID): Promise<NamespaceRecord> {
    const record = await this.repository.get(id)
    if (!record) throw new AccessError('NAMESPACE_NOT_FOUND', 'namespace not found')
    return record
  }

  async #requireActive(id: NamespaceID): Promise<NamespaceRecord> {
    const record = await this.#require(id)
    if (!(await this.#isActive(record))) {
      throw new AccessError('NAMESPACE_NOT_FOUND', 'namespace not found')
    }
    return record
  }
}

function normalizeGrants(grants: readonly Grant[]): readonly Grant[] {
  const normalized = new Map<PrincipalID, Set<Permission>>()
  for (const grant of grants) {
    const permissions = normalized.get(grant.principal) ?? new Set<Permission>()
    for (const permission of grant.permissions) {
      if (!ALL_PERMISSIONS.has(permission))
        throw new AccessError('INVALID_GRANT', 'unknown permission')
      permissions.add(permission)
    }
    normalized.set(grant.principal, permissions)
  }
  return [...normalized.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([principal, permissions]) => ({
      principal,
      permissions: PERMISSIONS.filter((permission) => permissions.has(permission)),
    }))
}

function grantPermissions(
  grants: readonly Grant[],
  principal: PrincipalID,
): ReadonlySet<Permission> {
  return new Set(grants.find((grant) => grant.principal === principal)?.permissions ?? [])
}

function hasGrant(
  grants: readonly Grant[],
  principal: PrincipalID,
  permission: Permission,
): boolean {
  return grantPermissions(grants, principal).has(permission)
}

function validateSlug(slug: string): void {
  if (!/^[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?$/.test(slug)) {
    throw new AccessError('INVALID_ALIAS', `invalid namespace slug: ${slug}`)
  }
}

function parseAlias(alias: string): {
  readonly rootKind: 'user' | 'project'
  readonly rootId: string
  readonly slugs: readonly string[]
} {
  const user = /^user:\/(.*)$/.exec(alias)
  if (user) return { rootKind: 'user', rootId: '', slugs: splitPath(user[1] ?? '') }
  const project = /^project:([^/]+)\/(.*)$/.exec(alias)
  if (project) {
    return { rootKind: 'project', rootId: project[1] ?? '', slugs: splitPath(project[2] ?? '') }
  }
  throw new AccessError('INVALID_ALIAS', 'namespace alias must be user:/ or project:<id>/')
}

function splitPath(path: string): readonly string[] {
  if (path === '') return []
  const slugs = path.split('/')
  for (const slug of slugs) validateSlug(slug)
  return slugs
}

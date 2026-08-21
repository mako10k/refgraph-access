declare const principalIdBrand: unique symbol
declare const namespaceIdBrand: unique symbol

export type PrincipalID = string & { readonly [principalIdBrand]: true }
export type NamespaceID = string & { readonly [namespaceIdBrand]: true }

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
  readonly parentId: NamespaceID | null
  readonly rootKind: 'user' | 'project'
  readonly rootId: string
  readonly slug: string
  readonly accessPolicy: 'inherit' | 'restricted'
  readonly lifecycle: NamespaceLifecycle
  readonly grants: readonly Grant[]
}

export interface NamespaceRepository {
  get(id: NamespaceID): Promise<NamespaceRecord | undefined>
  put(record: NamespaceRecord): Promise<void>
  list(): Promise<readonly NamespaceRecord[]>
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
}

import { AccessError } from './errors.js'
import type {
  NamespaceID,
  NamespaceMutationContext,
  NamespaceOutboxRecord,
  NamespaceRecord,
  NamespaceRepository,
} from './types.js'

export class MemoryNamespaceRepository implements NamespaceRepository {
  readonly #records = new Map<NamespaceID, NamespaceRecord>()
  readonly #outbox: NamespaceOutboxRecord[] = []
  #generation = 0

  get(id: NamespaceID): Promise<NamespaceRecord | undefined> {
    return Promise.resolve(this.#records.get(id))
  }

  list(): Promise<readonly NamespaceRecord[]> {
    return Promise.resolve([...this.#records.values()])
  }

  create(record: NamespaceRecord, context: NamespaceMutationContext): Promise<void> {
    assertCreate(this.#records, record)
    this.#records.set(record.id, record)
    this.#appendOutbox(record, null, context)
    return Promise.resolve()
  }

  compareAndSwap(
    expectedRevision: number,
    record: NamespaceRecord,
    context: NamespaceMutationContext,
  ): Promise<void> {
    const current = this.#records.get(record.id)
    assertReplacement(this.#records, current, expectedRevision, record)
    this.#records.set(record.id, record)
    this.#appendOutbox(record, expectedRevision, context)
    return Promise.resolve()
  }

  readOutbox(afterGeneration = 0): Promise<readonly NamespaceOutboxRecord[]> {
    assertGeneration(afterGeneration)
    return Promise.resolve(this.#outbox.filter((record) => record.generation > afterGeneration))
  }

  #appendOutbox(
    record: NamespaceRecord,
    previousRevision: number | null,
    context: NamespaceMutationContext,
  ): void {
    this.#generation += 1
    this.#outbox.push({
      id: `outbox_${String(this.#generation)}`,
      generation: this.#generation,
      namespaceId: record.id,
      previousRevision,
      revision: record.revision,
      kind: context.kind,
      record,
    })
  }
}

export function assertCreate(
  records: ReadonlyMap<NamespaceID, NamespaceRecord>,
  record: NamespaceRecord,
): void {
  if (record.revision !== 1) {
    throw new AccessError('REVISION_CONFLICT', 'a new namespace must start at revision 1')
  }
  if (records.has(record.id)) {
    throw new AccessError('NAMESPACE_CONFLICT', 'namespace ID already exists')
  }
  assertUniqueLocation(records, record)
}

export function assertReplacement(
  records: ReadonlyMap<NamespaceID, NamespaceRecord>,
  current: NamespaceRecord | undefined,
  expectedRevision: number,
  record: NamespaceRecord,
): asserts current is NamespaceRecord {
  assertGeneration(expectedRevision)
  if (!current || current.revision !== expectedRevision) {
    throw new AccessError('REVISION_CONFLICT', 'namespace revision does not match')
  }
  if (record.revision !== expectedRevision + 1) {
    throw new AccessError('REVISION_CONFLICT', 'replacement revision must increment exactly once')
  }
  if (
    record.parentId !== current.parentId ||
    record.rootKind !== current.rootKind ||
    record.rootId !== current.rootId
  ) {
    throw new AccessError('REVISION_CONFLICT', 'namespace ownership fields are immutable')
  }
  assertUniqueLocation(records, record)
}

function assertUniqueLocation(
  records: ReadonlyMap<NamespaceID, NamespaceRecord>,
  candidate: NamespaceRecord,
): void {
  for (const record of records.values()) {
    if (record.id === candidate.id) continue
    if (candidate.parentId === null) {
      if (
        record.parentId === null &&
        record.rootKind === candidate.rootKind &&
        record.rootId === candidate.rootId
      ) {
        throw new AccessError('NAMESPACE_CONFLICT', 'namespace root already exists')
      }
      continue
    }
    if (record.parentId === candidate.parentId && record.slug === candidate.slug) {
      throw new AccessError('NAMESPACE_CONFLICT', 'namespace slug already exists')
    }
  }
}

function assertGeneration(value: number): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new AccessError('REVISION_CONFLICT', 'revision or generation must be a safe integer')
  }
}

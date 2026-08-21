import type { NamespaceID, NamespaceRecord, NamespaceRepository } from './types.js'

export class MemoryNamespaceRepository implements NamespaceRepository {
  readonly #records = new Map<NamespaceID, NamespaceRecord>()

  get(id: NamespaceID): Promise<NamespaceRecord | undefined> {
    return Promise.resolve(this.#records.get(id))
  }

  put(record: NamespaceRecord): Promise<void> {
    this.#records.set(record.id, record)
    return Promise.resolve()
  }

  list(): Promise<readonly NamespaceRecord[]> {
    return Promise.resolve([...this.#records.values()])
  }
}

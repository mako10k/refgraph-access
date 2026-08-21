export type AccessErrorCode =
  | 'ACCESS_DENIED'
  | 'INVALID_ALIAS'
  | 'INVALID_GRANT'
  | 'INVALID_LIFECYCLE'
  | 'NAMESPACE_CONFLICT'
  | 'NAMESPACE_NOT_FOUND'

export class AccessError extends Error {
  constructor(
    readonly code: AccessErrorCode,
    message: string,
  ) {
    super(message)
    this.name = 'AccessError'
  }
}

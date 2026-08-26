export type AccessErrorCode =
  | 'ACCESS_DENIED'
  | 'DATABASE_IDENTITY_MISMATCH'
  | 'DURABILITY_ERROR'
  | 'FENCED_WRITER'
  | 'INVALID_ALIAS'
  | 'INVALID_GRANT'
  | 'INVALID_LIFECYCLE'
  | 'NAMESPACE_CONFLICT'
  | 'NAMESPACE_NOT_FOUND'
  | 'OPERATING_LIMIT_EXCEEDED'
  | 'OPERATING_LIMIT_MISMATCH'
  | 'RECOVERY_REQUIRED'
  | 'REPOSITORY_BUSY'
  | 'REVISION_CONFLICT'

export class AccessError extends Error {
  constructor(
    readonly code: AccessErrorCode,
    message: string,
  ) {
    super(message)
    this.name = 'AccessError'
  }
}

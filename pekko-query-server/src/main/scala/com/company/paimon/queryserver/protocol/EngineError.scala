package com.company.paimon.queryserver.protocol

final case class EngineError(code: String, message: String)

object EngineError {
  def invalidSql(message: String): EngineError = EngineError("INVALID_SQL", message)
  def unsupportedSql(message: String): EngineError = EngineError("UNSUPPORTED_SQL", message)
  def unsupportedType(message: String): EngineError = EngineError("UNSUPPORTED_TYPE", message)
  def tableNotFound: EngineError = EngineError("TABLE_NOT_FOUND", "The requested table was not found")
  def snapshotNotFound: EngineError = EngineError("SNAPSHOT_NOT_FOUND", "The requested snapshot was not found")
  def snapshotExpired(message: String): EngineError = EngineError("SNAPSHOT_EXPIRED", message)
  def scanLimitExceeded(message: String): EngineError = EngineError("SCAN_LIMIT_EXCEEDED", message)
  def catalogUnavailable(message: String): EngineError = EngineError("CATALOG_UNAVAILABLE", message)
  def internal(message: String): EngineError = EngineError("INTERNAL_EXECUTION_ERROR", message)
}

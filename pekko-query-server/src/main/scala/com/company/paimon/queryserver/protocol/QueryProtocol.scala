package com.company.paimon.queryserver.protocol

import spray.json._

import java.util.UUID

final case class QueryLimits(
    maxRows: Int,
    timeoutMillis: Long,
    maxSplits: Int,
    parallelism: Int,
    maxResultBytes: Long = 2097152L)

final case class QueryRequest(
    protocolVersion: String,
    queryId: UUID,
    attempt: Int,
    tenantId: String,
    catalog: String,
    database: String,
    sql: String,
    snapshot: Option[Long],
    limits: QueryLimits)

final case class QueryError(code: String, message: String, correlationId: String)

final case class QueryIdentity(queryId: UUID, attempt: Int)

object QueryJsonProtocol extends DefaultJsonProtocol {
  implicit object UuidFormat extends JsonFormat[UUID] {
    override def write(value: UUID): JsValue = JsString(value.toString)

    override def read(value: JsValue): UUID = value match {
      case JsString(raw) =>
        try UUID.fromString(raw)
        catch {
          case _: IllegalArgumentException => deserializationError("queryId must be a UUID")
        }
      case _ => deserializationError("queryId must be a UUID string")
    }
  }

  implicit val queryLimitsFormat: RootJsonFormat[QueryLimits] = jsonFormat5(QueryLimits.apply)
  implicit val queryRequestFormat: RootJsonFormat[QueryRequest] = jsonFormat9(QueryRequest.apply)
  implicit val queryErrorFormat: RootJsonFormat[QueryError] = jsonFormat3(QueryError.apply)
}

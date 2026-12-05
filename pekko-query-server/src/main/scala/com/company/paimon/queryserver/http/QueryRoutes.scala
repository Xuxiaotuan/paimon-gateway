package com.company.paimon.queryserver.http

import com.company.paimon.queryserver.config.ServerSettings
import com.company.paimon.queryserver.paimon.{TableInspectionJsonProtocol, TableInspector}
import com.company.paimon.queryserver.plan.TableRef
import com.company.paimon.queryserver.protocol.{EngineError, QueryError, QueryIdentity, QueryJsonProtocol, QueryRequest}
import com.company.paimon.queryserver.runtime.{EngineExecutionException, QueryExecutor, QueryHandle, QueryRegistry, QueryReservation, ReservationResult}
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.marshallers.sprayjson.SprayJsonSupport._
import org.apache.pekko.http.scaladsl.model.{ContentTypes, EntityStreamSizeException, HttpEntity, HttpRequest, HttpResponse, ResponseEntity, StatusCode, StatusCodes}
import org.apache.pekko.http.scaladsl.server.{ExceptionHandler, MalformedRequestContentRejection, RejectionHandler, RequestEntityExpectedRejection, Route, UnsupportedRequestContentTypeRejection}
import org.apache.pekko.http.scaladsl.server.Directives._
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString

import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

final class QueryRoutes(
    settings: ServerSettings,
    registry: QueryRegistry,
    executor: QueryExecutor,
    isReady: () => Boolean,
    unknownFailureReporter: Option[(String, Throwable) => Unit] = None,
    inspector: Option[TableInspector] = None)(
    implicit system: ActorSystem,
    executionContext: ExecutionContext) {
  import QueryJsonProtocol._
  import TableInspectionJsonProtocol._

  def routes: Route = Route.seal(
    handleExceptions(exceptionHandler) {
      handleRejections(rejectionHandler) {
        concat(
          path("health" / "live") {
            get {
              complete(StatusCodes.OK)
            }
          },
          path("health" / "ready") {
            get {
              if (isReady()) complete(StatusCodes.OK) else complete(StatusCodes.ServiceUnavailable)
            }
          },
          pathPrefix("internal" / "v1" / "queries") {
            requireServiceToken {
              concat(
                pathEndOrSingleSlash {
                  post {
                    withSizeLimit(settings.maxRequestBytes) {
                      entity(as[QueryRequest]) { request =>
                        validate(request) match {
                          case Some(message) => error(StatusCodes.BadRequest, "INVALID_REQUEST", message)
                          case None          => execute(request)
                        }
                      }
                    }
                  }
                },
                path(JavaUUID / "attempts" / IntNumber) { (queryId, attempt) =>
                  delete {
                    onComplete(registry.cancel(QueryIdentity(queryId, attempt))) {
                      case Success(_) => complete(StatusCodes.OK)
                      case Failure(failure: EngineExecutionException) => engineFailure(failure)
                      case Failure(failure) => unknownFailure(failure)
                    }
                  }
                })
            }
          },
          path("internal" / "v1" / "catalogs" / Segment / "databases" / Segment / "tables" / Segment / "inspect") {
            (catalog, database, table) =>
              get {
                requireServiceToken {
                  inspector match {
                    case None =>
                      error(StatusCodes.ServiceUnavailable, "CATALOG_UNAVAILABLE", "Table inspector is unavailable")
                    case Some(tableInspector) =>
                      val blockingEc = system.dispatchers.lookup(
                        com.company.paimon.queryserver.runtime.PaimonSplitSource.BlockingDispatcher)
                      onComplete(scala.concurrent.Future(
                        tableInspector.inspect(TableRef(catalog, database, table)))(blockingEc)) {
                        case Success(Right(report)) => complete(StatusCodes.OK -> report)
                        case Success(Left(err))     => typedEngineFailure(err)
                        case Failure(failure)       => unknownFailure(failure)
                      }
                  }
                }
              }
          },
          path("internal" / "v1" / "catalogs" / Segment / "databases" / Segment / "tables" / Segment / "runtime" / Segment) {
            (catalog, database, table, kind) =>
              get {
                requireServiceToken {
                  inspector match {
                    case None =>
                      error(StatusCodes.ServiceUnavailable, "CATALOG_UNAVAILABLE", "Table inspector is unavailable")
                    case Some(tableInspector) =>
                      val blockingEc = system.dispatchers.lookup(
                        com.company.paimon.queryserver.runtime.PaimonSplitSource.BlockingDispatcher)
                      onComplete(scala.concurrent.Future(
                        tableInspector.runtimeMetadata(TableRef(catalog, database, table), kind))(blockingEc)) {
                        case Success(Right(grid)) => complete(StatusCodes.OK -> grid)
                        case Success(Left(err))   => typedEngineFailure(err)
                        case Failure(failure)     => unknownFailure(failure)
                      }
                  }
                }
              }
          })
      }
    })

  private def execute(request: QueryRequest): Route = {
    val identity = QueryIdentity(request.queryId, request.attempt)
    registry.reserve(identity) match {
      case ReservationResult.Duplicate => error(StatusCodes.Conflict, "DUPLICATE_QUERY", "Query identity is already active")
      case ReservationResult.Overloaded => error(StatusCodes.TooManyRequests, "OVERLOADED", "Active-query capacity is exhausted")
      case ReservationResult.Accepted(reservation) => onComplete(executor.execute(request)) {
          case Failure(failure: EngineExecutionException) =>
            registry.failReservation(reservation)
            engineFailure(failure)
          case Failure(failure) =>
            registry.failReservation(reservation)
            unknownFailure(failure)
          case Success(handle) if registry.attach(reservation, handle) =>
            complete(HttpResponse(entity = streamingEntity(reservation, handle)))
          case Success(handle) =>
            handle.cancel()
            internalError("Query registration was lost")
        }
    }
  }

  private def streamingEntity(reservation: QueryReservation, handle: QueryHandle): ResponseEntity = {
    val entity: Source[ByteString, NotUsed] = handle.entity.watchTermination() { (_, completed) =>
      completed.onComplete(_ => registry.release(reservation))
      NotUsed
    }
    HttpEntity.Chunked.fromData(ContentTypes.`application/json`, entity)
  }

  private def validate(request: QueryRequest): Option[String] = {
    if (request.protocolVersion != "2") Some("Unsupported protocol version")
    else if (request.attempt < 1) Some("Attempt must be positive")
    else if (Option(request.tenantId).forall(_.trim.isEmpty)) Some("tenantId must not be blank")
    else if (Option(request.catalog).forall(_.trim.isEmpty)) Some("catalog must not be blank")
    else if (Option(request.database).forall(_.trim.isEmpty)) Some("database must not be blank")
    else if (request.sql == null) Some("sql must be present")
    else if (request.limits.maxRows <= 0 || request.limits.maxRows > settings.maxRows) Some("maxRows exceeds configured maximum")
    else if (request.limits.timeoutMillis <= 0 || request.limits.timeoutMillis > settings.maxTimeoutMillis) Some("timeoutMillis exceeds configured maximum")
    else if (request.limits.maxSplits <= 0 || request.limits.maxSplits > settings.maxSplits) Some("maxSplits exceeds configured maximum")
    else if (request.limits.parallelism <= 0 || request.limits.parallelism > settings.maxParallelism) Some("parallelism exceeds configured maximum")
    else if (request.limits.maxResultBytes <= 0 || request.limits.maxResultBytes > settings.maxResultBytes) Some("maxResultBytes exceeds configured maximum")
    else None
  }

  private def requireServiceToken(inner: => Route): Route = extractRequest { request =>
    if (exactAuthorization(request)) inner
    else {
      request.discardEntityBytes()
      error(StatusCodes.Unauthorized, "UNAUTHORIZED", "Authentication failed")
    }
  }

  private def exactAuthorization(request: HttpRequest): Boolean =
    request.headers.filter(_.is("authorization")).map(_.value) == Seq(s"Bearer ${settings.serviceToken}")

  private def error(status: StatusCode, code: String, message: String): Route =
    complete(status -> QueryError(code, message, UUID.randomUUID().toString))

  private def engineFailure(failure: EngineExecutionException): Route = {
    if (failure.error.code == "INTERNAL_EXECUTION_ERROR" && failure.getCause != null) {
      unknownFailure(failure.getCause)
    } else typedEngineFailure(failure.error)
  }

  private def typedEngineFailure(failure: EngineError): Route = {
    val status = failure.code match {
      case "INVALID_SQL" | "UNSUPPORTED_SQL" | "UNSUPPORTED_TYPE"        => StatusCodes.BadRequest
      case "TABLE_NOT_FOUND" | "SNAPSHOT_NOT_FOUND"                        => StatusCodes.NotFound
      case "SNAPSHOT_EXPIRED"                                               => StatusCodes.Gone
      case "SCAN_LIMIT_EXCEEDED"                                             => StatusCodes.UnprocessableEntity
      case "OVERLOADED"                                                      => StatusCodes.TooManyRequests
      case "CATALOG_UNAVAILABLE"                                             => StatusCodes.ServiceUnavailable
      case "TIMEOUT"                                                         => StatusCodes.GatewayTimeout
      case "INTERNAL_EXECUTION_ERROR"                                        => StatusCodes.InternalServerError
      case _                                                                  => return internalError("Query execution failed")
    }
    error(status, failure.code, failure.message)
  }

  private def internalError(message: String): Route =
    error(StatusCodes.InternalServerError, "INTERNAL_EXECUTION_ERROR", message)

  private def unknownFailure(failure: Throwable): Route = {
    val correlationId = UUID.randomUUID().toString
    val sanitized = new RuntimeException("Unhandled query failure")
    sanitized.setStackTrace(Option(failure).map(_.getStackTrace).getOrElse(Array.empty))
    unknownFailureReporter match {
      case Some(report) => report(correlationId, sanitized)
      case None         => system.log.error(sanitized, "Unhandled query failure [{}]", correlationId)
    }
    complete(StatusCodes.InternalServerError ->
      QueryError("INTERNAL_EXECUTION_ERROR", "Query execution failed", correlationId))
  }

  private def rejectedRequest(status: StatusCode, message: String): Route = extractRequest { request =>
    request.discardEntityBytes()
    error(status, "INVALID_REQUEST", message)
  }

  private val rejectionHandler: RejectionHandler = RejectionHandler.newBuilder()
    .handle {
      case MalformedRequestContentRejection(_, cause) if containsSizeLimit(cause) =>
        rejectedRequest(StatusCodes.PayloadTooLarge, "Request entity exceeds configured maximum")
      case MalformedRequestContentRejection(_, _) =>
        rejectedRequest(StatusCodes.BadRequest, "Request body is invalid")
      case RequestEntityExpectedRejection =>
        rejectedRequest(StatusCodes.BadRequest, "Request body is required")
    }
    .handleAll[UnsupportedRequestContentTypeRejection] { _ =>
      rejectedRequest(StatusCodes.BadRequest, "Request content type is not supported")
    }
    .result()

  private val exceptionHandler: ExceptionHandler = ExceptionHandler {
    case _: EntityStreamSizeException =>
      rejectedRequest(StatusCodes.PayloadTooLarge, "Request entity exceeds configured maximum")
    case NonFatal(failure) => unknownFailure(failure)
  }

  private def containsSizeLimit(failure: Throwable): Boolean = {
    var current = failure
    while (current != null) {
      if (current.isInstanceOf[EntityStreamSizeException]) return true
      current = current.getCause
    }
    false
  }
}

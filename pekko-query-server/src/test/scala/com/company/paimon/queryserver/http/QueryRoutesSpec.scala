package com.company.paimon.queryserver.http

import com.company.paimon.queryserver.config.ServerSettings
import com.company.paimon.queryserver.protocol.{EngineError, QueryError, QueryJsonProtocol, QueryLimits, QueryRequest}
import com.company.paimon.queryserver.runtime.{EngineExecutionException, QueryExecutor, QueryHandle, QueryRegistry}
import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.model.headers.{Authorization, OAuth2BearerToken}
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, MediaTypes, RequestEntity, StatusCodes}
import org.apache.pekko.http.scaladsl.testkit.ScalatestRouteTest
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import spray.json._

import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.{ExecutionContext, Future, Promise}

class QueryRoutesSpec extends AnyWordSpec with Matchers with ScalatestRouteTest with ScalaFutures {
  import QueryJsonProtocol._

  private implicit val executionContext: ExecutionContext = system.dispatcher
  private val entityJson = "{\"columns\":[],\"types\":[],\"rows\":[],\"truncated\":false}"

  "GET /health/live" should {
    "remain unauthenticated" in {
      Get("/health/live") ~> routes(stubExecutor(Source.single(ByteString(entityJson)))) ~> check {
        status shouldBe StatusCodes.OK
      }
    }
  }

  "GET /health/ready" should {
    "report readiness without authentication" in {
      Get("/health/ready") ~> routes(stubExecutor(Source.single(ByteString(entityJson))), ready = () => false) ~> check {
        status shouldBe StatusCodes.ServiceUnavailable
      }
    }
  }

  "POST /internal/v1/queries" should {
    "stream the executor entity for an authorized version 2 request" in {
      postQuery(requestEntity()) ~> authorized ~> routes(stubExecutor(Source.single(ByteString(entityJson)))) ~> check {
        status shouldBe StatusCodes.OK
        contentType.mediaType shouldBe MediaTypes.`application/json`
        responseAs[String] should include("\"truncated\":false")
      }
    }

    "require the exact configured bearer token" in {
      postQuery(requestEntity()) ~> addHeader(Authorization(OAuth2BearerToken("wrong-token"))) ~> routes(stubExecutor(Source.empty)) ~> check {
        status shouldBe StatusCodes.Unauthorized
      }
    }

    "reject an unsupported protocol version before invoking the executor" in {
      val executions = new AtomicInteger(0)
      postQuery(requestEntity(protocolVersion = "3")) ~> authorized ~> routes(countingExecutor(executions, Source.empty)) ~> check {
        status shouldBe StatusCodes.BadRequest
        executions.get() shouldBe 0
      }
    }

    "reject a request entity larger than the configured limit" in {
      val settings = testSettings(maxRequestBytes = 64)
      val body = "x" * 65
      postQuery(HttpEntity(ContentTypes.`application/json`, body)) ~> authorized ~> routes(stubExecutor(Source.empty), settings = settings) ~> check {
        status shouldBe StatusCodes.PayloadTooLarge
      }
    }

    "reject requested limits above configured maxima before invoking the executor" in {
      val executions = new AtomicInteger(0)
      val settings = testSettings(
        maxRows = 10, maxTimeoutMillis = 20, maxSplits = 3, maxParallelism = 1, maxResultBytes = 100)
      val invalidRequests = Seq(
        requestEntity(limits = QueryLimits(11, 20, 3, 1, 100)),
        requestEntity(limits = QueryLimits(10, 21, 3, 1, 100)),
        requestEntity(limits = QueryLimits(10, 20, 4, 1, 100)),
        requestEntity(limits = QueryLimits(10, 20, 3, 2, 100)),
        requestEntity(limits = QueryLimits(10, 20, 3, 1, 101)))

      invalidRequests.foreach { entity =>
        postQuery(entity) ~> authorized ~> routes(countingExecutor(executions, Source.empty), settings = settings) ~> check {
          status shouldBe StatusCodes.BadRequest
        }
      }
      executions.get() shouldBe 0
    }

    "reject a duplicate query identity while the first query is active" in {
      val queryId = UUID.randomUUID()
      val executions = new AtomicInteger(0)
      val executor = countingExecutor(executions, Source.maybe[ByteString])
      val route = routes(executor)

      postQuery(requestEntity(queryId = queryId)) ~> authorized ~> route ~> check {
        status shouldBe StatusCodes.OK
      }
      postQuery(requestEntity(queryId = queryId)) ~> authorized ~> route ~> check {
        status shouldBe StatusCodes.Conflict
      }
      executions.get() shouldBe 1
    }

    "reject a query when active-query admission is exhausted" in {
      val settings = testSettings(maxActiveQueries = 1)
      val executions = new AtomicInteger(0)
      val executor = countingExecutor(executions, Source.maybe[ByteString])
      val route = routes(executor, settings = settings)

      postQuery(requestEntity(queryId = UUID.randomUUID())) ~> authorized ~> route ~> check {
        status shouldBe StatusCodes.OK
      }
      postQuery(requestEntity(queryId = UUID.randomUUID())) ~> authorized ~> route ~> check {
        status shouldBe StatusCodes.TooManyRequests
      }
      executions.get() shouldBe 1
    }

    "release a reservation when the executor fails before returning a handle" in {
      val settings = testSettings(maxActiveQueries = 1)
      val failingExecutor = new QueryExecutor {
        override def execute(request: QueryRequest): Future[QueryHandle] =
          Future.failed(new RuntimeException("executor failed"))
      }
      val registry = new QueryRegistry(settings.maxActiveQueries)(executionContext)
      val route = routesWithRegistry(failingExecutor, settings, () => true, registry)

      postQuery(requestEntity(queryId = UUID.randomUUID())) ~> authorized ~> route ~> check {
        status shouldBe StatusCodes.InternalServerError
      }
      postQuery(requestEntity(queryId = UUID.randomUUID())) ~> authorized ~> routesWithRegistry(stubExecutor(Source.maybe), settings, () => true, registry) ~> check {
        status shouldBe StatusCodes.OK
      }
    }

    "complete a pending cancellation when executor creation fails before attachment" in {
      val settings = testSettings(maxActiveQueries = 1)
      val registry = new QueryRegistry(settings.maxActiveQueries)(executionContext)
      val pendingExecution = Promise[QueryHandle]()
      val executions = new AtomicInteger(0)
      val executor = new QueryExecutor {
        override def execute(request: QueryRequest): Future[QueryHandle] =
          if (executions.getAndIncrement() == 0) pendingExecution.future
          else Future.successful(QueryHandle(Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed), () => Future.successful(Done)))
      }
      val queryId = UUID.randomUUID()
      val route = routesWithRegistry(executor, settings, () => true, registry)
      val pendingPost = postQuery(requestEntity(queryId = queryId)) ~> authorized ~> route
      val pendingDelete = Delete(s"/internal/v1/queries/$queryId/attempts/1") ~> authorized ~> route

      pendingExecution.failure(new RuntimeException("executor failed"))

      pendingPost ~> check {
        status shouldBe StatusCodes.InternalServerError
      }
      pendingDelete ~> check {
        status shouldBe StatusCodes.OK
      }
      registry.activeCount shouldBe 0
      postQuery(requestEntity(queryId = UUID.randomUUID())) ~> authorized ~> route ~> check {
        status shouldBe StatusCodes.OK
      }
    }

    "report a wrapped internal executor defect with the response correlation and original stack" in {
      val secret = "wrapped-executor-secret-must-not-leak"
      val original = new IllegalStateException(secret)
      val marker = new StackTraceElement("PlannerDefect", "prepare", "PlannerDefect.scala", 37)
      original.setStackTrace(Array(marker))
      val wrapped = new EngineExecutionException(
        EngineError.internal("Query execution could not be prepared"))
      wrapped.initCause(original)
      val reportedId = new AtomicReference[String]()
      val reportedFailure = new AtomicReference[Throwable]()
      val executor = new QueryExecutor {
        override def execute(request: QueryRequest): Future[QueryHandle] = Future.failed(wrapped)
      }
      val reporter: (String, Throwable) => Unit = (correlationId, failure) => {
        reportedId.set(correlationId)
        reportedFailure.set(failure)
      }

      postQuery(requestEntity()) ~> authorized ~> routes(
        executor,
        unknownFailureReporter = Some(reporter)) ~> check {
        status shouldBe StatusCodes.InternalServerError
        val queryError = responseAs[String].parseJson.convertTo[QueryError]
        queryError.code shouldBe "INTERNAL_EXECUTION_ERROR"
        queryError.message shouldBe "Query execution failed"
        reportedId.get() shouldBe queryError.correlationId
        reportedFailure.get().getStackTrace.toVector shouldBe Vector(marker)
        reportedFailure.get().getCause shouldBe null
        reportedFailure.get().toString should not include secret
        responseAs[String] should not include secret
      }
    }

    "map direct INVALID_SQL failures to 400 regardless of planner message text" in {
      val executor = new QueryExecutor {
        override def execute(request: QueryRequest): Future[QueryHandle] = Future.failed(
          new EngineExecutionException(EngineError.invalidSql("SQL text exceeds 65536 bytes")))
      }

      postQuery(requestEntity()) ~> authorized ~> routes(executor) ~> check {
        status shouldBe StatusCodes.BadRequest
        val queryError = responseAs[String].parseJson.convertTo[QueryError]
        queryError.code shouldBe "INVALID_SQL"
        queryError.message shouldBe "SQL text exceeds 65536 bytes"
      }
    }
  }

  "DELETE /internal/v1/queries/{queryId}/attempts/{attempt}" should {
    "require the exact configured bearer token" in {
      Delete(s"/internal/v1/queries/${UUID.randomUUID()}/attempts/1") ~> routes(stubExecutor(Source.empty)) ~> check {
        status shouldBe StatusCodes.Unauthorized
      }
    }

    "cancel an active query" in {
      val cancellations = new AtomicInteger(0)
      val queryId = UUID.randomUUID()
      val executor = new QueryExecutor {
        override def execute(request: QueryRequest): Future[QueryHandle] = Future.successful(
          QueryHandle(Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed), () => {
            cancellations.incrementAndGet()
            Future.successful(Done)
          }))
      }
      val route = routes(executor)

      postQuery(requestEntity(queryId = queryId)) ~> authorized ~> route ~> check {
        status shouldBe StatusCodes.OK
      }
      Delete(s"/internal/v1/queries/$queryId/attempts/1") ~> authorized ~> route ~> check {
        status shouldBe StatusCodes.OK
      }
      cancellations.get() shouldBe 1
    }
  }

  private def routes(
      executor: QueryExecutor,
      settings: ServerSettings = testSettings(),
      ready: () => Boolean = () => true,
      unknownFailureReporter: Option[(String, Throwable) => Unit] = None): org.apache.pekko.http.scaladsl.server.Route =
    routesWithRegistry(
      executor,
      settings,
      ready,
      new QueryRegistry(settings.maxActiveQueries)(executionContext),
      unknownFailureReporter)

  private def routesWithRegistry(
      executor: QueryExecutor,
      settings: ServerSettings,
      ready: () => Boolean,
      registry: QueryRegistry,
      unknownFailureReporter: Option[(String, Throwable) => Unit] = None): org.apache.pekko.http.scaladsl.server.Route =
    new QueryRoutes(
      settings,
      registry,
      executor,
      ready,
      unknownFailureReporter)(system, executionContext).routes

  private def authorized = addHeader(Authorization(OAuth2BearerToken("test-token")))

  private def stubExecutor(entity: Source[ByteString, _]): QueryExecutor =
    new QueryExecutor {
      override def execute(request: QueryRequest): Future[QueryHandle] =
        Future.successful(QueryHandle(entity.mapMaterializedValue(_ => NotUsed), () => Future.successful(Done)))
    }

  private def countingExecutor(executions: AtomicInteger, entity: Source[ByteString, _]): QueryExecutor =
    new QueryExecutor {
      override def execute(request: QueryRequest): Future[QueryHandle] = {
        executions.incrementAndGet()
        Future.successful(QueryHandle(entity.mapMaterializedValue(_ => NotUsed), () => Future.successful(Done)))
      }
    }

  private def requestEntity(
      protocolVersion: String = "2",
      queryId: UUID = UUID.randomUUID(),
      limits: QueryLimits = QueryLimits(1000, 30000, 256, 4, 2097152)): RequestEntity = {
    val json = JsObject(
      "protocolVersion" -> JsString(protocolVersion),
      "queryId" -> JsString(queryId.toString),
      "attempt" -> JsNumber(1),
      "tenantId" -> JsString("tenant-a"),
      "catalog" -> JsString("local"),
      "database" -> JsString("default"),
      "sql" -> JsString("select 1"),
      "snapshot" -> JsNull,
      "limits" -> JsObject(
        "maxRows" -> JsNumber(limits.maxRows),
        "timeoutMillis" -> JsNumber(limits.timeoutMillis),
        "maxSplits" -> JsNumber(limits.maxSplits),
        "parallelism" -> JsNumber(limits.parallelism),
        "maxResultBytes" -> JsNumber(limits.maxResultBytes)))
    HttpEntity(ContentTypes.`application/json`, json.compactPrint)
  }

  private def postQuery(entity: RequestEntity) = Post("/internal/v1/queries").withEntity(entity)

  private def testSettings(
      maxRequestBytes: Long = 64 * 1024,
      maxRows: Int = 1000,
      maxTimeoutMillis: Long = 30000,
      maxSplits: Int = 256,
      maxParallelism: Int = 4,
      maxActiveQueries: Int = 4,
      maxResultBytes: Long = 2097152): ServerSettings =
    ServerSettings(
      "127.0.0.1", 8091, "test-token", maxRequestBytes, maxRows, maxTimeoutMillis,
      maxSplits, maxParallelism, maxActiveQueries, maxResultBytes)
}

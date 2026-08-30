package com.company.paimon.queryserver.http

import com.company.paimon.queryserver.Main
import com.company.paimon.queryserver.config.{CatalogSettings, ServerSettings}
import com.company.paimon.queryserver.paimon.{CatalogRegistry, PaimonScanPlanner}
import com.company.paimon.queryserver.plan.PredicateCompiler
import com.company.paimon.queryserver.protocol.{EngineError, QueryError, QueryJsonProtocol, QueryLimits, QueryRequest}
import com.company.paimon.queryserver.runtime.{EngineExecutionException, PaimonQueryExecutor, QueryExecutor, QueryHandle, QueryRegistry}
import com.company.paimon.queryserver.sql.{ResolvedTable, SqlPlanner, TableMetadataProvider}
import com.typesafe.config.ConfigFactory
import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.Http.ServerBinding
import org.apache.pekko.http.scaladsl.model.headers.{Authorization, OAuth2BearerToken}
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, HttpMethods, HttpRequest, HttpResponse, StatusCode, StatusCodes, Uri}
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.util.ByteString
import org.apache.paimon.catalog.{Catalog, CatalogContext, CatalogFactory, Identifier}
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.options.Options
import org.apache.paimon.schema.Schema
import org.apache.paimon.table.Table
import org.apache.paimon.table.sink.{BatchTableCommit, BatchTableWrite}
import org.apache.paimon.types.DataTypes
import org.scalatest.{BeforeAndAfterAll, EitherValues}
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec
import spray.json._

import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

class QueryServiceIT extends AnyWordSpec with Matchers with BeforeAndAfterAll with Eventually with EitherValues {
  import QueryJsonProtocol._

  private implicit val system: ActorSystem = ActorSystem("query-service-it")
  private implicit val executionContext: ExecutionContext = system.dispatcher
  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(5, Seconds), interval = Span(25, Millis))

  private var warehouse: Path = _
  private var firstSnapshot: Long = 0L
  private var latestSnapshot: Long = 0L
  private val serviceToken = "task-8-test-token"
  private val pathSecret = "warehouse-path-must-not-leak"

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    warehouse = Files.createTempDirectory(s"query-service-$pathSecret-")
    val catalog = filesystemCatalog(warehouse)
    try {
      catalog.createDatabase("default", true)
      val snapshots = createRecordsTable(catalog)
      firstSnapshot = snapshots._1
      latestSnapshot = snapshots._2
      createWideTable(catalog)
      createReaderFailureTable(catalog)
    } finally catalog.close()
    deleteFirstDataFile("reader_failure_records")
  }

  override protected def afterAll(): Unit = {
    var failure: Throwable = null
    try Await.result(system.terminate(), 10.seconds)
    catch { case error: Throwable => failure = error }
    try deleteRecursively(warehouse)
    catch {
      case error: Throwable if failure != null => failure.addSuppressed(error)
      case error: Throwable                    => failure = error
    }
    try super.afterAll()
    finally if (failure != null) throw failure
  }

  "the real query-service HTTP vertical slice" should {
    "stream exact projection WHERE LIMIT JSON from latest and explicitly selected old snapshots" in {
      withService() { service =>
        val latest = post(service, request(
          sql = "select name from records where id >= 2 limit 2",
          snapshot = None))
        latest.status shouldBe StatusCodes.OK
        body(latest) shouldBe
          """{"columns":["name"],"types":["STRING"],"rows":[["new"],["third"]],"truncated":false}"""

        val old = post(service, request(
          sql = "select id, name from records limit 10",
          snapshot = Some(firstSnapshot)))
        old.status shouldBe StatusCodes.OK
        body(old) shouldBe
          """{"columns":["id","name"],"types":["INT NOT NULL","STRING"],"rows":[[1,"old"]],"truncated":false}"""

        latestSnapshot should be > firstSnapshot
      }
    }

    "reject unsupported JOIN before metadata resolution or reader creation" in {
      val resolutions = new AtomicInteger(0)
      withService(executorFactory = (catalogs, settings) => {
        val metadata = new TableMetadataProvider {
          override def resolve(ref: com.company.paimon.queryserver.plan.TableRef): Either[EngineError, ResolvedTable] = {
            resolutions.incrementAndGet()
            catalogs.resolve(ref)
          }
        }
        PaimonQueryExecutor(
          new SqlPlanner(metadata),
          metadata,
          new PredicateCompiler,
          new PaimonScanPlanner(catalogs, settings.maxSplits))
      }) { service =>
        val response = post(service, request(
          "select a.id from records a join records b on a.id = b.id"))

        response.status shouldBe StatusCodes.BadRequest
        error(response).code shouldBe "UNSUPPORTED_SQL"
        resolutions.get() shouldBe 0
        eventually(service.registry.activeCount shouldBe 0)
      }
    }

    "map real missing table snapshot catalog and split-cap failures to stable statuses" in {
      withService() { service =>
        val missingTable = post(service, request("select * from missing_secret_table limit 1"))
        missingTable.status shouldBe StatusCodes.NotFound
        assertSafe(error(missingTable), "TABLE_NOT_FOUND", "missing_secret_table")

        val missingSnapshot = post(service, request(
          "select id from records limit 1",
          snapshot = Some(999999L)))
        missingSnapshot.status shouldBe StatusCodes.NotFound
        assertSafe(error(missingSnapshot), "SNAPSHOT_NOT_FOUND", warehouse.toString)

        val unavailable = post(service, request(
          "select id from records limit 1",
          catalog = "catalog-secret-not-configured"))
        unavailable.status shouldBe StatusCodes.ServiceUnavailable
        assertSafe(error(unavailable), "CATALOG_UNAVAILABLE", "catalog-secret-not-configured")

        val tooManySplits = post(service, request(
          "select id from wide_records limit 10",
          limits = QueryLimits(10, 30000, 1, 1)))
        tooManySplits.status shouldBe StatusCodes.UnprocessableEntity
        assertSafe(error(tooManySplits), "SCAN_LIMIT_EXCEEDED", warehouse.toString)
      }
    }

    "apply the production request-envelope limit before SQL planning and return JSON for request failures" in {
      withService() { service =>
        val malformed = send(service, HttpRequest(
          method = HttpMethods.POST,
          uri = service.uri("/internal/v1/queries"),
          headers = List(authHeader),
          entity = HttpEntity(ContentTypes.`application/json`, "{not-json")))
        malformed.status shouldBe StatusCodes.BadRequest
        assertSafe(error(malformed), "INVALID_REQUEST", "not-json")

        val invalidSql = post(service, request("select from records"))
        invalidSql.status shouldBe StatusCodes.BadRequest
        assertSafe(error(invalidSql), "INVALID_SQL", "select from records")

        val requestTooLarge = send(service, HttpRequest(
          method = HttpMethods.POST,
          uri = service.uri("/internal/v1/queries"),
          headers = List(authHeader),
          entity = HttpEntity(ContentTypes.`application/json`, "x" * (64 * 1024 + 1))))
        requestTooLarge.status shouldBe StatusCodes.PayloadTooLarge
        val requestError = error(requestTooLarge)
        requestError.code shouldBe "INVALID_REQUEST"
        requestError.message shouldBe "Request entity exceeds configured maximum"
        requestError.toString should not include ("x" * 20)

        val unauthorized = send(service, HttpRequest(
          method = HttpMethods.POST,
          uri = service.uri("/internal/v1/queries"),
          entity = requestEntity(request("select id from records limit 1"))))
        unauthorized.status shouldBe StatusCodes.Unauthorized
        assertSafe(error(unauthorized), "UNAUTHORIZED", serviceToken)
      }
    }

    "map every typed pre-stream EngineError code exactly" in {
      val expected = Vector(
        "INVALID_SQL" -> StatusCodes.BadRequest,
        "UNSUPPORTED_SQL" -> StatusCodes.BadRequest,
        "UNSUPPORTED_TYPE" -> StatusCodes.BadRequest,
        "TABLE_NOT_FOUND" -> StatusCodes.NotFound,
        "SNAPSHOT_NOT_FOUND" -> StatusCodes.NotFound,
        "SCAN_LIMIT_EXCEEDED" -> StatusCodes.UnprocessableEntity,
        "OVERLOADED" -> StatusCodes.TooManyRequests,
        "CATALOG_UNAVAILABLE" -> StatusCodes.ServiceUnavailable,
        "TIMEOUT" -> StatusCodes.GatewayTimeout,
        "INTERNAL_EXECUTION_ERROR" -> StatusCodes.InternalServerError)
      val executor = new QueryExecutor {
        override def execute(value: QueryRequest): Future[QueryHandle] =
          Future.failed(new EngineExecutionException(EngineError(value.tenantId, s"safe-${value.tenantId}")))
      }

      withService(executorFactory = (_, _) => executor) { service =>
        expected.foreach { case (code, status) =>
          val response = post(service, request(
            sql = "select id from records limit 1",
            tenantId = code))
          withClue(code) {
            response.status shouldBe status
            val queryError = error(response)
            queryError.code shouldBe code
            queryError.message shouldBe s"safe-$code"
            UUID.fromString(queryError.correlationId)
          }
        }
      }
    }

    "preserve duplicate and overload admission and make DELETE cancellation idempotent" in {
      val control = new HoldingExecutor
      withService(
        serverSettings = settings(maxActiveQueries = 1),
        executorFactory = (_, _) => control) { service =>
        val identity = UUID.randomUUID()
        val first = post(service, request(
          "select id from records limit 10",
          queryId = identity))
        first.status shouldBe StatusCodes.OK

        val duplicate = post(service, request(
          "select id from records limit 10",
          queryId = identity))
        duplicate.status shouldBe StatusCodes.Conflict
        assertSafe(error(duplicate), "DUPLICATE_QUERY")

        val overloaded = post(service, request(
          "select id from records limit 10",
          queryId = UUID.randomUUID()))
        overloaded.status shouldBe StatusCodes.TooManyRequests
        assertSafe(error(overloaded), "OVERLOADED")

        val firstDelete = delete(service, identity)
        firstDelete.status shouldBe StatusCodes.OK
        body(firstDelete)
        val secondDelete = delete(service, identity)
        secondDelete.status shouldBe StatusCodes.OK
        body(secondDelete)
        intercept[Throwable](body(first))
        eventually {
          control.cancellations.get() shouldBe 1
          service.registry.activeCount shouldBe 0
        }
      }
    }

    "terminate a post-header timeout and clean up the registered handle" in {
      val cancellations = new AtomicInteger(0)
      val timeoutExecutor = new QueryExecutor {
        override def execute(value: QueryRequest): Future[QueryHandle] = Future.successful(QueryHandle(
          Source.single(ByteString("{\"columns\":[]"))
            .concat(Source.maybe[ByteString])
            .completionTimeout(150.millis)
            .mapMaterializedValue(_ => NotUsed),
          () => {
            cancellations.incrementAndGet()
            Future.successful(Done)
          }))
      }

      withService(executorFactory = (_, _) => timeoutExecutor) { service =>
        val response = post(service, request("select id from records limit 1"))
        response.status shouldBe StatusCodes.OK
        intercept[Throwable](body(response))
        eventually {
          cancellations.get() shouldBe 1
          service.registry.activeCount shouldBe 0
        }
      }
    }

    "cancel the registered handle and release admission when the HTTP client disconnects" in {
      val control = new HoldingExecutor
      withService(executorFactory = (_, _) => control) { service =>
        val response = post(service, request("select id from records limit 10"))
        response.status shouldBe StatusCodes.OK
        response.entity.dataBytes.runWith(Sink.cancelled)

        eventually {
          control.cancellations.get() shouldBe 1
          service.registry.activeCount shouldBe 0
        }
      }
    }

    "keep the 200 status and fail the entity when a real Paimon reader fails after headers" in {
      withService() { service =>
        val response = post(service, request("select id from reader_failure_records limit 10"))
        response.status shouldBe StatusCodes.OK

        val failure = intercept[Throwable](body(response))
        throwableText(failure) should not include warehouse.toString
        throwableText(failure) should not include pathSecret
        eventually(service.registry.activeCount shouldBe 0)
      }
    }

    "correlate unknown failures while exposing and logging only fixed safe text" in {
      val secret = s"unknown-secret-${warehouse.toString}-$serviceToken"
      val reportedId = new AtomicReference[String]()
      val reportedFailure = new AtomicReference[Throwable]()
      val executor = new QueryExecutor {
        override def execute(value: QueryRequest): Future[QueryHandle] =
          Future.failed(new RuntimeException(secret))
      }
      val reporter: (String, Throwable) => Unit = (correlationId, failure) => {
        reportedId.set(correlationId)
        reportedFailure.set(failure)
      }

      withService(executorFactory = (_, _) => executor, unknownFailureReporter = Some(reporter)) { service =>
        val response = post(service, request("select id from records limit 1"))
        response.status shouldBe StatusCodes.InternalServerError
        val queryError = error(response)
        queryError.code shouldBe "INTERNAL_EXECUTION_ERROR"
        queryError.message shouldBe "Query execution failed"
        queryError.toString should not include secret
        reportedId.get() shouldBe queryError.correlationId
        throwableText(reportedFailure.get()) should not include secret
        reportedFailure.get().getStackTrace should not be empty
      }
    }

    "report live readiness only while a usable real executor is initialized" in {
      val ready = new AtomicBoolean(false)
      withService(ready = ready) { service =>
        val live = send(service, HttpRequest(uri = service.uri("/health/live")))
        live.status shouldBe StatusCodes.OK
        body(live)

        val unavailable = send(service, HttpRequest(uri = service.uri("/health/ready")))
        unavailable.status shouldBe StatusCodes.ServiceUnavailable
        body(unavailable)

        ready.set(true)
        val available = send(service, HttpRequest(uri = service.uri("/health/ready")))
        available.status shouldBe StatusCodes.OK
        body(available)
      }

      val initialized = Main.initialize(settings()).value
      try initialized.isReady shouldBe true
      finally initialized.close()
      initialized.isReady shouldBe false
      Main.initialize(settings().copy(catalogs = Vector.empty)).left.value.code shouldBe "CATALOG_UNAVAILABLE"

      val missingDispatcherSystem = ActorSystem(
        "query-service-missing-dispatcher-it",
        ConfigFactory.parseString("pekko-query-server.blocking-dispatcher = null")
          .withFallback(ConfigFactory.load()))
      try {
        val initializationError = Main.initialize(settings())(missingDispatcherSystem).left.value
        initializationError.code shouldBe "INTERNAL_EXECUTION_ERROR"
        initializationError.message shouldBe "Query service initialization failed"
        initializationError.toString should not include warehouse.toString
        initializationError.toString should not include serviceToken
      } finally Await.result(missingDispatcherSystem.terminate(), 5.seconds)
    }
  }

  private def withService(
      serverSettings: ServerSettings = settings(),
      ready: AtomicBoolean = new AtomicBoolean(true),
      executorFactory: (CatalogRegistry, ServerSettings) => QueryExecutor = realExecutor(),
      unknownFailureReporter: Option[(String, Throwable) => Unit] = None)(
      test: RunningService => Unit): Unit = {
    val catalogs = CatalogRegistry.create(serverSettings.catalogs).value
    val registry = new QueryRegistry(serverSettings.maxActiveQueries)
    val executor = executorFactory(catalogs, serverSettings)
    val route = new QueryRoutes(
      serverSettings,
      registry,
      executor,
      () => ready.get() && executor.isReady,
      unknownFailureReporter).routes
    var binding: ServerBinding = null
    try {
      binding = Await.result(Http().newServerAt("127.0.0.1", 0).bind(route), 5.seconds)
      test(new RunningService(binding, registry))
    } finally {
      if (binding != null) Await.result(binding.terminate(3.seconds), 5.seconds)
      catalogs.close()
    }
  }

  private def realExecutor(): (CatalogRegistry, ServerSettings) => QueryExecutor =
    (catalogs, settings) => PaimonQueryExecutor(
      new SqlPlanner(catalogs),
      catalogs,
      new PredicateCompiler,
      new PaimonScanPlanner(catalogs, settings.maxSplits))

  private def post(service: RunningService, value: QueryRequest): HttpResponse =
    send(service, HttpRequest(
      method = HttpMethods.POST,
      uri = service.uri("/internal/v1/queries"),
      headers = List(authHeader),
      entity = requestEntity(value)))

  private def delete(service: RunningService, queryId: UUID): HttpResponse =
    send(service, HttpRequest(
      method = HttpMethods.DELETE,
      uri = service.uri(s"/internal/v1/queries/$queryId/attempts/1"),
      headers = List(authHeader)))

  private def send(service: RunningService, request: HttpRequest): HttpResponse =
    Await.result(Http().singleRequest(request), 5.seconds)

  private def body(response: HttpResponse): String =
    Await.result(response.entity.dataBytes.runFold(ByteString.empty)(_ ++ _), 5.seconds).utf8String

  private def error(response: HttpResponse): QueryError = {
    response.entity.contentType.mediaType.isApplication shouldBe true
    val parsed = body(response).parseJson.convertTo[QueryError]
    UUID.fromString(parsed.correlationId)
    parsed
  }

  private def assertSafe(value: QueryError, code: String, forbidden: String*): Unit = {
    value.code shouldBe code
    value.message.trim should not be empty
    UUID.fromString(value.correlationId)
    forbidden.foreach(value.toString should not include _)
  }

  private def requestEntity(value: QueryRequest): HttpEntity.Strict =
    HttpEntity(ContentTypes.`application/json`, value.toJson.compactPrint)

  private def request(
      sql: String,
      snapshot: Option[Long] = None,
      catalog: String = "local",
      tenantId: String = "tenant-a",
      queryId: UUID = UUID.randomUUID(),
      limits: QueryLimits = QueryLimits(1000, 30000, 256, 2)): QueryRequest =
    QueryRequest(
      protocolVersion = "1",
      queryId = queryId,
      attempt = 1,
      tenantId = tenantId,
      catalog = catalog,
      database = "default",
      sql = sql,
      snapshot = snapshot,
      limits = limits)

  private def settings(
      maxRequestBytes: Long = 64 * 1024,
      maxActiveQueries: Int = 4): ServerSettings =
    ServerSettings(
      internalHost = "127.0.0.1",
      internalPort = 8091,
      serviceToken = serviceToken,
      maxRequestBytes = maxRequestBytes,
      maxRows = 1000,
      maxTimeoutMillis = 30000,
      maxSplits = 256,
      maxParallelism = 4,
      maxActiveQueries = maxActiveQueries,
      catalogs = Vector(CatalogSettings(
        alias = "local",
        metastore = "filesystem",
        warehouse = warehouse.toUri.toString,
        options = Map("cache-enabled" -> "false"))))

  private def authHeader: Authorization = Authorization(OAuth2BearerToken(serviceToken))

  private def createRecordsTable(catalog: Catalog): (Long, Long) = {
    val schema = Schema.newBuilder()
      .column("id", DataTypes.INT().notNull())
      .column("name", DataTypes.STRING())
      .option("bucket", "1")
      .option("bucket-key", "id")
      .build()
    catalog.createTable(Identifier.create("default", "records"), schema, false)
    val table = catalog.getTable(Identifier.create("default", "records"))
    write(table, Vector(1 -> "old"))
    val first = table.latestSnapshot().orElseThrow().id()
    write(table, Vector(2 -> "new", 3 -> "third"))
    val latest = table.latestSnapshot().orElseThrow().id()
    first -> latest
  }

  private def createWideTable(catalog: Catalog): Unit = {
    val schema = Schema.newBuilder()
      .column("id", DataTypes.INT().notNull())
      .option("bucket", "2")
      .option("bucket-key", "id")
      .option("scan.max-splits-per-task", "1")
      .build()
    catalog.createTable(Identifier.create("default", "wide_records"), schema, false)
    val table = catalog.getTable(Identifier.create("default", "wide_records"))
    val builder = table.newBatchWriteBuilder()
    val batchWrite = builder.newWrite()
    var commit: BatchTableCommit = null
    try {
      commit = builder.newCommit()
      val rowsByBucket = scala.collection.mutable.Map.empty[Int, GenericRow]
      var id = 0
      while (rowsByBucket.size < 2) {
        val row = GenericRow.of(Int.box(id))
        rowsByBucket.getOrElseUpdate(batchWrite.getBucket(row), row)
        id += 1
      }
      rowsByBucket.toVector.sortBy(_._1).foreach { case (_, row) => batchWrite.write(row) }
      commit.commit(batchWrite.prepareCommit())
    } finally closeWrite(batchWrite, Option(commit))
  }

  private def createReaderFailureTable(catalog: Catalog): Unit = {
    val schema = Schema.newBuilder()
      .column("id", DataTypes.INT().notNull())
      .option("bucket", "1")
      .option("bucket-key", "id")
      .build()
    catalog.createTable(Identifier.create("default", "reader_failure_records"), schema, false)
    val table = catalog.getTable(Identifier.create("default", "reader_failure_records"))
    val builder = table.newBatchWriteBuilder()
    val batchWrite = builder.newWrite()
    var commit: BatchTableCommit = null
    try {
      commit = builder.newCommit()
      batchWrite.write(GenericRow.of(Int.box(1)))
      commit.commit(batchWrite.prepareCommit())
    } finally closeWrite(batchWrite, Option(commit))
  }

  private def write(table: Table, rows: Vector[(Int, String)]): Unit = {
    val builder = table.newBatchWriteBuilder()
    val batchWrite = builder.newWrite()
    var commit: BatchTableCommit = null
    try {
      commit = builder.newCommit()
      rows.foreach { case (id, name) =>
        batchWrite.write(GenericRow.of(Int.box(id), BinaryString.fromString(name)))
      }
      commit.commit(batchWrite.prepareCommit())
    } finally closeWrite(batchWrite, Option(commit))
  }

  private def closeWrite(write: BatchTableWrite, commit: Option[BatchTableCommit]): Unit = {
    var failure: Throwable = null
    try write.close()
    catch { case error: Throwable => failure = error }
    commit.foreach { acquired =>
      try acquired.close()
      catch {
        case error: Throwable if failure != null => failure.addSuppressed(error)
        case error: Throwable                    => failure = error
      }
    }
    if (failure != null) throw failure
  }

  private def deleteFirstDataFile(tableName: String): Unit = {
    val paths = Files.walk(warehouse)
    try {
      val dataFile = paths.iterator().asScala
        .filter(path => Files.isRegularFile(path))
        .find(path => path.toString.contains(tableName) && path.toString.contains("bucket-"))
        .getOrElse(throw new IllegalStateException(s"No data file found for $tableName"))
      Files.delete(dataFile)
    } finally paths.close()
  }

  private def filesystemCatalog(root: Path): Catalog =
    CatalogFactory.createCatalog(CatalogContext.create(Options.fromMap(Map(
      "metastore" -> "filesystem",
      "warehouse" -> root.toUri.toString).asJava)))

  private def deleteRecursively(root: Path): Unit = {
    if (root != null && Files.exists(root)) {
      val paths = Files.walk(root)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(path => Files.deleteIfExists(path))
      finally paths.close()
    }
  }

  private def throwableText(error: Throwable): String = {
    val values = Vector.newBuilder[String]
    var current = error
    while (current != null) {
      values += Option(current.getMessage).getOrElse("")
      current.getSuppressed.foreach(value => values += Option(value.getMessage).getOrElse(""))
      current = current.getCause
    }
    values.result().mkString(" ")
  }

  private final class RunningService(val binding: ServerBinding, val registry: QueryRegistry) {
    def uri(path: String): Uri =
      Uri.from(scheme = "http", host = "127.0.0.1", port = binding.localAddress.getPort).withPath(Uri.Path(path))
  }

  private final class HoldingExecutor extends QueryExecutor {
    val cancellations = new AtomicInteger(0)
    private val terminal = Promise[ByteString]()

    override def execute(value: QueryRequest): Future[QueryHandle] = Future.successful(QueryHandle(
      Source.single(ByteString("{\"columns\":[]"))
        .concat(Source.future(terminal.future))
        .mapMaterializedValue(_ => NotUsed),
      () => {
        cancellations.incrementAndGet()
        terminal.tryFailure(EngineExecutionException.cancelled())
        Future.successful(Done)
      }))
  }
}

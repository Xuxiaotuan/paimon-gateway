package com.company.paimon.queryserver.runtime

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Keep, Sink, Source}
import org.apache.pekko.stream.testkit.scaladsl.TestSource
import org.apache.pekko.util.ByteString
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.math.{BigDecimal => JBigDecimal}
import scala.collection.immutable.VectorMap
import scala.collection.mutable
import scala.concurrent.Await
import scala.concurrent.duration._

class PreviewJsonEncoderSpec extends AnyWordSpec with Matchers with BeforeAndAfterAll {
  private implicit val system: ActorSystem = ActorSystem("preview-json-encoder-spec")

  override protected def afterAll(): Unit = {
    Await.result(system.terminate(), 5.seconds)
    super.afterAll()
  }

  "PreviewJsonEncoder" should {
    "emit the exact empty preview object" in {
      val chunks = drain(Source.empty.via(new PreviewJsonEncoder(
        columns = Vector("id"),
        types = Vector("INT"),
        maxRows = 2)))

      body(chunks) shouldBe
        """{"columns":["id"],"types":["INT"],"rows":[],"truncated":false}"""
    }

    "escape strings and encode null and nested immutable values exactly" in {
      val row = Vector[Any](
        "line\n\"quoted\"\\",
        null,
        Vector[Any](1, true, new JBigDecimal("12.340")),
        VectorMap[String, Any]("a" -> "雪", "b" -> null))
      val chunks = drain(Source.single(row).via(new PreviewJsonEncoder(
        columns = Vector("text", "missing", "nested", "object"),
        types = Vector("STRING", "STRING", "ARRAY<DECIMAL>", "MAP<STRING,STRING>"),
        maxRows = 1)))

      body(chunks) shouldBe
        """{"columns":["text","missing","nested","object"],"types":["STRING","STRING","ARRAY<DECIMAL>","MAP<STRING,STRING>"],"rows":[["line\n\"quoted\"\\",null,[1,true,12.340],{"a":"雪","b":null}]],"truncated":false}"""
    }

    "emit maxRows rows without truncation when upstream completes at the limit" in {
      val chunks = drain(Source(Vector(Vector[Any](1), Vector[Any](2))).via(new PreviewJsonEncoder(
        columns = Vector("id"),
        types = Vector("INT"),
        maxRows = 2)))

      body(chunks) shouldBe
        """{"columns":["id"],"types":["INT"],"rows":[[1],[2]],"truncated":false}"""
    }

    "consume only maxRows plus one rows, cancel upstream, and mark truncation" in {
      val received = mutable.ArrayBuffer.empty[ByteString]
      val (upstream, completed) = TestSource.probe[Vector[Any]]
        .via(new PreviewJsonEncoder(Vector("id"), Vector("INT"), maxRows = 2))
        .toMat(Sink.foreach(received += _))(Keep.both)
        .run()

      upstream.expectRequest()
      upstream.sendNext(Vector[Any](1))
      upstream.expectRequest()
      upstream.sendNext(Vector[Any](2))
      upstream.expectRequest()
      upstream.sendNext(Vector[Any](3))
      upstream.expectCancellation()
      Await.result(completed, 3.seconds)

      body(received.toVector) shouldBe
        """{"columns":["id"],"types":["INT"],"rows":[[1],[2]],"truncated":true}"""
    }

    "support LIMIT zero by using the first row only as truncation evidence" in {
      val chunks = drain(Source.single(Vector[Any](1)).via(new PreviewJsonEncoder(
        columns = Vector("id"),
        types = Vector("INT"),
        maxRows = 0)))

      body(chunks) shouldBe
        """{"columns":["id"],"types":["INT"],"rows":[],"truncated":true}"""
    }

    "bound every emitted ByteString chunk while retaining at most one input row" in {
      val maxChunkBytes = 17
      val large = ("雪\"\\\n" * 200) + "tail"
      val chunks = drain(Source.single(Vector[Any](large)).via(new PreviewJsonEncoder(
        columns = Vector("value"),
        types = Vector("STRING"),
        maxRows = 1,
        maxChunkBytes = maxChunkBytes)))

      chunks should not be empty
      all(chunks.map(_.length)) should be <= maxChunkBytes
      body(chunks) should include("\"truncated\":false")
      body(chunks) should include("tail")
    }

    "fail the stream before emitting more than the configured result-byte budget" in {
      val failure = intercept[EngineExecutionException] {
        drain(Source.single(Vector[Any]("x" * 200)).via(new PreviewJsonEncoder(
          columns = Vector("value"),
          types = Vector("STRING"),
          maxRows = 1,
          maxResultBytes = 64)))
      }

      failure.error.code shouldBe "SCAN_LIMIT_EXCEEDED"
      failure.error.message shouldBe "Preview result exceeds configured byte limit"
    }
  }

  private def drain(source: Source[ByteString, _]): Vector[ByteString] = {
    val chunks = mutable.ArrayBuffer.empty[ByteString]
    Await.result(source.runForeach(chunks += _), 3.seconds)
    chunks.toVector
  }

  private def body(chunks: Seq[ByteString]): String = chunks.iterator.map(_.utf8String).mkString
}

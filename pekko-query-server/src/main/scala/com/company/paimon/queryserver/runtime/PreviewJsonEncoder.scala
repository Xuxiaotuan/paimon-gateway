package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.protocol.EngineError
import org.apache.pekko.stream.stage.{GraphStage, GraphStageLogic, InHandler, OutHandler}
import org.apache.pekko.stream.{Attributes, FlowShape, Inlet, Outlet}
import org.apache.pekko.util.ByteString
import spray.json._

import java.nio.charset.StandardCharsets
import scala.collection.immutable.VectorMap

final class PreviewJsonEncoder(
    columns: Vector[String],
    types: Vector[String],
    maxRows: Int,
    maxChunkBytes: Int = 8192,
    maxResultBytes: Long = Long.MaxValue)
    extends GraphStage[FlowShape[Vector[Any], ByteString]] {
  require(columns != null, "columns must be present")
  require(types != null, "types must be present")
  require(maxRows >= 0, "maxRows must not be negative")
  require(maxChunkBytes >= 4, "maxChunkBytes must be at least four")
  require(maxResultBytes > 0, "maxResultBytes must be positive")

  private val inlet = Inlet[Vector[Any]]("PreviewJsonEncoder.in")
  private val outlet = Outlet[ByteString]("PreviewJsonEncoder.out")
  override val shape: FlowShape[Vector[Any], ByteString] = FlowShape(inlet, outlet)
  override def initialAttributes: Attributes = Attributes.inputBuffer(initial = 1, max = 1)

  private val prefix =
    s"{\"columns\":${JsArray(columns.map(JsString.apply)).compactPrint}," +
      s"\"types\":${JsArray(types.map(JsString.apply)).compactPrint},\"rows\":["

  override def createLogic(inheritedAttributes: Attributes): GraphStageLogic = new GraphStageLogic(shape) {
    private var chunks: Iterator[ByteString] = utf8Chunks(prefix)
    private var emittedRows = 0
    private var upstreamFinished = false
    private var finishing = false
    private var emittedBytes = 0L

    setHandler(inlet, new InHandler {
      override def onPush(): Unit = {
        val row = grab(inlet)
        if (emittedRows < maxRows) {
          val separator = if (emittedRows == 0) "" else ","
          emittedRows += 1
          chunks = utf8Chunks(separator + encodeRow(row))
        } else {
          cancel(inlet)
          chunks = utf8Chunks(suffix(truncated = true))
          finishing = true
        }
        advance()
      }

      override def onUpstreamFinish(): Unit = {
        upstreamFinished = true
        if (isAvailable(outlet)) advance()
      }
    })

    setHandler(outlet, new OutHandler {
      override def onPull(): Unit = advance()
    })

    private def advance(): Unit = {
      if (chunks.hasNext) pushWithinBudget(chunks.next())
      else if (finishing) completeStage()
      else if (upstreamFinished) {
        chunks = utf8Chunks(suffix(truncated = false))
        finishing = true
        advance()
      } else if (!hasBeenPulled(inlet)) pull(inlet)
    }

    private def pushWithinBudget(chunk: ByteString): Unit = {
      if (chunk.length > maxResultBytes - emittedBytes) {
        failStage(new EngineExecutionException(
          EngineError.scanLimitExceeded("Preview result exceeds configured byte limit")))
      } else {
        emittedBytes += chunk.length
        push(outlet, chunk)
      }
    }
  }

  private def suffix(truncated: Boolean): String =
    s"],\"truncated\":$truncated}"

  private def encodeRow(row: Vector[Any]): String = {
    if (row == null) throw invalidValue
    JsArray(row.map(jsonValue)).compactPrint
  }

  private def jsonValue(value: Any): JsValue = value match {
    case null                        => JsNull
    case text: String                => JsString(text)
    case boolean: Boolean            => JsBoolean(boolean)
    case number: Byte                => JsNumber(number.toInt)
    case number: Short               => JsNumber(number.toInt)
    case number: Int                 => JsNumber(number)
    case number: Long                => JsNumber(number)
    case number: Float if number.isFinite => JsNumber(BigDecimal(number.toString))
    case number: Double if number.isFinite => JsNumber(BigDecimal(number.toString))
    case number: java.math.BigDecimal => JsNumber(BigDecimal(number))
    case number: BigDecimal           => JsNumber(number)
    case values: Vector[_]            => JsArray(values.map(jsonValue))
    case values: Seq[_]               => JsArray(values.iterator.map(jsonValue).toVector)
    case values: collection.Map[_, _] =>
      val fields = values.iterator.map {
        case (key: String, nested) => key -> jsonValue(nested)
        case _                     => throw invalidValue
      }.toVector
      JsObject(VectorMap.from(fields))
    case _ => throw invalidValue
  }

  private def utf8Chunks(text: String): Iterator[ByteString] = new Iterator[ByteString] {
    private var offset = 0

    override def hasNext: Boolean = offset < text.length

    override def next(): ByteString = {
      if (!hasNext) throw new NoSuchElementException("next on empty JSON chunk iterator")
      val start = offset
      var bytes = 0
      while (offset < text.length) {
        val codePoint = text.codePointAt(offset)
        val width = utf8Width(codePoint)
        if (bytes + width > maxChunkBytes && offset > start) {
          return ByteString(text.substring(start, offset), StandardCharsets.UTF_8)
        }
        bytes += width
        offset += Character.charCount(codePoint)
      }
      ByteString(text.substring(start, offset), StandardCharsets.UTF_8)
    }
  }

  private def utf8Width(codePoint: Int): Int =
    if (codePoint <= 0x7f) 1
    else if (codePoint <= 0x7ff) 2
    else if (codePoint <= 0xffff) 3
    else 4

  private def invalidValue: EngineExecutionException =
    new EngineExecutionException(EngineError.internal("Preview row contains an unsupported JSON value"))
}

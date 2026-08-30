package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.protocol.QueryRequest
import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString

import scala.concurrent.Future

trait QueryExecutor {
  def execute(request: QueryRequest): Future[QueryHandle]

  def isReady: Boolean = true
}

final case class QueryHandle(entity: Source[ByteString, NotUsed], cancel: () => Future[Done])

object QueryExecutor {
  val unavailable: QueryExecutor = new QueryExecutor {
    override def execute(request: QueryRequest): Future[QueryHandle] =
      Future.failed(new UnsupportedOperationException("Query execution is not implemented in Task 3"))

    override val isReady: Boolean = false
  }
}

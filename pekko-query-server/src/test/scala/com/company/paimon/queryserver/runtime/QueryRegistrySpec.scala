package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.protocol.QueryIdentity
import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

class QueryRegistrySpec extends AnyWordSpec with Matchers with ScalaFutures with Eventually {
  private implicit val executionContext: ExecutionContext = ExecutionContext.global

  "QueryRegistry" should {
    "cancel a registered handle only once when cancellation is concurrent" in {
      val registry = new QueryRegistry(1)
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val cancellationCalls = new AtomicInteger(0)
      val cancellationResult = Promise[Done]()
      val handle = QueryHandle(Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed), () => {
        cancellationCalls.incrementAndGet()
        cancellationResult.future
      })
      val gate = Promise[Unit]()
      val cancellationRequests = new CountDownLatch(16)

      val reservation = accepted(registry.reserve(identity))
      registry.attach(reservation, handle) shouldBe true
      val cancellations = (1 to 16).map { _ =>
        Future {
          Await.result(gate.future, 3.seconds)
          val cancellation = registry.cancel(identity)
          cancellationRequests.countDown()
          cancellation
        }.flatMap(cancellation => cancellation)
      }
      gate.success(())

      cancellationRequests.await(3, TimeUnit.SECONDS) shouldBe true
      eventually {
        cancellationCalls.get() shouldBe 1
      }
      cancellationResult.success(Done)
      val completedCancellations: Future[Seq[Boolean]] = Future.sequence(cancellations)
      whenReady(completedCancellations) { results =>
        results should contain only true
      }
      eventually {
        registry.activeCount shouldBe 0
      }
    }

    "retain capacity when cancellation fails until the active stream terminates" in {
      val registry = new QueryRegistry(1)
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val cancellationCalls = new AtomicInteger(0)
      val handle = QueryHandle(Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed), () => {
        cancellationCalls.incrementAndGet()
        Future.failed(new RuntimeException("cancellation failed"))
      })

      val reservation = accepted(registry.reserve(identity))
      registry.attach(reservation, handle) shouldBe true
      whenReady(registry.cancel(identity).failed) { failure =>
        failure.getMessage shouldBe "cancellation failed"
      }
      cancellationCalls.get() shouldBe 1
      registry.activeCount shouldBe 1
      registry.release(reservation)
      eventually {
        registry.activeCount shouldBe 0
      }
    }

    "ignore a stale terminal release after the same identity is readmitted" in {
      val registry = new QueryRegistry(1)
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val oldHandle = QueryHandle(Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed), () => Future.successful(Done))
      val newHandle = QueryHandle(Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed), () => Future.successful(Done))

      val oldReservation = accepted(registry.reserve(identity))
      registry.attach(oldReservation, oldHandle) shouldBe true
      whenReady(registry.cancel(identity))(_ shouldBe true)

      val newReservation = accepted(registry.reserve(identity))
      registry.attach(newReservation, newHandle) shouldBe true
      registry.release(oldReservation)

      registry.activeCount shouldBe 1
      registry.reserve(QueryIdentity(UUID.randomUUID(), 1)) shouldBe ReservationResult.Overloaded
      registry.release(newReservation)
    }

    "complete cancellation invoked after a reservation has already failed" in {
      val entry = new QueryEntry

      entry.completePendingCancellation()

      whenReady(entry.cancel())(_ shouldBe false)
    }

    "retain admission after terminal release until tracked handle cancellation completes" in {
      val registry = new QueryRegistry(1)
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val neverCompletes = Promise[Done]()
      val handle = QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => neverCompletes.future)
      val reservation = accepted(registry.reserve(identity))
      registry.attach(reservation, handle) shouldBe true

      val cancellation = registry.cancel(identity)
      registry.release(reservation)

      cancellation.isCompleted shouldBe false
      registry.activeCount shouldBe 1
      neverCompletes.success(Done)
      whenReady(cancellation)(_ shouldBe true)
      eventually {
        registry.activeCount shouldBe 0
      }
    }

    "delay a release-first cancellation until the registered handle cleanup completes" in {
      val registry = new QueryRegistry(1)
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val cancellationCalls = new AtomicInteger(0)
      val cleanup = Promise[Done]()
      val handle = QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => {
          cancellationCalls.incrementAndGet()
          cleanup.future
        })
      val reservation = accepted(registry.reserve(identity))
      registry.attach(reservation, handle) shouldBe true

      registry.release(reservation)
      val lateCancellation = registry.cancel(identity)

      intercept[TimeoutException] {
        Await.result(lateCancellation, 250.millis)
      }
      registry.activeCount shouldBe 1
      cancellationCalls.get() shouldBe 1
      cleanup.success(Done)
      whenReady(lateCancellation)(_ shouldBe false)
      eventually {
        registry.activeCount shouldBe 0
      }
      cancellationCalls.get() shouldBe 1
      whenReady(registry.cancel(identity))(_ shouldBe false)
    }

    "propagate release-first cleanup failure to a late cancellation without cancelling twice" in {
      val registry = new QueryRegistry(1)
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val cancellationCalls = new AtomicInteger(0)
      val cleanup = Promise[Done]()
      val expected = new RuntimeException("tracked cleanup failed")
      val handle = QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => {
          cancellationCalls.incrementAndGet()
          cleanup.future
        })
      val reservation = accepted(registry.reserve(identity))
      registry.attach(reservation, handle) shouldBe true

      registry.release(reservation)
      val lateCancellation = registry.cancel(identity)

      intercept[TimeoutException] {
        Await.result(lateCancellation, 250.millis)
      }
      registry.activeCount shouldBe 1
      cancellationCalls.get() shouldBe 1
      cleanup.failure(expected)
      whenReady(lateCancellation.failed)(_ shouldBe expected)
      eventually {
        registry.activeCount shouldBe 0
      }
      cancellationCalls.get() shouldBe 1
    }

    "chain cancellation promise installation across terminal transition to tracked cleanup" in {
      val beforeInstall = new CountDownLatch(1)
      val allowInstall = new CountDownLatch(1)
      val cancellationCalls = new AtomicInteger(0)
      val cleanup = Promise[Done]()
      val expected = new RuntimeException("interleaved cleanup failed")
      val entry = new QueryEntry(beforeCancellationInstall = () => {
        beforeInstall.countDown()
        if (!allowInstall.await(3, TimeUnit.SECONDS)) {
          throw new AssertionError("timed out waiting to install cancellation promise")
        }
      })
      val handle = QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => {
          cancellationCalls.incrementAndGet()
          cleanup.future
        })
      entry.attach(handle) shouldBe true

      val cancellation = Future(entry.cancel()).flatMap(identity)
      beforeInstall.await(3, TimeUnit.SECONDS) shouldBe true
      val terminalCleanup = entry.completeStreamTermination()
      cancellationCalls.get() shouldBe 1
      allowInstall.countDown()

      intercept[TimeoutException] {
        Await.result(cancellation, 250.millis)
      }
      cleanup.failure(expected)
      whenReady(terminalCleanup.failed)(_ shouldBe expected)
      whenReady(cancellation.failed)(_ shouldBe expected)
      cancellationCalls.get() shouldBe 1
    }

    "reject new reservations and await every current cleanup once draining starts" in {
      val registry = new QueryRegistry(2)
      val firstIdentity = QueryIdentity(UUID.randomUUID(), 1)
      val secondIdentity = QueryIdentity(UUID.randomUUID(), 1)
      val firstCleanup = Promise[Done]()
      val secondCleanup = Promise[Done]()
      val firstCalls = new AtomicInteger(0)
      val secondCalls = new AtomicInteger(0)
      val firstReservation = accepted(registry.reserve(firstIdentity))
      val secondReservation = accepted(registry.reserve(secondIdentity))
      registry.attach(firstReservation, QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => {
          firstCalls.incrementAndGet()
          firstCleanup.future
        })) shouldBe true
      registry.attach(secondReservation, QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => {
          secondCalls.incrementAndGet()
          secondCleanup.future
        })) shouldBe true

      val draining = registry.drain()

      registry.drain() should be theSameInstanceAs draining
      registry.reserve(QueryIdentity(UUID.randomUUID(), 1)) shouldBe ReservationResult.Overloaded
      eventually {
        firstCalls.get() shouldBe 1
        secondCalls.get() shouldBe 1
      }
      draining.isCompleted shouldBe false
      firstCleanup.success(Done)
      eventually(registry.activeCount shouldBe 1)
      draining.isCompleted shouldBe false
      secondCleanup.success(Done)

      Await.result(draining, 3.seconds) shouldBe Done
      registry.activeCount shouldBe 0
      registry.release(firstReservation)
      registry.release(secondReservation)
      registry.activeCount shouldBe 0
    }

    "wait for a reserved query to attach and complete cleanup while draining" in {
      val registry = new QueryRegistry(1)
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val cleanup = Promise[Done]()
      val cancellationCalls = new AtomicInteger(0)
      val reservation = accepted(registry.reserve(identity))

      val draining = registry.drain()

      draining.isCompleted shouldBe false
      registry.attach(reservation, QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => {
          cancellationCalls.incrementAndGet()
          cleanup.future
        })) shouldBe true
      eventually(cancellationCalls.get() shouldBe 1)
      draining.isCompleted shouldBe false
      cleanup.success(Done)

      Await.result(draining, 3.seconds) shouldBe Done
      registry.activeCount shouldBe 0
    }

    "await every cleanup before propagating a drain failure" in {
      val registry = new QueryRegistry(2)
      val failedCleanup = Promise[Done]()
      val successfulCleanup = Promise[Done]()
      val expected = new RuntimeException("drain cleanup failed")
      val first = accepted(registry.reserve(QueryIdentity(UUID.randomUUID(), 1)))
      val second = accepted(registry.reserve(QueryIdentity(UUID.randomUUID(), 1)))
      registry.attach(first, QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => failedCleanup.future)) shouldBe true
      registry.attach(second, QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => successfulCleanup.future)) shouldBe true

      val draining = registry.drain()
      failedCleanup.failure(expected)

      eventually(registry.activeCount shouldBe 1)
      draining.isCompleted shouldBe false
      successfulCleanup.success(Done)

      Await.result(draining.failed, 3.seconds) shouldBe expected
      registry.activeCount shouldBe 0
    }
  }

  private def accepted(result: ReservationResult): QueryReservation = result match {
    case ReservationResult.Accepted(reservation) => reservation
    case other                                   => fail(s"expected accepted reservation, got $other")
  }
}

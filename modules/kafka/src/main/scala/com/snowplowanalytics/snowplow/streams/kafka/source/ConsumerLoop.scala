/*
 * Copyright (c) 2026-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.streams.kafka.source

import cats.implicits._
import org.apache.kafka.clients.consumer.{Consumer, ConsumerRebalanceListener, ConsumerRecords, OffsetAndMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.RebalanceInProgressException
import org.slf4j.LoggerFactory

import java.time.Duration
import java.util.{Collection => JCollection}
import java.util.concurrent.{CompletableFuture, LinkedBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import KafkaSource.offsetAndMetadataSemigroup

private[source] sealed trait KafkaAction

private[source] object KafkaAction {
  final case class Records(records: ConsumerRecords[Array[Byte], Array[Byte]]) extends KafkaAction

  /** Every partition assigned after the rebalance, not only those it added */
  final case class Assigned(partitions: Set[TopicPartition]) extends KafkaAction

  /**
   * The consumer thread stays blocked until a commit with `releasesRevocation` reaches it, or the
   * final commit, or until [[ConsumerLoop.stop]]
   */
  final case class Revoked(partitions: Set[TopicPartition]) extends KafkaAction

  /** Unlike [[Revoked]], the consumer thread does not wait for the stream */
  final case class Lost(partitions: Set[TopicPartition]) extends KafkaAction

  /**
   * A broker has answered a fetch since the previous check, see [[ConsumerLoop.signalFetches]], and
   * no `poll` has returned records meanwhile
   */
  case object Idle extends KafkaAction
  final case class Failed(t: Throwable) extends KafkaAction
}

/**
 * The one thread that uses the `KafkaConsumer`. `KafkaConsumer` is not thread-safe, so every call
 * on it, commits included, is made from inside [[run]], except `close`, which the caller makes
 * after [[run]] returns.
 *
 * The stream takes [[KafkaAction]]s from [[takeActions]], and asks for commits with [[commit]].
 *
 * It runs once: `stopping` and `finished` are never reset, which relies on the common-streams
 * contract that a source's stream is run only once.
 *
 * Two markers drive shutdown. `stopping` asks [[run]] to stop: it is set by [[stop]], which the
 * caller makes only after the stream's last commit and the final commit. `finished` says [[run]]
 * has returned, for whatever reason: from then on no commit can run, so [[commit]] rejects every
 * request.
 */
private[source] final class ConsumerLoop(
  topic: String,
  commitTimeout: Duration
) {
  import ConsumerLoop._

  private val actions  = new LinkedBlockingQueue[KafkaAction]()
  private val commits  = new LinkedBlockingQueue[CommitRequest]()
  private val stopping = new AtomicBoolean(false)

  /**
   * Guards `finished` and `failure`, so that no commit request is enqueued after the last one is
   * failed
   */
  private val lock = new Object
  private var finished = false

  /**
   * The error [[run]] failed with, if any: the cause of every [[ConsumerLoop.FinishedException]]
   */
  private var failure: Option[Throwable] = None

  /**
   * Offsets of commits refused during a rebalance, see [[commitOwned]]. Used on the consumer thread
   * only
   */
  private var refused = Map.empty[TopicPartition, OffsetAndMetadata]

  /**
   * Set once the final commit reaches the consumer thread, and never reset: the stream has
   * finished, so no commit will release a revocation any more. Used on the consumer thread only
   */
  private var finalPhase = false

  /**
   * The final commit, held open while its offsets are refused, see [[runFinalCommit]], with the
   * `System.nanoTime` at which the wait started. Used on the consumer thread only
   */
  private var heldFinal: Option[(CommitRequest, Long)] = None

  /** The `System.nanoTime` of the last [[signalFetches]] check. Used on the consumer thread only */
  private var lastFetchCheck: Long = System.nanoTime

  /** `fetch-total` at the last [[signalFetches]] check. Used on the consumer thread only */
  private var lastFetchTotal: Double = 0.0

  /**
   * Whether a `poll` has returned records since the last [[signalFetches]] check. Used on the
   * consumer thread only
   */
  private var recordsSinceFetchCheck: Boolean = false

  /** Blocks until at least one action is available */
  def takeActions(): List[KafkaAction] = {
    val head = actions.take()
    val all  = new java.util.ArrayList[KafkaAction]()
    all.add(head)
    actions.drainTo(all)
    all.asScala.toList
  }

  /**
   * Completes once the offsets of partitions this consumer owns are committed or refused, see
   * [[commitOwned]], or fails with the error from `commitSync`, or with
   * [[ConsumerLoop.FinishedException]] once [[run]] has returned, whose cause is the error [[run]]
   * failed with, if any. An empty commit still commits the offsets refused earlier.
   */
  def commit(offsets: Map[TopicPartition, OffsetAndMetadata], releasesRevocation: Boolean): CompletableFuture[Unit] =
    enqueue(CommitRequest(offsets, releasesRevocation, isFinal = false, new CompletableFuture[Unit]()))

  /**
   * Commits the offsets still refused from earlier commits, waiting for the consumer group's
   * rebalance to finish if need be, see [[runFinalCommit]]. The caller sends it once, after the
   * stream's last commit and before [[stop]]. It fails as [[commit]] does.
   */
  def finalCommit(): CompletableFuture[Unit] =
    enqueue(CommitRequest(Map.empty, releasesRevocation = false, isFinal = true, new CompletableFuture[Unit]()))

  private def enqueue(request: CommitRequest): CompletableFuture[Unit] = {
    lock.synchronized {
      if (finished) request.result.completeExceptionally(new FinishedException(failure.orNull))
      else commits.put(request)
    }
    request.result
  }

  def stop(): Unit = stopping.set(true)

  /**
   * Runs on the consumer thread: subscribes `consumer` and polls it until [[stop]]. It does not
   * close `consumer`, which the caller owns. `NonFatal` errors are handed to the stream as
   * [[KafkaAction.Failed]], and logged here too, because a commit rejected with its
   * [[ConsumerLoop.FinishedException]] can fail the app before the stream takes the action; any
   * other error is thrown from here and never reaches the stream. However it returns, it then
   * rejects every queued and later commit request.
   */
  def run(consumer: Consumer[Array[Byte], Array[Byte]]): Unit = {
    var failed: Option[Throwable] = None
    try {
      consumer.subscribe(List(topic).asJava, listener(consumer))
      while (!stopping.get) {
        runCommits(consumer)
        if (!finalPhase && actions.size < MaxQueuedActions) consumer.resume(consumer.paused())
        val records = consumer.poll(PollTimeout)
        if (!records.isEmpty) {
          recordsSinceFetchCheck = true
          actions.put(KafkaAction.Records(records))
          if (actions.size >= MaxQueuedActions) consumer.pause(consumer.assignment())
        }
        signalFetches(consumer)
      }
    } catch {
      case NonFatal(t) =>
        log.error("The Kafka consumer loop failed", t)
        failed = Some(t)
        actions.put(KafkaAction.Failed(t))
    } finally finish(failed)
  }

  private def listener(consumer: Consumer[Array[Byte], Array[Byte]]): ConsumerRebalanceListener =
    new ConsumerRebalanceListener {

      /**
       * Under cooperative rebalancing and `group.protocol=consumer`, `partitions` holds only the
       * added partitions, while `assignment()` already holds every partition.
       *
       * The client calls this at the end of every completed rebalance, even one that assigns
       * nothing, while the member is stable and before it fetches from the new assignment. So this
       * is where a held final commit is retried, see [[runFinalCommit]], after pausing the
       * partitions the rebalance added.
       */
      def onPartitionsAssigned(partitions: JCollection[TopicPartition]): Unit = {
        actions.put(KafkaAction.Assigned(consumer.assignment().asScala.toSet))
        heldFinal.foreach { case (request, _) =>
          consumer.pause(consumer.assignment())
          runFinalCommit(consumer, request)
        }
      }

      /**
       * Inside `poll`, it blocks the consumer thread until the stream has committed what it
       * processed from the revoked partitions, running every commit the stream asks for meanwhile,
       * or until [[stop]].
       *
       * Once the final commit has reached the consumer thread, the stream has made all its commits,
       * so nothing would release the wait. This is then either a rebalance during the final
       * commit's wait, which this callback must not block (the rebalance cannot finish, so neither
       * can the final commit, and [[stop]] only comes after it), or `close` leaving the group. It
       * retries the final commit if it is held, which commits what is owed for the revoked
       * partitions while they are still owned, and returns at once.
       */
      def onPartitionsRevoked(partitions: JCollection[TopicPartition]): Unit =
        if (partitions.isEmpty || isFinished) ()
        else if (finalPhase) heldFinal.foreach { case (request, _) => runFinalCommit(consumer, request) }
        else {
          actions.put(KafkaAction.Revoked(partitions.asScala.toSet))
          var released = false
          while (!released && !stopping.get && !finalPhase)
            Option(commits.poll(PollTimeout.toMillis, TimeUnit.MILLISECONDS)).foreach { request =>
              runCommit(consumer, request)
              released = request.releasesRevocation
            }
        }

      /**
       * Called instead of `onPartitionsRevoked` when the consumer finds it has already left the
       * group, so the partitions may have a new owner. It runs no commit. Under the classic
       * protocol the consumer no longer owns these partitions once it returns, so [[commitOwned]]
       * drops their offsets. Under `group.protocol=consumer` the client clears them from the
       * assignment only after the callback completes, on its background thread, so a commit made in
       * between may still include them and fail with `CommitFailedException`.
       */
      override def onPartitionsLost(partitions: JCollection[TopicPartition]): Unit =
        actions.put(KafkaAction.Lost(partitions.asScala.toSet))
    }

  /**
   * Enqueues [[KafkaAction.Idle]] when `fetch-total` has risen since the previous check and no
   * `poll` has returned records meanwhile, at most once per [[FetchCheckInterval]], and never while
   * no partition is assigned. While records arrive they are the stream's signal of liveness, and
   * `None` keeps the meaning the `LowLevelSource` contract gives it: a fetch returned nothing.
   *
   * The client counts a fetch only when a broker's response arrives, empty responses included, and
   * never a failed fetch or one to an unreachable broker. An empty `poll` is no such signal: it
   * returns empty after its timeout whether or not a broker answered. Under
   * `group.protocol=consumer` fetches run on the client's background thread, so the counter can
   * rise between calls to `poll`.
   *
   * Two deliberate trade-offs. The metric counts fetches across all brokers, so while one broker
   * still answers, the source looks healthy even if others are unreachable. And while every
   * partition is paused for backpressure no fetch is made, so no signal is sent; batches are then
   * already waiting for the stream, and the health check measures how fast they are processed.
   */
  private def signalFetches(consumer: Consumer[Array[Byte], Array[Byte]]): Unit = {
    val now = System.nanoTime
    if (now - lastFetchCheck >= FetchCheckInterval.toNanos && !consumer.assignment().isEmpty) {
      lastFetchCheck = now
      val total = fetchTotal(consumer)
      if (total > lastFetchTotal && !recordsSinceFetchCheck) actions.put(KafkaAction.Idle)
      lastFetchTotal         = total
      recordsSinceFetchCheck = false
    }
  }

  private def runCommits(consumer: Consumer[Array[Byte], Array[Byte]]): Unit =
    Iterator.continually(commits.poll()).takeWhile(_ ne null).foreach(runCommit(consumer, _))

  private def runCommit(consumer: Consumer[Array[Byte], Array[Byte]], request: CommitRequest): Unit =
    if (request.isFinal) {
      finalPhase = true
      runFinalCommit(consumer, request)
    } else {
      val _ =
        try {
          commitOwned(consumer, request.offsets)
          request.result.complete(())
        } catch {
          case NonFatal(t) => request.result.completeExceptionally(t)
        }
    }

  /**
   * One attempt at the final commit. While offsets of partitions this consumer owns are still
   * refused, the request is held open and every assigned partition is paused. The re-join can only
   * complete inside a later `poll`, and every way it completes calls `onPartitionsAssigned`, which
   * retries the request; `onPartitionsRevoked` retries it too, while the revoked partitions are
   * still owned. It completes once nothing is left to commit: the offsets were committed, or their
   * partitions are no longer owned and [[commitOwned]] dropped them.
   *
   * The wait can also end early. [[commitOwned]] clears the refused offsets before `commitSync`, so
   * a retry that fails with an error other than a refusal, such as a `TimeoutException` while the
   * coordinator is unknown, or a `CommitFailedException` after the generation is reset, fails the
   * request, and those offsets are given up.
   *
   * A deliberate trade-off: there is no overall deadline. The broker bounds a rebalance, by
   * removing members that do not re-join within `max.poll.interval.ms`, and each attempt keeps its
   * `commitTimeout`. If the wait outlasts the pod's termination grace period, the pod is killed
   * without a clean `close`: its partitions move only after `session.timeout.ms`, and the refused
   * offsets' events are reprocessed.
   */
  private def runFinalCommit(consumer: Consumer[Array[Byte], Array[Byte]], request: CommitRequest): Unit =
    try {
      commitOwned(consumer, Map.empty)
      if (refused.isEmpty) {
        endWait("the final commit is complete")
        val _ = request.result.complete(())
      } else if (heldFinal.isEmpty) {
        log.info(
          s"Waiting for the consumer group's rebalance to finish before the final commit of offsets for: ${KafkaSource.formatForLog(refused.keySet)}"
        )
        consumer.pause(consumer.assignment())
        heldFinal = Some((request, System.nanoTime))
      }
    } catch {
      case NonFatal(t) =>
        endWait("the final commit failed")
        val _ = request.result.completeExceptionally(t)
    }

  private def endWait(outcome: String): Unit = {
    heldFinal.foreach { case (_, since) =>
      log.info(s"Stopped waiting for the consumer group's rebalance after ${(System.nanoTime - since) / 1000000} ms: $outcome")
    }
    heldFinal = None
  }

  /**
   * Commits only the partitions this consumer owns, so that it never overwrites a new owner's
   * offsets. The offsets of partitions it does not own are dropped, and logged at debug.
   *
   * Under the classic protocol, a commit refused with `RebalanceInProgressException` while the
   * consumer re-joins the group returns as if it succeeded, and its offsets are retried with the
   * next commit; they are given up, and their events may be reprocessed, when their partition is no
   * longer assigned by then, or when the consumer loop dies (see [[finish]]). At shutdown the final
   * commit waits for the re-join to finish instead, see [[runFinalCommit]]. Under
   * `group.protocol=consumer` the client fails such a commit with `CommitFailedException` instead,
   * which is not retried, so its events may be reprocessed.
   *
   * A retry can re-commit an offset for a partition that was lost and then assigned back, rewinding
   * the offset a newer owner committed meanwhile: that causes reprocessing, never skipping, because
   * a refused offset only comes from processed events.
   */
  private def commitOwned(
    consumer: Consumer[Array[Byte], Array[Byte]],
    toCommit: Map[TopicPartition, OffsetAndMetadata]
  ): Unit = {
    val owned           = consumer.assignment()
    val (keep, dropped) = (refused |+| toCommit).partition { case (tp, _) => owned.contains(tp) }
    refused = Map.empty
    if (dropped.nonEmpty)
      log.debug(s"Not committing offsets for partitions no longer assigned: ${KafkaSource.formatForLog(dropped.keySet)}")
    if (keep.nonEmpty)
      try consumer.commitSync(keep.asJava, commitTimeout)
      catch {
        case _: RebalanceInProgressException =>
          log.debug(
            s"Commit refused while the consumer re-joins the group, retrying it with the next commit: ${KafkaSource.formatForLog(keep.keySet)}"
          )
          refused = keep
      }
  }

  private def isFinished: Boolean = lock.synchronized(finished)

  /**
   * Runs on the consumer thread as [[run]] returns. The final commit completes only once nothing is
   * refused, and [[stop]] comes after it, so offsets can still be refused here only if the loop
   * died; they are given up.
   */
  private def finish(failed: Option[Throwable]): Unit = {
    lock.synchronized {
      finished = true
      failure  = failed
      (heldFinal.iterator.map(_._1) ++ Iterator.continually(commits.poll()).takeWhile(_ ne null))
        .foreach(_.result.completeExceptionally(new FinishedException(failed.orNull)))
    }
    endWait("the consumer loop has finished")
    if (refused.nonEmpty) {
      val partitions = KafkaSource.formatForLog(refused.keySet)
      log.warn(
        s"Offsets not committed at shutdown, because the consumer is re-joining the group. Their events may be reprocessed: $partitions"
      )
    }
  }
}

private[source] object ConsumerLoop {

  final case class CommitRequest(
    offsets: Map[TopicPartition, OffsetAndMetadata],
    releasesRevocation: Boolean,
    isFinal: Boolean,
    result: CompletableFuture[Unit]
  )

  final class FinishedException(cause: Throwable)
      extends IllegalStateException("The Kafka consumer loop has finished, so it runs no more commits", cause)

  /**
   * How long each call to `poll` may block. Commits, [[ConsumerLoop.stop]] and resuming paused
   * partitions all wait for `poll` to return, so this is also the longest they are delayed.
   *
   * Resuming is where it matters most. When the stream falls behind, every partition is paused, and
   * `poll` is still called, so that the consumer stays in the group and takes part in rebalances. A
   * paused `poll` returns nothing, and always waits out the whole timeout. So once the stream has
   * taken the queued batches, up to this long can pass before the consumer resumes and more batches
   * arrive. An app that finishes its queued batches sooner than that sits idle in the meantime.
   *
   * [[MaxQueuedActions]] sets how many batches are kept ready; this sets how quickly more follow
   * once they are taken. A shorter timeout keeps a fast app busier, at the cost of more turns of
   * the loop while paused. Records fetched before a pause stay in the client's buffer, so the first
   * `poll` after resuming usually returns them without waiting for a fetch.
   */
  val PollTimeout: Duration = Duration.ofMillis(50)

  /**
   * Actions on the queue, not yet taken by the stream, at which the consumer pauses its partitions.
   * Every kind of action counts, not only polled batches: the others are rare, and at worst pause
   * the consumer one batch early for one turn of the loop.
   */
  val MaxQueuedActions: Int = 2

  /** How often [[ConsumerLoop.signalFetches]] reads the consumer's `fetch-total` metric */
  val FetchCheckInterval: Duration = Duration.ofSeconds(1)

  private def fetchTotal(consumer: Consumer[Array[Byte], Array[Byte]]): Double =
    consumer
      .metrics()
      .asScala
      .iterator
      .collect {
        case (name, metric) if name.group == "consumer-fetch-manager-metrics" && name.name == "fetch-total" =>
          metric.metricValue
      }
      .collect { case d: java.lang.Double => d.doubleValue }
      .sum

  private val log = LoggerFactory.getLogger(classOf[ConsumerLoop])
}

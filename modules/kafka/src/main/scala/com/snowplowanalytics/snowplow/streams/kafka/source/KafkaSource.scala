/*
 * Copyright (c) 2023-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.streams.kafka.source

import cats.effect.{Async, Resource, Sync}
import cats.implicits._
import cats.effect.implicits._
import cats.kernel.Semigroup
import fs2.{Chunk, Pull, Stream}
import org.typelevel.log4cats.{Logger, SelfAwareStructuredLogger}
import org.typelevel.log4cats.slf4j.Slf4jLogger

import java.nio.ByteBuffer
import scala.concurrent.duration.{DurationLong, FiniteDuration}
import scala.jdk.CollectionConverters._

// kafka
import org.apache.kafka.clients.consumer.{CommitFailedException, ConsumerRecord, ConsumerRecords, KafkaConsumer, OffsetAndMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer

// snowplow
import com.snowplowanalytics.snowplow.streams.SourceAndAck
import com.snowplowanalytics.snowplow.streams.internal.{Checkpointer, LowLevelEvents, LowLevelSource}
import com.snowplowanalytics.snowplow.streams.kafka.KafkaSourceConfig

/**
 * A source built directly on `KafkaConsumer`, which commits offsets before it hands partitions over
 * to another consumer in the group.
 *
 * '''Polling'''
 *
 * One thread owns the `KafkaConsumer` and calls `poll` in a loop. It pauses the assigned partitions
 * while the stream has two actions, such as polled batches, still to take from the consumer thread,
 * and resumes them when it catches up, so `poll` keeps running however slowly events are processed,
 * and `max.poll.interval.ms` is not exceeded outside a rebalance.
 *
 * '''Commits'''
 *
 * The checkpointer hands each commit to the consumer thread, which runs it with
 * `commitSync(offsets, commitTimeout)`. Offsets of partitions the consumer no longer owns are
 * dropped, because the new owner may already have committed past them. A commit that does not
 * complete within `commitTimeout` raises its error, and the app crashes; `commitSync` retries
 * retriable errors within that budget, so `commitTimeout` should be well above
 * `request.timeout.ms`. `commitSync` also blocks the poll loop while it runs, so `commitTimeout`
 * must stay well below `max.poll.interval.ms`, or a slow commit gets the consumer evicted from the
 * group.
 *
 * Under the classic protocol, a commit the client refuses because the consumer is re-joining the
 * group is retried with the next commit, or at shutdown. `ConsumerLoop.commitOwned` says when such
 * offsets are given up, and what happens under `group.protocol=consumer`.
 *
 * '''Rebalancing'''
 *
 * When partitions are revoked, `onPartitionsRevoked` blocks the consumer thread and the current
 * inner stream ends, which ends the window early. Once the window's events are processed, the
 * checkpointer commits their offsets, which releases the callback, and only then does the rebalance
 * carry on and hand the partitions to their new owner. So events processed before a rebalance are
 * not processed again by the new owner.
 *
 * This holds for every rebalance protocol: eager, the default, which revokes every partition on
 * every rebalance; cooperative (`partition.assignment.strategy=CooperativeStickyAssignor`); and
 * `group.protocol=consumer`. Under the last two a rebalance revokes only the partitions that move,
 * but the window still ends, and its events from the partitions this consumer keeps are committed
 * with it. A rebalance that only adds partitions revokes none, so the window stays open and the
 * added partitions are read into it.
 *
 * The trade-off: if the window takes longer than `max.poll.interval.ms` to finish, the client
 * leaves the group, and the commit fails. That failure is logged as a warning and the app carries
 * on, so the new owner may reprocess those events.
 *
 * When the consumer finds it has left the group, its partitions are lost rather than revoked: the
 * window stays open, and their offsets are dropped unless the partitions are assigned back to this
 * consumer, so their new owner may reprocess those events.
 *
 * '''Shutdown'''
 *
 * The commits of every processed event are attempted before the consumer closes. If a commit was
 * refused because the consumer is re-joining the group, the final commit waits for the rebalance to
 * finish, with no overall deadline (see `ConsumerLoop.runFinalCommit`), and only then does the
 * consumer close. The commits are not made, and those events may be reprocessed, if the consumer
 * loop has died, so no commit can run any more, or if a retry during that wait fails with an error
 * other than a refusal.
 */
private[kafka] object KafkaSource {

  private implicit def logger[F[_]: Sync]: SelfAwareStructuredLogger[F] = Slf4jLogger.getLogger[F]

  def build[F[_]: Async](
    config: KafkaSourceConfig,
    authHandlerClass: String
  ): Resource[F, SourceAndAck[F]] =
    Resource.eval {
      for {
        loop <- Sync[F].delay(new ConsumerLoop(config.topicName, toJava(config.commitTimeout)))
        result <- LowLevelSource.toSourceAndAck(lowLevel(config, loop, consumerProperties(config, authHandlerClass)))
      } yield result
    }

  private def lowLevel[F[_]: Async](
    config: KafkaSourceConfig,
    loop: ConsumerLoop,
    properties: Map[String, AnyRef]
  ): LowLevelSource[F, KafkaCheckpoints] =
    new LowLevelSource[F, KafkaCheckpoints] {
      def checkpointer: Checkpointer[F, KafkaCheckpoints] = kafkaCheckpointer(loop)

      def stream: Stream[F, Stream[F, Option[LowLevelEvents[KafkaCheckpoints]]]] =
        Stream.resource(runConsumer(loop, properties)) >>
          Stream.emit(pullActions(loop).stream).repeat

      def debounceCheckpoints: FiniteDuration = config.debounceCommitOffsets

      // Kafka checkpoints positionally, by committing offsets, so an early release gains nothing.
      override def releaseUnemitted: F[Unit] = Sync[F].unit
    }

  /**
   * @param releasesRevocation
   *   Set on the last batch of an inner stream ended by a revocation. Committing it releases the
   *   blocked `onPartitionsRevoked`.
   */
  final case class KafkaCheckpoints(offsets: Map[TopicPartition, OffsetAndMetadata], releasesRevocation: Boolean)

  private[source] implicit def offsetAndMetadataSemigroup: Semigroup[OffsetAndMetadata] = new Semigroup[OffsetAndMetadata] {
    def combine(x: OffsetAndMetadata, y: OffsetAndMetadata): OffsetAndMetadata =
      if (x.offset > y.offset) x else y
  }

  private def kafkaCheckpointer[F[_]: Async](loop: ConsumerLoop): Checkpointer[F, KafkaCheckpoints] =
    new Checkpointer[F, KafkaCheckpoints] {
      def combine(x: KafkaCheckpoints, y: KafkaCheckpoints): KafkaCheckpoints =
        KafkaCheckpoints(x.offsets |+| y.offsets, x.releasesRevocation || y.releasesRevocation)

      val empty: KafkaCheckpoints = KafkaCheckpoints(Map.empty, false)

      def ack(c: KafkaCheckpoints): F[Unit] =
        if (c.offsets.isEmpty && !c.releasesRevocation)
          Sync[F].unit
        else
          Async[F]
            .fromCompletableFuture(Sync[F].delay(loop.commit(c.offsets, c.releasesRevocation)))
            .void
            .recoverWith { case e: CommitFailedException =>
              Logger[F].warn(e)(
                "Failed to commit offsets because the consumer has left the group. Their events may be reprocessed"
              )
            }

      def nack(c: KafkaCheckpoints): F[Unit] = Sync[F].unit
    }

  /**
   * The consumer is acquired here, in the stream's scope, so that it closes as soon as the stream
   * ends and hands its partitions over then, not after the app's other finalizers.
   *
   * `LowLevelSource` finalizes this only after the stream's last commit has completed. The
   * finalizers then run in reverse order: the final commit, then `stop()` and the wait for the loop
   * to return, then `close`.
   */
  private def runConsumer[F[_]: Async](loop: ConsumerLoop, properties: Map[String, AnyRef]): Resource[F, Unit] =
    for {
      consumer <- Resource.make(Sync[F].blocking(new KafkaConsumer[Array[Byte], Array[Byte]](properties.asJava))) { c =>
                    Sync[F].blocking(c.close()).handleErrorWith(Logger[F].warn(_)("Error closing the Kafka consumer"))
                  }
      // Stopped with `stop()`, not by cancelling or interrupting the fiber. Cancelling does not
      // unblock `blocking(loop.run(consumer))`, so `.background` would never return. An interrupt
      // would land inside kafka-clients: in `poll` it becomes an `InterruptException` that re-sets
      // the interrupt flag, and in the `onPartitionsRevoked` wait kafka-clients logs it at ERROR as a
      // failed revocation. `stop()` lets the loop exit between polls, at the cost of up to one
      // `PollTimeout`.
      _ <- Resource.make(Sync[F].blocking(loop.run(consumer)).start)(fiber => Sync[F].delay(loop.stop()) >> fiber.join.void)
      _ <- Resource.onFinalize(finalCommit(loop))
    } yield ()

  /**
   * Commits the offsets still refused from an earlier commit, and may wait for a rebalance to
   * finish first, see `ConsumerLoop.runFinalCommit`
   */
  private def finalCommit[F[_]: Async](loop: ConsumerLoop): F[Unit] =
    Async[F]
      .fromCompletableFuture(Sync[F].delay(loop.finalCommit()))
      .void
      .handleErrorWith {
        case e: ConsumerLoop.FinishedException =>
          // No commit can run any more. If the loop failed, `run` has logged its error, which is
          // this exception's cause
          Logger[F].debug(e)("No final commit, because the Kafka consumer loop has finished")
        case e =>
          Logger[F].warn(e)("Failed to commit offsets at shutdown. Their events may be reprocessed")
      }

  private def pullActions[F[_]: Sync](loop: ConsumerLoop): Pull[F, Option[LowLevelEvents[KafkaCheckpoints]], Unit] =
    Pull.eval(Sync[F].interruptible(loop.takeActions())).flatMap { actions =>
      val toEmit = actions.traverse_ {
        case KafkaAction.Records(records) =>
          Pull.output1(Some(toLowLevelEvents(records)))
        case KafkaAction.Idle =>
          Pull.output1(None)
        case KafkaAction.Assigned(partitions) if partitions.isEmpty =>
          Pull.eval(Logger[F].info("No partitions are currently assigned to this processor"))
        case KafkaAction.Assigned(partitions) =>
          Pull.eval(Logger[F].info(s"Processing partitions: ${formatForLog(partitions)}"))
        case KafkaAction.Lost(partitions) =>
          Pull.eval(
            Logger[F]
              .warn(s"Lost partitions, which may already have a new owner: ${formatForLog(partitions)}")
              .whenA(partitions.nonEmpty)
          )
        case KafkaAction.Revoked(partitions) =>
          Pull.eval(Logger[F].info(s"Ending this window of events early, for revoked partitions: ${formatForLog(partitions)}")) >>
            Pull.output1(Some(LowLevelEvents(Chunk.empty, KafkaCheckpoints(Map.empty, releasesRevocation = true), None)))
        case KafkaAction.Failed(t) =>
          Pull.raiseError[F](t)
      }
      if (actions.exists(_.isInstanceOf[KafkaAction.Revoked])) toEmit
      else toEmit >> pullActions(loop)
    }

  /**
   * One batch for the whole poll, whose size `max.poll.records` caps. `records` is never empty:
   * [[ConsumerLoop.run]] enqueues only non-empty polls.
   */
  private def toLowLevelEvents(records: ConsumerRecords[Array[Byte], Array[Byte]]): LowLevelEvents[KafkaCheckpoints] = {
    val byPartition = records.partitions.asScala.toList.map(tp => tp -> records.records(tp))
    val events      = Chunk.from(byPartition.flatMap(_._2.asScala.map(r => ByteBuffer.wrap(r.value))))
    val offsets = byPartition.map { case (tp, forPartition) =>
      tp -> new OffsetAndMetadata(forPartition.get(forPartition.size - 1).offset + 1)
    }.toMap
    val earliest = records.asScala.map(_.timestamp).filter(_ != ConsumerRecord.NO_TIMESTAMP).reduceOption(_ min _)
    LowLevelEvents(events, KafkaCheckpoints(offsets, releasesRevocation = false), earliest.map(_.millis))
  }

  def formatForLog(tps: Iterable[TopicPartition]): String =
    tps
      .map { tp =>
        s"${tp.topic}-${tp.partition}"
      }
      .toSeq
      .sorted
      .mkString(",")

  private def toJava(d: FiniteDuration): java.time.Duration =
    java.time.Duration.ofNanos(d.toNanos)

  // Without an `auto.offset.reset` in `consumerConf`, a group with no committed offset fails to
  // start, rather than Kafka's default of skipping to the latest offset.
  private def consumerProperties(config: KafkaSourceConfig, authHandlerClass: String): Map[String, AnyRef] =
    Map(
      "auto.offset.reset" -> "none",
      "sasl.login.callback.handler.class" -> authHandlerClass,
      "bootstrap.servers" -> config.bootstrapServers
    ) ++ config.consumerConf ++ Map(
      "enable.auto.commit" -> "false",
      "key.deserializer" -> classOf[ByteArrayDeserializer].getName,
      "value.deserializer" -> classOf[ByteArrayDeserializer].getName
    )
}

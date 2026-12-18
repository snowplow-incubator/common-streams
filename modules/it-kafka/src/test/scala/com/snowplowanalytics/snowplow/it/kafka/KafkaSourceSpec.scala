/*
 * Copyright (c) 2026-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.it.kafka

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.implicits._
import cats.effect.testing.specs2.CatsResource
import org.apache.kafka.clients.consumer.{CooperativeStickyAssignor, KafkaConsumer}
import org.apache.kafka.common.{GroupState, TopicPartition}
import org.apache.kafka.common.errors.FencedInstanceIdException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.specs2.mutable.SpecificationLike

import java.nio.charset.StandardCharsets

import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters._

import com.snowplowanalytics.snowplow.streams.{EventProcessor, TokenedEvents}
import com.snowplowanalytics.snowplow.streams.EventProcessingConfig.{NoWindowing, TimedWindows, Windowing}

class KafkaSourceSpec extends CatsResource[IO, Kafka.Broker] with SpecificationLike {

  override val Timeout: FiniteDuration         = 3.minutes
  override val ResourceTimeout: FiniteDuration = 3.minutes

  override val resource: Resource[IO, Kafka.Broker] =
    Kafka.resource(classOf[KafkaSourceSpec].getSimpleName)

  override def is = s2"""
  The Kafka source should
    deliver every event written to a multi-partition topic $e1
    commit the offsets of processed events at shutdown, so a new consumer in the same group starts after them $e2
    process no event twice when a second instance joins the group $e3
    process no event twice when one of two instances leaves the group $e4
    process no event twice when a second instance joins the group, with eager timed windows $e3TimedWindows
    process no event twice when one of two instances leaves the group, with eager timed windows $e4TimedWindows
    process no event twice when a second instance joins the group, with static membership $e3StaticMembership
    process no event twice when one of two instances leaves the group, with static membership $e4StaticMembership
    keep a consumer in the group while it processes for longer than max.poll.interval.ms in total $e5
    keep running when a revocation outlasts max.poll.interval.ms, so its commits come after it left the group $e6
    keep running when a revocation outlasts max.poll.interval.ms and its partitions are lost, with cooperative rebalancing $e6Cooperative
    keep running when a revocation outlasts max.poll.interval.ms and its partitions are lost, with the consumer group protocol $e6ConsumerProtocol
    process no event twice when a second instance joins the group, with cooperative rebalancing $e3Cooperative
    process no event twice when one of two instances leaves the group, with cooperative rebalancing $e4Cooperative
    process no event twice when a second instance joins the group, with the consumer group protocol $e3ConsumerProtocol
    process no event twice when one of two instances leaves the group, with the consumer group protocol $e4ConsumerProtocol
    consume newly assigned partitions in the open window of an instance that only gains them, with cooperative rebalancing $e7Cooperative
    consume newly assigned partitions in the open window of an instance that only gains them, with the consumer group protocol $e7ConsumerProtocol
    fail with the consumer's error, rather than hang, when the consumer fails while no commit is queued $e8
    fail with the consumer's error, rather than hang, when the consumer fails while commits are in flight $e8CommitsInFlight
    shut down while it waits in a revocation for the stream's commits $e9
    hand over each poll as one batch, whose checkpoint covers every partition in it $e10
    wait at shutdown for a rebalance to finish, then commit, with cooperative rebalancing $e11
    wait at shutdown for a rebalance that revokes partitions to finish, then commit, with cooperative rebalancing $e11Revoked
  """

  def e1 = withResource { broker =>
    val topic  = "delivers-every-event"
    val events = (1 to 100).map(i => s"évènement-$i-✓").toList

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 4)
      _ <- Kafka.write(broker, topic, events)
      received <- Ref[IO].of(List.empty[String])
      result <- Kafka.consume(broker, topic, "delivers-every-event-group", received) {
                  Kafka.awaitReceived(received, events.size, 1.minute)
                }
    } yield result must containTheSameElementsAs(events)
  }

  def e2 = withResource { broker =>
    val topic   = "commits-at-shutdown"
    val groupId = "commits-at-shutdown-group"
    val first   = (1 to 20).map(i => s"first-$i").toList
    val second  = (1 to 10).map(i => s"second-$i").toList

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 4)
      _ <- Kafka.write(broker, topic, first)
      receivedByFirst <- Ref[IO].of(List.empty[String])
      _ <- Kafka.consume(broker, topic, groupId, receivedByFirst) {
             Kafka.awaitReceived(receivedByFirst, first.size, 1.minute)
           }
      committed <- Kafka.committedOffsets(broker, groupId)
      _ <- Kafka.write(broker, topic, second)
      receivedBySecond <- Ref[IO].of(List.empty[String])
      _ <- Kafka.consume(broker, topic, groupId, receivedBySecond) {
             Kafka.awaitReceived(receivedBySecond, second.size, 1.minute) >> IO.sleep(5.seconds)
           }
      result <- receivedBySecond.get
    } yield List(
      committed.values.sum must beEqualTo(first.size.toLong),
      result must containTheSameElementsAs(second)
    ).reduce(_ and _)
  }

  def e3 = withResource(secondInstanceJoins(_, "second-instance-joins", Map.empty, Map.empty, NoWindowing))

  def e3TimedWindows = withResource(secondInstanceJoins(_, "second-instance-joins-timed", Map.empty, Map.empty, eagerTimedWindows))

  def e3StaticMembership = withResource {
    secondInstanceJoins(_, "second-instance-joins-static", staticMember("first"), staticMember("second"), NoWindowing)
  }

  private def secondInstanceJoins(
    broker: Kafka.Broker,
    topic: String,
    firstConf: Map[String, String],
    secondConf: Map[String, String],
    windowing: Windowing
  ) = {
    val groupId = s"$topic-group"
    val events  = (1 to 200).map(i => s"joins-$i").toList

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 4)
      _ <- Kafka.write(broker, topic, events)
      received <- Ref[IO].of(List.empty[String])
      _ <- Kafka.consume(broker, topic, groupId, received, 100.millis, slowPolls ++ firstConf, windowing) {
             Kafka.awaitReceived(received, 40, 1.minute) >>
               Kafka.consume(broker, topic, groupId, received, 100.millis, slowPolls ++ secondConf, windowing) {
                 Kafka.awaitReceived(received, events.size, 2.minutes) >> IO.sleep(5.seconds)
               }
           }
      result <- received.get
    } yield List(
      result must containTheSameElementsAs(events),
      result.size must beEqualTo(events.size)
    ).reduce(_ and _)
  }

  def e3Cooperative = withResource(secondInstanceJoins(_, "second-instance-joins-cooperative", cooperative, cooperative, NoWindowing))

  def e3ConsumerProtocol = withResource {
    secondInstanceJoins(_, "second-instance-joins-consumer-protocol", consumerProtocol, consumerProtocol, NoWindowing)
  }

  def e4 = withResource(oneInstanceLeaves(_, "one-instance-leaves", Map.empty, Map.empty, NoWindowing))

  def e4TimedWindows = withResource(oneInstanceLeaves(_, "one-instance-leaves-timed", Map.empty, Map.empty, eagerTimedWindows))

  // A static member that closes does not leave the group, so its partitions move only once its
  // session times out
  def e4StaticMembership = withResource {
    val shortSession = Map("session.timeout.ms" -> "10000")
    oneInstanceLeaves(
      _,
      "one-instance-leaves-static",
      staticMember("staying") ++ shortSession,
      staticMember("leaving") ++ shortSession,
      NoWindowing
    )
  }

  def e4Cooperative = withResource(oneInstanceLeaves(_, "one-instance-leaves-cooperative", cooperative, cooperative, NoWindowing))

  def e4ConsumerProtocol = withResource {
    oneInstanceLeaves(_, "one-instance-leaves-consumer-protocol", consumerProtocol, consumerProtocol, NoWindowing)
  }

  private def oneInstanceLeaves(
    broker: Kafka.Broker,
    topic: String,
    stayingConf: Map[String, String],
    leavingConf: Map[String, String],
    windowing: Windowing
  ) = {
    val groupId = s"$topic-group"
    val events  = (1 to 600).map(i => s"leaves-$i").toList

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 4)
      _ <- Kafka.write(broker, topic, events)
      receivedByStaying <- Ref[IO].of(List.empty[String])
      receivedByLeaving <- Ref[IO].of(List.empty[String])
      allReceived = (receivedByStaying.get, receivedByLeaving.get).mapN(_ ++ _)
      _ <- Kafka.consume(broker, topic, groupId, receivedByStaying, 100.millis, slowPolls ++ stayingConf, windowing) {
             Kafka.consume(broker, topic, groupId, receivedByLeaving, 100.millis, slowPolls ++ leavingConf, windowing) {
               Kafka.awaitReceived(receivedByLeaving, 20, 1.minute)
             } >>
               Kafka.awaitReceived(allReceived, events.size, 2.minutes) >> IO.sleep(5.seconds)
           }
      result <- allReceived
    } yield List(
      result must containTheSameElementsAs(events),
      result.size must beEqualTo(events.size)
    ).reduce(_ and _)
  }

  def e5 = withResource { broker =>
    val topic   = "slow-consumer"
    val groupId = "slow-consumer-group"
    val events  = (1 to 12).map(i => s"slow-$i").toList
    // 12 batches of one event, a second each, against a max.poll.interval.ms of 6 seconds
    val conf = Map("max.poll.records" -> "1", "max.poll.interval.ms" -> "6000")

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 1)
      _ <- Kafka.write(broker, topic, events)
      received <- Ref[IO].of(List.empty[String])
      _ <- Kafka.consume(broker, topic, groupId, received, 1.second, conf) {
             Kafka.awaitReceived(received, events.size, 1.minute) >> IO.sleep(5.seconds)
           }
      result <- received.get
      committed <- Kafka.committedOffsets(broker, groupId)
    } yield List(
      result must beEqualTo(events),
      committed.values.sum must beEqualTo(events.size.toLong)
    ).reduce(_ and _)
  }

  def e6 = withResource(lateCommit(_, "late-commit", Map.empty))

  /**
   * With these protocols the slow instance finds the partitions it still holds lost once its
   * revocation is over, so these run `onPartitionsLost`
   */
  def e6Cooperative = withResource(lateCommit(_, "late-commit-cooperative", cooperative))

  def e6ConsumerProtocol = withResource(lateCommit(_, "late-commit-consumer-protocol", consumerProtocol))

  private def lateCommit(
    broker: Kafka.Broker,
    topic: String,
    extraConf: Map[String, String]
  ) = {
    val groupId = s"$topic-group"
    val events  = (1 to 10).map(i => s"late-$i").toList
    // The slow instance's revocation waits on its 6-second batches, longer than max.poll.interval.ms
    val conf = Map("max.poll.records" -> "1", "max.poll.interval.ms" -> "4000") ++ extraConf

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 2)
      _ <- Kafka.write(broker, topic, events)
      receivedBySlow <- Ref[IO].of(List.empty[String])
      receivedByJoining <- Ref[IO].of(List.empty[String])
      allReceived = (receivedBySlow.get, receivedByJoining.get).mapN(_ ++ _)
      _ <- Kafka.consume(broker, topic, groupId, receivedBySlow, 6.seconds, conf) {
             Kafka.awaitReceived(receivedBySlow, 1, 1.minute) >>
               Kafka.consume(broker, topic, groupId, receivedByJoining, Duration.Zero, conf) {
                 Kafka.awaitReceived(allReceived.map(_.distinct), events.size, 2.minutes) >>
                   awaitEachMemberAssigned(broker, groupId, members = 2, 2.minutes) >>
                   IO.sleep(5.seconds)
               }
           }
      result <- allReceived
    } yield result.distinct must containTheSameElementsAs(events)
  }

  def e7Cooperative = withResource(onlyGains(_, "only-gains-cooperative", cooperative))

  def e7ConsumerProtocol = withResource(onlyGains(_, "only-gains-consumer-protocol", consumerProtocol))

  /**
   * The gaining instance joins after the leaving one, so it gains partitions when it joins and
   * again when the other leaves, and never loses any. The leaving instance leaves events unread on
   * each of its partitions, so every event is processed only if the gaining instance reads the
   * partitions it gained while running.
   */
  private def onlyGains(
    broker: Kafka.Broker,
    topic: String,
    conf: Map[String, String]
  ) = {
    val groupId = s"$topic-group"
    val events  = (1 to 600).map(i => s"gains-$i").toList

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 4)
      _ <- Kafka.write(broker, topic, events)
      receivedByGaining <- Ref[IO].of(List.empty[String])
      receivedByLeaving <- Ref[IO].of(List.empty[String])
      windowsOfGaining <- Ref[IO].of(0)
      stopLeaving <- Deferred[IO, Unit]
      allReceived      = (receivedByGaining.get, receivedByLeaving.get).mapN(_ ++ _)
      gainingConfig    = Kafka.sourceConfig(broker, topic, groupId, slowPolls ++ conf)
      gainingProcessor = countingWindows(windowsOfGaining, Kafka.recordingProcessor(receivedByGaining, 100.millis))
      _ <-
        Kafka.consume(broker, topic, groupId, receivedByLeaving, 100.millis, slowPolls ++ conf)(stopLeaving.get).background.use { leaving =>
          Kafka.awaitReceived(receivedByLeaving, 20, 1.minute) >>
            Kafka.consumeWith(gainingConfig, gainingProcessor) {
              Kafka.awaitReceived(receivedByGaining, 20, 1.minute) >>
                stopLeaving.complete(()) >>
                leaving.flatMap(_.embedNever) >>
                Kafka.awaitReceived(allReceived, events.size, 2.minutes) >> IO.sleep(5.seconds)
            }
        }
      result <- allReceived
      windows <- windowsOfGaining.get
    } yield List(
      result must containTheSameElementsAs(events),
      result.size must beEqualTo(events.size),
      windows must beEqualTo(1)
    ).reduce(_ and _)
  }

  /**
   * The long debounce holds the window's commits in the stream, so none is queued on the consumer
   * loop when its `poll` throws
   */
  def e8 = withResource(fencedFails(_, "fenced", 5.minutes, 100.millis))

  /**
   * The short debounce and slow processor keep commits reaching the consumer loop while it is
   * fenced, so an ack can fail with the loop's `FinishedException` before the stream takes the
   * consumer's error, and that error must then be its cause
   */
  def e8CommitsInFlight = withResource(fencedFails(_, "fenced-commits-in-flight", 1.second, 1.second))

  /**
   * A second consumer with the same `group.instance.id` fences the source, so the source's next
   * `poll` throws while its window still holds events not yet committed
   */
  private def fencedFails(
    broker: Kafka.Broker,
    topic: String,
    debounce: FiniteDuration,
    processingDelay: FiniteDuration
  ) = {
    val groupId = s"$topic-group"
    val events  = (1 to 100).map(i => s"fenced-$i").toList
    val config  = Kafka.sourceConfig(broker, topic, groupId, slowPolls ++ staticMember(topic)).copy(debounceCommitOffsets = debounce)

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 2)
      _ <- Kafka.write(broker, topic, events)
      received <- Ref[IO].of(List.empty[String])
      fiber <- Kafka
                 .consumeWith(config, Kafka.recordingProcessor(received, processingDelay)) {
                   Kafka.awaitReceived(received, 10, 1.minute) >> fence(broker, topic, groupId, topic) >> IO.never[Unit]
                 }
                 .attempt
                 .start
      // Not `timeout` on the source itself: it waits for the cancelled source's finalizers
      result <- fiber.joinWithNever.timeout(2.minutes)
    } yield result must beLeft(beLike[Throwable] { case e =>
      (e must beAnInstanceOf[FencedInstanceIdException]) or (e.getCause must beAnInstanceOf[FencedInstanceIdException])
    })
  }

  /** Polls a plain consumer as a static member with `instanceId`, which fences the current one */
  private def fence(
    broker: Kafka.Broker,
    topic: String,
    groupId: String,
    instanceId: String
  ): IO[Unit] = {
    val properties = Map[String, AnyRef](
      "bootstrap.servers" -> broker.bootstrapServers,
      "group.id" -> groupId,
      "group.instance.id" -> instanceId,
      "enable.auto.commit" -> "false",
      "auto.offset.reset" -> "earliest",
      "key.deserializer" -> classOf[ByteArrayDeserializer].getName,
      "value.deserializer" -> classOf[ByteArrayDeserializer].getName
    )
    Resource
      .make(IO.blocking(new KafkaConsumer[Array[Byte], Array[Byte]](properties.asJava)))(c => IO.blocking(c.close()))
      .use { consumer =>
        IO.blocking(consumer.subscribe(List(topic).asJava)) >>
          IO.blocking(consumer.poll(java.time.Duration.ofSeconds(1))).replicateA_(10)
      }
  }

  /**
   * The leaving instance's processor finishes its batches only once the instance is told to stop,
   * so when the second instance joins, the leaving one is blocked in `onPartitionsRevoked` until
   * then
   */
  def e9 = withResource { broker =>
    val topic   = "stops-in-revocation"
    val groupId = s"$topic-group"
    val events  = (1 to 100).map(i => s"stops-$i").toList

    def gatedProcessor(received: Ref[IO, List[String]], gate: Deferred[IO, Unit]): EventProcessor[IO] =
      _.evalMap { case TokenedEvents(batch, token) =>
        received.update(_ ++ batch.toList.map(StandardCharsets.UTF_8.decode(_).toString)) >> gate.get.as(token)
      }

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 2)
      _ <- Kafka.write(broker, topic, events)
      receivedByLeaving <- Ref[IO].of(List.empty[String])
      receivedByJoining <- Ref[IO].of(List.empty[String])
      allReceived = (receivedByLeaving.get, receivedByJoining.get).mapN(_ ++ _).map(_.distinct)
      stopLeaving <- Deferred[IO, Unit]
      leavingConfig = Kafka.sourceConfig(broker, topic, groupId, slowPolls ++ quickHeartbeats)
      leaving <- Kafka.consumeWith(leavingConfig, gatedProcessor(receivedByLeaving, stopLeaving))(stopLeaving.get).start
      _ <- Kafka.awaitReceived(receivedByLeaving, 1, 1.minute)
      joining <- Kafka
                   .consume(broker, topic, groupId, receivedByJoining) {
                     Kafka.awaitReceived(allReceived, events.size, 2.minutes)
                   }
                   .start
      _ <- awaitGroupState(broker, groupId, GroupState.PREPARING_REBALANCE, 1.minute)
      // The leaving instance learns of the rebalance from its next heartbeat, and its next `poll`
      // then calls `onPartitionsRevoked`
      _ <- IO.sleep(2.seconds)
      // Under eager rebalancing the joining instance is assigned nothing until the leaving one has
      // returned from `onPartitionsRevoked`
      receivedByJoiningBeforeStop <- receivedByJoining.get
      stateBeforeStop <- groupState(broker, groupId)
      _ <- stopLeaving.complete(())
      // Not `timeout` on the source itself: it waits for the cancelled source's finalizers
      stopped <- leaving.joinWithNever.timeout(30.seconds).attempt
      _ <- joining.joinWithNever.timeout(2.minutes)
      result <- allReceived
    } yield List(
      receivedByJoiningBeforeStop must beEmpty,
      stateBeforeStop must beEqualTo(GroupState.PREPARING_REBALANCE),
      stopped must beRight,
      result must containTheSameElementsAs(events)
    ).reduce(_ and _)
  }

  private def groupState(broker: Kafka.Broker, groupId: String): IO[GroupState] =
    IO.blocking(broker.admin.describeConsumerGroups(List(groupId).asJava).describedGroups.get(groupId).get.groupState)

  private def awaitGroupState(
    broker: Kafka.Broker,
    groupId: String,
    state: GroupState,
    timeout: FiniteDuration
  ): IO[Unit] =
    fs2.Stream.repeatEval(groupState(broker, groupId)).metered(200.millis).find(_ == state).compile.lastOrError.timeout(timeout).void

  /**
   * Every event is written before the source starts, so one poll can return records from several
   * partitions. Only the first batch is acked, so the committed offsets are that batch's
   * checkpoint.
   */
  def e10 = withResource { broker =>
    val topic       = "one-batch-per-poll"
    val groupId     = s"$topic-group"
    val byPartition = (0 until 4).map(p => p -> (1 to 5).map(i => s"$p-$i").toList).toMap

    def firstBatchProcessor(batches: Ref[IO, List[List[String]]]): EventProcessor[IO] =
      _.evalMapFilter { case TokenedEvents(events, token) =>
        val batch = events.toList.map(StandardCharsets.UTF_8.decode(_).toString)
        batches.getAndUpdate(_ :+ batch).map(earlier => if (earlier.isEmpty) Some(token) else None)
      }

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 4)
      _ <- Kafka.writeToPartitions(broker, topic, byPartition)
      batches <- Ref[IO].of(List.empty[List[String]])
      _ <- Kafka.consumeWith(Kafka.sourceConfig(broker, topic, groupId), firstBatchProcessor(batches)) {
             Kafka.awaitReceived(batches.get.map(_.flatten), byPartition.values.map(_.size).sum, 1.minute) >> IO.sleep(5.seconds)
           }
      committed <- Kafka.committedOffsets(broker, groupId)
      first <- batches.get.map(_.head)
    } yield {
      val inFirst = first.groupBy(_.takeWhile(_ != '-').toInt).map { case (p, events) => p -> events.size.toLong }
      List(
        inFirst.size must beGreaterThan(1),
        committed.map { case (tp, offset) => tp.partition -> offset } must beEqualTo(inFirst)
      ).reduce(_ and _)
    }
  }

  def e11 = withResource(finalCommitWaits(_, "final-commit-waits", revokes = false))

  def e11Revoked = withResource(finalCommitWaits(_, "final-commit-waits-revoked", revokes = true))

  /**
   * A plain member that stops polling keeps a rebalance in progress, so every commit the source
   * makes meanwhile, its last one included, is refused. The long debounce holds the window's
   * commits in the stream until the source stops. The member that triggers the rebalance subscribes
   * to another topic, so the source keeps every partition, or, with `revokes`, to the source's
   * topic, so the rebalance revokes some of the source's partitions while its final commit waits.
   * Their offsets are then committed in the revocation, before they move, so every partition is
   * committed either way.
   */
  private def finalCommitWaits(
    broker: Kafka.Broker,
    topic: String,
    revokes: Boolean
  ) = {
    val groupId     = s"$topic-group"
    val otherTopic  = s"$topic-other"
    val byPartition = (0 until 4).map(p => p -> (1 to 5).map(i => s"$p-$i").toList).toMap
    val config      = Kafka.sourceConfig(broker, topic, groupId, cooperative ++ quickHeartbeats).copy(debounceCommitOffsets = 5.minutes)

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 4)
      _ <- Kafka.createTopic(broker, otherTopic, partitions = 1)
      _ <- Kafka.writeToPartitions(broker, topic, byPartition)
      received <- Ref[IO].of(List.empty[String])
      stopSource <- Deferred[IO, Unit]
      stallerPolls <- Ref[IO].of(true)
      triggerPolls <- Ref[IO].of(true)
      assignedToTrigger <- Ref[IO].of(Set.empty[TopicPartition])
      sourceStopped <- Ref[IO].of(false)
      source <- Kafka
                  .consumeWith(config, Kafka.recordingProcessor(received, Duration.Zero))(stopSource.get)
                  .guarantee(sourceStopped.set(true))
                  .start
      _ <- Kafka.awaitReceived(received, byPartition.values.map(_.size).sum, 1.minute)
      observed <- plainMember(broker, groupId, otherTopic, stallerPolls, Ref.unsafe[IO, Set[TopicPartition]](Set.empty)).use { _ =>
                    for {
                      _ <- awaitEachMemberAssigned(broker, groupId, 2, 1.minute)
                      _ <- awaitGroupState(broker, groupId, GroupState.STABLE, 1.minute)
                      _ <- stallerPolls.set(false)
                      triggerTopic = if (revokes) topic else otherTopic
                      observed <- plainMember(broker, groupId, triggerTopic, triggerPolls, assignedToTrigger).use { _ =>
                                    for {
                                      _ <- awaitGroupState(broker, groupId, GroupState.PREPARING_REBALANCE, 1.minute)
                                      // The source learns of the rebalance from its next heartbeat,
                                      // and its next `poll` then starts its re-join
                                      _ <- IO.sleep(2.seconds)
                                      _ <- stopSource.complete(())
                                      _ <- IO.sleep(5.seconds)
                                      runningWhileStalled <- sourceStopped.get.map(!_)
                                      stateWhileStalled <- groupState(broker, groupId)
                                      _ <- stallerPolls.set(true)
                                      // Not `timeout` on the source itself: it waits for the cancelled
                                      // source's finalizers
                                      stopped <- source.joinWithNever.timeout(1.minute).attempt
                                      // Under cooperative rebalancing, revoked partitions are assigned
                                      // only in the next rebalance, which may start as the source leaves
                                      _ <- fs2.Stream
                                             .repeatEval(assignedToTrigger.get)
                                             .metered(100.millis)
                                             .find(_.exists(_.topic == topic))
                                             .compile
                                             .drain
                                             .timeoutTo(1.minute, IO.unit)
                                             .whenA(revokes)
                                      _ <- triggerPolls.set(false)
                                    } yield (runningWhileStalled, stateWhileStalled, stopped)
                                  }
                    } yield observed
                  }
      (runningWhileStalled, stateWhileStalled, stopped) = observed
      committed <- Kafka.committedOffsets(broker, groupId)
      moved <- assignedToTrigger.get
    } yield {
      val committedByPartition = committed.collect { case (tp, offset) if tp.topic == topic => tp.partition -> offset }
      val expected             = byPartition.map { case (p, events) => p -> events.size.toLong }
      val movedFromSource      = moved.filter(_.topic == topic)
      List(
        runningWhileStalled must beTrue,
        stateWhileStalled must beEqualTo(GroupState.PREPARING_REBALANCE),
        stopped must beRight,
        if (revokes) movedFromSource must not(beEmpty) else movedFromSource must beEmpty,
        committedByPartition must beEqualTo(expected)
      ).reduce(_ and _)
    }
  }

  /**
   * A plain cooperative member of the group, polled while `polls` is true, which adds every
   * partition it is assigned to `assigned`. While it is not polled, its heartbeat thread keeps it
   * in the group, but it does not re-join a rebalance, so the rebalance stays in progress.
   */
  private def plainMember(
    broker: Kafka.Broker,
    groupId: String,
    topic: String,
    polls: Ref[IO, Boolean],
    assigned: Ref[IO, Set[TopicPartition]]
  ): Resource[IO, Unit] = {
    val properties = Map[String, AnyRef](
      "bootstrap.servers" -> broker.bootstrapServers,
      "group.id" -> groupId,
      "enable.auto.commit" -> "false",
      "auto.offset.reset" -> "earliest",
      "partition.assignment.strategy" -> classOf[CooperativeStickyAssignor].getName,
      "max.poll.interval.ms" -> "60000",
      "key.deserializer" -> classOf[ByteArrayDeserializer].getName,
      "value.deserializer" -> classOf[ByteArrayDeserializer].getName
    )
    Resource
      .make(IO.blocking(new KafkaConsumer[Array[Byte], Array[Byte]](properties.asJava)))(c => IO.blocking(c.close()))
      .flatMap { consumer =>
        val pollOnce = IO
          .blocking {
            consumer.poll(java.time.Duration.ofMillis(100))
            consumer.assignment.asScala.toSet[TopicPartition]
          }
          .flatMap(tps => assigned.update(_ ++ tps))
        Resource.eval(IO.blocking(consumer.subscribe(List(topic).asJava))) >>
          polls.get.ifM(pollOnce, IO.sleep(100.millis)).foreverM.background.void
      }
  }

  /** Counts the windows, because the source invokes the processor once per window */
  private def countingWindows(windows: Ref[IO, Int], processor: EventProcessor[IO]): EventProcessor[IO] =
    in => fs2.Stream.exec(windows.update(_ + 1)) ++ processor(in)

  /** The slow instance rejoins only once its revocation, and the late commits in it, are over */
  private def awaitEachMemberAssigned(
    broker: Kafka.Broker,
    groupId: String,
    members: Int,
    timeout: FiniteDuration
  ): IO[Unit] = {
    val eachAssigned = IO.blocking {
      val group = broker.admin.describeConsumerGroups(List(groupId).asJava).describedGroups.get(groupId).get
      group.members.size == members && group.members.asScala.forall(!_.assignment.topicPartitions.isEmpty)
    }
    fs2.Stream.repeatEval(eachAssigned).metered(500.millis).find(identity).compile.lastOrError.timeout(timeout).void
  }

  // Small polls, so that each instance has batches in flight when the group rebalances
  private val slowPolls = Map("max.poll.records" -> "5")

  // With one eager window, the commit that releases a revocation waits on the previous window
  private val eagerTimedWindows = TimedWindows(duration = 2.seconds, firstWindowScaling = 0.5, numEagerWindows = 1)

  private val cooperative = Map("partition.assignment.strategy" -> "org.apache.kafka.clients.consumer.CooperativeStickyAssignor")

  private val consumerProtocol = Map("group.protocol" -> "consumer")

  private val quickHeartbeats = Map("heartbeat.interval.ms" -> "500")

  private def staticMember(instanceId: String) = Map("group.instance.id" -> instanceId)
}

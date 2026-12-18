/*
 * Copyright (c) 2026-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.it.kafka

import cats.effect.{IO, Ref}
import cats.implicits._
import cats.effect.testing.specs2.CatsEffect
import org.specs2.mutable.SpecificationLike

import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters._

import com.snowplowanalytics.snowplow.streams.SourceAndAck

/** Each example has a broker of its own, because some pause the broker */
class KafkaHealthSpec extends CatsEffect with SpecificationLike {

  override val Timeout: FiniteDuration = 4.minutes

  override def is = s2"""
  The Kafka source's health should
    stay healthy on a quiet topic, go unhealthy after the latency limit while the broker is unreachable, and recover $e1
    stay healthy on a quiet topic, go unhealthy after the latency limit while the broker is unreachable, and recover, with the consumer group protocol $e1ConsumerProtocol
    be unhealthy on an instance with no partition assigned $e2
    be unhealthy on an instance with no partition assigned, with the consumer group protocol $e2ConsumerProtocol
  """

  private val MaxLatency = 15.seconds

  def e1 = brokerOutage("health-outage", Map.empty)

  def e1ConsumerProtocol = brokerOutage("health-outage-consumer-protocol", consumerProtocol)

  private def brokerOutage(topic: String, consumerConf: Map[String, String]) =
    Kafka.resource(s"${classOf[KafkaHealthSpec].getSimpleName}-$topic").use { broker =>
      for {
        _ <- Kafka.createTopic(broker, topic, partitions = 1)
        received <- Ref[IO].of(List.empty[String])
        latencies <- Ref[IO].of(0)
        config = Kafka.sourceConfig(broker, topic, s"$topic-group", consumerConf)
        result <-
          Kafka
            .withSource(config, Kafka.recordingProcessor(received, Duration.Zero), latencies = _ => latencies.update(_ + 1)) { source =>
              for {
                healthyAtStart <- awaitStatus(source, 1.minute)(_ == SourceAndAck.Healthy)
                quiet <- statusesFor(source, 2 * MaxLatency)
                _ <- Kafka.pause(broker)
                pausedAt <- IO.monotonic
                wentUnhealthy <- awaitStatus(source, MaxLatency + 30.seconds)(_.isInstanceOf[SourceAndAck.InactiveSource])
                unhealthyAt <- IO.monotonic
                latenciesWhenUnhealthy <- latencies.get
                _ <- IO.sleep(5.seconds)
                latenciesLater <- latencies.get
                _ <- Kafka.unpause(broker)
                recovered <- awaitStatus(source, 1.minute)(_ == SourceAndAck.Healthy)
              } yield List(
                healthyAtStart must beTrue,
                quiet must contain(be_==(SourceAndAck.Healthy: SourceAndAck.HealthStatus)).forall,
                wentUnhealthy must beTrue,
                // The last signal before the pause can come up to one fetch check before it
                (unhealthyAt - pausedAt) must beGreaterThan(MaxLatency - 2.seconds),
                latenciesLater must beEqualTo(latenciesWhenUnhealthy),
                recovered must beTrue
              ).reduce(_ and _)
            }
            .guarantee(Kafka.unpause(broker).attempt.void)
      } yield result
    }

  def e2 = noPartition("health-no-partition", Map.empty)

  def e2ConsumerProtocol = noPartition("health-no-partition-consumer-protocol", consumerProtocol)

  /**
   * Two instances share a one-partition topic, so one of them holds no partition. Which one depends
   * on the assignor.
   */
  private def noPartition(topic: String, consumerConf: Map[String, String]) =
    Kafka.resource(s"${classOf[KafkaHealthSpec].getSimpleName}-$topic").use { broker =>
      val groupId = s"$topic-group"
      for {
        _ <- Kafka.createTopic(broker, topic, partitions = 1)
        received <- Ref[IO].of(List.empty[String])
        config    = Kafka.sourceConfig(broker, topic, groupId, consumerConf)
        processor = Kafka.recordingProcessor(received, Duration.Zero)
        result <- Kafka.withSource(config, processor) { first =>
                    awaitStatus(first, 1.minute)(_ == SourceAndAck.Healthy) >>
                      Kafka.withSource(config, processor) { second =>
                        for {
                          _ <- awaitOneMemberAssigned(broker, groupId, 1.minute)
                          _ <- IO.sleep(MaxLatency + 5.seconds)
                          statuses <- (first.isHealthy(MaxLatency), second.isHealthy(MaxLatency)).tupled
                        } yield statuses must beLike {
                          case (SourceAndAck.Healthy, _: SourceAndAck.InactiveSource) => ok
                          case (_: SourceAndAck.InactiveSource, SourceAndAck.Healthy) => ok
                        }
                      }
                  }
      } yield result
    }

  /**
   * Whether the status satisfies `p` within `timeout`. A test that timed out would be reported as
   * skipped, not failed.
   */
  private def awaitStatus(
    source: SourceAndAck[IO],
    timeout: FiniteDuration
  )(
    p: SourceAndAck.HealthStatus => Boolean
  ): IO[Boolean] =
    fs2.Stream.repeatEval(source.isHealthy(MaxLatency)).metered(200.millis).find(p).interruptAfter(timeout).compile.last.map(_.isDefined)

  private def statusesFor(source: SourceAndAck[IO], duration: FiniteDuration): IO[List[SourceAndAck.HealthStatus]] =
    fs2.Stream.repeatEval(source.isHealthy(MaxLatency)).metered(500.millis).interruptAfter(duration).compile.toList

  /** Two members in the group, and only one of them holding a partition */
  private def awaitOneMemberAssigned(
    broker: Kafka.Broker,
    groupId: String,
    timeout: FiniteDuration
  ): IO[Unit] = {
    val oneAssigned = IO.blocking {
      val group = broker.admin.describeConsumerGroups(List(groupId).asJava).describedGroups.get(groupId).get
      group.members.size == 2 && group.members.asScala.count(!_.assignment.topicPartitions.isEmpty) == 1
    }
    fs2.Stream.repeatEval(oneAssigned).metered(500.millis).find(identity).compile.lastOrError.timeout(timeout).void
  }

  private val consumerProtocol = Map("group.protocol" -> "consumer")
}

/*
 * Copyright (c) 2026-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.it.kafka

import cats.effect.{Deferred, IO, Ref}
import cats.effect.testing.specs2.CatsEffect
import org.apache.kafka.common.errors.TimeoutException
import org.specs2.mutable.SpecificationLike

import java.nio.charset.StandardCharsets
import scala.concurrent.duration.{DurationInt, FiniteDuration}

import com.snowplowanalytics.snowplow.streams.{EventProcessor, TokenedEvents}

/** Has a broker of its own, because it pauses the broker */
class KafkaCommitTimeoutSpec extends CatsEffect with SpecificationLike {

  override val Timeout: FiniteDuration = 3.minutes

  override def is = s2"""
  The Kafka source should
    crash when a commit cannot reach the broker, after commitTimeout and not before $e1
  """

  def e1 = Kafka.resource(classOf[KafkaCommitTimeoutSpec].getSimpleName).use { broker =>
    val topic         = "unreachable-broker"
    val events        = (1 to 5).map(i => s"unreachable-$i").toList
    val commitTimeout = 20.seconds

    def gatedProcessor(received: Ref[IO, List[String]], gate: Deferred[IO, Unit]): EventProcessor[IO] =
      _.evalMap { case TokenedEvents(batch, token) =>
        received.update(_ ++ batch.toList.map(StandardCharsets.UTF_8.decode(_).toString)) >> gate.get.as(token)
      }

    for {
      _ <- Kafka.createTopic(broker, topic, partitions = 1)
      _ <- Kafka.write(broker, topic, events)
      received <- Ref[IO].of(List.empty[String])
      gate <- Deferred[IO, Unit]
      config = Kafka.sourceConfig(broker, topic, "unreachable-broker-group").copy(commitTimeout = commitTimeout)
      paused <- Deferred[IO, FiniteDuration]
      result <- Kafka
                  .consumeWith(config, gatedProcessor(received, gate)) {
                    Kafka.awaitReceived(received, events.size, 1.minute) >>
                      Kafka.pause(broker) >>
                      IO.monotonic.flatMap(paused.complete) >>
                      gate.complete(()) >>
                      IO.never[Unit]
                  }
                  .attempt
                  .guarantee(Kafka.unpause(broker))
      crashed <- IO.monotonic
      pausedAt <- paused.get
    } yield List(
      result must beLeft(beAnInstanceOf[TimeoutException]),
      (crashed - pausedAt) must beGreaterThanOrEqualTo(commitTimeout),
      // The consumer's close, after the crash, waits up to 20 seconds on the paused broker
      (crashed - pausedAt) must beLessThan(commitTimeout + 40.seconds)
    ).reduce(_ and _)
  }
}

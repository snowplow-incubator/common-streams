/*
 * Copyright (c) 2026-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.it.kafka

import cats.Id
import cats.effect.{IO, Outcome, Ref, Resource}
import fs2.Stream
import org.apache.kafka.clients.admin.{Admin, NewTopic}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.slf4j.LoggerFactory
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.output.Slf4jLogConsumer
import org.testcontainers.kafka.KafkaContainer

import java.nio.charset.StandardCharsets
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters._

import com.snowplowanalytics.snowplow.streams.{EventProcessingConfig, EventProcessor, SourceAndAck, TokenedEvents}
import com.snowplowanalytics.snowplow.streams.kafka.{KafkaFactory, KafkaSinkConfig, KafkaSinkConfigM, KafkaSourceConfig}

object Kafka {

  val image = "apache/kafka:4.4.0"

  final case class Broker(
    bootstrapServers: String,
    admin: Admin,
    containerId: String
  )

  def resource(loggerName: String): Resource[IO, Broker] =
    for {
      container <- Resource.make(IO.blocking(startContainer(loggerName)))(c => IO.blocking(c.stop()))
      admin <-
        Resource.make(IO.blocking(Admin.create(Map[String, AnyRef]("bootstrap.servers" -> container.getBootstrapServers).asJava)))(a =>
          IO.blocking(a.close())
        )
    } yield Broker(container.getBootstrapServers, admin, container.getContainerId)

  private def startContainer(loggerName: String): KafkaContainer = {
    val container = new KafkaContainer(image)
    container.start()
    container.followOutput(new Slf4jLogConsumer(LoggerFactory.getLogger(loggerName)))
    container
  }

  def createTopic(
    broker: Broker,
    topic: String,
    partitions: Int
  ): IO[Unit] =
    IO.blocking(broker.admin.createTopics(List(new NewTopic(topic, partitions, 1.toShort)).asJava).all.get).void

  def write(
    broker: Broker,
    topic: String,
    events: List[String]
  ): IO[Unit] =
    KafkaFactory.resource[IO].flatMap(_.sink(sinkConfig(broker, topic))).use { sink =>
      sink.sinkSimple(events.map(_.getBytes(StandardCharsets.UTF_8)))
    }

  /** Writes each partition's events to that partition, which the Snowplow sink cannot choose */
  def writeToPartitions(
    broker: Broker,
    topic: String,
    events: Map[Int, List[String]]
  ): IO[Unit] = {
    val properties = Map[String, AnyRef](
      "bootstrap.servers" -> broker.bootstrapServers,
      "key.serializer" -> classOf[ByteArraySerializer].getName,
      "value.serializer" -> classOf[ByteArraySerializer].getName
    )
    Resource
      .make(IO.blocking(new KafkaProducer[Array[Byte], Array[Byte]](properties.asJava)))(p => IO.blocking(p.close()))
      .use { producer =>
        IO.blocking {
          events.foreach { case (partition, values) =>
            values.foreach { v =>
              producer.send(new ProducerRecord[Array[Byte], Array[Byte]](topic, partition, null, v.getBytes(StandardCharsets.UTF_8)))
            }
          }
          producer.flush()
        }
      }
  }

  /** Freezes the broker's process, so that every request to it goes unanswered until [[unpause]] */
  def pause(broker: Broker): IO[Unit] =
    IO.blocking(DockerClientFactory.instance.client.pauseContainerCmd(broker.containerId).exec()).void

  def unpause(broker: Broker): IO[Unit] =
    IO.blocking(DockerClientFactory.instance.client.unpauseContainerCmd(broker.containerId).exec()).void

  def committedOffsets(broker: Broker, groupId: String): IO[Map[TopicPartition, Long]] =
    IO.blocking {
      broker.admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata.get.asScala.toMap.map { case (tp, om) =>
        tp -> om.offset
      }
    }

  def consume[A](
    broker: Broker,
    topic: String,
    groupId: String,
    received: Ref[IO, List[String]],
    processingDelay: FiniteDuration            = Duration.Zero,
    consumerConf: Map[String, String]          = Map.empty,
    windowing: EventProcessingConfig.Windowing = EventProcessingConfig.NoWindowing
  )(
    body: IO[A]
  ): IO[A] =
    consumeWith(sourceConfig(broker, topic, groupId, consumerConf), recordingProcessor(received, processingDelay), windowing)(body)

  /** Runs the source while `body` runs, and fails if the source fails first */
  def consumeWith[A](
    config: KafkaSourceConfig,
    processor: EventProcessor[IO],
    windowing: EventProcessingConfig.Windowing = EventProcessingConfig.NoWindowing
  )(
    body: IO[A]
  ): IO[A] =
    withSource(config, processor, windowing)(_ => body)

  /**
   * As [[consumeWith]], and hands `body` the source, and every latency the source reports to
   * `latencies`
   */
  def withSource[A](
    config: KafkaSourceConfig,
    processor: EventProcessor[IO],
    windowing: EventProcessingConfig.Windowing = EventProcessingConfig.NoWindowing,
    latencies: FiniteDuration => IO[Unit]      = _ => IO.unit
  )(
    body: SourceAndAck[IO] => IO[A]
  ): IO[A] =
    KafkaFactory
      .resource[IO]
      .flatMap(_.source(config))
      .flatMap { source =>
        source.stream(EventProcessingConfig(windowing, latencies), processor).compile.drain.background.map((source, _))
      }
      .use { case (source, streamOutcome) =>
        IO.race(streamOutcome, body(source)).flatMap {
          case Right(result)            => IO.pure(result)
          case Left(Outcome.Errored(e)) => IO.raiseError(e)
          case Left(_) => IO.raiseError(new IllegalStateException("The Kafka source stream ended before the test finished"))
        }
      }

  def awaitReceived(
    received: Ref[IO, List[String]],
    count: Int,
    timeout: FiniteDuration
  ): IO[List[String]] =
    awaitReceived(received.get, count, timeout)

  def awaitReceived(
    received: IO[List[String]],
    count: Int,
    timeout: FiniteDuration
  ): IO[List[String]] =
    Stream
      .repeatEval(received)
      .metered(200.millis)
      .find(_.size >= count)
      .compile
      .lastOrError
      .timeout(timeout)

  /** Records each batch as received, then takes `processingDelay` before it reports it processed */
  def recordingProcessor(received: Ref[IO, List[String]], processingDelay: FiniteDuration): EventProcessor[IO] =
    _.evalMap { case TokenedEvents(events, token) =>
      received.update(_ ++ events.toList.map(StandardCharsets.UTF_8.decode(_).toString)) >> IO.sleep(processingDelay).as(token)
    }

  def sourceConfig(
    broker: Broker,
    topic: String,
    groupId: String,
    consumerConf: Map[String, String] = Map.empty
  ): KafkaSourceConfig =
    KafkaSourceConfig(
      topicName        = topic,
      bootstrapServers = broker.bootstrapServers,
      consumerConf = Map(
        "group.id" -> groupId,
        "auto.offset.reset" -> "earliest",
        "security.protocol" -> "PLAINTEXT"
      ) ++ consumerConf,
      debounceCommitOffsets = 1.second,
      commitTimeout         = 60.seconds
    )

  private def sinkConfig(broker: Broker, topic: String): KafkaSinkConfig =
    KafkaSinkConfigM[Id](
      topicName        = topic,
      bootstrapServers = broker.bootstrapServers,
      // A write made just after its topic is created can get NOT_LEADER_OR_FOLLOWER. An idempotent
      // producer can then retry it out of sequence until it times out, so these writes are not
      // idempotent, and one request in flight keeps them in order.
      producerConf = Map(
        "client.id" -> s"it-kafka-$topic",
        "security.protocol" -> "PLAINTEXT",
        "enable.idempotence" -> "false",
        "max.in.flight.requests.per.connection" -> "1"
      )
    )
}

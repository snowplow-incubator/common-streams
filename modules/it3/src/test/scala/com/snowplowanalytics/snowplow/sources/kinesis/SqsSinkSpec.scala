/*
 * Copyright (c) 2023-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.it

import cats.effect.{IO, Resource}
import cats.effect.testing.specs2.CatsResource

import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters._

import org.specs2.mutable.SpecificationLike
import org.specs2.specification.BeforeAll

import org.testcontainers.containers.localstack.LocalStackContainer

import software.amazon.awssdk.regions.providers.DefaultAwsRegionProviderChain
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.sqs.SqsAsyncClient
import software.amazon.awssdk.services.sqs.model.{CreateQueueRequest, GetQueueUrlRequest, Message, ReceiveMessageRequest}

import com.snowplowanalytics.snowplow.streams.Sinkable
import com.snowplowanalytics.snowplow.streams.kinesis.{BackoffPolicy, KinesisFactory, SqsSinkConfig}

import java.net.URI
import java.util.Base64

class SqsSinkSpec
    extends CatsResource[IO, (LocalStackContainer, KinesisFactory[IO], SqsAsyncClient)]
    with SpecificationLike
    with BeforeAll {
  import SqsSinkSpec._

  override val Timeout: FiniteDuration   = 3.minutes
  override val ResourceTimeout: Duration = 3.minutes
  override def beforeAll(): Unit = {
    DockerPull.pull(Localstack.image, Localstack.tag)
    super.beforeAll()
  }

  override val resource: Resource[IO, (LocalStackContainer, KinesisFactory[IO], SqsAsyncClient)] =
    for {
      region <- Resource.eval(IO.blocking((new DefaultAwsRegionProviderChain).getRegion))
      localstack <- SharedLocalstack.resource
      factory <- KinesisFactory.resource[IO]
      sqsClient <- Resource.fromAutoCloseable(IO(getSqsClient(localstack.getEndpoint, region)))
    } yield (localstack, factory, sqsClient)

  override def is = s2"""
  SqsSinkSpec should
    be created while the queue does not exist, fail to check or write until it is created, then write $e1
    write base64 bodies with the Sinkable attributes as String message attributes $e2
  """

  def e1 = withResource { case (_, factory, sqsClient) =>
    val queueName = "test-sqs-sink-lifecycle"
    factory.sqsSink(sqsSinkConfig(queueName)).use { sink =>
      for {
        healthyBefore <- sink.isHealthy.attempt
        sinkBefore <- sink.sink(List(Sinkable("too-early".getBytes, Some("pk"), Map.empty))).attempt
        _ <- createQueue(sqsClient, queueName)
        after <- sink.isHealthy
        _ <- sink.sink(List(Sinkable("lifecycle".getBytes, Some("pk"), Map.empty)))
        messages <- receiveMessages(sqsClient, queueName, 1)
      } yield List(
        healthyBefore must beLeft,
        sinkBefore must beLeft,
        after must beTrue,
        messages.map(m => new String(Base64.getDecoder.decode(m.body))) must beEqualTo(List("lifecycle"))
      )
    }
  }

  def e2 = withResource { case (_, factory, sqsClient) =>
    val queueName = "test-sqs-sink-format"
    val input = List(
      Sinkable("with-attributes".getBytes, Some("ignoredPk"), Map("kinesisKey" -> "myKey", "other" -> "value")),
      Sinkable("without-attributes".getBytes, None, Map.empty)
    )
    factory.sqsSink(sqsSinkConfig(queueName)).use { sink =>
      for {
        _ <- createQueue(sqsClient, queueName)
        _ <- sink.sink(input)
        messages <- receiveMessages(sqsClient, queueName, input.size)
      } yield {
        val byBody = messages.map { m =>
          new String(Base64.getDecoder.decode(m.body)) -> m.messageAttributes.asScala.toMap.map { case (name, value) =>
            name -> (value.dataType -> value.stringValue)
          }
        }.toMap
        byBody must beEqualTo(
          Map(
            "with-attributes" -> Map("kinesisKey" -> ("String" -> "myKey"), "other" -> ("String" -> "value")),
            "without-attributes" -> Map.empty
          )
        )
      }
    }
  }
}

object SqsSinkSpec {

  def sqsSinkConfig(queueName: String): SqsSinkConfig =
    SqsSinkConfig(
      queueName                = queueName,
      maxRetries               = 1,
      failedEntryBackoffPolicy = BackoffPolicy(100.millis, 1.second),
      maxFailedEntryRetries    = 10,
      recordLimit              = 10,
      byteLimit                = 262144
    )

  def getSqsClient(endpoint: URI, region: Region): SqsAsyncClient =
    SqsAsyncClient.builder.endpointOverride(endpoint).region(region).build

  def createQueue(client: SqsAsyncClient, queueName: String): IO[Unit] =
    IO.fromCompletableFuture(IO(client.createQueue(CreateQueueRequest.builder.queueName(queueName).build))).void

  /**
   * Receives until `expected` messages have arrived, because one receive need not return all of
   * them
   */
  def receiveMessages(
    client: SqsAsyncClient,
    queueName: String,
    expected: Int
  ): IO[List[Message]] = {
    def receiveOnce(url: String): IO[List[Message]] =
      IO.fromCompletableFuture(IO {
        client.receiveMessage(
          ReceiveMessageRequest.builder
            .queueUrl(url)
            .maxNumberOfMessages(10)
            .waitTimeSeconds(1)
            .messageAttributeNames("All")
            .build
        )
      }).map(_.messages.asScala.toList)

    def go(url: String, received: List[Message]): IO[List[Message]] =
      if (received.size >= expected) IO.pure(received)
      else receiveOnce(url).flatMap(more => go(url, received ::: more))

    IO.fromCompletableFuture(IO(client.getQueueUrl(GetQueueUrlRequest.builder.queueName(queueName).build)))
      .flatMap(url => go(url.queueUrl, Nil))
      .timeout(30.seconds)
  }
}

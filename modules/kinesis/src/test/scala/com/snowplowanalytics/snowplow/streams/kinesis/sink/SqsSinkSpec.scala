/*
 * Copyright (c) 2023-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.streams.kinesis.sink

import cats.effect.IO
import cats.effect.testing.specs2.CatsEffect
import org.specs2.Specification

import software.amazon.awssdk.services.sqs.SqsAsyncClient
import software.amazon.awssdk.services.sqs.model.{
  BatchResultErrorEntry,
  GetQueueUrlRequest,
  GetQueueUrlResponse,
  SendMessageBatchRequest,
  SendMessageBatchResponse
}

import com.snowplowanalytics.snowplow.streams.Sinkable
import com.snowplowanalytics.snowplow.streams.kinesis.{BackoffPolicy, SqsSinkConfig}

import java.util.concurrent.CompletableFuture
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.DurationLong
import scala.jdk.CollectionConverters._

class SqsSinkSpec extends Specification with CatsEffect {
  import SqsSinkSpec._

  def is = s2"""
  The SQS sink should:
    Never put more than recordLimit entries in one request $e1
    Never put more than byteLimit bytes, attributes included, in one request $e2
    Send the queue name as QueueUrl without calling GetQueueUrl $e3
    Resend only the entries that failed $e4
    Raise without resending when an entry fails with a sender fault $e5
    Raise after maxFailedEntryRetries resends of failing entries $e6
    Raise a request-level error $e7
  """

  def e1 = {
    val stub  = new StubSqs(_ => Right(Nil))
    val input = (1 to 7).map(i => sinkable(s"event-$i"))

    val sink = SqsSink.fromClient[IO](testConfig.copy(recordLimit = 3), stub)

    for {
      _ <- sink.sink(input)
    } yield List(
      stub.requests.map(_.size).sorted must beEqualTo(List(1, 3, 3)),
      stub.requests.flatten.sorted must beEqualTo(input.map(s => encode(s.bytes)).sorted)
    )
  }

  def e2 = {
    // Each entry is 88 bytes: an 80-character base64 body plus the attribute's name "k", "String" and value "v".
    // Three bodies alone would fit in 250 bytes, three entries with their attributes do not.
    val stub  = new StubSqs(_ => Right(Nil))
    val input = (1 to 5).map(_ => Sinkable(Array.fill(60)(1.toByte), None, Map("k" -> "v")))

    val sink = SqsSink.fromClient[IO](testConfig.copy(byteLimit = 250), stub)

    for {
      _ <- sink.sink(input)
    } yield stub.requests.map(_.size).sorted must beEqualTo(List(1, 2, 2))
  }

  def e3 = {
    val stub = new StubSqs(_ => Right(Nil))
    val sink = SqsSink.fromClient[IO](testConfig, stub)

    for {
      _ <- sink.sink(List(sinkable("a")))
    } yield stub.queueUrls must beEqualTo(List("test-queue"))
  }

  def e4 = {
    val failOnce = encode("b".getBytes)
    var failed = false
    val stub = new StubSqs({ bodies =>
      if (!failed && bodies.contains(failOnce)) {
        failed = true
        Right(List(Failure(failOnce, "InternalError", senderFault = false)))
      } else Right(Nil)
    })

    val sink = SqsSink.fromClient[IO](testConfig, stub)

    for {
      _ <- sink.sink(List(sinkable("a"), sinkable("b"), sinkable("c")))
    } yield List(
      stub.requests must haveSize(2),
      stub.requests(1) must beEqualTo(List(failOnce))
    )
  }

  def e5 = {
    val stub = new StubSqs(bodies => Right(bodies.take(1).map(Failure(_, "InvalidParameterValue", senderFault = true))))

    val sink = SqsSink.fromClient[IO](testConfig, stub)

    for {
      result <- sink.sink(List(sinkable("a"), sinkable("b"))).attempt
    } yield List(
      result must beLeft,
      stub.requests must haveSize(1)
    )
  }

  def e6 = {
    val stub = new StubSqs(bodies => Right(bodies.map(Failure(_, "InternalError", senderFault = false))))

    val sink = SqsSink.fromClient[IO](testConfig.copy(maxFailedEntryRetries = 3), stub)

    for {
      result <- sink.sink(List(sinkable("a"))).attempt
    } yield List(
      result must beLeft,
      stub.requests must haveSize(4)
    )
  }

  def e7 = {
    val error = new RuntimeException("boom")
    val stub  = new StubSqs(_ => Left(error))

    val sink = SqsSink.fromClient[IO](testConfig, stub)

    for {
      result <- sink.sink(List(sinkable("a"))).attempt
    } yield result must beLeft(error)
  }
}

object SqsSinkSpec {

  val testConfig = SqsSinkConfig(
    queueName                = "test-queue",
    maxRetries               = 1,
    failedEntryBackoffPolicy = BackoffPolicy(1.millis, 1.millis),
    maxFailedEntryRetries    = 10,
    recordLimit              = 10,
    byteLimit                = 262144
  )

  def sinkable(body: String): Sinkable = Sinkable(body.getBytes, Some("key"), Map.empty)

  def encode(bytes: Array[Byte]): String = java.util.Base64.getEncoder.encodeToString(bytes)

  case class Failure(
    body: String,
    code: String,
    senderFault: Boolean
  )

  /**
   * Answers each SendMessageBatch request with the failures `respond` returns for its message
   * bodies, or fails the whole request with the `Left` error. Records the bodies and `QueueUrl` of
   * every request. Fails every GetQueueUrl call.
   */
  class StubSqs(respond: List[String] => Either[Throwable, List[Failure]]) extends SqsAsyncClient {
    private val sent      = ListBuffer.empty[List[String]]
    private val sentToUrl = ListBuffer.empty[String]

    def requests: List[List[String]] = synchronized(sent.toList)
    def queueUrls: List[String]      = synchronized(sentToUrl.toList)

    override def serviceName(): String = "sqs"
    override def close(): Unit         = ()

    override def getQueueUrl(request: GetQueueUrlRequest): CompletableFuture[GetQueueUrlResponse] =
      CompletableFuture.failedFuture(new IllegalStateException("GetQueueUrl must not be called"))

    override def sendMessageBatch(request: SendMessageBatchRequest): CompletableFuture[SendMessageBatchResponse] =
      synchronized {
        val entries = request.entries.asScala.toList
        val bodies  = entries.map(_.messageBody)
        sent += bodies
        sentToUrl += request.queueUrl
        respond(bodies) match {
          case Left(e) =>
            val f = new CompletableFuture[SendMessageBatchResponse]
            f.completeExceptionally(e)
            f
          case Right(failures) =>
            val failed = failures.map { f =>
              val id = entries.find(_.messageBody == f.body).get.id
              BatchResultErrorEntry.builder.id(id).code(f.code).senderFault(f.senderFault).build
            }
            CompletableFuture.completedFuture(SendMessageBatchResponse.builder.failed(failed.asJava).build)
        }
      }
  }
}

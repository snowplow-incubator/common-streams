/*
 * Copyright (c) 2023-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.streams.kinesis.sink

import cats.implicits._
import cats.Monoid
import cats.effect.implicits._
import cats.effect.{Async, Ref, Resource, Sync}

import org.typelevel.log4cats.{Logger, SelfAwareStructuredLogger}
import org.typelevel.log4cats.slf4j.Slf4jLogger
import retry.RetryPolicies
import retry.syntax.all._

import software.amazon.awssdk.awscore.defaultsmode.DefaultsMode
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy
import software.amazon.awssdk.core.client.config.SdkAdvancedClientOption
import software.amazon.awssdk.http.async.SdkAsyncHttpClient
import software.amazon.awssdk.services.sqs.SqsAsyncClient
import software.amazon.awssdk.services.sqs.model.{
  GetQueueUrlRequest,
  MessageAttributeValue,
  SendMessageBatchRequest,
  SendMessageBatchRequestEntry
}

import com.snowplowanalytics.snowplow.streams.kinesis.{AWS_USER_AGENT, Retries, SqsSinkConfig}
import com.snowplowanalytics.snowplow.streams.{Sink, Sinkable}
import com.snowplowanalytics.snowplow.streams.internal.RecordGrouping

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

import scala.jdk.CollectionConverters._

private[kinesis] object SqsSink {

  def resource[F[_]: Async](
    config: SqsSinkConfig,
    client: SdkAsyncHttpClient
  ): Resource[F, Sink[F]] =
    mkClient[F](config, client).map(fromClient[F](config, _))

  def fromClient[F[_]: Async](config: SqsSinkConfig, sqs: SqsAsyncClient): Sink[F] =
    new Sink[F] {
      def sink(batch: Iterable[Sinkable]): F[Unit] =
        writeToSqs(config, sqs, batch)

      def isHealthy: F[Boolean] =
        checkQueueExists(config.queueName, sqs)
    }

  private implicit def logger[F[_]: Sync]: SelfAwareStructuredLogger[F] = Slf4jLogger.getLogger[F]

  private val StringDataType     = "String"
  private val StringDataTypeSize = StringDataType.getBytes(UTF_8).length

  private def mkClient[F[_]: Sync](
    config: SqsSinkConfig,
    client: SdkAsyncHttpClient
  ): Resource[F, SqsAsyncClient] =
    Resource.fromAutoCloseable {
      Sync[F].delay {
        val retryStrategy = AwsRetryStrategy
          .standardRetryStrategy()
          .toBuilder
          .maxAttempts(config.maxRetries)
          .build()
        SqsAsyncClient.builder
          .httpClient(client)
          .defaultsMode(DefaultsMode.AUTO)
          .overrideConfiguration { c =>
            c.retryStrategy(retryStrategy)
            c.putAdvancedOption(SdkAdvancedClientOption.USER_AGENT_PREFIX, AWS_USER_AGENT)
            ()
          }
          .build()
      }
    }

  private def checkQueueExists[F[_]: Async](queueName: String, sqs: SqsAsyncClient): F[Boolean] =
    for {
      _ <- Logger[F].info(s"Checking SQS queue $queueName exists")
      _ <- Async[F].fromCompletableFuture {
             Sync[F].delay(sqs.getQueueUrl(GetQueueUrlRequest.builder.queueName(queueName).build))
           }
      _ <- Logger[F].info(s"Confirmed SQS queue $queueName exists")
    } yield true

  private case class Entry(
    body: String,
    attributes: Map[String, String],
    size: Int
  )

  private def toEntry(sinkable: Sinkable): Entry = {
    val body = Base64.getEncoder.encodeToString(sinkable.bytes)
    val attributesSize = sinkable.attributes.iterator.map { case (name, value) =>
      name.getBytes(UTF_8).length + StringDataTypeSize + value.getBytes(UTF_8).length
    }.sum
    // A base64 string is ASCII, so its length is its UTF-8 byte count
    Entry(body, sinkable.attributes, body.length + attributesSize)
  }

  /**
   * The result of trying to write entries to SQS
   *
   * @param failed
   *   Entries that SQS failed through no fault of the sender, to resend
   * @param errorCodes
   *   The error codes of every failed entry, including sender faults
   * @param senderFault
   *   Whether any entry failed through a fault of the sender, which resending would not fix
   */
  private case class TryBatchResult(
    failed: List[Entry],
    errorCodes: Set[String],
    senderFault: Boolean
  )

  private object TryBatchResult {
    implicit def tryBatchResultMonoid: Monoid[TryBatchResult] = new Monoid[TryBatchResult] {
      def empty: TryBatchResult = TryBatchResult(Nil, Set.empty, false)
      def combine(a: TryBatchResult, b: TryBatchResult): TryBatchResult =
        TryBatchResult(a.failed ::: b.failed, a.errorCodes ++ b.errorCodes, a.senderFault || b.senderFault)
    }
  }

  private def tryWriteGroup[F[_]: Async](
    sqs: SqsAsyncClient,
    queueName: String,
    group: List[Entry]
  ): F[TryBatchResult] = {
    val indexed = group.toVector
    // An entry's id needs only to be unique within its request and is not seen by queue readers
    val requestEntries = indexed.zipWithIndex.map { case (entry, i) =>
      SendMessageBatchRequestEntry.builder
        .id(i.toString)
        .messageBody(entry.body)
        .messageAttributes(
          entry.attributes.map { case (name, value) =>
            name -> MessageAttributeValue.builder.dataType(StringDataType).stringValue(value).build
          }.asJava
        )
        .build
    }
    Logger[F].debug(s"Writing ${group.size} messages to $queueName") *>
      Async[F]
        .fromCompletableFuture {
          Sync[F].delay {
            // The queue name goes in as QueueUrl on purpose: SQS resolves a bare name against the caller's account, which AWS does not document
            sqs.sendMessageBatch(SendMessageBatchRequest.builder.queueUrl(queueName).entries(requestEntries.asJava).build)
          }
        }
        .map { response =>
          response.failed.asScala.toList.foldMap { f =>
            val failed = if (f.senderFault) Nil else List(indexed(f.id.toInt))
            TryBatchResult(failed, Set(f.code), f.senderFault)
          }
        }
  }

  private def writeToSqs[F[_]: Async](
    config: SqsSinkConfig,
    sqs: SqsAsyncClient,
    batch: Iterable[Sinkable]
  ): F[Unit] = {
    val entries = batch.iterator.map(toEntry).toList

    def runAndCaptureFailures(ref: Ref[F, List[Entry]]): F[TryBatchResult] =
      for {
        pending <- ref.get
        result <- RecordGrouping
                    .group(pending, config.recordLimit, config.byteLimit)(_.size)
                    .parTraverse(tryWriteGroup(sqs, config.queueName, _))
                    .map(_.combineAll)
        _ <- if (result.senderFault)
               Sync[F].raiseError(new RuntimeException(senderFaultMessage(result, config.queueName)))
             else ref.set(result.failed)
      } yield result

    val policy =
      Retries
        .forThrottling[F](config.failedEntryBackoffPolicy)
        .join(RetryPolicies.limitRetries[F](config.maxFailedEntryRetries))

    if (entries.isEmpty) Sync[F].unit
    else
      for {
        ref <- Ref.of[F, List[Entry]](entries)
        result <- runAndCaptureFailures(ref)
                    .retryingOnFailures(
                      policy        = policy,
                      wasSuccessful = result => Sync[F].pure(result.failed.isEmpty),
                      onFailure = { case (result, retryDetails) =>
                        val msg = failureMessage(result, config.queueName)
                        Logger[F].warn(s"$msg (${retryDetails.retriesSoFar} retries so far)")
                      }
                    )
        _ <- if (result.failed.isEmpty) Sync[F].unit
             else Sync[F].raiseError(new RuntimeException(failureMessage(result, config.queueName)))
      } yield ()
  }

  private def senderFaultMessage(result: TryBatchResult, queueName: String): String = {
    val errorCodes = result.errorCodes.mkString(",")
    s"SQS rejected messages to $queueName as a sender fault, with error codes [$errorCodes]."
  }

  private def failureMessage(result: TryBatchResult, queueName: String): String = {
    val errorCodes = result.errorCodes.mkString(",")
    s"SQS error codes [$errorCodes] on writing ${result.failed.size} messages to $queueName."
  }
}

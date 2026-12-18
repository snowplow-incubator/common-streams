/*
 * Copyright (c) 2023-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.streams.kinesis

import cats.effect.{Async, Resource, Sync}
import software.amazon.awssdk.http.async.SdkAsyncHttpClient
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient

import com.snowplowanalytics.snowplow.streams.{Factory, Sink, SourceAndAck}
import com.snowplowanalytics.snowplow.streams.kinesis.sink.{KinesisSink, SqsSink}
import com.snowplowanalytics.snowplow.streams.kinesis.source.KinesisSource
import com.snowplowanalytics.snowplow.streams.http.source.HttpSource

import java.time.{Duration => JavaDuration}

class KinesisFactory[F[_]: Async] private (
  client: SdkAsyncHttpClient
) extends Factory[F, KinesisHttpSourceConfig, KinesisSinkConfig] {

  def sink(config: KinesisSinkConfig): Resource[F, Sink[F]] =
    KinesisSink.resource(config, client)

  /**
   * A sink that writes to an SQS queue
   *
   * Each message body is the standard base64 encoding of `Sinkable.bytes`, and each entry of
   * `Sinkable.attributes` becomes a String message attribute. `Sinkable.partitionKey` is ignored. A
   * message's size, counted towards `byteLimit`, is its base64 body plus every attribute's name,
   * data type and value.
   *
   * The queue name is the address used for writes: it is sent as the `QueueUrl` of every request,
   * so writes go to the queue of that name in the caller's account and region. Creating the sink
   * makes no call to AWS, so it succeeds even if the queue does not exist yet.
   *
   * `isHealthy` is the only call that looks the queue up, with `GetQueueUrl` on the queue name. It
   * raises any error that call returns, including when the queue does not exist yet.
   */
  def sqsSink(config: SqsSinkConfig): Resource[F, Sink[F]] =
    SqsSink.resource(config, client)

  def source(config: KinesisHttpSourceConfig): Resource[F, SourceAndAck[F]] =
    config.http match {
      case Some(c) => HttpSource.resource(c)
      case None    => Resource.eval(KinesisSource.build(config.kinesis, client))
    }
}

object KinesisFactory {

  def resource[F[_]: Async]: Resource[F, KinesisFactory[F]] =
    makeClient[F].map(new KinesisFactory(_))

  def makeClient[F[_]: Sync]: Resource[F, SdkAsyncHttpClient] =
    Resource.fromAutoCloseable {
      Sync[F].delay {
        NettyNioAsyncHttpClient
          .builder()
          .maxConcurrency(Int.MaxValue)
          .connectionAcquisitionTimeout(JavaDuration.ofMillis(Long.MaxValue)) // Timeout is bounded by underlying TCP connection timeouts
          .build()
      }
    }
}

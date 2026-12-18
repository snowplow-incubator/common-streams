/*
 * Copyright (c) 2023-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.streams.kinesis

import io.circe._
import io.circe.generic.semiauto._

/**
 * Configures the SQS sink built by [[KinesisFactory.sqsSink]]
 *
 * @param maxRetries
 *   Maximum attempts of the AWS SDK's own retry strategy for a request
 * @param failedEntryBackoffPolicy
 *   Delays between resending the entries that SQS failed inside an otherwise successful request
 * @param maxFailedEntryRetries
 *   How many times failed entries are resent before the sink raises an error
 * @param recordLimit
 *   Maximum number of entries in one SendMessageBatch request
 * @param byteLimit
 *   Maximum size of one SendMessageBatch request. A message bigger than this is sent in a request
 *   of its own, and SQS decides whether to accept it
 */
case class SqsSinkConfig(
  queueName: String,
  maxRetries: Int,
  failedEntryBackoffPolicy: BackoffPolicy,
  maxFailedEntryRetries: Int,
  recordLimit: Int,
  byteLimit: Int
)

object SqsSinkConfig {
  implicit def decoder: Decoder[SqsSinkConfig] =
    deriveDecoder[SqsSinkConfig]
}

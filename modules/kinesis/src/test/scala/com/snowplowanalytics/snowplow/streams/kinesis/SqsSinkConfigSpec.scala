/*
 * Copyright (c) 2023-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.streams.kinesis

import com.typesafe.config.ConfigFactory
import io.circe.config.syntax.CirceConfigOps
import io.circe.Decoder
import io.circe.generic.semiauto._
import org.specs2.Specification

import scala.concurrent.duration.DurationLong

class SqsSinkConfigSpec extends Specification {
  import SqsSinkConfigSpec._

  def is = s2"""
  The SqsSink defaults should:
    Provide default values from reference.conf $e1
  """

  def e1 = {
    val input = s"""
    |{
    |   "xyz": $${snowplow.defaults.sinks.sqs}
    |   "xyz": {
    |     "queueName": "my-queue"
    |   }
    |}
    |""".stripMargin

    val result = ConfigFactory.load(ConfigFactory.parseString(input))

    val expected = SqsSinkConfig(
      queueName                = "my-queue",
      maxRetries               = 10,
      failedEntryBackoffPolicy = BackoffPolicy(minBackoff = 100.millis, maxBackoff = 1.second),
      maxFailedEntryRetries    = 10,
      recordLimit              = 10,
      byteLimit                = 262144
    )

    List(
      result.as[Wrapper] must beRight.like { case w: Wrapper =>
        w.xyz must beEqualTo(expected)
      },
      result.getInt("xyz.maxRecordSize") must beEqualTo(192000)
    )
  }

}

object SqsSinkConfigSpec {
  case class Wrapper(xyz: SqsSinkConfig)

  implicit def wrapperDecoder: Decoder[Wrapper] = deriveDecoder[Wrapper]
}

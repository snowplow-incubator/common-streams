/*
 * Copyright (c) 2023-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.it

import cats.effect.{IO, Resource}
import org.slf4j.LoggerFactory
import org.testcontainers.containers.localstack.LocalStackContainer
import org.testcontainers.containers.output.Slf4jLogConsumer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.regions.providers.DefaultAwsRegionProviderChain
import software.amazon.awssdk.services.kinesis.KinesisClient
import software.amazon.awssdk.services.kinesis.model.{CreateStreamRequest, DescribeStreamRequest}

object Localstack {
  val image = "localstack/localstack"
  val tag   = "3.8.1"
  def start(region: Region, loggerName: String): LocalStackContainer = {
    val localstack = new LocalStackContainer(DockerImageName.parse(s"$image:$tag"))
    localstack.addEnv("AWS_DEFAULT_REGION", region.id)
    localstack.addExposedPort(4566)
    localstack.setWaitStrategy(Wait.forLogMessage(".*Ready.*", 1))
    startLocalstack(localstack, loggerName)
  }

  def createStreams(
    localstack: LocalStackContainer,
    region: Region,
    streamNames: List[String]
  ): Unit = {
    val client = KinesisClient.builder.endpointOverride(localstack.getEndpoint).region(region).build
    try {
      streamNames.foreach { name =>
        client.createStream(CreateStreamRequest.builder.streamName(name).shardCount(1).build)
      }
      // CreateStream returns while the stream is still CREATING.
      streamNames.foreach { name =>
        client.waiter.waitUntilStreamExists(DescribeStreamRequest.builder.streamName(name).build)
      }
    } finally client.close()
  }

  private def startLocalstack(localstack: LocalStackContainer, loggerName: String): LocalStackContainer = {
    localstack.start()
    val logger = LoggerFactory.getLogger(loggerName)
    val logs   = new Slf4jLogConsumer(logger)
    localstack.followOutput(logs)
    localstack
  }
}

/**
 * One LocalStack per test JVM, shared by every spec in it.
 *
 * The clients built by `KinesisFactory` take their endpoints only from the SDK's own resolution, so
 * this points the JVM-wide `aws.endpointUrl*` system properties at the container before any client
 * is built. Because those properties are JVM-wide, specs share this container rather than each
 * starting their own. It is never stopped by a spec: it is left to Testcontainers' cleanup at JVM
 * exit.
 *
 * The first spec to acquire it pays for starting LocalStack and creating the streams, which can
 * take longer than `CatsResource`'s default `ResourceTimeout`; a spec whose resource times out is
 * reported as skipped, not failed. Every spec using it raises its `ResourceTimeout`.
 */
object SharedLocalstack {
  private lazy val container: LocalStackContainer = {
    val region     = (new DefaultAwsRegionProviderChain).getRegion
    val localstack = Localstack.start(region, getClass.getSimpleName)
    Localstack.createStreams(localstack, region, List(KinesisSinkSpec.testStream1Name, KinesisSourceSpec.testStream1Name))
    val endpoint = localstack.getEndpoint.toString
    // Property names are case-sensitive.
    List("aws.endpointUrlKinesis", "aws.endpointUrlDynamoDb", "aws.endpointUrlCloudWatch", "aws.endpointUrlSqs").foreach(
      System.setProperty(_, endpoint)
    )
    localstack
  }

  def resource: Resource[IO, LocalStackContainer] =
    Resource.eval(IO.blocking(container))
}

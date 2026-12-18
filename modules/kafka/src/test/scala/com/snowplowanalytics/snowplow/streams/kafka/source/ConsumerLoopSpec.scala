/*
 * Copyright (c) 2026-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This program is licensed to you under the Snowplow Community License Version 1.0,
 * and you may not use this file except in compliance with the Snowplow Community License Version 1.0.
 * You may obtain a copy of the Snowplow Community License Version 1.0 at https://docs.snowplow.io/community-license-1.0
 */
package com.snowplowanalytics.snowplow.streams.kafka.source

import org.apache.kafka.clients.consumer.{ConsumerRecord, ConsumerRecords, MockConsumer}
import org.apache.kafka.common.{Metric, MetricName, TopicPartition}
import org.specs2.Specification

import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._

class ConsumerLoopSpec extends Specification {
  import ConsumerLoopSpec._

  def is = s2"""
  The Kafka consumer loop should
    signal at most about once a second while fetch-total rises on every poll $e1
    signal once when fetch-total rises once, then stays flat $e2
    not signal while fetch-total stays flat $e3
    not signal while no partition is assigned, even though fetch-total rises $e4
    not signal while fetch-total rises and every poll returns records $e5
  """

  def e1 = {
    val actions = runLoop(initialFetches = 0, risesOnPoll = true, assigned = true, runFor = 3500)
    actions.count(_ == KafkaAction.Idle) must beBetween(2, 4)
  }

  def e2 = {
    val actions = runLoop(initialFetches = 1, risesOnPoll = false, assigned = true, runFor = 3500)
    actions.count(_ == KafkaAction.Idle) must beEqualTo(1)
  }

  def e3 = {
    val actions = runLoop(initialFetches = 0, risesOnPoll = false, assigned = true, runFor = 3500)
    actions.count(_ == KafkaAction.Idle) must beEqualTo(0)
  }

  def e4 = {
    val actions = runLoop(initialFetches = 0, risesOnPoll = true, assigned = false, runFor = 3500)
    actions.count(_ == KafkaAction.Idle) must beEqualTo(0)
  }

  def e5 = {
    val actions = runLoop(initialFetches = 0, risesOnPoll = true, assigned = true, runFor = 3500, recordsOnPoll = true)
    (actions.count(_.isInstanceOf[KafkaAction.Records]) must beGreaterThan(0)) and
      (actions.count(_ == KafkaAction.Idle) must beEqualTo(0))
  }
}

object ConsumerLoopSpec {

  private val topic     = "consumer-loop-spec"
  private val partition = new TopicPartition(topic, 0)

  /**
   * Runs the loop on its own thread for `runFor` milliseconds, and returns every action it enqueued
   */
  def runLoop(
    initialFetches: Long,
    risesOnPoll: Boolean,
    assigned: Boolean,
    runFor: Long,
    recordsOnPoll: Boolean = false
  ): List[KafkaAction] = {
    val consumer = new FetchCountingConsumer(new AtomicLong(initialFetches), risesOnPoll, recordsOnPoll)
    if (assigned)
      consumer.schedulePollTask { () =>
        consumer.updateBeginningOffsets(Map(partition -> java.lang.Long.valueOf(0L)).asJava)
        consumer.rebalance(List(partition).asJava)
      }
    val loop           = new ConsumerLoop(topic, Duration.ofSeconds(5))
    val collected      = new ConcurrentLinkedQueue[KafkaAction]()
    val consumerThread = new Thread(() => loop.run(consumer))
    val collector = new Thread(() =>
      try while (true) loop.takeActions().foreach(collected.add)
      catch { case _: InterruptedException => () }
    )
    consumerThread.start()
    collector.start()
    Thread.sleep(runFor)
    loop.stop()
    consumerThread.join()
    collector.interrupt()
    collector.join()
    collected.asScala.toList
  }

  /**
   * Stands in for the Kafka client: `fetch-total` is what the test sets, and an empty `poll` waits
   * out its timeout as the real client does when no record arrives. With `recordsOnPoll`, every
   * `poll` once the partition is assigned returns a record
   */
  final class FetchCountingConsumer(
    fetches: AtomicLong,
    risesOnPoll: Boolean,
    recordsOnPoll: Boolean
  ) extends MockConsumer[Array[Byte], Array[Byte]]("earliest") {

    private var nextOffset = 0L

    private val fetchTotal = new MetricName("fetch-total", "consumer-fetch-manager-metrics", "", Map("client-id" -> "spec").asJava)

    override def poll(timeout: Duration): ConsumerRecords[Array[Byte], Array[Byte]] = {
      if (recordsOnPoll && assignment().contains(partition)) {
        addRecord(new ConsumerRecord(topic, 0, nextOffset, Array.emptyByteArray, Array.emptyByteArray))
        nextOffset += 1
      }
      val records = super.poll(timeout)
      if (risesOnPoll) fetches.incrementAndGet()
      if (records.isEmpty) Thread.sleep(timeout.toMillis)
      records
    }

    override def metrics(): java.util.Map[MetricName, _ <: Metric] =
      Map[MetricName, Metric](fetchTotal -> new Metric {
        def metricName(): MetricName = fetchTotal
        def metricValue(): AnyRef    = java.lang.Double.valueOf(fetches.get.toDouble)
      }).asJava
  }
}

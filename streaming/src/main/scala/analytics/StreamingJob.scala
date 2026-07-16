package analytics

import analytics.event.EventType
import org.apache.spark.sql.{Encoders, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

/** Consumes raw Thrift-compact-serialized events from the `events` Kafka
  * topic, and produces two outputs:
  *
  *   1. Windowed per-product aggregates (views/purchases/revenue) written
  *      to Parquet — the "speed layer" view, later reconciled by the
  *      nightly batch job.
  *   2. A simple velocity-based fraud/anomaly flag (>N events from one
  *      user inside a short window) published back to Kafka on the
  *      `alerts` topic, which the Baseplate service tails for
  *      getLiveAlerts().
  *
  * Run with:
  *   spark-submit --class analytics.StreamingJob \
  *     --master local[*] \
  *     target/scala-2.12/event-streaming-assembly-0.1.0.jar \
  *     --brokers localhost:9092 \
  *     --checkpoint /tmp/checkpoints/streaming-job
  */
object StreamingJob {

  case class DecodedEvent(
      eventId: String,
      userId: String,
      productId: String,
      eventType: String,
      timestamp: java.sql.Timestamp,
      price: Option[Double]
  )

  case class AlertOut(userId: String, reason: String, timestamp: Long, eventCountInWindow: Long)

  def main(args: Array[String]): Unit = {
    val argMap = parseArgs(args)
    val brokers = argMap.getOrElse("brokers", "localhost:9092")
    val eventsTopic = argMap.getOrElse("events-topic", "events")
    val alertsTopic = argMap.getOrElse("alerts-topic", "alerts")
    val checkpointBase = argMap.getOrElse("checkpoint", "/tmp/checkpoints/streaming-job")
    val outputPath = argMap.getOrElse("output", "/tmp/analytics/product-window-agg")
    val rawArchivePath = argMap.getOrElse("raw-archive", "/tmp/analytics/raw-events")
    val burstThreshold = argMap.getOrElse("burst-threshold", "10").toInt

    val spark = SparkSession.builder()
      .appName("event-analytics-streaming")
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    val rawStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", brokers)
      .option("subscribe", eventsTopic)
      .option("startingOffsets", "latest")
      .option("failOnDataLoss", "false")
      .load()

    implicit val decodedEventEncoder = Encoders.product[DecodedEvent]

    val decoded = rawStream
      .select($"value".as[Array[Byte]])
      .flatMap { bytes =>
        ThriftCodec.safeDecodeEvent(bytes).map { e =>
          DecodedEvent(
            eventId = e.eventId,
            userId = e.userId,
            productId = e.productId,
            eventType = e.eventType.name,
            timestamp = new java.sql.Timestamp(e.timestamp),
            price = e.price
          )
        }
      }
      .withWatermark("timestamp", "2 minutes")

    // ---- 0. Raw event archive (fuel for the nightly batch rollup) ----
    val rawArchiveQuery = decoded
      .withColumn("eventDate", to_date($"timestamp"))
      .writeStream
      .format("parquet")
      .option("path", rawArchivePath)
      .option("checkpointLocation", s"$checkpointBase/raw-archive")
      .partitionBy("eventDate")
      .outputMode("append")
      .trigger(Trigger.ProcessingTime("1 minute"))
      .start()

    // ---- 1. Windowed per-product aggregation (the "speed view") ----
    val productAgg = decoded
      .groupBy(
        window($"timestamp", "1 minute"),
        $"productId"
      )
      .agg(
        count(when($"eventType" === EventType.VIEW.name, 1)).as("viewCount"),
        count(when($"eventType" === EventType.PURCHASE.name, 1)).as("purchaseCount"),
        sum(when($"eventType" === EventType.PURCHASE.name, $"price").otherwise(0.0)).as("revenue")
      )
      .select(
        $"window.start".as("windowStart"),
        $"window.end".as("windowEnd"),
        $"productId",
        $"viewCount",
        $"purchaseCount",
        coalesce($"revenue", lit(0.0)).as("revenue")
      )

    val productAggQuery = productAgg.writeStream
      .format("parquet")
      .option("path", outputPath)
      .option("checkpointLocation", s"$checkpointBase/product-agg")
      .outputMode("append")
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .start()

    // ---- 2. Velocity-based fraud/anomaly flag (the "alerting view") ----
    val userVelocity = decoded
      .groupBy(
        window($"timestamp", "10 seconds"),
        $"userId"
      )
      .agg(count("*").as("eventCount"))
      .filter($"eventCount" > burstThreshold)
      .select(
        $"userId",
        lit("velocity_threshold_exceeded").as("reason"),
        (unix_timestamp($"window.end") * 1000L).as("timestamp"),
        $"eventCount".as("eventCountInWindow")
      )

    val alertsQuery = userVelocity
      .selectExpr(
        "userId as key",
        "to_json(struct(userId, reason, timestamp, eventCountInWindow)) as value"
      )
      .writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", brokers)
      .option("topic", alertsTopic)
      .option("checkpointLocation", s"$checkpointBase/alerts")
      .outputMode("update")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .start()

    spark.streams.awaitAnyTermination()
  }

  private def parseArgs(args: Array[String]): Map[String, String] =
    args.sliding(2, 2).collect {
      case Array(flag, value) if flag.startsWith("--") => flag.stripPrefix("--") -> value
    }.toMap
}

package analytics

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/** Nightly batch job — the "batch view" in a lambda architecture,
  * complementing the real-time windowed aggregates from StreamingJob.
  *
  * Reads the raw event archive (partitioned by eventDate) written by the
  * streaming job and produces two rollup tables:
  *
  *   - user_stats: total events, total purchases, lifetime value per user
  *   - product_daily_stats: views, purchases, revenue per product per day
  *
  * Both are written as Parquet, which the Baseplate/Thrift serving layer
  * reads for getUserStats() / getTopProducts().
  *
  * Run with:
  *   spark-submit --class analytics.BatchRollupJob \
  *     --master local[*] \
  *     target/scala-2.12/event-batch-assembly-0.1.0.jar \
  *     --input /tmp/analytics/raw-events \
  *     --date 2026-07-15
  */
object BatchRollupJob {

  def main(args: Array[String]): Unit = {
    val argMap = parseArgs(args)
    val inputPath = argMap.getOrElse("input", "/tmp/analytics/raw-events")
    val userStatsOut = argMap.getOrElse("user-stats-output", "/tmp/analytics/user-stats")
    val productStatsOut = argMap.getOrElse("product-stats-output", "/tmp/analytics/product-daily-stats")
    val date = argMap.get("date") // optional: process a single partition; else process everything

    val spark = SparkSession.builder()
      .appName("event-analytics-batch-rollup")
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    val events = date match {
      case Some(d) => spark.read.parquet(inputPath).filter($"eventDate" === lit(d))
      case None    => spark.read.parquet(inputPath)
    }

    events.cache()

    // ---- user_stats: lifetime rollup per user ----
    val userStats = events
      .groupBy($"userId")
      .agg(
        count("*").as("totalEvents"),
        count(when($"eventType" === "PURCHASE", 1)).as("totalPurchases"),
        sum(when($"eventType" === "PURCHASE", $"price").otherwise(0.0)).as("lifetimeValue")
      )
      .select(
        $"userId",
        $"totalEvents",
        $"totalPurchases",
        coalesce($"lifetimeValue", lit(0.0)).as("lifetimeValue")
      )

    userStats.write.mode("overwrite").parquet(userStatsOut)

    // ---- product_daily_stats: per-product-per-day rollup ----
    val productDailyStats = events
      .groupBy($"eventDate", $"productId")
      .agg(
        count(when($"eventType" === "VIEW", 1)).as("viewCount"),
        count(when($"eventType" === "PURCHASE", 1)).as("purchaseCount"),
        sum(when($"eventType" === "PURCHASE", $"price").otherwise(0.0)).as("revenue")
      )
      .select(
        $"eventDate",
        $"productId",
        $"viewCount",
        $"purchaseCount",
        coalesce($"revenue", lit(0.0)).as("revenue")
      )

    productDailyStats.write.mode("overwrite").partitionBy("eventDate").parquet(productStatsOut)

    val userCount = userStats.count()
    val productDayCount = productDailyStats.count()
    println(s"Batch rollup complete: $userCount users, $productDayCount product-day rows.")

    spark.stop()
  }

  private def parseArgs(args: Array[String]): Map[String, String] =
    args.sliding(2, 2).collect {
      case Array(flag, value) if flag.startsWith("--") => flag.stripPrefix("--") -> value
    }.toMap
}

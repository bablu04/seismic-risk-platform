import os
import sys
import json
import logging
from datetime import datetime
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, current_timestamp, count, avg, max as spark_max,
    min as spark_min, round as spark_round, stddev,
    when, window, to_timestamp, date_format,
    sum as spark_sum, countDistinct, percentile_approx
)
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s", datefmt="%H:%M:%S")
logger = logging.getLogger(__name__)

MINIO_ENDPOINT   = "localhost:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET     = "seismic-bucket"

SILVER_PATH        = f"s3a://{MINIO_BUCKET}/silver/earthquakes"
GOLD_DAILY_PATH    = f"s3a://{MINIO_BUCKET}/gold/daily_metrics"
GOLD_RISK_PATH     = f"s3a://{MINIO_BUCKET}/gold/risk_scores"
GOLD_ANOMALY_PATH  = f"s3a://{MINIO_BUCKET}/gold/anomalies"

TODAY = datetime.utcnow().strftime("%Y-%m-%d")

RISK_THRESHOLDS = {"low": 3.0, "moderate": 5.0, "high": 7.0}
Z_SCORE_THRESHOLD = 2.0


def get_spark_session():
    jars_dir   = os.path.expanduser("~/projects/seismic-platform/jars")
    extra_jars = (f"{jars_dir}/hadoop-aws-3.3.4.jar,"
                  f"{jars_dir}/aws-java-sdk-bundle-1.12.262.jar")
    builder = (
        SparkSession.builder
        .appName("Seismic_Silver_to_Gold")
        .master("local[4]")
        .config("spark.driver.memory",         "2g")
        .config("spark.executor.memory",       "2g")
        .config("spark.driver.maxResultSize",  "512m")
        .config("spark.memory.fraction",       "0.6")
        .config("spark.memory.storageFraction","0.3")
        # Disable AQE — it adds overhead on small datasets
        .config("spark.sql.adaptive.enabled",  "false")
        .config("spark.jars", extra_jars)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{MINIO_ENDPOINT}")
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def read_silver(spark):
    logger.info(f"Reading Silver: {SILVER_PATH}")
    df = spark.read.format("delta").load(SILVER_PATH)
    logger.info(f"   Silver rows: {df.count()}")
    return df


def build_daily_metrics(df):
    """
    Aggregates Silver rows by event_date.
    One summary row per day — feeds trend lines and dashboard.
    Columns: total_events, avg/max/min/median/stddev magnitude,
             avg_depth_km, major_event_count, unique_locations,
             has_major_event, gold_processed_at
    """
    logger.info("Building daily metrics...")
    df_daily = (
        df.groupBy("event_date")
        .agg(
            count("event_id").alias("total_events"),
            spark_round(avg("magnitude"), 2).alias("avg_magnitude"),
            spark_round(spark_max("magnitude"), 2).alias("max_magnitude"),
            spark_round(spark_min("magnitude"), 2).alias("min_magnitude"),
            spark_round(percentile_approx("magnitude", 0.5).cast(DoubleType()), 2).alias("median_magnitude"),
            spark_round(stddev("magnitude"), 3).alias("stddev_magnitude"),
            spark_round(avg("depth_km"), 2).alias("avg_depth_km"),
            spark_sum(when(col("magnitude") >= 7.0, 1).otherwise(0)).alias("major_event_count"),
            countDistinct("location").alias("unique_locations"),
        )
        .withColumn("has_major_event", col("major_event_count") > 0)
        .withColumn("gold_processed_at", current_timestamp())
        .orderBy("event_date")
    )
    logger.info(f"   Daily metric rows: {df_daily.count()}")
    return df_daily


def build_risk_scores(df_daily):
    """
    Adds rolling 7-day window metrics and computes a risk score per day.
    risk_score = (magnitude_score * 25) + rolling_avg_bonus [+ 10 if surge]
    Capped at 100. risk_class: low / moderate / high / critical.
    """
    logger.info("Building risk scores with 7-day rolling window...")
    days_7 = Window.orderBy("event_date").rowsBetween(-6, 0)

    df_risk = (
        df_daily
        .withColumn("rolling_7d_avg_magnitude", spark_round(avg("avg_magnitude").over(days_7), 2))
        .withColumn("rolling_7d_avg_events",    spark_round(avg("total_events").over(days_7), 1))
        .withColumn("rolling_7d_max_magnitude", spark_round(spark_max("max_magnitude").over(days_7), 2))
        .withColumn("risk_class",
            when(col("max_magnitude") >= RISK_THRESHOLDS["high"],     lit("critical"))
            .when(col("max_magnitude") >= RISK_THRESHOLDS["moderate"], lit("high"))
            .when(col("max_magnitude") >= RISK_THRESHOLDS["low"],      lit("moderate"))
            .otherwise(lit("low")))
        .withColumn("magnitude_score",
            when(col("risk_class") == "critical", lit(4))
            .when(col("risk_class") == "high",     lit(3))
            .when(col("risk_class") == "moderate", lit(2))
            .otherwise(lit(1)))
        .withColumn("rolling_avg_bonus",
            spark_round(
                when(col("rolling_7d_avg_magnitude") > 3.0,
                     (col("rolling_7d_avg_magnitude") - 3.0) * 10)
                .otherwise(lit(0.0)), 1))
        .withColumn("is_surge_day", col("total_events") > (col("rolling_7d_avg_events") * 1.5))
        .withColumn("risk_score",
            spark_round(
                when(col("is_surge_day"),
                     (col("magnitude_score") * 25) + col("rolling_avg_bonus") + 10)
                .otherwise((col("magnitude_score") * 25) + col("rolling_avg_bonus")), 1))
        .withColumn("risk_score",
            when(col("risk_score") > 100, lit(100.0)).otherwise(col("risk_score")))
        .withColumn("gold_processed_at", current_timestamp())
        .select("event_date", "total_events", "avg_magnitude", "max_magnitude",
                "rolling_7d_avg_magnitude", "rolling_7d_avg_events", "rolling_7d_max_magnitude",
                "risk_class", "risk_score", "is_surge_day", "has_major_event", "gold_processed_at")
        .orderBy("event_date")
    )
    logger.info(f"   Risk score rows: {df_risk.count()}")
    return df_risk


def build_anomalies(df_daily):
    """
    Z-score anomaly detection on daily event counts.
    z_score = (today_count - global_mean) / global_stddev
    Flag if z_score > 2.0 (top ~2.3% of days).
    Also flags magnitude spikes: today max > prev 7d max + 1.5
    anomaly_type: "count" | "magnitude" | "both" | null
    """
    logger.info("Detecting anomalies...")
    global_stats = df_daily.agg(
        spark_round(avg("total_events"),     2).alias("global_mean_events"),
        spark_round(stddev("total_events"),  2).alias("global_std_events"),
    )
    df_with_stats = df_daily.crossJoin(global_stats)

    days_7_prev = Window.orderBy("event_date").rowsBetween(-7, -1)
    df_anomalies = (
        df_with_stats
        .withColumn("prev_7d_max_mag", spark_max("max_magnitude").over(days_7_prev))
        .withColumn("z_score",
            spark_round(
                (col("total_events") - col("global_mean_events")) / col("global_std_events"), 2))
        .withColumn("is_count_anomaly", col("z_score") > Z_SCORE_THRESHOLD)
        .withColumn("is_magnitude_spike", (col("max_magnitude") - col("prev_7d_max_mag")) > 1.5)
        .withColumn("anomaly_type",
            when(col("is_count_anomaly") & col("is_magnitude_spike"), lit("both"))
            .when(col("is_count_anomaly"),     lit("count"))
            .when(col("is_magnitude_spike"),   lit("magnitude"))
            .otherwise(lit(None).cast("string")))
        .withColumn("gold_processed_at", current_timestamp())
        .select("event_date", "total_events", "max_magnitude",
                "global_mean_events", "global_std_events",
                "z_score", "is_count_anomaly", "is_magnitude_spike",
                "anomaly_type", "gold_processed_at")
        .orderBy("event_date")
    )
    anomaly_count = df_anomalies.filter(col("anomaly_type").isNotNull()).count()
    logger.info(f"   Anomalies detected: {anomaly_count}")
    return df_anomalies


def write_gold(spark, df, path, table_name):
    """
    Gold tables use overwrite (not MERGE) because they are fully
    recomputed from Silver on every run. Rolling windows require
    all historical data to be present, so partial updates would
    produce wrong averages. Gold tables are small (one row per day),
    so full overwrite is fast.
    """
    logger.info(f"Writing Gold: {table_name} -> {path}")
    df.write.format("delta").mode("overwrite").save(path)
    logger.info(f"   Done ({df.count()} rows)")


def verify_gold(spark):
    logger.info("--- Daily Metrics (last 5 days) ---")
    spark.read.format("delta").load(GOLD_DAILY_PATH).orderBy(col("event_date").desc()).show(5, truncate=False)
    logger.info("--- Risk Scores (top 5 by risk) ---")
    spark.read.format("delta").load(GOLD_RISK_PATH).orderBy(col("risk_score").desc()).show(5, truncate=False)
    logger.info("--- Anomalies ---")
    spark.read.format("delta").load(GOLD_ANOMALY_PATH).filter(col("anomaly_type").isNotNull()).orderBy(col("z_score").desc()).show(10, truncate=False)


def save_gold_report(spark):
    report_dir = Path("logs/gold_reports")
    report_dir.mkdir(parents=True, exist_ok=True)

    # Read once and cache — avoids recomputing from S3 multiple times
    df_risk    = spark.read.format("delta").load(GOLD_RISK_PATH).cache()
    df_anomaly = spark.read.format("delta").load(GOLD_ANOMALY_PATH).cache()
    df_daily   = spark.read.format("delta").load(GOLD_DAILY_PATH).cache()

    # Collect all stats in single aggregation passes
    risk_counts = (
        df_risk.groupBy("risk_class")
        .count()
        .collect()
    )

    anomaly_total = (
        df_anomaly
        .filter(col("anomaly_type").isNotNull())
        .count()
    )

    daily_stats = df_daily.agg(
        spark_round(avg("total_events"),    1).alias("avg_daily_events"),
        spark_round(avg("avg_magnitude"),   2).alias("overall_avg_mag"),
        spark_round(spark_max("max_magnitude"), 2).alias("all_time_max_mag"),
    ).collect()[0]

    # Unpersist after use
    df_risk.unpersist()
    df_anomaly.unpersist()
    df_daily.unpersist()

    report = {
        "run_date"          : TODAY,
        "avg_daily_events"  : float(daily_stats["avg_daily_events"] or 0),
        "overall_avg_mag"   : float(daily_stats["overall_avg_mag"] or 0),
        "all_time_max_mag"  : float(daily_stats["all_time_max_mag"] or 0),
        "risk_class_counts" : {row["risk_class"]: row["count"] for row in risk_counts},
        "total_anomalies"   : anomaly_total,
    }

    report_file = report_dir / f"{TODAY}_gold_report.json"
    with open(report_file, "w") as f:
        json.dump(report, f, indent=2)

    logger.info(f"Gold report -> {report_file}")
    logger.info(f"   Avg daily events : {report['avg_daily_events']}")
    logger.info(f"   Overall avg mag  : {report['overall_avg_mag']}")
    logger.info(f"   All-time max mag : {report['all_time_max_mag']}")
    logger.info(f"   Total anomalies  : {report['total_anomalies']}")


def main():
    logger.info("=" * 60)
    logger.info("Seismic Gold Transformation starting...")
    logger.info(f"Run date : {TODAY}")
    logger.info("=" * 60)

    spark = get_spark_session()

    # ── Step 1: Read Silver once ──────────────────────────────
    df_silver = read_silver(spark)

    # ── Step 2: Daily metrics ─────────────────────────────────
    df_daily = build_daily_metrics(df_silver)
    df_daily.cache()                    # cache so window functions reuse it
    df_daily.count()                    # force cache to materialise
    write_gold(spark, df_daily, GOLD_DAILY_PATH, "daily_metrics")

    # ── Step 3: Risk scores ───────────────────────────────────
    # Build from cached df_daily — no Silver rescan needed
    df_risk = build_risk_scores(df_daily)
    write_gold(spark, df_risk, GOLD_RISK_PATH, "risk_scores")
    del df_risk                         # release reference immediately

    # ── Step 4: Anomalies ─────────────────────────────────────
    df_anomalies = build_anomalies(df_daily)
    write_gold(spark, df_anomalies, GOLD_ANOMALY_PATH, "anomalies")
    del df_anomalies

    # ── Step 5: Release all remaining memory ──────────────────
    df_daily.unpersist()
    df_silver.unpersist()
    spark.catalog.clearCache()

    # ── Step 6: Gold report ───────────────────────────────────
    # Fresh Spark reads after clearing cache — small data only
    save_gold_report(spark)

    # ── Step 7: Verify ────────────────────────────────────────
    verify_gold(spark)

    spark.stop()
    logger.info("Silver -> Gold complete!")
if __name__ == "__main__":
    main()

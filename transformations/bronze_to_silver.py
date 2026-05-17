import os
import sys
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, current_timestamp,
    to_timestamp, from_unixtime,
    when, isnan, count, round as spark_round,
    min as spark_min, max as spark_max,
    avg as spark_avg,
    coalesce
)
from pyspark.sql.types import DoubleType, LongType, StringType

# ─────────────────────────────────────────────────────────────
# 📝 LOGGING
# ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────
# ⚙️ CONFIGURATION
# ─────────────────────────────────────────────────────────────
MINIO_ENDPOINT   = "minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET     = "seismic-bucket"

BRONZE_PATH = f"s3a://{MINIO_BUCKET}/bronze/delta/usgs_raw"
SILVER_PATH = f"s3a://{MINIO_BUCKET}/silver/earthquakes"

SCHEMA_LOG_DIR  = "logs/schema_history"
TODAY           = datetime.utcnow().strftime("%Y-%m-%d")

# Columns that MUST have values — rows missing these are dropped
NOT_NULL_COLS = ["event_id", "magnitude", "latitude", "longitude"]

# Accepted event types — rows outside this set are flagged, not dropped
ACCEPTED_EVENT_TYPES = ["earthquake", "quarry blast", "explosion",
                         "mining explosion", "nuclear explosion"]

# ─────────────────────────────────────────────────────────────
# ⚡ SPARK SESSION
# ─────────────────────────────────────────────────────────────
def get_spark_session():
    jars_dir   = "/opt/seismic/jars"
    extra_jars = (
        f"{jars_dir}/hadoop-aws-3.3.4.jar,"
        f"{jars_dir}/aws-java-sdk-bundle-1.12.262.jar"
    )

    builder = (
        SparkSession.builder
        .appName("Seismic_Bronze_to_Silver")
        .master("local[4]")                           # use all 4 cores
        .config("spark.driver.memory",   "4g")        # safe on 24GB Mac
        .config("spark.executor.memory", "4g")
        .config("spark.jars", extra_jars)
        # Delta
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.databricks.delta.optimizeWrite.enabled",    "true")
        # S3A / MinIO
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint",
                f"http://{MINIO_ENDPOINT}")
        .config("spark.hadoop.fs.s3a.access.key",              MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key",              MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access",       "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled",  "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


# ─────────────────────────────────────────────────────────────
# 🔍 STEP 1 — READ BRONZE
# ─────────────────────────────────────────────────────────────
def read_bronze(spark):
    """
    Reads the full Bronze Delta table from MinIO.
    Returns a DataFrame with raw bronze columns.
    """
    logger.info(f"📖 Reading Bronze Delta table: {BRONZE_PATH}")
    df = spark.read.format("delta").load(BRONZE_PATH)
    logger.info(f"   Bronze row count : {df.count()}")
    logger.info(f"   Bronze columns   : {df.columns}")
    return df


# ─────────────────────────────────────────────────────────────
# 🔢 STEP 2 — CAST & TYPE ENFORCEMENT
# ─────────────────────────────────────────────────────────────
def enforce_types(df):
    """
    Casts every column to its correct type.

    Bronze writes everything as strings/longs from raw JSON inference.
    Silver enforces explicit types so downstream aggregations never fail.

    Columns:
      event_id         → string  (already string, ensure no nulls)
      magnitude        → double  (was inferred — may arrive as long on whole numbers)
      event_time_ms    → long    (USGS epoch milliseconds since 1970-01-01 UTC)
      latitude         → double
      longitude        → double
      depth_km         → double  (may be null for some events)
      location         → string
      event_type       → string
      ingestion_date   → string  (YYYY-MM-DD)
      ingestion_timestamp → timestamp (already set by Bronze)
    """
    logger.info("🔢 Enforcing column types...")

    df = (
        df
        .withColumn("magnitude",     col("magnitude").cast(DoubleType()))
        .withColumn("event_time_ms", col("event_time_ms").cast(LongType()))
        .withColumn("latitude",      col("latitude").cast(DoubleType()))
        .withColumn("longitude",     col("longitude").cast(DoubleType()))
        .withColumn("depth_km",      col("depth_km").cast(DoubleType()))
        .withColumn("location",      col("location").cast(StringType()))
        .withColumn("event_type",    col("event_type").cast(StringType()))
    )
    return df


# ─────────────────────────────────────────────────────────────
# 🕐 STEP 3 — TIMEZONE NORMALIZATION
# ─────────────────────────────────────────────────────────────
def normalize_timestamps(df):
    """
    USGS returns event_time as Unix epoch in MILLISECONDS (not seconds).
    Standard Unix epoch is in seconds, so we divide by 1000 first.

    Adds two new columns:
      event_time_utc  → TimestampType in UTC  e.g. 2024-01-01 14:32:10
      event_date      → DateType (date only)  e.g. 2024-01-01

    We keep event_time_ms intact for traceability.
    """
    logger.info("🕐 Normalizing timestamps (ms → UTC)...")

    df = (
        df
        # divide ms by 1000 → seconds → convert to UTC timestamp
        .withColumn(
            "event_time_utc",
            to_timestamp(from_unixtime(col("event_time_ms") / 1000))
        )
        # extract date-only column — useful for daily partitioning
        .withColumn(
            "event_date",
            col("event_time_utc").cast("date")
        )
    )
    return df


# ─────────────────────────────────────────────────────────────
# ✅ STEP 4 — DATA QUALITY CHECKS
# ─────────────────────────────────────────────────────────────
def run_quality_checks(df):
    """
    Two-phase quality check:

    Phase A — Hard failures (rows are DROPPED):
      • Any NOT_NULL_COLS column is null
      • magnitude is NaN (can happen from bad cast)
      • magnitude outside realistic range [-1.0, 10.0]
        (-1 allows micro-quakes; 10 is above any recorded earthquake)
      • latitude outside [-90, 90]
      • longitude outside [-180, 180]

    Phase B — Soft flags (rows are KEPT but flagged):
      • event_type not in ACCEPTED_EVENT_TYPES → flag as 'unknown_type'
      • depth_km is null → flag as 'missing_depth'
      • magnitude > 7.0 → flag as 'major_event' (useful for alerts)

    Returns:
      df_clean  — rows passing all hard checks, with quality_flags column
      dq_report — dict with counts for monitoring / logging
    """
    logger.info("✅ Running data quality checks...")

    total_before = df.count()

    # ── Phase A: Drop bad rows ────────────────────────────────

    # Null check on critical columns
    null_filter = None
    for c in NOT_NULL_COLS:
        condition = col(c).isNotNull()
        null_filter = condition if null_filter is None else (null_filter & condition)

    # NaN check for doubles (cast failures produce NaN not null)
    nan_filter = (
        ~isnan(col("magnitude")) &
        ~isnan(col("latitude"))  &
        ~isnan(col("longitude"))
    )

    # Range checks
    range_filter = (
        (col("magnitude")  >= -1.0)  & (col("magnitude")  <= 10.0) &
        (col("latitude")   >= -90.0) & (col("latitude")   <= 90.0) &
        (col("longitude")  >= -180.0)& (col("longitude")  <= 180.0)
    )

    df_clean = df.filter(null_filter & nan_filter & range_filter)
    rows_dropped = total_before - df_clean.count()

    if rows_dropped > 0:
        logger.warning(f"   ⚠️  Dropped {rows_dropped} rows failing hard checks")
    else:
        logger.info(f"   ✅ All {total_before} rows passed hard checks")

    # ── Phase B: Soft flags ───────────────────────────────────
    df_clean = df_clean.withColumn(
        "quality_flags",
        when(
            ~col("event_type").isin(ACCEPTED_EVENT_TYPES),
            lit("unknown_type")
        ).when(
            col("depth_km").isNull(),
            lit("missing_depth")
        ).when(
            col("magnitude") >= 7.0,
            lit("major_event")
        ).otherwise(
            lit(None).cast(StringType())    # no flag = clean row
        )
    )

    flagged_count = df_clean.filter(col("quality_flags").isNotNull()).count()
    logger.info(f"   🏷️  {flagged_count} rows soft-flagged (kept, but tagged)")

    # ── DQ Report ────────────────────────────────────────────
    dq_report = {
        "run_date"        : TODAY,
        "total_bronze"    : total_before,
        "rows_dropped"    : rows_dropped,
        "rows_passed"     : df_clean.count(),
        "rows_flagged"    : flagged_count,
        "pass_rate_pct"   : round((df_clean.count() / total_before) * 100, 2)
                            if total_before > 0 else 0
    }

    return df_clean, dq_report


# ─────────────────────────────────────────────────────────────
# 🔄 STEP 5 — DEDUPLICATE
# ─────────────────────────────────────────────────────────────
def deduplicate(df):
    """
    Removes duplicate events by event_id.

    Why not just dropDuplicates()?
    dropDuplicates keeps an arbitrary row when duplicates exist.
    We want the row with the LATEST ingestion_timestamp — this
    means if the same earthquake was ingested twice (backfill overlap),
    the most recent ingest wins.

    Strategy:
      1. Rank rows by event_id, ordering by ingestion_timestamp DESC
      2. Keep only rank = 1 (latest ingest per event)
    """
    logger.info("🔄 Deduplicating by event_id (keeping latest ingest)...")

    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, desc

    window = Window.partitionBy("event_id").orderBy(
        desc("ingestion_timestamp")
    )

    df_deduped = (
        df
        .withColumn("_row_num", row_number().over(window))
        .filter(col("_row_num") == 1)
        .drop("_row_num")
    )

    dupes_removed = df.count() - df_deduped.count()
    if dupes_removed > 0:
        logger.warning(f"   🗑️  Removed {dupes_removed} duplicate event_ids")
    else:
        logger.info("   ✅ No duplicates found")

    return df_deduped


# ─────────────────────────────────────────────────────────────
# ➕ STEP 6 — ADD SILVER METADATA
# ─────────────────────────────────────────────────────────────
def add_silver_metadata(df):
    """
    Adds two metadata columns specific to the Silver layer:

      silver_processed_at  — when this row was written to Silver
                             (different from ingestion_timestamp which
                             is when it was written to Bronze)

      pipeline_version     — lets you track which version of this script
                             produced the row. Useful when you change
                             transformation logic and need to reprocess.
    """
    logger.info("➕ Adding Silver metadata columns...")

    df = (
        df
        .withColumn("silver_processed_at", current_timestamp())
        .withColumn("pipeline_version",    lit("silver_v1.0"))
    )
    return df


# ─────────────────────────────────────────────────────────────
# 💾 STEP 7 — MERGE INTO SILVER (UPSERT)
# ─────────────────────────────────────────────────────────────
def merge_to_silver(spark, df_silver):
    """
    Writes to Silver using Delta MERGE (upsert), NOT simple append.

    Why MERGE instead of append?
    append would create duplicate rows if you re-run the pipeline
    for the same date range (e.g. backfill, retry after failure).
    MERGE checks if an event_id already exists:
      • EXISTS   → UPDATE the row (picks up any corrections from source)
      • NOT EXISTS → INSERT as new row
    This makes the pipeline fully idempotent — safe to run 10 times,
    the result is always the same.

    First run: Silver table doesn't exist yet → write directly.
    Subsequent runs: Delta MERGE handles upserts.
    """
    logger.info(f"💾 Merging {df_silver.count()} rows → Silver: {SILVER_PATH}")

    silver_exists = DeltaTable.isDeltaTable(spark, SILVER_PATH)

    if not silver_exists:
        # ── First ever write — create the table ──────────────
        logger.info("   🆕 Silver table does not exist. Creating...")
        (
            df_silver.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("event_date")    # partition by date for fast queries
            .save(SILVER_PATH)
        )
        logger.info("   ✅ Silver table created and partitioned by event_date")

    else:
        # ── Subsequent runs — MERGE upsert ───────────────────
        logger.info("   🔄 Silver table exists. Running MERGE upsert...")
        silver_table = DeltaTable.forPath(spark, SILVER_PATH)

        (
            silver_table.alias("silver")
            .merge(
                df_silver.alias("new"),
                "silver.event_id = new.event_id"   # match key
            )
            # If event already exists → update all columns
            .whenMatchedUpdateAll()
            # If event is new → insert the full row
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info("   ✅ MERGE complete")


# ─────────────────────────────────────────────────────────────
# 📊 STEP 8 — LOG DQ REPORT
# ─────────────────────────────────────────────────────────────
def save_dq_report(dq_report):
    """
    Saves the data quality report to logs/dq_reports/YYYY-MM-DD.json.
    In production you'd push this to a monitoring tool (Datadog, Slack alert).
    """
    dq_dir = Path("logs/dq_reports")
    dq_dir.mkdir(parents=True, exist_ok=True)
    report_file = dq_dir / f"{TODAY}_silver_dq.json"

    with open(report_file, "w") as f:
        json.dump(dq_report, f, indent=2)

    logger.info(f"📊 DQ report saved → {report_file}")
    logger.info(f"   Pass rate: {dq_report['pass_rate_pct']}% "
                f"({dq_report['rows_passed']}/{dq_report['total_bronze']} rows)")


# ─────────────────────────────────────────────────────────────
# 📋 STEP 9 — VERIFY SILVER
# ─────────────────────────────────────────────────────────────
def verify_silver(spark):
    """
    Quick sanity check after the write:
    - row count
    - magnitude stats (min, max, avg)
    - sample rows
    This is printed to terminal so you can confirm correctness visually.
    """
    logger.info("📋 Verifying Silver table...")
    df = spark.read.format("delta").load(SILVER_PATH)

    total = df.count()
    logger.info(f"   Total rows in Silver : {total}")

    stats = df.agg(
        spark_round(spark_min("magnitude"), 2).alias("min_mag"),
        spark_round(spark_max("magnitude"), 2).alias("max_mag"),
        spark_round(spark_avg("magnitude"),  2).alias("avg_mag")
    )

    stats.show()

    df.select(
        "event_id", "magnitude", "event_time_utc",
        "location", "latitude", "longitude",
        "depth_km", "event_type", "quality_flags",
        "event_date"
    ).show(5, truncate=False)

    # Show magnitude distribution
    logger.info("📊 Magnitude distribution:")
    df.groupBy(
        when(col("magnitude") < 3, "micro  (<3)")
        .when(col("magnitude") < 5, "minor  (3-5)")
        .when(col("magnitude") < 7, "moderate (5-7)")
        .otherwise("major  (7+)")
        .alias("magnitude_class")
    ).count().orderBy("magnitude_class").show()


# ─────────────────────────────────────────────────────────────
# 🚀 MAIN
# ─────────────────────────────────────────────────────────────
def main():
    logger.info("=" * 60)
    logger.info("🚀 Seismic Silver Transformation starting...")
    logger.info(f"   Run date  : {TODAY}")
    logger.info(f"   Bronze    : {BRONZE_PATH}")
    logger.info(f"   Silver    : {SILVER_PATH}")
    logger.info("=" * 60)

    # 1. Spark session
    spark = get_spark_session()
    logger.info("⚡ Spark session ready (local[4], 4GB)")

    # 2. Read Bronze
    df = read_bronze(spark)

    # 3. Cast types
    df = enforce_types(df)

    # 4. Normalize timestamps
    df = normalize_timestamps(df)

    # 5. Data quality
    df, dq_report = run_quality_checks(df)

    # 6. Deduplicate
    df = deduplicate(df)

    # 7. Silver metadata
    df = add_silver_metadata(df)

    # 8. Merge to Silver
    merge_to_silver(spark, df)

    # 9. Save DQ report
    save_dq_report(dq_report)

    # 10. Verify
    verify_silver(spark)

    # 11. Cleanup
    spark.stop()
    logger.info("🛑 Spark session closed.")
    logger.info("✅ Bronze → Silver complete!")


if __name__ == "__main__":
    main()

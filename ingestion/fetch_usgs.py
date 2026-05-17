import os
import sys
import json
import logging
import requests
import boto3
from datetime import datetime, timedelta
from pathlib import Path
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from delta import configure_spark_with_delta_pip       # ✅ FIX 1: import added
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp

# ─────────────────────────────────────────────────────────────
# 📝 CONFIGURATION & LOGGING
# ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger(__name__)

# MinIO Configuration (matches docker-compose.yml)
MINIO_ENDPOINT   = "minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET     = "seismic-bucket"

# Paths — both bronze raw JSON and Delta table live in MinIO
MINIO_RAW_PREFIX   = "bronze/raw"
DELTA_BRONZE_PATH  = f"s3a://{MINIO_BUCKET}/bronze/delta/usgs_raw"  # ✅ FIX 2: Delta also in MinIO (was local)
SCHEMA_LOG_DIR     = "logs/schema_history"                           # only logs stay local
TODAY              = datetime.utcnow().strftime("%Y-%m-%d")          # ✅ FIX 3: was commented out

# ─────────────────────────────────────────────────────────────
# ⚡ SPARK SESSION  (Delta + MinIO/S3A)
# ─────────────────────────────────────────────────────────────
import os

def get_spark_session():
    # Absolute path to your jars folder
    jars_dir = "/opt/seismic/jars"
    hadoop_aws    = f"{jars_dir}/hadoop-aws-3.3.4.jar"
    aws_sdk       = f"{jars_dir}/aws-java-sdk-bundle-1.12.262.jar"
    extra_jars    = f"{hadoop_aws},{aws_sdk}"

    builder = (
        SparkSession.builder
        .appName("USGS_Bronze_MinIO_Delta")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        # ✅ Tell Spark where the JARs are
        .config("spark.jars", extra_jars)
        # Delta extensions
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        # S3A / MinIO
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint",
                f"http://{MINIO_ENDPOINT}")
        .config("spark.hadoop.fs.s3a.access.key",    MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key",    MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access",      "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


# ─────────────────────────────────────────────────────────────
# 🔄 RETRY LOGIC  (Exponential Backoff)
# ─────────────────────────────────────────────────────────────
def fetch_with_retry(url, max_retries=3):
    session = requests.Session()
    retry_strategy = Retry(
        total=max_retries,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"]
    )
    session.mount("https://", HTTPAdapter(max_retries=retry_strategy))
    try:
        logger.info(f"📡 Fetching USGS data: {url}")
        response = session.get(url, timeout=15)
        response.raise_for_status()
        logger.info("✅ API request successful")
        return response.json()
    except requests.exceptions.RequestException as e:
        logger.error(f"❌ API fetch failed after {max_retries} retries: {e}")
        sys.exit(1)


# ─────────────────────────────────────────────────────────────
# ☁️  UPLOAD RAW JSON TO MINIO
# ─────────────────────────────────────────────────────────────
def upload_to_minio(data, bucket, key):
    s3_client = boto3.client(
        "s3",
        endpoint_url=f"http://{MINIO_ENDPOINT}",
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=boto3.session.Config(signature_version="s3v4"),
        region_name="us-east-1",   # MinIO ignores this, boto3 requires it
    )

    # Create bucket if it doesn't exist
    try:
        s3_client.head_bucket(Bucket=bucket)
        logger.info(f"✅ Bucket '{bucket}' exists")
    except Exception:
        s3_client.create_bucket(Bucket=bucket)
        logger.info(f"🪣 Created bucket '{bucket}'")

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(data),
        ContentType="application/json",
        Metadata={"ingestion_date": TODAY, "source": "usgs-api"},
    )
    logger.info(f"☁️  Uploaded raw JSON → s3://{bucket}/{key}")


# ─────────────────────────────────────────────────────────────
# 📊 SCHEMA LOGGING
# ─────────────────────────────────────────────────────────────
def log_schema(df):
    Path(SCHEMA_LOG_DIR).mkdir(parents=True, exist_ok=True)
    schema_file = Path(SCHEMA_LOG_DIR) / f"{TODAY}_schema.json"
    schema_dict = {field.name: str(field.dataType) for field in df.schema.fields}
    with open(schema_file, "w") as f:
        json.dump(schema_dict, f, indent=2)
    logger.info(f"📝 Schema logged → {schema_file}")


# ─────────────────────────────────────────────────────────────
# 🚀 MAIN PIPELINE
# ─────────────────────────────────────────────────────────────
def main(start_date=None, end_date=None, min_mag=2.0):

    # ── 1. Resolve dates ──────────────────────────────────────
    start = start_date or TODAY
    # ✅ FIX 5: end defaults to start + 1 day so the USGS window is never zero-length
    end = end_date or (
        datetime.strptime(start, "%Y-%m-%d") + timedelta(days=1)
    ).strftime("%Y-%m-%d")

    # ── 2. Fetch from USGS API ────────────────────────────────
    url = (
        f"https://earthquake.usgs.gov/fdsnws/event/1/query"
        f"?format=geojson"
        f"&starttime={start}"
        f"&endtime={end}"
        f"&minmagnitude={min_mag}"
    )
    api_response = fetch_with_retry(url)

    features = api_response.get("features", [])
    if not features:
        logger.warning(
            f"⚠️  No earthquake data for {start} → {end} (mag≥{min_mag}). Exiting safely."
        )
        return

    # ── 3. Upload raw JSON to MinIO (immutable archive) ───────
    minio_key = (
        f"{MINIO_RAW_PREFIX}"
        f"/year={start[:4]}/month={start[5:7]}/day={start[8:10]}"
        f"/data.json"
    )
    upload_to_minio(api_response, MINIO_BUCKET, minio_key)

    # ── 4. Start Spark ────────────────────────────────────────
    spark = get_spark_session()
    logger.info("⚡ Spark session ready (MinIO/S3A + Delta Lake)")

    # ── 5. Read raw JSON back from MinIO ──────────────────────
    minio_s3_path = f"s3a://{MINIO_BUCKET}/{minio_key}"
    logger.info(f"📖 Reading from MinIO: {minio_s3_path}")
    df_raw = spark.read.option("multiline", "true").json(minio_s3_path)  # ✅ FIX 6: multiline for nested GeoJSON

    # ── 6. Flatten GeoJSON features array ────────────────────
    df_features = df_raw.selectExpr("explode(features) as feature")

    df = (
        df_features.select(
            col("feature.id").alias("event_id"),
            col("feature.properties.mag").alias("magnitude"),
            col("feature.properties.time").alias("event_time_ms"),
            col("feature.properties.place").alias("location"),
            col("feature.properties.type").alias("event_type"),
            col("feature.geometry.coordinates")[1].alias("latitude"),   # ✅ FIX 7: array index syntax
            col("feature.geometry.coordinates")[0].alias("longitude"),
            col("feature.geometry.coordinates")[2].alias("depth_km"),   # bonus: depth was missing
        )
        .withColumn("ingestion_date",      lit(TODAY))
        .withColumn("ingestion_timestamp", current_timestamp())
    )

    # ── 7. Log schema ─────────────────────────────────────────
    log_schema(df)

    # ── 8. Write Delta table to MinIO ─────────────────────────
    record_count = df.count()
    logger.info(f"💾 Writing {record_count} records → {DELTA_BRONZE_PATH}")
    (
        df.write
        .format("delta")
        .mode("append")
        .save(DELTA_BRONZE_PATH)
    )
    logger.info("✅ Bronze Delta layer in MinIO updated successfully!")

    # ── 9. Cleanup ────────────────────────────────────────────
    spark.stop()
    logger.info("🛑 Spark session closed. Pipeline complete.")


# ─────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(
        description="USGS Bronze Ingestion — MinIO (raw JSON) + Delta Lake"
    )
    parser.add_argument("--start-date", type=str, help="Start date YYYY-MM-DD")
    parser.add_argument("--end-date",   type=str, help="End date   YYYY-MM-DD")
    parser.add_argument("--min-mag",    type=float, default=2.0,
                        help="Minimum magnitude (default 2.0)")
    args = parser.parse_args()
    main(start_date=args.start_date, end_date=args.end_date, min_mag=args.min_mag)

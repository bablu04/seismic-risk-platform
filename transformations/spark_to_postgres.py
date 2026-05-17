"""
spark_to_postgres.py
--------------------
Reads the three Gold Delta tables from MinIO and writes them
to Postgres so dbt can model them.

Why this script exists:
dbt connects to Postgres — it cannot read Delta Lake directly.
This script is the bridge between your Spark/Delta world and
the SQL/dbt world. It runs as the first step before dbt.

Airflow runs this via a BashOperator BEFORE the dbt tasks.

Write mode: overwrite — Gold tables are fully recomputed each
run so we always want the freshest data in Postgres.
"""
import os
import logging
from datetime import datetime
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger(__name__)

MINIO_ENDPOINT = "localhost:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET     = "seismic-bucket"

# Postgres connection — matches your docker-compose.yml
PG_HOST = "localhost"
PG_PORT     = "5432"
PG_DB       = "seismic_warehouse"
PG_USER     = "de"
PG_PASSWORD = "depassword"
PG_URL      = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# Gold tables to load
GOLD_TABLES = {
    "gold_daily_metrics" : f"s3a://{MINIO_BUCKET}/gold/daily_metrics",
    "gold_risk_scores"   : f"s3a://{MINIO_BUCKET}/gold/risk_scores",
    "gold_anomalies"     : f"s3a://{MINIO_BUCKET}/gold/anomalies",
}


def get_spark_session():
    jars_dir = os.path.expanduser("~/projects/seismic-platform/jars")
    extra_jars = (
        f"{jars_dir}/hadoop-aws-3.3.4.jar,"
        f"{jars_dir}/aws-java-sdk-bundle-1.12.262.jar,"
        # PostgreSQL JDBC driver for Spark to write to Postgres
        f"{jars_dir}/postgresql-42.6.0.jar"
    )
    builder = (
        SparkSession.builder
        .appName("Gold_to_Postgres")
        .master("local[4]")
        .config("spark.driver.memory",   "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.jars", extra_jars)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint",
                f"http://{MINIO_ENDPOINT}")
        .config("spark.hadoop.fs.s3a.access.key",             MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key",             MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access",      "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def load_table_to_postgres(spark, table_name, delta_path):
    logger.info(f"📖 Reading {table_name} from Delta: {delta_path}")
    df = spark.read.format("delta").load(delta_path)
    row_count = df.count()
    logger.info(f"   Rows: {row_count}")

    logger.info(f"💾 Writing {table_name} → Postgres")
    (
        df.write
        .format("jdbc")
        .option("url",      PG_URL)
        .option("dbtable",  table_name)
        .option("user",     PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver",   "org.postgresql.Driver")
        .mode("overwrite")   # always fresh — Gold is recomputed each run
        .save()
    )
    logger.info(f"   ✅ {table_name} loaded ({row_count} rows)")
    return row_count


def main():
    logger.info("=" * 60)
    logger.info("🚀 Gold Delta → Postgres loader starting...")
    logger.info("=" * 60)

    spark = get_spark_session()
    logger.info("⚡ Spark session ready")

    total_rows = 0
    for table_name, delta_path in GOLD_TABLES.items():
        rows = load_table_to_postgres(spark, table_name, delta_path)
        total_rows += rows

    spark.stop()
    logger.info(f"✅ All Gold tables loaded to Postgres ({total_rows} total rows)")
    logger.info("🛑 Spark session closed")


if __name__ == "__main__":
    main()

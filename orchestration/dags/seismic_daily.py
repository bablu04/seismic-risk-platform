import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable

# ─────────────────────────────────────────────────────────────
# ⚙️ DEFAULT ARGS
# Every task in this DAG inherits these unless overridden.
# retries=3 with 5min delay means a flaky API call gets
# 3 automatic retries before Airflow marks the task failed.
# ─────────────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner"            : "seismic-platform",
    "depends_on_past"  : False,       # each run is independent
    "start_date"       : datetime(2024, 1, 1),
    "email_on_failure" : False,       # set True + add email when ready
    "email_on_retry"   : False,
    "retries"          : 3,
    "retry_delay"      : timedelta(minutes=5),
    "retry_exponential_backoff": True,  # 5min → 10min → 20min
}

# ─────────────────────────────────────────────────────────────
# 📁 PATHS
# PROJ_DIR is where your scripts live inside the Airflow container.
# We mount ~/projects/seismic-platform to /opt/seismic in
# docker-compose so all scripts are accessible.
# ─────────────────────────────────────────────────────────────
PROJ_DIR    = "/opt/seismic"
INGESTION   = f"{PROJ_DIR}/ingestion/fetch_usgs.py"
SILVER      = f"{PROJ_DIR}/transformations/bronze_to_silver.py"
GOLD        = f"{PROJ_DIR}/transformations/silver_to_gold.py"
VENV_PYTHON = "python3"

# ─────────────────────────────────────────────────────────────
# 🗓️ DAG DEFINITION
# schedule_interval="0 2 * * *" = run at 02:00 UTC every day.
# USGS updates their feed ~1h after midnight UTC so 02:00 is safe.
# catchup=True means if Airflow starts today but start_date was
# 3 months ago, it will backfill all missed runs automatically.
# ─────────────────────────────────────────────────────────────
with DAG(
    dag_id             = "seismic_daily",
    description        = "Daily USGS earthquake ingestion — Bronze → Silver → Gold",
    default_args       = DEFAULT_ARGS,
    schedule_interval  = "0 2 * * *",   # 02:00 UTC every day
    catchup            = True,           # enables backfill
    max_active_runs    = 1,              # never run two dates in parallel
    tags               = ["seismic", "bronze", "silver", "gold"],
) as dag:

    # ─────────────────────────────────────────────────────────
    # TASK 1 — START MARKER
    # EmptyOperator is just a visual anchor in the Airflow UI.
    # Shows clearly where the DAG begins.
    # ─────────────────────────────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ─────────────────────────────────────────────────────────
    # TASK 2 — BRONZE INGESTION
    # {{ ds }} is an Airflow macro that injects the logical run
    # date (the date this DAG run represents, not today).
    # For backfills this is the historical date being processed.
    # For the daily scheduled run this is yesterday (Airflow
    # runs for the previous day's data by convention).
    #
    # --start-date {{ ds }}
    # --end-date   {{ next_ds }}   (next_ds = ds + 1 day)
    # This gives a clean 24-hour window per run with no gaps.
    # ─────────────────────────────────────────────────────────
    fetch_bronze = BashOperator(
        task_id         = "fetch_bronze",
        bash_command    = (
            f"{VENV_PYTHON} {INGESTION} "
            "--start-date {{ ds }} "
            "--end-date {{ next_ds }} "
            "--min-mag 2.0"
        ),
        execution_timeout = timedelta(minutes=30),  # fail if hung
    )

    # ─────────────────────────────────────────────────────────
    # TASK 3 — SILVER TRANSFORMATION
    # Runs only after fetch_bronze succeeds.
    # No date args needed — Silver reads the full Bronze Delta
    # table and processes whatever is new since last MERGE.
    # ─────────────────────────────────────────────────────────
    transform_silver = BashOperator(
        task_id           = "transform_silver",
        bash_command      = f"{VENV_PYTHON} {SILVER}",
        execution_timeout = timedelta(minutes=45),
    )

    # ─────────────────────────────────────────────────────────
    # TASK 4 — GOLD TRANSFORMATION
    # Rewrites all three Gold tables from scratch.
    # Runs only after transform_silver succeeds.
    # ─────────────────────────────────────────────────────────
    transform_gold = BashOperator(
        task_id           = "transform_gold",
        bash_command      = f"{VENV_PYTHON} {GOLD}",
        execution_timeout = timedelta(minutes=30),
    )

    # ─────────────────────────────────────────────────────────
    # TASK 5 — DATA FRESHNESS CHECK (Python operator)
    # Reads the Gold daily_metrics table and confirms that
    # today's date (or the logical run date) has a row.
    # If the row is missing, the task FAILS — alerting you
    # that data didn't land even though scripts ran cleanly.
    # This catches silent failures like "API returned 0 rows."
    # ─────────────────────────────────────────────────────────
    def check_data_freshness(**context):
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
        import os

        logical_date = context["ds"]
        jars_dir = "/opt/seismic/jars"
        extra_jars = (
            f"{jars_dir}/hadoop-aws-3.3.4.jar,"
            f"{jars_dir}/aws-java-sdk-bundle-1.12.262.jar"
        )

        builder = (
            SparkSession.builder
            .appName("Freshness_Check")
            .master("local[2]")
            .config("spark.jars", extra_jars)
            .config("spark.sql.extensions",
                    "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.hadoop.fs.s3a.impl",
                    "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.endpoint",    "http://minio:9000")
            .config("spark.hadoop.fs.s3a.access.key",  "admin")
            .config("spark.hadoop.fs.s3a.secret.key",  "minioadmin")
            .config("spark.hadoop.fs.s3a.path.style.access",      "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()

        try:
            df = spark.read.format("delta").load(
                "s3a://seismic-bucket/gold/daily_metrics"
            )
            row_count = df.filter(
                df["event_date"] == logical_date
            ).count()

            if row_count == 0:
                raise ValueError(
                    f"Freshness check FAILED: no Gold rows for {logical_date}"
                )
            print(f"Freshness check PASSED: {row_count} row(s) for {logical_date}")

        finally:
            spark.stop()


    verify_freshness = PythonOperator(
        task_id         = "verify_freshness",
        python_callable = check_data_freshness,
        provide_context = True,
    )

    # ─────────────────────────────────────────────────────────
    # TASK 6 — SLA ALERT BRANCH
    # Checks if any anomalies or major events were detected.
    # In production: sends Slack/email alert.
    # For now: logs to Airflow task output so you can see it
    # in the UI and add Slack later with one line.
    # ─────────────────────────────────────────────────────────
    def check_for_alerts(**context):
        """
        Reads Gold anomaly table and logs any flags for the run date.
        Returns branch name — 'alert_logged' always (alerts are
        informational, not blocking). In production you'd call
        a Slack webhook here.
        """
        import json
        from pathlib import Path

        logical_date = context["ds"]
        report_file  = Path(
            f"/opt/seismic/logs/gold_reports/{logical_date}_gold_report.json"
        )

        if report_file.exists():
            with open(report_file) as f:
                report = json.load(f)

            anomalies     = report.get("total_anomalies", 0)
            risk_counts   = report.get("risk_class_counts", {})
            critical_days = risk_counts.get("critical", 0)

            print(f"=== SEISMIC ALERT SUMMARY for {logical_date} ===")
            print(f"  Anomalies detected : {anomalies}")
            print(f"  Critical risk days : {critical_days}")
            print(f"  Risk breakdown     : {risk_counts}")

            if anomalies > 0 or critical_days > 0:
                print("  ⚠️  ACTION RECOMMENDED: Review seismic activity")
                # TODO: add Slack webhook call here
                # import requests
                # requests.post(SLACK_WEBHOOK, json={"text": f"Seismic alert: {anomalies} anomalies on {logical_date}"})
            else:
                print("  All clear — no anomalies or critical events")
        else:
            print(f"No gold report found for {logical_date} — skipping alert check")

        return "alert_logged"

    alert_check = BranchPythonOperator(
        task_id         = "alert_check",
        python_callable = check_for_alerts,
        provide_context = True,
    )

    alert_logged = EmptyOperator(task_id="alert_logged")

    # ─────────────────────────────────────────────────────────
    # TASK 7 — END MARKER
    # trigger_rule="none_failed_min_one_success" means this
    # runs as long as no upstream task failed — even if the
    # branch skipped some tasks.
    # ─────────────────────────────────────────────────────────
    end = EmptyOperator(
        task_id      = "end",
        trigger_rule = "none_failed_min_one_success",
    )

    # ─────────────────────────────────────────────────────────
    # TASK DEPENDENCIES — the execution order
    # >> means "must complete before"
    # ─────────────────────────────────────────────────────────
    start >> fetch_bronze >> transform_silver >> transform_gold
    transform_gold >> verify_freshness >> alert_check
    alert_check >> alert_logged >> end

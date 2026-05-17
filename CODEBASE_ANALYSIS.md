# Seismic Platform — Codebase Analysis

## Architecture Overview

A seismic data pipeline following the **Medallion Architecture** (Bronze → Silver → Gold)
using the USGS earthquake API, Apache Spark + Delta Lake, MinIO object storage, and
Apache Airflow for orchestration.

```
USGS API
   ↓ ingestion_2_0.py
MinIO: bronze/raw/...         (immutable JSON archive)
MinIO: bronze/delta/usgs_raw  (Delta Lake table)
   ↓ bronze_to_silver.py
MinIO: silver/earthquakes     (typed, cleaned, deduplicated, DQ-flagged)
   ↓ silver_to_gold.py
MinIO: gold/daily_metrics     (one row per day)
MinIO: gold/risk_scores       (rolling risk score per day)
MinIO: gold/anomalies         (z-score + magnitude spike detection)
   ↑
All of the above scheduled + monitored by Airflow (seismic_daily.py)
```

---

## Script Breakdown

---

### ingestion.py — Bronze Ingestion v1 (local, deprecated)

The original local-only version. No MinIO, no CLI args. Kept for reference.

**Steps:**
1. **Config** — hardcodes date range `2024-01-01 → 2024-01-07`; writes bronze to `data/bronze/usgs_raw` on local disk.
2. **`get_spark_session()`** — local Spark session (2GB RAM, 2 cores) with Delta Lake support.
3. **`fetch_with_retry(url)`** — calls USGS `/fdsnws/event/1/query` with exponential backoff retries (3 attempts: 2s → 4s → 8s) on HTTP 429/500/502/503/504.
4. **`log_schema(df)`** — saves DataFrame schema to `logs/schema_history/YYYY-MM-DD_schema.json` for drift tracking.
5. **`main()`**:
   - Fetches GeoJSON earthquake features from USGS
   - Parallelizes raw JSON strings into a Spark RDD → reads into a DataFrame
   - Adds `ingestion_date` and `ingestion_timestamp` metadata columns
   - Appends to a local Delta table

> Note: Has dead code at the bottom (raw Python lines outside any function) — manual verification snippets left in.

---

### ingestion_2_0.py — Bronze Ingestion v2 (MinIO, production)

The current production version. Adds MinIO storage, proper date windowing, and CLI args.

**Steps:**
1. **Config** — points at MinIO (`localhost:9000`, bucket `seismic-bucket`). Both raw JSON archive and Delta table live in MinIO.
2. **`get_spark_session()`** — same as v1 but adds S3A (Hadoop AWS connector) config to talk to MinIO; loads JAR files from `~/projects/seismic-platform/jars/`.
3. **`fetch_with_retry(url)`** — identical retry logic to v1.
4. **`upload_to_minio(data, bucket, key)`** — uses `boto3` to upload the raw API response JSON to MinIO at a Hive-style partitioned path: `bronze/raw/year=2024/month=01/day=01/data.json`. Creates bucket if missing. This is the **immutable raw archive**.
5. **`main(start_date, end_date, min_mag)`**:
   - Resolves dates (defaults to today → today+1 if not provided — avoids zero-length USGS query window)
   - Fetches from USGS API
   - Uploads raw JSON to MinIO
   - Reads the JSON **back from MinIO** via Spark (so Spark ingests from S3, not memory)
   - Explodes the GeoJSON `features` array and flattens nested fields: `event_id`, `magnitude`, `event_time_ms`, `location`, `latitude`, `longitude`, `depth_km`
   - Appends to Delta table at `s3a://seismic-bucket/bronze/delta/usgs_raw`
6. **CLI** — accepts `--start-date`, `--end-date`, `--min-mag`; used by the Airflow DAG.

---

### bronze_to_silver.py — Bronze → Silver Transformation

Cleans and validates raw Bronze data into a trusted Silver layer.

**Steps:**
1. **`read_bronze(spark)`** — reads the full Bronze Delta table from MinIO.
2. **`enforce_types(df)`** — casts all columns to correct types (`magnitude` → Double, `event_time_ms` → Long, lat/lon → Double, etc.). Bronze values are JSON-inferred and can be wrong.
3. **`normalize_timestamps(df)`** — USGS time is Unix **milliseconds**. Divides by 1000 → converts to UTC timestamp (`event_time_utc`) → extracts `event_date` date column.
4. **`run_quality_checks(df)`** — two-phase DQ:
   - **Hard drops**: nulls in `event_id`/`magnitude`/`lat`/`lon`, NaN values after cast, or out-of-range values (mag outside `[-1, 10]`, lat outside `[-90, 90]`, lon outside `[-180, 180]`)
   - **Soft flags**: keeps rows but sets `quality_flags` = `"unknown_type"` / `"missing_depth"` / `"major_event"` for borderline cases
   - Returns a `dq_report` dict with pass-rate stats
5. **`deduplicate(df)`** — window function partitioned by `event_id`, ordered by `ingestion_timestamp DESC`; keeps only the latest ingest of each earthquake (handles backfill overlaps cleanly).
6. **`add_silver_metadata(df)`** — adds `silver_processed_at` and `pipeline_version = "silver_v1.0"`.
7. **`merge_to_silver(spark, df)`** — writes using Delta **MERGE (upsert)**: existing `event_id` → UPDATE, new → INSERT. Fully idempotent. First run creates table partitioned by `event_date`.
8. **`save_dq_report(dq_report)`** — saves quality report to `logs/dq_reports/YYYY-MM-DD_silver_dq.json`.
9. **`verify_silver(spark)`** — prints row count, magnitude stats (min/max/avg), sample rows, and magnitude distribution to console.

---

### silver_to_gold.py — Silver → Gold Aggregation

Produces three analytical Gold tables from Silver. All three are fully recomputed and overwritten on every run (rolling windows require full history; partial updates would produce wrong averages).

**`build_daily_metrics(df)`**
Groups Silver by `event_date` — one summary row per day:
- `total_events`, `avg/max/min/median/stddev magnitude`
- `avg_depth_km`, `major_event_count` (mag ≥ 7), `unique_locations`, `has_major_event`

**`build_risk_scores(df_daily)`**
7-day rolling window over daily metrics → risk score per day (0–100):
- `risk_class` = low / moderate / high / critical (thresholds: 3.0 / 5.0 / 7.0)
- `magnitude_score` = 1–4 mapped from risk class
- `rolling_avg_bonus` = extra points when 7-day avg magnitude > 3.0
- `is_surge_day` = True when today's event count > 1.5× 7-day rolling average
- `risk_score` = `(magnitude_score × 25) + rolling_avg_bonus [+ 10 if surge]`, capped at 100

**`build_anomalies(df_daily)`**
Z-score anomaly detection on daily event counts:
- Computes global mean and stddev across all days via `crossJoin`
- Count anomaly: `z_score > 2.0` (top ~2.3% of days)
- Magnitude spike: `today max > prev_7d_max + 1.5`
- `anomaly_type` = `"count"` | `"magnitude"` | `"both"` | null

**`save_gold_report()`** — writes `logs/gold_reports/YYYY-MM-DD_gold_report.json` with avg events, avg/max magnitude, risk class breakdown, and anomaly count.

---

### seismic_daily.py — Airflow DAG (Orchestration)

Ties the full pipeline into a scheduled workflow. Runs daily at **02:00 UTC**.

**7 tasks in order:**

| Task | Type | What it does |
|---|---|---|
| `start` | EmptyOperator | Visual anchor |
| `fetch_bronze` | BashOperator | Runs `ingestion_2_0.py --start-date {{ ds }} --end-date {{ next_ds }} --min-mag 2.0` |
| `transform_silver` | BashOperator | Runs `bronze_to_silver.py` |
| `transform_gold` | BashOperator | Runs `silver_to_gold.py` |
| `verify_freshness` | PythonOperator | Reads Gold `daily_metrics`, asserts a row exists for the run date — catches silent "0 rows fetched" failures |
| `alert_check` | BranchPythonOperator | Reads Gold report JSON, logs anomaly/critical counts; has TODO stub for Slack webhook |
| `end` | EmptyOperator | Runs even if a branch skipped tasks (`none_failed_min_one_success`) |

**Key DAG settings:**
- `schedule_interval = "0 2 * * *"` — 02:00 UTC daily
- `catchup = True` — automatic backfill for missed runs
- `max_active_runs = 1` — never two dates in parallel
- `retries = 3` with exponential backoff (5 → 10 → 20 min) per task
- `{{ ds }}` / `{{ next_ds }}` — Airflow injects logical run date automatically (not today's date)

---

## Key Design Decisions

| Decision | Why |
|---|---|
| MinIO for storage | S3-compatible local object storage; same API as AWS S3 for easy cloud migration |
| Delta Lake format | ACID transactions, schema enforcement, time travel, MERGE upserts |
| Bronze append, Silver MERGE, Gold overwrite | Bronze is immutable raw; Silver is idempotent upsert; Gold is fully recomputed |
| Medallion Architecture | Separates raw ingestion, cleaning, and analytics — each layer independently queryable |
| Exponential backoff on API calls | USGS API can be slow or rate-limit; retries prevent pipeline failures from transient errors |
| Dedup by latest `ingestion_timestamp` | Backfill overlaps won't corrupt Silver with stale duplicates |
| Z-score anomaly detection | Statistically sound way to flag unusual seismic activity days without manual thresholds |

# 🌍 Seismic Risk Intelligence Platform

A production-grade, cloud-native data pipeline that ingests real-time earthquake data from the USGS API, processes it through a Medallion Architecture (Bronze → Silver → Gold), and serves business-ready risk scores via an interactive dashboard.

Built entirely locally on macOS for $0 cost — demonstrating the same patterns used in production AWS/GCP data lakehouses.

---

## 🏗️ Architecture
[USGS Earthquake API]
↓ fetch + retry + exponential backoff
[MinIO: Raw JSON Archive]  ← s3://seismic-bucket/bronze/raw/
↓ PySpark + S3A connector
[Delta Lake Bronze]        ← ACID transactions, schema logging
↓ dedupe + type enforcement + DQ checks
[Delta Lake Silver]        ← Delta MERGE upserts, quality flags
↓ aggregations + risk scoring + anomaly detection
[Delta Lake Gold]          ← daily metrics, risk scores, Z-score anomalies
↓ Spark JDBC
[PostgreSQL]               ← dbt models, tests, documentation
↓ Metabase
[Dashboard]                ← Risk heatmap, anomaly tracker, pipeline health
↑ orchestrated by
[Apache Airflow]           ← daily DAG, retries, backfill, freshness checks
---

## 💻 Tech Stack

| Layer | Tool | Purpose |
|---|---|---|
| Ingestion | Python + requests | USGS API fetch with exponential backoff |
| Object Storage | MinIO (S3-compatible) | Raw JSON archive + Delta Lake storage |
| Processing | PySpark 3.5 | Distributed transformations |
| Table Format | Delta Lake 3.2 | ACID transactions, time travel, schema evolution |
| Orchestration | Apache Airflow 2.7 | DAG scheduling, retries, backfill |
| Transformation | dbt Core 1.7 | SQL models, tests, documentation |
| Warehouse | PostgreSQL 15 | dbt target, Metabase source |
| Dashboard | Metabase | Risk heatmap, anomaly tracker |
| Containerization | Docker Compose | Full local environment |

---

## 🥇 Medallion Architecture

### Bronze Layer
- Fetches GeoJSON from USGS earthquake API with retry logic (3 attempts, exponential backoff)
- Uploads raw JSON to MinIO as immutable archive partitioned by year/month/day
- Writes structured Delta table with ingestion_timestamp and schema drift logging
- Idempotent: safe to rerun — append mode with downstream deduplication

### Silver Layer
- Type enforcement: explicit casting prevents silent aggregation errors
- Timestamp normalization: USGS epoch milliseconds → UTC timestamp
- Data quality hard checks: drops rows with null event_id, invalid coordinates, out-of-range magnitude
- Data quality soft flags: tags unusual event types without dropping rows
- Deduplication: window function row_number() over event_id — latest ingest wins
- Delta MERGE upsert: fully idempotent, safe for backfills

### Gold Layer
- Daily metrics: total events, avg/max/min/median magnitude, depth stats
- Risk scores: rolling 7-day average magnitude + activity surge detection → composite 0-100 score
- Anomaly detection: Z-score based flagging (threshold 2.0 std devs) + magnitude spike detection
- Overwrite mode: Gold fully recomputed each run — rolling windows require full history

---

## 🚀 Quick Start

### Prerequisites
- Docker Desktop
- Python 3.9+
- Java 11+

### Setup

```bash
git clone https://github.com/bablu04/seismic-risk-platform.git
cd seismic-risk-platform

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

mkdir -p jars && cd jars
curl -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
curl -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
curl -O https://repo1.maven.org/maven2/org/postgresql/postgresql/42.6.0/postgresql-42.6.0.jar
cd ..

docker compose up -d
docker compose up airflow-init
docker compose up -d airflow-scheduler airflow-webserver
```

### Run the Pipeline

```bash
python ingestion/fetch_usgs.py --start-date 2024-04-01 --end-date 2024-04-07 --min-mag 2.0
python transformations/bronze_to_silver.py
python transformations/silver_to_gold.py
python transformations/spark_to_postgres.py

cd dbt_project
dbt deps && dbt run && dbt test
dbt docs generate && dbt docs serve --port 8081
```

### Airflow Backfill

```bash
docker exec airflow-scheduler airflow dags backfill \
  --start-date 2024-04-01 \
  --end-date 2024-04-07 \
  --reset-dagruns --yes seismic_daily
```

---

## 📊 Dashboard

Open http://localhost:3000 after starting services.

| Tab | Description |
|---|---|
| Daily Event Trend | Earthquake count per day with 7-day rolling average |
| Risk Score Timeline | Composite risk score 0-100 with surge day flags |
| Risk Class Distribution | Breakdown of days by low/moderate/high/critical |
| Anomaly Tracker | Days flagged by Z-score or magnitude spike detection |

---

## 🔑 Key Engineering Decisions

| Decision | Alternative | Why |
|---|---|---|
| Delta MERGE for Silver | Simple append | Idempotent backfills without duplicates |
| row_number() for dedupe | dropDuplicates() | Latest ingest wins — deterministic |
| Gold overwrite mode | MERGE | Rolling windows need full history recompute |
| Separate Airflow Postgres | Shared DB | Clean separation of metadata and data |
| MinIO for raw archive | Skip raw layer | Replay capability if transformations break |

---

## 📁 Project Structure
---

## 💬 Resume Bullets

- Engineered end-to-end seismic risk pipeline ingesting USGS earthquake data via retry-enabled API calls, storing raw archives in MinIO (S3-compatible), transforming with PySpark + Delta Lake for ACID-compliant analytics.

- Implemented Medallion Architecture (Bronze/Silver/Gold) with schema evolution, Delta MERGE upserts, idempotent loads, and Z-score anomaly detection.

- Orchestrated daily pipeline with Apache Airflow including data freshness checks, exponential backoff retries, and backfill support across 90+ days of historical data.

- Built dbt models with automated not_null, unique, and accepted_values tests across 5 models with auto-generated documentation and lineage graphs.

- Designed low-memory Spark config (local[4], 4GB) for $0-cost local development on MacBook Air, enabling full lakehouse prototyping before cloud deployment.

---

## 🌐 Services

| Service | URL | Credentials |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO | http://localhost:9001 | admin / minioadmin |
| Metabase | http://localhost:3000 | your setup credentials |
| dbt docs | http://localhost:8081 | — |

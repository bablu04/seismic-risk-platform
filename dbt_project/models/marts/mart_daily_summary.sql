/*
  mart_daily_summary
  ------------------
  The primary mart powering the Metabase dashboard trend tab.

  Joins daily metrics + risk scores + anomaly flags into ONE
  wide table. Metabase reads a single table — no joins needed
  in the BI tool, which keeps dashboards fast.

  One row per day. Materialized as TABLE for fast Metabase queries.

  Columns are grouped into sections:
    1. Date dimensions
    2. Event counts
    3. Magnitude metrics
    4. Risk classification
    5. Anomaly flags
    6. 7-day rolling context
*/

with daily as (
    select * from {{ ref('stg_daily_metrics') }}
),

risk as (
    select * from {{ ref('stg_risk_scores') }}
),

anomaly as (
    select * from {{ ref('stg_anomalies') }}
),

joined as (

    select
        -- ── 1. Date dimensions ──────────────────────────────
        d.event_date,
        d.day_of_week,
        d.event_month,
        d.event_year,

        -- ── 2. Event counts ──────────────────────────────────
        d.total_events,
        d.major_event_count,
        d.unique_locations,
        d.has_major_event,

        -- ── 3. Magnitude metrics ─────────────────────────────
        d.avg_magnitude,
        d.max_magnitude,
        d.min_magnitude,
        d.median_magnitude,
        d.stddev_magnitude,
        d.magnitude_range,
        d.avg_depth_km,

        -- ── 4. Risk classification ───────────────────────────
        r.risk_class,
        r.risk_score,
        r.risk_rank,
        r.risk_color,
        r.is_surge_day,

        -- ── 5. Anomaly flags ─────────────────────────────────
        coalesce(a.anomaly_type,     'none')  as anomaly_type,
        coalesce(a.anomaly_label,    'Normal') as anomaly_label,
        coalesce(a.anomaly_severity, 0)        as anomaly_severity,
        coalesce(a.is_count_anomaly,     false) as is_count_anomaly,
        coalesce(a.is_magnitude_spike,   false) as is_magnitude_spike,
        coalesce(a.z_score,              0)     as z_score,

        -- ── 6. Rolling 7-day context ─────────────────────────
        r.rolling_7d_avg_magnitude,
        r.rolling_7d_avg_events,
        r.rolling_7d_max_magnitude,

        -- ── 7. Metadata ──────────────────────────────────────
        d.gold_processed_at

    from daily d
    left join risk    r on d.event_date = r.event_date
    left join anomaly a on d.event_date = a.event_date

)

select * from joined
order by event_date

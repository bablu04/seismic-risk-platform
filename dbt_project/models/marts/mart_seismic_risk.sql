/*
  mart_seismic_risk
  -----------------
  Risk-focused mart for the Metabase Risk Heatmap tab.

  Focuses on high-risk and critical days only.
  Adds week-over-week comparison columns so the dashboard
  can show "this week vs last week" risk trend.

  Insurance companies and emergency response agencies
  use this pattern for premium pricing and alert thresholds.
*/

with base as (
    select * from {{ ref('mart_daily_summary') }}
),

-- Self-join to get the same day last week for WoW comparison
wow as (

    select
        curr.event_date,
        curr.risk_class,
        curr.risk_score,
        curr.risk_rank,
        curr.risk_color,
        curr.total_events,
        curr.max_magnitude,
        curr.avg_magnitude,
        curr.rolling_7d_avg_magnitude,
        curr.is_surge_day,
        curr.has_major_event,
        curr.anomaly_type,
        curr.anomaly_label,
        curr.z_score,
        curr.avg_depth_km,
        curr.unique_locations,

        -- Week-over-week deltas
        curr.risk_score - coalesce(prev.risk_score, curr.risk_score)
                                            as risk_score_wow_delta,
        curr.total_events - coalesce(prev.total_events, curr.total_events)
                                            as events_wow_delta,
        curr.avg_magnitude - coalesce(prev.avg_magnitude, curr.avg_magnitude)
                                            as magnitude_wow_delta,

        -- Trend direction for dashboard arrows
        case
            when curr.risk_score > coalesce(prev.risk_score, curr.risk_score)
                then 'increasing'
            when curr.risk_score < coalesce(prev.risk_score, curr.risk_score)
                then 'decreasing'
            else 'stable'
        end                                 as risk_trend,

        curr.gold_processed_at

    from base curr
    left join base prev
        on prev.event_date = curr.event_date - interval '7 days'

)

select * from wow
order by event_date

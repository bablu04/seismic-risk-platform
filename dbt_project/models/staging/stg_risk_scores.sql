/*
  stg_risk_scores
  ---------------
  Staging model on top of gold_risk_scores.

  Adds a human-readable risk_level column and a risk_color
  for direct use in Metabase dashboard conditional formatting.
*/

with source as (

    select * from {{ source('seismic_raw', 'gold_risk_scores') }}

),

renamed as (

    select
        event_date::date                            as event_date,
        total_events::integer                       as total_events,
        avg_magnitude::numeric(5,2)                 as avg_magnitude,
        max_magnitude::numeric(5,2)                 as max_magnitude,

        -- rolling window metrics
        rolling_7d_avg_magnitude::numeric(5,2)      as rolling_7d_avg_magnitude,
        rolling_7d_avg_events::numeric(8,1)         as rolling_7d_avg_events,
        rolling_7d_max_magnitude::numeric(5,2)      as rolling_7d_max_magnitude,

        -- risk classification
        risk_class,
        risk_score::numeric(5,1)                    as risk_score,
        is_surge_day::boolean                       as is_surge_day,
        has_major_event::boolean                    as has_major_event,

        -- derived: numeric rank for sorting (critical=4 > low=1)
        case risk_class
            when 'critical' then 4
            when 'high'     then 3
            when 'moderate' then 2
            when 'low'      then 1
        end                                         as risk_rank,

        -- derived: hex color for Metabase conditional formatting
        case risk_class
            when 'critical' then '#E24B4A'
            when 'high'     then '#EF9F27'
            when 'moderate' then '#378ADD'
            when 'low'      then '#1D9E75'
        end                                         as risk_color,

        gold_processed_at

    from source

    where event_date::date <= current_date

)

select * from renamed

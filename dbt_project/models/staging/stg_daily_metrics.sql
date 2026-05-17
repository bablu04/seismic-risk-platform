/*
  stg_daily_metrics
  -----------------
  Staging model on top of gold_daily_metrics.

  Purpose of staging layer:
  - Rename columns to business-friendly names
  - Cast types explicitly so marts never deal with raw types
  - Add derived columns that are useful across multiple marts
  - Filter out any rows that should never reach the business layer

  Materialized as VIEW — no storage cost, always fresh.
  Metabase should never query staging directly — use marts instead.
*/

with source as (

    select * from {{ source('seismic_raw', 'gold_daily_metrics') }}

),

renamed as (

    select
        -- dimensions
        event_date::date                        as event_date,

        -- magnitude metrics
        total_events::integer                   as total_events,
        avg_magnitude::numeric(5,2)             as avg_magnitude,
        max_magnitude::numeric(5,2)             as max_magnitude,
        min_magnitude::numeric(5,2)             as min_magnitude,
        median_magnitude::numeric(5,2)          as median_magnitude,
        stddev_magnitude::numeric(6,3)          as stddev_magnitude,

        -- depth metrics
        avg_depth_km::numeric(8,2)              as avg_depth_km,

        -- event classification
        major_event_count::integer              as major_event_count,
        unique_locations::integer               as unique_locations,
        has_major_event::boolean                as has_major_event,

        -- derived: magnitude range for that day
        (max_magnitude - min_magnitude)::numeric(5,2)
                                                as magnitude_range,

        -- derived: day of week (useful for weekly patterns in dashboard)
        to_char(event_date::date, 'Day')        as day_of_week,
        extract(month from event_date::date)    as event_month,
        extract(year  from event_date::date)    as event_year,

        -- metadata
        gold_processed_at

    from source

    -- Filter out future dates (data quality guard)
    where event_date::date <= current_date

)

select * from renamed

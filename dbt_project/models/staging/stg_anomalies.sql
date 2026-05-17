/*
  stg_anomalies
  -------------
  Staging model on top of gold_anomalies.

  Adds anomaly_label for dashboard display and
  filters to only flagged days for the anomaly tracker tab.
*/

with source as (

    select * from {{ source('seismic_raw', 'gold_anomalies') }}

),

renamed as (

    select
        event_date::date                        as event_date,
        total_events::integer                   as total_events,
        max_magnitude::numeric(5,2)             as max_magnitude,

        -- statistics
        global_mean_events::numeric(8,2)        as global_mean_events,
        global_std_events::numeric(8,2)         as global_std_events,
        z_score::numeric(6,2)                   as z_score,

        -- flags
        is_count_anomaly::boolean               as is_count_anomaly,
        is_magnitude_spike::boolean             as is_magnitude_spike,
        anomaly_type,

        -- derived: human readable label for dashboard
        case anomaly_type
            when 'both'      then 'Count + Magnitude spike'
            when 'count'     then 'Unusual activity count'
            when 'magnitude' then 'Magnitude spike'
            else                  'Normal'
        end                                     as anomaly_label,

        -- derived: severity rank for sorting
        case anomaly_type
            when 'both'      then 3
            when 'magnitude' then 2
            when 'count'     then 1
            else                  0
        end                                     as anomaly_severity,

        gold_processed_at

    from source

    where event_date::date <= current_date

)

select * from renamed

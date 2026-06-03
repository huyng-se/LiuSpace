{{ config(materialized='table') }}

select
    device_id,
    event_date,
    max(created_ts) as created_ts,
    avg(battery_level) as f_device_battery_avg,
    min(battery_level) as f_device_battery_min,
    avg(signal_strength) as f_device_signal_avg,
    sum(case when has_missing_core_metric then 1 else 0 end)::double / nullif(count(*), 0) as f_device_missing_metric_rate,
    count(*) as f_device_reading_count
from {{ ref('fact_sensor_reading') }}
group by 1, 2

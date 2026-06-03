{{ config(materialized='table') }}

select
    s.event_id,
    s.sensor_reading_key,
    r.room_key,
    d.device_key,
    s.household_id,
    s.room_id,
    s.device_id,
    s.event_timestamp,
    s.created_ts,
    s.event_date,
    s.pm25,
    s.pm10,
    s.co2,
    s.voc,
    s.voc_index,
    s.co,
    s.no2,
    s.temperature,
    s.humidity,
    s.battery_level,
    s.signal_strength,
    s.is_late_arrival,
    s.has_missing_core_metric
from {{ ref('stg_sensor_readings_clean') }} s
left join {{ ref('dim_room') }} r on s.room_id = r.room_id and r.is_current
left join {{ ref('dim_device') }} d on s.device_id = d.device_id and d.is_current

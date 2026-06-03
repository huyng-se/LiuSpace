{{ config(materialized='table') }}

select
    room_id,
    time_bucket(interval '1 hour', event_timestamp) as event_timestamp,
    max(created_ts) as created_ts,
    avg(pm25) as f_room_pm25_avg_1h,
    max(pm25) as f_room_pm25_max_1h,
    avg(pm10) as f_room_pm10_avg_1h,
    avg(co2) as f_room_co2_avg_1h,
    avg(voc) as f_room_voc_avg_1h,
    sum(case when pm25 >= 35 then 1 else 0 end) as f_room_pm25_warning_count_1h,
    sum(case when pm25 >= 75 then 1 else 0 end) as f_room_pm25_critical_count_1h
from {{ ref('fact_sensor_reading') }}
group by 1, 2

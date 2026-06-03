{{ config(materialized='table') }}

with ranked as (
    select
        *,
        row_number() over (
            partition by event_id, event_timestamp_parsed
            order by created_ts_parsed desc
        ) as rn
    from {{ ref('raw_sensor_readings') }}
), cleaned as (
    select
        event_id,
        abs(hash(event_id || '|' || cast(event_timestamp_parsed as varchar))) as sensor_reading_key,
        event_type,
        event_timestamp_parsed as event_timestamp,
        created_ts_parsed as created_ts,
        household_id,
        room_id,
        device_id,
        firmware_version,
        try_cast(pm25 as double) as pm25,
        try_cast(pm10 as double) as pm10,
        try_cast(co2 as double) as co2,
        try_cast(voc as double) as voc,
        try_cast(voc_index as double) as voc_index,
        try_cast(co as double) as co,
        try_cast(no2 as double) as no2,
        try_cast(temperature as double) as temperature,
        try_cast(humidity as double) as humidity,
        try_cast(battery_level as double) as battery_level,
        try_cast(signal_strength as double) as signal_strength,
        source,
        cast(event_timestamp_parsed as date) as event_date,
        created_ts_parsed > event_timestamp_parsed as is_late_arrival,
        (pm25 is null or pm10 is null or co2 is null or voc is null) as has_missing_core_metric,
        (
            (pm25 is null or pm25 between 0 and 1000)
            and (pm10 is null or pm10 between 0 and 1500)
            and (co2 is null or co2 between 250 and 10000)
            and (voc is null or voc between 0 and 5000)
            and (humidity is null or humidity between 0 and 100)
        ) as is_valid_range
    from ranked
    where rn = 1
)
select *
from cleaned
where is_valid_range

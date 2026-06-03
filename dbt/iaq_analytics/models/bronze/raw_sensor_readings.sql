{{ config(materialized='view') }}

select
    *,
    cast(event_timestamp as timestamp) as event_timestamp_parsed,
    cast(created_ts as timestamp) as created_ts_parsed
from read_parquet('../../data/lakehouse/bronze/raw_sensor_readings/*.parquet', union_by_name=true)

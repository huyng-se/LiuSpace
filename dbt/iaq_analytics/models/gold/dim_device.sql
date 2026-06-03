{{ config(materialized='table') }}

select
    abs(hash(device_id)) as device_key,
    device_id,
    household_id,
    room_id,
    device_model,
    firmware_version,
    cast(installed_ts as timestamp) as installed_ts,
    is_active,
    cast(created_ts as timestamp) as valid_from_ts,
    cast(null as timestamp) as valid_to_ts,
    true as is_current
from {{ ref('raw_devices') }}

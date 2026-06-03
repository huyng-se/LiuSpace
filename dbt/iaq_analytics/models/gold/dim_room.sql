{{ config(materialized='table') }}

select
    abs(hash(r.room_id)) as room_key,
    r.room_id,
    r.household_id,
    h.city,
    h.district,
    h.home_type,
    h.has_sensitive_member,
    r.room_type,
    r.floor,
    r.area_m2,
    r.ventilation_type,
    cast(r.created_ts as timestamp) as valid_from_ts,
    cast(null as timestamp) as valid_to_ts,
    true as is_current
from {{ ref('raw_rooms') }} r
left join {{ ref('raw_households') }} h using (household_id)

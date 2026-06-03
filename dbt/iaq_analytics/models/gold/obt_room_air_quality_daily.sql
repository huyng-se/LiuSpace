{{ config(materialized='table') }}

select
    f.event_date,
    f.household_id,
    f.room_id,
    r.room_type,
    r.city,
    count(*) as reading_count,
    avg(f.pm25) as avg_pm25,
    max(f.pm25) as max_pm25,
    avg(f.pm10) as avg_pm10,
    avg(f.co2) as avg_co2,
    avg(f.voc) as avg_voc,
    sum(case when f.pm25 >= 35 then 1 else 0 end) as unsafe_reading_count_pm25,
    sum(case when f.pm25 >= 75 then 1 else 0 end) as critical_reading_count_pm25,
    1.0 - (sum(case when f.pm25 >= 35 then 1 else 0 end)::double / nullif(count(*), 0)) as good_air_ratio,
    case
      when max(f.pm25) >= 75 then 'pm25_critical'
      when avg(f.co2) >= 1200 then 'co2_ventilation'
      when avg(f.voc) >= 500 then 'voc_source'
      when avg(f.pm25) >= 35 then 'pm25_warning'
      else 'normal'
    end as dominant_issue
from {{ ref('fact_sensor_reading') }} f
left join {{ ref('dim_room') }} r on f.room_key = r.room_key
where f.event_date is not null
group by 1,2,3,4,5

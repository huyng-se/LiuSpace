{{ config(materialized='view') }}

select *
from read_parquet('../../data/offline/devices.parquet')

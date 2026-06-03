{{ config(materialized='view') }}

select *
from read_parquet('../../data/offline/households.parquet')

{{ config(
    materialized='incremental',
    unique_key=['DS','id']
) }}

select
    '{{ var("logical_date") }}' as DS,
    *,
    radius * radius as rectangle_area
from my_database.circle_data   -- tabel sumber
where execution_date <= '{{ var("logical_date") }}'

{% if is_incremental() %}
  -- hanya ambil data yang belum ada di target
  and not exists (
    select 1 from {{ this }}
    where DS = '{{ var("logical_date") }}'
      and {{ this }}.id = circle_data.id
  )
{% endif %}

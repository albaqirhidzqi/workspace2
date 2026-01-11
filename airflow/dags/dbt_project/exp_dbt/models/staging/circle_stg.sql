{{ config(materialized='table') }}

SELECT
    *,
    radius * radius as rectangle_area
FROM my_database.circle_data
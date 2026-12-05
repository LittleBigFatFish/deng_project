-- BigQuery version of sql/mart/04_dim_date.sql.
-- Calendar for the period covered by the logs.
-- Grain: one row per day.
CREATE OR REPLACE TABLE mart.dim_date AS
WITH bounds AS (
    SELECT DATE_TRUNC(MIN(flight_date), YEAR) AS first_day, MAX(flight_date) AS last_day
    FROM staging.flight_passengers
)
SELECT
    d                                   AS date_key,
    EXTRACT(YEAR    FROM d)             AS year,
    EXTRACT(QUARTER FROM d)             AS quarter,
    EXTRACT(MONTH   FROM d)             AS month,
    FORMAT_DATE('%Y-%m', d)             AS year_month,
    CAST(FORMAT_DATE('%u', d) AS INT64) AS iso_day_of_week  -- 1 = Monday, like Postgres ISODOW
FROM bounds, UNNEST(GENERATE_DATE_ARRAY(first_day, last_day)) AS d;

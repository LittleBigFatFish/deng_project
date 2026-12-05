-- BigQuery version of sql/mart/03_dim_passenger.sql.
-- Passenger names exactly as recorded. There is no reliable person id in the source,
-- so one name string = one passenger; we do NOT try to merge spellings or identify
-- unnamed people (ethics + data quality, see README).
-- Grain: one row per distinct name string; key 0 = name missing / illegible.
CREATE OR REPLACE TABLE mart.dim_passenger AS
SELECT
    ROW_NUMBER() OVER (ORDER BY passenger_name) AS passenger_key,
    passenger_name,
    LOGICAL_OR(is_known)                        AS is_known
FROM staging.flight_passengers
WHERE passenger_name IS NOT NULL
GROUP BY passenger_name
UNION ALL
SELECT 0, '(unknown)', FALSE;

-- BigQuery version of sql/mart/05_fact_passenger_leg.sql.
-- Central fact table of the star schema.
-- Grain: one row = one passenger entry on one flight leg (one source record).
-- Count DISTINCT leg_key for "number of flights", COUNT(*) for "passenger entries".
--
-- Partitioning / clustering (replaces the Postgres indexes, see README):
--   * PARTITION BY year: analyses filter by period; yearly because daily partitions
--     would give ~7,000 almost empty partitions for 5,000 rows.
--   * CLUSTER BY route + passenger: the typical filters/joins of the use case.
-- No PRIMARY KEY in BigQuery: uniqueness of record_id is enforced by a DQ check.
CREATE OR REPLACE TABLE mart.fact_passenger_leg
PARTITION BY DATE_TRUNC(date_key, YEAR)
CLUSTER BY dep_airport_key, arr_airport_key, passenger_key
AS
SELECT
    f.record_id,
    f.leg_key,
    f.flight_date                           AS date_key,
    ac.aircraft_key,
    f.dep_airport_ident                     AS dep_airport_key,
    f.arr_airport_ident                     AS arr_airport_key,
    COALESCE(p.passenger_key, 0)            AS passenger_key,
    f.flight_no,
    f.passenger_slot,
    f.data_source,
    -- great-circle distance; NULL when an airport could not be resolved
    -- (BigQuery has no RADIANS(): degrees * pi / 180, with pi = ACOS(-1))
    ROUND(CAST(2 * 6371 * ASIN(SQRT(
        POWER(SIN((arr.latitude - dep.latitude) * ACOS(-1) / 180 / 2), 2) +
        COS(dep.latitude * ACOS(-1) / 180) * COS(arr.latitude * ACOS(-1) / 180) *
        POWER(SIN((arr.longitude - dep.longitude) * ACOS(-1) / 180 / 2), 2)
    )) AS NUMERIC), 1)                      AS distance_km
FROM staging.flight_passengers f
JOIN mart.dim_aircraft ac
  ON ac.aircraft_tail = f.aircraft_tail AND ac.aircraft_model = f.aircraft_model
LEFT JOIN mart.dim_passenger p ON p.passenger_name = f.passenger_name
LEFT JOIN mart.dim_airport dep ON dep.airport_key = f.dep_airport_ident
LEFT JOIN mart.dim_airport arr ON arr.airport_key = f.arr_airport_ident;

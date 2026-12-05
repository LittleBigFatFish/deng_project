-- BigQuery version of sql/staging/02_airports.sql.
-- Typed, trimmed airport reference data.
-- Grain: one row per airport in OurAirports (uniqueness of airport_ident: DQ check).
CREATE OR REPLACE TABLE staging.airports AS
SELECT
    ident                                AS airport_ident,
    name                                 AS airport_name,
    `type`                               AS airport_type,
    NULLIF(municipality, '')             AS municipality,
    iso_country                          AS country_code,
    CAST(latitude_deg AS FLOAT64)        AS latitude,
    CAST(longitude_deg AS FLOAT64)       AS longitude,
    NULLIF(UPPER(iata_code), '')         AS iata_code,
    NULLIF(UPPER(icao_code), '')         AS icao_code,
    NULLIF(UPPER(gps_code), '')          AS gps_code,
    NULLIF(UPPER(local_code), '')        AS local_code
FROM raw.airports;

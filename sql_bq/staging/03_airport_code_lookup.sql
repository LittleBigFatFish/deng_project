-- BigQuery version of sql/staging/03_airport_code_lookup.sql.
-- Resolve every code that can appear in the logs (IATA, ICAO, FAA local code, ...)
-- to exactly one airport. The logs mix IATA ("TEB") and ICAO ("TIST") codes, so we
-- index each airport under all of its codes and pick the best match per code.
-- Postgres DISTINCT ON -> QUALIFY ROW_NUMBER() = 1; the DELETE + INSERT of the aliases
-- becomes a filter + UNION ALL, so the table is built in one atomic statement.
-- Grain: one row per code.
CREATE OR REPLACE TABLE staging.airport_code_lookup AS
WITH candidates AS (
    SELECT iata_code AS code, airport_ident, airport_type, 1 AS priority FROM staging.airports WHERE iata_code IS NOT NULL
    UNION ALL
    SELECT icao_code,         airport_ident, airport_type, 2 FROM staging.airports WHERE icao_code IS NOT NULL
    UNION ALL
    SELECT airport_ident,     airport_ident, airport_type, 3 FROM staging.airports
    UNION ALL
    SELECT gps_code,          airport_ident, airport_type, 4 FROM staging.airports WHERE gps_code IS NOT NULL
    UNION ALL
    -- US FAA codes such as "X21" or "27K" (small airfields without IATA code)
    SELECT local_code,        airport_ident, airport_type, 5 FROM staging.airports WHERE local_code IS NOT NULL AND country_code = 'US'
),
reference AS (
    SELECT code, airport_ident, 'reference' AS match_type
    FROM candidates
    -- manual aliases win over the automatic lookup
    WHERE code NOT IN (SELECT code_in_logs FROM staging.airport_code_alias)
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY code
        ORDER BY priority, (airport_type = 'closed') NULLS LAST, airport_ident
    ) = 1
)
SELECT code, airport_ident, match_type FROM reference
UNION ALL
SELECT code_in_logs, airport_ident, 'alias' FROM staging.airport_code_alias;

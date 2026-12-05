-- BigQuery version of sql/staging/01_airport_code_alias.sql (same content).
-- Manual alias map for airport codes in the flight logs that do not match the
-- current OurAirports reference data. Found during profiling (see README).
-- Grain: one row per code as written in the logs.
CREATE OR REPLACE TABLE staging.airport_code_alias AS
SELECT * FROM UNNEST([
    STRUCT('PBI' AS code_in_logs, 'KPBI' AS airport_ident, 'Palm Beach Intl. was re-coded PBI -> DJT in the reference data' AS reason),
    ('PBI-OFF',  'KPBI', 'PBI with a free-text suffix'),
    ('TIST-LSJ', 'TIST', 'St. Thomas (TIST) with a free-text suffix'),
    ('FAJS',     'FAOR', 'Old ICAO code of Johannesburg O.R. Tambo'),
    ('WRRR',     'WADD', 'Old ICAO code of Denpasar / Bali'),
    ('TPQF',     'TQPF', 'Typo of Anguilla TQPF (letters swapped)'),
    ('GVAL',     'LSGG', 'Not a valid code; log text says Geneva, Switzerland'),
    ('MPPV',     'TBPB', 'Not a valid code; log text says Seawell (old name of Barbados airport)')
]);

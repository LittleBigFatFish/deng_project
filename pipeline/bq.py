"""Cloud step 3: load a validated file from GCS into the BigQuery raw dataset.

Same rules as the Postgres raw load (pipeline/load_raw.py):
  * full load, all columns STRING - typing and cleaning happen in staging
  * skipped if the file's SHA-256 equals the last successful load AND the table exists
  * every load or skip is recorded in raw.load_log

Why it is safe to rerun / fail half-way (BigQuery has no multi-statement transaction
across a load job and a query like Postgres has):
  1. the file is loaded into a scratch table raw._tmp_<source> (WRITE_TRUNCATE)
  2. ONE statement `CREATE OR REPLACE TABLE raw.<source> AS SELECT ...` swaps in the new
     data. That statement is atomic: readers see the old table or the new one, never
     a half-loaded one. If step 1 fails, the real table is untouched.
  3. the load_log row is written last. If that fails, the next run simply loads the
     same file again - the result is identical.
"""
import logging
import os

from pipeline.config import SOURCES, SQL_BQ_DIR

log = logging.getLogger(__name__)

LOAD_LOG_DDL = """
CREATE TABLE IF NOT EXISTS raw.load_log (
    source     STRING    NOT NULL,
    run_id     STRING    NOT NULL,
    file_uri   STRING    NOT NULL,
    sha256     STRING    NOT NULL,
    row_count  INT64,
    status     STRING    NOT NULL,  -- loaded | skipped_unchanged
    loaded_at  TIMESTAMP NOT NULL
)
"""


CHECKS = [
    ("raw.flights row count is plausible",
     "SELECT COUNT(*) FROM raw.flights", 4_500, 6_000),
    ("every raw flight record reached the fact table",
     "SELECT (SELECT COUNT(*) FROM raw.flights) - (SELECT COUNT(*) FROM mart.fact_passenger_leg)", 0, 0),
    ("no duplicate record ids in the fact table",
     "SELECT COUNT(*) - COUNT(DISTINCT record_id) FROM mart.fact_passenger_leg", 0, 0),
    ("no fact rows without a flight date",
     "SELECT COUNT(*) FROM mart.fact_passenger_leg WHERE date_key IS NULL", 0, 0),
    ("flight dates within the documented period 1990-2020",
     """SELECT COUNT(*) FROM mart.fact_passenger_leg
        WHERE date_key NOT BETWEEN DATE '1990-01-01' AND DATE '2020-12-31'""", 0, 0),
    ("airport resolution rate >= 99 % of code references",
     """SELECT ROUND(
            SAFE_DIVIDE(100.0 * (COUNT(dep_airport_key) + COUNT(arr_airport_key)), 2 * COUNT(*)), 2)
        FROM mart.fact_passenger_leg""", 99, 100),
    ("every resolved airport exists in dim_airport",
     """SELECT COUNT(*) FROM mart.fact_passenger_leg f
        WHERE (f.dep_airport_key IS NOT NULL AND f.dep_airport_key NOT IN (SELECT airport_key FROM mart.dim_airport))
           OR (f.arr_airport_key IS NOT NULL AND f.arr_airport_key NOT IN (SELECT airport_key FROM mart.dim_airport))""", 0, 0),
    ("every fact row has an aircraft",
     "SELECT COUNT(*) FROM mart.fact_passenger_leg WHERE aircraft_key IS NULL", 0, 0),
    ("route aggregate adds up to the fact table",
     "SELECT (SELECT SUM(passenger_entries) FROM mart.agg_route_month) - (SELECT COUNT(*) FROM mart.fact_passenger_leg)", 0, 0),
    ("no duplicate record ids in staging.flight_passengers",
     "SELECT COUNT(*) - COUNT(DISTINCT record_id) FROM staging.flight_passengers", 0, 0),
    ("no fact rows without a leg key",
     "SELECT COUNT(*) FROM mart.fact_passenger_leg WHERE leg_key IS NULL", 0, 0),
]


def get_client():
    from google.cloud import bigquery

    project = os.environ.get("GCP_PROJECT_ID")
    if not project:
        raise RuntimeError("GCP_PROJECT_ID is not set (see .env.example)")
    # Unqualified names like raw.flights resolve to this project, so the SQL never
    # contains a project id and works in any reviewer's project.
    return bigquery.Client(project=project, location=os.environ.get("BQ_LOCATION", "europe-west6"))


def run_query(client, sql: str, params: dict | None = None):
    from google.cloud import bigquery

    query_params = [bigquery.ScalarQueryParameter(k, "STRING", v) for k, v in (params or {}).items()]
    return client.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=query_params)).result()


def table_exists(client, table: str) -> bool:
    from google.api_core.exceptions import NotFound

    try:
        client.get_table(table)
        return True
    except NotFound:
        return False


def last_loaded_sha(client, source: str) -> str | None:
    rows = list(run_query(
        client,
        "SELECT sha256 FROM raw.load_log WHERE source = @source AND status = 'loaded' "
        "ORDER BY loaded_at DESC LIMIT 1",
        {"source": source},
    ))
    return rows[0].sha256 if rows else None


def write_log(client, source: str, run_id: str, uri: str, sha256: str, status: str, rows: int | None) -> None:
    run_query(
        client,
        "INSERT INTO raw.load_log (source, run_id, file_uri, sha256, row_count, status, loaded_at) "
        "VALUES (@source, @run_id, @uri, @sha256, SAFE_CAST(@rows AS INT64), @status, CURRENT_TIMESTAMP())",
        {"source": source, "run_id": run_id, "uri": uri, "sha256": sha256,
         "rows": None if rows is None else str(rows), "status": status},
    )


def load_job_config(source: str, columns: list[str]):
    from google.cloud import bigquery

    cfg = bigquery.LoadJobConfig(
        schema=[bigquery.SchemaField(c, "STRING") for c in columns],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    if SOURCES[source]["format"] == "json_table":  # converted to NDJSON in pipeline/gcs.py
        cfg.source_format = bigquery.SourceFormat.NEWLINE_DELIMITED_JSON
    else:
        cfg.source_format = bigquery.SourceFormat.CSV
        cfg.skip_leading_rows = 1
        cfg.allow_quoted_newlines = True
    return cfg


def load_raw(source: str, load_uri: str, columns: list[str], sha256: str, run_id: str) -> dict:
    table = SOURCES[source]["raw_table"]
    scratch = f"raw._tmp_{source}"
    client = get_client()
    run_query(client, LOAD_LOG_DDL)

    if last_loaded_sha(client, source) == sha256 and table_exists(client, table):
        write_log(client, source, run_id, load_uri, sha256, "skipped_unchanged", None)
        log.info("%s unchanged (sha256 %s) - skipping reload", source, sha256[:12])
        return {"source": source, "status": "skipped_unchanged"}

    client.load_table_from_uri(load_uri, scratch, job_config=load_job_config(source, columns)).result()
    run_query(
        client,
        f"CREATE OR REPLACE TABLE {table} AS "
        f"SELECT *, @run_id AS _run_id, CURRENT_TIMESTAMP() AS _loaded_at FROM {scratch}",
        {"run_id": run_id},
    )
    client.delete_table(scratch, not_found_ok=True)
    rows = client.get_table(table).num_rows

    write_log(client, source, run_id, load_uri, sha256, "loaded", rows)
    log.info("Loaded %d rows into %s", rows, table)
    return {"source": source, "status": "loaded", "rows": rows}


def run_layer(layer: str) -> list[str]:
    """Cloud step 4: build a warehouse layer by running its SQL files in name order.

    Unlike Postgres there is no transaction around the whole layer. Every file is one
    CREATE OR REPLACE TABLE statement, which is atomic per table, and every table is
    rebuilt from scratch - so a failed run leaves complete (old or new) tables, and
    rerunning the layer is always safe.
    """
    files = sorted((SQL_BQ_DIR / layer).glob("*.sql"))
    if not files:
        raise FileNotFoundError(f"no SQL files in {SQL_BQ_DIR / layer}")
    client = get_client()
    for f in files:
        log.info("Running %s", f.name)
        client.query(f.read_text(encoding="utf-8")).result()
    return [f.name for f in files]


def run_checks() -> list[dict]:
    """Run read-only warehouse checks and report all failed thresholds."""
    client = get_client()
    results, failed = [], []
    for name, sql, lo, hi in CHECKS:
        value = next(iter(run_query(client, sql)))[0]
        ok = value is not None and lo <= value <= hi
        results.append({"check": name, "value": float(value) if value is not None else None, "ok": ok})
        log.info("%s %-55s value=%s (allowed %s..%s)", "PASS" if ok else "FAIL", name, value, lo, hi)
        if not ok:
            failed.append(name)
    if failed:
        raise ValueError(f"{len(failed)} data-quality check(s) failed: {failed}")
    return results

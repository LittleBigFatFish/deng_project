# What's new since the midterm (v0.2 → v1.0)

Defence cheat sheet. Assessed state: tag `v1.0-final` (`e9284431`).

## In one sentence
At the midterm everything ran locally (Docker volume + PostgreSQL). Now the same pipeline runs
in Google Cloud: files go to a **GCS bucket**, tables are built in **BigQuery**, the infrastructure
comes from **Terraform**, and a new Airflow DAG `flights_pipeline_gcp` runs it weekly.
The local PostgreSQL DAG still exists for development.

## Overview

| Area | Midterm (v0.2) | Final (v1.0) |
|---|---|---|
| Infrastructure | `initdb/01_init.sh` creates Postgres schemas | **Terraform**: bucket, 3 datasets, service account, IAM, APIs |
| Data lake / landing | Docker volume | **GCS bucket** `landing/<source>/<date>/` |
| Warehouse | PostgreSQL | **BigQuery** datasets `raw`, `staging`, `mart` |
| Download | to a local `.part` file | **into memory → directly to GCS** (no local file) |
| Flights format | JSON loaded with Postgres `COPY` | converted to **NDJSON** in `raw/flights/<date>/` |
| Raw load safety | one Postgres transaction | scratch table → **atomic `CREATE OR REPLACE`** → `load_log` last |
| Access | DB user/password | **service account** `deng-pipeline`, key in gitignored `secrets/` |
| Physical design | none | fact **partitioned by year**, **clustered** by route + passenger |
| Quality checks | 9 | **11** |
| Tests | none | **9 unit tests** (`tests/`) |
| DAG | `flights_pipeline` | + `flights_pipeline_gcp` (weekly, retries, `max_active_runs=1`) |

## 1. Terraform (`terraform/`)
- `versions.tf`: Terraform ≥ 1.5, Google provider. `variables.tf`: project, region (`europe-west6`), bucket.
  `outputs.tf`: bucket, datasets, SA email, key command. `main.tf`: the resources.
- Creates: 3 APIs, the bucket (never public, uniform access), datasets `raw`/`staging`/`mart`,
  service account, permissions.
- **Least privilege:** `storage.objectAdmin` on *our* bucket only, `bigquery.dataEditor` on *our*
  3 datasets only, `bigquery.jobUser` on the project (run jobs, no data access by itself).
- **Key not in Terraform:** the state file stores everything in plain text → key made with `gcloud`.
- `terraform destroy` removes everything (`force_destroy`, `delete_contents_on_destroy`).

## 2. Ingestion (`pipeline/gcs.py`)
- Downloads each source **into memory**, computes SHA-256, uploads to
  `landing/<source>/<date>/` = exact original (traceability, re-loadable).
- Flights `{"headers","rows"}` JSON → **NDJSON** under `raw/flights/<date>/`, because BigQuery
  can't load that shape. Empty values → `null` (same as Postgres).
- Airports CSV loads directly from `landing/`.
- **Validation** (`validate.py`, shared with local DAG): required columns + row-count range,
  before anything is loaded.

## 3. Raw load (`pipeline/bq.py`)
- BigQuery load jobs can't be in a transaction, so: load into scratch table `raw._tmp_<source>` →
  `CREATE OR REPLACE TABLE raw.<source> AS SELECT *, run_id, loaded_at` (atomic swap) →
  write `raw.load_log` row **last**. Failure = old table untouched.
- **Skip** if SHA-256 equals last `loaded` entry **and** the table exists → `skipped_unchanged`.

## 4. Transformations: SQL → cloud (`sql_bq/`)
**The SQL logic barely changed. The hard part was making BigQuery produce exactly the same results.**
Cleaning, airport resolution and star schema are the same. The work was in three places:

**a) Translating the dialect (most files, but easy).** All 10 files in `sql/` translated 1:1:

| PostgreSQL | BigQuery |
|---|---|
| `DROP TABLE` + `CREATE TABLE` | `CREATE OR REPLACE TABLE` |
| `DISTINCT ON (...)` | `QUALIFY ROW_NUMBER() OVER (...) = 1` |
| `generate_series(dates)` | `UNNEST(GENERATE_DATE_ARRAY(...))` |
| `EXTRACT(ISODOW ...)` | `FORMAT_DATE('%u', ...)` |
| `RADIANS(x)` | `x * ACOS(-1) / 180` (no `RADIANS` function) |
| `CONCAT_WS` | `ARRAY_TO_STRING` |

**b) Identical results (the hardest part).** Small differences change numbers without any error:
- `leg_key` = hash of date, aircraft, route, flight number. Postgres `CONCAT_WS` silently skips
  missing values. The obvious BigQuery version would treat them differently → different hashes →
  different number of flights. `ARRAY_TO_STRING` skips missing values the same way → all 1,491
  hashes identical.
- Empty vs. missing: 118 flight numbers arrived in BigQuery as `''` instead of `NULL`. Fixed in the
  NDJSON conversion (empty → `null`), covered by a unit test.
- Proof: both warehouses compared on 19 measures, all matched (5001 rows, 1491 legs, identical
  `leg_key` hashes, top route Palm Beach → Teterboro 141).

**c) Genuinely new (beyond SQL).**
- No transaction across load jobs → scratch table + atomic swap (section 3).
- Partitioning and clustering: didn't exist in Postgres → `PARTITION BY` / `CLUSTER BY` (section 5).

**One sentence for the defence:** "We translated the SQL one-to-one. The real work was making BigQuery
produce exactly the same results as PostgreSQL, proven by identical row counts and identical leg-key hashes."

## 5. Partitioning & clustering
- `fact_passenger_leg`: partitioned by **year** (`DATE_TRUNC(date_key, YEAR)`) → 21 partitions
  1995–2015. Yearly, not daily: daily would give thousands of tiny partitions.
- Clustered by `dep_airport_key, arr_airport_key, passenger_key` → route filters, passenger lookups.
- `agg_route_month`: small, only clustered by route.
- Honest: at 5,001 rows it brings no real speed-up; it's designed for the query pattern.

## 6. Orchestration (`dags/flights_pipeline_gcp.py`, Johan)
- `extract → validate → load_raw` per source (2 chains in parallel) → `build_staging` →
  `build_mart` → `quality_checks`.
- `@weekly`, `catchup=False`, `max_active_runs=1`, starts paused, 3 retries with exponential backoff.
- `quality_checks` has **0 retries**: a failed check is a data problem, not a network hiccup.

## 7. Quality checks & tests
- 9 old checks in BigQuery SQL + **staging record-id uniqueness** + **leg-key completeness** = 11.
  Each logs value and allowed range; any FAIL fails the task.
- 9 unit tests for NDJSON conversion and validation (stdlib `unittest`, runs in the container).

## 8. Proven in real runs (`docs/acceptance.md`)
- Johan's clean-clone run: found a Linux key-permission bug → fixed + documented in README.
- Hash skip works both ways: unchanged → skipped; OurAirports published a new file → reloaded.
- Failure test: impossible check → `quality_checks` failed after 1 attempt, run `failed` →
  fix + *Clear* task → attempt 2 green, run `success`.

## 9. Docs
README: cloud setup in 7 steps, verification queries with expected numbers, security, costs
(cents), teardown, known limitations, v0.1 → v0.2 → v1.0 evolution, code map diagram.

## Likely questions (short answers)
- **Why not a transaction in BigQuery?** Load jobs can't join one → scratch table + atomic replace.
- **Why NDJSON?** BigQuery can't load the `{"headers","rows"}` shape; original stays in `landing/`.
- **Why `landing/` and `raw/` in the bucket?** Exact original vs. load-ready conversion.
- **Why full load, not incremental?** Flights is closed/historic, airports has no change timestamp, both small.
- **Why weekly?** Flights never change, airports rarely; daily would only produce skips.
- **What if a check fails?** Task fails without retry, run fails, read log, fix, *Clear* the task.
- **Is a rerun safe?** Yes: hash skip + every table is replaced, never appended.
- **Why is the key not in Terraform?** Plain text in the state file. Production: Workload Identity, no key.
- **Weak spots?** Long-lived key file, Airflow runs locally, partitioning not needed at this size,
  hash skip ignores changes in our conversion code, 3 airport codes unresolved.

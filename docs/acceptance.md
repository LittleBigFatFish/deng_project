# Acceptance evidence — v1.0 (cloud pipeline)

This page records what we tested on the final cloud pipeline and what came out.
Setup and verification steps for reviewers are in the [README](../README.md#5a-cloud-setup-final-pipeline).

Deployment under test: GCP project `deng-hs26-team12`, region `europe-west6`,
bucket `deng-hs26-team12-lake`, Airflow `apache/airflow:2.10.5-python3.11` in Docker Compose.

## 1. Clean-clone run (9 December 2026)

Johan cloned the repository from GitHub into an empty directory (commit `f0c04f3`, the content
merged to `main` in PR #1) and started it with the documented defaults.

| Check | Result |
|---|---|
| PostgreSQL healthy, `airflow-init` exit code, Airflow health endpoint | healthy · 0 · healthy |
| DAG import errors | none, `flights_pipeline_gcp` listed |
| Unit tests (`python -m unittest discover -s tests`) | 9 tests, OK |
| First runs | **failed**: key file not readable inside the container (see below) |
| Run after the fix | **success**, all 9 tasks, 11 × `PASS` |

**Problem found:** on Linux the `secrets/` directory had mode `0700`, so the container user
(UID 50000) could not open `secrets/sa.json` and the tasks failed with a missing-credentials error.
After making the directory traversable and the key readable, the same commit ran successfully.
The fix is now part of the setup in the README (Linux note in 5a). On macOS Docker Desktop and
OrbStack the problem does not occur.

## 2. Runs on 8 December 2026

| Run ID (timestamp = logical time, UTC) | Started (UTC) | Result |
|---|---|---|
| `manual__2026-12-08T20:57:03+00:00` | 21:04:17 | success, 9/9 tasks |
| `manual__2026-12-08T21:04:54.243750+00:00` | 21:04:55 | success, 9/9 tasks |
| `scheduled__2026-11-29T00:00:00+00:00` | 21:05:47 | success, 9/9 tasks |

`quality_checks` log of the first run (rule, measured value, accepted range):

```text
PASS raw.flights row count is plausible                         5001 [4500..6000]
PASS every raw flight record reached the fact table                0 [0..0]
PASS no duplicate record ids in the fact table                     0 [0..0]
PASS no fact rows without a flight date                            0 [0..0]
PASS flight dates within the documented period 1990-2020            0 [0..0]
PASS airport resolution rate >= 99 % of code references        99.83 [99..100]
PASS every resolved airport exists in dim_airport                   0 [0..0]
PASS every fact row has an aircraft                                0 [0..0]
PASS route aggregate adds up to the fact table                     0 [0..0]
PASS no duplicate record ids in staging.flight_passengers           0 [0..0]
PASS no fact rows without a leg key                                0 [0..0]
```

## 3. Files in the lake

Objects written by the manual runs on 8 December (sizes from the object metadata):

| Object | Bytes | Content |
|---|---|---|
| `landing/airports/2026-12-08/airports.csv` | 12,778,106 | original download |
| `landing/flights/2026-12-08/flights.json` | 1,334,325 | original download |
| `raw/flights/2026-12-08/flights.ndjson` | 2,848,718 | load-ready conversion, 5,001 lines |

The scheduled run wrote the same set under `2026-11-29/`, the clean-clone run under `2026-12-09/`.

## 4. Idempotency (hash skip)

From `raw.load_log`. Hashes are abbreviated here, equality was checked on the full SHA-256.

| Run | Source | Status | SHA-256 | Compared with last `loaded` entry |
|---|---|---|---|---|
| 1st manual, 8 Dec | flights | `skipped_unchanged` | `10fd0806e141…` | same hash as the earlier development load |
| 1st manual, 8 Dec | airports | `loaded` | `5e88283473ea…` | different hash: OurAirports had published a new file |
| 2nd manual, 8 Dec | flights | `skipped_unchanged` | `10fd0806e141…` | same |
| 2nd manual, 8 Dec | airports | `skipped_unchanged` | `5e88283473ea…` | same (loaded by the 1st run) |
| clean clone, 9 Dec | both | `skipped_unchanged` | as above | same |

Staging, mart and quality checks still ran after every skip, with identical results.
The airports rows show both directions of the rule: a changed source is reloaded, an unchanged one
is skipped. During development, deleting `raw.flights` by hand forced a reload on the next run although
the hash was unchanged, because the skip also requires the table to exist.

## 5. Warehouse

Queried on 10 December 2026 (queries in [README 6a](../README.md#6a-cloud-verification)):

| Measure | Result |
|---|---|
| `raw.flights` / `staging.flight_passengers` / `mart.fact_passenger_leg` | 5,001 / 5,001 / 5,001 |
| distinct `record_id` in the fact table | 5,001 |
| sum of `passenger_entries` in `agg_route_month` | 5,001 |
| distinct flight legs (`leg_key`) | 1,491 |
| `raw.airports` | 86,499 (86,505 after the airport reload on 10 Dec, section 6) |
| top route | Palm Beach → Teterboro, 141 legs |
| fact partitions | 21 (yearly, 1995 … 2015), 5,001 rows in total |
| clustering | fact: `dep_airport_key`, `arr_airport_key`, `passenger_key` · aggregate: `dep_airport_key`, `arr_airport_key` |

**Same result as PostgreSQL.** Before the DAG existed we compared the BigQuery tables with the
PostgreSQL pipeline on 19 measures, including row counts per layer, distinct leg keys and the top
routes. All matched. The 1,491 `leg_key` hashes are identical in both warehouses, which shows that
`sql_bq/` reproduces the cleaning and keying rules of `sql/`. One difference was found and fixed on
the way: empty flight numbers arrived as `''` in BigQuery but as `NULL` in PostgreSQL. The NDJSON
conversion now writes `null` for empty values (covered by a unit test).

## 6. Failure handling

| Case | How it was tested | Result |
|---|---|---|
| Missing credentials (setup error) | clean-clone run, section 1 | the tasks failed, nothing was loaded and the existing tables stayed untouched. The run after the fix succeeded. |
| Failed quality rule | in a Python process inside the Airflow container, the row-count range was set to an impossible value in memory and `run_checks()` was called against the warehouse (read-only) | logged `FAIL` with the measured value 5001, the other 10 rules passed, raised `ValueError: 1 data-quality check(s) failed` |
| Failed quality task inside a DAG run | 10 Dec, see below | `quality_checks` failed after **one** attempt (no retry), the run was marked `failed`, all upstream tasks succeeded |

**Quality failure as a real DAG run (10 December 2026, 12:30–12:32 UTC).** On Aleks's Airflow:

1. `scheduled__2026-11-29T00:00:00+00:00`: normal run, **success** (9/9 tasks, 34 s). Flights were
   skipped, airports were **loaded** because OurAirports had published a new file since 8 December
   (86,499 → 86,505 rows). All fact counts stayed the same.
2. The row-count range in `pipeline/bq.py` was changed to an impossible `6000..6000` (not committed),
   then run `dq_failure_test` was triggered. Loads were skipped (unchanged hashes), staging and mart
   rebuilt, and `quality_checks` logged:
   ```text
   FAIL raw.flights row count is plausible                      value=5001 (allowed 6000..6000)
   PASS ... (the other 10 rules)
   ValueError: 1 data-quality check(s) failed: ['raw.flights row count is plausible']
   Marking task as FAILED. ... task_id=quality_checks, run_id=dq_failure_test
   ```
   Only `attempt=1.log` exists: no retry. The DAG run state became `failed`.
3. The range was restored (`git checkout pipeline/bq.py`) and only the failed task was cleared
   (`airflow tasks clear -t '^quality_checks$' …`). Airflow ran `attempt=2`, which logged 11 × `PASS`,
   and the run `dq_failure_test` changed to **success**.

**Recovering from a failed run:** read the failed task's log in Airflow, fix the cause, then
*Clear* the failed task. Airflow reruns it and everything downstream. Every task replaces its
output (raw tables after the hash check, staging and mart with `CREATE OR REPLACE`), so a rerun is safe.

## 7. Not tested

- `terraform apply` into a **new, empty** project. It was applied once to the team project, and a second
  `apply` reported no changes. It was not repeated from scratch.

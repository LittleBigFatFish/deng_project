# Final review and acceptance

## Review order

| Commit | Review focus |
|---|---|
| `feat: orchestrate the GCS and BigQuery pipeline in Airflow` | Check the two source chains, the join before staging, the schedule and task failure propagation. |
| `docs: document cloud pipeline acceptance and submission` | Follow the setup and verification below and record results for the exact commit tested. |
| `docs: describe the final cloud architecture and warehouse` | Compare the diagram, table grains and physical design with the code and verification queries. |

## Clean GitHub clone acceptance on 9 December 2026 (Europe/Zurich)

The clean checkout at `/tmp/deng-final-Wdxcdo` tested
`f0c04f3058a743af06a6c590534258fea0806b59`, verified at GitHub's
`refs/heads/final/cloud-delivery`. GitHub reported public visibility. The previous
candidate `70ebb56f6726d89c4a0c7eb743bf9794b0483552` differs from this checkout
only in this review document, so the earlier hash-rerun evidence still applies.

The old local `deng` Compose project owned both host ports (5432 and 8080). Its
Airflow database showed zero queued or running runs before the project was stopped
with `docker compose -p deng stop`. Its volumes were retained. The clone then used
the documented port defaults under `deng-acceptance`. PostgreSQL became healthy,
`airflow-init` exited 0, and the Airflow HTTP health endpoint reported a healthy
metadata database and scheduler. SHA-256 checks matched all tracked DAG, pipeline
and BigQuery SQL files against the container's read-only mounts. Airflow reported
zero import errors, listed `flights_pipeline_gcp`, and passed all nine unit tests.

The weekly run `scheduled__2026-11-29T00:00:00+00:00` and initial manual run
`acceptance__f0c04f3058a743af06a6c590534258fea0806b59__20261208T234257Z`
failed in the clone. The task logs report that the runtime could not see
`/opt/airflow/secrets/sa.json`. The mounted `secrets/` directory was mode
`0700` and could not be traversed by the container process. Traversal was
enabled on that directory inside the private temporary clone. The clone itself
retained mode `0700`, and the key contents were unchanged. A read-only GCS
credential preflight then passed. This setup failure is separate from the
intentional quality-check failure test.

The subsequent manual run
`acceptance__f0c04f3058a743af06a6c590534258fea0806b59__20261209T002915Z`
succeeded. Its logical time was `2026-12-09T00:29:17+00:00` and it finished
at `00:29:47.713587 UTC`. All nine task instances succeeded. The quality log
contained eleven `PASS` entries for the rules listed below, with 5,001 raw
flight records, 99.83% airport resolution and zero violations for the other nine checks.

Extraction logs identified three GCS objects, which were verified by reading
their metadata. `raw.load_log` matched the full Airflow run ID for both sources.

| Source | Verified GCS objects (relative to `gs://deng-hs26-team12-lake/`) | BigQuery load status | SHA-256 prefix | Previous successful load with equal hash |
|---|---|---|---|---|
| airports | `landing/airports/2026-12-09/airports.csv` (12,778,106 bytes) | `skipped_unchanged` | `5e88283473ea` | `manual__2026-12-08T20:57:03+00:00` |
| flights | `landing/flights/2026-12-09/flights.json` (1,334,325 bytes), `raw/flights/2026-12-09/flights.ndjson` (2,848,718 bytes) | `skipped_unchanged` | `10fd0806e141` | `manual_t6_prep` |

BigQuery returned 5,001 for Raw, Staging, Fact and the sum of
`passenger_entries`. Fact had 5,001 distinct `record_id` values. Metadata
confirmed partitioning on `date_key` and clustering by `dep_airport_key`,
`arr_airport_key` and `passenger_key` in that order.

No separate cloud targets were available for the intentional Airflow
quality failure and recovery test. The process-local `ValueError` evidence below
remains applicable. The credential failure and successful subsequent run above
exercise recovery from a setup problem.

The README links to the Terraform setup and cloud verification here. Terraform
defines a regional GCS bucket and the BigQuery `raw`, `staging` and `mart`
datasets, along with the runtime service account and scoped IAM grants. This
acceptance reused the team deployment in `europe-west6`. Terraform provisioning
from scratch was not exercised.

## Evidence recorded on 8 December 2026

**Candidate before this evidence update:** `70ebb56f6726d89c4a0c7eb743bf9794b0483552`
on `final/cloud-delivery`. The working tree was clean. GitHub advertised only
`main` at `071a4d4750d564a7773b26a3a6d6d1e481c06cc5` and tag `v0.2-midterm`.
The candidate contains Aleksandrs Unterkirhers's infrastructure, GCS ingestion, raw
loads and BigQuery SQL through `6ac3c6a`. No separate T8 branch was visible locally
or in the advertised GitHub refs. Confirm any unpublished work with Aleks before choosing the submission commit.

**Runtime and provenance:** Airflow used `apache/airflow:2.10.5-python3.11`, with
bind mounts for DAGs, pipeline modules and BigQuery SQL. The current DAG and all
pipeline Python file hashes in the container matched the clean checkout.
The checkout reflog places the final candidate before the runs below. The trigger
transcript showed `main`, and historical task logs contain no commit stamp.
The observed runs therefore establish cloud behaviour but do not certify which Git
commit supplied every file at execution time. Confirm exact provenance with a
run from the clean candidate after coordinating shared writes, or use a dedicated deployment.

**Airflow runs:** The metadata database showed nine successful tasks in each run:
`extract_airports`, `validate_airports`, `load_raw_airports`, `extract_flights`,
`validate_flights`, `load_raw_flights`, `build_staging`, `build_mart`, and
`quality_checks`.

| Full run ID (timestamp is the logical time, UTC) | Actual start (UTC, 8 December) | DAG status |
|---|---|---|
| `manual__2026-12-08T20:57:03+00:00` | 21:04:17 | success |
| `manual__2026-12-08T21:04:54.243750+00:00` | 21:04:55 | success |
| `scheduled__2026-11-29T00:00:00+00:00` | 21:05:47 | success |

The first run's `quality_checks` log recorded all eleven results:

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

Both manual runs logged the following GCS URIs. Object metadata confirmed they
currently exist at these paths. The scheduled run has the corresponding objects
under logical date `2026-11-29`.

- `gs://deng-hs26-team12-lake/landing/airports/2026-12-08/airports.csv` (12,778,106 bytes)
- `gs://deng-hs26-team12-lake/landing/flights/2026-12-08/flights.json` (1,334,325 bytes)
- `gs://deng-hs26-team12-lake/raw/flights/2026-12-08/flights.ndjson` (2,848,718 bytes)

**Hash rerun:** BigQuery in `deng-hs26-team12` (`europe-west6`) returned the following.
The hashes below are abbreviated. Equality was checked on the full SHA-256 values.

| Run | Source | Status | SHA-256 prefix | Previous loaded run | Same hash |
|---|---|---|---|---|---|
| First manual | flights | skipped_unchanged | `10fd0806e141` | `manual_t6_prep` | Yes |
| First manual | airports | loaded | `5e88283473ea` | `manual_t5_1` (hash `feee91e90bda…`) | No |
| Manual rerun | flights | skipped_unchanged | `10fd0806e141` | `manual_t6_prep` | Yes |
| Manual rerun | airports | skipped_unchanged | `5e88283473ea` | `manual__2026-12-08T20:57:03+00:00` | Yes |

Both sources also skipped in the scheduled run. Staging, Mart and
`quality_checks` succeeded in the manual rerun and the scheduled run.

**Warehouse verification:** Raw flights, Staging passenger entries, Fact passenger
entries and the sum of route-month `passenger_entries` each returned **5,001**.
Fact had 5,001 distinct `record_id` values. These measures count passenger entries.
The metadata query returned `date_key` as the partition field and
`dep_airport_key`, `arr_airport_key`, `passenger_key` at clustering positions
1, 2 and 3. The SQL specifies yearly partitions.

**Failure test performed:** In an Airflow-container Python process, the first
threshold was set to `-1..-1` in memory. The shared warehouse was queried
read-only. The check logged `FAIL` at 5,001, the other ten passed, and the function
raised `ValueError: 1 data-quality check(s) failed: ['raw.flights row count is plausible']`.
The temporary threshold disappeared with the process. The DAG declares
`retries=0` for this task. An isolated cloud deployment was unavailable, so the
Airflow task failure, absence of a retry, failed DAG state and recovery run
remain pending there. No additional shared-cloud run was started for this review.

## 1. Configure a clean environment

Use a fresh clone or checkout of the candidate commit. For independent reproduction, use a dedicated GCP project or coordinate access to an existing deployment with the team. A shared deployment uses the same table and object names for every scheduler, so only one scheduler should write to it.

Prerequisites: Docker with Compose v2, Terraform, Google Cloud CLI, a billing-enabled GCP project, and access to the source URLs. Use an operator identity that can enable the required APIs and manage the bucket, datasets, service account and IAM bindings described in [Terraform setup](../terraform/README.md). The Airflow runtime identity uses the scoped permissions listed there.

On a fresh deployment, copy and fill in the Terraform input template. Use the same region for GCS and BigQuery. For the existing team deployment, use its existing configuration and Terraform state.

```bash
gcloud auth application-default login
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
# Set project_id, bucket_name and region before planning.
terraform -chdir=terraform init
terraform -chdir=terraform plan
terraform -chdir=terraform apply
terraform -chdir=terraform output
```

The `cp` step is for a new setup. When provisioning is already complete, use the existing values and skip apply. On a fresh clone, copy `.env.example` to `.env` and set `GCP_PROJECT_ID`, `GCS_BUCKET` and `BQ_LOCATION` to the provisioned values. Keep the local database and Airflow settings for Compose.

If a runtime credential has yet to be configured and your project allows key creation, run the Terraform `create_key_command` output from the repository root after creating `secrets/`. Place the resulting key at `secrets/sa.json` and grant the container's Airflow user read access. Keep the key and its containing directory protected on the host. Reuse your valid key on an existing checkout. Reviewers need authorized GCP access to reproduce the cloud path. The GitHub repository provides the configuration templates.

```bash
docker compose up -d
docker compose ps
docker compose exec airflow airflow dags list-import-errors
docker compose exec -T airflow sh -c 'test -f /opt/airflow/secrets/sa.json && test -r /opt/airflow/secrets/sa.json'
docker compose exec airflow python -m unittest discover -s tests -v
```

Expected: Airflow becomes healthy, there are no DAG import errors, the credential readability check exits 0, and the tests finish with `OK`. If the credential exists on the host but this check fails, verify traversal permissions on the mounted `secrets/` directory for the Airflow process. On a fresh deployment, `flights_pipeline_gcp` starts paused.

## 2. Verify the cloud run

In the Airflow UI, open the graph for `flights_pipeline_gcp`. Confirm two extract → validate → load chains, with both loads upstream of Staging. Confirm the weekly schedule and one active run at a time. Unpause the DAG after configuring cloud access. If the scheduler queues a weekly run, use it as the first run. Otherwise trigger a run from the UI or CLI.

```bash
docker compose exec airflow airflow dags trigger flights_pipeline_gcp
docker compose exec airflow airflow dags list-runs -d flights_pipeline_gcp
```

In Airflow Grid, verify all nine tasks succeed and inspect the `quality_checks` log for eleven `PASS` entries. In the bucket, verify each source has its original file under `landing/<source>/<logical-date>/` and that the flights NDJSON exists under `raw/flights/<logical-date>/`. Use the logical date from the run and the exact URIs from the extract logs.

Run the following queries in BigQuery with the pipeline project selected and the configured job location.

```sql
-- Choose the run IDs under review. Compute the previous load before filtering.
WITH history AS (
  SELECT *,
    LAST_VALUE(IF(status = 'loaded', STRUCT(run_id, sha256), NULL) IGNORE NULLS)
      OVER (PARTITION BY source ORDER BY loaded_at
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_load
  FROM raw.load_log
)
SELECT source, run_id, status, sha256, prior_load.run_id AS prior_load_run_id,
       prior_load.sha256 AS prior_sha256, sha256 = prior_load.sha256 AS same_hash
FROM history
WHERE run_id IN ('manual__2026-12-08T20:57:03+00:00',
                 'manual__2026-12-08T21:04:54.243750+00:00')
ORDER BY loaded_at, source;

SELECT
  (SELECT COUNT(*) FROM raw.flights) AS raw_flights,
  (SELECT COUNT(*) FROM staging.flight_passengers) AS staging_passenger_entries,
  (SELECT COUNT(*) FROM mart.fact_passenger_leg) AS fact_passenger_entries,
  (SELECT COUNT(DISTINCT record_id) FROM mart.fact_passenger_leg) AS distinct_fact_records,
  (SELECT SUM(passenger_entries) FROM mart.agg_route_month) AS aggregated_passenger_entries;

SELECT column_name, is_partitioning_column, clustering_ordinal_position
FROM mart.INFORMATION_SCHEMA.COLUMNS
WHERE table_name = 'fact_passenger_leg'
  AND (is_partitioning_column = 'YES' OR clustering_ordinal_position IS NOT NULL);
```

Expect matching passenger-entry counts and partitioning on `date_key` with clustering on departure airport, arrival airport and passenger, in that order. The first run against empty datasets should log `loaded` for both sources. An existing warehouse can already report `skipped_unchanged`.

## 3. Verify rerun and failure handling

- Trigger a second run after the first finishes. For each unchanged source, expect a new `skipped_unchanged` log entry with the same SHA-256. A changed airport download should be loaded, so compare hashes before treating a reload as a failure. Confirm Staging, Mart and the quality checks still run.
- In a test deployment, exercise the failure path by introducing a temporary impossible threshold in the quality task. Trigger a run and confirm the check logs the value and range, the task fails without retry, and the DAG run fails. Restore the threshold and rerun successfully. Keep the temporary change out of the submission.
- For transient source or cloud failures, inspect the failed task's log and retry state. After correcting the cause, rerun the DAG or clear the failed task and affected downstream tasks. BigQuery replaces tables individually, so consumers can see a mixture of snapshots until a failed run is recovered.
- Backfills and cleared extract tasks fetch the current source. Landing paths use the Airflow logical date and a rerun for the same date can overwrite the objects there.

## 4. Submit and prepare for the defence

Before starting a new acceptance run, agree the maintenance window with Aleks and
confirm that the shared deployment has one writer. From the clean checkout, record
`git rev-parse HEAD` and compare the mounted source and SQL to that commit. Use an
explicit run ID so the expected commit can be matched to Airflow and BigQuery.
For example, after checking the container uses this checkout and enabling the DAG:

```bash
test -z "$(git status --porcelain)" &&
  docker compose exec airflow airflow dags trigger flights_pipeline_gcp \
    --run-id "acceptance__$(git rev-parse HEAD)__$(date -u +%Y%m%dT%H%M%SZ)"
docker compose exec airflow airflow dags list-runs -d flights_pipeline_gcp
```

Have the other team member follow the README from a fresh clone. Record the tested
commit and run results. If the submission commit only adds these notes, verify the
diff against the tested commit lists only `docs/final-review.md`. Rerun affected
checks if the pipeline or configuration changes.

- Reproduce the exact candidate from a clean checkout and verify repository access for instructors and assigned peer teams.
- Submit one document in ILIAS with Team 12, Aleksandrs Unterkirhers and Johan Yong-Bin Roth, the [GitHub repository URL](https://github.com/LittleBigFatFish/deng_project) and the assessed full commit hash or release tag by **10 December 2026, 20:00 Europe/Zurich**.
- Prepare for the 10-minute question-only defence. Both team members should be able to trace the entire DAG, explain why the load is full and hash-based, distinguish passenger entries from flight legs, justify physical design, and diagnose a failed run using the logs.
- Submit the two final peer reviews by **31 December 2026**. Use `DENG_HS26_Final_Review_TeamXX_of_TeamYY.docx` with two-digit team numbers and evidence from a clean execution.

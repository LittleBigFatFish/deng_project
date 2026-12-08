# Final review and acceptance

## Review order

| Commit | Review focus |
|---|---|
| `feat: orchestrate the GCS and BigQuery pipeline in Airflow` | Check the two source chains, the join before staging, the schedule and task failure propagation. |
| `docs: document cloud pipeline acceptance and submission` | Follow the setup and verification below and record results for the exact commit tested. |
| `docs: describe the final cloud architecture and warehouse` | Compare the diagram, table grains and physical design with the code and verification queries. |

Baseline: `071a4d4` includes the BigQuery quality checks. Each commit can be inspected with `git show <hash>`. Cloud acceptance is pending until the checks below have been run. Record the Git hash, Airflow run IDs, expected and observed results, and any relevant log excerpts.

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
docker compose exec airflow python -m unittest discover -s tests -v
```

Expected: Airflow becomes healthy, there are no DAG import errors, and the tests finish with `OK`. On a fresh deployment, `flights_pipeline_gcp` starts paused.

## 2. Verify the cloud run

In the Airflow UI, open the graph for `flights_pipeline_gcp`. Confirm two extract → validate → load chains, with both loads upstream of Staging. Confirm the weekly schedule and one active run at a time. Unpause the DAG after configuring cloud access. If the scheduler queues a weekly run, use it as the first run. Otherwise trigger a run from the UI or CLI.

```bash
docker compose exec airflow airflow dags trigger flights_pipeline_gcp
docker compose exec airflow airflow dags list-runs -d flights_pipeline_gcp
```

In Airflow Grid, verify all nine tasks succeed and inspect the `quality_checks` log for eleven `PASS` entries. In the bucket, verify each source has its original file under `landing/<source>/<logical-date>/` and that the flights NDJSON exists under `raw/flights/<logical-date>/`. Use the logical date from the run and the exact URIs from the extract logs.

Run the following queries in BigQuery with the pipeline project selected and the configured job location.

```sql
SELECT source, run_id, status, row_count, file_uri, loaded_at
FROM raw.load_log
ORDER BY loaded_at DESC
LIMIT 20;

SELECT
  (SELECT COUNT(*) FROM raw.flights) AS raw_flights,
  (SELECT COUNT(*) FROM staging.flight_passengers) AS staging_passenger_entries,
  (SELECT COUNT(*) FROM mart.fact_passenger_leg) AS fact_passenger_entries,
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

- Reproduce the exact candidate from a clean checkout and verify repository access for instructors and assigned peer teams.
- Submit one document in ILIAS with the team number, both names, repository URL and assessed commit hash or release tag by **10 December 2026, 20:00 Europe/Zurich**.
- Prepare for the 10-minute question-only defence. Both team members should be able to trace the entire DAG, explain why the load is full and hash-based, distinguish passenger entries from flight legs, justify physical design, and diagnose a failed run using the logs.
- Submit the two final peer reviews by **31 December 2026**. Use `DENG_HS26_Final_Review_TeamXX_of_TeamYY.docx` with two-digit team numbers and evidence from a clean execution.

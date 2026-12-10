# Flight Records Pipeline — DENG HS26

End-to-end batch data pipeline over the released Epstein flight logs (1995–2015).
Team: **Aleksandrs Unterkirhers** & **Johan Yong-Bin Roth** · Data Engineering, HSLU, HS26

The final Cloud DAG runs in Docker Compose and writes to GCS and BigQuery.
The PostgreSQL DAG is available for local development and midterm reproduction.

- [Final architecture and warehouse design](#3-final-architecture)
- [Cloud setup (GCP + Terraform)](#5a-cloud-setup-final-pipeline) · [Cloud verification](#6a-cloud-verification)
- [Local setup and verification](#5b-local-setup-postgresql-pipeline)
- [Security, costs and teardown](#security-costs-and-teardown)

---

## 1. Use case

| | |
|---|---|
| **Users** | Newsroom research desks, investigative journalists, transparency researchers |
| **Question** | *What travel patterns are documented in the flight records — routes, frequency, aircraft, time periods — and how do they change over time?* |
| **Data product** | A queryable star schema (`mart` schema) + a pre-aggregated route × month table |
| **Today** | The records exist as PDFs and one-off spreadsheets: not queryable, not joined, not reproducible |

Descriptive analytics only. **Appearing in a flight log is not evidence of wrongdoing.** We make no
inferences about individuals, unnamed passengers stay anonymous.

## 2. Data sources

| | `flights.json` (main source) | `airports.csv` (enrichment) |
|---|---|---|
| Provenance | Handwritten pilot logs + FOIA records → court filings → 3rd-party transcription → GitHub [valinux/flight-logs-explorer](https://github.com/valinux/flight-logs-explorer) | [OurAirports](https://ourairports.com/data/) (public domain) |
| Access | HTTPS GET [raw file](https://raw.githubusercontent.com/valinux/flight-logs-explorer/main/flights.json) | HTTPS GET [airports.csv](https://davidmegginson.github.io/ourairports-data/airports.csv) |
| Format | JSON `{"headers": [...], "rows": [[...]]}`, 22 columns | CSV, 19 columns |
| Volume | 5,001 rows, ~1.3 MB | ~86,000 rows, ~13 MB |
| Grain | one passenger on one flight leg | one airport |
| Updates | none — historic, closed dataset | continuously (codes get renamed) |

**Data-quality risks found while profiling** (and how we handle them):

| Issue | Example | Handling |
|---|---|---|
| Airport re-coded in reference data | `PBI` is now `DJT` → 2,561 of 10,002 code references fail a naive join | manual alias table (`staging.airport_code_alias`) |
| Mixed code formats | IATA `TEB`, ICAO `TIST`, FAA `X21`, `TIST-LSJ`, `PBI-OFF`, lowercase `TEb` | trim + upper-case, lookup over all code types, aliases |
| "Unique ID" not unique | 4,993 distinct values for 5,001 rows | use the row `ID` as key; build our own `leg_key` |
| Incomplete names | `? ?`, initials, `Female (1)` | `? ?` / empty → NULL; names kept exactly as recorded |
| Same tail number, different aircraft | `N908JE` = Gulfstream *and* Boeing 727 | aircraft key = tail + model |
| Transcribed from handwriting | typos in codes (`TPQF` instead of `TQPF`) | alias table, documented in SQL |

## 3. Final architecture

```mermaid
flowchart LR
    F["flights.json"] --> E
    A["airports.csv"] --> E
    E["Airflow: extract each source"] --> G[("GCS: originals and flights NDJSON")]
    G --> V["Validate each original"]
    V --> L["Load each source from GCS"]
    L --> R[("BigQuery raw and load log")]
    R --> S[("BigQuery staging")]
    S --> M[("BigQuery mart")]
    M --> Q["BigQuery quality checks"]
    M --> U["Research analysts: SQL"]
    T["Terraform"] -. provisions .-> G
    T -. provisions .-> R
    T -. provisions .-> S
    T -. provisions .-> M
    P[("PostgreSQL: Airflow metadata")] -.-> E
```

`flights_pipeline_gcp` runs weekly on Sundays at 00:00 UTC after it is enabled.
Both source loads must succeed before staging starts. Airflow allows one active run of this
DAG at a time, retries ingestion and transformation tasks up to three times with backoff,
and fails the run when the final quality task raises an error.
PostgreSQL still stores Airflow metadata. The cloud extract keeps each HTTP response in
memory and writes it directly to GCS. BigQuery reads load-ready data from the bucket.

| Version | Design and rationale |
|---|---|
| v0.1, pitch | Proposed a batch pipeline and analytical output for flight records. The local landing and warehouse were planned as the first implementation. |
| v0.2, midterm | Implemented Airflow, local landing, PostgreSQL and a star schema. Source profiling informed the airport alias lookup and the distinction between passenger records and flight legs. |
| v1.0, final | Terraform provisions a regional GCS lake and BigQuery datasets. The cloud DAG preserves original files in GCS, prepares NDJSON for flight loads, skips unchanged raw reloads by hash and builds BigQuery staging and mart tables. |

The historic flights source and small reference file fit full refreshes. A changed source is
loaded into a scratch table before replacing its raw table. Airflow records load and skip
status in `raw.load_log`. The airport reference refreshes weekly. BigQuery transformations
rebuild tables in SQL order.

The BigQuery mart uses the [same grains as the local model](#data-model-grain-of-every-mart-table).
The fact table is partitioned by flight year for time-window filters. Yearly partitions
avoid many sparsely populated daily partitions. It is clustered by departure airport,
arrival airport and passenger for route filters and passenger lookups. The small monthly
aggregate is clustered by route and has no partitioning.

For example, a researcher can compare the busiest routes per month in 2010–2015.
`flight_legs` counts distinct leg keys within each route-month, while
`passenger_entries` counts source rows.

```sql
SELECT
  r.year_month,
  r.dep_airport_key,
  dep.airport_name AS departure,
  r.arr_airport_key,
  arr.airport_name AS arrival,
  r.flight_legs,
  r.passenger_entries
FROM mart.agg_route_month AS r
LEFT JOIN mart.dim_airport AS dep ON dep.airport_key = r.dep_airport_key
LEFT JOIN mart.dim_airport AS arr ON arr.airport_key = r.arr_airport_key
WHERE r.year_month BETWEEN '2010-01' AND '2015-12'
ORDER BY r.year_month, r.flight_legs DESC, r.dep_airport_key, r.arr_airport_key;
```

### Code map v1.0

![Code map v1.0](docs/code_map_v1.0.png)

*Which module calls which, for both DAGs (generated from this repository with
[gitdiagram.com](https://gitdiagram.com/littlebigfatfish/deng_project)). The Mermaid diagram above
is the authoritative data flow: the dashed "serves tables" edge from BigQuery to PostgreSQL in the
generated picture is not a real connection. The two warehouses are filled independently.*

### Midterm architecture v0.2

![Architecture v0.2](docs/architecture_v0.2.png)

*Diagram source: [`docs/architecture_v0.2.mmd`](docs/architecture_v0.2.mmd) (Mermaid).*

### What changed since v0.1 (and why)

| v0.1 (pitch) | v0.2 (implemented) | Why |
|---|---|---|
| "2 services" | 3 services: `postgres`, `airflow-init` (one-shot), `airflow` | The landing volume must be writable by the Airflow user and Airflow's metadata DB must be migrated before the scheduler starts. A one-shot init container is the standard Airflow pattern for this. |
| Airflow stores metadata "in the same Postgres" | Same Postgres **instance**, separate **database** `airflow` | Keeps Airflow's ~50 internal tables out of our warehouse, one container less than a second Postgres. |
| Downloads not specified | Landing zone `landing/<source>/<run_date>/` (Docker volume) | Every run keeps the exact file it loaded → traceable, and backfills for a past date don't overwrite other runs. |
| Hash check "skip when unchanged" | Implemented via `raw.load_log` (SHA-256 per load) | Visible proof of idempotency, the log also documents every load. |
| Airport join on IATA code | Lookup over IATA / ICAO / ident / GPS / FAA local codes + manual alias table | Profiling showed the logs mix code systems, IATA alone matched far too few rows. |
| `dim_person` | `dim_passenger` with key 0 = unknown | Name renamed for clarity, missing names need their own member so the fact table has no NULL keys. |
| `dim_aircraft` keyed by tail number | keyed by tail number + model | The same tail number was used for different aircraft. |

### What changed since v0.2 (and why)

| v0.2 (midterm) | v1.0 (final) | Why |
|---|---|---|
| Landing zone = Docker volume | GCS bucket `landing/<source>/<run_date>/`, written **directly from memory** (no local file) | Durable, shareable storage that does not depend on one laptop. The exact original file is still kept per run date. |
| Warehouse = PostgreSQL | BigQuery datasets `raw`, `staging`, `mart` (PostgreSQL DAG kept for local development) | Managed, serverless warehouse. Analysts query it without access to our machine. |
| Schemas created by `initdb/01_init.sh` on first Postgres start | Terraform: bucket, 3 datasets, service account, IAM, APIs | Reproducible, reviewable, removable with one command. |
| Postgres `COPY` of the JSON rows | Flights converted to NDJSON under `raw/flights/<run_date>/` | BigQuery cannot load the `{"headers", "rows"}` JSON shape. The original stays untouched in `landing/`. |
| One transaction per raw load | Scratch table → `CREATE OR REPLACE TABLE … AS SELECT` → `load_log` row last | BigQuery has no multi-statement transaction across load jobs. Replacing a table is atomic, so the old data stays until the new data is complete. |
| DB user/password from `.env` | Service account `deng-pipeline` with least-privilege roles, key in gitignored `secrets/` | Separate, revocable identity for the pipeline. |
| No physical design | Fact partitioned by year, clustered by route + passenger. Aggregate clustered by route | Matches the main filters (time window, route, passenger). See below. |
| 9 quality checks | 11 checks (+ staging record-id uniqueness, + leg-key completeness) | Catch problems one layer earlier. |
| No unit tests | `tests/` (stdlib `unittest`) for the NDJSON conversion and validation | These are the two places where our own Python code parses source data. |

## 4. Repository structure

```
├── docs/                     # v0.2 architecture (PNG + Mermaid), v1.0 code map, acceptance evidence
├── terraform/                # GCS bucket, BigQuery datasets, service account + IAM (see terraform/README.md)
├── docker-compose.yml        # postgres, airflow-init, airflow on network "deng"
├── .env.example              # all settings (copy to .env), GCP project + bucket for the cloud DAG
├── secrets/                  # service-account key sa.json (gitignored, created in setup step 4)
├── initdb/01_init.sh         # first Postgres start: airflow DB + raw/staging/mart schemas
├── dags/
│   ├── flights_pipeline_gcp.py  # FINAL: cloud DAG, GCS + BigQuery (paused until you unpause it)
│   └── flights_pipeline.py      # local DAG, PostgreSQL (v0.2)
├── pipeline/                 # modular ingestion & processing code (plain Python)
│   ├── config.py             #   source URLs + expectations (columns, row ranges)
│   ├── gcs.py                #   cloud: download into memory -> GCS, NDJSON conversion, SHA-256
│   ├── bq.py                 #   cloud: raw loads, load_log, runs sql_bq/, 11 quality checks
│   ├── validate.py           #   schema + row-count check before loading (shared by both DAGs)
│   ├── extract.py            #   local: download -> landing volume, SHA-256
│   ├── load_raw.py           #   local: full load into raw.*, one transaction, load_log
│   ├── transform.py          #   local: runs sql/<layer>/*.sql in one transaction
│   ├── quality.py            #   local: data-quality checks on the result
│   └── db.py                 #   local: Postgres connection from env variables
├── sql_bq/                   # BigQuery SQL (staging + mart, partitioning/clustering)
├── sql/                      # PostgreSQL SQL
│   ├── staging/              #   cleaning, typing, airport resolution
│   └── mart/                 #   star schema + aggregate
└── tests/                    # unit tests (stdlib unittest), run inside the Airflow container
```

## 5. Setup & run

**Prerequisites (both pipelines):** Docker with Compose v2 (Docker Desktop, OrbStack, or Docker Engine), ~3 GB free disk,
ports `8080` and `5432` free (otherwise change them in `.env`). Internet access to GitHub and ourairports.

### 5a. Cloud setup (final pipeline)

**Additionally:** a Google Cloud project with billing enabled, on which your account can enable APIs
and create service accounts (e.g. *Owner*). [gcloud CLI](https://cloud.google.com/sdk/docs/install)
and [Terraform](https://developer.hashicorp.com/terraform/install) ≥ 1.5. Expected cost: a few cents
at most (see [costs](#security-costs-and-teardown)).

```bash
# 1. Clone
git clone https://github.com/LittleBigFatFish/deng_project.git
cd deng_project

# 2. Log in to Google Cloud (Terraform uses the second login)
gcloud auth login
gcloud auth application-default login

# 3. Create the infrastructure: bucket, datasets raw/staging/mart, service account, IAM
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
#    edit terraform/terraform.tfvars: your project id and a globally unique bucket name
terraform -chdir=terraform init
terraform -chdir=terraform apply          # review the plan, type "yes"

# 4. Create the service-account key in secrets/ (gitignored, never committed)
mkdir -p secrets
eval "$(terraform -chdir=terraform output -raw create_key_command)"

# 5. Configure Airflow
cp .env.example .env
#    edit .env: GCP_PROJECT_ID = your project id, GCS_BUCKET = terraform output bucket_name

# 6. Start Airflow
docker compose up -d                      # first start pulls images (~1-2 min)
docker compose ps                         # wait until airflow shows "(healthy)"

# 7. Run the cloud DAG (it is created paused on purpose)
docker compose exec airflow airflow dags unpause flights_pipeline_gcp
docker compose exec airflow airflow dags trigger flights_pipeline_gcp
```

The run takes about 1 minute. Follow it at http://localhost:8080 → `flights_pipeline_gcp` → *Grid*
(login `admin` / `admin` from `.env`), then continue with [cloud verification](#6a-cloud-verification).

> **Linux only:** the Airflow container runs as UID 50000 and must be able to read the key.
> `gcloud` creates it as `0600`, owned by you, so the task logs say the key file is missing.
> Fix: `chmod 755 secrets && chmod 644 secrets/sa.json`. Docker Desktop and OrbStack on macOS and
> Windows map file ownership, so no change is needed there.

**Unit tests** (NDJSON conversion and file validation, run inside the Airflow container):
```bash
docker compose exec airflow python -m unittest discover -s tests -v    # 9 tests, OK
```

### 5b. Local setup (PostgreSQL pipeline)

No Google Cloud account is needed. This is the v0.2 pipeline, kept for local development.

```bash
git clone https://github.com/LittleBigFatFish/deng_project.git
cd deng_project
cp .env.example .env          # local defaults work as-is
docker compose up -d          # first start pulls images (~1-2 min)
docker compose ps             # wait until airflow shows "(healthy)", ~1 min
```

- **Airflow UI:** http://localhost:8080 — login `admin` / `admin` (from `.env`)
- The DAG `flights_pipeline` is **unpaused automatically** and runs once for the latest weekly interval right after startup (~1 min).
- To start a run manually: UI → `flights_pipeline` → ▶ *Trigger DAG*, or
  ```bash
  docker compose exec airflow airflow dags trigger flights_pipeline
  ```

**Stop / reset**
```bash
docker compose down        # stop, keep data
docker compose down -v     # stop and delete all data (fresh start)
```

## 6. Verification

### 6a. Cloud verification

Unpausing starts a run for the latest weekly interval and the manual trigger queues a second run
(`max_active_runs=1`), so step 7 already gives you a first load **and** a rerun.

**1 — All tasks green.** UI → `flights_pipeline_gcp` → *Grid*: 9 tasks, all *success*, for both runs.
```bash
docker compose exec airflow airflow dags list-runs -d flights_pipeline_gcp
```

**2 — Quality checks.** UI → task `quality_checks` → *Logs*: 11 lines `PASS ...`, each with the
measured value and the accepted range, e.g. `PASS airport resolution rate >= 99 % of code references 99.83 [99..100]`.

**3 — Files in the lake.**
```bash
gcloud storage ls --recursive gs://<your-bucket>/
```
Per run date: `landing/airports/<date>/airports.csv`, `landing/flights/<date>/flights.json`
(the exact originals) and `raw/flights/<date>/flights.ndjson` (the load-ready conversion).

**4 — Data in BigQuery.** Run in the [BigQuery console](https://console.cloud.google.com/bigquery) or with
`bq --project_id=<your-project> query --use_legacy_sql=false '<query>'`. Unqualified dataset names
(`raw.`, `mart.`) resolve to your project.

```sql
-- row counts per layer: same numbers as the PostgreSQL pipeline
SELECT 'raw.flights' AS tbl, COUNT(*) AS n FROM raw.flights
UNION ALL SELECT 'raw.airports', COUNT(*) FROM raw.airports
UNION ALL SELECT 'staging.flight_passengers', COUNT(*) FROM staging.flight_passengers
UNION ALL SELECT 'mart.fact_passenger_leg', COUNT(*) FROM mart.fact_passenger_leg
UNION ALL SELECT 'distinct flight legs', COUNT(DISTINCT leg_key) FROM mart.fact_passenger_leg;
```
Expected: `raw.flights` 5001 · `raw.airports` ~86,500 · staging 5001 · fact 5001 · flight legs 1491.

```sql
-- use-case query: most frequent routes
SELECT d.airport_name AS departure, a.airport_name AS arrival, SUM(r.flight_legs) AS legs
FROM mart.agg_route_month r
JOIN mart.dim_airport d ON d.airport_key = r.dep_airport_key
JOIN mart.dim_airport a ON a.airport_key = r.arr_airport_key
GROUP BY 1, 2 ORDER BY legs DESC LIMIT 5;
```
Expected top route: Palm Beach (*President Donald J. Trump International Airport*) → Teterboro, 141 legs.

```sql
-- idempotency: the second run skipped both loads (same SHA-256 as the last successful load)
SELECT source, run_id, status, row_count, loaded_at FROM raw.load_log ORDER BY loaded_at;

-- physical design: 21 yearly partitions (1995..2015) with 5001 rows in total
SELECT partition_id, total_rows
FROM mart.INFORMATION_SCHEMA.PARTITIONS
WHERE table_name = 'fact_passenger_leg' ORDER BY partition_id;

-- clustering columns: fact = dep, arr, passenger; aggregate = dep, arr
SELECT table_name, column_name, clustering_ordinal_position
FROM mart.INFORMATION_SCHEMA.COLUMNS
WHERE clustering_ordinal_position IS NOT NULL
ORDER BY table_name, clustering_ordinal_position;
```

**5 — Same result as the local pipeline.** If you also ran [5b](#5b-local-setup-postgresql-pipeline),
the row-count and top-route queries return identical numbers in PostgreSQL ([6b](#6b-local-verification))
and BigQuery. The BigQuery SQL in `sql_bq/` is a translation of `sql/` with the same grains and rules.

### 6b. Local verification

**1 — All tasks green.** UI → `flights_pipeline` → *Grid*: 9 tasks, all *success*. Or:
```bash
docker compose exec airflow airflow dags list-runs -d flights_pipeline
```

**2 — Data is loaded and queryable.**
```bash
docker compose exec postgres psql -U deng -d deng
```
```sql
-- row counts per layer
SELECT 'raw.flights' AS tbl, COUNT(*) FROM raw.flights
UNION ALL SELECT 'raw.airports', COUNT(*) FROM raw.airports
UNION ALL SELECT 'staging.flight_passengers', COUNT(*) FROM staging.flight_passengers
UNION ALL SELECT 'mart.fact_passenger_leg', COUNT(*) FROM mart.fact_passenger_leg
UNION ALL SELECT 'flight legs', COUNT(DISTINCT leg_key) FROM mart.fact_passenger_leg;
```
Expected: `raw.flights` 5001 · `raw.airports` ~86,000 · `staging.flight_passengers` 5001 · `fact_passenger_leg` 5001 · flight legs 1491.

```sql
-- use-case query: most frequent routes
SELECT d.airport_name AS departure, a.airport_name AS arrival, SUM(r.flight_legs) AS legs
FROM mart.agg_route_month r
JOIN mart.dim_airport d ON d.airport_key = r.dep_airport_key
JOIN mart.dim_airport a ON a.airport_key = r.arr_airport_key
GROUP BY 1, 2 ORDER BY legs DESC LIMIT 5;
```
Expected top route: Palm Beach (shown under its current name *President Donald J. Trump International Airport*) → Teterboro, 141 legs.

```sql
-- flights per year
SELECT dd.year, COUNT(DISTINCT f.leg_key) AS legs
FROM mart.fact_passenger_leg f JOIN mart.dim_date dd ON dd.date_key = f.date_key
GROUP BY dd.year ORDER BY dd.year;

-- load history (shows full loads and skipped unchanged files)
SELECT source, run_id, status, row_count, loaded_at FROM raw.load_log ORDER BY loaded_at;
```

**3 — Data-quality checks.** UI → task `quality_checks` → *Logs*: 9 lines `PASS ...`.

**4 — Rerun & backfill.**
```bash
# rerun: trigger again -> loads are skipped (same SHA-256), tables rebuilt, same counts
docker compose exec airflow airflow dags trigger flights_pipeline

# backfill a past weekly interval (@weekly = Sundays 00:00 UTC)
docker compose exec airflow airflow dags backfill -s 2026-09-06 -e 2026-09-06 flights_pipeline
docker compose exec airflow ls /opt/airflow/landing/flights   # one folder per run date
```
In the UI, any single task can be rerun with *Clear*; downstream tasks rerun automatically.

## 7. Design decisions

The decisions apply to both DAGs. Where the cloud DAG implements one differently, it is marked **cloud**.

### Ingestion: full load, weekly, fail loud
- **Full instead of incremental load.** `flights.json` is a closed historic dataset: there are no new rows to pick up incrementally. `airports.csv` has no reliable "last changed" field. Both files are small (seconds to load), so a full reload is the simplest correct option.
- **Weekly schedule.** The flight logs never change, the airport reference changes rarely (code renames). Weekly keeps the reference fresh at negligible cost. A daily schedule would only produce "skipped_unchanged" entries.
- **Idempotent.** Each raw load runs `DROP/CREATE + COPY + log entry` in **one transaction**: either the new data is fully there, or the old data is untouched. If the file's SHA-256 equals the last successful load, the reload is skipped. Staging and mart tables are rebuilt from scratch in one transaction per layer. Running the DAG twice gives the same result.
  **Cloud:** BigQuery load jobs cannot join a transaction. The file is loaded into a scratch table first, then `CREATE OR REPLACE TABLE raw.<source> AS SELECT …` swaps it in atomically, and the `load_log` row is written last. A failed load therefore leaves the old table untouched. The skip additionally requires the raw table to exist. Staging and mart use `CREATE OR REPLACE` per table.
- **Failure behaviour.**
  - Network/HTTP errors → task fails → **3 retries with exponential back-off**.
  - Downloads are written to a `.part` file and renamed only when complete. **Cloud:** the response is held in memory and uploaded to GCS only after the download finished.
  - **Validation before loading:** required columns present, row count within expected range (flights 4,500–6,000; airports 70,000–150,000). A truncated or changed file fails here and never replaces good data.
  - `quality_checks` has **no retries**: a failed check is a data problem, not a transient error.
  - `max_active_runs=1`, because all runs rebuild the same tables.
- **Backfills.** `catchup=False`, so starting the stack does not create dozens of past runs. Past intervals can be run explicitly with `airflow dags backfill`, each run stores its download under its own run date. *Limitation:* the sources only offer their current version, so a backfill re-loads today's file: it does not recreate historic snapshots.

### Storage layers
| Layer | Local (PostgreSQL) | Cloud | Why |
|---|---|---|---|
| `landing` | Docker volume | GCS `landing/<source>/<date>/` (+ `raw/flights/<date>/*.ndjson`) | exact input of each run, re-loadable without network |
| `raw` | schema, all columns `TEXT` | dataset, all columns `STRING` | source 1:1 + `_run_id`, `_loaded_at`, `load_log`: a bad value can never break the load, typing happens later |
| `staging` | schema | dataset | typed, cleaned, airports resolved: one place for all cleaning rules |
| `mart` | schema | dataset, fact partitioned + clustered | star schema + aggregate: what users query |

### Transformations (and how they support the use case)
| Transformation | Where (`sql/` and `sql_bq/`) | Supports |
|---|---|---|
| Normalise codes (trim, upper), resolve to reference airport via IATA/ICAO/FAA/alias | `staging/03`, `staging/04` | routes need readable names, countries and coordinates, without the PBI alias 26 % of code references would be lost |
| Type columns (date, int, boolean), placeholder names → NULL | `staging/04` | correct time-based analysis and counts |
| `leg_key` = hash(date, aircraft, route, flight no.) | `staging/04` | "number of flights" (1,491) instead of passenger rows (5,001) |
| Great-circle distance per leg | `mart/05` | distance flown per route/aircraft/period |
| Star schema | `mart/01–05` | flexible slicing by time, route, aircraft, passenger |
| `agg_route_month` | `mart/06` | answers the main question directly: route frequency over time |

### Data model (grain of every mart table)
| Table | One row = | Key |
|---|---|---|
| `fact_passenger_leg` | one passenger entry on one flight leg (= one source record) | `record_id` |
| `dim_date` | one calendar day | `date_key` |
| `dim_airport` | one airport used in the logs | `airport_key` (OurAirports ident) |
| `dim_aircraft` | one tail number + model combination | `aircraft_key` |
| `dim_passenger` | one passenger name as recorded (`0` = unknown) | `passenger_key` |
| `agg_route_month` | one month × departure × arrival airport | — |

Count flights with `COUNT(DISTINCT leg_key)`, passenger entries with `COUNT(*)`.

### Data-quality checks (`pipeline/quality.py`, `pipeline/bq.py`)
Row count plausible · every raw record reaches the fact table · no duplicate keys · no missing dates ·
dates within 1990–2020 · ≥ 99 % of airport codes resolved · referential integrity fact → dim_airport ·
every row has an aircraft · aggregate sums match the fact table.

The cloud DAG runs the same rules via `pipeline/bq.py` and adds staging record-ID
uniqueness and fact leg-key completeness. Logs report the measured value and accepted
range for each rule. Any failure fails the quality task.

### Security, costs and teardown

**Security**
- **Own identity for the pipeline.** Airflow authenticates as the service account `deng-pipeline`,
  not as a person. Its roles are scoped as tightly as BigQuery allows:
  `storage.objectAdmin` on the lake bucket only, `bigquery.dataEditor` on the three datasets only,
  `bigquery.jobUser` on the project (runs jobs, grants no data access by itself). Details in
  [`terraform/README.md`](terraform/README.md).
- **The key never enters Git or Terraform state.** It is created with `gcloud` instead of Terraform
  because Terraform would store it in plain text in `terraform.tfstate`. `secrets/`, `.env`,
  `terraform.tfvars` and `*.tfstate` are gitignored. The key is mounted read-only into the container.
- **The bucket cannot become public.** `public_access_prevention = enforced` and uniform bucket-level
  access (IAM only, no per-object ACLs).
- **Nothing project-specific is hardcoded.** Project, bucket and region come from `terraform.tfvars`
  and `.env`. BigQuery values such as the run ID and the SHA-256 are passed as query parameters, not
  formatted into SQL.

**Costs.** One run moves ~17 MB into GCS and scans a few MB in BigQuery. Storage and queries stay far
inside the BigQuery free tier (10 GB storage, 1 TB queries per month), and GCS storage costs
fractions of a cent per month. A weekly schedule adds ~17 MB of landing files per week.

**Teardown** (removes everything this project created in your GCP project):
```bash
docker compose down -v                    # stop Airflow + Postgres, delete local volumes
terraform -chdir=terraform destroy        # bucket incl. files, datasets incl. tables, service account, IAM
rm secrets/sa.json                        # the key is invalid once the service account is gone
```
The APIs enabled by Terraform stay enabled (`disable_on_destroy = false`) so that `destroy` never
breaks other resources in a shared project. They cost nothing when unused.

## 8. Known limitations
- **3 airport codes stay unresolved** (`W47`, `ZORRO`, `SBGK` — private strips or invalid codes; 17 of 10,002 references). They keep `NULL` airport keys and no distance.
- **Passenger identity is a name string.** Spelling variants of the same person count as different passengers; unnamed people (`Female (1)`) are not linked across flights — on purpose.
- **Leg key heuristic:** two legs on the same day with same aircraft, route and *missing* flight number collapse into one leg.
- **Alias table is manual** and must be extended if new unmatched codes appear (the quality check would fail first).
- **Backfills reload the current source version**, not historic snapshots (sources are not versioned).
- **`airflow standalone`** runs scheduler, web server and triggerer in one container — fine for local development, not for production.
- **Secondary source:** transcribed from handwriting; no licence is stated on the GitHub repository.
- **Cloud refresh consistency.** BigQuery replaces one table at a time. A partial run can leave tables
  from different runs until recovery. Run one scheduler per cloud deployment.
- **Cloud landing retention.** A re-extraction for the same logical date can overwrite that date's files.
- **Runtime deployment.** The final pipeline uses a locally hosted Compose scheduler and cloud storage
  and compute. Scheduled runs require that scheduler and its cloud credentials to be available.
- **Long-lived key file.** The service-account key is a file that does not expire. In production we would
  run Airflow inside GCP (e.g. Cloud Composer) and use Workload Identity, so no key file exists at all.
- **Partitioning is designed, not needed yet.** At 5,001 rows BigQuery scans the whole table
  in any case and every partition is far below the size where pruning pays off. The design targets the
  query pattern (time windows, routes) and would matter if more flight records were added.
- **Hash skip is based on the source file.** A raw load is skipped when the downloaded file's SHA-256
  is unchanged. If we change the conversion code (e.g. NDJSON mapping), the raw table is only rebuilt
  after deleting it or its last `load_log` entry.
- **Local defaults are for development.** Airflow `admin` / `admin` and the Postgres port are exposed on
  all host interfaces. Change the passwords in `.env` on shared machines.

## 9. Project plan
| Week | Milestone | Status |
|---|---|---|
| W3 | Pitch: README, use case, Architecture v0.1 | ✅ |
| W6/7 | Local pipeline: ingestion → Postgres, Airflow, Docker Compose, transformations — Architecture v0.2 | ✅ |
| W13/14 | Terraform (GCS bucket + BigQuery datasets), cloud ingestion, BigQuery models with partitioning/clustering, final architecture — v1.0 | ✅ (acceptance evidence: [`docs/acceptance.md`](docs/acceptance.md)) |

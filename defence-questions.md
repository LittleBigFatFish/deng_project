# Final defence — likely questions & short answers (Team 12)

Rule: if you don't know, don't invent. Say "I'm not sure, I'd reason it like this…" and think out loud.
Both of us must be able to explain **every** part, not only our own.

---

## 1. Big picture

**What is your product?**
The curated star schema in BigQuery (`mart`): `fact_passenger_leg`, 4 dimensions, `agg_route_month`.
Users: researchers / journalists analysing travel patterns with SQL. The pipeline is the factory, the mart is the product.

**Explain the pipeline in one sentence.**
Weekly, Airflow downloads `flights.json` and `airports.csv` into a GCS bucket, validates them, loads them
into BigQuery `raw`, builds `staging` and `mart` with SQL and runs 11 quality checks.

**What changed since the midterm?**
Terraform, GCS lake, BigQuery instead of Postgres, in-memory extract, NDJSON, atomic swap instead of
transaction, partitioning/clustering, 11 checks, 9 unit tests, new DAG `flights_pipeline_gcp`.
(Details: `whats-new-since-midterm.md`.)

**Where does what live?**
Data (bucket + BigQuery) in Google Cloud, Zurich. Airflow in Docker on the laptop: scheduler, UI, logs.
Airflow metadata (runs, task states) in a separate `airflow` database in the local Postgres container.
`raw.load_log` is ours and lives in BigQuery.

**Is there a dashboard?**
No. Required output is "curated data usable for analysis" — the queryable mart. A BI tool like Looker
Studio could connect directly; out of scope.

**What does one row in each table mean (grain)?**
- `fact_passenger_leg`: one passenger entry on one flight leg (= one source record), key `record_id`
- `dim_date`: one day · `dim_airport`: one airport · `dim_aircraft`: tail number + model · `dim_passenger`: one name as recorded (`0` = unknown)
- `agg_route_month`: one month × departure × arrival airport
- Flights = `COUNT(DISTINCT leg_key)` (1,491), passenger entries = `COUNT(*)` (5,001)

---

## 2. Terraform & cloud

**What does Terraform create?** 3 APIs, the bucket (lake), datasets `raw`/`staging`/`mart`, service account
`deng-pipeline`, its permissions. Files: `versions.tf`, `variables.tf`, `main.tf`, `outputs.tf`.

**Why is the key not created by Terraform?** Terraform stores everything in `terraform.tfstate` in plain text.
The key is made with `gcloud` (command from the `create_key_command` output), lives in gitignored `secrets/`.

**What are outputs for?** The "receipt": bucket name for `.env`, SA email, the ready-made key command.

**Least privilege — explain.** `storage.objectAdmin` only on our bucket, `bigquery.dataEditor` only on our
3 datasets, `bigquery.jobUser` on the project.

**Why is `jobUser` project-wide? Too broad?** BigQuery only grants it at project level. It allows running
jobs but gives **no data access** — data access is limited to our datasets.

**What's a bucket?** File storage in GCS (no tables). Name globally unique. No real folders: `landing/…` is
just part of the file name.

**Where is `landing/` defined?** In code, `pipeline/gcs.py:77`: `landing/{source}/{run_date}/{filename}`.
Terraform only creates the empty bucket. In production a Terraform lifecycle rule could delete old `landing/` files.

**Where does the state file live? Problem?** Locally on Aleks's laptop. In a team you'd use a remote
backend (GCS bucket) with locking, so two people can't apply at the same time.

**How do you tear it down?** `docker compose down -v`, `terraform destroy` (bucket + files, datasets +
tables, SA), delete `secrets/sa.json`. APIs stay on (`disable_on_destroy = false`).

**What does it cost?** Cents. ~17 MB per run in GCS, a few MB scanned in BigQuery, far inside the free tier.

**What if the key leaks?** Delete it (`gcloud iam service-accounts keys delete`), create a new one. Damage is
limited to our bucket and datasets. In production: Workload Identity, no key file at all.

---

## 3. Ingestion

**Full or incremental? Why?** Full. `flights.json` is closed/historic (no new rows), `airports.csv` has no
reliable change timestamp, both small (seconds).

**Why weekly?** Flights never change, airports rarely (code renames). Daily would only produce skips.

**Where does the download go?** Into memory, then directly to GCS. No local file — required by the assignment.

**Why `landing/` and `raw/` in the bucket?** `landing/` = exact original (traceability, hash, reloadable).
`raw/flights/…ndjson` = load-ready conversion for BigQuery.

**What is NDJSON and why?** One JSON object per line. BigQuery can't load the `{"headers","rows"}` shape.
Converted in the extract task, in memory (`json_table_to_ndjson`, `gcs.py:44`). Empty values → `null`.
Airports CSV loads directly from `landing/`.

**What does validation check?** Required columns present, row count in range (flights 4,500–6,000; airports
70,000–150,000). Runs on the original **before** loading. Bad file never reaches raw.

**What if the source changes its columns / returns half the rows?** Validation fails, task fails, old data untouched.

---

## 4. Loading & idempotency

**What's a transaction?** Several steps that happen all-or-nothing. Like a bank transfer: debit and credit
both happen or neither. On error: rollback.

**Why not in BigQuery?** BigQuery load jobs can't be part of a transaction. So: load into scratch table
`raw._tmp_<source>` → `CREATE OR REPLACE TABLE raw.<source> AS SELECT …` (atomic swap) → write
`load_log` last. Failure = old table untouched. ("Build the new house next door, move in when finished.")
Code: `bq.load_raw`, `pipeline/bq.py:132`.

**Does the data go through Airflow?** No. `load_table_from_uri` tells BigQuery to pull the file directly from GCS.

**When is a load skipped?** SHA-256 equals the last `loaded` entry **and** the table exists → `skipped_unchanged`.

**Is the pipeline idempotent? Prove it.** Rerun → both loads `skipped_unchanged`, every table rebuilt with
`CREATE OR REPLACE`, same counts. Run IDs in `docs/acceptance.md`. Real-world: airports was reloaded when
OurAirports published a new file (hash changed).

**Weakness of the hash skip?** It hashes the **source** file. If we change our conversion code, raw is only
rebuilt after deleting the table or its last `load_log` entry.

**Why all STRING in raw?** Raw = source 1:1, a bad value can never break the load. Typing happens in staging.

---

## 5. Transformations & BigQuery vs Postgres

**Why two SQL folders?** Different dialects, and BigQuery is a different kind of system (distributed,
columnar, no indexes, no primary keys, no load transactions). Logic and grain are identical.

**Examples of translation?** `DISTINCT ON` → `QUALIFY ROW_NUMBER()`, `GENERATE_SERIES` →
`GENERATE_DATE_ARRAY`, `ISODOW` → `FORMAT_DATE('%u')`, `RADIANS` → `ACOS(-1)/180`, `CONCAT_WS` → `ARRAY_TO_STRING`.

**What was the hardest part?** The **silent** differences (wrong numbers, no error):
- NULLs in the `leg_key` hash (`CONCAT_WS` skips NULLs → `ARRAY_TO_STRING` does the same)
- `MD5` returns bytes in BigQuery → `TO_HEX(MD5(…))`
- NULL sort order (Postgres last, BigQuery first) → explicit `NULLS LAST`, otherwise aircraft keys shift
- `''` vs `NULL` for 118 flight numbers → fixed in NDJSON conversion

**How do you know BigQuery is correct?** Compared with Postgres on 19 measures. All matched, including all
1,491 leg-key hashes.

**Why `CAST` and not `SAFE_CAST`?** `SAFE_CAST` silently turns bad data into NULL. We want a loud failure.

**No primary keys in BigQuery — how do you ensure uniqueness?** Quality checks: no duplicate `record_id` in staging and fact.

**What is `leg_key`? Why MD5? Collisions?** Hash of date, aircraft, route, flight number = one flight.
MD5 is an identifier here, not security. Collision at 1,491 values practically impossible, and the duplicate check would catch it.

**Main data-quality problems of the source?** `PBI` renamed to `DJT` (2,561 of 10,002 references would fail
→ alias table), mixed code systems (IATA/ICAO/FAA), "unique ID" not unique, same tail number for different
aircraft (key = tail + model), typos from handwriting, placeholder names (`? ?` → NULL).

**Unresolved airports?** 3 codes (`W47`, `ZORRO`, `SBGK`), 17 of 10,002 references. Resolution 99.83 %.

---

## 6. Partitioning & clustering

**Where is it defined?** Only in BigQuery SQL:
- `sql_bq/mart/05_fact_passenger_leg.sql:12–13`:
  `PARTITION BY DATE_TRUNC(date_key, YEAR)` · `CLUSTER BY dep_airport_key, arr_airport_key, passenger_key`
- `sql_bq/mart/06_agg_route_month.sql:7`: `CLUSTER BY dep_airport_key, arr_airport_key`, no partitioning

**Partition vs cluster — difference?** Partition = table split into separate chunks (here: one per year);
a `WHERE` on the year only reads matching chunks (pruning). Cluster = rows sorted by columns inside each
partition; filters on those columns read fewer blocks.

**Why yearly, not daily?** 5,001 rows over 21 years. Daily → ~7,000 almost empty partitions. Yearly matches
how researchers filter (periods). Result: 21 partitions, 1995–2015.

**Why that cluster order?** Route filters (departure, then arrival) are the main use case; passenger lookups third.
Order matters: clustering helps most for the first column.

**Does it bring anything at 5,001 rows?** Honestly: no. BigQuery scans it all anyway. It's designed for
the query pattern and would pay off with more data. Listed as a limitation.

**Why is the aggregate not partitioned?** Tiny table; clustering by route is enough.

**How do you verify it?** `mart.INFORMATION_SCHEMA.PARTITIONS` (21 rows) and `INFORMATION_SCHEMA.COLUMNS`
(`clustering_ordinal_position`). Queries in README 6a.

**Replaces what in Postgres?** Indexes. BigQuery has no indexes.

---

## 7. Orchestration (Airflow)

**Where is the cloud pipeline defined?** `dags/flights_pipeline_gcp.py` (72 lines). It only wires tasks;
the work is in `pipeline/gcs.py` and `pipeline/bq.py`.

**Task order?** Per source: `extract → validate → load_raw` (2 chains in parallel) → both must succeed →
`build_staging → build_mart → quality_checks`.

**Settings?** `@weekly` (Sunday 00:00 UTC), `catchup=False`, `max_active_runs=1`, starts paused,
3 retries with exponential backoff, `quality_checks` with `retries=0`.

**Why no retries for quality checks?** A failed check is a data problem, not a network hiccup. Retrying gives the same result.

**When is it triggered?** Automatically every Sunday if unpaused and Docker is running, or manually
(`airflow dags trigger` / ▶ in the UI). Terraform is run by hand once, never by Airflow.

**What happens on unpause?** One run for the last finished week (`catchup=False`), not all missed weeks.

**What if flights loads but airports fails?** Airports retries 3×. If still failing, the run stops before
staging. Mart stays at the old consistent state.

**What if two runs start at once?** `max_active_runs=1`: the second waits.

**What if a quality check fails?** Task fails after 1 attempt, run is `failed`. Read the log (shows value
and allowed range), fix, *Clear* the task → reruns. Tested for real (`docs/acceptance.md`, section 6).

**Is a rerun safe?** Yes: hash skip + every table replaced, never appended.

**Backfills — how do they work?** Run the DAG for past weekly slots:
`airflow dags backfill -s 2026-11-01 -e 2026-11-22 flights_pipeline_gcp`. Each run uses its logical date as
the bucket folder, runs one after another (`max_active_runs=1`).

**Backfill limitation?** Sources aren't versioned → a backfill for 1 Nov loads **today's** file, usually
`skipped_unchanged`. Same date twice overwrites `landing/<date>/`.
Bonus: `flights.json` is on GitHub → could fetch the commit valid at `ds` for real historic snapshots.

**What if the laptop is off?** Data in BigQuery stays queryable. Only the weekly refresh doesn't happen.

**Where does Airflow store its state?** Metadata in DB `airflow` in the local Postgres container (volume
`deng_pgdata`); task logs inside the Airflow container (no volume → lost if the container is recreated).

**How would you run Airflow in the cloud?** Cloud Composer (managed Airflow) via Terraform; DAGs deployed to
Composer's GCS bucket by CI/CD; workers run as our SA → no key file. Costs hundreds per month for 35 s of
work per week → for our size a small VM with Docker Compose would be the sensible middle ground.

**Why `airflow standalone`?** One container for scheduler, UI, triggerer — fine for dev, not production.

---

## 8. Quality & testing

**Which checks?** 11: row count plausible, every raw record reaches fact, no duplicate record ids (fact and
staging), no missing dates, dates 1990–2020, airport resolution ≥ 99 %, referential integrity fact → dim_airport,
every row has an aircraft, aggregate sums match fact, no fact rows without leg key.

**Why ≥ 99 % and not 100 %?** 3 codes are genuinely unresolvable (private strips / invalid). 100 % would always fail.

**What's tested by unit tests?** 9 tests: NDJSON conversion (column names, empty → null, umlauts, broken
format) and validation (missing column, truncated file, unparseable, quoted newlines in CSV).

**Why only those?** That's where our own Python code parses source data. The SQL is verified by the quality
checks and the Postgres comparison.

**Why `unittest` and not pytest?** pytest isn't in the Airflow image; stdlib needs no extra install.

**Did you test reproducibility?** Johan ran a clean clone from GitHub. Found a Linux key-permission bug
(container user UID 50000 couldn't read the key) → fixed, documented in README 5a.

---

## 9. Limitations & "what would you do differently?"

- Long-lived key file → Workload Identity
- Airflow on a laptop → Cloud Composer / VM
- Terraform state local → remote backend in GCS
- Partitioning has no benefit at this size
- Hash skip ignores changes in our own conversion code
- Backfills can't recreate history; same-date reruns overwrite `landing/`
- BigQuery replaces tables one by one → a half-failed run can mix old/new tables until recovered
- Passenger = name string (spelling variants count separately); leg-key heuristic can merge two legs without flight number
- Manual alias table; secondary source transcribed from handwriting

---

## 10. Team & process

**Who did what?** Aleks: Terraform, GCS ingestion, BigQuery raw loads, SQL translation and Postgres
comparison. Johan: quality checks in BigQuery, cloud DAG, clean-clone acceptance, documentation. Both:
README, local pipeline (midterm).

**Did you use AI?** Yes, for implementation and documentation support (allowed, section 1.3). We're
responsible for the result and can explain every part.

**Biggest thing you learned?** Translating SQL is easy; proving two systems produce identical results is
the real work. And: test failure paths on purpose, not only the happy path.

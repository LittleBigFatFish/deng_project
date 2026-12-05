# Terraform — cloud infrastructure

`docker-compose.yml` describes the **local** services (Postgres, Airflow) and `docker compose up`
creates them. This folder does the same for the **cloud** part: it describes the Google Cloud
resources the pipeline needs, and `terraform apply` creates them in a GCP project.

| Local (midterm)                     | Cloud (final)                                   |
|-------------------------------------|-------------------------------------------------|
| `landing/` Docker volume            | GCS bucket (data lake: `landing/`, `raw/`)      |
| Postgres schemas `raw`, `staging`, `mart` | BigQuery datasets `raw`, `staging`, `mart` |
| DB user/password from `.env`        | Service account `deng-pipeline` + key in `secrets/` |
| `docker compose up` / `down -v`     | `terraform apply` / `terraform destroy`         |

## Files

| File | Purpose |
|------|---------|
| `versions.tf` | Required Terraform version and the Google provider (the plugin that talks to the GCP API). |
| `variables.tf` | Inputs: `project_id`, `region` (default `europe-west6`), `bucket_name`. Nothing project-specific is hardcoded. |
| `main.tf` | The resources: enabled APIs, bucket, 3 datasets, service account and its permissions. |
| `outputs.tf` | Values printed after `apply` (bucket name, SA email, command to create the key). |
| `terraform.tfvars.example` | Template for your own values. Copy to `terraform.tfvars` (gitignored). |
| `.terraform.lock.hcl` | Pins the exact provider version so everybody gets the same one. Committed on purpose. |

Generated and **never committed**: `.terraform/` (downloaded provider), `terraform.tfstate`
(Terraform's record of what it created), `terraform.tfvars` (your values).

## Permissions of the pipeline service account (least privilege)

| Role | Scope | Why |
|------|-------|-----|
| `roles/storage.objectAdmin` | the lake bucket only | upload source files, read them for BigQuery loads |
| `roles/bigquery.dataEditor` | the 3 datasets only | create/replace tables |
| `roles/bigquery.jobUser` | project | run load and query jobs (grants no data access by itself) |

The service-account **key is not created by Terraform**: it would be stored in plain text in
`terraform.tfstate`. It is created with `gcloud` instead (command in the `create_key_command` output).

## Usage

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars   # fill in your project id and a unique bucket name
terraform init
terraform plan      # shows what would be created, changes nothing
terraform apply
terraform destroy   # removes everything again (bucket contents and tables included)
```

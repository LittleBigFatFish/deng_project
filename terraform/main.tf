# Cloud resources for the flights pipeline:
#   * one GCS bucket = data lake (landing/ = source files as downloaded, raw/ = load-ready files)
#   * three BigQuery datasets = warehouse layers (raw -> staging -> mart), same as in Postgres
#   * one service account that Airflow runs as, with only the permissions it needs
#
# No service-account key is created here on purpose: a key created by Terraform ends
# up in plain text in the state file. Create it with gcloud instead (see README).

locals {
  datasets = toset(["raw", "staging", "mart"])
  apis     = toset(["storage.googleapis.com", "bigquery.googleapis.com", "iam.googleapis.com"])
}

# Enable the APIs so a fresh project works without manual clicks.
# disable_on_destroy = false: `terraform destroy` must not switch off APIs other things may use.
resource "google_project_service" "apis" {
  for_each           = local.apis
  service            = each.value
  disable_on_destroy = false
}

resource "google_storage_bucket" "lake" {
  name                        = var.bucket_name
  location                    = var.region
  uniform_bucket_level_access = true       # permissions via IAM only, no per-object ACLs
  public_access_prevention    = "enforced" # bucket can never be made public by accident
  force_destroy               = true       # course project: `terraform destroy` also removes the files

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_dataset" "layer" {
  for_each                   = local.datasets
  dataset_id                 = each.value
  location                   = var.region
  description                = "Flights pipeline - ${each.value} layer"
  delete_contents_on_destroy = true

  depends_on = [google_project_service.apis]
}

resource "google_service_account" "pipeline" {
  account_id   = "deng-pipeline"
  display_name = "DENG flights pipeline (Airflow)"

  depends_on = [google_project_service.apis]
}

# Least privilege: object read/write on OUR bucket only, not on every bucket in the project.
resource "google_storage_bucket_iam_member" "pipeline_objects" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = google_service_account.pipeline.member
}

# Create/replace tables only in the three pipeline datasets.
resource "google_bigquery_dataset_iam_member" "pipeline_data" {
  for_each   = google_bigquery_dataset.layer
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.pipeline.member
}

# Running query/load jobs is a project-level permission in BigQuery; it grants no data access.
resource "google_project_iam_member" "pipeline_jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.pipeline.member
}

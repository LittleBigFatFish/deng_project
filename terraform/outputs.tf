output "bucket_name" {
  value = google_storage_bucket.lake.name
}

output "datasets" {
  value = sort([for d in google_bigquery_dataset.layer : d.dataset_id])
}

output "service_account_email" {
  value = google_service_account.pipeline.email
}

output "create_key_command" {
  description = "Run once from the repo root to create the key Airflow uses (kept out of Terraform state)."
  value       = "gcloud iam service-accounts keys create secrets/sa.json --iam-account=${google_service_account.pipeline.email}"
}

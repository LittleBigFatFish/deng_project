variable "project_id" {
  description = "GCP project that hosts the pipeline (use your own when reproducing)."
  type        = string
}

variable "region" {
  description = "Location of the bucket and the BigQuery datasets. Both must match, otherwise BigQuery cannot load from the bucket."
  type        = string
  default     = "europe-west6" # Zurich
}

variable "bucket_name" {
  description = "Data lake bucket. Bucket names are globally unique, so pick your own."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9_-]{1,61}[a-z0-9]$", var.bucket_name))
    error_message = "bucket_name must be 3-63 chars: lowercase letters, digits, '-' or '_'."
  }
}

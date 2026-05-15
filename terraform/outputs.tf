output "airflow_service_account_email" {
  description = "Airflow Service Account Email"
  value       = google_service_account.airflow_sa.email
}

output "function_service_account_email" {
  description = "Cloud Function Service Account Email"
  value       = google_service_account.function_sa.email
}

output "bronze_bucket" {
  value = google_storage_bucket.bronze_bucket.name
}

output "silver_bucket" {
  value = google_storage_bucket.silver_bucket.name
}
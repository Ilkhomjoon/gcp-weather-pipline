terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# 1. GCS Buckets (Bronze va Silver paqirlar)
resource "google_storage_bucket" "bronze_bucket" {
  name          = var.bronze_bucket_name
  location      = "US"
  force_destroy = true
}

resource "google_storage_bucket" "silver_bucket" {
  name          = var.silver_bucket_name
  location      = "US"
  force_destroy = true
}

# 2. BigQuery Dataset va Table (Oltin qatlam)
resource "google_bigquery_dataset" "weather_dataset" {
  dataset_id = "weather_data"
  location   = "US"
}

resource "google_bigquery_table" "gold_table" {
  dataset_id          = google_bigquery_dataset.weather_dataset.dataset_id
  table_id            = "weather_gold"
  deletion_protection = false

  schema = <<EOF
[
  {"name": "source_object", "type": "STRING", "mode": "REQUIRED"},
  {"name": "event_time", "type": "TIMESTAMP", "mode": "REQUIRED"},
  {"name": "location_name", "type": "STRING", "mode": "REQUIRED"},
  {"name": "location_lat", "type": "FLOAT", "mode": "NULLABLE"},
  {"name": "location_lon", "type": "FLOAT", "mode": "NULLABLE"},
  {"name": "location_type", "type": "STRING", "mode": "NULLABLE"},
  {"name": "ingested_at_utc", "type": "TIMESTAMP", "mode": "REQUIRED"},
  {"name": "weather_temperature", "type": "FLOAT", "mode": "NULLABLE"},
  {"name": "weather_humidity", "type": "FLOAT", "mode": "NULLABLE"},
  {"name": "weather_windSpeed", "type": "FLOAT", "mode": "NULLABLE"},
  {"name": "weather_cloudCover", "type": "FLOAT", "mode": "NULLABLE"},
  {"name": "weather_precipitationProbability", "type": "FLOAT", "mode": "NULLABLE"}
]
EOF
}

# 3. Secret Manager (API kalit uchun)
resource "google_secret_manager_secret" "api_key" {
  secret_id = "weather_api_key"
  replication {
    auto {}
  }
}

# 4. Service Accounts (IAM - Eng kam huquq qoidasi bilan)
# Cloud Function uchun xizmat akkaunti
resource "google_service_account" "function_sa" {
  account_id   = "weather-function-sa"
  display_name = "Cloud Function Service Account"
}

resource "google_project_iam_member" "function_storage_creator" {
  project = var.project_id
  role    = "roles/storage.objectCreator"
  member  = "serviceAccount:${google_service_account.function_sa.email}"
}

resource "google_project_iam_member" "function_secret_accessor" {
  project = var.project_id
  role    = "roles/secretmanager.secretAccessor"
  member  = "serviceAccount:${google_service_account.function_sa.email}"
}

# Airflow uchun xizmat akkaunti
resource "google_service_account" "airflow_sa" {
  account_id   = "weather-airflow-sa"
  display_name = "Airflow Service Account"
}

resource "google_project_iam_member" "airflow_storage_admin" {
  project = var.project_id
  role    = "roles/storage.objectAdmin"
  member  = "serviceAccount:${google_service_account.airflow_sa.email}"
}

resource "google_project_iam_member" "airflow_bigquery_editor" {
  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.airflow_sa.email}"
}

resource "google_project_iam_member" "airflow_bigquery_jobuser" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.airflow_sa.email}"
}

# 5. Cloud Function uchun kodni arxivlash (ZIP) va saqlash paqiri
resource "google_storage_bucket" "function_source_bucket" {
  name          = "${var.project_id}-function-source"
  location      = "US"
  force_destroy = true
}

# VS Code'dagi "functions" papkasini avtomatik zip qilish
data "archive_file" "function_zip" {
  type        = "zip"
  source_dir  = "../functions" # main.tf turgan joydan bir qadam orqadagi functions papkasi
  output_path = "${path.module}/function-source.zip"
}

resource "google_storage_bucket_object" "function_zip_object" {
  name   = "function-source-${data.archive_file.function_zip.output_md5}.zip"
  bucket = google_storage_bucket.function_source_bucket.name
  source = data.archive_file.function_zip.output_path
}

# 6. Cloud Function Gen2 (Serverless)
resource "google_cloudfunctions2_function" "weather_ingest_function" {
  name        = "weather-ingest-gen2"
  location    = var.region
  description = "Tomorrow.io API dan ob-havoni tortib keluvchi funksiya"

  build_config {
    runtime     = "python311" # Agar boshqa versiya ishlatsang, shuni o'zgartir
    entry_point = "ingest_weather_data" # functions/main.py ichidagi asosiy funksiyang nomi (shunday deb faraz qildim)
    
    source {
      storage_source {
        bucket = google_storage_bucket.function_source_bucket.name
        object = google_storage_bucket_object.function_zip_object.name
      }
    }
  }

  service_config {
    max_instance_count    = 1
    available_memory      = "256M"
    timeout_seconds       = 60
    service_account_email = google_service_account.function_sa.email
    
    environment_variables = {
      BRONZE_BUCKET = var.bronze_bucket_name
    }
    
    # Secret Manager'dan API kalitni xavfsiz chaqirib olish
    secret_environment_variables {
      key        = "API_KEY"
      project_id = var.project_id
      secret     = google_secret_manager_secret.api_key.secret_id
      version    = "latest"
    }
  }
}

# 7. Cloud Scheduler (Budilnik - har 10 daqiqada ishlaydi)
# Avval Budilnikka funksiyani chaqirish (invoke) uchun ruxsat beramiz
resource "google_cloud_run_service_iam_member" "invoker" {
  project  = google_cloudfunctions2_function.weather_ingest_function.project
  location = google_cloudfunctions2_function.weather_ingest_function.location
  service  = google_cloudfunctions2_function.weather_ingest_function.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.function_sa.email}"
}

resource "google_cloud_scheduler_job" "function_trigger" {
  name             = "weather-ingest-trigger"
  description      = "Har 10 daqiqada Cloud Function'ni ishga tushirish"
  schedule         = "*/10 * * * *"
  time_zone        = "UTC"
  attempt_deadline = "320s"

  http_target {
    uri         = google_cloudfunctions2_function.weather_ingest_function.service_config[0].uri
    http_method = "POST"
    
    oidc_token {
      service_account_email = google_service_account.function_sa.email
    }
  }
}
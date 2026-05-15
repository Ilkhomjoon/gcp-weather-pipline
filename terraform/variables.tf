variable "project_id" {
  description = "GCP Project ID"
  type        = string
  default     = "weather-innowise-0512"
}

variable "region" {
  description = "GCP Region"
  type        = string
  default     = "us-central1"
}

variable "bronze_bucket_name" {
  description = "Name of the Bronze bucket"
  type        = string
  default     = "weather-innowise-0512-bronze"
}

variable "silver_bucket_name" {
  description = "Name of the Silver bucket"
  type        = string
  default     = "weather-innowise-0512-silver"
}
# End-to-End Weather Data Pipeline on GCP

This is a production-style, end-to-end data ingestion and transformation pipeline built on Google Cloud Platform (GCP). It automatically extracts real-time weather data, cleanses/validates it, and loads it into a Data Warehouse for analytics.

## Architecture Overview

The pipeline follows the Medallion Architecture (Bronze -> Silver -> Gold) and uses **Terraform** for Infrastructure as Code (IaC).

1. **Source:** Tomorrow.io Weather API.
2. **Ingestion (Bronze):** Cloud Function (Gen2) triggered every 10 mins by Cloud Scheduler. Extracts raw JSON and saves it to GCS (Bronze Bucket).
3. **Processing (Silver):** Apache Airflow DAG processes the last hour's JSONs, flattens, validates (temperature/humidity limits), removes duplicates, and saves a cleaned `.csv` to GCS (Silver Bucket).
4. **Serving (Gold):** Airflow automatically loads the cleaned CSV data into a BigQuery Gold table for BI and reporting.

## Tech Stack
* **Cloud Provider:** Google Cloud Platform (GCP)
* **Infrastructure as Code:** Terraform
* **Orchestration:** Apache Airflow (Local Python Env)
* **Compute/Serverless:** Cloud Functions (Gen2), Cloud Scheduler
* **Storage:** Google Cloud Storage (GCS)
* **Data Warehouse:** BigQuery
* **Security:** GCP Secret Manager, IAM (Least Privilege pattern)

## Project Structure
```text
.
├── airflow_env/          # Python virtual environment (ignored in git)
├── airflow_home/         # Airflow configuration and SQLite DB
│   └── dags/
│       └── etl.py        # Main Airflow DAG for Silver/Gold processing
├── functions/
│   ├── main.py           # Cloud Function python script (API extraction)
│   └── requirements.txt  # Cloud function dependencies
├── terraform/
│   ├── main.tf           # GCP Resources (GCS, BQ, Cloud Run, IAM)
│   ├── variables.tf      # Dynamic variables
│   └── outputs.tf        # Output variables (Service accounts, buckets)
├── .gitignore
└── README.md
```

## Security Highlights
* **Least Privilege:** Strict and separate Service Accounts for Cloud Function and Airflow.
* **Secrets Management:** External API keys are stored securely in GCP Secret Manager, not hardcoded.
* **Validation Rules:** Airflow DAG enforce strict JSON structure and numeric ranges before loading data into BigQuery.

## How to Deploy
1. **Initialize Terraform:**
```bash
cd terraform
terraform init
terraform apply -auto-approve
```
2. **Set up Secrets:** Add your weather_api_key in GCP Secret Manager.

3. **Run Airflow:** Trigger the weather_silver_processing DAG manually to process the data and load it to BigQuery.

## Result images

![Airflow dag](images/Airflow_dag.png)

![Buckets](images/Buckets.png)

![Jsons](images/Jsons.png)

![CSV](images/CSV.png)

![Final Result](images/Gold_table.png)

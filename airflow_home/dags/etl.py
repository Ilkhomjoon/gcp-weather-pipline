import json
import logging
import pandas as pd
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator

PROJECT_ID = 'weather-innowise-0512'
BRONZE_BUCKET = 'weather-innowise-0512-bronze'
SILVER_BUCKET = 'weather-innowise-0512-silver'
DATASET_NAME = 'weather_data'
TABLE_NAME = 'weather_gold'  
LOCATION = 'Tashkent'

def process_weather_data(**kwargs):
    # 1. Parse parameters and calculate timeframes
    params = kwargs.get('params', {})
    source_path = params.get('source_path')
    
    run_ts = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
    
    # If no source path is provided, default to the previous hour's directory
    if not source_path:
        prev_hour = datetime.now(timezone.utc) - timedelta(hours=1)
        time_prefix = prev_hour.strftime('%Y/%m/%d/%H') # Format: YYYY/MM/DD/HH
        source_path = f"bronze/weather/realtime/{LOCATION}/{time_prefix}/"
    
    logging.info(f"Searching for files at: {source_path}")

    # GCP Connection setup
    hook = GCSHook(gcp_conn_id='google_cloud_default')
    client = hook.get_conn()
    bronze_bucket = client.bucket(BRONZE_BUCKET)
    silver_bucket = client.bucket(SILVER_BUCKET)

    # 2. Collect all JSON files from the specified timeframe
    blobs = list(bronze_bucket.list_blobs(prefix=source_path))
    valid_files = [b for b in blobs if b.name.endswith('.json')]
    
    # RULE: If no files are found, fail the DAG
    if not valid_files:
        raise ValueError(f"No .json files found in the target directory: {source_path}")

    processed_records = []

    # 3. Read files and perform strict validation
    for blob in valid_files:
        try:
            raw_content = blob.download_as_string()
            data_json = json.loads(raw_content)
            
            # RULE: Validate structural integrity (must be dictionaries)
            if not isinstance(data_json.get('data'), dict): continue
            if not isinstance(data_json.get('location'), dict): continue
            if not isinstance(data_json.get('data', {}).get('values'), dict): continue
            
            data_node = data_json['data']
            values_node = data_node['values']
            location_node = data_json['location']
            
            # RULE: Perform numeric range limits validation
            temp = values_node.get('temperature')
            if temp is not None and not (-90 <= float(temp) <= 70): continue
            
            humidity = values_node.get('humidity')
            if humidity is not None and not (0 <= float(humidity) <= 100): continue
            
            wind_speed = values_node.get('windSpeed')
            if wind_speed is not None and not (0 <= float(wind_speed) <= 150): continue
            
            cloud_cover = values_node.get('cloudCover')
            if cloud_cover is not None and not (0 <= float(cloud_cover) <= 100): continue
            
            precip_prob = values_node.get('precipitationProbability')
            if precip_prob is not None and not (0 <= float(precip_prob) <= 100): continue
            
            # RULE: Map data to the specific schema requested
            record = {
                'source_object': f"gs://{BRONZE_BUCKET}/{blob.name}",
                'event_time': data_node.get('time'),
                'location_name': location_node.get('name'),
                'location_lat': float(location_node.get('lat')) if location_node.get('lat') is not None else None,
                'location_lon': float(location_node.get('lon')) if location_node.get('lon') is not None else None,
                'location_type': location_node.get('type'),
                'weather_temperature': float(temp) if temp is not None else None,
                'weather_humidity': float(humidity) if humidity is not None else None,
                'weather_windSpeed': float(wind_speed) if wind_speed is not None else None,
                'weather_cloudCover': float(cloud_cover) if cloud_cover is not None else None,
                'weather_precipitationProbability': float(precip_prob) if precip_prob is not None else None,
            }
            processed_records.append(record)
            
        except Exception as e:
            logging.warning(f"Error processing file {blob.name}: {e}")
            continue

    # RULE: If all files are invalid, fail the process
    if not processed_records:
        raise ValueError("All records found were invalid after validation!")

    # 4. Deduplication
    df = pd.DataFrame(processed_records)
    df['event_time'] = pd.to_datetime(df['event_time'])
    
    # RULE: Remove duplicates based on (location_name, event_time)
    df = df.drop_duplicates(subset=['location_name', 'event_time'], keep='last')
    
    # RULE: Add ingestion timestamp (ingested_at_utc)
    df['ingested_at_utc'] = pd.Timestamp.now(tz='UTC')

    # 5. Save as a single CSV file in the Silver layer
    silver_folder_prefix = source_path.replace('bronze/', 'silver/').strip('/')
    silver_file_path = f"{silver_folder_prefix}/{run_ts}.csv"
    
    silver_blob = silver_bucket.blob(silver_file_path)
    
    # RULE: Order columns exactly to match BigQuery schema
    ordered_columns = [
        'source_object', 'event_time', 'location_name', 
        'location_lat', 'location_lon', 'location_type', 
        'ingested_at_utc', 'weather_temperature', 'weather_humidity', 
        'weather_windSpeed', 'weather_cloudCover', 'weather_precipitationProbability'
    ]
    df = df[ordered_columns]
    
    csv_data = df.to_csv(index=False, date_format='%Y-%m-%d %H:%M:%S+00:00')
    silver_blob.upload_from_string(csv_data, content_type='text/csv')
    
    logging.info(f"Successfully cleaned and saved to: {SILVER_BUCKET}/{silver_file_path}")
    
    return silver_file_path

# DAG Configuration
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# RULE: Trigger mode: manual, no catchup
with DAG(
    dag_id='weather_silver_processing',
    default_args=default_args,
    description='Process previous hour weather JSONs, validate, and load to BigQuery',
    schedule=None,  # Manual trigger
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['weather', 'silver', 'gold'],
    params={
        'source_path': Param(
            default=None, 
            type=["null", "string"], 
            description="Optional: Specify an explicit path within the Bronze bucket"
        )
    }
) as dag:

    # Task 1: Data Cleaning and Processing
    process_silver_task = PythonOperator(
        task_id='process_bronze_to_silver',
        python_callable=process_weather_data,
    )

    # Task 2: Load into Gold Table (BigQuery)
    load_to_bq_task = GCSToBigQueryOperator(
        task_id='load_silver_to_gold',
        bucket=SILVER_BUCKET,
        source_objects=["{{ ti.xcom_pull(task_ids='process_bronze_to_silver') }}"],
        destination_project_dataset_table=f"{PROJECT_ID}.{DATASET_NAME}.{TABLE_NAME}",
        source_format='CSV',
        skip_leading_rows=1,
        autodetect=False,
        schema_fields=[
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
        ],
        write_disposition='WRITE_APPEND',
        gcp_conn_id='google_cloud_default',
    )

    process_silver_task >> load_to_bq_task
import functions_framework
import requests
import json
from datetime import datetime, timezone
from google.cloud import storage
from google.cloud import secretmanager

PROJECT_ID = "weather-innowise-0512"
BUCKET_NAME = f"{PROJECT_ID}-bronze"
LOCATION = "Tashkent"

def get_secret(secret_id):
    """Retrieve API key from Secret Manager"""
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("UTF-8")

@functions_framework.http
def ingest_weather_data(request):
    """Fetch weather data from Tomorrow.io and save it to GCS"""
    try:
        api_key = get_secret("weather_api_key")
        
        url = f"https://api.tomorrow.io/v4/weather/realtime?location={LOCATION}&apikey={api_key}"
        headers = {"accept": "application/json"}
        response = requests.get(url, headers=headers)
        response.raise_for_status() 
        weather_data = response.json()
        
        now = datetime.now(timezone.utc)
        year = now.strftime("%Y")
        month = now.strftime("%m")
        day = now.strftime("%d")
        hour = now.strftime("%H")
        timestamp = now.strftime("%Y%m%d%H%M%S")
        
        file_path = f"bronze/weather/realtime/{LOCATION}/{year}/{month}/{day}/{hour}/{timestamp}.json"
        
        storage_client = storage.Client()
        bucket = storage_client.bucket(BUCKET_NAME)
        blob = bucket.blob(file_path)
        
        blob.upload_from_string(
            data=json.dumps(weather_data),
            content_type="application/json"
        )
        
        msg = f"Successfully saved: {file_path}"
        print(msg)
        return msg, 200
        
    except Exception as e:
        err = f"Error: {e}"
        print(err)
        return err, 500
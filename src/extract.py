import io

import requests
import datetime
from minio import Minio
import json

from env import MINIO_HOST, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, WEATHER_API_KEY, MINIO_BUCKET

CITIES = {
    "Samara": {
        "lat": 53.183,
        "lon": 50.133,
        "tz": ""
    },
    "Moscow": {
        "lat": 55.756,
        "lon": 37.617,
    },
}



TOMORROW = (datetime.date.today() + datetime.timedelta(days=1)).isoformat()

def fetch_weather(city):
    params = {
        "latitude": CITIES[city]["lat"],
        "longitude": CITIES[city]["lon"],
        "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_direction_10m",
        "start_date": TOMORROW,
        "end_date": TOMORROW
    }
    resp = requests.get("https://api.open-meteo.com/v1/forecast", params=params)
    resp.raise_for_status()
    return resp.json()


minio_client = Minio(
    MINIO_HOST,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

def save_to_minio(city, data):
    json_bytes = json.dumps(data).encode('utf-8')
    data_stream = io.BytesIO(json_bytes)

    minio_client.put_object(
        bucket_name=MINIO_BUCKET,
        object_name=f"{city}_{TOMORROW}.json",
        data=data_stream,
        length=len(json_bytes),
        content_type="application/json"
    )
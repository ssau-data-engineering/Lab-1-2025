import os
import json
from datetime import datetime, timedelta
import requests
import pandas as pd
from io import BytesIO
from minio import Minio
import clickhouse_connect
from prefect import flow, task
from dotenv import load_dotenv

load_dotenv()

#Настройки
CITIES = {
    "Moscow": {"latitude": 55.7558, "longitude": 37.6173},
    "Samara": {"latitude": 53.1959, "longitude": 50.1002}
}

MINIO_CONFIG = {
    "endpoint": os.getenv("MINIO_ENDPOINT", "localhost:9001"),
    "access_key": os.getenv("MINIO_ROOT_USER", "minioadmin"),
    "secret_key": os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    "secure": False
}

CLICKHOUSE_CONFIG = {
    "host": os.getenv("CLICKHOUSE_HOST", "localhost"),
    "port": int(os.getenv("CLICKHOUSE_PORT", 8123)),
    "username": os.getenv("CLICKHOUSE_USER", "default"),
    "password": os.getenv("CLICKHOUSE_PASSWORD", "password"),
    "database": os.getenv("CLICKHOUSE_DB", "weather")
}

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

WEATHER_API_URL = "https://api.open-meteo.com/v1/forecast"

@task(retries=3)
def extract_weather(city: str, lat: float, lon: float) -> dict:
    tomorrow = (datetime.now() + timedelta(days=1)).date()
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_direction_10m",
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
        "start_date": tomorrow.isoformat(),
        "end_date": tomorrow.isoformat(),
        "timezone": "Europe/Moscow"
    }
    response = requests.get(WEATHER_API_URL, params=params)
    response.raise_for_status()
    data = response.json()
    data['city'] = city
    return data

@task
def save_to_minio(city: str, data: dict):
    client = Minio(**MINIO_CONFIG)
    bucket = "weather-raw"
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    filename = f"{city}/{datetime.now().strftime('%Y%m%d')}.json"
    content = json.dumps(data).encode('utf-8')
    client.put_object(bucket, filename, BytesIO(content), len(content), content_type="application/json")


@task
def transform_hourly(data: dict) -> pd.DataFrame:
    df = pd.DataFrame({
        "city": data["city"],
        "forecast_time": pd.to_datetime(data["hourly"]["time"]),
        "temperature": data["hourly"]["temperature_2m"],
        "precipitation": data["hourly"]["precipitation"],
        "wind_speed": data["hourly"]["wind_speed_10m"],
        "wind_direction": data["hourly"]["wind_direction_10m"]
    })
    return df


@task
def transform_daily(df_hourly: pd.DataFrame) -> dict:
    return {
        "city": df_hourly["city"].iloc[0],
        "date": df_hourly["forecast_time"].dt.date.iloc[0],
        "temp_min": float(df_hourly["temperature"].min()),
        "temp_max": float(df_hourly["temperature"].max()),
        "temp_avg": float(df_hourly["temperature"].mean()),
        "precipitation_total": float(df_hourly["precipitation"].sum()),
        "wind_max": float(df_hourly["wind_speed"].max())
    }


@task
def load_hourly(df: pd.DataFrame):
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_CONFIG["host"],
        port=CLICKHOUSE_CONFIG["port"],
        username=CLICKHOUSE_CONFIG["username"],
        password=CLICKHOUSE_CONFIG["password"]
    )
    data = df[["city", "forecast_time", "temperature", "precipitation", "wind_speed", "wind_direction"]].values.tolist()
    client.insert(
        table="weather.weather_hourly",
        data=data,
        column_names=["city", "hour", "temperature", "precipitation", "wind_speed", "wind_direction"]
    )


@task
def load_daily(stats: dict):
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_CONFIG["host"],
        port=CLICKHOUSE_CONFIG["port"],
        username=CLICKHOUSE_CONFIG["username"],
        password=CLICKHOUSE_CONFIG["password"]
    )
    client.insert(
        table="weather.weather_daily",
        data=[[stats["city"], stats["date"], stats["temp_min"], stats["temp_max"],
               stats["temp_avg"], stats["precipitation_total"], stats["wind_max"]]],
        column_names=["city", "date", "temp_min", "temp_max", "temp_avg", "precipitation_total", "wind_max"]
    )


@task
def send_telegram_notification(stats_list: list):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    message = "Прогноз погоды на завтра:\n\n"
    for s in stats_list:
        message += f"{s['city']}: от {s['temp_min']}°C до {s['temp_max']}°C, осадки {s['precipitation_total']} мм, ветер до {s['wind_max']} км/ч\n"
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    requests.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": message})


@flow
def weather_etl_flow():
    stats_all = []
    for city, coords in CITIES.items():
        data = extract_weather(city, coords["latitude"], coords["longitude"])
        save_to_minio(city, data)
        df_hourly = transform_hourly(data)
        stats = transform_daily(df_hourly)
        load_hourly(df_hourly)
        load_daily(stats)
        stats_all.append(stats)
    send_telegram_notification(stats_all)

if __name__ == "__main__":
    weather_etl_flow()
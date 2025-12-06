import os
import json
import requests
import pandas as pd
from datetime import datetime, timedelta, date
from prefect import flow, task
from minio import Minio
import clickhouse_connect
from io import BytesIO
from dotenv import load_dotenv

load_dotenv()

# Configuration
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = "weather-data"
MINIO_SECURE = False

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", 8123))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "weather_db")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "YOUR_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "YOUR_CHAT_ID")

CITIES = {
    "Moscow": {"lat": 55.7558, "lon": 37.6173},
    "Samara": {"lat": 53.1959, "lon": 50.1002}
}

@task(retries=3)
def extract_weather(city_name: str, lat: float, lon: float):
    """Fetch weather forecast for tomorrow."""
    tomorrow = date.today() + timedelta(days=1)
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_direction_10m",
        "start_date": tomorrow.isoformat(),
        "end_date": tomorrow.isoformat()
    }
    response = requests.get(url, params=params)
    response.raise_for_status()
    return response.json()

@task
def save_to_minio(city_name: str, data: dict):
    """Save raw JSON to MinIO."""
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE
    )
    
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)
        
    date_str = (date.today() + timedelta(days=1)).isoformat()
    object_name = f"{city_name}/{date_str}.json"
    content = json.dumps(data).encode('utf-8')
    
    client.put_object(
        MINIO_BUCKET,
        object_name,
        BytesIO(content),
        len(content),
        content_type="application/json"
    )
    print(f"Saved {object_name} to MinIO")

@task
def transform_hourly(city_name: str, data: dict) -> pd.DataFrame:
    """Extract hourly data and normalize."""
    hourly = data.get("hourly", {})
    df = pd.DataFrame({
        "city": city_name,
        "forecast_time": hourly.get("time", []),
        "temperature": hourly.get("temperature_2m", []),
        "precipitation": hourly.get("precipitation", []),
        "wind_speed": hourly.get("wind_speed_10m", []),
        "wind_direction": hourly.get("wind_direction_10m", [])
    })
    # Convert time string to datetime
    df["forecast_time"] = pd.to_datetime(df["forecast_time"])
    return df

@task
def transform_daily(city_name: str, df_hourly: pd.DataFrame) -> dict:
    """Calculate daily statistics."""
    # Assuming df_hourly contains data for a single day (tomorrow)
    stats = {
        "city": city_name,
        "forecast_date": df_hourly["forecast_time"].dt.date.iloc[0],
        "min_temp": float(df_hourly["temperature"].min()),
        "max_temp": float(df_hourly["temperature"].max()),
        "avg_temp": float(df_hourly["temperature"].mean()),
        "total_precip": float(df_hourly["precipitation"].sum()),
        "max_wind": float(df_hourly["wind_speed"].max())
    }
    return stats

@task
def load_hourly(df: pd.DataFrame):
    """Load hourly data to ClickHouse."""
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST, 
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD
    )
    # Ensure column order matches table
    data = df[["city", "forecast_time", "temperature", "precipitation", "wind_speed", "wind_direction"]].values.tolist()
    client.insert(f"{CLICKHOUSE_DB}.weather_hourly", data, column_names=["city", "forecast_time", "temperature", "precipitation", "wind_speed", "wind_direction"])

@task
def load_daily(stats: dict):
    """Load daily data to ClickHouse."""
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST, 
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD
    )
    data = [[
        stats["city"],
        stats["forecast_date"],
        stats["min_temp"],
        stats["max_temp"],
        stats["avg_temp"],
        stats["total_precip"]
    ]]
    client.insert(f"{CLICKHOUSE_DB}.weather_daily", data, column_names=["city", "forecast_date", "min_temp", "max_temp", "avg_temp", "total_precip"])

@task
def send_telegram_notification(daily_stats_list: list):
    """Send summary notification to Telegram."""
    if not TELEGRAM_BOT_TOKEN or TELEGRAM_BOT_TOKEN == "YOUR_BOT_TOKEN":
        print("Telegram token not set, skipping notification")
        return

    message = "🌤 **Прогноз погоды на завтра**\n\n"
    
    for stats in daily_stats_list:
        city = stats["city"]
        avg_temp = round(stats["avg_temp"], 1)
        precip = round(stats["total_precip"], 1)
        max_wind = round(stats.get("max_wind", 0), 1)
        
        message += f"**{city}**\n"
        message += f"Температура: {stats['min_temp']}...{stats['max_temp']}°C (ср. {avg_temp}°C)\n"
        message += f"Осадки: {precip} мм\n"
        message += f"Ветер: до {max_wind} км/ч\n"

        if precip > 5: # Warning threshold for wind
            message += "!!! Ожидаются сильные осадки!\n"

        if max_wind > 20: # Warning threshold for wind
            message += "!!! Ожидается сильный ветер!\n"
        
        message += "\n"

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "Markdown"
    }
    try:
        response = requests.post(url, json=payload)
        response.raise_for_status()
    except Exception as e:
        print(f"Failed to send telegram notification: {e}")

@flow(name="weather_etl")
def weather_flow():
    daily_stats_all = []
    
    for city, coords in CITIES.items():
        # Extract
        raw_data = extract_weather(city, coords["lat"], coords["lon"])
        
        # Load raw
        save_to_minio(city, raw_data)
        
        # Transform
        df_hourly = transform_hourly(city, raw_data)
        daily_stats = transform_daily(city, df_hourly)
        daily_stats_all.append(daily_stats)
        
        # Load structured
        load_hourly(df_hourly)
        load_daily(daily_stats)
        
    # Notify
    send_telegram_notification(daily_stats_all)

if __name__ == "__main__":
    weather_flow()


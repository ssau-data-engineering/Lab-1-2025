import json
import os
from datetime import date, timedelta, datetime
from io import BytesIO

import requests
from dotenv import load_dotenv
from minio import Minio
from clickhouse_driver import Client

from prefect import flow, task


load_dotenv()

MINIO_URL = os.getenv("MINIO_URL")
MINIO_USER = os.getenv("MINIO_USER")
MINIO_PASSWORD = os.getenv("MINIO_PASSWORD")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "test-raw-weather-bucket")

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT"))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB")

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")


def _minio_client() -> Minio:
    return Minio(
        MINIO_URL,
        access_key=MINIO_USER,
        secret_key=MINIO_PASSWORD,
        secure=False,
    )


def _clickhouse_client() -> Client:
    return Client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        user=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DB,
    )


@task
def get_weather_forecast(city: str, latitude: float, longitude: float) -> dict:
    url = "https://api.open-meteo.com/v1/forecast"
    tomorrow = (date.today() + timedelta(days=1)).strftime("%Y-%m-%d")

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": "temperature_2m,wind_speed_10m,wind_direction_10m,precipitation",
        "timezone": "Europe/Moscow",
        "start_date": tomorrow,
        "end_date": tomorrow,
    }

    response = requests.get(url, params=params, timeout=15)
    response.raise_for_status()
    data = response.json()
    data["metadata"] = {"city": city}
    return data


@task
def send_json_to_minio(weather_json: dict) -> str:
    client = _minio_client()
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)

    object_name = f"weather/{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.json"
    json_bytes = json.dumps(weather_json, ensure_ascii=False).encode("utf-8")

    client.put_object(
        bucket_name=MINIO_BUCKET,
        object_name=object_name,
        data=BytesIO(json_bytes),
        length=len(json_bytes),
        content_type="application/json",
    )
    return object_name


@task
def hourly_transform(weather_data: dict) -> list[dict]:
    result = []
    city = weather_data["metadata"]["city"]
    latitude = float(weather_data["latitude"])
    longitude = float(weather_data["longitude"])

    for i, hour in enumerate(weather_data["hourly"]["time"]):
        h = datetime.fromisoformat(hour)
        result.append(
            {
                "city": city,
                "latitude": latitude,
                "longitude": longitude,
                "date": h.date(),
                "hour": h.hour,
                "temperature": float(weather_data["hourly"]["temperature_2m"][i]),
                "windspeed": float(weather_data["hourly"]["wind_speed_10m"][i]),
                "winddirection": float(weather_data["hourly"]["wind_direction_10m"][i]),
                "precipitation": float(weather_data["hourly"]["precipitation"][i]),
            }
        )

    return result


@task
def daily_transform(hourly_data: list[dict]) -> dict:
    temperatures = [x["temperature"] for x in hourly_data]
    precipitation = [x["precipitation"] for x in hourly_data]
    first = hourly_data[0]

    return {
        "city": first["city"],
        "latitude": first["latitude"],
        "longitude": first["longitude"],
        "date": first["date"],
        "min_temperature": min(temperatures),
        "max_temperature": max(temperatures),
        "avg_temperature": sum(temperatures) / len(temperatures),
        "precipitation_sum": sum(precipitation),
    }


@task
def insert_into_clickhouse(hourly_data: list[dict], daily_data: dict) -> None:
    ch = _clickhouse_client()

    hourly_rows = [
        (
            x["city"],
            x["latitude"],
            x["longitude"],
            x["date"],
            x["hour"],
            x["temperature"],
            x["windspeed"],
            x["winddirection"],
            x["precipitation"],
        )
        for x in hourly_data
    ]

    daily_row = (
        daily_data["city"],
        daily_data["latitude"],
        daily_data["longitude"],
        daily_data["date"],
        daily_data["min_temperature"],
        daily_data["max_temperature"],
        daily_data["avg_temperature"],
        daily_data["precipitation_sum"],
    )

    ch.execute("INSERT INTO weather.weather_hourly VALUES", hourly_rows)
    ch.execute("INSERT INTO weather.weather_daily VALUES", [daily_row])


@task
def notify_telegram(daily_data: dict, hourly_data: list[dict]) -> None:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return

    city = daily_data["city"]
    date_ = daily_data["date"]

    msg = (
        f"🌤 Прогноз на {date_}\n"
        f"📍 {city}\n"
        f"🌡 {daily_data['min_temperature']:.1f}–{daily_data['max_temperature']:.1f}°C\n"
        f"💧 Осадки: {daily_data['precipitation_sum']:.1f} мм"
    )

    if daily_data["precipitation_sum"] > 10:
        msg += "\n⚠️ Сильные осадки!"

    if any(x["windspeed"] > 15 for x in hourly_data):
        msg += "\n⚠️ Сильный ветер!"

    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": msg},
            timeout=10,
        )
    except Exception:
        pass


@flow(name="weather-etl", log_prints=True)
def main_flow() -> None:
    city_config = {
        "Moscow": {"latitude": 55.75, "longitude": 37.625},
        "Samara": {"latitude": 53.1875, "longitude": 50.125},
    }

    for city, coords in city_config.items():
        forecast = get_weather_forecast(city, coords["latitude"], coords["longitude"])
        send_json_to_minio(forecast)
        hourly_data = hourly_transform(forecast)
        daily_data = daily_transform(hourly_data)
        insert_into_clickhouse(hourly_data, daily_data)
        notify_telegram(daily_data, hourly_data)

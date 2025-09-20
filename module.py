from datetime import datetime, timedelta
import requests
import json
import io
import pandas as pd
import boto3
from clickhouse_connect import get_client
from prefect import flow, task
from prefect.blocks.system import Secret

CITIES = {
    "Москва": {"lat": 55.7558, "lon": 37.6176, "tz": "Europe/Moscow"},
    "Самара": {"lat": 53.1959, "lon": 50.1008, "tz": "Europe/Samara"},
}

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
VARIABLES = ["temperature_2m", "precipitation", "windspeed_10m", "winddirection_10m"]

MINIO_ENDPOINT = "http://localhost:9002"
MINIO_BUCKET = "bucket"

CLICKHOUSE_HOST = "localhost"
CLICKHOUSE_PORT = 8123
CLICKHOUSE_USER = "default"
CLICKHOUSE_DB = "weather"

CLICKHOUSE_PASSWORD = Secret.load("clickhousepassword").get()

MINIO_USER = Secret.load("miniouser").get()
MINIO_PASS = Secret.load("miniopassword").get()

TELEGRAM_TOKEN = Secret.load("telegramtoken").get()
TELEGRAM_CHAT_ID = Secret.load("telegramchatid").get()

# ================================
# Extract
# ================================
@task
def extract_weather(city: str, lat: float, lon: float, tz: str) -> dict:
    tomorrow = (datetime.utcnow() + timedelta(days=1)).date().isoformat()
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": ",".join(VARIABLES),
        "timezone": tz,
        "start_date": tomorrow,
        "end_date": tomorrow,
    }
    r = requests.get(OPEN_METEO_URL, params=params, timeout=40)
    r.raise_for_status()
    return r.json()

# ================================
# Save raw to MinIO
# ================================
@task
def save_raw_to_minio(city: str, data: dict):
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASS,
    )
    # создать бакет, если нет
    try:
        s3.create_bucket(Bucket=MINIO_BUCKET)
    except Exception:
        pass

    key = f"{city}/{datetime.utcnow().strftime('%Y-%m-%d')}.json"
    s3.put_object(Bucket=MINIO_BUCKET, Key=key, Body=json.dumps(data, ensure_ascii=False))

# ================================
# Transform (hourly + daily)
# ================================
@task
def transform_hourly(city: str, data: dict) -> pd.DataFrame:
    df = pd.DataFrame(data["hourly"])
    df["city"] = city
    df.rename(
        columns={
            "temperature_2m": "temperature_c",
            "precipitation": "precipitation_mm",
            "windspeed_10m": "wind_speed_ms",
            "winddirection_10m": "wind_direction",
            "time": "forecast_hour",
        },
        inplace=True,
    )
    df["forecast_hour"] = pd.to_datetime(df["forecast_hour"])
    df["forecast_date"] = df["forecast_hour"].dt.date
    return df[["city", "forecast_date", "forecast_hour", "temperature_c",
               "precipitation_mm", "wind_speed_ms", "wind_direction"]]


@task
def transform_daily(df: pd.DataFrame) -> pd.DataFrame:
    agg = df.groupby(["city", "forecast_date"]).agg(
        temp_min_c=("temperature_c", "min"),
        temp_max_c=("temperature_c", "max"),
        temp_avg_c=("temperature_c", "mean"),
        precipitation_sum_mm=("precipitation_mm", "sum"),
        wind_speed_max_ms=("wind_speed_ms", "max"),
    ).reset_index()
    return agg

# ================================
# Load (ClickHouse)
# ================================
@task
def load_to_clickhouse(hourly_df: pd.DataFrame, daily_df: pd.DataFrame):
    client = get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DB,
    )

    # Почасовые
    client.insert(
        "weather_hourly",
        hourly_df.values.tolist(),
        column_names=list(hourly_df.columns)
    )

    # Дневные
    client.insert(
        "weather_daily",
        daily_df.values.tolist(),
        column_names=list(daily_df.columns)
    )


# ================================
# Notify (Telegram)
# ================================
@task
def notify_telegram(daily_df: pd.DataFrame):
    import requests
    for _, row in daily_df.iterrows():
        msg = (
            f"Прогноз для {row['city']} на {row['forecast_date']}:\n"
            f"Темп: {row['temp_min_c']:.1f} ... {row['temp_max_c']:.1f}°C (ср. {row['temp_avg_c']:.1f}°C)\n"
            f"Осадки: {row['precipitation_sum_mm']:.1f} мм\n"
            f"Ветер: до {row['wind_speed_max_ms']:.1f} м/с"
        )
        if row["wind_speed_max_ms"] >= 15 or row["precipitation_sum_mm"] >= 10:
            msg += "\n Внимание: возможны сильные осадки или ветер!"
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        requests.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": msg})

# ================================
# Flow
# ================================
@flow(name="weather_etl")
def weather_etl():
    all_hourly = []
    all_daily = []

    for city, meta in CITIES.items():
        data = extract_weather(city, meta["lat"], meta["lon"], meta["tz"])
        save_raw_to_minio(city, data)

        hourly_df = transform_hourly(city, data)
        daily_df = transform_daily(hourly_df)

        all_hourly.append(hourly_df)
        all_daily.append(daily_df)

    hourly = pd.concat(all_hourly)
    daily = pd.concat(all_daily)

    load_to_clickhouse(hourly, daily)
    notify_telegram(daily)

if __name__ == "__main__":
    weather_etl()

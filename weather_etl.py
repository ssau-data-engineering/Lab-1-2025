import json
import datetime
from typing import Dict, List, Any
import requests
from minio import Minio
import clickhouse_connect
from prefect import flow, task
import io

CITIES = {
    "Moscow": {"lat": 55.7558, "lon": 37.6176},
    "Samara": {"lat": 53.1959, "lon": 50.1000},
}
MINIO_BUCKET = "weather-raw"

TELEGRAM_BOT_TOKEN = "8381942410:AAHdCTHv3FS7tBcOkrDSALaJAbm22GqJ_hY"
TELEGRAM_CHAT_ID = "1121930033"


@task(retries=2, retry_delay_seconds=10)
def extract_weather(city_name: str, coords: Dict[str, float]) -> Dict[str, Any]:
    """Extract: запрос к Open-Meteo API для одного города"""
    tomorrow = (datetime.date.today() + datetime.timedelta(days=1)).isoformat()
    params = {
        "latitude": coords["lat"],
        "longitude": coords["lon"],
        "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_direction_10m",
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
        "timezone": "Europe/Moscow",
        "start_date": tomorrow,
        "end_date": tomorrow,
    }
    resp = requests.get("https://api.open-meteo.com/v1/forecast", params=params)
    resp.raise_for_status()
    data = resp.json()
    data["_metadata"] = {
        "city": city_name,
        "extracted_at": datetime.datetime.utcnow().isoformat(),
    }
    return data


@task
def save_to_minio(city_name: str, data: Dict[str, Any]) -> str:
    """Сохранить сырые JSON в MinIO"""
    client = Minio(
        "localhost:9002",
        access_key="minioadmin",
        secret_key="minioadmin",
        secure=False,
    )

    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)

    date_str = datetime.date.today().isoformat()
    filename = f"{city_name}_{date_str}.json"
    content_bytes = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    content_stream = io.BytesIO(content_bytes)

    client.put_object(
        MINIO_BUCKET,
        filename,
        data=content_stream,
        length=len(content_bytes),
        content_type="application/json",
    )
    return f"s3://{MINIO_BUCKET}/{filename}"


@task
def transform_hourly(data: Dict[str, Any]) -> List[Dict]:
    """Transform: нормализация почасовых данных"""
    city = data["_metadata"]["city"]
    hourly = data["hourly"]
    n = len(hourly["time"])

    tomorrow = (datetime.date.today() + datetime.timedelta(days=1)).isoformat()

    rows = []
    for i in range(n):
        time_str = hourly["time"][i]
        dt = datetime.datetime.fromisoformat(time_str.replace("Z", "+00:00"))
        
        if dt.date().isoformat() == tomorrow:
            rows.append({
                "city": city,
                "dt": dt,
                "temperature": float(hourly["temperature_2m"][i] or 0.0),
                "precipitation": float(hourly["precipitation"][i] or 0.0),
                "wind_speed": float(hourly["wind_speed_10m"][i] or 0.0),
                "wind_direction": float(hourly["wind_direction_10m"][i] or 0.0),
            })
    return rows


@task
def transform_daily(data: Dict[str, Any]) -> Dict:
    """Transform: агрегация дневных данных"""
    city = data["_metadata"]["city"]
    daily = data["daily"]
    return {
        "city": city,
        "date": datetime.date.fromisoformat(daily["time"][0]),
        "temp_min": float(daily["temperature_2m_min"][0] or 0.0),
        "temp_max": float(daily["temperature_2m_max"][0] or 0.0),
        "temp_avg": (float(daily["temperature_2m_min"][0] or 0.0) + float(daily["temperature_2m_max"][0] or 0.0)) / 2,
        "precipitation_sum": float(daily["precipitation_sum"][0] or 0.0),
    }


@task
def load_hourly(rows: List[Dict]):
    """Load: вставка в weather_hourly через ClickHouse с аутентификацией"""
    client = clickhouse_connect.get_client(
        host="localhost",
        port=8123,
        username="admin",
        password="password"
    )
    data = [
        (
            r["city"],
            r["dt"],
            r["temperature"],
            r["precipitation"],
            r["wind_speed"],
            r["wind_direction"]
        )
        for r in rows
    ]
    client.insert(
        "weather_hourly",
        data,
        column_names=["city", "dt", "temperature", "precipitation", "wind_speed", "wind_direction"]
    )


@task
def load_daily(row: Dict):
    """Load: вставка в weather_daily"""
    client = clickhouse_connect.get_client(
        host="localhost",
        port=8123,
        username="admin",
        password="password"
    )
    client.insert(
        "weather_daily",
        [[
            row["city"],
            row["date"],
            row["temp_min"],
            row["temp_max"],
            row["temp_avg"],
            row["precipitation_sum"]
        ]],
        column_names=["city", "date", "temp_min", "temp_max", "temp_avg", "precipitation_sum"]
    )


@task
def send_telegram_alert(data: Dict[str, Any]):
    """Notify: отправка краткого прогноза и предупреждений"""
    city = data["_metadata"]["city"]
    hourly = data["hourly"]
    daily = data["daily"]

    temp_min = daily["temperature_2m_min"][0]
    temp_max = daily["temperature_2m_max"][0]
    precip_sum = daily["precipitation_sum"][0]
    max_wind = max(hourly["wind_speed_10m"])
    avg_wind = sum(hourly["wind_speed_10m"]) / len(hourly["wind_speed_10m"])

    alerts = []
    if max_wind > 15.0:
        alerts.append(f"Сильный ветер до *{max_wind:.1f} м/с*")
    if precip_sum > 5.0:
        alerts.append(f"Значительные осадки: *{precip_sum:.1f} мм*")
    
    alert_text = "\n".join(alerts) if alerts else "Опасных явлений не ожидается"

    # Формирую сообщение
    message = (
        f"🌤 *Прогноз на {daily['time'][0]} для {city}*:\n"
        f"🌡 Температура: *{temp_min:.1f}..{temp_max:.1f}°C*\n"
        f"💨 Ветер: *{avg_wind:.1f} м/с* (макс. {max_wind:.1f} м/с)\n"
        f"🌧 Осадки: *{precip_sum:.1f} мм*\n\n"
        f"*Оповещения:*\n{alert_text}"
    )

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "Markdown",
    }
    try:
        resp = requests.post(url, json=payload, timeout=10)
        if resp.status_code == 200:
            print(f"Прогноз отправлен в Telegram для {city}")
        else:
            print(f"Telegram error ({resp.status_code}): {resp.json()}")
    except Exception as e:
        print(f"Не удалось отправить в Telegram: {e}")


@flow(name="weather_etl", log_prints=True)
def weather_etl():
    print("Запуск ETL-пайплайна для Москвы и Самары...")
    
    for city_name, coords in CITIES.items():
        print(f"Обработка города: {city_name}")
        
        raw_data = extract_weather(city_name, coords)
        
        save_to_minio.submit(city_name, raw_data)
        
        hourly_rows = transform_hourly(raw_data)
        daily_row = transform_daily(raw_data)
        
        load_hourly(hourly_rows)
        load_daily(daily_row)
        
        send_telegram_alert.submit(raw_data)
    
    print("ETL завершён успешно!")


if __name__ == "__main__":
    weather_etl()
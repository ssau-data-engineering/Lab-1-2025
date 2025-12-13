import httpx
import pandas as pd
from datetime import datetime, timedelta
import os
import json
import io
from minio import Minio
import clickhouse_connect
from dotenv import load_dotenv

load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", 8123))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "password")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")


HOURLY_TABLE_NAME = "weather_hourly"  # Из CREATE TABLE weather.hourly_forecasts
DAILY_TABLE_NAME = "weather_daily"    # Из CREATE TABLE weather.daily_summaries
DATABASE_NAME = "weather"               # Из CREATE DATABASE weather

def get_minio_client():
    """Создает и возвращает клиент MinIO"""
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )

def get_clickhouse_client():
    """Создает и возвращает клиент ClickHouse с подключением к базе weather"""
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=DATABASE_NAME  # Используем имя базы из конфигурации
    )

def extract_weather_data(city: str) -> dict:
    """Получает сырые данные о погоде с Open-Meteo API"""
    print(f"Fetching weather data for {city}")
    
    cities_coords = {
        "Moscow": {"latitude": 55.7558, "longitude": 37.6173},
        "Samara": {"latitude": 53.1951, "longitude": 50.1070}
    }
    
    coords = cities_coords.get(city)
    if not coords:
        raise ValueError(f"Unknown city: {city}")
    
    base_url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": coords["latitude"],
        "longitude": coords["longitude"],
        "hourly": "temperature_2m,precipitation_probability,wind_speed_10m,wind_direction_10m",
        "forecast_days": 1,
        "timezone": "Europe/Moscow"
    }
    
    try:
        response = httpx.get(base_url, params=params)
        response.raise_for_status()
        print(f"Successfully fetched data for {city}")
        return response.json()
    except Exception as e:
        print(f"Error fetching data for {city}: {e}")
        raise

def transform_to_hourly(raw_data: dict, city: str) -> pd.DataFrame:
    """Преобразует сырые данные в почасовой формат для таблицы hourly_forecasts"""
    hourly_data = raw_data['hourly']
    times = hourly_data['time']
    
    df = pd.DataFrame({
        'location': city,  
        'forecast_date': times,  
        'hour_of_day': None,  
        'temperature': hourly_data['temperature_2m'],
        'rain_chance': hourly_data['precipitation_probability'], 
        'wind_velocity': hourly_data['wind_speed_10m'],  
        'wind_bearing': hourly_data['wind_direction_10m']  
    })
    
    # Преобразуем строку времени в datetime и извлекаем час
    df['forecast_date'] = pd.to_datetime(df['forecast_date'])
    df['hour_of_day'] = df['forecast_date'].dt.hour.astype('uint8')
    
    # Оставляем только дату (без времени) для поля forecast_date
    df['forecast_date'] = df['forecast_date'].dt.date
    
    print(f"Transformed {len(df)} hourly records for {city}")
    return df

def transform_to_daily(hourly_df: pd.DataFrame, city: str) -> pd.DataFrame:
    """Агрегирует почасовые данные в дневные статистики для таблицы daily_summaries"""
    # Создаем копию, чтобы не изменять исходный DataFrame
    hourly_df_copy = hourly_df.copy()
    
    # Группируем по location и forecast_date (уже преобразовано в date)
    daily_stats = hourly_df_copy.groupby(['location', 'forecast_date']).agg({
        'temperature': ['min', 'max', 'mean'],
        'rain_chance': 'sum'  # Суммируем шансы дождя за день
    }).round(2)
    
    # Переименовываем колонки в соответствии с таблицей weather_daily
    daily_stats.columns = ['min_temperature', 'max_temperature', 'avg_temperature', 'total_precipitation']
    
    # Сбрасываем индекс и переименовываем колонки
    daily_df = daily_stats.reset_index()
    daily_df = daily_df.rename(columns={'forecast_date': 'summary_date'})
    
    print(f"Aggregated daily stats for {city}")
    return daily_df

def load_to_minio(raw_data: dict, city: str, date: str):
    """Сохраняет сырые данные в MinIO"""
    client = get_minio_client()
    bucket_name = "weather-raw"
    
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
    
    object_name = f"{city}/{date}_weather.json"
    json_data = json.dumps(raw_data).encode('utf-8')
    
    client.put_object(
        bucket_name,
        object_name,
        data=io.BytesIO(json_data),
        length=len(json_data),
        content_type="application/json"
    )
    print(f"Saved raw data for {city} to MinIO")

def load_hourly_to_clickhouse(hourly_df: pd.DataFrame):
    """Загружает почасовые данные в таблицу hourly_forecasts ClickHouse"""
    client = get_clickhouse_client()
    
    # Приведение типов данных для совместимости с ClickHouse
    # в соответствии со структурой таблицы weather_hourly
    hourly_df = hourly_df.copy()
    
    # Убедимся, что у нас правильные колонки
    required_columns = ['location', 'forecast_date', 'hour_of_day', 
                       'temperature', 'rain_chance', 'wind_velocity', 'wind_bearing']
    
    # Проверяем наличие всех необходимых колонок
    for col in required_columns:
        if col not in hourly_df.columns:
            raise ValueError(f"Missing required column: {col}")
    
    # Приведение типов в соответствии с таблицей weather_hourly
    hourly_df['location'] = hourly_df['location'].astype('str')
    hourly_df['forecast_date'] = pd.to_datetime(hourly_df['forecast_date'])
    hourly_df['hour_of_day'] = hourly_df['hour_of_day'].astype('uint8')
    hourly_df['temperature'] = hourly_df['temperature'].astype('float32')
    hourly_df['rain_chance'] = hourly_df['rain_chance'].astype('uint8')
    hourly_df['wind_velocity'] = hourly_df['wind_velocity'].astype('float32')
    hourly_df['wind_bearing'] = hourly_df['wind_bearing'].astype('uint16')
    
    # Вставляем данные в таблицу weather_hourly
    client.insert_df(HOURLY_TABLE_NAME, hourly_df)
    print(f"Loaded {len(hourly_df)} records to {HOURLY_TABLE_NAME} table")

def load_daily_to_clickhouse(daily_df: pd.DataFrame):
    """Загружает дневные данные в таблицу daily_summaries ClickHouse"""
    client = get_clickhouse_client()
    
    # Приведение типов данных для совместимости с ClickHouse
    # в соответствии со структурой таблицы weather_daily
    daily_df = daily_df.copy()
    
    # Убедимся, что у нас правильные колонки
    required_columns = ['location', 'summary_date', 'min_temperature', 
                       'max_temperature', 'avg_temperature', 'total_precipitation']
    
    # Проверяем наличие всех необходимых колонок
    for col in required_columns:
        if col not in daily_df.columns:
            raise ValueError(f"Missing required column: {col}")
    
    # Приведение типов в соответствии с таблицей weather_daily
    daily_df['location'] = daily_df['location'].astype('str')
    daily_df['summary_date'] = pd.to_datetime(daily_df['summary_date'])
    daily_df['min_temperature'] = daily_df['min_temperature'].astype('float32')
    daily_df['max_temperature'] = daily_df['max_temperature'].astype('float32')
    daily_df['avg_temperature'] = daily_df['avg_temperature'].astype('float32')
    daily_df['total_precipitation'] = daily_df['total_precipitation'].astype('float32')
    
    # Вставляем данные в таблицу weather_daily
    client.insert_df(DAILY_TABLE_NAME, daily_df)
    print(f"Loaded {len(daily_df)} records to {DAILY_TABLE_NAME} table")

def send_telegram_notification(daily_df: pd.DataFrame):
    """Отправляет уведомление в Telegram на основе дневных данных"""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("Telegram токен не найден, пропускаем уведомление.")
        return

    message = "🌤 *Прогноз погоды на завтра:*\n\n"
    
    for _, row in daily_df.iterrows():
        city_msg = f"🏙 *{row['location']}*:\n"
        city_msg += f"🌡 Температура: {row['min_temperature']}°C ... {row['max_temperature']}°C\n"
        city_msg += f"📊 Средняя: {row['avg_temperature']}°C\n"
        city_msg += f"💧 Сумма осадков: {row['total_precipitation']}%\n"
        
        warnings = []
        if row['total_precipitation'] > 70:
            warnings.append("☔️ Сильные осадки!")
        if row['min_temperature'] < -20:
            warnings.append("❄️ Сильный мороз!")
        if row['max_temperature'] > 35:
            warnings.append("🔥 Сильная жара!")
            
        if warnings:
            city_msg += "⚠️ " + " ".join(warnings) + "\n"
        
        message += city_msg + "\n"
    
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        httpx.post(url, json={
            "chat_id": TELEGRAM_CHAT_ID,
            "text": message,
            "parse_mode": "Markdown"
        })
        print("Telegram notification sent")
    except Exception as e:
        print(f"Failed to send Telegram: {e}")

# --- ОСНОВНАЯ ФУНКЦИЯ ---
def main():
    """Основная функция ETL процесса"""
    cities = ["Moscow", "Samara"]
    target_date = (datetime.now() + timedelta(days=1)).strftime('%Y-%m-%d')
    print(f"Starting ETL for {target_date}")
    
    all_daily_data = []
    
    for city in cities:
        try:
            print(f"\n--- Processing {city} ---")
            
            # Extract
            raw_data = extract_weather_data(city)
            
            # Load raw to MinIO
            load_to_minio(raw_data, city, target_date)
            
            # Transform
            hourly_df = transform_to_hourly(raw_data, city)
            daily_df = transform_to_daily(hourly_df, city)
            
            # Load transformed to ClickHouse
            load_hourly_to_clickhouse(hourly_df)
            load_daily_to_clickhouse(daily_df)
            
            all_daily_data.append(daily_df)
            
            print(f"--- Completed {city} ---\n")
            
        except Exception as e:
            print(f"Error processing {city}: {e}")
            continue
    
    # Отправляем уведомление в Telegram
    if all_daily_data:
        combined_daily = pd.concat(all_daily_data, ignore_index=True)
        send_telegram_notification(combined_daily)
    
    print("ETL completed successfully")

if __name__ == "__main__":
    main()
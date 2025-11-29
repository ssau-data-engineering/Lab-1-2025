from prefect import flow, task
from typing import List
import requests
from datetime import datetime, timedelta
import json
from minio import Minio
from io import BytesIO
import pandas as pd
from typing import Tuple, List, Dict
import clickhouse_connect
import os


@task
def send_telegram_notification(daily_stats: Dict, hourly_records: List[Dict]):
    """Отправить уведомление в Telegram"""
    bot_token = "8226194443:AAGRLh-WiqmUzyehSOdJoguYsfuKD9ii8jI"  
    chat_id = "418801878"    
    
    city = daily_stats['city']
    temp_min = daily_stats['temp_min']
    temp_max = daily_stats['temp_max']
    temp_avg = daily_stats['temp_avg']
    precip = daily_stats['precipitation_total']
    
    # Анализируем данные для предупреждений
    warnings = []
    
    # Проверяем сильный ветер (> 10 м/с)
    max_wind = max([r.get('windspeed', 0) for r in hourly_records])
    if max_wind > 10:
        warnings.append(f"💨 Сильный ветер до {max_wind} м/с")
    
    # Проверяем обильные осадки (> 5 мм)
    if precip > 5:
        warnings.append(f"🌧️ Обильные осадки {precip} мм")
    
    # Формируем сообщение
    message = f"""Прогноз погоды на завтра ({daily_stats['date']})
Город: {city.title()}
Температура: {temp_min}°C - {temp_max}°C (средняя: {temp_avg}°C)
Осадки: {precip} мм
"""
    
    if warnings:
        message += "\n⚠️ ВНИМАНИЕ:\n" + "\n".join(warnings)
    
    print("Telegram Notification:")
    print(message)
    
    try:
        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        data = {
            "chat_id": chat_id,
            "text": message,
            "parse_mode": "HTML"
        }
        response = requests.post(url, json=data)
        response.raise_for_status()
        print("✅ Notification sent to Telegram")
    except Exception as e:
        print(f"❌ Failed to send Telegram notification: {e}")
    
    return message

@task(cache_policy=None)
def get_clickhouse_client():
    """Создать клиент ClickHouse"""
    client = clickhouse_connect.get_client(
        host='localhost',
        port=8123,
        username='user',
        password='password',
        database='weather'
    )
    return client


@task
def load_hourly_data(client, hourly_records: List[Dict]):
    """Загрузить почасовые данные в ClickHouse"""
    if not hourly_records:
        print("No hourly data to load")
        return
    
    # Создаем временную таблицу в памяти
    client.command("""
    CREATE TEMPORARY TABLE IF NOT EXISTS temp_hourly (
        city String,
        timestamp DateTime,
        temperature Float32,
        windspeed Float32,
        winddirection Float32,
        precipitation Float32
    ) ENGINE = Memory
    """)
    
    # Вставляем данные во временную таблицу
    for record in hourly_records:
        query = f"""
        INSERT INTO temp_hourly VALUES (
            '{record['city']}',
            '{record['timestamp']}',
            {record['temperature']},
            {record['windspeed']},
            {record['winddirection']},
            {record['precipitation']}
        )
        """
        client.command(query)
    
    # Копируем из временной в основную таблицу
    client.command("INSERT INTO weather_hourly SELECT * FROM temp_hourly")
    
    print(f"Loaded {len(hourly_records)} hourly records to ClickHouse")


@task
def load_daily_data(client, daily_stats: Dict):
    """Загрузить дневные данные в ClickHouse"""
    if not daily_stats:
        print("No daily data to load")
        return
    
    # Используем простой INSERT
    query = f"""
    INSERT INTO weather_daily (city, date, temp_min, temp_max, temp_avg, precipitation_total)
    VALUES (
        '{daily_stats['city']}',
        '{daily_stats['date']}',
        {daily_stats['temp_min']},
        {daily_stats['temp_max']},
        {daily_stats['temp_avg']},
        {daily_stats['precipitation_total']}
    )
    """
    
    client.command(query)
    print(f"Loaded daily stats for {daily_stats['city']} to ClickHouse")

@task
def transform_hourly_data(data: dict, city: str) -> List[Dict]:
    """Трансформация почасовых данных"""
    hourly_data = data.get('hourly', {})
    
    if not hourly_data:
        return []
    
    # Создаем DataFrame для удобства
    df = pd.DataFrame({
        'timestamp': hourly_data['time'],
        'temperature': hourly_data['temperature_2m'],
        'precipitation': hourly_data.get('precipitation', [0] * len(hourly_data['time'])),
        'windspeed': hourly_data.get('windspeed_10m', [0] * len(hourly_data['time'])),
        'winddirection': hourly_data.get('winddirection_10m', [0] * len(hourly_data['time']))
    })
    
    # Добавляем город
    df['city'] = city
    
    # Конвертируем timestamp
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    
    print(f"Transformed {len(df)} hourly records for {city}")
    return df.to_dict('records')


@task
def transform_daily_data(data: dict, city: str) -> Dict:
    """Трансформация дневных агрегированных данных"""
    daily_data = data.get('daily', {})
    
    if not daily_data:
        return {}
    
    # Извлекаем данные для завтрашнего дня (первый элемент в массивах)
    result = {
        'city': city,
        'date': daily_data['time'][0],
        'temp_min': daily_data['temperature_2m_min'][0],
        'temp_max': daily_data['temperature_2m_max'][0],
        'temp_avg': daily_data['temperature_2m_mean'][0],
        'precipitation_total': daily_data['precipitation_sum'][0]
    }
    
    print(f"Daily stats for {city}: min={result['temp_min']}, max={result['temp_max']}, avg={result['temp_avg']}, precip={result['precipitation_total']}")
    return result
@task(cache_policy=None)
def get_minio_client():
    """Создать клиент MinIO"""
    return Minio(
         endpoint="localhost:9100",
        access_key="minioadmin",
        secret_key="minioadmin",
        secure=False
    )


@task
def save_to_minio(minio_client: Minio, data: dict, city: str):
    """Сохранить сырые данные в MinIO"""
    # Формируем имя файла
    date_str = (datetime.now() + timedelta(days=1)).strftime('%Y-%m-%d')
    filename = f"raw/{date_str}_{city}.json"
    
    # Конвертируем данные в bytes
    json_data = json.dumps(data, ensure_ascii=False, indent=2)
    data_bytes = json_data.encode('utf-8')
    data_stream = BytesIO(data_bytes)
    
    # Сохраняем в MinIO
    minio_client.put_object(
        bucket_name="weather-raw", 
        object_name=filename,       
        data=data_stream,           
        length=len(data_bytes)
    )
    
    print(f"Saved raw data to MinIO: {filename}")
    return filename


@task
def fetch_weather(city: str) -> dict:
    """Получить прогноз погоды для города"""
    print(f"Fetching weather for {city}")
    
    # Координаты городов
    cities_coords = {
        "moscow": {"latitude": 55.7558, "longitude": 37.6173},
        "samara": {"latitude": 53.1951, "longitude": 50.1018}
    }
    
    if city.lower() not in cities_coords:
        raise ValueError(f"Unknown city: {city}")
    
    coords = cities_coords[city.lower()]
    
    # Завтрашняя дата
    tomorrow = (datetime.now() + timedelta(days=1)).strftime('%Y-%m-%d')
    
    # Параметры API
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": coords["latitude"],
        "longitude": coords["longitude"],
        "hourly": "temperature_2m,precipitation,windspeed_10m,winddirection_10m",
        "daily": "temperature_2m_max,temperature_2m_min,temperature_2m_mean,precipitation_sum",
        "timezone": "Europe/Moscow",
        "start_date": tomorrow,
        "end_date": tomorrow
    }
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    return response.json()


@flow
def weather_etl(cities: List[str] = ["moscow", "samara"]):
    """Основной ETL flow"""
    print(f"Starting ETL for cities: {cities}")
    
    successful_cities = []
    failed_cities = []
    
    # Создаем клиенты
    minio_client = get_minio_client()
    ch_client = get_clickhouse_client()
    
    for city in cities:
        try:
            # Extract
            weather_data = fetch_weather(city)
            print(f"✅ Successfully fetched data for {city}")
            
            save_to_minio(minio_client, weather_data, city)
            
            hourly_records = transform_hourly_data(weather_data, city)
            daily_stats = transform_daily_data(weather_data, city)
            
            load_hourly_data(ch_client, hourly_records)
            load_daily_data(ch_client, daily_stats)
            
            notification = send_telegram_notification(daily_stats, hourly_records)
            
            successful_cities.append(city)
            print(f"Completed ETL for {city}")
            print(f"Notification for {notification}")
                
        except Exception as e:
            failed_cities.append(city)
            print(f"Error processing {city}: {e}")
    
    print(f"\nETL Summary:")
    print(f"Successful: {successful_cities}")
    print(f"Failed: {failed_cities}")
    
    return {
        "successful": successful_cities,
        "failed": failed_cities,
        "total_processed": len(successful_cities)
    }


if __name__ == "__main__":
    # Тестовый запуск
    weather_etl(["moscow"])
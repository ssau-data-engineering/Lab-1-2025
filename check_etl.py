from minio import Minio
from datetime import datetime
from load import client
import json

minio_client = Minio(
    "localhost:9000",
    access_key="minioadmin", 
    secret_key="minioadmin",
    secure=False
)
bucket_name = "weather-raw"

cities = ["moscow", "samara"]

def check_minio():
    print("=== Проверка MinIO ===")
    for city in cities:
        object_name = f"{city}_2025-12-11.json"
        found = minio_client.bucket_exists(bucket_name) and minio_client.stat_object(bucket_name, object_name)
        if found:
            print(f"Файл {object_name} найден в бакете {bucket_name}")
        else:
            print(f"Ошибка: файл {object_name} не найден!")
    print()

def check_clickhouse():
    print("=== Проверка ClickHouse ===")
    for city in cities:
        city_name = city.capitalize()
        
        hourly_res = client.query(f"""
            SELECT count(*), min(time), max(time) 
            FROM weather_hourly 
            WHERE city='{city_name}'
        """).result_rows
        hourly_count, min_time, max_time = hourly_res[0]
        print(f"{city_name} hourly: {hourly_count} строк, диапазон {min_time} — {max_time}")

        daily_res = client.query(f"""
            SELECT count(*), min(date), max(date) 
            FROM weather_daily 
            WHERE city='{city_name}'
        """).result_rows
        daily_count, min_date, max_date = daily_res[0]
        print(f"{city_name} daily: {daily_count} строк, диапазон {min_date} — {max_date}")
    print()

def check_json_vs_clickhouse():
    print("=== Сравнение данных JSON и ClickHouse ===")
    for city in cities:
        city_name = city.capitalize()
        object_name = f"{city}_2025-12-11.json"

        data = minio_client.get_object(bucket_name, object_name)
        json_data = json.load(data)
        hourly_json = json_data["hourly"]["time"]

        ch_res = client.query(f"""
            SELECT time FROM weather_hourly 
            WHERE city='{city_name}' 
            ORDER BY time
        """).result_rows
        ch_times = [row[0].isoformat() for row in ch_res]

        if len(hourly_json) == len(ch_times):
            print(f"{city_name}: количество почасовых записей совпадает ({len(hourly_json)})")
        else:
            print(f"{city_name}: ошибка, почасовые записи не совпадают! JSON={len(hourly_json)}, ClickHouse={len(ch_times)}")

if __name__ == "__main__":
    check_minio()
    check_clickhouse()
    check_json_vs_clickhouse()

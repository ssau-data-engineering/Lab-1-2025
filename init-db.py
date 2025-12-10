import clickhouse_connect
import os
from dotenv import load_dotenv

load_dotenv()

CLICKHOUSE_CONFIG = {
    "host": os.getenv("CLICKHOUSE_HOST", "localhost"),
    "port": int(os.getenv("CLICKHOUSE_PORT", 8123)),
    "username": os.getenv("CLICKHOUSE_USER", "default"),
    "password": os.getenv("CLICKHOUSE_PASSWORD", "password")
}

def create_tables():
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_CONFIG["host"],
        port=CLICKHOUSE_CONFIG["port"],
        username=CLICKHOUSE_CONFIG["username"],
        password=CLICKHOUSE_CONFIG["password"]
    )

    client.command('CREATE DATABASE IF NOT EXISTS weather')

    client.command('''
        CREATE TABLE IF NOT EXISTS weather.weather_hourly
        (
            city String,
            date DateTime,
            temperature Float32,
            precipitation Float32,
            wind_speed Float32,
            wind_direction Int32
        )
        ENGINE = MergeTree()
        ORDER BY (city, date)
    ''')

    client.command('''
        CREATE TABLE IF NOT EXISTS weather.weather_daily
        (
            city String,
            date Date,
            temp_min Float32,
            temp_max Float32,
            temp_avg Float32,
            precipitation_total Float32,
            wind_max Float32
        )
        ENGINE = MergeTree()
        ORDER BY (city, date)
    ''')

if __name__ == "__main__":
    create_tables()
    print("ClickHouse таблицы успешно созданы")

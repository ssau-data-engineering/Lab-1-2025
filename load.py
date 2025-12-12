import clickhouse_connect
from datetime import datetime

client = clickhouse_connect.get_client(
    host='localhost', 
    port=8123,
    username='default', 
    password='123'
)

def create_tables():
    client.command("""
    CREATE TABLE IF NOT EXISTS weather_hourly (
        city String,
        time DateTime,
        temperature Float32,
        humidity UInt8,
        precipitation Float32,
        windspeed Float32,
        windgusts Float32,
        winddirection UInt16
    ) ENGINE = MergeTree()
    ORDER BY (city, time)
    """)

    client.command("""
    CREATE TABLE IF NOT EXISTS weather_daily (
        city String,
        date Date,
        temperature_min Float32,
        temperature_max Float32,
        temperature_avg Float32,
        precipitation Float32
    ) ENGINE = MergeTree()
    ORDER BY (city, date)
    """)

    print("Tables created or already exist")

def insert_hourly(records):
    rows = [
        (
            r["city"],
            datetime.fromisoformat(r["time"]),
            r["temperature"],
            r["humidity"],
            r["precipitation"],
            r.get("windspeed", 0.0),
            r.get("windgusts", 0.0),
            r.get("winddirection", 0)
        )
        for r in records
    ]

    client.insert("weather_hourly", rows)
    print(f"Inserted {len(rows)} rows into weather_hourly")

def insert_daily(records):
    rows = [
        (
            r["city"],
            datetime.fromisoformat(r["date"]).date(),
            r["temperature_min"],
            r["temperature_max"],
            r["temperature_avg"],
            r["precipitation"]
        )
        for r in records
    ]

    client.insert("weather_daily", rows)
    print(f"Inserted {len(rows)} rows into weather_daily")

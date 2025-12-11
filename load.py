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
        precipitation Float32
    ) ENGINE = MergeTree()
    ORDER BY (city, time)
    """)

    client.command("""
    CREATE TABLE IF NOT EXISTS weather_daily (
        city String,
        date Date,
        temperature Float32,
        humidity Float32,
        precipitation Float32
    ) ENGINE = MergeTree()
    ORDER BY (city, date)
    """)

    print("Tables created or already exist")

def insert_hourly(records):
    rows = [
        (
            r["city"],
            datetime.fromisoformat(r["time"]),  # <-- конвертация в datetime
            r["temperature"],
            r["humidity"],
            r["precipitation"]
        )
        for r in records
    ]
    client.insert("weather_hourly", rows)
    print(f"Inserted {len(rows)} rows into weather_hourly")

def insert_daily(records):
    rows = [
        (
            r["city"],
            datetime.fromisoformat(r["date"]).date(),  # <-- конвертация в date
            r["temperature"],
            r["humidity"],
            r["precipitation"]
        )
        for r in records
    ]
    client.insert("weather_daily", rows)
    print(f"Inserted {len(rows)} rows into weather_daily")

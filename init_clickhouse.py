import clickhouse_connect

client = clickhouse_connect.get_client(
    host="localhost",
    port=8123,
    username="admin",
    password="password"
)

print("Подключились к ClickHouse")

client.command("CREATE DATABASE IF NOT EXISTS default")
print("База данных 'default' готова")

create_hourly = """
CREATE TABLE IF NOT EXISTS default.weather_hourly
(
    city           String,
    dt             DateTime('Europe/Moscow'),
    temperature    Float32,
    precipitation  Float32,
    wind_speed     Float32,
    wind_direction Float32,
    inserted_at    DateTime DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (city, dt)
PARTITION BY toYYYYMM(dt);
"""

client.command(create_hourly)
print("Таблица 'weather_hourly' создана")

create_daily = """
CREATE TABLE IF NOT EXISTS default.weather_daily
(
    city               String,
    date               Date,
    temp_min           Float32,
    temp_max           Float32,
    temp_avg           Float32,
    precipitation_sum  Float32,
    inserted_at        DateTime DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (city, date);
"""

client.command(create_daily)
print("Таблица 'weather_daily' создана")

tables = client.query("SHOW TABLES FROM default LIKE 'weather_%'")
print("\nТекущие таблицы:")
for row in tables.named_results():
    print(f"  - {row['name']}")
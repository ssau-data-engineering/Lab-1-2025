CREATE DATABASE IF NOT EXISTS weather_db;

CREATE TABLE IF NOT EXISTS weather_db.weather_hourly (
    city String,
    forecast_time DateTime,
    temperature Float32,
    precipitation Float32,
    wind_speed Float32,
    wind_direction Float32
) ENGINE = MergeTree()
ORDER BY (city, forecast_time);

CREATE TABLE IF NOT EXISTS weather_db.weather_daily (
    city String,
    forecast_date Date,
    min_temp Float32,
    max_temp Float32,
    avg_temp Float32,
    total_precip Float32
) ENGINE = MergeTree()
ORDER BY (city, forecast_date);


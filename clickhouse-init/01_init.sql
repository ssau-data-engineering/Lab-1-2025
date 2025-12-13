CREATE DATABASE IF NOT EXISTS weather;

CREATE TABLE IF NOT EXISTS weather.weather_daily(
    city String,
    latitude Float32,
    longitude Float32,
    date Date,
    min_temperature Float32,
    max_temperature Float32,
    avg_temperature Float32,
    precipitation_sum Float32
) ENGINE = MergeTree
ORDER BY (city, date);

CREATE TABLE IF NOT EXISTS weather.weather_hourly(
    city String,
    latitude Float32,
    longitude Float32,
    date Date,
    hour UInt8,
    temperature Float32,
    windspeed Float32,
    winddirection Float32,
    precipitation Float32
) ENGINE = MergeTree
ORDER BY (city, date);

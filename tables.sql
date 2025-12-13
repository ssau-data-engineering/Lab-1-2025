CREATE DATABASE IF NOT EXISTS weather;

CREATE TABLE IF NOT EXISTS weather.hourly_forecasts
(
    location String,
    forecast_date Date,
    hour_of_day UInt8,
    temperature Float32,
    rain_chance UInt8,
    wind_velocity Float32,
    wind_bearing UInt16
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(forecast_date)
ORDER BY (location, forecast_date, hour_of_day);

CREATE TABLE IF NOT EXISTS weather.daily_summaries
(
    location String,
    summary_date Date,
    min_temperature Float32,
    max_temperature Float32,
    avg_temperature Float32,
    total_precipitation Float32
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(summary_date)
ORDER BY (location, summary_date);
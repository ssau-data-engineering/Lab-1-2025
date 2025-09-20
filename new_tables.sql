CREATE TABLE IF NOT EXISTS weather.weather_hourly
(
    city             String,
    forecast_date    Date,
    forecast_hour    DateTime,
    temperature_c    Float32,
    precipitation_mm Float32,
    wind_speed_ms    Float32,
    wind_direction   UInt16
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(forecast_date)
ORDER BY (city, forecast_hour);

CREATE TABLE IF NOT EXISTS weather.weather_daily
(
    city                 String,
    forecast_date        Date,
    temp_min_c           Float32,
    temp_max_c           Float32,
    temp_avg_c           Float32,
    precipitation_sum_mm Float32,
    wind_speed_max_ms    Float32
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(forecast_date)
ORDER BY (city, forecast_date);

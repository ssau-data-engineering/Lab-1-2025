-- Почасовые данные
CREATE TABLE IF NOT EXISTS weather_hourly (
    city_id UInt16,
    city_name String,
    forecast_time DateTime,
    temperature Float32,
    precipitation Float32,
    wind_speed Float32,
    wind_direction UInt16,
    data_loaded_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (city_id, forecast_time);

-- Дневные данные
CREATE TABLE IF NOT EXISTS weather_daily (
    city_id UInt16,
    city_name String,
    forecast_date Date,
    min_temp Float32,
    max_temp Float32,
    avg_temp Float32,
    total_precipitation Float32,
    data_loaded_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (city_id, forecast_date);
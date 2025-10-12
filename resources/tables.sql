CREATE TABLE IF NOT EXISTS weather_hourly (
    city String,
    datetime DateTime,
    temperature Float32,
    precipitation Float32,
    wind_speed Float32,
    wind_direction Float32
) ENGINE = MergeTree()
ORDER BY (city, datetime);

CREATE TABLE IF NOT EXISTS weather_daily (
    city String,
    date Date,
    temp_min Float32,
    temp_max Float32,
    temp_avg Float32,
    precipitation_total Float32
) ENGINE = MergeTree()
ORDER BY (city, date);

CREATE TABLE IF NOT EXISTS tg_bot_users (
    user_id String,
    city String,
    conversation_id String,
) ENGINE = MergeTree()
ORDER BY (user_id)
CREATE DATABASE IF NOT EXISTS weather;

-- Поменял движок, была ошибка с токеном
CREATE TABLE IF NOT EXISTS weather.weather_hourly
(
    city String,
    timestamp DateTime,
    temperature Float32,
    windspeed Float32,
    winddirection Float32,
    precipitation Float32
) ENGINE = Log(); 

CREATE TABLE IF NOT EXISTS weather.weather_daily
(
    city String,
    date Date,
    temp_min Float32,
    temp_max Float32,
    temp_avg Float32,
    precipitation_total Float32
) ENGINE = Log();
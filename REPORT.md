# Отчёт по лабораторной работе №1: ETL‑пайплайн для погодных данных

## 1. Архитектура

Разработан ETL‑пайплайн для получения, обработки и хранения прогноза погоды с последующей отправкой уведомлений в Telegram.  

**Схема работы:**

1. **Extract** → извлечение данных с Open‑Meteo API.  
2. **Transform** → преобразование данных в табличный формат для хранения в ClickHouse.  
3. **Load** → загрузка данных в ClickHouse и хранение сырого JSON в MinIO.  
4. **Notification** → отправка краткого прогноза в Telegram пользователям, зарегистрированным в ClickHouse.  

**Используемые инструменты:**

| Инструмент | Назначение |
|------------|------------|
| Prefect    | Оркестрация ETL‑пайплайна, управление задачами |
| ClickHouse | Быстрое хранение агрегированных данных (таблицы `weather_hourly` и `weather_daily`) |
| MinIO      | Объектное хранилище для сырых данных API |
| Open‑Meteo | Публичный API прогноза погоды |
| Telegram Bot API | Отправка уведомлений пользователям |
| Docker Compose | Локальная изоляция окружения, запуск всех сервисов |
| python‑telegram-bot | Асинхронная интеграция с Telegram |

---

## 2. Источник данных

Использован **Open‑Meteo API** (https://open-meteo.com/) для прогноза погоды на следующие 7 дней.  

**Параметры запроса:**

- Города: Самара, Москва  
- Параметры: температура, осадки, скорость и направление ветра  
- Интервал: почасовой  
- Формат ответа: JSON  

`curl https://api.open-meteo.com/v1/forecast?latitude=53.183&longitude=50.133&current=temperature_2m,wind_speed_10m&hourly=temperature_2m,relative_humidity_2m,wind_speed_10m&start_date=2025-10-13&end_date=2025-10-13`

**Response body:**
```json
{
    "latitude": 53.1875,
    "longitude": 50.125,
    "generationtime_ms": 0.10454654693603516,
    "utc_offset_seconds": 0,
    "timezone": "GMT",
    "timezone_abbreviation": "GMT",
    "elevation": 53.0,
    "current_units": {
        "time": "iso8601",
        "interval": "seconds",
        "temperature_2m": "°C",
        "wind_speed_10m": "km/h"
    },
    "current": {
        "time": "2025-10-12T13:00",
        "interval": 900,
        "temperature_2m": 10.6,
        "wind_speed_10m": 4.6
    },
    "hourly_units": {
        "time": "iso8601",
        "temperature_2m": "°C",
        "relative_humidity_2m": "%",
        "wind_speed_10m": "km/h"
    },
    "hourly": {
        "time": [
            "2025-10-13T00:00",
            "2025-10-13T01:00",
            "2025-10-13T02:00",
            "2025-10-13T03:00",
            "2025-10-13T04:00",
            "2025-10-13T05:00",
            "2025-10-13T06:00",
            "2025-10-13T07:00",
            "2025-10-13T08:00",
            "2025-10-13T09:00",
            "2025-10-13T10:00",
            "2025-10-13T11:00",
            "2025-10-13T12:00",
            "2025-10-13T13:00",
            "2025-10-13T14:00",
            "2025-10-13T15:00",
            "2025-10-13T16:00",
            "2025-10-13T17:00",
            "2025-10-13T18:00",
            "2025-10-13T19:00",
            "2025-10-13T20:00",
            "2025-10-13T21:00",
            "2025-10-13T22:00",
            "2025-10-13T23:00"
        ],
        "temperature_2m": [
            8.7,
            8.6,
            8.6,
            8.5,
            8.5,
            8.5,
            9.0,
            10.2,
            11.3,
            12.2,
            11.7,
            12.0,
            11.9,
            11.8,
            11.4,
            11.2,
            12.0,
            11.7,
            11.2,
            10.9,
            10.7,
            10.6,
            10.1,
            9.9
        ],
        "relative_humidity_2m": [
            93,
            94,
            93,
            94,
            93,
            91,
            83,
            71,
            67,
            60,
            67,
            68,
            71,
            73,
            79,
            80,
            73,
            76,
            79,
            82,
            82,
            81,
            85,
            87
        ],
        "wind_speed_10m": [
            6.5,
            7.2,
            8.4,
            8.4,
            9.5,
            10.2,
            10.4,
            9.6,
            12.9,
            14.8,
            15.5,
            15.2,
            14.5,
            13.7,
            12.9,
            13.2,
            12.1,
            9.7,
            5.0,
            2.1,
            0.4,
            1.1,
            1.8,
            2.1
        ]
    }
}
```
Сырые данные сохраняются в MinIO для возможности повторной обработки.

---

## 3. ETL‑этапы

### Extract

- Отправка HTTP-запроса к Open‑Meteo API для каждого города.  
- Сохранение полученного JSON в MinIO (`weather-data` bucket).  
- Логирование успешной загрузки или ошибок.

### Transform

- Извлечение почасовых значений и нормализация для таблицы `weather_hourly`.  
- Расчёт дневной статистики (min, max, avg температуры, суммарные осадки) для `weather_daily`.  
- Приведение типов данных к совместимым с ClickHouse (`datetime`, `float64`).  

### Load

- Загрузка трансформированных данных в ClickHouse через `insert_dataframe`.  
- Обеспечение согласованности типов (числовые значения → float, дата/время → DateTime).  
- Отправка уведомлений в Telegram для зарегистрированных пользователей.  

---

## 4. Качество данных

Реализованы проверки:

- Приведение типов (`float`, `datetime`) перед вставкой в ClickHouse.  
- Проверка наличия пустых строк или NaN в числовых колонках.  
- Логирование ошибок сетевых запросов и вставки данных.  
- Возможные точки сбоя: недоступность API, ошибка соединения с MinIO/ClickHouse, несовпадение типов при вставке данных.  

---

## 5. Результаты

### 5.1 Примеры логов Prefect

```
16:37:48.696 | INFO    | Flow run 'charcoal-cow' - Beginning flow run 'charcoal-cow' for flow 'weather-etl'
2025-10-12 16:37:48 | INFO | pipeline | Fetching weather data for Samara
16:37:48.731 | INFO    | pipeline - Fetching weather data for Samara
2025-10-12 16:37:51 | INFO | pipeline | Data for Samara saved to MinIO
16:37:51.289 | INFO    | pipeline - Data for Samara saved to MinIO
16:37:51.292 | INFO    | Task run 'extract-627' - Finished in state Completed()
2025-10-12 16:37:51 | INFO | pipeline | Transforming data for Samara
16:37:51.364 | INFO    | pipeline - Transforming data for Samara
16:37:51.367 | INFO    | transform - Transforming hourly data for Samara
16:37:51.392 | INFO    | transform - Transformed 168 hourly records for Samara
16:37:51.393 | INFO    | transform - Calculating daily weather stats
16:37:51.420 | INFO    | transform - Generated 7 daily summaries
16:37:51.421 | INFO    | pipeline - Transformation completed for Samara
16:37:51.424 | INFO    | Task run 'transform-5b4' - Finished in state Completed()
2025-10-12 16:37:51 | INFO | pipeline | Transformation completed for Samara
2025-10-12 16:37:51 | INFO | pipeline | Loading hourly data to ClickHouse
16:37:51.480 | INFO    | pipeline - Loading hourly data to ClickHouse
2025-10-12 16:37:51 | INFO | pipeline | Hourly data loaded successfully
2025-10-12 16:37:51 | INFO | pipeline | Loading daily data to ClickHouse
2025-10-12 16:37:51 | INFO | pipeline | Daily data loaded successfully
2025-10-12 16:37:51 | INFO | pipeline | Sending telegram notifications
16:37:51.539 | INFO    | pipeline - Hourly data loaded successfully
16:37:51.539 | INFO    | pipeline - Loading daily data to ClickHouse
16:37:51.549 | INFO    | pipeline - Daily data loaded successfully
16:37:51.550 | INFO    | pipeline - Sending telegram notifications
/Users/dshstnv/ssau/data_engineering/ssau-data-engeneering-lab-1/src/tg.py:90: RuntimeWarning: coroutine 'Bot.send_message' was never awaited
  bot.send_message(chat_id=int(user_id), text=message)
RuntimeWarning: Enable tracemalloc to get the object allocation traceback
2025-10-12 16:38:11 | INFO | pipeline | Notifications sent successfully
```

### 5.2 Пример содержимого таблиц ClickHouse

**weather hourly:**
```
SELECT * FROM weather_hourly LIMIT 3

city  |datetime           |temperature|precipitation|wind_speed|wind_direction|
------+-------------------+-----------+-------------+----------+--------------+
Moscow|2025-10-12 04:00:00|        7.4|          0.0|      10.0|         308.0|
Moscow|2025-10-12 04:00:00|        7.4|          0.0|      10.0|         308.0|
Moscow|2025-10-12 05:00:00|        6.8|          0.0|       8.3|         304.0|
```

**weather daily:**
```
SELECT * FROM weather_daily LIMIT 3

city  |date      |temp_min|temp_max|temp_avg|precipitation_total|
------+----------+--------+--------+--------+-------------------+
Moscow|2025-10-12|     5.1|     9.6|  7.1375|                4.0|
Moscow|2025-10-12|     5.1|     9.6|  7.1375|                4.0|
Moscow|2025-10-13|     3.8|     5.6|4.679167|               16.8|
```

### 5.3 Пример уведомления в telegram
```
🌤 Weather forecast for Samara on 2025-10-12:
Min Temp: 7.5°C
Max Temp: 10.7°C
Avg Temp: 9.237499999999999°C
Precipitation: 2.2 mm
```

## 6 Заключение:

**Сложности**
 - Приведение типов Pandas → ClickHouse (int64 → Float32, datetime64[ns] → DateTime).

 - Настройка MinIO и ClickHouse в одном Docker‑Compose с правильными портами и доступом.

 - Обеспечение корректной работы асинхронного Telegram-бота с ClickHouse.

**Что можно улучшить:**

 - Обработка ошибок сети и API через retry‑механизмы в Prefect.

 - Добавление тестов для ETL‑пайплайна.

 - Поддержка большого количества пользователей в Telegram с асинхронной отправкой сообщений.
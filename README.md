# Отчёт по лабораторной работе №1

## 1. Архитектура решения

Построенный пайплайн реализован в оркестраторе Prefect (файл `module.py`) и разворачивается через `prefect.yaml`. Деплоймент `weather_etl_daily` запускается ежедневно и выполняет flow `weather_etl`. Инфраструктура стартует `docker-compose.yml`, поднимающим три сервиса:

- `clickhouse/clickhouse-server:24.8` — хранилище агрегированных данных;
- `minio/minio:latest` — объектное хранилище для сырых JSON из API;
- `prefecthq/prefect:2-latest` — локальный Prefect Server с UI на `http://localhost:4200`.

Пайплайн состоит из задач Prefect:

1. `extract_weather` получает прогнозы из API open-meteo для Самары и Москвы.
2. `save_raw_to_minio` складывает сырые ответы в MinIO в бакет `bucket`.
3. `transform_hourly` нормализует почасовые признаки для таблицы `weather_hourly`.
4. `transform_daily` агрегирует дневные метрики для `weather_daily`.
5. `load_to_clickhouse` записывает оба набора в ClickHouse.
6. `notify_telegram` отправляет краткий прогноз и предупреждения в Telegram.

Весь код работает в одном Prefect Flow, что упрощает отладку: `python module.py` запускает ту же последовательность, что и деплоймент.

## 2. Источник данных

Используется публичный [Open-Meteo Free Weather API](https://open-meteo.com). Для городов **Москва** (`55.7558, 37.6176`, `Europe/Moscow`) и **Самара** (`53.1959, 50.1008`, `Europe/Samara`) запрашиваются параметры `temperature_2m`, `precipitation`, `windspeed_10m`, `winddirection_10m`. Вызов выполняется к эндпоинту `https://api.open-meteo.com/v1/forecast` с фильтром по дате «завтра» (`start_date == end_date == tomorrow`) и таймаутом 40 секунд. Ответы приходят в формате JSON и содержат массивы почасовых значений для выбранных переменных, что подходит для последующей нормализации.

## 3. Extract → Transform → Load

**Extract.** На каждом запуске flow вычисляет дату завтра относительно `datetime.utcnow()`, формирует запросы для двух городов и извлекает почасовой прогноз. После получения ответа задача `save_raw_to_minio` записывает его в бакет `bucket` по ключу `<город>/<YYYY-MM-DD>.json`. Перед записью бакет создаётся, если отсутствует.

**Transform.** Почасовой блок `transform_hourly` преобразует JSON в `pandas.DataFrame`, переименовывает колонки в бизнес-имена (`temperature_c`, `precipitation_mm`, `wind_speed_ms`, `wind_direction`) и добавляет `forecast_hour` (тип `datetime64`) с дополнительным полем `forecast_date`. На основе этих данных `transform_daily` группирует по городу и дате, вычисляя min/max/avg по температуре, суммарные осадки и максимум ветра. Все шаги работают полностью внутри памяти, что удобно для небольших объёмов данных.

**Load.** Задача `load_to_clickhouse` подключается к локальному ClickHouse (`localhost:8123`, БД `weather`) через `clickhouse_connect`. Почасовые и дневные наборы вставляются отдельными запросами `client.insert`. Структура таблиц описана в `new_tables.sql`, а Docker позволяет автоматически применить DDL при старте контейнера (папка `init_clickhouse`). Завершает flow `notify_telegram`, который формирует сообщение для каждого города и добавляет предупреждение, если `wind_speed_max_ms ≥ 15` или `precipitation_sum_mm ≥ 10`.

## 4. Качество данных и устойчивость

- Используются строгие параметры API (фиксированная дата, конкретные переменные), что исключает несогласованные данные.
- `requests.get(...).raise_for_status()` гарантирует выбрасывание ошибки при неуспешном HTTP статусе; Prefect отразит её в логах и позволит повторить запуск.
- Сохранение сырых ответов в MinIO обеспечивает возможность повторной загрузки без обращений к API.
- Перед загрузкой в ClickHouse дата/время приводятся к типам Pandas, что минимизирует ошибки типов.
- Prefect предоставляет ретраи и алерты (можно расширить), а также позволяет запускать flow вручную для реинициализации данных.

## 5. Результаты и проверка

- **Prefect UI** (порт 4200) отображает деплоймент `weather_etl_daily` и историю запусков. Логи включают шаги извлечения, трансформации и загрузки.
- **MinIO** (порт 9003) содержит бакет `bucket` с файлами `Москва/<дата>.json` и `Самара/<дата>.json`, которые можно просмотреть через Web UI или `mc`.
- **ClickHouse** после выполнения содержит таблицы `weather.weather_hourly` и `weather.weather_daily`. Примеры проверочных запросов:

  ```sql
  SELECT * FROM weather.weather_daily ORDER BY forecast_date DESC LIMIT 5;
  SELECT city, forecast_hour, temperature_c FROM weather.weather_hourly ORDER BY forecast_hour LIMIT 5;
  ```

- **Telegram**: по окончании flow бот отправляет сообщения вида:

  ```
  Прогноз для Самара на 2024-10-15:
  Темп: -1.2 ... 3.8°C (ср. 1.0°C)
  Осадки: 2.5 мм
  Ветер: до 12.8 м/с
  ```

  При сильных осадках или ветре добавляется строка «Внимание: возможны сильные осадки или ветер!».

## 6. Выводы и дальнейшие улучшения

В лабораторной работе реализован полный ETL-цикл: извлечение прогноза, нормализация, агрегация, загрузка и уведомления. Связка Prefect + Docker Compose позволяет локально поднимать всё окружение и воспроизводить результаты. Основные сложности были связаны с настройкой секретов Prefect и согласованием часовых поясов, но они решаются через Prefect Blocks и явное указание `timezone` в запросе.

Потенциальные улучшения:

1. Добавить ретраи и timeouts в Prefect задачах `extract_weather` и `save_raw_to_minio`.
2. Валидация схемы данных перед загрузкой в ClickHouse (например, сравнение с DDL).
3. Расширение оповещений (e-mail, Slack) и хранение дашбордов на базе полученных таблиц.

## 7. Порядок запуска

```bash
# 1. Подготовка виртуального окружения
python -m venv .venv
source .venv/bin/activate
pip install -U pip
pip install prefect==3.4.18 pandas requests boto3 clickhouse-connect

# 2. Регистрация блоков Secret (значения заменить на реальные)
prefect block register -m prefect.blocks.system
prefect block set -n clickhousepassword -t Secret --value "ilovesamara"
prefect block set -n miniouser -t Secret --value "minioadmin"
prefect block set -n miniopassword -t Secret --value "minioadmin"
prefect block set -n telegramtoken -t Secret --value "<TELEGRAM_BOT_TOKEN>"
prefect block set -n telegramchatid -t Secret --value "<CHAT_ID>"

# 3. Запуск инфраструктуры и применение DDL
docker compose up -d
docker exec -i clickhouse clickhouse-client --password ilovesamara < new_tables.sql

# 4. Регистрация деплоймента Prefect
prefect work-pool create etl-pool -t process
prefect deploy -n weather_etl_daily

# 5. Запуск воркера и flow
prefect worker start --pool etl-pool
prefect deployment run "weather_etl/weather_etl_daily"
# Для локальной проверки без Prefect:
python module.py
```

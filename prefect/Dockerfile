FROM python:3.11-slim

WORKDIR /app

# Установка библиотек
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ETL Setup
COPY etl/ /app/etl/

# Prefect Setup
RUN prefect config set PREFECT_API_URL=http://localhost:4200/api

CMD ["prefect", "agent", "start", "-q", "default"]
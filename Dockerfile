FROM python:3.11-slim

WORKDIR /app

# Устанавливаем системные зависимости
RUN apt-get update && apt-get install -y \
    curl \
    wget \
    gcc \
    g++ \
    && rm -rf /var/lib/apt/lists/*

# Копируем requirements и устанавливаем зависимости
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Копируем только необходимые файлы
COPY config.py .
COPY integrations/ ./integrations/
COPY prefect_etl.py .
COPY prefect_deployment.py .

# Создаем не-root пользователя
RUN useradd -m -u 1000 prefectuser && chown -R prefectuser:prefectuser /app
USER prefectuser

# Создаем директории для данных
RUN mkdir -p /app/data /app/logs

# Команда по умолчанию (будет переопределена в docker-compose)
CMD ["sleep", "infinity"]
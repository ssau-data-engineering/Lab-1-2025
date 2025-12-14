import os
from dataclasses import dataclass
from typing import Optional
from dotenv import load_dotenv

load_dotenv()

@dataclass
class Config:
    """Конфигурация приложения"""
    
    # Weather API
    WEATHER_API_URL: str = "https://api.open-meteo.com/v1/forecast"
    
    # Города
    CITIES = {
        "Самара": {"latitude": 53.195, "longitude": 50.103},
        "Москва": {"latitude": 55.7558, "longitude": 37.6173}
    }
    
    # MinIO
    MINIO_ENDPOINT: str = os.getenv("MINIO_ENDPOINT", "localhost:9000")
    MINIO_ACCESS_KEY: str = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    MINIO_SECRET_KEY: str = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    MINIO_SECURE: bool = os.getenv("MINIO_SECURE", "False").lower() == "true"
    MINIO_RAW_BUCKET: str = os.getenv("MINIO_RAW_BUCKET", "weather-raw")
    
    # ClickHouse
    CLICKHOUSE_HOST: str = os.getenv("CLICKHOUSE_HOST", "localhost")
    CLICKHOUSE_PORT: int = int(os.getenv("CLICKHOUSE_PORT", "9002"))  
    CLICKHOUSE_USER: str = os.getenv("CLICKHOUSE_USER", "default")
    CLICKHOUSE_PASSWORD: str = os.getenv("CLICKHOUSE_PASSWORD", "test")
    CLICKHOUSE_DATABASE: str = os.getenv("CLICKHOUSE_DATABASE", "weather_db")
    
    # Telegram
    TELEGRAM_BOT_TOKEN: Optional[str] = os.getenv("TELEGRAM_BOT_TOKEN")
    TELEGRAM_CHAT_ID: Optional[str] = os.getenv("TELEGRAM_CHAT_ID")
    
    # Пороговые значения для предупреждений
    WIND_SPEED_THRESHOLD: float = 10.0  # м/с
    PRECIPITATION_THRESHOLD: float = 5.0  # мм/час

config = Config()
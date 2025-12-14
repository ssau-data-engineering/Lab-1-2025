import requests
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, Any
import logging

# Импорт конфига и MinIO клиента
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import config
from integrations.minio import MinIOClient

logger = logging.getLogger(__name__)

class WeatherAPI:
    """Класс для работы с Free Weather API"""
    
    def __init__(self, use_minio: bool = True):
        self.base_url = config.WEATHER_API_URL
        self.use_minio = use_minio
        
        if self.use_minio:
            try:
                self.minio_client = MinIOClient()
                if not self.minio_client.check_connection():
                    logger.warning("MinIO недоступен, данные будут сохранены локально")
                    self.use_minio = False
            except Exception as e:
                logger.warning(f"Не удалось инициализировать MinIO: {e}")
                self.use_minio = False
        
    def get_forecast(self, city: str, days: int = 2) -> Dict[str, Any]:
        """Получение прогноза погоды для города"""
        
        if city not in config.CITIES:
            raise ValueError(f"Город {city} не найден в конфигурации")
        
        city_data = config.CITIES[city]
        
        params = {
            "latitude": city_data["latitude"],
            "longitude": city_data["longitude"],
            "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_direction_10m",
            "forecast_days": days,
            "timezone": "auto"
        }
        
        try:
            logger.info(f"Запрашиваем прогноз для {city}")
            response = requests.get(self.base_url, params=params, timeout=10)
            response.raise_for_status()
            
            data = response.json()
            data["city"] = city
            data["latitude"] = city_data["latitude"]
            data["longitude"] = city_data["longitude"]
            data["fetched_at"] = datetime.now().isoformat()
            data["api_endpoint"] = self.base_url
            data["request_params"] = params
            
            logger.info(f"Успешно получены данные для {city}")
            
            # Сохраняем сырые данные
            self._save_raw_data(data, city)
            
            return data
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Ошибка при запросе данных для {city}: {e}")
            raise
            
    def _save_raw_data(self, data: Dict[str, Any], city: str):
        """Сохранение сырых данных в MinIO или локально"""
        try:
            if self.use_minio:
                # Сохраняем в MinIO
                object_name = self.minio_client.save_raw_data(data, city, "weather")
                logger.info(f"Сырые данные для {city} сохранены в MinIO: {object_name}")
            else:
                # Сохраняем локально (fallback)
                self._save_raw_data_locally(data, city)
                
        except Exception as e:
            logger.error(f"Ошибка при сохранении сырых данных для {city}: {e}")
            # Fallback на локальное сохранение
            self._save_raw_data_locally(data, city)
    
    def _save_raw_data_locally(self, data: Dict[str, Any], city: str):
        """Локальное сохранение сырых данных (fallback)"""
        try:
            os.makedirs("data/raw", exist_ok=True)
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"data/raw/{city}_{timestamp}.json"
            
            import json
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            
            logger.info(f"Сырые данные для {city} сохранены локально: {filename}")
        except Exception as e:
            logger.error(f"Ошибка при локальном сохранении данных для {city}: {e}")
    
    def get_tomorrow_forecast(self, city: str) -> Dict[str, Any]:
        """Получение прогноза на завтра"""
        forecast = self.get_forecast(city, days=2)
        tomorrow = (datetime.now() + timedelta(days=1)).strftime("%Y-%m-%d")
        
        hourly_data = forecast.get("hourly", {})
        times = hourly_data.get("time", [])
        
        tomorrow_indices = [i for i, t in enumerate(times) if t.startswith(tomorrow)]
        
        tomorrow_forecast = {
            "city": forecast["city"],
            "latitude": forecast["latitude"],
            "longitude": forecast["longitude"],
            "fetched_at": forecast["fetched_at"],
            "forecast_date": tomorrow,
            "hourly": {}
        }
        
        for key, values in hourly_data.items():
            tomorrow_forecast["hourly"][key] = [values[i] for i in tomorrow_indices]
            
        return tomorrow_forecast
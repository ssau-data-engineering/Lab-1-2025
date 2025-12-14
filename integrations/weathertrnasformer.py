import pandas as pd
import numpy as np
from typing import Dict, Any, Tuple
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

class WeatherTransformer:
    """Класс для преобразования данных погоды"""
    
    @staticmethod
    def normalize_hourly_data(raw_data: Dict[str, Any]) -> pd.DataFrame:
        """Нормализация почасовых данных для таблицы weather_hourly"""
        
        hourly_data = raw_data.get("hourly", {})
        
        # Создаем DataFrame
        df = pd.DataFrame({
            "city": raw_data["city"],
            "forecast_date": raw_data["forecast_date"],
            "hour": range(24),  # 0-23 часа
            "temperature": hourly_data.get("temperature_2m", [None]*24),
            "precipitation": hourly_data.get("precipitation", [None]*24),
            "wind_speed": hourly_data.get("wind_speed_10m", [None]*24),
            "wind_direction": hourly_data.get("wind_direction_10m", [None]*24),
            "latitude": raw_data["latitude"],
            "longitude": raw_data["longitude"],
            "fetched_at": raw_data["fetched_at"]
        })
        
        # Преобразуем типы
        numeric_cols = ["temperature", "precipitation", "wind_speed", "wind_direction"]
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')
        
        logger.info(f"Нормализовано {len(df)} почасовых записей для {raw_data['city']}")
        return df
    
    @staticmethod
    def calculate_daily_stats(hourly_df: pd.DataFrame) -> Dict[str, Any]:
        """Расчет дневной статистики для таблицы weather_daily"""
        
        if hourly_df.empty:
            return {}
        
        city = hourly_df["city"].iloc[0]
        forecast_date = hourly_df["forecast_date"].iloc[0]
        
        # Убираем None значения для расчетов
        temp_series = pd.to_numeric(hourly_df["temperature"], errors='coerce')
        precip_series = pd.to_numeric(hourly_df["precipitation"], errors='coerce')
        
        daily_stats = {
            "city": city,
            "date": forecast_date,
            "temp_min": float(temp_series.min()),
            "temp_max": float(temp_series.max()),
            "temp_avg": float(temp_series.mean()),
            "precipitation_total": float(precip_series.sum()),
            "wind_avg": float(pd.to_numeric(hourly_df["wind_speed"], errors='coerce').mean()),
            "records_count": len(hourly_df),
            "fetched_at": hourly_df["fetched_at"].iloc[0]
        }
        
        logger.info(f"Рассчитана дневная статистика для {city} на {forecast_date}")
        return daily_stats
    
    @staticmethod
    def check_alerts(hourly_df: pd.DataFrame) -> Dict[str, Any]:
        """Проверка условий для предупреждений"""
        
        alerts = {
            "strong_wind": False,
            "heavy_precipitation": False,
            "temperature_extremes": False
        }
        
        if hourly_df.empty:
            return alerts
        
        # Проверка сильного ветра
        max_wind = hourly_df["wind_speed"].max()
        alerts["strong_wind"] = max_wind > 10.0  # м/с
        
        # Проверка сильных осадков
        max_precip = hourly_df["precipitation"].max()
        alerts["heavy_precipitation"] = max_precip > 5.0  # мм/час
        
        # Проверка экстремальных температур
        min_temp = hourly_df["temperature"].min()
        max_temp = hourly_df["temperature"].max()
        alerts["temperature_extremes"] = (min_temp < -20) or (max_temp > 35)
        
        # Детали для уведомлений
        alerts["details"] = {
            "max_wind_speed": float(max_wind),
            "max_precipitation": float(max_precip),
            "min_temperature": float(min_temp),
            "max_temperature": float(max_temp)
        }
        
        return alerts
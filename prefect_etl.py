import os
import sys
from datetime import datetime, timedelta
from typing import List, Dict, Any
import pandas as pd
from loguru import logger
from prefect import flow, task, get_run_logger
from prefect.tasks import task_input_hash
from prefect.context import get_run_context
from datetime import datetime as dt

# Добавляем путь для импортов
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from config import config
from integrations.weatherApi import WeatherAPI
from integrations.weathertrnasformer import WeatherTransformer
from integrations.clickhouse import ClickHouseClient
from integrations.tg import TelegramNotifier
from integrations.minio import MinIOClient


@task(name="check_infrastructure", retries=2, retry_delay_seconds=30)
def check_infrastructure_task():
    """Проверка инфраструктуры"""
    logger = get_run_logger()
    logger.info("🔍 Проверка инфраструктуры...")
    
    checks = {
        "Weather API": True,
        "MinIO": False,
        "ClickHouse": False,
        "Telegram Bot": False
    }
    
    # Проверка MinIO
    try:
        minio_client = MinIOClient()
        checks["MinIO"] = minio_client.check_connection()
    except Exception as e:
        logger.warning(f"MinIO недоступен: {e}")
    
    # Проверка ClickHouse
    try:
        clickhouse = ClickHouseClient()
        checks["ClickHouse"] = clickhouse.check_connection()
    except Exception as e:
        logger.warning(f"ClickHouse недоступен: {e}")
    
    # Проверка Telegram
    try:
        telegram = TelegramNotifier()
        checks["Telegram Bot"] = telegram.is_configured()
    except Exception as e:
        logger.warning(f"Telegram не настроен: {e}")
    
    # Вывод результатов
    logger.info("Статус инфраструктуры:")
    for service, status in checks.items():
        status_icon = "✅" if status else "❌"
        logger.info(f"  {status_icon} {service}")
    
    return checks


@task(name="extract_weather_data", retries=3, retry_delay_seconds=60)
def extract_weather_data(city: str) -> Dict[str, Any]:
    """Извлечение данных о погоде для конкретного города"""
    logger = get_run_logger()
    logger.info(f"📡 Извлечение данных для города: {city}")
    
    try:
        weather_api = WeatherAPI()
        raw_data = weather_api.get_tomorrow_forecast(city)
        logger.info(f"✓ Данные получены для {city}")
        return {"city": city, "data": raw_data, "success": True}
    except Exception as e:
        logger.error(f"✗ Ошибка получения данных для {city}: {e}")
        return {"city": city, "data": None, "success": False, "error": str(e)}


@task(name="transform_weather_data")
def transform_weather_data(extraction_result: Dict[str, Any]) -> Dict[str, Any]:
    """Преобразование данных погоды"""
    logger = get_run_logger()
    
    if not extraction_result.get("success", False):
        return {"city": extraction_result["city"], "success": False}
    
    try:
        transformer = WeatherTransformer()
        raw_data = extraction_result["data"]
        city = extraction_result["city"]
        
        # Преобразование данных
        hourly_df = transformer.normalize_hourly_data(raw_data)
        daily_stats = transformer.calculate_daily_stats(hourly_df)
        alerts = transformer.check_alerts(hourly_df)
        alerts['city'] = city
        
        logger.info(f"✓ Данные преобразованы для {city}: {len(hourly_df)} записей")
        
        return {
            "city": city,
            "hourly_data": hourly_df,
            "daily_stats": daily_stats,
            "alerts": alerts,
            "success": True
        }
    except Exception as e:
        logger.error(f"✗ Ошибка преобразования данных для {city}: {e}")
        return {"city": extraction_result["city"], "success": False, "error": str(e)}


@task(name="load_to_clickhouse", retries=2, retry_delay_seconds=30)
def load_to_clickhouse_task(transformed_data: List[Dict[str, Any]]):
    """Загрузка данных в ClickHouse"""
    logger = get_run_logger()
    
    try:
        clickhouse = ClickHouseClient()
        if not clickhouse.check_connection():
            logger.warning("ClickHouse недоступен, пропускаем загрузку")
            return False
        
        # Фильтруем успешные преобразования
        successful_data = [d for d in transformed_data if d.get("success", False)]
        
        if not successful_data:
            logger.warning("Нет данных для загрузки")
            return False
        
        # Подготавливаем данные
        all_hourly = []
        all_daily = []
        
        for data in successful_data:
            all_hourly.append(data["hourly_data"])
            all_daily.append(data["daily_stats"])
        
        # Загружаем данные
        combined_hourly = pd.concat(all_hourly, ignore_index=True)
        hourly_success = clickhouse.insert_hourly_data(combined_hourly)
        daily_success = clickhouse.insert_daily_data(all_daily)
        
        if hourly_success and daily_success:
            logger.info(f"✓ Данные загружены в ClickHouse: {len(successful_data)} городов")
            return True
        else:
            logger.error("✗ Ошибка загрузки данных в ClickHouse")
            return False
            
    except Exception as e:
        logger.error(f"✗ Ошибка при загрузке в ClickHouse: {e}")
        return False


@task(name="save_to_minio")
def save_to_minio_task(transformed_data: List[Dict[str, Any]]):
    """Сохранение данных в MinIO"""
    logger = get_run_logger()
    
    try:
        minio_client = MinIOClient()
        if not minio_client.check_connection():
            logger.warning("MinIO недоступен, пропускаем сохранение")
            return False
        
        successful_data = [d for d in transformed_data if d.get("success", False)]
        
        if not successful_data:
            return False
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        # Сохраняем почасовые данные
        all_hourly = []
        all_daily = []
        
        for data in successful_data:
            all_hourly.append(data["hourly_data"])
            all_daily.append(data["daily_stats"])
        
        combined_hourly = pd.concat(all_hourly, ignore_index=True)
        
        # Загружаем в MinIO
        minio_client.upload_dataframe(
            combined_hourly,
            "weather-data",
            f"hourly/{timestamp}/hourly_data.parquet"
        )
        
        daily_df = pd.DataFrame(all_daily)
        minio_client.upload_dataframe(
            daily_df,
            "weather-data",
            f"daily/{timestamp}/daily_stats.parquet"
        )
        
        logger.info(f"✓ Данные сохранены в MinIO: {len(successful_data)} городов")
        return True
        
    except Exception as e:
        logger.error(f"✗ Ошибка сохранения в MinIO: {e}")
        return False


@task(name="send_telegram_notifications")
def send_telegram_notifications_task(transformed_data: List[Dict[str, Any]]):
    """Отправка уведомлений в Telegram"""
    logger = get_run_logger()
    
    try:
        telegram = TelegramNotifier()
        if not telegram.is_configured():
            logger.info("Telegram не настроен, пропускаем уведомления")
            return False
        
        successful_data = [d for d in transformed_data if d.get("success", False)]
        
        if not successful_data:
            return False
        
        all_daily = [d["daily_stats"] for d in successful_data]
        all_alerts = [d["alerts"] for d in successful_data]
        
        success = telegram.send_weather_forecast(all_daily, all_alerts)
        
        if success:
            logger.info("✓ Уведомления отправлены в Telegram")
        else:
            logger.warning("⚠ Не удалось отправить уведомления в Telegram")
        
        return success
        
    except Exception as e:
        logger.error(f"✗ Ошибка отправки уведомлений: {e}")
        return False


@task(name="log_pipeline_results")
def log_pipeline_results_task(transformed_data: List[Dict[str, Any]]):
    """Логирование результатов пайплайна"""
    logger = get_run_logger()
    
    successful_data = [d for d in transformed_data if d.get("success", False)]
    
    logger.info("=" * 60)
    logger.info("📊 ИТОГОВАЯ СТАТИСТИКА:")
    logger.info("=" * 60)
    
    if successful_data:
        daily_df = pd.DataFrame([d["daily_stats"] for d in successful_data])
        logger.info(f"\n{daily_df[['city', 'temp_min', 'temp_max', 'precipitation_total', 'wind_avg']].to_string(index=False)}")
        
        # Проверяем предупреждения
        cities_with_alerts = []
        for data in successful_data:
            alerts = data["alerts"]
            if alerts.get('strong_wind') or alerts.get('heavy_precipitation'):
                cities_with_alerts.append(data["city"])
        
        if cities_with_alerts:
            logger.warning(f"\n⚠️  ПРЕДУПРЕЖДЕНИЯ для городов: {', '.join(cities_with_alerts)}")
    
    logger.info(f"\n✅ Успешно обработано городов: {len(successful_data)}/{len(transformed_data)}")
    return len(successful_data)


@flow(name="weather-etl-pipeline", log_prints=True)
def weather_etl_flow():
    """Основной ETL пайплайн"""
    logger = get_run_logger()
    
    logger.info("=" * 60)
    logger.info("🚀 Запуск Weather ETL пайплайна")
    logger.info(f"Время: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 60)
    
    # 1. Проверка инфраструктуры
    infrastructure_status = check_infrastructure_task()
    
    # 2. Параллельная обработка городов
    extraction_results = []
    for city in config.CITIES.keys():
        extraction_result = extract_weather_data.submit(city)
        extraction_results.append(extraction_result)
    
    # 3. Преобразование данных (после завершения всех экстракций)
    transformed_data = []
    for result in extraction_results:
        if result.result().get("success", False):
            transformed = transform_weather_data.submit(result)
            transformed_data.append(transformed)
    
    # Ждем завершения всех преобразований
    transformed_results = [t.result() for t in transformed_data]
    
    # 4. Параллельная загрузка данных (если ClickHouse доступен)
    load_success = False
    if infrastructure_status.get("ClickHouse", False):
        load_success = load_to_clickhouse_task.submit(transformed_results)
    
    # 5. Сохранение в MinIO (если доступен)
    minio_success = False
    if infrastructure_status.get("MinIO", False):
        minio_success = save_to_minio_task.submit(transformed_results)
    
    # 6. Отправка уведомлений
    telegram_success = False
    if infrastructure_status.get("Telegram Bot", False):
        telegram_success = send_telegram_notifications_task.submit(transformed_results)
    
    # 7. Логирование результатов
    successful_cities = log_pipeline_results_task.submit(transformed_results)
    
    # 8. Отправка финального статуса
    if infrastructure_status.get("Telegram Bot", False):
        try:
            telegram = TelegramNotifier()
            if successful_cities.result() > 0:
                telegram.send_pipeline_status(success=True, 
                                            cities_processed=successful_cities.result())
            else:
                telegram.send_pipeline_status(success=False, 
                                            error_msg="Не удалось обработать ни один город")
        except Exception as e:
            logger.error(f"Ошибка отправки финального статуса: {e}")
    
    logger.info("=" * 60)
    logger.info("🏁 Пайплайн завершен")
    logger.info("=" * 60)
    
    return {
        "total_cities": len(config.CITIES.keys()),
        "successful_cities": successful_cities.result(),
        "clickhouse_loaded": load_success.result() if infrastructure_status.get("ClickHouse", False) else False,
        "minio_saved": minio_success.result() if infrastructure_status.get("MinIO", False) else False,
        "telegram_notified": telegram_success.result() if infrastructure_status.get("Telegram Bot", False) else False
    }


@flow(name="scheduled-weather-etl", log_prints=True)
def scheduled_weather_etl():
    """Запланированный запуск ETL"""
    result = weather_etl_flow()
    return result


if __name__ == "__main__":
    # Создаем структуру директорий
    os.makedirs("logs", exist_ok=True)
    os.makedirs("data", exist_ok=True)
    
    # Запускаем пайплайн
    weather_etl_flow()
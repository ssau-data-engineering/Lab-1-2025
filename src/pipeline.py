from prefect import flow, task

from extract import fetch_weather, save_to_minio, CITIES
from logger import get_logger
from load import load_hourly, load_daily
from tg import send_weather_forecast
from transform import transform_hourly, transform_daily

log = get_logger("pipeline")

@task
def extract(city):
    log.info(f"Fetching weather data for {city}")
    try:
        data = fetch_weather(city)
        save_to_minio(city, data)
        log.info(f"Data for {city} saved to MinIO")
        return data
    except Exception as e:
        log.error(f"Failed to fetch or save data for {city}: {e}")
        raise

@task
def transform(data, city):
    log.info(f"Transforming data for {city}")
    try:
        df_hourly = transform_hourly(data, city)
        df_daily = transform_daily(df_hourly)
        log.info(f"Transformation completed for {city}")
        return df_hourly, df_daily
    except Exception as e:
        log.error(f"Transformation failed for {city}: {e}")
        raise

@task
def load(df_hourly, df_daily):
    log.info("Loading hourly data to ClickHouse")
    try:
        load_hourly(df_hourly)
        log.info("Hourly data loaded successfully")
    except Exception as e:
        log.error(f"Failed to load hourly data: {e}")
        raise

    log.info("Loading daily data to ClickHouse")
    try:
        load_daily(df_daily)
        log.info("Daily data loaded successfully")
    except Exception as e:
        log.error(f"Failed to load daily data: {e}")
        raise

    log.info("Sending telegram notifications")
    try:
        send_weather_forecast(df_daily)
        log.info("Notifications sent successfully")
    except Exception as e:
        log.error(f"Failed to send telegram notifications: {e}")

@flow
def weather_etl():
    for city in CITIES:
        data = extract(city)
        df_hourly, df_daily = transform(data, city)
        load(df_hourly, df_daily)

if __name__ == "__main__":
    weather_etl()

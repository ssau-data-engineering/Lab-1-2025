from prefect import flow
try:
    from .config import CITIES
    from .tasks import (
        extract_weather, save_to_minio, transform_hourly, transform_daily,
        load_hourly, load_daily, send_telegram_notification
    )
except ImportError:
    from config import CITIES
    from tasks import (
        extract_weather, save_to_minio, transform_hourly, transform_daily,
        load_hourly, load_daily, send_telegram_notification
    )

@flow(name="weather_etl")
def weather_flow():
    daily_stats_all = []
    
    for city, coords in CITIES.items():
        raw_data = extract_weather(city, coords["lat"], coords["lon"])
        save_to_minio(city, raw_data)
        df_hourly = transform_hourly(city, raw_data)
        daily_stats = transform_daily(city, df_hourly)
        daily_stats_all.append(daily_stats)
        load_hourly(df_hourly)
        load_daily(daily_stats)
    
    send_telegram_notification(daily_stats_all)

if __name__ == "__main__":
    weather_flow()

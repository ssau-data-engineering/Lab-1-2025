from prefect import flow, task
from src.api import get_tomorrow_forecast
from src.storage import save_raw_data
from src.transform import transform_to_hourly, transform_to_daily
from src.database import init_database, insert_hourly, insert_daily
from src.notifications import format_and_send_summary


# Инициализация бд в ClikHouse
@task(name="Initialize Database", log_prints=True)
def init_database_task():
    print("Running database initialization...")
    init_database()
    print("Database initialization complete.")


# Извлекаем данные с сайта и сохраняем сырые данные в MinIO
@task(retries=2, retry_delay_seconds=30)
def extract_and_save_raw(city):
    print(f"Extracting data for {city}...")
    raw_data = get_tomorrow_forecast(city)

    if raw_data:
        save_raw_data(city, raw_data)
    return raw_data


# Трансформируем данные и загружаем в ClickHouse
@task
def transform_and_load(raw_data, city):
    if not raw_data:
        print(f"Skipping transformation for {city} due to extraction failure.")
        return None, []  # Возвращаем пустой список, чтобы соответствовать типу

    print(f"Transforming data for {city}...")
    hourly_data = transform_to_hourly(raw_data, city)
    daily_summary = transform_to_daily(hourly_data, city)

    print(f"Loading data for {city} into ClickHouse...")
    insert_hourly(hourly_data)
    insert_daily(daily_summary)

    return daily_summary, hourly_data


# Отправялем уведомление в телеграм
@task
def notify(daily_summary):
    if daily_summary:
        print("Sending notification...")
        print("DAILY SUMMARY:", daily_summary)
        format_and_send_summary(daily_summary)
    else:
        print("Skipping notification due to no data.")


# Основной ETL
@flow(log_prints=True)
def weather_etl_flow(cities=None):
    if cities is None:
        cities = ["Москва", "Самара"]
    print(f"Starting weather ETL flow for cities: {cities}")

    for city in cities:
        try:
            # Извлекаем
            raw_data = extract_and_save_raw(city)

            # Трансформируем и загружаем
            daily_summary, _ = transform_and_load(raw_data, city)

            # Отправляем уведомление
            notify(daily_summary)

        # На случай ошибок
        except Exception as e:
            print(f"An error occurred for {city}: {e}")


if __name__ == "__main__":
    #print("Initializing database...")
    #init_database()
    #print("DB Done")

    weather_etl_flow()

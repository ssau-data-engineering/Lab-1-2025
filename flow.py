from prefect import flow, task
from storage import save_raw_json
from transform import normalize_hourly, aggregate_daily
from load import create_tables, insert_hourly, insert_daily
from get_weather import get_weather
from notify import send_telegram_message
import time

@task
def fetch_and_save(city, lat, lon):
    data = get_weather(lat, lon)
    save_raw_json(city.lower(), data)
    return city, data

@task
def process(city, data):
    hourly = normalize_hourly(city, data)
    daily = aggregate_daily(hourly)
    return hourly, daily

@task
def notify_weather(city, hourly, daily):
    """Send weather summary to Telegram."""

    now = hourly[0]
    today = daily[0]

    text = (
        f"<b>Погода в {city}</b>\n"
        f"Температура сейчас: {now['temperature']}°C\n"
        f"Влажность: {now['humidity']}%\n"
        f"За сутки:\n"
        f"Температура: {today['temperature']}°C\n"
        f"Влажность: {today['humidity']}%\n"
    )

    send_telegram_message(text)

@flow
def etl_flow():
    create_tables()

    cities = [
        ("Moscow", 55.75, 37.62),
        ("Samara", 53.23, 50.22)
    ]

    for city, lat, lon in cities:
        city, data = fetch_and_save(city, lat, lon)
        hourly, daily = process(city, data)

        insert_hourly(hourly)
        insert_daily(daily)

        notify_weather.submit(city, hourly, daily)

    send_telegram_message("ETL завершён успешно")


if __name__ == "__main__":
    while True: 
        etl_flow()
        time.sleep(30)
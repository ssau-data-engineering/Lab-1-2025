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

def deg_to_direction(deg: float) -> str:
    
    dirs = ["С", "СВ", "В", "ЮВ", "Ю", "ЮЗ", "З", "СЗ"]
    ix = int((deg + 22.5) % 360 / 45)
    return dirs[ix]

@task
def notify_weather(city, hourly, daily):

    now = hourly[0]
    today = daily[0]

    t_now = round(now["temperature"], 2)
    w_now = round(now["windspeed"], 2)
    g_now = round(now["windgusts"], 2)
    h_now = round(now["humidity"], 2)

    t_min = round(today["temperature_min"], 2)
    t_max = round(today["temperature_max"], 2)
    t_avg = round(today["temperature_avg"], 2)
    precip = round(today["precipitation"], 2)

    wind_dir = deg_to_direction(now["winddirection"])

    max_wind = max(h["windspeed"] for h in hourly)
    max_gust = max(h["windgusts"] for h in hourly)
    total_precip = today["precipitation"]

    warnings = []
    if max_wind >= 10 or max_gust >= 15:
        warnings.append("<b>Ожидается сильный ветер!</b>")
    if total_precip >= 5:
        warnings.append("<b>Сильные осадки возможны.</b>")

    warn_text = "\n".join(warnings) if warnings else "Без предупреждений."

    text = (
        f"<b>Погода в {city}</b>\n"
        f"Температура сейчас: {t_now}°C\n"
        f"Ветер: {w_now} м/с (порывы до {g_now} м/с)\n"
        f"Направление: {wind_dir}\n"
        f"Влажность: {h_now}%\n\n"

        f"<b>Прогноз на сутки:</b>\n"
        f"Минимальная температура: {t_min}°C\n"
        f"Максимальная температура: {t_max}°C\n"
        f"Средняя температура: {t_avg}°C\n"
        f"Осадки за сутки: {precip} мм\n\n"

        f"<b>Предупреждения:</b>\n"
        f"{warn_text}"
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
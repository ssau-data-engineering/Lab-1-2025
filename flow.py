from prefect import flow, task
from storage import save_raw_json
from transform import normalize_hourly, aggregate_daily
from load import create_tables, insert_hourly, insert_daily
from get_weather import get_weather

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

if __name__ == "__main__":
    etl_flow()

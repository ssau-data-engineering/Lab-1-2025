import requests
from datetime import date, timedelta

def get_weather(lat, lon):
    # Завтрашняя дата
    tomorrow = date.today() + timedelta(days=1)

    # Запрашиваем почасовой прогноз
    url = "https://api.open-meteo.com/v1/forecast"

    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": "temperature_2m,relativehumidity_2m,precipitation",
        "timezone": "auto",
        "start_date": tomorrow.isoformat(),
        "end_date": tomorrow.isoformat()
    }

    response = requests.get(url, params=params)
    response.raise_for_status()

    return response.json()

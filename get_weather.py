import requests
from datetime import date, timedelta

def get_weather(lat, lon):
    tomorrow = date.today() + timedelta(days=1)

    url = "https://api.open-meteo.com/v1/forecast"

    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": (
            "temperature_2m,"
            "relativehumidity_2m,"
            "precipitation,"
            "windspeed_10m,"
            "winddirection_10m,"
            "windgusts_10m"
        ),
        "timezone": "auto",
        "start_date": tomorrow.isoformat(),
        "end_date": tomorrow.isoformat(),
        "windspeed_unit": "ms" 
    }

    response = requests.get(url, params=params)
    response.raise_for_status()

    return response.json()

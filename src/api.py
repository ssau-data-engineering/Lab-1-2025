import requests
from datetime import datetime, timedelta

# Города и координаты (широта + долгота)
Geoloc = {"Москва": {"lat": 55.7558, "lon": 37.6173},
          "Самара": {"lat": 53.1955, "lon": 50.1018}}


# Прогноз погоды на завтра
def get_tomorrow_forecast(city_name):
    if city_name not in Geoloc:  # Проверяем координаты города
        print(f"Coordinates {city_name} not found.")
        return None

    coords = Geoloc[city_name]  # Получаем нашу широту и долготу

    # Определяем дату завтрашего дня
    tomorrow = datetime.now() + timedelta(days=1)
    tomorrow_str = tomorrow.strftime('%Y-%m-%d')  # Формат: YYYY-MM-DD

    # Берем url open meteo, чтобы потом забрать с него данные
    url = "https://api.open-meteo.com/v1/forecast"

    # Параметры запроса
    params = {
        "latitude": coords["lat"],  # Широта
        "longitude": coords["lon"],  # Долгота
        "hourly": "temperature_2m,precipitation,windspeed_10m,winddirection_10m",  # Почасовые данные
        "start_date": tomorrow_str,  # Начальная дата
        "end_date": tomorrow_str,  # Конечная
        "timezone": "Europe/Moscow"  # Часовой пояс
    }

    try:
        # Пробуем сделать запрос
        response = requests.get(url, params=params)

        # Проверяем наличие ошибок
        response.raise_for_status()  # Если 400-500 с чем-то, то будет исключение

        # Если же успех, то возращаем в формате json
        return response.json()

    # Здесь у нас ошибки
    except requests.exceptions.RequestException as e:

        print(f"Error for {city_name}: {e}") # Формат: ошибка для такого-то города - сама ошибка

        return None

from datetime import datetime
import statistics

# Сопоставление ID городов (для ClickHouse)
city_IDs = {"Москва": 1, "Самара": 2}


# Нормализуем сырые данные в список почасовых записей
def transform_to_hourly(raw_data, city_name):
    if not raw_data or 'hourly' not in raw_data:
        return []

    hourly_data = []
    city_id = city_IDs.get(city_name, 0)

    # Open-Meteo возвращает данные как списки значений и отдельный список временных меток
    times = raw_data['hourly']['time']
    temperatures = raw_data['hourly']['temperature_2m']
    precipitations = raw_data['hourly']['precipitation']
    wind_speeds = raw_data['hourly']['windspeed_10m']
    wind_directions = raw_data['hourly']['winddirection_10m']

    for i in range(len(times)):
        forecast_time = datetime.fromisoformat(times[i])

        # В столбик нагляднее
        record = {
            "city_id": city_id,
            "city_name": city_name,
            "forecast_time": forecast_time,
            "temperature": temperatures[i],
            "precipitation": precipitations[i],
            "wind_speed": wind_speeds[i],
            "wind_direction": wind_directions[i],
        }
        hourly_data.append(record)

    return hourly_data


# Переделываем почасовые данные в дневные
def transform_to_daily(hourly_data, city_name) :

    if not hourly_data:
        return None

    city_id = city_IDs.get(city_name, 0)

    temperatures = [h['temperature'] for h in hourly_data]
    precipitation = [h['precipitation'] for h in hourly_data]

    # Дата прогноза - это дата первого часа в списке
    forecast_date = hourly_data[0]['forecast_time'].date()

    daily_summary = {
        "city_id": city_id,
        "city_name": city_name,
        "forecast_date": forecast_date,
        "min_temp": min(temperatures),
        "max_temp": max(temperatures),
        "avg_temp": statistics.mean(temperatures),
        "total_precipitation": sum(precipitation),
    }

    return daily_summary

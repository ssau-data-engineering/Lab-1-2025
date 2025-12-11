def normalize_hourly(city_name: str, data: dict):
    hourly = data["hourly"]
    records = []

    times = hourly["time"]
    temperatures = hourly["temperature_2m"]
    humidities = hourly["relativehumidity_2m"]
    precipitations = hourly["precipitation"]

    for i in range(len(times)):
        records.append({
            "city": city_name,
            "time": times[i],
            "temperature": temperatures[i],
            "humidity": humidities[i],
            "precipitation": precipitations[i]
        })

    return records


def aggregate_daily(hourly_records):
    daily = {}
    for r in hourly_records:
        city = r["city"]
        date_only = r["time"].split("T")[0]

        key = (city, date_only)
        if key not in daily:
            daily[key] = {"temperature": [], "humidity": [], "precipitation": 0}

        daily[key]["temperature"].append(r["temperature"])
        daily[key]["humidity"].append(r["humidity"])
        daily[key]["precipitation"] += r["precipitation"]

    daily_records = []
    for (city, day), values in daily.items():
        daily_records.append({
            "city": city,
            "date": day,
            "temperature": sum(values["temperature"]) / len(values["temperature"]),
            "humidity": sum(values["humidity"]) / len(values["humidity"]),
            "precipitation": values["precipitation"]
        })

    return daily_records

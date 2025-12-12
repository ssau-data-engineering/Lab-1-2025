def normalize_hourly(city_name: str, data: dict):
    hourly = data["hourly"]
    records = []

    times = hourly["time"]
    temperatures = hourly["temperature_2m"]
    humidities = hourly["relativehumidity_2m"]
    precipitations = hourly["precipitation"]

    windspeed = hourly.get("windspeed_10m")
    windgusts = hourly.get("windgusts_10m")
    winddirection = hourly.get("winddirection_10m")

    for i in range(len(times)):
        r = {
            "city": city_name,
            "time": times[i],
            "temperature": temperatures[i],
            "humidity": humidities[i],
            "precipitation": precipitations[i]
        }

        if windspeed:
            r["windspeed"] = windspeed[i]
        if windgusts:
            r["windgusts"] = windgusts[i]
        if winddirection:
            r["winddirection"] = winddirection[i]

        records.append(r)

    return records

def aggregate_daily(hourly_records):
    daily = {}

    for r in hourly_records:
        city = r["city"]
        date_only = r["time"].split("T")[0]

        key = (city, date_only)
        if key not in daily:
            daily[key] = {
                "temperatures": [],
                "precipitation": 0
            }

        daily[key]["temperatures"].append(r["temperature"])
        daily[key]["precipitation"] += r["precipitation"]

    daily_records = []
    for (city, day), values in daily.items():
        temps = values["temperatures"]

        daily_records.append({
            "city": city,
            "date": day,
            "temperature_min": min(temps),
            "temperature_max": max(temps),
            "temperature_avg": sum(temps) / len(temps),
            "precipitation": values["precipitation"]
        })

    return daily_records
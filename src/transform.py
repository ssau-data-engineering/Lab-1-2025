import pandas as pd
import logging
from io import BytesIO

log = logging.getLogger("transform")
log.setLevel(logging.INFO)

def transform_hourly(raw_data: dict, city: str) -> pd.DataFrame:
    """Normalize hourly weather data from Open-Meteo API into flat structure."""
    log.info(f"Transforming hourly data for {city}")

    hourly = raw_data.get("hourly", {})
    if not hourly or "time" not in hourly:
        log.warning(f"No hourly data found for {city}")
        return pd.DataFrame()

    df = pd.DataFrame({
        "datetime": pd.to_datetime(hourly.get("time", [])),
        "temperature": hourly.get("temperature_2m", []),
        "precipitation": hourly.get("precipitation", []),
        "wind_speed": hourly.get("wind_speed_10m", []),
        "wind_direction": hourly.get("wind_direction_10m", []),
    })

    df["wind_direction"] = df["wind_direction"].astype(float)

    df["city"] = city

    log.info(f"Transformed {len(df)} hourly records for {city}")

    return df


def transform_daily(hourly_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate hourly data to daily statistics for weather_daily table."""
    if hourly_df.empty:
        log.warning("No hourly data to aggregate")
        return pd.DataFrame()

    log.info("Calculating daily weather stats")
    df_daily = hourly_df.copy()
    df_daily["date"] = df_daily["datetime"].dt.date

    agg = (
        df_daily.groupby(["city", "date"])
        .agg(
            temp_min=("temperature", "min"),
            temp_max=("temperature", "max"),
            temp_avg=("temperature", "mean"),
            precipitation_total=("precipitation", "sum"),
            wind_speed_max=("wind_speed", "max")
        )
        .reset_index()
    )

    log.info(f"Generated {len(agg)} daily summaries")
    return agg


def process_raw_data(raw_bytes: bytes, city: str):
    """Entry point for Prefect — transforms raw JSON from MinIO to structured DataFrames."""
    import json
    try:
        raw_json = json.loads(raw_bytes.decode("utf-8"))
    except Exception as e:
        log.error(f"Failed to decode raw JSON for {city}: {e}")
        raise

    hourly_df = transform_hourly(raw_json, city)
    daily_df = transform_daily(hourly_df)
    return hourly_df, daily_df

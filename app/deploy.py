import os
from pathlib import Path

from prefect import flow
from prefect.schedules import Cron

PROJECT_ROOT = Path(__file__).resolve().parent
POOL = os.getenv("PREFECT_POOL", "local-process")

if __name__ == "__main__":
    flow.from_source(
        source=PROJECT_ROOT,
        entrypoint="weather_etl.py:main_flow",
    ).deploy(
        name="weather-every-minute",
        work_pool_name=POOL,
        schedules=[Cron("* * * * *", timezone="Europe/Moscow")],
    )

from prefect.deployments import Deployment
from prefect.server.schemas.schedules import CronSchedule
from prefect_etl import scheduled_weather_etl
from datetime import datetime

# Создаем deployment с планировщиком
deployment = Deployment.build_from_flow(
    flow=scheduled_weather_etl,
    name="weather-etl-deployment",
    schedule=CronSchedule(cron="0 */3 * * *"),  # Каждые 3 часа
    tags=["weather", "etl", "production"],
    version="1.0.0",
    work_queue_name="weather-queue"
)

if __name__ == "__main__":
    deployment.apply()
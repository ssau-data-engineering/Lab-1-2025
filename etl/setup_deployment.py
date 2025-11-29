import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from etl.flows.weather_etl import weather_etl

def setup_deployment():
    """Создает deployment для weather_etl"""
    
    print("Создаем Prefect deployment...")
    
    weather_etl.serve(
        name="weather-daily-lab",
        interval=3600, 
        parameters={"cities": ["moscow", "samara"]},
        description="ETL пайплайн погоды для лабораторной работы"
    )
    
    print("✅ Deployment создан!")
    print("Flow будет запускаться автоматически каждый час")
    print("Prefect UI: http://localhost:4200")

if __name__ == "__main__":
    setup_deployment()
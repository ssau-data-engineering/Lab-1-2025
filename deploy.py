from prefect import flow
import asyncio

async def create_deployment():
    from etl.flows.weather_etl import weather_etl
    
    deployment_id = await weather_etl.serve(
        name="weather-daily",
        cron="0 16 * * *",
        interval=3600,
        tags=["weather", "etl"],
        parameters={"cities": ["moscow", "samara"]}
    )
    
    print(f"✅ Deployment создан! ID: {deployment_id}")

if __name__ == "__main__":
    asyncio.run(create_deployment())
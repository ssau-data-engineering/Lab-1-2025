from minio import Minio
import json
from datetime import date
from io import BytesIO  # <-- добавлено

client = Minio(
    "localhost:9000",
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)

def save_raw_json(city_name: str, data: dict):
    bucket = "weather-raw"

    filename = f"{city_name}_{date.today().isoformat()}.json"
    json_bytes = json.dumps(data).encode("utf-8")
    
    json_stream = BytesIO(json_bytes)

    client.put_object(
        bucket,
        filename,
        data=json_stream,
        length=len(json_bytes),
        content_type="application/json"
    )

    print(f"Saved: {filename}")
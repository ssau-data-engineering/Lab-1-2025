from minio import Minio
from io import BytesIO
from datetime import datetime
from src.setting import settings
import json


# Создаем пользователя в MinIO
def get_minio_user():
    return Minio(
        settings.minio_endpoint, # Параметры из settings, которые указали ранее
        access_key=settings.minio_access_key,
        secret_key=settings.minio_secret_key,
        secure=False  # Используем http
    )


# Сохраняем json без форматирования и всего остального в MinIO
def save_raw_data(city_name: str, data: dict):
    # Берем и создаем пользователя в MinIO
    user = get_minio_user()

    # Проверяем существует ли наш контейнер или же бакет
    if not user.bucket_exists(settings.minio_bucket_name):
        user.make_bucket(settings.minio_bucket_name)

    # Формируем уникальное имя объекта
    date_str = datetime.now().strftime("%Y-%m-%d")
    object_name = f"weather-raw/{city_name.lower()}/{date_str}.json" # Сырые данные погоды и дата

    # Преобразуем в bytes
    json_data = json.dumps(data, indent=2).encode('utf-8')

    # Создаем объект из байтов на основе нашего сырого файла
    data_stream = BytesIO(json_data)

    user.put_object(
        settings.minio_bucket_name,
        object_name,
        data=data_stream,
        length=len(json_data),
        content_type="application/json"
    ) # Добавляем пользователю полученные данные

    print(f"Saved raw data for {city_name} to MinIO: {object_name}") # Выдаем, что сохранили все успешно для города
    return object_name

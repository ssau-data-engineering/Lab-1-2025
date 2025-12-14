from minio import Minio
from minio.error import S3Error
import json
import io
from datetime import datetime
import logging
from typing import Optional, Dict, Any

# Импорт конфига
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import config

logger = logging.getLogger(__name__)

class MinIOClient:
    """Клиент для работы с MinIO"""
    
    def __init__(self):
        self.client = Minio(
            config.MINIO_ENDPOINT,
            access_key=config.MINIO_ACCESS_KEY,
            secret_key=config.MINIO_SECRET_KEY,
            secure=config.MINIO_SECURE
        )
        self.bucket_name = config.MINIO_RAW_BUCKET
        self._ensure_bucket()
    
    def _ensure_bucket(self):
        """Проверяем существование bucket, создаем если нет"""
        try:
            if not self.client.bucket_exists(self.bucket_name):
                self.client.make_bucket(self.bucket_name)
                logger.info(f"Bucket '{self.bucket_name}' создан")
            else:
                logger.info(f"Bucket '{self.bucket_name}' уже существует")
        except S3Error as e:
            logger.error(f"Ошибка при работе с bucket: {e}")
            raise
    
    def save_raw_data(self, data: Dict[str, Any], city: str, 
                     data_type: str = "weather") -> str:
        """
        Сохранение сырых данных в MinIO
        
        Args:
            data: Данные для сохранения
            city: Название города
            data_type: Тип данных
            
        Returns:
            object_name: Имя сохраненного объекта
        """
        try:
            # Формируем имя файла
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            object_name = f"{data_type}/{city}/{city}_{timestamp}.json"
            
            # Преобразуем данные в JSON
            json_data = json.dumps(data, ensure_ascii=False, indent=2)
            data_bytes = json_data.encode('utf-8')
            data_stream = io.BytesIO(data_bytes)
            data_length = len(data_bytes)
            
            # Загружаем в MinIO
            self.client.put_object(
                bucket_name=self.bucket_name,
                object_name=object_name,
                data=data_stream,
                length=data_length,
                content_type='application/json'
            )
            
            logger.info(f"Данные сохранены в MinIO: {self.bucket_name}/{object_name}")
            return object_name
            
        except S3Error as e:
            logger.error(f"Ошибка при сохранении в MinIO: {e}")
            raise
        except Exception as e:
            logger.error(f"Неожиданная ошибка при сохранении в MinIO: {e}")
            raise
    
    def get_raw_data(self, object_name: str) -> Optional[Dict[str, Any]]:
        """
        Получение сырых данных из MinIO
        
        Args:
            object_name: Имя объекта
            
        Returns:
            Данные в виде словаря или None если ошибка
        """
        try:
            response = self.client.get_object(self.bucket_name, object_name)
            data = response.read().decode('utf-8')
            return json.loads(data)
        except S3Error as e:
            logger.error(f"Ошибка при чтении из MinIO: {e}")
            return None
        except Exception as e:
            logger.error(f"Неожиданная ошибка при чтении из MinIO: {e}")
            return None
        finally:
            response.close()
            response.release_conn()
    
    def list_objects(self, prefix: str = "") -> list:
        """Список объектов в bucket"""
        try:
            objects = self.client.list_objects(self.bucket_name, prefix=prefix, recursive=True)
            return [obj.object_name for obj in objects]
        except S3Error as e:
            logger.error(f"Ошибка при получении списка объектов: {e}")
            return []
    
    def check_connection(self) -> bool:
        """Проверка соединения с MinIO"""
        try:
            # Пытаемся получить список bucket'ов
            buckets = self.client.list_buckets()
            logger.info(f"Соединение с MinIO успешно. Доступные buckets: {[b.name for b in buckets]}")
            return True
        except Exception as e:
            logger.error(f"Ошибка соединения с MinIO: {e}")
            return False
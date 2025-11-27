from pydantic_settings import BaseSettings # Удобно для отлова ошибок, готовая загрузка переменых окружения


# Делаем класс с настройками
class Settings(BaseSettings):
    # Telegram
    telegram_bot_token: str # Токен бота в тг
    telegram_chat_id: int # Наш ID

    # MinIO
    minio_endpoint: str # В нашем случае будет localhost с портом
    minio_access_key: str # Доступ к MinIo
    minio_secret_key: str
    minio_bucket_name: str # Имя бакета

    # ClickHouse
    clickhouse_host: str # В нашем случае снова localhost
    clickhouse_port_http: int # Указываем порт
    clickhouse_user: str # Можно default
    clickhouse_password: str # Можно оставить в env пустым
    clickhouse_database: str

    class Config:
        env_file = ".env"
        env_file_encoding = 'utf-8'


settings = Settings()

# integrations/clickhouse_client.py - НОВАЯ ВЕРСИЯ
import pandas as pd
import numpy as np
from datetime import datetime
import logging
import time
from typing import Optional, List, Dict, Any

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import config

logger = logging.getLogger(__name__)

class ClickHouseClient:
    """Клиент для работы с ClickHouse через clickhouse-connect"""
    
    def __init__(self, max_retries=3, retry_delay=5):
        self.client = None
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self._connect()
    
    def _connect(self):
        """Подключение с повторными попытками"""
        for attempt in range(self.max_retries):
            try:
                logger.info(f"Попытка подключения к ClickHouse ({attempt+1}/{self.max_retries})...")
                
                # 🔍 ИМПОРТИРУЕМ НОВУЮ БИБЛИОТЕКУ
                import clickhouse_connect
                
                # Подготавливаем параметры подключения
                logger.info(f"Подключение к {config.CLICKHOUSE_HOST}:{config.CLICKHOUSE_PORT}")
                
                # Создаем клиент
                self.client = clickhouse_connect.get_client(
                    host=config.CLICKHOUSE_HOST,
                    port=config.CLICKHOUSE_PORT,
                    username=config.CLICKHOUSE_USER,
                    password=config.CLICKHOUSE_PASSWORD,
                    database=config.CLICKHOUSE_DATABASE,
                    connect_timeout=10,
                    send_receive_timeout=30,
                    compress=False,  # Отключаем сжатие для отладки
                    secure=False     # Отключаем SSL
                )
                
                # Проверяем подключение
                logger.info("Выполняем тестовый запрос 'SELECT 1'...")
                result = self.client.query('SELECT 1, version()')
                logger.info(f"✅ Подключение успешно! Версия: {result.result_rows[0][1]}")
                
                self._ensure_database()
                self._create_tables()
                return
                
            except Exception as e:
                logger.error(f"Ошибка подключения к ClickHouse (попытка {attempt+1}): {e}")
                
                if attempt < self.max_retries - 1:
                    logger.info(f"Повторная попытка через {self.retry_delay} секунд...")
                    time.sleep(self.retry_delay)
                else:
                    logger.error("Не удалось подключиться к ClickHouse после всех попыток")
                    self.client = None
                    return
    
    def _ensure_database(self):
        """Создание базы данных если не существует"""
        if not self.client:
            return
        
        try:
            self.client.command(f'CREATE DATABASE IF NOT EXISTS {config.CLICKHOUSE_DATABASE}')
            logger.info(f"База данных '{config.CLICKHOUSE_DATABASE}' создана/проверена")
        except Exception as e:
            logger.error(f"Ошибка при создании базы данных: {e}")
    
    def _create_tables(self):
        """Создание таблиц"""
        if not self.client:
            logger.warning("Не могу создать таблицы: клиент не подключен")
            return
        
        tables_sql = [
            ('''CREATE TABLE IF NOT EXISTS weather_hourly (
                city String,
                forecast_date Date,
                hour UInt8,
                temperature Float32,
                precipitation Float32,
                wind_speed Float32,
                wind_direction Float32,
                fetched_at DateTime,
                inserted_at DateTime DEFAULT now()
            ) ENGINE = MergeTree()
            ORDER BY (city, forecast_date, hour)''', 'weather_hourly'),
            
            ('''CREATE TABLE IF NOT EXISTS weather_daily (
                city String,
                date Date,
                temp_min Float32,
                temp_max Float32,
                temp_avg Float32,
                precipitation_total Float32,
                wind_avg Float32,
                records_count UInt16,
                fetched_at DateTime,
                inserted_at DateTime DEFAULT now()
            ) ENGINE = MergeTree()
            ORDER BY (city, date)''', 'weather_daily')
        ]
        
        for sql, table_name in tables_sql:
            try:
                self.client.command(sql)
                logger.info(f"Таблица '{table_name}' создана/проверена")
            except Exception as e:
                logger.error(f"Ошибка при создании таблицы '{table_name}': {e}")
    
    def is_connected(self) -> bool:
        """Проверка подключения"""
        return self.client is not None
    
    def insert_hourly_data(self, df: pd.DataFrame) -> bool:
        """Вставка почасовых данных"""
        if not self.client:
            logger.warning("ClickHouse не подключен, данные не сохранены")
            return False
        
        if df.empty:
            logger.warning("Пустой DataFrame для вставки")
            return False
        
        try:
            # Проверяем наличие всех нужных колонок
            required_columns = ['city', 'forecast_date', 'hour', 'temperature',
                              'precipitation', 'wind_speed', 'wind_direction', 'fetched_at']
            
            for col in required_columns:
                if col not in df.columns:
                    logger.error(f"Отсутствует колонка {col} в данных")
                    return False
            
            # Конвертируем даты
            for date_col in ['forecast_date', 'fetched_at']:
                if date_col in df.columns:
                    df[date_col] = pd.to_datetime(df[date_col])
            
            logger.info(f"Подготовлено {len(df)} записей для вставки")
            
            # Вставляем данные
            self.client.insert_df('weather_hourly', df[required_columns])
            
            logger.info(f"✅ Вставлено {len(df)} почасовых записей")
            return True
            
        except Exception as e:
            logger.error(f"Ошибка при вставке почасовых данных: {e}")
            return False
    
    def insert_daily_data(self, daily_stats: List[Dict[str, Any]]) -> bool:
        """Вставка дневной статистики"""
        if not self.client:
            logger.warning("ClickHouse не подключен, данные не сохранены")
            return False
        
        if not daily_stats:
            logger.warning("Пустой список дневной статистики")
            return False
        
        try:
            # Конвертируем в DataFrame
            df = pd.DataFrame(daily_stats)
            
            # Конвертируем даты
            for date_col in ['date', 'fetched_at']:
                if date_col in df.columns:
                    df[date_col] = pd.to_datetime(df[date_col])
            
            logger.info(f"Подготовлено {len(df)} записей дневной статистики")
            
            # Вставляем данные
            self.client.insert_df('weather_daily', df)
            
            logger.info(f"✅ Вставлено {len(df)} дневных записей")
            return True
            
        except Exception as e:
            logger.error(f"Ошибка при вставке дневных данных: {e}")
            return False
    
    def check_connection(self) -> bool:
        """Проверка соединения с ClickHouse"""
        if not self.client:
            return False
        
        try:
            self.client.query('SELECT 1')
            logger.info("Соединение с ClickHouse успешно")
            return True
        except Exception as e:
            logger.error(f"Ошибка соединения с ClickHouse: {e}")
            return False
    
    def get_stats(self) -> Dict[str, Any]:
        """Получение статистики по таблицам"""
        if not self.client:
            return {"error": "Not connected"}
        
        try:
            stats = {}
            
            # Количество записей в hourly
            result = self.client.query('SELECT count() FROM weather_hourly')
            stats['hourly_count'] = result.result_rows[0][0] if result.result_rows else 0
            
            # Количество записей в daily
            result = self.client.query('SELECT count() FROM weather_daily')
            stats['daily_count'] = result.result_rows[0][0] if result.result_rows else 0
            
            return stats
            
        except Exception as e:
            logger.error(f"Ошибка получения статистики: {e}")
            return {"error": str(e)}
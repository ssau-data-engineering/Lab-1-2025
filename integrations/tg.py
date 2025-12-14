# integrations/telegram_bot.py

import asyncio
from datetime import datetime
from typing import Dict, Any, List, Optional
import logging
from telegram import Bot
from telegram.error import TelegramError

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import config

logger = logging.getLogger(__name__)

class TelegramNotifier:
    """Класс для отправки уведомлений в Telegram"""
    
    def __init__(self):
        self.token = config.TELEGRAM_BOT_TOKEN
        self.chat_id = config.TELEGRAM_CHAT_ID
        self.bot = None
        
        if self.token and self.token != "your_bot_token_here":
            self.bot = Bot(token=self.token)
        else:
            logger.warning("Telegram bot token не настроен. Уведомления не будут отправляться.")
    
    def is_configured(self) -> bool:
        """Проверка настройки бота"""
        return bool(self.bot and self.chat_id and self.chat_id != "your_chat_id_here")
    
    async def _send_message_async(self, message: str) -> bool:
        """Асинхронная отправка сообщения"""
        if not self.is_configured():
            return False
        
        try:
            await self.bot.send_message(
                chat_id=self.chat_id,
                text=message,
                parse_mode='HTML'
            )
            return True
        except TelegramError as e:
            logger.error(f"Ошибка отправки Telegram: {e}")
            return False
    
    def send_message(self, message: str) -> bool:
        """Синхронная отправка сообщения"""
        if not self.is_configured():
            logger.info(f"Telegram сообщение (не отправлено):\n{message}")
            return False
        
        try:
            # Запускаем асинхронную функцию
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            result = loop.run_until_complete(self._send_message_async(message))
            loop.close()
            return result
        except Exception as e:
            logger.error(f"Ошибка при отправке в Telegram: {e}")
            return False
    
    def send_weather_forecast(self, daily_stats: List[Dict[str, Any]], 
                            alerts: List[Dict[str, Any]]) -> bool:
        """Отправка прогноза погоды"""
        
        if not daily_stats:
            return False
        
        # Формируем сообщение
        message = "🌤️ <b>Прогноз погоды на завтра</b>\n\n"
        
        for stats in daily_stats:
            city = stats.get('city', 'Неизвестно')
            message += f"<b>{city}</b>:\n"
            message += f"• Температура: {stats.get('temp_min', 0):.1f}°C - {stats.get('temp_max', 0):.1f}°C\n"
            message += f"• Средняя: {stats.get('temp_avg', 0):.1f}°C\n"
            message += f"• Осадки: {stats.get('precipitation_total', 0):.1f} мм\n"
            message += f"• Ветер: {stats.get('wind_avg', 0):.1f} м/с\n\n"
        
        # Добавляем предупреждения
        has_alerts = False
        for alert in alerts:
            city = alert.get('city', 'Неизвестно')
            alert_msgs = []
            
            if alert.get('strong_wind'):
                max_wind = alert.get('details', {}).get('max_wind_speed', 0)
                alert_msgs.append(f"💨 Сильный ветер до {max_wind:.1f} м/с")
            
            if alert.get('heavy_precipitation'):
                max_precip = alert.get('details', {}).get('max_precipitation', 0)
                alert_msgs.append(f"🌧️ Сильные осадки до {max_precip:.1f} мм/час")
            
            if alert_msgs:
                has_alerts = True
                message += f"⚠️ <b>ВНИМАНИЕ {city}:</b>\n"
                for alert_msg in alert_msgs:
                    message += f"• {alert_msg}\n"
                message += "\n"
        
        if has_alerts:
            message = "🚨 <b>ПРЕДУПРЕЖДЕНИЕ О ПОГОДЕ</b>\n\n" + message
        
        return self.send_message(message)
    
    def send_pipeline_status(self, success: bool, error_msg: str = "") -> bool:
        """Отправка статуса выполнения пайплайна"""
        
        if success:
            message = "✅ <b>ETL пайплайн успешно выполнен</b>\n"
            message += f"Время: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        else:
            message = "❌ <b>Ошибка выполнения ETL пайплайна</b>\n"
            if error_msg:
                message += f"Ошибка: {error_msg[:200]}"
        
        return self.send_message(message)
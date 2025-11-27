import requests
from src.setting import settings


# Отправка сообщения в Telegram
def send_telegram_message(message: str):
    # url с учетом токена бота
    url = f"https://api.telegram.org/bot{settings.telegram_bot_token}/sendMessage"

    # Сам запрос
    req = {
        "chat_id": settings.telegram_chat_id, # Наш id
        "text": message, # Само сообщение с прогнозом погоды
        "parse_mode": "Markdown"
    }
    try:
        # Пробуем отправить
        requests.post(url, json=req)
        print("Succes. Telegram notification sent.") # Успешно отправили уведомление
    # В случае ошибки
    except requests.exceptions.RequestException as e:
        print(f"Failed to send: {e}") # Показываем ошибку


# Если ожижадаются повышенные осадки

def send_telegram_gif(gif_url: str):
    # Тот же url, только теперь не текст, а анимация
    url = f"https://api.telegram.org/bot{settings.telegram_bot_token}/sendAnimation"

    data = {
        "chat_id": settings.telegram_chat_id, # Наш ID
        "animation": gif_url # url анимации
    }

    requests.post(url, data=data)


# Форматирование и дальнейшая отправка
def format_and_send_summary(daily_summary: dict):
    # Если нет сводки, то форматировать и отправлять нечего
    if not daily_summary:
        return

    # Берем город и дату из ежедененой сводки
    city = daily_summary['city_name']
    date = daily_summary['forecast_date']

    # Само сообщение
    message = (
        f"🌈 *Прогноз погоды на {date.strftime('%d.%m.%Y')} для г. {city}*\n\n"
        f"🌡️ Температура: {daily_summary['min_temp']:.1f} .. {daily_summary['max_temp']:.1f} 'C (в среднем {daily_summary['avg_temp']:.1f} 'C)\n"
        f"💧 Осадки: {daily_summary['total_precipitation']:.1f} мм\n"
    )

    # Для предупреждения о сильных осадках добавим gif
    gif_url = "https://media1.tenor.com/m/2ZnzBcYc3IsAAAAd/little-rain-tornado-rainstorm.gif"

    # Проверка на предупреждения
    warning = "" # Сюда будем добавлять
    if daily_summary['total_precipitation'] > 10:
        warning += "  ☔  Ожидаются сильные осадки!\n"

    if warning: # Если предупреждние есть, то надо добавить в сообщение
        message += "\n" + warning

    # Отправляем итоговое сообщение с предупреждением или без
    send_telegram_message(message)

    if warning: # Если предупреждние есть, то пробуем добавить еще и gif
        send_telegram_gif(gif_url)

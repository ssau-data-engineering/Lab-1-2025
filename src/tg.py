import pandas as pd
from clickhouse_driver import Client
from telegram import Update, Bot
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    ConversationHandler,
    ContextTypes,
    filters
)

from env import TELEGRAM_BOT_TOKEN

client = Client(host='localhost')

# --- Conversation states ---
ASK_CITY = 1

# --- /start handler ---
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("Hi! Please tell me your city:")
    return ASK_CITY

# --- Handle city reply ---
async def city_response(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = str(update.effective_chat.id)
    city = update.message.text

    # Insert into ClickHouse
    client.execute(
        "INSERT INTO tg_bot_users (user_id, city) VALUES",
        [(user_id, city)],
    )

    await update.message.reply_text(f"Thanks! Your city '{city}' has been recorded.")
    return ConversationHandler.END

# --- Cancel handler ---
async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("Cancelled.")
    return ConversationHandler.END

# --- Main ---
def main():
    app = ApplicationBuilder().token(TELEGRAM_BOT_TOKEN).build()

    conv_handler = ConversationHandler(
        entry_points=[CommandHandler('start', start)],
        states={
            ASK_CITY: [MessageHandler(filters.TEXT & ~filters.COMMAND, city_response)],
        },
        fallbacks=[CommandHandler('cancel', cancel)]
    )

    app.add_handler(conv_handler)
    app.run_polling()

bot = Bot(token=TELEGRAM_BOT_TOKEN)

def send_weather_forecast(df: pd.DataFrame):
    """
    df columns: city, date, temp_min, temp_max, temp_avg, percipitation_total
    """
    # Get all users from ClickHouse
    users = client.execute("SELECT user_id, city FROM tg_bot_users")

    for user_id, user_city in users:
        # Filter the dataframe for user's city
        city_forecast = df[df['city'].str.lower() == user_city.lower()]

        if city_forecast.empty:
            # Skip if no forecast available
            continue

        # Assuming next day forecast is the first row for simplicity
        forecast = city_forecast.iloc[0]

        # Construct a human-readable message
        message = (
            f"🌤 Weather forecast for {forecast['city']} on {forecast['date']}:\n"
            f"Min Temp: {forecast['temp_min']}°C\n"
            f"Max Temp: {forecast['temp_max']}°C\n"
            f"Avg Temp: {forecast['temp_avg']}°C\n"
            f"Precipitation: {forecast['precipitation_total']} mm\n"
        )

        # Send message
        try:
            bot.send_message(chat_id=int(user_id), text=message)
        except Exception as e:
            print(f"Failed to send message to {user_id}: {e}")

if __name__ == "__main__":
    main()

from clickhouse import client


def load_hourly(df):
    client.insert_dataframe("INSERT INTO weather_hourly VALUES", df.dropna())


def load_daily(df):
    client.insert_dataframe("INSERT INTO weather_daily VALUES", df.dropna())

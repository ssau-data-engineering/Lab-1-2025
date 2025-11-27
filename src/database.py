import clickhouse_connect
from src.setting import settings


# Создаем пользователя для ClickHouse
def get_click_user():
    return clickhouse_connect.get_client(
        host=settings.clickhouse_host, # Все данные с setting
        port=settings.clickhouse_port_http,
        username=settings.clickhouse_user,
        password=settings.clickhouse_password,
        database=settings.clickhouse_database
    )


# Инициализируем нашу бд
def init_database():
    # Создаем выше добавленной командой нашего пользователя
    user = get_click_user()

    with open('sql/init.sql', 'r') as f: # Открываем наш файл с таблицами
        # Рабиваем на запросы по значку ;
        queries = f.read().split(';')
        # Прохожим по запросам
        for query in queries:
            if query.strip(): # Проверяем, что не пустая
                user.command(query) # Выполняем наш запрос
    print("ClickHouse tables initialized successfully.") # Выводим сообщение об успешной инициализации


# Вставляем почасовые данные
def insert_hourly(data):
    # Ели нет, то return
    if not data:
        return

    # Делаем нашего пользователя
    user = get_click_user()

    # Указываем названия значений в таблице с учетом порядка
    column_names = [
        'city_id', # id города
        'city_name', # Его название
        'forecast_time', # Время прогноза
        'temperature', # Температура
        'precipitation', # Осадки
        'wind_speed', # Скорость ветра
        'wind_direction' # Его направление
    ]

    # Создаем новый список с учетом порядка
    data_as_list = [[row['city_id'], row['city_name'], row['forecast_time'], row['temperature'], row['precipitation'],row['wind_speed'], row['wind_direction']] for row in data]

    # Добавляем наш почасовой прогноз в таблицу
    user.insert('weather_hourly', data_as_list, column_names=column_names)
    print(f"Inserted {len(data_as_list)} hourly records.") # Сколько было добавлено записей


# Такая же для дневных записей функция
def insert_daily(data):
    # Ели нет, то return
    if not data:
        return

    # Делаем нашего пользователя
    user = get_click_user()

    # Указываем названия значений в таблице с учетом порядка
    column_names = [
        'city_id', # id города
        'city_name', # Его названиее
        'forecast_date', # Дата прогноза
        'min_temp', # Минимальная температура
        'max_temp', # Максимальная
        'avg_temp', # Среднаяя
        'total_precipitation' # Общее число осадков
    ]

    # Создаем новый список с учетом порядка
    data_as_list = [[data['city_id'], data['city_name'], data['forecast_date'], data['min_temp'], data['max_temp'], data['avg_temp'], data['total_precipitation']]]

    # Добавляем наш дневной прогноз в таблицу
    user.insert('weather_daily', data_as_list, column_names=column_names)
    print(f"Inserted daily record for {data['city_name']}.") # Добавлены дневные записи для города
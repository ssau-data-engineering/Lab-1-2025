from clickhouse_driver import Client

client = Client(host='localhost', settings={
    'use_numpy': True
})

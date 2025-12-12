from load import create_tables, insert_hourly, insert_daily
from transform import normalize_hourly, aggregate_daily
from storage import save_raw_json
from get_weather import get_weather

moscow = get_weather(55.75, 37.62)
samara = get_weather(53.23, 50.22)

print(moscow, samara)

save_raw_json("moscow", moscow)
save_raw_json("samara", samara)

moscow_hourly = normalize_hourly("Moscow", moscow)
samara_hourly = normalize_hourly("Samara", samara)
all_hourly = moscow_hourly + samara_hourly

moscow_daily = aggregate_daily(moscow_hourly)
samara_daily = aggregate_daily(samara_hourly)
all_daily = moscow_daily + samara_daily

print(all_daily, all_hourly)

create_tables()

insert_hourly(all_hourly)
insert_daily(all_daily)

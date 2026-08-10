from coingecko_sdk import Coingecko
from datetime import datetime

from src.utils.env import load_env_vars
from src.utils.csv import save_to_csv

env_variables = load_env_vars()

ingestion_timestamp = str(datetime.now())

coingecko_client = Coingecko(
    demo_api_key=env_variables["coingecko_api_key"],
    environment="demo"
)

exchange_rates_raw = coingecko_client.exchange_rates.get().rates
exchange_rates = []

headers = ["symbol", "name", "type", "unit", "value", "ingestion_timestamp"]
exchange_rates.append(headers)

for symbol, data in exchange_rates_raw.items():
    exchange_rates.append(
        [
            symbol,
            data.name,
            data.type,
            data.unit,
            data.value,
            ingestion_timestamp
        ]
    )

save_to_csv(exchange_rates, f"data/exchange_rate/{ingestion_timestamp.split(" ")[0]}/{ingestion_timestamp.split(" ")[1].replace(":", "-").replace(".", "-")}.csv")
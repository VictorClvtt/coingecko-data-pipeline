from coingecko_sdk import Coingecko
from datetime import datetime

from src.utils.env import load_env_vars
from src.utils.csv import save_to_csv

def exchange_rate_ingest(env_variables, ingestion_timestamp, run_id):
    coingecko_client = Coingecko(
        demo_api_key=env_variables["coingecko_api_key"],
        environment="demo"
    )

    exchange_rates_raw = coingecko_client.exchange_rates.get().rates
    exchange_rates = []

    headers = ["symbol", "name", "type", "unit", "value", "_ingestion_timestamp", "_run_id"]
    exchange_rates.append(headers)

    for symbol, data in exchange_rates_raw.items():
        exchange_rates.append(
            [
                symbol,
                data.name,
                data.type,
                data.unit,
                data.value,
                ingestion_timestamp,
                run_id
            ]
        )

    save_to_csv(exchange_rates, f"data/bronze/exchange_rate/{ingestion_timestamp.date()}/{run_id}.csv")

if __name__ == "__main__":
    env_variables = load_env_vars()

    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    ingestion_timestamp = datetime.now()

    exchange_rate_ingest(env_variables, ingestion_timestamp, run_id)
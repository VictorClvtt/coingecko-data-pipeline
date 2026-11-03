from src.ingest.coin import coin_ingest
from src.ingest.exchange_rate import exchange_rate_ingest
from src.utils.env import load_env_vars

from datetime import datetime

def run_ingest(env_variables, ingestion_timestamp, run_id):
    coin_ingest(env_variables, ingestion_timestamp, run_id)
    exchange_rate_ingest(env_variables, ingestion_timestamp, run_id)

if __name__ == "__main__":
    env_variables = load_env_vars()

    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    ingestion_timestamp = datetime.now()

    run_ingest(env_variables, ingestion_timestamp, run_id)
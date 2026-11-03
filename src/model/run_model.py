from src.model.coin import model_coin
from src.model.exchange_rate import model_exchange_rate

from datetime import datetime

def run_model(ingestion_timestamp, run_id=None):
    model_coin(ingestion_timestamp, run_id)
    model_exchange_rate(ingestion_timestamp, run_id)

if __name__ == "__main__":
    ingestion_timestamp = datetime.now()

    run_model(ingestion_timestamp)
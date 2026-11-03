from src.process.coin import process_coin
from src.process.exchange_rate import process_exchange_rate

from datetime import datetime

def run_process(ingestion_timestamp, run_id=None):
    process_coin(ingestion_timestamp, run_id)
    process_exchange_rate(ingestion_timestamp, run_id)

if __name__ == "__main__":
    ingestion_timestamp = datetime.now()

    run_process(ingestion_timestamp)
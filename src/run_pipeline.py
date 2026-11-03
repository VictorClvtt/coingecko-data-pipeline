from src.ingest.run_ingest import run_ingest
from src.process.run_process import run_process
from src.model.run_model import run_model

from src.utils.env import load_env_vars

from datetime import datetime

if __name__ == "__main__":
    env_variables = load_env_vars()

    ingestion_timestamp = datetime.now()
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    run_ingest(env_variables, ingestion_timestamp, run_id)
    run_process(ingestion_timestamp, run_id)
    run_model(ingestion_timestamp, run_id)
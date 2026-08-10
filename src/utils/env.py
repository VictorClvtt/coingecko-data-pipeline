from dotenv import load_dotenv
from pathlib import Path
import os

def load_env_vars(env_base_path=Path(__file__).parent.parent.parent) -> dict:
    env_path = env_base_path / ".env"
    load_dotenv(env_path)

    config = {
        "coingecko_api_key": os.getenv("COINGECKO_API_KEY"),
        # "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID"),
        # "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY"),
        # "bucket_name": os.getenv("BUCKET_NAME"),
        # "bucket_endpoint": os.getenv("BUCKET_ENDPOINT"),
    }

    missing = [k for k, v in config.items() if not v]
    if missing:
        raise ValueError(f"Environment variables missing: {missing}")

    return config
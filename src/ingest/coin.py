from coingecko_sdk import Coingecko
from datetime import datetime

from src.utils.env import load_env_vars
from src.utils.csv import save_to_csv

def coin_ingest(env_variables, ingestion_timestamp, run_id):
    coingecko_client = Coingecko(
        demo_api_key=env_variables["coingecko_api_key"],
        environment="demo"
    )

    coin_ids = [
        "bitcoin", "ethereum", "solana", "cardano", "ripple",
        "dogecoin", "polkadot", "litecoin", "chainlink", "polygon",
        "avalanche-2", "tron", "stellar", "cosmos", "uniswap",
        "filecoin", "internet-computer", "aptos", "near", "arbitrum"
    ]

    # USD
    usd_data = coingecko_client.coins.markets.get(
        vs_currency="usd",
        ids=",".join(coin_ids)
    )

    # BRL
    brl_data = coingecko_client.coins.markets.get(
        vs_currency="brl",
        ids=",".join(coin_ids)
    )

    brl_map = {coin.id: coin.current_price for coin in brl_data}

    coin_data = []

    headers = [
        "id",
        "symbol",
        "name",
        "usd_price",
        "price_brl",
        "market_cap",
        "market_cap_rank",
        "fully_diluted_valuation",
        "total_volume",
        "high_24h",
        "low_24h",
        "price_change_24h",
        "price_change_percentage_24h",
        "market_cap_change_24h",
        "market_cap_change_percentage_24h",
        "circulating_supply",
        "total_supply",
        "max_supply",
        "ath",
        "ath_change_percentage",
        "ath_date",
        "atl",
        "atl_change_percentage",
        "atl_date",
        "roi_currency",
        "roi_percentage",
        "roi_times",
        "image",
        "last_updated",
        "_ingestion_timestamp",
        "_run_id"
    ]
    coin_data.append(headers)

    for coin in usd_data:
        roi = coin.roi

        line = [
            coin.id,
            coin.symbol,
            coin.name,
            coin.current_price,
            brl_map.get(coin.id),
            coin.market_cap,
            coin.market_cap_rank,
            coin.fully_diluted_valuation,
            coin.total_volume,
            coin.high_24h,
            coin.low_24h,
            coin.price_change_24h,
            coin.price_change_percentage_24h,
            coin.market_cap_change_24h,
            coin.market_cap_change_percentage_24h,
            coin.circulating_supply,
            coin.total_supply,
            coin.max_supply,
            coin.ath,
            coin.ath_change_percentage,
            coin.ath_date.isoformat() if coin.ath_date else None,
            coin.atl,
            coin.atl_change_percentage,
            coin.atl_date.isoformat() if coin.atl_date else None,
            roi.currency if roi else None,
            roi.percentage if roi else None,
            roi.times if roi else None,
            coin.image,
            coin.last_updated.isoformat() if coin.last_updated else None,
            ingestion_timestamp,
            run_id
        ]

        coin_data.append(line)

    save_to_csv(coin_data, f"data/bronze/coin/{ingestion_timestamp.date()}/{run_id}.csv")

if __name__ == "__main__":
    env_variables = load_env_vars()

    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    ingestion_timestamp = datetime.now()

    coin_ingest(env_variables, ingestion_timestamp, run_id)
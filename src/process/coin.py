# %%
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

from datetime import datetime
import os
import glob

from src.utils.env import load_env_vars
from src.utils.csv import save_to_csv


def process_coin(ingestion_timestamp, run_id=None):
    spark = SparkSession.builder.getOrCreate()

    coin_schema = StructType([
        StructField("id", StringType(), True),
        StructField("symbol", StringType(), True),
        StructField("name", StringType(), True),

        StructField("usd_price", DoubleType(), True),
        StructField("price_brl", DoubleType(), True),

        StructField("market_cap", DoubleType(), True),
        StructField("market_cap_rank", IntegerType(), True),

        StructField("fully_diluted_valuation", DoubleType(), True),
        StructField("total_volume", DoubleType(), True),

        StructField("high_24h", DoubleType(), True),
        StructField("low_24h", DoubleType(), True),

        StructField("price_change_24h", DoubleType(), True),
        StructField("price_change_percentage_24h", DoubleType(), True),

        StructField("market_cap_change_24h", DoubleType(), True),
        StructField("market_cap_change_percentage_24h", DoubleType(), True),

        StructField("circulating_supply", DoubleType(), True),
        StructField("total_supply", DoubleType(), True),
        StructField("max_supply", DoubleType(), True),

        StructField("ath", DoubleType(), True),
        StructField("ath_change_percentage", DoubleType(), True),
        StructField("ath_date", TimestampType(), True),

        StructField("atl", DoubleType(), True),
        StructField("atl_change_percentage", DoubleType(), True),
        StructField("atl_date", TimestampType(), True),

        StructField("roi_currency", StringType(), True),
        StructField("roi_percentage", DoubleType(), True),
        StructField("roi_times", DoubleType(), True),

        StructField("image", StringType(), True),

        StructField("last_updated", TimestampType(), True),
        StructField("_ingestion_timestamp", TimestampType(), True),
        StructField("_run_id", StringType(), True)
    ])

    bronze_path = "data/bronze/coin"

    if run_id:
        # Procura recursivamente o arquivo pelo run_id
        pattern = os.path.join(bronze_path, "**", f"{run_id}.csv")
        files = glob.glob(pattern, recursive=True)

        if not files:
            raise FileNotFoundError(
                f"Nenhum arquivo encontrado para run_id={run_id}"
            )

        file_path = files[0]

    else:
        # Procura todos os CSVs dentro de todas as subpastas
        pattern = os.path.join(bronze_path, "**", "*.csv")
        files = glob.glob(pattern, recursive=True)

        if not files:
            raise FileNotFoundError(
                f"Nenhum arquivo CSV encontrado em {bronze_path}"
            )

        # Pega o arquivo fisicamente modificado mais recentemente
        file_path = max(files, key=os.path.getmtime)

        # Redefine o run_id com o nome do arquivo
        run_id = os.path.splitext(os.path.basename(file_path))[0]

    print(f"Lendo arquivo: {file_path}")

    df_coin = (
        spark.read
        .option("header", True)
        .schema(coin_schema)
        .csv(file_path)
    )

    # %%
    df_coin = df_coin.dropDuplicates(["id"])

    # %%
    df_coin = df_coin.fillna({
        "market_cap": 0,
        "total_volume": 0
    })

    df_coin = df_coin.dropna(subset=["id", "symbol", "usd_price"])

    # %%
    df_coin = df_coin.filter(
        (F.col("usd_price") > 0) &
        (F.col("market_cap") > 0) &
        (F.col("market_cap_rank") > 0)
    )

    # %%
    df_coin = (
        df_coin
        .withColumn("symbol", F.upper(F.col("symbol")))
        .withColumn("name", F.initcap(F.col("name")))
    )

    # %%
    print(f"Row count: {df_coin.count()}\n")

    df_coin.select(
        F.countDistinct("id").alias("coins"),
        F.min("usd_price"),
        F.max("usd_price")
    ).show()

    df_coin.describe().show()

    # %%
    df_coin.write.mode("overwrite") \
        .parquet(f"data/silver/coin/{ingestion_timestamp.date()}/{run_id}")

if __name__ == "__main__":

    ingestion_timestamp = datetime.now()

    process_coin(ingestion_timestamp)
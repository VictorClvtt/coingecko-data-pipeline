# %%
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from datetime import datetime

from src.utils.file_utils import resolve_run_file


def model_coin(ingestion_timestamp, run_id=None):

    spark = SparkSession.builder.getOrCreate()

    # ============================================================
    # SILVER
    # ============================================================

    silver_path = "data/silver/coin"

    run_id, file_path = resolve_run_file(
        silver_path,
        run_id
    )

    print(f"run_id: {run_id}")
    print(f"file_path: {file_path}")

    df_coin = (
        spark.read
        .parquet(file_path)
    )

    df_coin.printSchema()
    df_coin.show(truncate=False)

    # ============================================================
    # DIM_COIN
    # ============================================================

    dim_coin = (
        df_coin
        .select(
            F.col("id").alias("coin_id"),
            F.col("symbol"),
            F.col("name"),
            F.col("image"),
            F.col("max_supply"),
        )
        .dropDuplicates(["coin_id"])
        .withColumn(
            "coin_key",
            F.xxhash64("coin_id")
        )
        .select(
            "coin_key",
            "coin_id",
            "symbol",
            "name",
            "image",
            "max_supply",
        )
    )

    # ============================================================
    # DIM_CURRENCY
    # ============================================================

    dim_currency = (
        spark.createDataFrame(
            [
                ("USD", "US Dollar"),
                ("BRL", "Brazilian Real"),
                ("BTC", "Bitcoin"),
            ],
            ["currency_code", "currency_name"]
        )
        .withColumn(
            "currency_key",
            F.xxhash64("currency_code")
        )
        .select(
            "currency_key",
            "currency_code",
            "currency_name",
        )
    )

    # ============================================================
    # DIM_RUN
    # ============================================================

    dim_run = (
        df_coin
        .select(
            F.col("_run_id").alias("run_id"),
            F.col("_ingestion_timestamp").alias(
                "ingestion_timestamp"
            ),
        )
        .dropDuplicates(["run_id"])
        .withColumn(
            "run_key",
            F.xxhash64("run_id")
        )
        .select(
            "run_key",
            "run_id",
            "ingestion_timestamp",
        )
    )

    # ============================================================
    # DIM_DATE
    # ============================================================

    dim_date = (
        df_coin
        .select(
            F.to_date("last_updated").alias("date")
        )
        .where(
            F.col("date").isNotNull()
        )
        .dropDuplicates()
        .withColumn(
            "date_key",
            F.date_format(
                "date",
                "yyyyMMdd"
            ).cast("int")
        )
        .withColumn(
            "year",
            F.year("date")
        )
        .withColumn(
            "month",
            F.month("date")
        )
        .withColumn(
            "day",
            F.dayofmonth("date")
        )
        .withColumn(
            "quarter",
            F.quarter("date")
        )
        .withColumn(
            "day_of_week",
            F.dayofweek("date")
        )
        .withColumn(
            "week_of_year",
            F.weekofyear("date")
        )
        .select(
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "week_of_year",
            "day",
            "day_of_week",
        )
    )

    # ============================================================
    # FACT_COIN_MARKET
    # ============================================================

    fact_coin_market = (
        df_coin.alias("c")

        # ----------------------------------------
        # DIM_COIN
        # ----------------------------------------
        .join(
            dim_coin.select(
                "coin_key",
                "coin_id",
            ).alias("coin"),
            F.col("c.id") == F.col("coin.coin_id"),
            "left",
        )

        # ----------------------------------------
        # DIM_RUN
        # ----------------------------------------
        .join(
            dim_run.select(
                "run_key",
                "run_id",
            ).alias("run"),
            F.col("c._run_id") == F.col("run.run_id"),
            "left",
        )

        # ----------------------------------------
        # DATE KEY
        # ----------------------------------------
        .withColumn(
            "date_key",
            F.date_format(
                F.to_date("c.last_updated"),
                "yyyyMMdd"
            ).cast("int")
        )

        .select(
            # ------------------------------------
            # Foreign keys
            # ------------------------------------
            F.col("coin.coin_key"),
            F.col("run.run_key"),
            F.col("date_key"),

            # ------------------------------------
            # Identificadores
            # ------------------------------------
            F.col("c.id").alias("coin_id"),

            # ------------------------------------
            # Market measures
            # ------------------------------------
            F.col("c.usd_price"),
            F.col("c.price_brl"),

            F.col("c.market_cap"),
            F.col("c.market_cap_rank"),
            F.col("c.fully_diluted_valuation"),
            F.col("c.total_volume"),

            F.col("c.high_24h"),
            F.col("c.low_24h"),

            F.col("c.price_change_24h"),
            F.col("c.price_change_percentage_24h"),

            F.col("c.market_cap_change_24h"),
            F.col("c.market_cap_change_percentage_24h"),

            # ------------------------------------
            # Supply
            # ------------------------------------
            F.col("c.circulating_supply"),
            F.col("c.total_supply"),
            F.col("c.max_supply"),

            # ------------------------------------
            # Historical metrics
            # ------------------------------------
            F.col("c.ath"),
            F.col("c.ath_change_percentage"),
            F.col("c.ath_date"),

            F.col("c.atl"),
            F.col("c.atl_change_percentage"),
            F.col("c.atl_date"),

            # ------------------------------------
            # ROI
            # ------------------------------------
            F.col("c.roi_currency"),
            F.col("c.roi_percentage"),
            F.col("c.roi_times"),

            # ------------------------------------
            # Technical metadata
            # ------------------------------------
            F.col("c.last_updated"),
            F.col("c._ingestion_timestamp").alias(
                "ingestion_timestamp"
            ),
        )
    )

    # ============================================================
    # VALIDAÇÕES
    # ============================================================

    print("\n===== GOLD COIN =====")

    print(f"dim_coin: {dim_coin.count()}")
    print(f"dim_currency: {dim_currency.count()}")
    print(f"dim_date: {dim_date.count()}")
    print(f"dim_run: {dim_run.count()}")
    print(f"fact_coin_market: {fact_coin_market.count()}")

    # ============================================================
    # GOLD
    # ============================================================

    gold_path = (
        f"data/gold/coin/"
        f"{ingestion_timestamp.date()}/"
        f"{run_id}"
    )

    print(f"\ngold_path: {gold_path}")

    # ============================================================
    # WRITE
    # ============================================================

    dim_coin.write.mode("overwrite").parquet(
        f"{gold_path}/dim_coin"
    )

    dim_currency.write.mode("overwrite").parquet(
        f"{gold_path}/dim_currency"
    )

    dim_date.write.mode("overwrite").parquet(
        f"{gold_path}/dim_date"
    )

    dim_run.write.mode("overwrite").parquet(
        f"{gold_path}/dim_run"
    )

    fact_coin_market.write.mode("overwrite").parquet(
        f"{gold_path}/fact_coin_market"
    )

    print("\nGold coin gravada com sucesso.")


if __name__ == "__main__":

    ingestion_timestamp = datetime.now()
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    model_coin(ingestion_timestamp, run_id)

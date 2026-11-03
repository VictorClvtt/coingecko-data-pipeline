# %%
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from datetime import datetime

from src.utils.file_utils import resolve_run_file


def model_exchange_rate(ingestion_timestamp, run_id=None):

    spark = SparkSession.builder.getOrCreate()

    # ============================================================
    # SILVER
    # ============================================================

    silver_path = "data/silver/exchange_rate"

    run_id, file_path = resolve_run_file(
        silver_path,
        run_id
    )

    print(f"run_id: {run_id}")
    print(f"file_path: {file_path}")

    df_exchange_rate = (
        spark.read
        .parquet(file_path)
    )

    df_exchange_rate.printSchema()
    df_exchange_rate.show(truncate=False)

    # ============================================================
    # DIM_CURRENCY
    # ============================================================

    dim_currency = (
        df_exchange_rate
        .select(
            F.col("symbol").alias("currency_symbol"),
            F.col("name").alias("currency_name"),
            F.col("type").alias("currency_type"),
            F.col("unit"),
        )
        .dropDuplicates(["currency_symbol"])
        .withColumn(
            "currency_key",
            F.xxhash64("currency_symbol")
        )
        .select(
            "currency_key",
            "currency_symbol",
            "currency_name",
            "currency_type",
            "unit",
        )
    )

    # ============================================================
    # DIM_RUN
    # ============================================================

    dim_run = (
        df_exchange_rate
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
        df_exchange_rate
        .select(
            F.to_date(
                "_ingestion_timestamp"
            ).alias("date")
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
    # FACT_EXCHANGE_RATE
    # ============================================================

    fact_exchange_rate = (
        df_exchange_rate.alias("e")

        # ----------------------------------------
        # DIM_CURRENCY
        # ----------------------------------------
        .join(
            dim_currency.select(
                "currency_key",
                "currency_symbol",
            ).alias("currency"),
            F.col("e.symbol")
            == F.col("currency.currency_symbol"),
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
            F.col("e._run_id")
            == F.col("run.run_id"),
            "left",
        )

        # ----------------------------------------
        # DATE KEY
        # ----------------------------------------
        .withColumn(
            "date_key",
            F.date_format(
                F.to_date(
                    "e._ingestion_timestamp"
                ),
                "yyyyMMdd"
            ).cast("int")
        )

        .select(
            # ------------------------------------
            # Foreign keys
            # ------------------------------------
            F.col("currency.currency_key"),
            F.col("run.run_key"),
            F.col("date_key"),

            # ------------------------------------
            # Identificadores / atributos
            # ------------------------------------
            F.col("e.symbol"),
            F.col("e.name"),
            F.col("e.type"),
            F.col("e.unit"),

            # ------------------------------------
            # Measure
            # ------------------------------------
            F.col("e.value"),

            # ------------------------------------
            # Technical metadata
            # ------------------------------------
            F.col("e._ingestion_timestamp").alias(
                "ingestion_timestamp"
            ),
        )
    )

    # ============================================================
    # VALIDAÇÕES
    # ============================================================

    print("\n===== GOLD EXCHANGE RATE =====")

    print(f"dim_currency: {dim_currency.count()}")
    print(f"dim_date: {dim_date.count()}")
    print(f"dim_run: {dim_run.count()}")
    print(
        f"fact_exchange_rate: "
        f"{fact_exchange_rate.count()}"
    )

    # ============================================================
    # GOLD
    # ============================================================

    gold_path = (
        f"data/gold/exchange_rate/"
        f"{ingestion_timestamp.date()}/"
        f"{run_id}"
    )

    print(f"\ngold_path: {gold_path}")

    # ============================================================
    # WRITE
    # ============================================================

    dim_currency.write.mode("overwrite").parquet(
        f"{gold_path}/dim_currency"
    )

    dim_date.write.mode("overwrite").parquet(
        f"{gold_path}/dim_date"
    )

    dim_run.write.mode("overwrite").parquet(
        f"{gold_path}/dim_run"
    )

    fact_exchange_rate.write.mode("overwrite").parquet(
        f"{gold_path}/fact_exchange_rate"
    )

    print(
        "\nGold exchange_rate gravada com sucesso."
    )


if __name__ == "__main__":

    ingestion_timestamp = datetime.now()
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    model_exchange_rate(ingestion_timestamp, run_id)

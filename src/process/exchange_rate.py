# %%
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

from datetime import datetime

from src.utils.file_utils import resolve_run_file

def process_exchange_rate(ingestion_timestamp, run_id=None):
    spark = SparkSession.builder.getOrCreate()

    exchange_rate_schema = StructType([
            StructField("symbol", StringType(), True),
            StructField("name", StringType(), True),

            StructField("type", StringType(), True),
            StructField("unit", StringType(), True),

            StructField("value", DoubleType(), True),
            
            StructField("_ingestion_timestamp", TimestampType(), True),
            StructField("_run_id", StringType(), True)
        ])

    bronze_path = "data/bronze/exchange_rate"

    run_id, file_path = resolve_run_file(bronze_path, run_id=None)

    df_exchange_rate = (
            spark.read
            .option("header", True)
            .schema(exchange_rate_schema)
            .csv(file_path)
        )

    df_exchange_rate = df_exchange_rate.dropDuplicates(["symbol"])

    df_exchange_rate.write.mode("overwrite") \
            .parquet(f"data/silver/exchange_rate/{ingestion_timestamp.date()}/{run_id}")

if __name__ == "__main__":

    ingestion_timestamp = datetime.now()
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    process_exchange_rate(ingestion_timestamp, run_id)
from pyspark.sql import SparkSession
from common.schema_validation import orders_schema
import os


def debug():
    spark = SparkSession.builder.appName("DebugRun").getOrCreate()

    print("--- DEBUG START: Testing Orders Table ---")
    path = "s3://ecom-medallion-aman612/bronze/rdbms_ingest/orders.parquet"

    try:
        print(f"1. Attempting to read: {path}")
        # Test if the file even exists and matches the schema
        df = spark.read.schema(orders_schema).parquet(path)

        print("2. Schema check successful. Row count:")
        print(df.count())

        print("3. Sample Data:")
        df.show(5)

        print("--- DEBUG SUCCESS: The issue is NOT in the Orders reader ---")

    except Exception as e:
        print("!!! DEBUG FAILED !!!")
        print(str(e))


if __name__ == "__main__":
    debug()
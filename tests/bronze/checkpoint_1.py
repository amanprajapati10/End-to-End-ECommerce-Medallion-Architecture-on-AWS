from pyspark.sql import SparkSession
import os, sys

# Path setup for EMR
sys.path.append(os.getcwd())


def checkpoint_1():
    spark = SparkSession.builder.appName("Checkpoint_1_Loading").getOrCreate()
    bucket = "ecom-medallion-aman612"

    try:
        from silver.s3_reader import S3Reader
        reader = S3Reader(spark, bucket_name=bucket)

        tables = ["orders_table", "customers_table", "product_table", "product_catalog", "customer_reviews"]

        print("\n" + "=" * 30)
        for t in tables:
            df = reader.read_table(t, "bronze")
            if df:
                print(f"[OK] {t} loaded. Rows: {df.count()}")
            else:
                print(f"[FAILED] {t} is empty or missing!")
        print("=" * 30 + "\n")

    except Exception as e:
        print(f"Error during Checkpoint 1: {e}")
    finally:
        spark.stop()


if __name__ == "__main__":
    checkpoint_1()
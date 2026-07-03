from pyspark.sql import SparkSession
import os


def verify_silver_counts():
    spark = SparkSession.builder.appName("Silver_Validation").getOrCreate()
    bucket = "ecom-medallion-aman612"

    tables = [
        "customers_table",
        "product_table",
        "orders_table",
        "product_catalog",
        "customer_reviews"
    ]

    print("\n" + "=" * 60)
    print(f"{'SILVER TABLE':<20} | {'ROW COUNT':<10}")
    print("-" * 60)

    for t in tables:
        path = f"s3://{bucket}/silver/{t}"
        try:
            df = spark.read.parquet(path)
            count = df.count()
            print(f"{t:<20} | {count:<10}")
        except Exception as e:
            print(f"{t:<20} | ERROR: Could not read path")

    print("=" * 60 + "\n")
    spark.stop()


if __name__ == "__main__":
    verify_silver_counts()

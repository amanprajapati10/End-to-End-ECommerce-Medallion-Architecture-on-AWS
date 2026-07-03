from pyspark.sql import SparkSession
from common.schema_validation import reviews_schema, catalog_schema


def debug():
    spark = SparkSession.builder.appName("DebugCSV").getOrCreate()
    bucket = "ecom-medallion-aman612"

    tables = {
        "customer_reviews": reviews_schema,
        "product_catalog": catalog_schema
    }

    for table, schema in tables.items():
        path = f"s3://{bucket}/bronze/ftp_ingest/{table}.csv"
        print(f"--- Testing {table} at {path} ---")
        try:
            # We use our strict schema here
            df = spark.read.option("header", "true").schema(schema).csv(path)
            print(f"Row count for {table}: {df.count()}")
            df.show(3)
        except Exception as e:
            print(f"!!! FAILED ON {table} !!!")
            print(str(e))


if __name__ == "__main__":
    debug()
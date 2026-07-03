import sys, os
from pyspark.sql import SparkSession

sys.path.append(os.getcwd())


def main():
    spark = SparkSession.builder.appName("Debug_Reader").getOrCreate()
    from common.schema_validation import orders_schema
    from silver.s3_reader import S3Reader

    try:
        reader = S3Reader(spark, bucket_name="ecom-medallion-aman612")
        print("DEBUG: Attempting to read orders_table...")
        df = reader.read_table("orders_table", layer="bronze", schema=orders_schema)

        print(f"DEBUG: Success! Row count: {df.count()}")
        df.show(5)
    except Exception as e:
        import traceback
        traceback.print_exc()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
from pyspark.sql import SparkSession
import os, sys, traceback

# Force the current directory into the path
sys.path.append(os.getcwd())


def debug_columns():
    spark = SparkSession.builder.appName("Schema_Discovery").getOrCreate()
    bucket = "ecom-medallion-aman612"

    print("\n" + "=" * 50)
    print("CURRENT WORKING DIRECTORY:", os.getcwd())
    print("PYTHON PATH:", sys.path)
    print("=" * 50)

    try:
        from silver.s3_reader import S3Reader
        reader = S3Reader(spark, bucket_name=bucket)

        failing_tables = ["orders_table", "product_catalog", "customer_reviews"]

        for t in failing_tables:
            df = reader.read_table(t, "bronze")
            if df:
                print(f"\n[REAL COLUMNS FOR {t}]:")
                print(df.columns)
                print(f"SAMPLE DATA FOR {t}:")
                df.show(3, truncate=False)
            else:
                print(f"\n[ERROR] Could not read {t}")
            print("-" * 30)

    except Exception:
        print("\n!!! DEBUG SCRIPT FAILED !!!")
        traceback.print_exc()
    finally:
        spark.stop()


if __name__ == "__main__":
    debug_columns()
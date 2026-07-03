from pyspark.sql import SparkSession
import os, sys

# Ensure the zip dependencies are in the path
sys.path.append(os.getcwd())


def get_samples():
    spark = SparkSession.builder.appName("Bronze_Sample_Check").getOrCreate()
    bucket = "ecom-medallion-aman612"

    try:
        from silver.s3_reader import S3Reader
        reader = S3Reader(spark, bucket_name=bucket)

        failing_tables = ["orders_table", "product_catalog", "customer_reviews"]

        print("\n" + "=" * 80)
        print("BRONZE DATA SAMPLE DISCOVERY")
        print("=" * 80)

        for t in failing_tables:
            print(f"\n>>> TABLE: {t}")
            df = reader.read_table(t, "bronze")

            if df:
                # 1. Print the schema to see if types (int/string) are being inferred correctly
                print("\n[SCHEMA]:")
                df.printSchema()

                # 2. Print the first 5 rows without truncating text
                print("\n[FIRST 5 ROWS]:")
                df.show(5, truncate=False)

                # 3. Check for hidden spaces in column names
                print(f"\n[EXACT COLUMN LIST]: {df.columns}")
            else:
                print(f"!!! Error: Could not read {t}")
            print("-" * 80)

    except Exception as e:
        print(f"Discovery Failed: {str(e)}")
    finally:
        spark.stop()


if __name__ == "__main__":
    get_samples()
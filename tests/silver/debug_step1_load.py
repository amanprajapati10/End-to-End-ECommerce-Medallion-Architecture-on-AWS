import sys, os, traceback, boto3
from pyspark.sql import SparkSession

s3_client = boto3.client('s3')
BUCKET = "ecom-medallion-aman612"
LOG_KEY = "scripts/debug/checkpoint3_transform_log.txt"


def s3_log(message):
    print(message)
    try:
        response = s3_client.get_object(Bucket=BUCKET, Key=LOG_KEY)
        existing_log = response['Body'].read().decode('utf-8')
    except:
        existing_log = ""
    s3_client.put_object(Body=existing_log + "\n" + str(message), Bucket=BUCKET, Key=LOG_KEY)


def main():
    s3_log("--- TRANSFORMATIONS LOG START (FUNCTION-BASED) ---")
    spark = SparkSession.builder.appName("Checkpoint3_Transform_Fix").getOrCreate()
    sys.path.append(os.getcwd())

    try:
        from silver.s3_reader import S3Reader
        # IMPORTING FUNCTIONS DIRECTLY
        from silver.transformations import transform_orders_to_silver, transform_customers_scd2

        reader = S3Reader(spark, bucket_name=BUCKET)

        s3_log("Loading Bronze Data...")
        orders_bronze = reader.read_table("orders_table", "bronze")
        customers_bronze = reader.read_table("customers_table", "bronze")

        # 1. Test Orders Transformation
        s3_log("Testing transform_orders_to_silver...")
        orders_silver = transform_orders_to_silver(orders_bronze)
        s3_log(f"SUCCESS: Orders Silver Count: {orders_silver.count()}")
        orders_silver.printSchema()

        # 2. Test Customer SCD2 (Simulating Initial Load)
        s3_log("Testing transform_customers_scd2 (Initial Load)...")
        # We pass None for existing_silver to trigger your safety check logic
        customers_silver = transform_customers_scd2(spark, customers_bronze, None)
        s3_log(f"SUCCESS: Customers SCD2 Count: {customers_silver.count()}")

        # Verify SCD2 Columns exist
        if "is_active" in customers_silver.columns:
            s3_log("VERIFIED: 'is_active' column found in SCD2 output.")

        s3_log("--- CHECKPOINT 3 TRANSFORMATIONS PASSED ---")

    except Exception:
        s3_log(f"!!! TRANSFORM ERROR !!!\n{traceback.format_exc()}")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
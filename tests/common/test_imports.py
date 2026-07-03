import sys
import os
import traceback
from pyspark.sql import SparkSession


def main():
    # 1. Start Spark IMMEDIATELY
    # This tells the cluster "I am a real Spark job, please wait for me."
    spark = SparkSession.builder \
        .appName("ImportDiagnostic") \
        .getOrCreate()

    print("--- SPARK SESSION STARTED ---")

    # 2. Add the path so we can find your ZIP files
    sys.path.append(os.getcwd())
    print(f"Current Working Directory: {os.getcwd()}")

    # 3. Try imports INSIDE the main function
    try:
        print("Testing: common.schema_validation...")
        from common.schema_validation import orders_schema
        print("SUCCESS: common.schema_validation loaded.")

        print("Testing: silver.s3_reader...")
        from silver.s3_reader import S3Reader
        print("SUCCESS: silver.s3_reader loaded.")

        print("Testing: silver.data_quality_rules...")
        from silver.data_quality_rules import SilverDQHandler
        print("SUCCESS: silver.data_quality_rules loaded.")

        print("Testing: silver.transformations...")
        from silver.transformations import transform_orders_to_silver
        print("SUCCESS: silver.transformations loaded.")

        print("--- ALL IMPORTS PASSED SUCCESSFULLY ---")

    except Exception:
        print("!!! IMPORT TEST FAILED !!!")
        # This will now show up in the logs because Spark is active
        traceback.print_exc()
        sys.exit(1)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
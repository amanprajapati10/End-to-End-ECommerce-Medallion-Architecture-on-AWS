import sys, os
from pyspark.sql import SparkSession

sys.path.append(os.getcwd())


def main():
    spark = SparkSession.builder.appName("Debug_SCD2").getOrCreate()
    from silver.transformations import transform_customers_scd2

    try:
        # Create dummy bronze data
        bronze_data = [("C1", "Aman", "Initial", "2026-03-06")]
        bronze_df = spark.createDataFrame(bronze_data, ["customer_id", "name", "status", "updated_at"])

        print("DEBUG: Testing SCD2 with NULL existing silver (First Run Scenario)...")
        result = transform_customers_scd2(spark, bronze_df, None)
        result.show()
        print("DEBUG: SCD2 transformation success.")
    except Exception as e:
        import traceback
        traceback.print_exc()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
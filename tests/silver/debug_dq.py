import sys, os
from pyspark.sql import SparkSession

sys.path.append(os.getcwd())


def main():
    spark = SparkSession.builder.appName("Debug_DQ").getOrCreate()
    from silver.data_quality_rules import SilverDQHandler

    try:
        rules_path = "s3://ecom-medallion-aman612/config/silver_quality_rules.json"
        dq = SilverDQHandler(spark, rules_path)
        print("DEBUG: DQ Rules loaded successfully.")

        # Test with a dummy DF
        data = [("O1", "C1", "2026-01-01"), (None, "C2", "2026-01-01")]
        df = spark.createDataFrame(data, ["order_id", "customer_id", "order_date"])

        print("DEBUG: Running DQ on dummy data...")
        # Adjust this call based on your specific DQ method name
        cleaned = dq.run_full_silver_dq({"orders_table": df})
        print("DEBUG: DQ logic finished.")
    except Exception as e:
        import traceback
        traceback.print_exc()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
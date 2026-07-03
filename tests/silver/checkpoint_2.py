from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os, sys, traceback

sys.path.append(os.getcwd())


def checkpoint_2_final_fix():
    spark = SparkSession.builder.appName("CP2_Final_Fix").getOrCreate()
    bucket = "ecom-medallion-aman612"

    try:
        from silver.s3_reader import S3Reader
        from common.data_quality import DataQualityEngine

        reader = S3Reader(spark, bucket_name=bucket)
        dq_path = f"s3://{bucket}/config/silver_quality_rules.json"
        dq_engine = DataQualityEngine(spark, dq_path)

        tables = ["orders_table", "customers_table", "product_table", "product_catalog", "customer_reviews"]

        print("\n>>> [STEP 1] Loading Tables...")
        data_frames = {}
        for t in tables:
            df = reader.read_table(t, "bronze")

            # THE FIX FOR REVIEWS: Manually normalize column names and trim data
            if t == "customer_reviews":
                # Ensure all column names are lowercase and stripped of invisible characters
                new_cols = [c.strip().lower() for c in df.columns]
                df = df.toDF(*new_cols)
                # Trim all string columns to remove hidden spaces
                for col_name, dtype in df.dtypes:
                    if dtype == "string":
                        df = df.withColumn(col_name, F.trim(F.col(col_name)))

            data_frames[t] = df

        print(">>> [STEP 2] Running DQ Checks...")
        print("\n" + "=" * 60)
        print(f"{'TABLE NAME':<20} | {'RAW ROWS':<12} | {'CLEAN ROWS':<12}")
        print("-" * 60)

        for t in tables:
            raw_count = data_frames[t].count()
            # Run the engine
            clean_df = dq_engine.run_all_checks(data_frames[t], t)
            clean_count = clean_df.count()

            status = "✅ RECOVERED" if clean_count > 0 else "❌ FAILED"
            print(f"{t:<20} | {raw_count:<12} | {clean_count:<12} | {status}")
        print("=" * 60 + "\n")

    except Exception:
        traceback.print_exc()
    finally:
        spark.stop()


if __name__ == "__main__":
    checkpoint_2_final_fix()
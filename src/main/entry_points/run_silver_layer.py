from pyspark.sql import SparkSession
import os, sys, traceback

# Ensure the zip dependencies are in the path
sys.path.append(os.getcwd())


def main():
    spark = SparkSession.builder \
        .appName("Ecom_Medallion_Silver_Layer") \
        .getOrCreate()

    bucket = "ecom-medallion-aman612"

    try:
        # Import your modular components
        from silver.s3_reader import S3Reader
        from silver.transformations import SilverTransformations
        from common.data_quality import DataQualityEngine

        # 1. Initialize Components
        reader = S3Reader(spark, bucket_name=bucket)
        transformer = SilverTransformations(spark)
        dq_engine = DataQualityEngine(spark, f"s3://{bucket}/config/silver_quality_rules.json")

        # 2. Table Configurations
        tables = ["customers_table", "product_table", "orders_table", "product_catalog", "customer_reviews"]

        print("\n" + "=" * 60)
        print("STARTING SILVER LAYER PROCESSING")
        print("=" * 60)

        # Store processed dims for joining later
        processed_dims = {}

        for t in tables:
            print(f">>> Processing: {t}")

            # Load Bronze
            raw_df = reader.read_table(t, "bronze")
            if raw_df is None: continue

            # Apply DQ (The logic that fixed your 0-row issue)
            clean_df = dq_engine.run_all_checks(raw_df, t)

            # Apply Specific Transformations
            if t == "customers_table":
                silver_df = transformer.transform_customers_scd2(clean_df)
                processed_dims["customers"] = silver_df
            elif t == "product_table":
                silver_df = transformer.transform_products_scd2(clean_df)
                processed_dims["products"] = silver_df
            elif t == "orders_table":
                silver_df = transformer.transform_orders(clean_df)
            elif t == "product_catalog":
                # Uses the Left Join logic we just verified
                silver_df = transformer.transform_catalog(clean_df, processed_dims["products"])
            elif t == "customer_reviews":
                # Uses the Left Join logic for reviews
                silver_df = transformer.transform_reviews(clean_df, processed_dims["customers"],
                                                          processed_dims["products"])

            # 3. Write to Silver (Parquet)
            output_path = f"s3://{bucket}/silver/{t}"
            silver_df.write.mode("overwrite").parquet(output_path)
            print(f"✅ Successfully persisted {t} to Silver.")

        print("=" * 60)
        print("SILVER LAYER COMPLETED SUCCESSFULLY")
        print("=" * 60)

    except Exception:
        print("!!! CRITICAL FAILURE IN SILVER LAYER !!!")
        traceback.print_exc()
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
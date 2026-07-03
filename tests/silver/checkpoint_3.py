from pyspark.sql import SparkSession
import os, sys, traceback

# Ensure the zip dependencies are in the path for the EMR workers
sys.path.append(os.getcwd())


def run_silver_persistence():
    spark = SparkSession.builder.appName("Silver_Layer_Persistence").getOrCreate()
    bucket = "ecom-medallion-aman612"

    try:
        from silver.s3_reader import S3Reader
        from silver.transformations import SilverTransformations
        from common.data_quality import DataQualityEngine

        # 1. Initialize our tools
        reader = S3Reader(spark, bucket_name=bucket)
        transformer = SilverTransformations(spark)
        dq_engine = DataQualityEngine(spark, f"s3://{bucket}/config/silver_quality_rules.json")

        tables = ["customers_table", "product_table", "orders_table", "product_catalog", "customer_reviews"]

        # We process Customers and Products first because Catalog/Reviews depend on them for Joins
        processed_data = {}

        print("\n" + "=" * 60)
        print("STAGE 1: PROCESSING CORE DIMENSIONS (SCD TYPE 2)")
        print("=" * 60)

        for t in ["customers_table", "product_table"]:
            print(f">>> Processing {t}...")
            raw_df = reader.read_table(t, "bronze")
            clean_df = dq_engine.run_all_checks(raw_df, t)

            if t == "customers_table":
                silver_df = transformer.transform_customers_scd2(clean_df)
            else:
                silver_df = transformer.transform_products_scd2(clean_df)

            processed_data[t] = silver_df
            path = f"s3://{bucket}/silver/{t}"
            silver_df.write.mode("overwrite").parquet(path)
            print(f"✅ {t} written to Silver.")

        print("\n" + "=" * 60)
        print("STAGE 2: PROCESSING TRANSACTIONS & ENRICHMENT")
        print("=" * 60)

        # 2. Process Orders
        print(">>> Processing orders_table...")
        orders_raw = reader.read_table("orders_table", "bronze")
        orders_clean = dq_engine.run_all_checks(orders_raw, "orders_table")
        orders_silver = transformer.transform_orders(orders_clean)
        orders_silver.write.mode("overwrite").parquet(f"s3://{bucket}/silver/orders_table")
        print("✅ orders_table written to Silver.")

        # 3. Process Catalog (Requires Product join)
        print(">>> Processing product_catalog...")
        catalog_raw = reader.read_table("product_catalog", "bronze")
        catalog_clean = dq_engine.run_all_checks(catalog_raw, "product_catalog")
        catalog_silver = transformer.transform_catalog(catalog_clean, processed_data["product_table"])
        catalog_silver.write.mode("overwrite").parquet(f"s3://{bucket}/silver/product_catalog")
        print("✅ product_catalog written to Silver.")

        # 4. Process Reviews (Requires Customer & Product join)
        print(">>> Processing customer_reviews...")
        reviews_raw = reader.read_table("customer_reviews", "bronze")
        reviews_clean = dq_engine.run_all_checks(reviews_raw, "customer_reviews")
        reviews_silver = transformer.transform_reviews(reviews_clean, processed_data["customers_table"],
                                                       processed_data["product_table"])
        reviews_silver.write.mode("overwrite").parquet(f"s3://{bucket}/silver/customer_reviews")
        print("✅ customer_reviews written to Silver.")

        print("\n" + "=" * 60)
        print("SILVER LAYER COMPLETE")
        print("=" * 60)

    except Exception:
        print("!!! SILVER TRANSFORMATION FAILED !!!")
        traceback.print_exc()
    finally:
        spark.stop()


if __name__ == "__main__":
    run_silver_persistence()
from pyspark.sql import SparkSession
import os, sys, traceback

# Ensure the zip dependencies are in the path for the EMR workers
sys.path.append(os.getcwd())


def main():
    spark = SparkSession.builder \
        .appName("Ecom_Gold_Analytical_Layer") \
        .getOrCreate()

    bucket = "ecom-medallion-aman612"

    try:
        # Import Phase 1 Modular Components
        from gold.orders_aggregator import OrdersAggregator
        from gold.customer_metrics import CustomerMetrics
        from gold.product_analytics import ProductAnalytics

        # 1. Initialize Aggregators
        orders_agg = OrdersAggregator(spark)
        cust_agg = CustomerMetrics(spark)
        prod_agg = ProductAnalytics(spark)

        # 2. Load Silver Tables (The verified inputs)
        print(">>> Loading Silver Data...")
        s_orders = spark.read.parquet(f"s3://{bucket}/silver/orders_table")
        s_customers = spark.read.parquet(f"s3://{bucket}/silver/customers_table")
        s_catalog = spark.read.parquet(f"s3://{bucket}/silver/product_catalog")
        s_reviews = spark.read.parquet(f"s3://{bucket}/silver/customer_reviews")
        s_products = spark.read.parquet(f"s3://{bucket}/silver/product_table")

        print("\n" + "=" * 60)
        print("GENERATING GOLD ANALYTICAL TABLES (PHASE 1)")
        print("=" * 60)

        # 3. Create Table 1: Orders Summary
        print(">>> Generating Table 1: orders_summary...")
        orders_summary = orders_agg.create_orders_summary(s_orders)
        print(">>> Writing Table 1: orders_summary (Partitioned by Date)...")
        orders_summary.write.mode("overwrite") \
            .partitionBy("order_date") \
            .parquet(f"s3://{bucket}/gold/orders_summary")

        # 4. Create Table 2 & 5: Customers Summary & Segmentation
        print(">>> Generating Table 2 & 5: customers_summary...")
        customers_summary = cust_agg.create_customers_summary(s_orders, s_customers)
        customers_summary.write.mode("overwrite").parquet(f"s3://{bucket}/gold/customers_summary")

        # 5. Create Table 3: Product Performance
        print(">>> Generating Table 3: product_summary...")
        #roduct_summary = prod_agg.create_product_performance(s_orders, s_catalog)
        product_summary = prod_agg.create_product_performance(s_orders, s_catalog, s_products)
        product_summary.write.mode("overwrite").parquet(f"s3://{bucket}/gold/product_summary")

        # 6. Create Table 4: Review Aggregates
        print(">>> Generating Table 4: reviews_summary...")
        reviews_summary = prod_agg.create_review_summary(s_reviews)
        reviews_summary.write.mode("overwrite").parquet(f"s3://{bucket}/gold/reviews_summary")

        print("=" * 60)
        print("✅ SUCCESS: PHASE 1 GOLD TABLES PERSISTED TO S3")
        print("=" * 60)

    except Exception:
        print("!!! CRITICAL FAILURE IN GOLD LAYER PHASE 1 !!!")
        traceback.print_exc()
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
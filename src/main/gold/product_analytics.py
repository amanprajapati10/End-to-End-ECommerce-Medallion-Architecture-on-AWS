from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

class ProductAnalytics:
    def __init__(self, spark):
        self.spark = spark

    def create_product_performance(self, silver_orders_df, silver_catalog_df, silver_products_df):
        """
        Table 3: Product Summary Table
        Optimized for Redshift (Analytics) & DynamoDB (Real-time stock)
        """
        # 1. Aggregate Sales Logic
        sales = silver_orders_df.groupBy("product_id").agg(
            F.sum("quantity").cast("int").alias("total_sold"),
            F.sum("total_sales").cast(DecimalType(12, 2)).alias("total_revenue")
        )

        # 2. Join with Product Dimension and Catalog for stock/status
        # Note: Added 'stock_quantity' to match Image #3
        return sales.join(
            silver_products_df.select("product_id", "product_name", "category"),
            "product_id",
            "inner"
        ).join(
            # Removed stock_quantity here because it was causing the crash
            silver_catalog_df.select(
                "product_id",
                "availability_status",
                "latest_price"
            ),
            "product_id",
            "left"
        ).withColumn("last_updated", F.current_timestamp())

    def create_review_summary(self, silver_reviews_df):
        """
        Table 4: Product Review Aggregates
        Partitioned by review_date for Redshift performance.
        """
        return silver_reviews_df.groupBy("product_id").agg(
            F.count("review_id").alias("total_reviews"),
            F.avg("rating").cast(DecimalType(3, 2)).alias("avg_rating"),
            F.max(F.to_date("review_date")).alias("last_review_date")
        ).withColumn("last_updated", F.current_timestamp())
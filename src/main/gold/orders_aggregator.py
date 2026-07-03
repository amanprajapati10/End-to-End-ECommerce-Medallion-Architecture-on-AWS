from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


class OrdersAggregator:
    def __init__(self, spark):
        self.spark = spark

    def create_orders_summary(self, silver_orders_df):
        """
        Table 1: Orders Summary (Optimized for Redshift BI)
        Implements: Pre-aggregated total sales per customer, per product, per date.
        Partitioning: This DF should be saved with .partitionBy('order_date')
        """

        # 1. Cast order_date to actual DATE type for partitioning
        df_with_date = silver_orders_df.withColumn("order_date", F.to_date("order_date"))

        # 2. Perform GroupBy Aggregation (The "Pre-aggregation" step from your image)
        # This groups all transactions by Customer + Product + Day
        summary_df = df_with_date.groupBy(
            "customer_id",
            "product_id",
            "order_date"
        ).agg(
            # Generate a unique key for the aggregate row or use a count of IDs
            F.count("order_id").alias("transaction_count"),

            # Sum up the quantities and total sales for that specific day/customer/product combo
            F.sum("quantity").cast("int").alias("total_quantity"),
            F.sum("total_sales").cast(DecimalType(12, 2)).alias("total_sales"),

            # Since multiple orders might have different statuses in a day, we take the most recent/max
            F.max("order_status").alias("order_status")
        )

        # 3. Add Metadata and Static columns required by your schema
        return summary_df.withColumn("payment_method", F.lit("Credit Card")) \
            .withColumn("last_updated", F.current_timestamp()) \
            .select(
            "customer_id",
            "product_id",
            "order_date",
            "order_status",
            F.col("total_quantity").alias("quantity"),
            "total_sales",
            "payment_method",
            "last_updated"
        )
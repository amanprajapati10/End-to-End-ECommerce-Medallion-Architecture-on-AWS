from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


class CustomerMetrics:
    def __init__(self, spark):
        self.spark = spark

    def create_customers_summary(self, silver_orders_df, silver_customers_df):
        """
        Table 2 & 5: Combined Customer Analytics & Segmentation
        Implements CLV, Status Tracking, and Spend Segmentation.
        """

        # 1. Aggregate Order History (Aggregated spending history requirement)
        cust_stats = silver_orders_df.groupBy("customer_id").agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total_sales").cast(DecimalType(12, 2)).alias("total_spent"),
            F.max(F.to_date("order_date")).alias("last_order_date")
        )

        # 2. Join with Customer Profile (SCD Type 2 - Active records only)
        # Assuming silver_customers_df already filtered for is_active=True
        summary = cust_stats.join(
            silver_customers_df.select("customer_id", "first_name", "last_name", "email", "phone_number"),
            "customer_id",
            "inner"
        )

        # 3. Calculate Derived Metrics (Table 2 Requirements)
        summary = summary.withColumn(
            "avg_order_value",
            (F.col("total_spent") / F.col("total_orders")).cast(DecimalType(10, 2))
        )

        # 4. Apply Status Logic (Active vs Churned)
        # Logic: If no order in last 6 months -> Churned, else Active
        summary = summary.withColumn("customer_status",
                                     F.when(F.months_between(F.current_date(), F.col("last_order_date")) > 6, "Churned")
                                     .otherwise("Active")
                                     )

        # 5. Apply Segmentation Logic (Table 5 Requirements)
        summary = summary.withColumn("customer_segment",
                                     F.when(F.col("total_spent") > 5000, "High Spender")
                                     .when((F.col("total_spent") > 1000) & (F.col("total_spent") <= 5000),
                                           "Medium Spender")
                                     .otherwise("Low Spender")
                                     )

        return summary.withColumn("last_updated", F.current_timestamp()).select(
            "customer_id", "first_name", "last_name", "email", "phone_number",
            "total_orders", "total_spent", "last_order_date",
            "avg_order_value", "customer_status", "customer_segment", "last_updated"
        )
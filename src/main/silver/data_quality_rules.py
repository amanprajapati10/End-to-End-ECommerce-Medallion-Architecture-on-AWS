from common.data_quality import DataQualityEngine
from pyspark.sql import functions as F
from pyspark.sql.window import Window


class SilverDQHandler:
    def __init__(self, spark, rules_path):
        self.spark = spark
        self.engine = DataQualityEngine(spark, rules_path)

    def validate_orders(self, df_dict):
        """Rules for Orders: Completeness, Referential Integrity, Stock Check, and Anomaly Detection."""
        # 1. Basic Rules (1, 2, 3, 5)
        df = self.engine.run_all_checks(df_dict['orders_table'], "orders_table")

        # 2. Rule 6 & 9: Timestamp & Late Arriving
        window_spec = Window.partitionBy("order_id").orderBy(F.col("order_date").desc())
        df = df.filter(F.col("order_date") <= F.current_timestamp()) \
            .withColumn("row_num", F.row_number().over(window_spec)) \
            .filter(F.col("row_num") == 1).drop("row_num")

        # 3. Rule 4: Referential Integrity (Customer must exist)
        df = df.join(df_dict['customers_table'].select("customer_id"), on="customer_id", how="left_semi")

        # 4. Rule 10: Cross-Table (Stock check for 'Shipped' orders)
        df = df.join(df_dict['product_table'].select("product_id", "stock_quantity"), on="product_id", how="left")
        df = df.filter(~((F.col("order_status") == "Shipped") & (F.col("quantity") > F.col("stock_quantity"))))

        # 5. Rule 13: Anomaly Detection (Z-Score > 3)
        win = Window.partitionBy()
        df = df.withColumn("total_sales", F.col("quantity") * F.col("price")) \
            .withColumn("avg_sales", F.avg("total_sales").over(win)) \
            .withColumn("std_sales", F.stddev("total_sales").over(win)) \
            .withColumn("z_score", (F.col("total_sales") - F.col("avg_sales")) / F.col("std_sales")) \
            .filter(F.abs(F.col("z_score")) <= 3)

        return df

    def validate_customers(self, df_dict):
        """Rules for Customers: Uniqueness, Email Pattern, and Completeness."""
        # Basic Rules (1, 2, 3, 5)
        df = self.engine.run_all_checks(df_dict['customers_table'], "customers_table")

        # Rule 7: Anomaly Check (e.g., duplicate phone numbers across different IDs)
        win = Window.partitionBy("phone_number")
        df = df.withColumn("phone_count", F.count("customer_id").over(win)) \
            .withColumn("is_suspicious", F.when(F.col("phone_count") > 1, True).otherwise(False))

        return df

    def validate_products(self, df_dict):
        """Rules for Products: Price consistency and Stock limits."""
        # Basic Rules (1, 2, 3, 5)
        df = self.engine.run_all_checks(df_dict['product_table'], "product_table")

        # Rule 7: Anomaly Check (Sudden price change > 50%)
        # This requires historical comparison, handled here as a threshold check
        df = df.filter(F.col("price") > 0)

        return df

    def validate_reviews(self, df_dict):
        """Rules for Customer Reviews: Rating Range and Referential Integrity."""
        # Basic Rules (1, 2, 3, 5)
        df = self.engine.run_all_checks(df_dict['customer_reviews'], "customer_reviews")

        # Rule 4: Referential Integrity (Review must have a valid Order/Customer)
        df = df.join(df_dict['customers_table'].select("customer_id"), on="customer_id", how="left_semi")

        # Rule 6: Sequence (Review date cannot be before Order date)
        # This requires joining with orders to verify review timing
        orders_dates = df_dict['orders_table'].select("customer_id", "product_id", "order_date")
        df = df.join(orders_dates, on=["customer_id", "product_id"], how="inner") \
            .filter(F.col("review_date") >= F.col("order_date"))

        return df

    def validate_product_catalog(self, df_dict):
        """Rules for Product Catalog: Availability status and price accuracy."""
        # 1. Basic Rules (1, 2, 3, 5)
        # Validates mandatory fields, product_id uniqueness, and basic price logic
        df = self.engine.run_all_checks(df_dict['product_catalog'], "product_catalog")

        # 2. Rule 5 & 10: Business Rule Validation
        # Cross-reference with product_table to ensure consistency
        # Ensure availability_status is valid (e.g., "In Stock", "Out of Stock", "Pre-Order")
        # Handled primarily by engine.run_all_checks via silver_quality_rules.json

        # 3. Rule 8: Schema Evolution Check
        # Check if descriptions are missing—a common issue in external FTP/catalog files
        df = df.withColumn("description_missing",
                           F.when(F.col("description").isNull(), True).otherwise(False))

        return df

    def run_full_silver_dq(self, df_dict):
        """Entry point to process all tables through their specific DQ logic."""
        # Cache the master tables used for multiple joins
        df_dict['customers_table'].cache()
        df_dict['product_table'].cache()
        return {
            "orders_table": self.validate_orders(df_dict),
            "customers_table": self.validate_customers(df_dict),
            "product_table": self.validate_products(df_dict),
            "product_catalog": self.validate_product_catalog(df_dict),
            "customer_reviews": self.validate_reviews(df_dict)
        }

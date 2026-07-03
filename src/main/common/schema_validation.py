from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, TimestampType, LongType
)

# 1. Orders Table Schema
orders_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("order_date", TimestampType(), True),
    StructField("order_status", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True), # Matches decimal(10,2) in logic
    StructField("lastmodified", TimestampType(), True)
])

# 2. Customers Table Schema
customers_schema = StructType([
    StructField("customer_id", StringType(), False),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("address", StringType(), True),
    StructField("phone_number", LongType(), True), # Supports the large numeric IDs
    StructField("lastmodified", TimestampType(), True)
])

# 3. Products Table Schema
products_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("stock_quantity", IntegerType(), True),
    StructField("lastmodified", TimestampType(), True)
])

# 4. Customer Reviews Schema
reviews_schema = StructType([
    StructField("review_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("rating", IntegerType(), True),
    StructField("review_text", StringType(), True),
    StructField("review_date", TimestampType(), True)
])

# 5. Product Catalog Schema
catalog_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("description", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("availability_status", StringType(), True)
])
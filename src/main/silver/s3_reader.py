from pyspark.sql import functions as F

class S3Reader:
    def __init__(self, spark, bucket_name):
        self.spark = spark
        self.bucket = bucket_name

    def read_table(self, table_name, layer="bronze"):
        # Paths for Bronze vary by ingestion source (RDBMS vs FTP)
        bronze_paths = {
            "orders_table": "rdbms_ingest/orders.parquet",
            "customers_table": "rdbms_ingest/customers.parquet",
            "product_table": "rdbms_ingest/products.parquet",
            "customer_reviews": "ftp_ingest/customer_reviews.csv",
            "product_catalog": "ftp_ingest/product_catalog.csv"
        }

        if layer == "bronze":
            suffix = bronze_paths.get(table_name)
        else:
            suffix = f"{table_name}"

        # If a table name isn't in our dictionary, suffix will be None
        if suffix is None:
            print(f"Warning: No path mapping found for {table_name}")
            return None

        s3_path = f"s3://{self.bucket}/{layer}/{suffix}"

        try:
            if layer == "silver" or ".parquet" in s3_path:
                return self.spark.read.parquet(s3_path)
            else:
                # Making CSV reading robust for Catalog and Reviews
                return self.spark.read \
                    .option("header", "true") \
                    .option("inferSchema", "true") \
                    .option("quote", "\"") \
                    .option("escape", "\"") \
                    .option("multiLine", "true") \
                    .option("mode", "DROPMALFORMED") \
                    .csv(s3_path)
        except Exception as e:
            print(f"Error reading path {s3_path}: {str(e)}")
            return None
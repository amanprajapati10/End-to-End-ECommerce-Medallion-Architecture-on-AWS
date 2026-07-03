import sys
import boto3
try:
    from awsglue.transforms import *
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.dynamicframe import DynamicFrame
except ImportError:
    pass
from datetime import datetime
from pyspark.sql import functions as F

# Initialize Glue context
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# --- CONFIGURATION SECTION ---
dynamodb = boto3.client('dynamodb', region_name='us-east-1')
dynamo_table = 'cdc_tracking'  # Ensure this table exists with Partition Key: record_id (String)

# Use your verified S3 path
s3_base_path = "s3://ecom-medallion-aman612/bronze/rdbms_ingest/"

# Connection name from your Glue Console
connection_name = "MySQL_EC2_Connection"

# Tables to process and their primary keys (for Glue partitioning)
tables = {
    "orders": "order_id",
    "products": "product_id",
    "customers": "customer_id"
}


# --- HELPER FUNCTIONS ---

def get_last_modified_checkpoint(table_name):
    """Fetch the last successful load timestamp from DynamoDB."""
    try:
        response = dynamodb.get_item(
            TableName=dynamo_table,
            Key={'record_id': {'S': table_name}}
        )
        if 'Item' in response:
            return response['Item']['lastmodified']['S']
    except Exception as e:
        print(f"No checkpoint found for {table_name}, starting from beginning. Error: {e}")
    return "1970-01-01 00:00:00"


def update_checkpoint(table_name, last_val):
    """Save the new maximum timestamp back to DynamoDB."""
    try:
        dynamodb.put_item(
            TableName=dynamo_table,
            Item={
                'record_id': {'S': table_name},
                'lastmodified': {'S': str(last_val)}
            }
        )
    except Exception as e:
        print(f"Failed to update DynamoDB for {table_name}: {e}")


# --- MAIN ETL LOOP ---

for table, hash_key in tables.items():
    print(f"Starting incremental load for table: {table}")

    # 1. Get checkpoint
    last_timestamp = get_last_modified_checkpoint(table)
    print(f"Checkpoint for {table}: {last_timestamp}")

    # 2. Build the query
    # IMPORTANT: The query must end with 'AND' or 'WHERE' for Glue to append its partition logic
    incremental_query = f"SELECT * FROM {table} WHERE lastmodified > '{last_timestamp}' AND"

    try:
        # 3. Read data using the Glue Connection
        dynamic_frame = glueContext.create_dynamic_frame.from_options(
            connection_type="mysql",
            connection_options={
                "useConnectionProperties": "true",
                "connectionName": connection_name,
                "dbtable": table,
                "sampleQuery": incremental_query,
                "hashfield": hash_key,  # Parallelize read using the Primary Key
                "enablePartitioningForSampleQuery": True
            },
            transformation_ctx=f"read_{table}"
        )

        if dynamic_frame.count() > 0:
            # 4. Write to S3 (using folder-per-table structure)
            target_path = f"{s3_base_path}{table}/"

            # Repartition to 1 if the table is small to avoid tiny files
            df_to_write = dynamic_frame.toDF().repartition(1)
            final_dyf = DynamicFrame.fromDF(df_to_write, glueContext, "final_dyf")

            glueContext.write_dynamic_frame.from_options(
                frame=final_dyf,
                connection_type="s3",
                format="parquet",  # Changed to Parquet for better performance
                connection_options={"path": target_path},
                transformation_ctx=f"write_{table}"
            )

            # 5. Get NEW max timestamp to update checkpoint
            max_ts = df_to_write.agg(F.max("lastmodified")).collect()[0][0]
            if max_ts:
                update_checkpoint(table, max_ts)
                print(f"Successfully loaded {table}. New checkpoint: {max_ts}")
        else:
            print(f"No new records found for {table}.")

    except Exception as e:
        print(f"Error processing {table}: {e}")

job.commit()
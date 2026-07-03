🚀 Running the Silver Layer (EMR Pipeline)
Follow these steps in your terminal to package the dependencies and trigger the Spark job on your EMR cluster.

1. Package Dependencies 
python -c "import zipfile, os;
with zipfile.ZipFile('dependencies.zip', 'w', zipfile.ZIP_DEFLATED) as z:
    for fld in ['silver', 'common', 'gold']:
        if os.path.exists(fld):
            for root, _, files in os.walk(fld):
                for file in files:
                    if '__pycache__' not in root:
                        full_path = os.path.join(root, file)
                        arcname = os.path.relpath(full_path, os.getcwd())
                        z.write(full_path, arcname)"

2. Upload to S3
# Upload Zip
aws s3 cp dependencies.zip s3://ecom-medallion-aman612/scripts/dependencies.zip

# Upload Production Script
aws s3 cp run_silver_layer.py s3://ecom-medallion-aman612/scripts/run_silver_layer.py

3. Execute EMR Step
Submit the job to your running EMR cluster. Replace YOUR_CLUSTER_ID (e.g., j-232PAHIW5U4AO) before running.
aws emr add-steps --cluster-id YOUR_CLUSTER_ID --steps '[{
    "Name": "RUN_SILVER_PRODUCTION",
    "ActionOnFailure": "CONTINUE",
    "Jar": "command-runner.jar",
    "Args": [
        "spark-submit", 
        "--deploy-mode", "client",
        "--py-files", "s3://ecom-medallion-aman612/scripts/dependencies.zip",
        "--conf", "spark.yarn.appMasterEnv.PYTHONPATH=dependencies.zip:.",
        "s3://ecom-medallion-aman612/scripts/run_silver_layer.py"
    ]
}]'


Here is the breakdown of exactly where the pipeline was breaking and how we fixed it:

1. The "Zero Row" DQ Filter (Checkpoint 2)
The Symptom: You were loading 43,000 rows from Bronze, but your DQ engine was outputting 0 Clean Rows.

What was wrong: Your FTP CSV files had hidden whitespace or invisible characters (like a Byte Order Mark) in the headers. When you asked Spark to filter where review_id is not null, Spark was looking for review_id, but the column in the file was actually "review_id " (with a space).

The Result: Spark couldn't find a match, treated the column as missing, and dropped every single row.

The Fix: We implemented Header Normalization in your S3Reader to strip() and lower() all column names before the DQ engine ever touched them.

2. The "ARRAY<VOID>" Parquet Crash
The Symptom: Your first EMR steps failed with a nasty error about "Void Type" when trying to write to S3.

What was wrong: You were initializing your SCD Type 2 history columns with F.array(). In Spark, if an array is empty and you don't tell it what's inside, it defaults to VOID.

The Result: Parquet is a strictly typed format. It said, "I can't save a 'Void' to a file; I need to know if this is an array of Strings, Ints, or Structs."

The Fix: We "hardened" your schema in SilverTransformations by explicitly casting the history to ARRAY<STRING>.

3. The "Inner Join" Data Wipeout (Checkpoint 3)
The Symptom: Your orders_table had 5,000 rows, but your product_catalog and customer_reviews dropped to 0 in the Silver layer.

What was wrong: You were using an Inner Join to link the Catalog to the Product table. If a product_id in your FTP CSV was "P001" but the RDBMS Parquet file had "p001", the Inner Join deleted the record because it wasn't a "perfect byte-for-byte match."

The Result: Because your sources (FTP vs RDBMS) didn't have perfectly synchronized IDs, the Join acted like a vacuum and sucked all your data out.

The Fix: We switched to Left Joins and added upper(trim()) to the join keys. This ensured that even if the IDs were slightly messy, the rows were preserved.

4. The "ImportError" Packaging Trap
The Symptom: Your EMR logs kept saying cannot import name 'S3Reader'.

What was wrong: On your laptop, Python knows where your files are. On an EMR Cluster, the "Worker Nodes" are separate computers. They didn't have your silver/ or common/ folders.

The Result: The script started on the Master node, but when it tried to do work, it couldn't find your custom logic.

The Fix: We created the dependencies.zip and used the --py-files flag. This "shipped" your code to every computer in the cluster simultaneously.

Summary: Your Progress
You started with a script that worked on a single machine with perfect data. You ended with a Resilient Production Pipeline that:

Cleans dirty headers.

Handles mismatched join keys.

Enforces strict Parquet schemas.

Distributes code across a cloud cluster.


STEPS TO START NIFI:
1. GO to WSL in local computer to start nifi type-  nifi.sh start
2. to check the status - nifi.sh status
3. If it started successfully, open in browser:http://localhost:8080/nifi


🏆 E-Commerce Medallion Project: Gold Layer
The Gold Layer is the final stage of the Medallion Architecture. It transforms cleaned Silver data into high-value, pre-aggregated tables optimized for Amazon Redshift (BI/Analytics) and Amazon DynamoDB (Operational Lookups).

📊 Gold Layer Schema Design
The pipeline generates the following analytical assets:

orders_summary: Pre-aggregated sales per customer/product/date. (Partitioned by order_date).

customers_summary: Integrated profile with CLV (Lifetime Value) and Churn Status.

customer_segments: Business logic classifying users into High, Medium, and Low Spenders.

product_summary: Unified view of sales performance, category, and real-time availability.

reviews_summary: Aggregated product ratings and review counts.
Gemini said
Since you've successfully fixed the stock_quantity schema issue and verified your folder structure, here is a professional, comprehensive README.md specifically for the Gold Layer of your project.

This is designed to be a "runbook" that you or any other data engineer can follow to deploy the analytical layer from scratch.

🏆 E-Commerce Medallion Project: Gold Layer
The Gold Layer is the final stage of the Medallion Architecture. It transforms cleaned Silver data into high-value, pre-aggregated tables optimized for Amazon Redshift (BI/Analytics) and Amazon DynamoDB (Operational Lookups).

📊 Gold Layer Schema Design
The pipeline generates the following analytical assets:

orders_summary: Pre-aggregated sales per customer/product/date. (Partitioned by order_date).

customers_summary: Integrated profile with CLV (Lifetime Value) and Churn Status.

customer_segments: Business logic classifying users into High, Medium, and Low Spenders.

product_summary: Unified view of sales performance, category, and real-time availability.

reviews_summary: Aggregated product ratings and review counts.

🚀 Execution Guide
1. Package Dependencies
Because the logic is modularized in src/main/gold, we must package the source code into a .zip file while stripping the src/main prefix so Spark can resolve the imports.
python -c "import zipfile, os; base_path='src/main'; [z.write(os.path.join(r, f), os.path.relpath(os.path.join(r, f), base_path)) for fld in ['silver', 'common', 'gold', 'bronze'] for r, _, files in os.walk(os.path.join(base_path, fld)) for f in files if '__pycache__' not in r and not f.endswith('.pyc')] "
Gemini said
Since you've successfully fixed the stock_quantity schema issue and verified your folder structure, here is a professional, comprehensive README.md specifically for the Gold Layer of your project.

This is designed to be a "runbook" that you or any other data engineer can follow to deploy the analytical layer from scratch.

🏆 E-Commerce Medallion Project: Gold Layer
The Gold Layer is the final stage of the Medallion Architecture. It transforms cleaned Silver data into high-value, pre-aggregated tables optimized for Amazon Redshift (BI/Analytics) and Amazon DynamoDB (Operational Lookups).

📊 Gold Layer Schema Design
The pipeline generates the following analytical assets:

orders_summary: Pre-aggregated sales per customer/product/date. (Partitioned by order_date).

customers_summary: Integrated profile with CLV (Lifetime Value) and Churn Status.

customer_segments: Business logic classifying users into High, Medium, and Low Spenders.

product_summary: Unified view of sales performance, category, and real-time availability.

reviews_summary: Aggregated product ratings and review counts.

🚀 Execution Guide
1. Package Dependencies
Because the logic is modularized in src/main/gold, we must package the source code into a .zip file while stripping the src/main prefix so Spark can resolve the imports.

Run this from the project root:

Bash
python -c "import zipfile, os; base_path='src/main'; [z.write(os.path.join(r, f), os.path.relpath(os.path.join(r, f), base_path)) for fld in ['silver', 'common', 'gold', 'bronze'] for r, _, files in os.walk(os.path.join(base_path, fld)) for f in files if '__pycache__' not in r and not f.endswith('.pyc')] "
2. Upload Assets to S3
Push the updated code and the orchestration script to your EMR cluster's script repository.

Bash
# Upload the dependency bundle
aws s3 cp dependencies.zip s3://ecom-medallion-aman612/scripts/dependencies.zip

# Upload the entry point script
aws s3 cp src/scripts/run_gold_layer.py s3://ecom-medallion-aman612/scripts/run_gold_layer.py
3. Submit EMR Step
Submit the Spark job to your active EMR cluster (e.g., j-H8DQOULZQ5ZJ).
4. aws emr add-steps --cluster-id YOUR_CLUSTER_ID --steps '[{
    "Name": "RUN_GOLD_LAYER_ANALYTICS",
    "ActionOnFailure": "CONTINUE",
    "Jar": "command-runner.jar",
    "Args": [
        "spark-submit", 
        "--deploy-mode", "client",
        "--py-files", "s3://ecom-medallion-aman612/scripts/dependencies.zip",
        "--conf", "spark.yarn.appMasterEnv.PYTHONPATH=dependencies.zip:.",
        "s3://ecom-medallion-aman612/scripts/run_gold_layer.py"
    ]
}]'
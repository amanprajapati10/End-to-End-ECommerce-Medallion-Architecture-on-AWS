# 🚀 End-to-End E-Commerce Medallion Architecture on AWS

> **Enterprise-Scale Batch Data Processing Pipeline | 17M+ Records | Apache Spark on Amazon EMR | AWS Data Lake**

![AWS](https://img.shields.io/badge/AWS-Cloud-orange)
![Apache Spark](https://img.shields.io/badge/Apache-Spark-red)
![PySpark](https://img.shields.io/badge/PySpark-Data_Engineering-blue)
![EMR](https://img.shields.io/badge/Amazon-EMR-green)
![License](https://img.shields.io/badge/License-Apache%202.0-blue)

## 📌 Overview

This project demonstrates an **enterprise-grade end-to-end batch data engineering pipeline** built on **AWS Medallion Architecture (Bronze → Silver → Gold)**.

The pipeline processes **17+ million e-commerce records** from multiple heterogeneous data sources, performs distributed ETL using **Apache Spark on Amazon EMR**, and generates analytics-ready datasets for business intelligence.

The primary objective is to build a scalable, fault-tolerant, and production-style data platform capable of handling large-scale batch workloads using AWS services.

---

# 🏗️ Architecture

                                    END-TO-END E-COMMERCE MEDALLION DATA LAKE
                        Batch Processing | 17M+ Records | Apache Spark on Amazon EMR

                                          ┌─────────────────────────┐
                                          │      Source Systems     │
                                          └─────────────────────────┘
                                                    │
                    ┌───────────────────────────────┴───────────────────────────────┐
                    │                                                               │
      ┌──────────────────────────┐                                  ┌────────────────────────┐
      │ MySQL on Amazon EC2      │                                  │ FTP Server on EC2      │
      │                          │                                  │                        │
      │ Customers (500K+)        │                                  │ product_catalog.csv    │
      │ Products (100K+)         │                                  │ customer_reviews.csv   │
      │ Orders (17M+)            │                                  │                        │
      └──────────────┬───────────┘                                  └─────────────┬──────────┘
                     │                                                          │
             AWS Glue (CDC)                                            Apache NiFi
                     │                                                          │
     Incremental Load using lastmodified                           List → Fetch → Validate
                     │                                                          │
                     └──────────────────────────────┬───────────────────────────┘
                                                    │
                                      Amazon S3 Bronze Layer
                              Raw Data Lake (CSV + Parquet)
                                                    │
                                DynamoDB CDC Checkpoints
                                                    │
                                        Apache Spark
                                   Amazon EMR Cluster
                                                    │
                      ┌─────────────────────────────┴────────────────────────────┐
                      │                                                          │
             Silver Layer                                             Data Quality Engine
             Clean & Standardize                                      Schema Validation
             Deduplication                                            Null Checks
             Type Casting                                             Business Rules
             Header Normalization                                     Duplicate Removal
             SCD Type 2                                               Data Enrichment
                                                    │
                                        Amazon S3 Silver
                                                    │
                                        Apache Spark
                                   Amazon EMR Cluster
                                                    │
                      ┌─────────────────────────────┴─────────────────────────────┐
                      │                                                           │
                    Gold Layer                                            Business Aggregations
                    Customer Summary                                       Product Analytics
                    Orders Summary                                         Customer Segmentation
                    Review Analytics                                       Customer Lifetime Value
                                                    │
                                        Amazon S3 Gold
                                                    │
                          ┌─────────────────────────┴──────────────────────────┐
                          │                                                    │
                  Amazon Redshift                                    Amazon DynamoDB
              Analytics Warehouse                                Operational Lookups
                          │                                                    │
                          └─────────────────────────┬──────────────────────────┘
                                                    │
                                         Power BI / Tableau /
                                         Amazon QuickSight

---

# 🎯 Key Features

- ✅ End-to-End AWS Data Engineering Pipeline
- ✅ AWS Medallion Architecture (Bronze → Silver → Gold)
- ✅ Batch Processing of **17+ Million Records**
- ✅ Distributed Processing using Apache Spark on Amazon EMR
- ✅ Incremental Change Data Capture (CDC)
- ✅ Data Quality Validation Framework
- ✅ Slowly Changing Dimension (SCD Type 2)
- ✅ Apache NiFi FTP Ingestion
- ✅ Amazon Redshift Analytics
- ✅ DynamoDB Checkpointing
- ✅ Fault-Tolerant ETL
- ✅ Optimized Spark Performance

---

# ⚙️ Technology Stack

| Category | Technologies |
|-----------|--------------|
| Programming | Python, SQL |
| Big Data | Apache Spark (PySpark) |
| Cloud | AWS |
| Storage | Amazon S3 |
| ETL | AWS Glue |
| Cluster Computing | Amazon EMR |
| Data Warehouse | Amazon Redshift |
| NoSQL | Amazon DynamoDB |
| Data Ingestion | Apache NiFi |
| Database | MySQL |
| File Format | Parquet, CSV |

---

# 📂 Data Sources

## Source 1 - MySQL (Amazon EC2)

Tables

- Customers
- Products
- Orders

Incremental extraction is performed using **lastmodified** timestamps via AWS Glue.

---

## Source 2 - FTP Server

CSV Files

- product_catalog.csv
- customer_reviews.csv

Apache NiFi automatically ingests files into the Bronze layer.

---

# 🥉 Bronze Layer

### Responsibilities

- Raw Data Ingestion
- Incremental CDC
- Preserve Original Data
- No Transformations

### Technologies

- AWS Glue
- Apache NiFi
- Amazon S3

Output

```
bronze/
    rdbms_ingest/
    ftp_ingest/
```

---

# 🥈 Silver Layer

The Silver Layer performs distributed data transformation using Apache Spark on Amazon EMR.

### Data Quality Checks

- Schema Validation
- Null Validation
- Duplicate Removal
- Type Enforcement
- Business Rule Validation
- Header Normalization

### Transformations

- Data Cleaning
- Standardization
- Data Enrichment
- SCD Type 2
- Join Operations
- Decimal Casting
- Timestamp Conversion

Output

```
silver/
    customers/
    products/
    orders/
    customer_reviews/
    product_catalog/
```

---

# 🥇 Gold Layer

The Gold Layer generates analytics-ready datasets.

Generated Tables

- Orders Summary
- Customer Summary
- Customer Segmentation
- Product Performance
- Review Analytics

These datasets are loaded into:

- Amazon Redshift
- DynamoDB

---

# 🔄 Incremental CDC Workflow

```
Read Checkpoint from DynamoDB
            │
            ▼
Query MySQL using lastmodified
            │
            ▼
Read Only New Records
            │
            ▼
Write to Bronze (Parquet)
            │
            ▼
Update DynamoDB Checkpoint
```

---

# 📈 Spark Performance Optimization

To efficiently process **17M+ records**, Spark was tuned using:

```properties
spark.sql.shuffle.partitions=200
spark.serializer=org.apache.spark.serializer.KryoSerializer
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true
```

### Optimizations

- Adaptive Query Execution (AQE)
- Kryo Serialization
- Optimized Shuffle Partitioning
- Partition Coalescing
- Parallel Data Processing
- Parquet Columnar Storage

These optimizations significantly improved join performance, shuffle efficiency, and resource utilization for large-scale batch workloads.

---

# 📊 Scale

| Metric | Value |
|---------|------:|
| Orders Processed | 17+ Million |
| Customers | 500K+ |
| Products | 100K+ |
| Data Sources | 2 |
| Gold Tables | 5 |
| Processing Framework | Apache Spark |
| Storage Format | Parquet |

---

# 📁 Project Structure

```
project-root/
│
├── bronze/
├── silver/
├── gold/
├── common/
├── config/
├── scripts/
├── resources/
├── tests/
└── README.md
```

---

# 🚀 Future Improvements

- Apache Airflow Orchestration
- Automated CI/CD Pipeline
- EMR Managed Scaling
- CloudWatch Monitoring
- Data Lineage
- Great Expectations Integration
- Iceberg / Delta Lake Support
- Real-Time Streaming using Kafka

---

# 📚 Skills Demonstrated

- Data Engineering
- AWS
- Apache Spark
- PySpark
- Amazon EMR
- AWS Glue
- Apache NiFi
- Amazon S3
- Amazon Redshift
- DynamoDB
- Batch Processing
- ETL Pipelines
- Medallion Architecture
- Change Data Capture (CDC)
- Data Quality
- SCD Type 2
- Data Lake
- Distributed Computing
- SQL
- Python

---

# 👨‍💻 Author

**Aman Prajapati**

B.Tech – Electrical & Computer Science Engineering  
Vellore Institute of Technology, Chennai

**LinkedIn:**  
https://www.linkedin.com/in/aman-prajapati-96a42328

---

# ⭐ If you found this project useful, consider giving it a star!

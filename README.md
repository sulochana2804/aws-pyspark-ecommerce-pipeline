# aws-pyspark-ecommerce-pipeline
aws-pyspark-ecommerce-pipeline

# AWS PySpark E-Commerce Pipeline

Medallion (**Bronze → Silver → Gold**) PySpark ETL pipeline for synthetic e-commerce orders. Runs locally on Windows for development and is structured to move to **Amazon S3** and **AWS Glue**.

## Architecture & Layers
- **Bronze (`data/bronze/orders/raw_orders.csv`):** Raw synthetic orders generated with messy edge cases.
- **Silver (`data/silver/orders_clean/`):** Deduplicated, validated Parquet data partitioned by `order_month`.
- **Gold (`data/gold/`):** Analytics tables (`sales_by_category` and `daily_sales`).

## Project Structure
```text
aws-pyspark-ecommerce-pipeline/
├── data/                  # Generated outputs (gitignored)
├── data_generator/
│   └── generate_orders.py
├── jobs/
│   └── etl_bronze_to_gold.py
├── .gitignore
└── README.md
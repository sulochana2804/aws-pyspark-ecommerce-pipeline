from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

# Paths (local Medallion folders)
BRONZE_PATH = "data/bronze/orders/raw_orders.csv"
SILVER_PATH = "data/silver/orders_clean"
GOLD_CATEGORY_PATH = "data/gold/sales_by_category"
GOLD_DAILY_PATH = "data/gold/daily_sales"

def main():
    # 1. Start local Spark session
    spark = (
        SparkSession.builder
        .appName("EcommerceBronzeToGold")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 2. Read raw data from Bronze
    raw_df = spark.read.option("header", "true").csv(BRONZE_PATH)
    print(f"Bronze raw row count: {raw_df.count()}")

    # 3. Clean & standardize -> Silver layer
    clean_df = (
        raw_df
        # Remove exact duplicate rows
        .dropDuplicates()
        # Drop rows with missing customer_id or empty order_id
        .filter((F.col("customer_id").isNotNull()) & (F.trim(F.col("customer_id")) != ""))
        .filter((F.col("order_id").isNotNull()) & (F.trim(F.col("order_id")) != ""))
        # Cast numeric columns
        .withColumn("quantity", F.col("quantity").cast(IntegerType()))
        .withColumn("unit_price", F.col("unit_price").cast(DoubleType()))
        # Filter out invalid negative/zero prices and quantities
        .filter((F.col("unit_price") > 0) & (F.col("quantity") > 0))
        # Handle mixed date formats (YYYY-MM-DD and DD/MM/YYYY)
       .withColumn(
            "order_date",
            F.coalesce(
                F.try_to_date(F.col("order_date"), "yyyy-MM-dd"),
                F.try_to_date(F.col("order_date"), "dd/MM/yyyy")
            )
        )
        .filter(F.col("order_date").isNotNull())
        # Add derived columns
        .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("order_month", F.date_format(F.col("order_date"), "yyyy-MM"))
    )

    print(f"Silver clean row count: {clean_df.count()}")

    # Write Silver as Parquet partitioned by order_month
    Path(SILVER_PATH).mkdir(parents=True, exist_ok=True)
    clean_df.toPandas().to_parquet(
        SILVER_PATH,
        partition_cols=["order_month"],
        index=False
    )

    # 4. Aggregate business metrics -> Gold layer
    # Gold Table 1: Sales by Category (completed orders only)
    sales_by_category = (
        clean_df.filter(F.col("status") == "completed")
        .groupBy("category")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units_sold"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("total_amount"), 2).alias("avg_order_value")
        )
        .orderBy(F.desc("total_revenue"))
    )

    Path(GOLD_CATEGORY_PATH).mkdir(parents=True, exist_ok=True)
    sales_by_category.toPandas().to_parquet(
        f"{GOLD_CATEGORY_PATH}/sales_by_category.parquet",
        index=False
    )

    # Gold Table 2: Daily Sales Trend (completed orders only)
    daily_sales = (
        clean_df.filter(F.col("status") == "completed")
        .groupBy("order_date")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.round(F.sum("total_amount"), 2).alias("daily_revenue")
        )
        .orderBy("order_date")
    )

    Path(GOLD_DAILY_PATH).mkdir(parents=True, exist_ok=True)
    daily_sales.toPandas().to_parquet(
        f"{GOLD_DAILY_PATH}/daily_sales.parquet",
        index=False
    )

    # Preview Gold results in terminal
    print("\n--- Gold: Sales by Category (Completed Orders) ---")
    sales_by_category.show(truncate=False)

    print("--- Gold: Sample Daily Sales ---")
    daily_sales.show(10, truncate=False)

    spark.stop()
    print("ETL pipeline completed successfully!")

if __name__ == "__main__":
    main()
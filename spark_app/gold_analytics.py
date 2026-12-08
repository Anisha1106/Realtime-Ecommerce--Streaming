from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    sum,
    avg,
    round,
    desc
)

# Create Spark session
spark = (
    SparkSession.builder
    .appName("EcommerceGoldAnalytics")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read Silver data
silver_df = spark.read.parquet("data/silver/orders")

print("Silver record count:", silver_df.count())

# 1. Payment method analytics
payment_analytics = (
    silver_df
    .groupBy("payment_method")
    .agg(
        count("order_id").alias("total_orders"),
        round(sum("amount"), 2).alias("total_revenue"),
        round(avg("amount"), 2).alias("average_order_value")
    )
)

payment_analytics.write \
    .mode("overwrite") \
    .parquet("data/gold/payment_analytics")

print("\nPayment Method Analytics:")
payment_analytics.show(truncate=False)

# 2. Order status analytics
status_analytics = (
    silver_df
    .groupBy("status")
    .agg(
        count("order_id").alias("total_orders"),
        round(sum("amount"), 2).alias("total_amount")
    )
)

status_analytics.write \
    .mode("overwrite") \
    .parquet("data/gold/status_analytics")

print("\nOrder Status Analytics:")
status_analytics.show(truncate=False)

# 3. Product-wise sales analytics
product_analytics = (
    silver_df
    .groupBy("product_id")
    .agg(
        count("order_id").alias("total_orders"),
        sum("quantity").alias("units_sold"),
        round(sum("amount"), 2).alias("total_revenue")
    )
    .orderBy(desc("total_revenue"))
)

product_analytics.write \
    .mode("overwrite") \
    .parquet("data/gold/product_analytics")

print("\nTop Products by Revenue:")
product_analytics.show(10, truncate=False)

print("\nGold analytics layer created successfully!")

spark.stop()

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    upper,
    to_date
)

spark = (
    SparkSession.builder
    .appName("EcommerceSilverTransformation")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read Bronze data
bronze_df = spark.read.parquet("data/bronze/orders")

print("Bronze record count:", bronze_df.count())

# Standardize string columns
cleaned_df = (
    bronze_df
    .withColumn("event_id", trim(col("event_id")))
    .withColumn("order_id", trim(col("order_id")))
    .withColumn("customer_id", trim(col("customer_id")))
    .withColumn("product_id", trim(col("product_id")))
    .withColumn("status", upper(trim(col("status"))))
    .withColumn(
        "payment_method",
        upper(trim(col("payment_method")))
    )
)

# Remove duplicate events
cleaned_df = cleaned_df.dropDuplicates(["event_id"])

# Validate records
silver_df = cleaned_df.filter(
    col("event_id").isNotNull()
    & (col("event_id") != "")
    & col("order_id").isNotNull()
    & (col("order_id") != "")
    & col("customer_id").isNotNull()
    & col("product_id").isNotNull()
    & (col("quantity") > 0)
    & (col("amount") > 0)
    & col("event_timestamp").isNotNull()
    & col("status").isin(
        "PLACED", "SHIPPED", "DELIVERED", "CANCELLED"
    )
    & col("payment_method").isin(
        "UPI", "CARD", "COD", "NET_BANKING"
    )
)

# Derive event date
silver_df = silver_df.withColumn(
    "event_date",
    to_date(col("event_timestamp"))
)

# Save Silver data
silver_df.write \
    .mode("overwrite") \
    .parquet("data/silver/orders")

print("Silver record count:", silver_df.count())

print("Silver layer created successfully!")

silver_df.show(10, truncate=False)

spark.stop()

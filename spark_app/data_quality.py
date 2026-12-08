
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("EcommerceDataQuality")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

bronze_df = spark.read.parquet("data/bronze/orders")
silver_df = spark.read.parquet("data/silver/orders")

print("\n========== DATA QUALITY REPORT ==========")

print("Bronze records:", bronze_df.count())
print("Silver records:", silver_df.count())

checks = {
    "Null order IDs": silver_df.filter(
        col("order_id").isNull() | (col("order_id") == "")
    ).count(),

    "Duplicate event IDs": (
        silver_df.groupBy("event_id")
        .count()
        .filter(col("count") > 1)
        .count()
    ),

    "Invalid quantities": silver_df.filter(
        col("quantity").isNull() | (col("quantity") <= 0)
    ).count(),

    "Invalid amounts": silver_df.filter(
        col("amount").isNull() | (col("amount") <= 0)
    ).count(),

    "Invalid statuses": silver_df.filter(
        col("status").isNull()
        | (~col("status").isin(
            "PLACED", "SHIPPED", "DELIVERED", "CANCELLED"
        ))
    ).count()
}

print("\n========== VALIDATION RESULTS ==========")

for name, issues in checks.items():
    print(f"{name}: {issues} | {'PASS' if issues == 0 else 'FAIL'}")

if all(value == 0 for value in checks.values()):
    print("\nDATA QUALITY: PASSED")
else:
    print("\nDATA QUALITY: ISSUES FOUND")

spark.stop()

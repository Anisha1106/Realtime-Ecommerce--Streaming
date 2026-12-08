
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)

# Spark session
spark = (
    SparkSession.builder
    .appName("RealtimeEcommerceStreaming")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Order JSON schema
order_schema = StructType([
    StructField("event_id", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
    StructField("payment_method", StringType()),
    StructField("event_timestamp", StringType()),
])

# Read events from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:19092")
    .option("subscribe", "Orders")
    .option("startingOffsets", "latest")
    .load()
)

# Parse JSON messages
parsed_df = (
    kafka_df
    .selectExpr("CAST(value AS STRING) AS json_value")
    .select(from_json(col("json_value"), order_schema).alias("order"))
    .select("order.*")
    .withColumn(
        "event_timestamp",
        to_timestamp(col("event_timestamp"))
    )
)

# Bronze layer: raw structured order events
bronze_query = (
    parsed_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "data/bronze/orders")
    .option("checkpointLocation", "checkpoints/bronze")
    .start()
)

print("Streaming pipeline started.")
print("Listening to Kafka topic: Orders")
print("Writing Bronze data to: data/bronze/orders")

bronze_query.awaitTermination()

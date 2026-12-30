import os
import sys

# Python configuration
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Hadoop configuration
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += os.pathsep + r"C:\hadoop\bin"


from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType
)

# 1. Create Spark session
spark = (
    SparkSession.builder
    .appName("EcommerceKafkaStreaming")
    .config("spark.sql.shuffle.partitions", "3")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Define order JSON schema
order_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_timestamp", StringType(), True)
])

# 3. Read streaming data from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
)

# 4. Convert Kafka binary value into string
json_df = kafka_df.selectExpr(
    "CAST(value AS STRING) AS order_json"
)

# 5. Parse JSON messages
parsed_df = json_df.select(
    from_json(
        col("order_json"),
        order_schema
    ).alias("order")
).select("order.*")

# 6. Convert timestamp string into timestamp type
final_df = parsed_df.withColumn(
    "order_timestamp",
    to_timestamp(col("order_timestamp"))
)

# 7. Display streaming results
query = (
    final_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .option(
        "checkpointLocation",
        "./checkpoints/ecommerce_orders"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

print("Spark Structured Streaming started...")
query.awaitTermination()

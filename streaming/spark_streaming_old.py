from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

# -------------------------------------
# Create Spark Session
# -------------------------------------

spark = (
    SparkSession.builder
    .appName("Greenhouse Streaming")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("Spark Streaming Started")
print("=" * 60)

# -------------------------------------
# Kafka Stream
# -------------------------------------

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "greenhouse-sensors")
    .option("startingOffsets", "latest")
    .load()
)

# -------------------------------------
# JSON Schema
# -------------------------------------

schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("zone", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("co2", DoubleType(), True),
    StructField("light", DoubleType(), True),
    StructField("voc", DoubleType(), True)
])

# -------------------------------------
# Convert JSON
# -------------------------------------

json_df = (
    df.selectExpr("CAST(value AS STRING)")
      .select(from_json(col("value"), schema).alias("data"))
      .select("data.*")
)

# -------------------------------------
# Display Stream
# -------------------------------------

query = (
    json_df.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", False)
    .start()
)

query.awaitTermination()
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("KafkaConnectionTest")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("Spark Started Successfully!")
print("=" * 60)

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "greenhouse-sensors")
    .option("startingOffsets", "latest")
    .load()
)

print("Connected to Kafka Successfully!")

query = (
    df.selectExpr("CAST(value AS STRING)")
      .writeStream
      .format("console")
      .outputMode("append")
      .start()
)

query.awaitTermination()
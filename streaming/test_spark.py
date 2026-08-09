from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SparkTest")
    .master("local[*]")
    .getOrCreate()
)

print("=" * 50)
print("Spark Started Successfully!")
print("Spark Version:", spark.version)
print("=" * 50)

spark.stop()
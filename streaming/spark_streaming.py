from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    when,
    current_timestamp,
    to_json,
    struct
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)

import pymysql


# ============================================================
# GREENHOUSE REAL-TIME SPARK STREAMING
# ============================================================

spark = (
    SparkSession.builder
    .appName("Greenhouse Real-Time Streaming")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


print("=" * 70)
print("        GREENHOUSE REAL-TIME STREAMING STARTED")
print("=" * 70)


# ============================================================
# JSON SCHEMA
# ============================================================

schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("zone", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("co2", DoubleType(), True),
    StructField("light", DoubleType(), True),
    StructField("voc", DoubleType(), True)
])


# ============================================================
# READ DATA FROM KAFKA
# ============================================================

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "greenhouse-sensors")
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)


# ============================================================
# CONVERT KAFKA JSON
# ============================================================

json_df = (
    kafka_df
    .selectExpr("CAST(value AS STRING) AS json_string")
    .select(
        from_json(col("json_string"), schema).alias("data")
    )
    .select("data.*")
)


# ============================================================
# REMOVE INVALID RECORDS
# ============================================================

clean_df = (
    json_df
    .filter(col("timestamp").isNotNull())
    .filter(col("zone").isNotNull())
    .filter(col("temperature").isNotNull())
    .filter(col("humidity").isNotNull())
    .filter(col("co2").isNotNull())
    .filter(col("light").isNotNull())
    .filter(col("voc").isNotNull())
)


# ============================================================
# VALIDATION + STATUS
# ============================================================

validated_df = (
    clean_df

    # --------------------------------------------------------
    # TEMPERATURE
    # --------------------------------------------------------
    .withColumn(
        "temperature_status",
        when(
            (col("temperature") >= 18) &
            (col("temperature") <= 30),
            "Normal"
        ).otherwise("High/Low")
    )

    # --------------------------------------------------------
    # HUMIDITY
    # --------------------------------------------------------
    .withColumn(
        "humidity_status",
        when(
            (col("humidity") >= 40) &
            (col("humidity") <= 80),
            "Normal"
        ).otherwise("High/Low")
    )

    # --------------------------------------------------------
    # CO2
    # --------------------------------------------------------
    .withColumn(
        "co2_status",
        when(
            (col("co2") >= 400) &
            (col("co2") <= 1200),
            "Normal"
        ).otherwise("High/Low")
    )

    # --------------------------------------------------------
    # LIGHT
    # --------------------------------------------------------
    .withColumn(
        "light_status",
        when(
            (col("light") >= 200) &
            (col("light") <= 1000),
            "Normal"
        ).otherwise("High/Low")
    )

    # --------------------------------------------------------
    # VOC
    # --------------------------------------------------------
    .withColumn(
        "voc_status",
        when(
            (col("voc") >= 50) &
            (col("voc") <= 500),
            "Normal"
        ).otherwise("High/Low")
    )

    # --------------------------------------------------------
    # PROCESSING TIME
    # --------------------------------------------------------
    .withColumn(
        "processing_time",
        current_timestamp()
    )
)


# ============================================================
# DISPLAY SCHEMA
# ============================================================

print("\nSchema:\n")

validated_df.printSchema()


# ============================================================
# MYSQL CONFIGURATION
# ============================================================

MYSQL_HOST = "localhost"
MYSQL_PORT = 3307
MYSQL_DATABASE = "greenhouse_db"
MYSQL_USER = "greenhouse"
MYSQL_PASSWORD = "greenhouse123"


# ============================================================
# WRITE SPARK MICRO-BATCH TO MYSQL
# ============================================================

def write_to_mysql(batch_df, batch_id):

    print(f"\nProcessing MySQL Batch: {batch_id}")

    rows = (
        batch_df
        .select(
            "timestamp",
            "zone",
            "temperature",
            "humidity",
            "co2",
            "light",
            "voc",
            "temperature_status",
            "humidity_status",
            "co2_status",
            "light_status",
            "voc_status",
            "processing_time"
        )
        .collect()
    )

    if not rows:
        print(f"MySQL: Batch {batch_id} is empty")
        return

    connection = None

    try:

        connection = pymysql.connect(
            host=MYSQL_HOST,
            port=MYSQL_PORT,
            user=MYSQL_USER,
            password=MYSQL_PASSWORD,
            database=MYSQL_DATABASE,
            autocommit=False
        )

        cursor = connection.cursor()

        insert_query = """
        INSERT INTO sensor_readings
        (
            timestamp,
            zone,
            temperature,
            humidity,
            co2,
            light,
            voc,
            temperature_status,
            humidity_status,
            co2_status,
            light_status,
            voc_status,
            processing_time
        )
        VALUES
        (
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s
        )
        """

        data = []

        for row in rows:

            data.append(
                (
                    row["timestamp"],
                    row["zone"],
                    row["temperature"],
                    row["humidity"],
                    row["co2"],
                    row["light"],
                    row["voc"],
                    row["temperature_status"],
                    row["humidity_status"],
                    row["co2_status"],
                    row["light_status"],
                    row["voc_status"],
                    row["processing_time"]
                )
            )

        cursor.executemany(
            insert_query,
            data
        )

        connection.commit()

        print(
            f"MySQL: Batch {batch_id} inserted "
            f"{len(data)} records successfully"
        )

    except Exception as e:

        if connection:
            connection.rollback()

        print(
            f"MySQL ERROR in batch {batch_id}: {e}"
        )

    finally:

        if connection:
            connection.close()


# ============================================================
# PYSPARK -> MYSQL
# ============================================================

mysql_query = (
    validated_df
    .writeStream
    .foreachBatch(write_to_mysql)
    .outputMode("append")
    .option(
        "checkpointLocation",
        "checkpoints/mysql_sensor_readings"
    )
    .start()
)


# ============================================================
# PYSPARK -> KAFKA
# ============================================================

kafka_output = (
    validated_df
    .select(
        to_json(
            struct("*")
        ).alias("value")
    )
)


kafka_query = (
    kafka_output
    .writeStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        "localhost:9092"
    )
    .option(
        "topic",
        "greenhouse-processed"
    )
    .option(
        "checkpointLocation",
        "checkpoints/greenhouse_processed"
    )
    .outputMode("append")
    .start()
)


# ============================================================
# STREAMING STARTED
# ============================================================

print("\n==============================================")
print(" PySpark -> Kafka Processing Started")
print(" Input Topic : greenhouse-sensors")
print(" Output Topic: greenhouse-processed")
print("==============================================")


print("\n==============================================")
print(" PySpark -> MySQL Processing Started")
print(" Database: greenhouse_db")
print(" Table   : sensor_readings")
print("==============================================\n")


print("Waiting for real-time sensor data...")


# ============================================================
# KEEP STREAMING ALIVE
# ============================================================

spark.streams.awaitAnyTermination()
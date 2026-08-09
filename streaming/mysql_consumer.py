import json
import pymysql
from kafka import KafkaConsumer


# ============================================================
# MySQL Configuration
# ============================================================

MYSQL_HOST = "localhost"
MYSQL_PORT = 3307
MYSQL_USER = "greenhouse"
MYSQL_PASSWORD = "greenhouse123"
MYSQL_DATABASE = "greenhouse_db"


# ============================================================
# Kafka Configuration
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "greenhouse-processed"


# ============================================================
# Connect to MySQL
# ============================================================

print("=" * 70)
print("Connecting to MySQL...")
print("=" * 70)

connection = pymysql.connect(
    host=MYSQL_HOST,
    port=MYSQL_PORT,
    user=MYSQL_USER,
    password=MYSQL_PASSWORD,
    database=MYSQL_DATABASE,
    autocommit=False
)

cursor = connection.cursor()

print("Connected to MySQL Successfully!")


# ============================================================
# Connect to Kafka
# ============================================================

consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="greenhouse-mysql-consumer",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print("Connected to Kafka Successfully!")
print("Topic:", KAFKA_TOPIC)

print("=" * 70)
print("MYSQL CONSUMER STARTED")
print("=" * 70)


# ============================================================
# Read Kafka Messages
# ============================================================

try:

    for message in consumer:

        data = message.value

        print("\nReceived Data:")
        print(data)

        # ----------------------------------------------------
        # Extract sensor data
        # ----------------------------------------------------

        timestamp = data.get("timestamp")
        zone = data.get("zone")

        temperature = data.get("temperature")
        humidity = data.get("humidity")
        co2 = data.get("co2")
        light = data.get("light")
        voc = data.get("voc")

        # ----------------------------------------------------
        # Extract status values
        # ----------------------------------------------------

        temperature_status = data.get("temperature_status")
        humidity_status = data.get("humidity_status")
        co2_status = data.get("co2_status")
        light_status = data.get("light_status")
        voc_status = data.get("voc_status")

        processing_time = data.get("processing_time")

        # ----------------------------------------------------
        # Convert processing timestamp
        # ----------------------------------------------------

        if processing_time:

            processing_time = processing_time.replace("T", " ")
            processing_time = processing_time.split(".")[0]

        # ----------------------------------------------------
        # Insert sensor reading
        # ----------------------------------------------------

        insert_sensor = """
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
            %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s
        )
        """

        cursor.execute(
            insert_sensor,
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
        )

        # ----------------------------------------------------
        # Check for alerts
        # ----------------------------------------------------

        alerts = []

        if temperature_status != "Normal":

            alerts.append(
                (
                    "temperature",
                    temperature,
                    f"Temperature abnormal: {temperature}"
                )
            )

        if humidity_status != "Normal":

            alerts.append(
                (
                    "humidity",
                    humidity,
                    f"Humidity abnormal: {humidity}"
                )
            )

        if co2_status != "Normal":

            alerts.append(
                (
                    "co2",
                    co2,
                    f"CO2 level abnormal: {co2}"
                )
            )

        if light_status != "Normal":

            alerts.append(
                (
                    "light",
                    light,
                    f"Light level abnormal: {light}"
                )
            )

        if voc_status != "Normal":

            alerts.append(
                (
                    "voc",
                    voc,
                    f"VOC level abnormal: {voc}"
                )
            )

        # ----------------------------------------------------
        # Insert alerts
        # ----------------------------------------------------

        insert_alert = """
        INSERT INTO alerts
        (
            timestamp,
            zone,
            parameter,
            value,
            message
        )
        VALUES
        (
            %s, %s, %s, %s, %s
        )
        """

        for parameter, value, alert_message in alerts:

            cursor.execute(
                insert_alert,
                (
                    timestamp,
                    zone,
                    parameter,
                    value,
                    alert_message
                )
            )

            print(
                f"ALERT INSERTED -> "
                f"{zone} | {parameter} | {value}"
            )

        # ----------------------------------------------------
        # Commit transaction
        # ----------------------------------------------------

        connection.commit()

        print(
            f"MYSQL INSERTED -> "
            f"{zone} | "
            f"Temperature={temperature} | "
            f"Humidity={humidity} | "
            f"CO2={co2} | "
            f"Light={light} | "
            f"VOC={voc}"
        )


except KeyboardInterrupt:

    print("\nMySQL Consumer stopped.")


except Exception as e:

    print("\nERROR:")
    print(e)

    connection.rollback()


finally:

    cursor.close()
    connection.close()
    consumer.close()

    print("\nConnections closed.")
from kafka import KafkaProducer
import json
import time

from simulator.sensor_simulator import generate_sensor_data


# ============================================================
# Kafka Producer Configuration
# ============================================================

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda x: json.dumps(x).encode("utf-8")
)

print("Connected to Kafka Successfully!")

print("=" * 70)
print("       GREENHOUSE CONTINUOUS REAL-TIME PRODUCER")
print("=" * 70)


# ============================================================
# Send Sensor Data to Kafka
# ============================================================

def send_to_kafka(sensor_data):
    producer.send(
        "greenhouse-sensors",
        value=sensor_data
    )
    producer.flush()


# ============================================================
# Continuous Real-Time Sensor Simulation
# ============================================================

if __name__ == "__main__":

    count = 0

    try:

        while True:

            count += 1

            # Generate simulated sensor reading
            sensor_data = generate_sensor_data()

            # Send reading to Kafka
            send_to_kafka(sensor_data)

            print(
                f"[{count}] Data Sent -> {sensor_data}"
            )

            # Generate one reading every second
            time.sleep(1)

    except KeyboardInterrupt:

        print("\n")
        print("=" * 70)
        print("Producer stopped by user.")
        print("=" * 70)

    finally:

        producer.close()

        print("Kafka producer connection closed.")
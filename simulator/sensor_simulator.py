import random
from datetime import datetime

from config.config import (
    ZONES,
    TEMPERATURE,
    HUMIDITY,
    CO2,
    LIGHT,
    VOC
)


# ============================================
# Generate one sensor reading
# ============================================

def generate_sensor_data():
    """
    Generate one simulated greenhouse sensor reading.
    Returns:
        dict: Sensor data
    """

    zone = random.choice(ZONES)

    sensor_data = {
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "zone": zone,
        "temperature": round(
            random.uniform(TEMPERATURE["min"], TEMPERATURE["max"]), 2
        ),
        "humidity": round(
            random.uniform(HUMIDITY["min"], HUMIDITY["max"]), 2
        ),
        "co2": round(
            random.uniform(CO2["min"], CO2["max"]), 2
        ),
        "light": round(
            random.uniform(LIGHT["min"], LIGHT["max"]), 2
        ),
        "voc": round(
            random.uniform(VOC["min"], VOC["max"]), 2
        )
    }

    return sensor_data


# ============================================
# Test the simulator
# ============================================

if __name__ == "__main__":

    print("=" * 60)
    print(" Greenhouse Sensor Simulator")
    print("=" * 60)

    for i in range(5):
        print(generate_sensor_data())

    print("=" * 60)
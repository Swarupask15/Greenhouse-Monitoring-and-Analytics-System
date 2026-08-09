import os
import pandas as pd
from joblib import load


# ============================================================
# MODEL CONFIGURATION
# ============================================================

MODEL_PATH = os.path.join(
    "ml",
    "models",
    "greenhouse_anomaly_model.joblib"
)


FEATURES = [
    "temperature",
    "humidity",
    "co2",
    "light",
    "voc"
]


# ============================================================
# LOAD MODEL
# ============================================================

print("=" * 70)
print("GREENHOUSE ML ANOMALY PREDICTION")
print("=" * 70)

print("\nLoading ML model...")

model = load(MODEL_PATH)

print("Model loaded successfully!")


# ============================================================
# SENSOR DATA
# ============================================================

sensor_data = {
    "temperature": 34.77,
    "humidity": 56.43,
    "co2": 432.08,
    "light": 836.14,
    "voc": 176.01
}


# ============================================================
# PREPARE DATA
# ============================================================

input_data = pd.DataFrame(
    [sensor_data],
    columns=FEATURES
)


# ============================================================
# ML PREDICTION
# ============================================================

prediction = model.predict(input_data)[0]

anomaly_score = model.decision_function(input_data)[0]


# ============================================================
# RESULT
# ============================================================

if prediction == -1:

    status = "ANOMALY"

else:

    status = "NORMAL"


print("\nSensor Data:")
print("-" * 70)

for feature in FEATURES:

    print(
        f"{feature:<15}: "
        f"{sensor_data[feature]}"
    )


print("\nML Prediction:")
print("-" * 70)

print(f"Status         : {status}")
print(f"Anomaly Score  : {anomaly_score:.4f}")


print("\n" + "=" * 70)
print("PREDICTION COMPLETED")
print("=" * 70)
import os
import pymysql
import pandas as pd

from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import Pipeline
from joblib import dump


# ============================================================
# MYSQL CONFIGURATION
# ============================================================

MYSQL_HOST = "localhost"
MYSQL_PORT = 3307
MYSQL_USER = "greenhouse"
MYSQL_PASSWORD = "greenhouse123"
MYSQL_DATABASE = "greenhouse_db"


# ============================================================
# MODEL CONFIGURATION
# ============================================================

MODEL_DIR = "ml/models"
MODEL_PATH = os.path.join(MODEL_DIR, "greenhouse_anomaly_model.joblib")

FEATURES = [
    "temperature",
    "humidity",
    "co2",
    "light",
    "voc"
]


# ============================================================
# CREATE MODEL DIRECTORY
# ============================================================

os.makedirs(MODEL_DIR, exist_ok=True)


# ============================================================
# CONNECT TO MYSQL
# ============================================================

print("=" * 70)
print("GREENHOUSE ML MODEL TRAINING")
print("=" * 70)

print("\nConnecting to MySQL...")

connection = pymysql.connect(
    host=MYSQL_HOST,
    port=MYSQL_PORT,
    user=MYSQL_USER,
    password=MYSQL_PASSWORD,
    database=MYSQL_DATABASE
)

print("Connected to MySQL successfully!")


# ============================================================
# LOAD SENSOR DATA
# ============================================================

query = """
SELECT
    timestamp,
    zone,
    temperature,
    humidity,
    co2,
    light,
    voc
FROM sensor_readings
WHERE
    temperature IS NOT NULL
    AND humidity IS NOT NULL
    AND co2 IS NOT NULL
    AND light IS NOT NULL
    AND voc IS NOT NULL
ORDER BY timestamp
"""

print("\nLoading sensor data from MySQL...")

df = pd.read_sql(query, connection)

connection.close()

print(f"Total records loaded: {len(df)}")


# ============================================================
# CHECK DATA
# ============================================================

if df.empty:

    raise ValueError(
        "No valid sensor data found in MySQL."
    )


print("\nDataset preview:")
print(df.head())


print("\nMissing values:")
print(df[FEATURES].isnull().sum())


# ============================================================
# PREPARE FEATURES
# ============================================================

X = df[FEATURES].copy()

# Convert all feature columns to numeric
for column in FEATURES:

    X[column] = pd.to_numeric(
        X[column],
        errors="coerce"
    )


# Remove invalid rows
X = X.dropna()


print("\nValid training records:", len(X))


if len(X) < 100:

    raise ValueError(
        "Not enough valid records for ML training."
    )


# ============================================================
# BUILD ML PIPELINE
# ============================================================

model = Pipeline(
    steps=[
        (
            "scaler",
            StandardScaler()
        ),

        (
            "isolation_forest",
            IsolationForest(
                n_estimators=200,
                contamination=0.05,
                random_state=42,
                n_jobs=-1
            )
        )
    ]
)


# ============================================================
# TRAIN MODEL
# ============================================================

print("\nTraining Isolation Forest model...")

model.fit(X)

print("Model training completed!")


# ============================================================
# PREDICTIONS ON TRAINING DATA
# ============================================================

predictions = model.predict(X)


normal_count = (predictions == 1).sum()
anomaly_count = (predictions == -1).sum()


print("\nTraining results:")
print(f"Normal records   : {normal_count}")
print(f"Anomaly records  : {anomaly_count}")


anomaly_percentage = (
    anomaly_count / len(predictions)
) * 100


print(
    f"Anomaly percentage: "
    f"{anomaly_percentage:.2f}%"
)


# ============================================================
# SAVE MODEL
# ============================================================

dump(
    model,
    MODEL_PATH
)


print("\nModel saved successfully!")

print(
    f"Model path: {MODEL_PATH}"
)


# ============================================================
# COMPLETE
# ============================================================

print("\n" + "=" * 70)
print("ML TRAINING COMPLETED SUCCESSFULLY")
print("=" * 70)
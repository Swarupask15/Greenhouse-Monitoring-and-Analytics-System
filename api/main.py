from fastapi import FastAPI, HTTPException
import pymysql
import joblib
import pandas as pd
import os


# ============================================================
# FASTAPI APPLICATION
# ============================================================

app = FastAPI(
    title="Greenhouse Monitoring API",
    description="REST API for real-time greenhouse monitoring data",
    version="1.0.0"
)


# ============================================================
# MYSQL CONFIGURATION
# ============================================================

MYSQL_HOST = "localhost"
MYSQL_PORT = 3307
MYSQL_USER = "greenhouse"
MYSQL_PASSWORD = "greenhouse123"
MYSQL_DATABASE = "greenhouse_db"


# ============================================================
# ML MODEL CONFIGURATION
# ============================================================

MODEL_PATH = os.path.join(
    os.path.dirname(os.path.dirname(__file__)),
    "ml",
    "models",
    "greenhouse_anomaly_model.joblib"
)


# ============================================================
# LOAD ML MODEL
# ============================================================

try:

    model = joblib.load(MODEL_PATH)

    print("=" * 70)
    print("ML ANOMALY MODEL LOADED SUCCESSFULLY")
    print("=" * 70)
    print(f"Model: {MODEL_PATH}")

except Exception as e:

    model = None

    print("=" * 70)
    print("WARNING: ML MODEL COULD NOT BE LOADED")
    print("=" * 70)
    print(f"Error: {e}")


# ============================================================
# MYSQL CONNECTION
# ============================================================

def get_connection():

    return pymysql.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        cursorclass=pymysql.cursors.DictCursor
    )


# ============================================================
# ROOT ENDPOINT
# ============================================================

@app.get("/")
def root():

    return {
        "message": "Greenhouse Monitoring API is running",
        "version": "1.0.0"
    }


# ============================================================
# HEALTH CHECK
# ============================================================

@app.get("/health")
def health_check():

    try:

        connection = get_connection()

        connection.close()

        return {
            "status": "healthy",
            "mysql": "connected",
            "ml_model": "loaded" if model is not None else "not loaded"
        }

    except Exception as e:

        return {
            "status": "unhealthy",
            "mysql": "disconnected",
            "ml_model": "loaded" if model is not None else "not loaded",
            "error": str(e)
        }


# ============================================================
# GET LATEST SENSOR READING
# ============================================================

@app.get("/latest-reading")
def latest_reading():

    connection = get_connection()

    cursor = connection.cursor()

    cursor.execute("""
        SELECT
            id,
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
        FROM sensor_readings
        ORDER BY id DESC
        LIMIT 1
    """)

    result = cursor.fetchone()

    cursor.close()
    connection.close()

    if result is None:

        raise HTTPException(
            status_code=404,
            detail="No sensor readings found"
        )

    return result


# ============================================================
# GET RECENT SENSOR READINGS
# ============================================================

@app.get("/sensor-readings")
def sensor_readings(limit: int = 20):

    if limit < 1 or limit > 1000:

        raise HTTPException(
            status_code=400,
            detail="Limit must be between 1 and 1000"
        )

    connection = get_connection()

    cursor = connection.cursor()

    cursor.execute("""
        SELECT
            id,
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
        FROM sensor_readings
        ORDER BY id DESC
        LIMIT %s
    """, (limit,))

    results = cursor.fetchall()

    cursor.close()
    connection.close()

    return {
        "count": len(results),
        "data": results
    }


# ============================================================
# GET READINGS FOR A PARTICULAR ZONE
# ============================================================

@app.get("/sensor-readings/zone/{zone}")
def readings_by_zone(zone: str, limit: int = 20):

    if limit < 1 or limit > 1000:

        raise HTTPException(
            status_code=400,
            detail="Limit must be between 1 and 1000"
        )

    connection = get_connection()

    cursor = connection.cursor()

    cursor.execute("""
        SELECT
            id,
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
        FROM sensor_readings
        WHERE zone = %s
        ORDER BY id DESC
        LIMIT %s
    """, (zone, limit))

    results = cursor.fetchall()

    cursor.close()
    connection.close()

    return {
        "zone": zone,
        "count": len(results),
        "data": results
    }


# ============================================================
# GET ALERTS
# ============================================================

@app.get("/alerts")
def alerts(limit: int = 20):

    if limit < 1 or limit > 1000:

        raise HTTPException(
            status_code=400,
            detail="Limit must be between 1 and 1000"
        )

    connection = get_connection()

    cursor = connection.cursor()

    cursor.execute("""
        SELECT
            id,
            timestamp,
            zone,
            parameter,
            value,
            message
        FROM alerts
        ORDER BY id DESC
        LIMIT %s
    """, (limit,))

    results = cursor.fetchall()

    cursor.close()
    connection.close()

    return {
        "count": len(results),
        "data": results
    }


# ============================================================
# GET ALERTS FOR A PARTICULAR ZONE
# ============================================================

@app.get("/alerts/zone/{zone}")
def alerts_by_zone(zone: str, limit: int = 20):

    if limit < 1 or limit > 1000:

        raise HTTPException(
            status_code=400,
            detail="Limit must be between 1 and 1000"
        )

    connection = get_connection()

    cursor = connection.cursor()

    cursor.execute("""
        SELECT
            id,
            timestamp,
            zone,
            parameter,
            value,
            message
        FROM alerts
        WHERE zone = %s
        ORDER BY id DESC
        LIMIT %s
    """, (zone, limit))

    results = cursor.fetchall()

    cursor.close()
    connection.close()

    return {
        "zone": zone,
        "count": len(results),
        "data": results
    }


# ============================================================
# GET SENSOR COUNT
# ============================================================

@app.get("/stats")
def statistics():

    connection = get_connection()

    cursor = connection.cursor()

    cursor.execute("""
        SELECT COUNT(*) AS total_sensor_readings
        FROM sensor_readings
    """)

    sensor_count = cursor.fetchone()

    cursor.execute("""
        SELECT COUNT(*) AS total_alerts
        FROM alerts
    """)

    alert_count = cursor.fetchone()

    cursor.close()
    connection.close()

    return {
        "total_sensor_readings": sensor_count["total_sensor_readings"],
        "total_alerts": alert_count["total_alerts"]
    }


# ============================================================
# ML ANOMALY DETECTION
# ============================================================

@app.get("/ml/anomalies")
def ml_anomalies(limit: int = 20):

    if limit < 1 or limit > 1000:

        raise HTTPException(
            status_code=400,
            detail="Limit must be between 1 and 1000"
        )

    if model is None:

        raise HTTPException(
            status_code=500,
            detail="ML model is not loaded"
        )

    connection = get_connection()

    cursor = connection.cursor()

    cursor.execute("""
        SELECT
            id,
            timestamp,
            zone,
            temperature,
            humidity,
            co2,
            light,
            voc
        FROM sensor_readings
        ORDER BY id DESC
        LIMIT %s
    """, (limit,))

    results = cursor.fetchall()

    cursor.close()
    connection.close()

    if not results:

        return {
            "count": 0,
            "data": []
        }

    # Convert MySQL data to DataFrame

    df = pd.DataFrame(results)


    # Features used during ML training

    features = [
        "temperature",
        "humidity",
        "co2",
        "light",
        "voc"
    ]


    # ML prediction

    predictions = model.predict(
        df[features]
    )


    # Add prediction to dataframe

    df["ml_prediction"] = predictions


    # Convert prediction into readable status

    df["ml_status"] = df["ml_prediction"].map({
        1: "Normal",
        -1: "Anomaly"
    })


    # Keep only anomalies

    anomalies = df[
        df["ml_prediction"] == -1
    ]


    return {
        "count": len(anomalies),
        "data": anomalies.to_dict(
            orient="records"
        )
    }


# ============================================================
# ML PREDICTION FOR LATEST READINGS
# ============================================================

@app.get("/ml/latest")
def ml_latest():

    if model is None:

        raise HTTPException(
            status_code=500,
            detail="ML model is not loaded"
        )

    connection = get_connection()

    cursor = connection.cursor()

    cursor.execute("""
        SELECT
            id,
            timestamp,
            zone,
            temperature,
            humidity,
            co2,
            light,
            voc
        FROM sensor_readings
        ORDER BY id DESC
        LIMIT 1
    """)

    result = cursor.fetchone()

    cursor.close()
    connection.close()

    if result is None:

        raise HTTPException(
            status_code=404,
            detail="No sensor readings found"
        )


    # Create dataframe

    df = pd.DataFrame([result])


    # ML features

    features = [
        "temperature",
        "humidity",
        "co2",
        "light",
        "voc"
    ]


    # Predict

    prediction = model.predict(
        df[features]
    )[0]


    # Convert prediction

    status = "Anomaly" if prediction == -1 else "Normal"


    return {
        "id": result["id"],
        "timestamp": result["timestamp"],
        "zone": result["zone"],
        "temperature": result["temperature"],
        "humidity": result["humidity"],
        "co2": result["co2"],
        "light": result["light"],
        "voc": result["voc"],
        "ml_prediction": int(prediction),
        "ml_status": status
    }
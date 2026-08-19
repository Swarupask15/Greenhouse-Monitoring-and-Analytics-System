import streamlit as st
import requests
import pandas as pd
import time

# ============================================================
# CONFIGURATION
# ============================================================

API_URL = "http://127.0.0.1:8000"

st.set_page_config(
    page_title="Greenhouse Monitoring",
    page_icon="🌱",
    layout="wide"
)

# ============================================================
# API FUNCTIONS
# ============================================================

def get_api(endpoint):
    try:
        response = requests.get(
            f"{API_URL}{endpoint}",
            timeout=5
        )

        response.raise_for_status()

        return response.json()

    except Exception as e:
        st.error(f"API Error: {e}")
        return None


# ============================================================
# TITLE
# ============================================================

st.title("🌱 Greenhouse Monitoring Dashboard")

st.caption(
    "Real-Time IoT Monitoring | Kafka | PySpark | MySQL | FastAPI | ML"
)

# ============================================================
# SYSTEM HEALTH
# ============================================================

health = get_api("/health")

if health:

    if health.get("status") == "healthy":
        st.success("🟢 System Healthy")
    else:
        st.error("🔴 System Unhealthy")

# ============================================================
# STATISTICS
# ============================================================

stats = get_api("/stats")

if stats:

    col1, col2 = st.columns(2)

    with col1:
        st.metric(
            "Total Sensor Readings",
            f"{stats['total_sensor_readings']:,}"
        )

    with col2:
        st.metric(
            "Total Alerts",
            f"{stats['total_alerts']:,}"
        )

# ============================================================
# LATEST SENSOR READING
# ============================================================

st.subheader("📡 Latest Sensor Reading")

latest = get_api("/latest-reading")

if latest:

    col1, col2, col3, col4, col5 = st.columns(5)

    with col1:
        st.metric(
            "🌡 Temperature",
            f"{latest['temperature']:.2f} °C"
        )

    with col2:
        st.metric(
            "💧 Humidity",
            f"{latest['humidity']:.2f} %"
        )

    with col3:
        st.metric(
            "🫧 CO₂",
            f"{latest['co2']:.2f}"
        )

    with col4:
        st.metric(
            "💡 Light",
            f"{latest['light']:.2f}"
        )

    with col5:
        st.metric(
            "🧪 VOC",
            f"{latest['voc']:.2f}"
        )

    st.write(
        f"**Zone:** {latest['zone']}  |  "
        f"**Timestamp:** {latest['timestamp']}"
    )

# ============================================================
# SENSOR DATA
# ============================================================

st.subheader("📊 Recent Sensor Readings")

sensor_data = get_api("/sensor-readings?limit=50")

if sensor_data:

    df = pd.DataFrame(sensor_data["data"])

    if not df.empty:

        display_columns = [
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
            "voc_status"
        ]

        st.dataframe(
            df[display_columns],
            use_container_width=True
        )

# ============================================================
# ALERTS
# ============================================================

st.subheader("🚨 Recent Alerts")

alerts = get_api("/alerts?limit=20")

if alerts:

    alerts_df = pd.DataFrame(alerts["data"])

    if not alerts_df.empty:

        st.dataframe(
            alerts_df,
            use_container_width=True
        )

# ============================================================
# ML ANOMALIES
# ============================================================

st.subheader("🤖 ML Anomaly Detection")

ml_data = get_api("/ml/anomalies?limit=100")

if ml_data:

    st.write(
        f"Detected anomalies: **{ml_data['count']}**"
    )

    if ml_data["data"]:

        ml_df = pd.DataFrame(ml_data["data"])

        st.dataframe(
            ml_df,
            use_container_width=True
        )

    else:

        st.success(
            "No ML anomalies detected in the latest readings."
        )

# ============================================================
# AUTO REFRESH
# ============================================================

time.sleep(1)

st.rerun()
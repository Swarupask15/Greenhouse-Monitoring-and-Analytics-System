import streamlit as st
import requests
import pandas as pd
import time

# ============================================================
# PAGE CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="Greenhouse Monitoring Dashboard",
    page_icon="🌱",
    layout="wide"
)

# ============================================================
# FASTAPI CONFIGURATION
# ============================================================

API_URL = "http://127.0.0.1:8000"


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
        return None


# ============================================================
# HEADER
# ============================================================

st.title("🌱 Greenhouse Monitoring Dashboard")

st.caption(
    "Real-Time IoT Monitoring | Kafka | PySpark | MySQL | FastAPI | ML"
)


# ============================================================
# SYSTEM HEALTH
# ============================================================

health = get_api("/health")

if health and health.get("status") == "healthy":

    st.success(
        "🟢 System Healthy"
    )

else:

    st.error(
        "🔴 System Unhealthy - Check FastAPI/MySQL"
    )


# ============================================================
# STATISTICS
# ============================================================

stats = get_api("/stats")

if stats:

    col1, col2 = st.columns(2)

    with col1:
        st.metric(
            "Total Sensor Readings",
            f"{stats.get('total_sensor_readings', 0):,}"
        )

    with col2:
        st.metric(
            "Total Alerts",
            f"{stats.get('total_alerts', 0):,}"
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
            "🌡️ Temperature",
            f"{latest['temperature']} °C"
        )

    with col2:
        st.metric(
            "💧 Humidity",
            f"{latest['humidity']} %"
        )

    with col3:
        st.metric(
            "🫧 CO₂",
            f"{latest['co2']}"
        )

    with col4:
        st.metric(
            "💡 Light",
            f"{latest['light']}"
        )

    with col5:
        st.metric(
            "🧪 VOC",
            f"{latest['voc']}"
        )

    st.write(
        f"**Zone:** {latest['zone']} | "
        f"**Timestamp:** {latest['timestamp']}"
    )

else:

    st.warning("No sensor data available.")


# ============================================================
# RECENT SENSOR READINGS
# ============================================================

st.subheader("📊 Recent Sensor Readings")

readings = get_api("/sensor-readings?limit=50")

if readings:

    df = pd.DataFrame(
        readings["data"]
    )

    if not df.empty:

        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True
        )

else:

    st.warning("Unable to load sensor readings.")


# ============================================================
# SENSOR TREND
# ============================================================

if readings:

    df = pd.DataFrame(
        readings["data"]
    )

    if not df.empty:

        st.subheader("📈 Sensor Trends")

        df["timestamp"] = pd.to_datetime(
            df["timestamp"]
        )

        df = df.sort_values(
            "timestamp"
        )

        # Temperature

        st.write("### 🌡️ Temperature")

        temperature_chart = df[
            ["timestamp", "temperature"]
        ].set_index("timestamp")

        st.line_chart(
            temperature_chart
        )

        # Humidity

        st.write("### 💧 Humidity")

        humidity_chart = df[
            ["timestamp", "humidity"]
        ].set_index("timestamp")

        st.line_chart(
            humidity_chart
        )

        # CO2

        st.write("### 🫧 CO₂")

        co2_chart = df[
            ["timestamp", "co2"]
        ].set_index("timestamp")

        st.line_chart(
            co2_chart
        )


# ============================================================
# ALERTS
# ============================================================

st.subheader("🚨 Recent Alerts")

alerts = get_api("/alerts?limit=20")

if alerts:

    alerts_df = pd.DataFrame(
        alerts["data"]
    )

    if not alerts_df.empty:

        st.dataframe(
            alerts_df,
            use_container_width=True,
            hide_index=True
        )

    else:

        st.success(
            "No alerts detected."
        )

else:

    st.warning(
        "Unable to load alerts."
    )


# ============================================================
# ML ANOMALIES
# ============================================================

st.subheader("🤖 ML Anomaly Detection")

ml_result = get_api("/ml/anomalies?limit=50")

if ml_result:

    anomaly_df = pd.DataFrame(
        ml_result.get("data", [])
    )

    if not anomaly_df.empty:

        st.error(
            f"⚠️ {len(anomaly_df)} ML anomalies detected"
        )

        st.dataframe(
            anomaly_df,
            use_container_width=True,
            hide_index=True
        )

    else:

        st.success(
            "✅ No ML anomalies detected in recent readings."
        )

else:

    st.info(
        "ML anomaly information unavailable."
    )


# ============================================================
# REFRESH
# ============================================================

st.divider()

if st.button("🔄 Refresh Dashboard"):

    st.rerun()

st.caption(
    "Dashboard automatically refreshes every 5 seconds."
)

time.sleep(5)

st.rerun()
import streamlit as st
import requests
import pandas as pd
import time


# ============================================================
# CONFIGURATION
# ============================================================

API_URL = "http://127.0.0.1:8000"


# ============================================================
# PAGE CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="Greenhouse Monitoring Dashboard",
    page_icon="🌱",
    layout="wide"
)


# ============================================================
# TITLE
# ============================================================

st.title("🌱 Greenhouse Real-Time Monitoring Dashboard")

st.caption(
    "Kafka → PySpark → MySQL → FastAPI → Streamlit"
)


# ============================================================
# API FUNCTIONS
# ============================================================

def get_data(endpoint):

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
# GET LATEST READING
# ============================================================

latest = get_data("/latest-reading")


if latest:

    st.subheader("📡 Latest Sensor Reading")

    # --------------------------------------------------------
    # Handle API response
    # --------------------------------------------------------

    if isinstance(latest, dict):

        data = latest

    elif isinstance(latest, list) and len(latest) > 0:

        data = latest[0]

    else:

        data = None


    if data:

        # ----------------------------------------------------
        # Metrics
        # ----------------------------------------------------

        col1, col2, col3, col4, col5 = st.columns(5)

        col1.metric(
            "🌡 Temperature",
            f"{data.get('temperature', 'N/A')} °C"
        )

        col2.metric(
            "💧 Humidity",
            f"{data.get('humidity', 'N/A')} %"
        )

        col3.metric(
            "🫧 CO₂",
            f"{data.get('co2', 'N/A')} ppm"
        )

        col4.metric(
            "💡 Light",
            f"{data.get('light', 'N/A')} lux"
        )

        col5.metric(
            "🧪 VOC",
            f"{data.get('voc', 'N/A')} ppb"
        )

        st.write(
            f"**Zone:** {data.get('zone', 'N/A')}"
        )

        st.write(
            f"**Timestamp:** {data.get('timestamp', 'N/A')}"
        )


# ============================================================
# SENSOR DATA
# ============================================================

st.divider()

st.subheader("📊 Recent Sensor Readings")


readings = get_data("/sensor-readings?limit=50")


if readings:

    if isinstance(readings, dict):

        # Some APIs return {"data": [...]}
        if "data" in readings:
            readings = readings["data"]

        elif "readings" in readings:
            readings = readings["readings"]

        else:
            readings = [readings]


    if isinstance(readings, list) and len(readings) > 0:

        df = pd.DataFrame(readings)

        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True
        )

    else:

        st.warning("No sensor readings available.")


# ============================================================
# TEMPERATURE CHART
# ============================================================

if readings and isinstance(readings, list):

    df = pd.DataFrame(readings)

    if not df.empty and "temperature" in df.columns:

        st.divider()

        st.subheader("🌡 Temperature Trend")

        chart_data = df.copy()

        if "timestamp" in chart_data.columns:

            chart_data["timestamp"] = pd.to_datetime(
                chart_data["timestamp"],
                errors="coerce"
            )

            chart_data = chart_data.sort_values("timestamp")

            chart_data = chart_data.set_index("timestamp")

            st.line_chart(
                chart_data["temperature"]
            )


# ============================================================
# HUMIDITY CHART
# ============================================================

if readings and isinstance(readings, list):

    df = pd.DataFrame(readings)

    if not df.empty and "humidity" in df.columns:

        st.divider()

        st.subheader("💧 Humidity Trend")

        chart_data = df.copy()

        if "timestamp" in chart_data.columns:

            chart_data["timestamp"] = pd.to_datetime(
                chart_data["timestamp"],
                errors="coerce"
            )

            chart_data = chart_data.sort_values("timestamp")

            chart_data = chart_data.set_index("timestamp")

            st.line_chart(
                chart_data["humidity"]
            )


# ============================================================
# CO2 CHART
# ============================================================

if readings and isinstance(readings, list):

    df = pd.DataFrame(readings)

    if not df.empty and "co2" in df.columns:

        st.divider()

        st.subheader("🫧 CO₂ Trend")

        chart_data = df.copy()

        if "timestamp" in chart_data.columns:

            chart_data["timestamp"] = pd.to_datetime(
                chart_data["timestamp"],
                errors="coerce"
            )

            chart_data = chart_data.sort_values("timestamp")

            chart_data = chart_data.set_index("timestamp")

            st.line_chart(
                chart_data["co2"]
            )


# ============================================================
# ALERTS
# ============================================================

st.divider()

st.subheader("🚨 Recent Alerts")


alerts = get_data("/alerts?limit=20")


if alerts:

    if isinstance(alerts, dict):

        if "data" in alerts:
            alerts = alerts["data"]

        elif "alerts" in alerts:
            alerts = alerts["alerts"]

        else:
            alerts = [alerts]


    if isinstance(alerts, list) and len(alerts) > 0:

        alert_df = pd.DataFrame(alerts)

        st.dataframe(
            alert_df,
            use_container_width=True,
            hide_index=True
        )

    else:

        st.success("No alerts found.")


# ============================================================
# AUTO REFRESH
# ============================================================

st.divider()

st.caption(
    "Dashboard automatically refreshes every 5 seconds."
)

time.sleep(5)

st.rerun()
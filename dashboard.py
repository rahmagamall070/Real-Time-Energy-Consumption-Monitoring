
import time
import pandas as pd
import psycopg2
import streamlit as st

# Page configuration
st.set_page_config(page_title="Smart Energy Meter Monitor", layout="wide")
st.title("⚡ Real-Time Energy Consumption Monitoring Dashboard")


# Connect to PostgreSQL and fetch latest data
def get_data():
    conn = psycopg2.connect(
        host="localhost",
        database="energy_db",
        user="postgres",
        password="admin123",
    )
    df_consumption = pd.read_sql(
        "SELECT * FROM device_consumption ORDER BY id DESC LIMIT 100", conn
    )
    df_alerts = pd.read_sql(
        "SELECT * FROM power_alerts ORDER BY id DESC LIMIT 10", conn
    )
    conn.close()
    return df_consumption, df_alerts


placeholder = st.empty()

# Real-time auto-refresh loop (every 3 seconds)
while True:
    try:
        df_cons, df_alerts = get_data()

        with placeholder.container():
            # Top Row: KPI Metrics
            kpi1, kpi2, kpi3 = st.columns(3)

            total_power = (
                round(df_cons["total_kwh"].sum(), 2) if not df_cons.empty else 0.0
            )
            top_device = (
                df_cons.groupby("device_name")["total_kwh"].sum().idxmax()
                if not df_cons.empty
                else "N/A"
            )
            alerts_count = len(df_alerts)

            kpi1.metric(
                label="🔋 Total Recorded Consumption (kWh)",
                value=f"{total_power} kWh",
            )
            kpi2.metric(label="🔥 Highest Consuming Device", value=top_device)
            kpi3.metric(label="🚨 Total Alerts Recorded", value=alerts_count)

            st.divider()

            # Second Row: Bar Chart & Alerts Table
            col1, col2 = st.columns(2)

            with col1:
                st.subheader("📊 Energy Consumption by Device (kWh)")
                if not df_cons.empty:
                    chart_data = df_cons.groupby("device_name")["total_kwh"].sum()
                    st.bar_chart(chart_data)
                else:
                    st.info(
                        "⏳ Database connected! Waiting for data stream from Spark..."
                    )

            with col2:
                st.subheader("🚨 Sudden Power Spike Alerts")
                if not df_alerts.empty:
                    st.dataframe(df_alerts, use_container_width=True)
                else:
                    st.success("✅ All devices are operating within normal limits")

    except Exception as e:
        st.error(f"Database Connection Error: {e}")

    time.sleep(3)

"""Real-Time Factory IoT Telemetry & Airflow KPI Dashboard."""

import os
import time
from typing import Tuple

import pandas as pd
import plotly.express as px
import pymysql
import streamlit as st

st.set_page_config(
    page_title="Factory IoT Real-Time Pipeline",
    page_icon="🏭",
    layout="wide",
)


def get_connection() -> pymysql.connections.Connection:
    """Connect to the MySQL IoT warehouse."""
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "mysql"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "iot_user"),
        password=os.getenv("MYSQL_PASSWORD", "iot_pass"),
        database=os.getenv("MYSQL_DATABASE", "iot_factory"),
        cursorclass=pymysql.cursors.DictCursor,
    )


def fetch_dashboard_data(
    window_minutes: int,
    selected_machines: Tuple[str, ...],
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Query latest machine statuses, time-series telemetry, hourly KPIs, and alerts."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT machine_id, machine_name, machine_type, factory_zone FROM machines ORDER BY machine_id"
            )
            machines_df = pd.DataFrame(cursor.fetchall())

            cursor.execute(
                """
                SELECT r.machine_id, m.machine_name, m.factory_zone,
                       r.temperature, r.humidity, r.machine_speed,
                       r.vibration, r.machine_status, r.health_score,
                       r.is_anomaly, r.anomaly_reason, r.event_timestamp
                FROM sensor_readings_raw r
                INNER JOIN (
                    SELECT machine_id, MAX(id) AS max_id
                    FROM sensor_readings_raw
                    GROUP BY machine_id
                ) latest ON r.id = latest.max_id
                INNER JOIN machines m ON r.machine_id = m.machine_id
                ORDER BY r.machine_id
                """
            )
            latest_df = pd.DataFrame(cursor.fetchall())

            placeholders = ", ".join(["%s"] * len(selected_machines)) if selected_machines else "'MCH-001'"
            params = [window_minutes, *selected_machines] if selected_machines else [window_minutes]
            cursor.execute(
                f"""
                SELECT machine_id, temperature, humidity, machine_speed,
                       vibration, machine_status, health_score, is_anomaly, event_timestamp
                FROM sensor_readings_raw
                WHERE event_timestamp >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s MINUTE)
                  AND machine_id IN ({placeholders})
                ORDER BY event_timestamp ASC
                LIMIT 2000
                """,
                params,
            )
            series_df = pd.DataFrame(cursor.fetchall())

            cursor.execute(
                """
                SELECT metric_hour, machine_id, avg_temperature, max_temperature,
                       avg_humidity, avg_speed, avg_vibration, max_vibration,
                       reading_count, anomaly_count, uptime_pct
                FROM machine_hourly_metrics
                ORDER BY metric_hour DESC, machine_id ASC
                LIMIT 25
                """
            )
            hourly_df = pd.DataFrame(cursor.fetchall())

            cursor.execute(
                """
                SELECT machine_id, alert_type, severity, metric_value,
                       threshold_value, message, status, created_at, resolved_at
                FROM machine_alerts
                ORDER BY created_at DESC
                LIMIT 20
                """
            )
            alerts_df = pd.DataFrame(cursor.fetchall())

        return machines_df, latest_df, series_df, hourly_df, alerts_df
    finally:
        conn.close()


def render_status_badge(status: str) -> str:
    """Return a colored emoji badge for machine status."""
    palette = {
        "RUNNING": "🟢 RUNNING",
        "IDLE": "🟡 IDLE",
        "WARNING": "🟠 WARNING",
        "CRITICAL": "🔴 CRITICAL",
        "MAINTENANCE": "🔵 MAINTENANCE",
    }
    return palette.get(status, f"⚪ {status}")


def main() -> None:
    st.title("🏭 Real-Time Factory IoT Data Engineering Pipeline")
    st.caption("Apache Kafka + Python Stream Processor + Apache Airflow + MySQL + Streamlit")

    with st.sidebar:
        st.header("Pipeline Controls")
        auto_refresh = st.toggle("Live Auto-Refresh", value=True)
        refresh_sec = st.slider("Refresh Interval (sec)", min_value=2, max_value=15, value=3)
        window_minutes = st.selectbox(
            "Telemetry Window",
            options=[5, 15, 30, 60],
            index=1,
            format_func=lambda m: f"Last {m} minutes",
        )
        st.divider()
        st.markdown(
            "**Quick Links**\n"
            "- Kafka UI: `http://localhost:8082`\n"
            "- Airflow UI: `http://localhost:8080` (`admin` / `admin`)\n"
            "- MySQL Port: `localhost:3307` (`iot_factory`)"
        )

    try:
        machines_df, latest_df, series_df, hourly_df, alerts_df = fetch_dashboard_data(
            window_minutes=window_minutes,
            selected_machines=("MCH-001", "MCH-002", "MCH-003", "MCH-004", "MCH-005"),
        )
    except pymysql.MySQLError as exc:
        st.warning(f"Waiting for MySQL warehouse connection: {exc}")
        if auto_refresh:
            time.sleep(refresh_sec)
            st.rerun()
        return

    all_machine_ids = (
        tuple(machines_df["machine_id"].tolist())
        if not machines_df.empty
        else ("MCH-001", "MCH-002", "MCH-003", "MCH-004", "MCH-005")
    )
    selected_machines = tuple(
        st.sidebar.multiselect(
            "Filter Machines",
            options=list(all_machine_ids),
            default=list(all_machine_ids),
        )
    )

    if selected_machines and not series_df.empty:
        series_df = series_df[series_df["machine_id"].isin(selected_machines)]
    if selected_machines and not latest_df.empty:
        latest_df = latest_df[latest_df["machine_id"].isin(selected_machines)]

    if latest_df.empty:
        st.info("Pipeline is starting up. Waiting for Kafka producer & consumer to ingest first readings...")
        if auto_refresh:
            time.sleep(refresh_sec)
            st.rerun()
        return

    open_alerts = (
        int((alerts_df["status"] == "OPEN").sum()) if not alerts_df.empty else 0
    )
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Active Machines", f"{len(latest_df)} / {len(machines_df)}")
    k2.metric("Avg Temperature", f"{latest_df['temperature'].astype(float).mean():.1f} °C")
    k3.metric("Avg Vibration", f"{latest_df['vibration'].astype(float).mean():.2f} mm/s")
    k4.metric("Fleet Health Score", f"{latest_df['health_score'].astype(float).mean():.1f} / 100")
    k5.metric("Open Alerts", open_alerts)

    st.subheader("Live Machine Floor Status")
    cols = st.columns(len(latest_df))
    for idx, (_, row) in enumerate(latest_df.iterrows()):
        with cols[idx]:
            st.markdown(f"**{row['machine_id']}**")
            st.caption(f"{row['machine_name']} • {row['factory_zone']}")
            st.markdown(render_status_badge(row["machine_status"]))
            st.metric("Temp", f"{float(row['temperature']):.1f} °C")
            st.metric("Speed", f"{float(row['machine_speed']):.0f} RPM")
            st.metric("Vibration", f"{float(row['vibration']):.2f} mm/s")
            st.metric("Humidity", f"{float(row['humidity']):.1f} %")
            st.progress(min(100, max(0, int(float(row["health_score"])))), text=f"Health: {float(row['health_score']):.0f}%")

    if not series_df.empty:
        st.subheader(f"Real-Time Sensor Streams (Last {window_minutes} min)")
        c1, c2 = st.columns(2)
        with c1:
            fig_temp = px.line(
                series_df,
                x="event_timestamp",
                y="temperature",
                color="machine_id",
                title="Machine Temperature (°C)",
            )
            fig_temp.update_layout(height=320, margin=dict(l=10, r=10, t=40, b=10))
            st.plotly_chart(fig_temp, use_container_width=True)

            fig_speed = px.line(
                series_df,
                x="event_timestamp",
                y="machine_speed",
                color="machine_id",
                title="Machine Speed (RPM)",
            )
            fig_speed.update_layout(height=320, margin=dict(l=10, r=10, t=40, b=10))
            st.plotly_chart(fig_speed, use_container_width=True)

        with c2:
            fig_vib = px.line(
                series_df,
                x="event_timestamp",
                y="vibration",
                color="machine_id",
                title="Vibration (mm/s)",
            )
            fig_vib.update_layout(height=320, margin=dict(l=10, r=10, t=40, b=10))
            st.plotly_chart(fig_vib, use_container_width=True)

            fig_hum = px.line(
                series_df,
                x="event_timestamp",
                y="humidity",
                color="machine_id",
                title="Ambient Humidity (%)",
            )
            fig_hum.update_layout(height=320, margin=dict(l=10, r=10, t=40, b=10))
            st.plotly_chart(fig_hum, use_container_width=True)

    tab_alerts, tab_hourly = st.tabs(["🚨 Machine Alerts Log", "⏱️ Airflow Hourly KPIs"])
    with tab_alerts:
        if alerts_df.empty:
            st.success("No alerts recorded yet.")
        else:
            st.dataframe(alerts_df, use_container_width=True, hide_index=True)

    with tab_hourly:
        if hourly_df.empty:
            st.info(
                "Hourly metrics table is empty until `iot_hourly_aggregation_dag` runs in Apache Airflow "
                "(scheduled every 5 minutes, or trigger manually in Airflow UI)."
            )
        else:
            st.dataframe(hourly_df, use_container_width=True, hide_index=True)

    if auto_refresh:
        time.sleep(refresh_sec)
        st.rerun()


if __name__ == "__main__":
    main()

"""Airflow DAG for hourly IoT telemetry aggregation into MySQL KPIs."""

from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator

from db_utils import get_mysql_connection

logger = logging.getLogger(__name__)

AGGREGATE_HOURLY_SQL = """
INSERT INTO machine_hourly_metrics (
    metric_hour,
    machine_id,
    avg_temperature,
    max_temperature,
    avg_humidity,
    avg_speed,
    avg_vibration,
    max_vibration,
    reading_count,
    anomaly_count,
    uptime_pct
)
SELECT
    DATE_FORMAT(event_timestamp, '%Y-%m-%d %H:00:00') AS metric_hour,
    machine_id,
    ROUND(AVG(temperature), 2) AS avg_temperature,
    ROUND(MAX(temperature), 2) AS max_temperature,
    ROUND(AVG(humidity), 2) AS avg_humidity,
    ROUND(AVG(machine_speed), 2) AS avg_speed,
    ROUND(AVG(vibration), 3) AS avg_vibration,
    ROUND(MAX(vibration), 3) AS max_vibration,
    COUNT(*) AS reading_count,
    SUM(is_anomaly) AS anomaly_count,
    ROUND(
        100.0 * SUM(CASE WHEN machine_status IN ('RUNNING', 'WARNING') THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) AS uptime_pct
FROM sensor_readings_raw
WHERE event_timestamp >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL 2 HOUR)
GROUP BY DATE_FORMAT(event_timestamp, '%Y-%m-%d %H:00:00'), machine_id
ON DUPLICATE KEY UPDATE
    avg_temperature = VALUES(avg_temperature),
    max_temperature = VALUES(max_temperature),
    avg_humidity = VALUES(avg_humidity),
    avg_speed = VALUES(avg_speed),
    avg_vibration = VALUES(avg_vibration),
    max_vibration = VALUES(max_vibration),
    reading_count = VALUES(reading_count),
    anomaly_count = VALUES(anomaly_count),
    uptime_pct = VALUES(uptime_pct);
"""


def validate_raw_ingestion(**_context) -> int:
    """Verify raw readings exist in the last 2 hours before aggregating."""
    conn = get_mysql_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*) AS cnt, COUNT(DISTINCT machine_id) AS machines
                FROM sensor_readings_raw
                WHERE event_timestamp >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL 2 HOUR)
                """
            )
            row = cursor.fetchone()
        count = int(row["cnt"])
        machines = int(row["machines"])
        logger.info("Found %d raw readings across %d machines in last 2 hours", count, machines)
        return count
    finally:
        conn.close()


def aggregate_hourly_metrics(**_context) -> int:
    """Upsert hourly machine KPIs into machine_hourly_metrics."""
    conn = get_mysql_connection()
    try:
        with conn.cursor() as cursor:
            affected = cursor.execute(AGGREGATE_HOURLY_SQL)
        conn.commit()
        logger.info("Upserted hourly metrics (%d rows affected)", affected)
        return affected
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def log_pipeline_summary(**_context) -> None:
    """Log latest aggregated metrics per machine for observability."""
    conn = get_mysql_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT machine_id, metric_hour, avg_temperature, avg_vibration,
                       reading_count, anomaly_count, uptime_pct
                FROM machine_hourly_metrics
                ORDER BY metric_hour DESC, machine_id ASC
                LIMIT 10
                """
            )
            rows = cursor.fetchall()
        for row in rows:
            logger.info(
                "KPI [%s | %s] avg_temp=%.2fC avg_vib=%.3fmm/s readings=%d anomalies=%d uptime=%.1f%%",
                row["metric_hour"],
                row["machine_id"],
                float(row["avg_temperature"]),
                float(row["avg_vibration"]),
                int(row["reading_count"]),
                int(row["anomaly_count"]),
                float(row["uptime_pct"]),
            )
    finally:
        conn.close()


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="iot_hourly_aggregation_dag",
    default_args=default_args,
    description="Aggregate real-time Kafka IoT telemetry into hourly machine KPIs",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["iot", "etl", "mysql"],
) as dag:
    t_validate = PythonOperator(
        task_id="validate_raw_ingestion",
        python_callable=validate_raw_ingestion,
    )
    t_aggregate = PythonOperator(
        task_id="aggregate_hourly_metrics",
        python_callable=aggregate_hourly_metrics,
    )
    t_summary = PythonOperator(
        task_id="log_pipeline_summary",
        python_callable=log_pipeline_summary,
    )

    t_validate >> t_aggregate >> t_summary

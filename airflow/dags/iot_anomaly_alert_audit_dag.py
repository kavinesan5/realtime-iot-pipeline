"""Airflow DAG for machine health auditing, stale sensor checks, and alert resolution."""

from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator

from db_utils import get_mysql_connection

logger = logging.getLogger(__name__)


def check_stale_machines(**_context) -> int:
    """Raise OFFLINE_SENSOR alerts if any machine stopped reporting in the last 5 minutes."""
    conn = get_mysql_connection()
    created_alerts = 0
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT m.machine_id, m.machine_name, MAX(r.event_timestamp) AS last_seen
                FROM machines m
                LEFT JOIN sensor_readings_raw r ON m.machine_id = r.machine_id
                GROUP BY m.machine_id, m.machine_name
                HAVING last_seen IS NULL
                    OR last_seen < DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 MINUTE)
                """
            )
            stale_machines = cursor.fetchall()

            for machine in stale_machines:
                machine_id = machine["machine_id"]
                cursor.execute(
                    """
                    SELECT COUNT(*) AS cnt
                    FROM machine_alerts
                    WHERE machine_id = %s
                      AND alert_type = 'OFFLINE_SENSOR'
                      AND status = 'OPEN'
                    """,
                    (machine_id,),
                )
                if int(cursor.fetchone()["cnt"]) == 0:
                    cursor.execute(
                        """
                        INSERT INTO machine_alerts (
                            machine_id, alert_type, severity,
                            metric_value, threshold_value, message
                        ) VALUES (%s, 'OFFLINE_SENSOR', 'HIGH', 0.000, 5.000, %s)
                        """,
                        (
                            machine_id,
                            f"{machine_id} ({machine['machine_name']}) has not reported telemetry in >5 minutes",
                        ),
                    )
                    created_alerts += 1
        conn.commit()
        logger.info("Stale sensor check complete; created %d OFFLINE_SENSOR alerts", created_alerts)
        return created_alerts
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def auto_resolve_stabilized_alerts(**_context) -> int:
    """Resolve OPEN alerts when a machine's latest 10 readings are healthy."""
    conn = get_mysql_connection()
    resolved_count = 0
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT DISTINCT machine_id FROM machine_alerts WHERE status = 'OPEN'"
            )
            machines_with_alerts = [row["machine_id"] for row in cursor.fetchall()]

            for machine_id in machines_with_alerts:
                cursor.execute(
                    """
                    SELECT AVG(health_score) AS avg_health, SUM(is_anomaly) AS anomalies, COUNT(*) AS cnt
                    FROM (
                        SELECT health_score, is_anomaly
                        FROM sensor_readings_raw
                        WHERE machine_id = %s
                        ORDER BY event_timestamp DESC
                        LIMIT 10
                    ) recent
                    """,
                    (machine_id,),
                )
                stats = cursor.fetchone()
                if (
                    stats
                    and int(stats["cnt"]) >= 10
                    and int(stats["anomalies"] or 0) == 0
                    and float(stats["avg_health"] or 0.0) >= 85.0
                ):
                    updated = cursor.execute(
                        """
                        UPDATE machine_alerts
                        SET status = 'RESOLVED', resolved_at = UTC_TIMESTAMP(3)
                        WHERE machine_id = %s AND status = 'OPEN'
                        """,
                        (machine_id,),
                    )
                    resolved_count += updated
        conn.commit()
        logger.info("Auto-resolved %d alerts for stabilized machines", resolved_count)
        return resolved_count
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="iot_anomaly_alert_audit_dag",
    default_args=default_args,
    description="Audit offline sensors and auto-resolve alerts for stabilized machines",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["iot", "monitoring", "alerts"],
) as dag:
    t_stale = PythonOperator(
        task_id="check_stale_machines",
        python_callable=check_stale_machines,
    )
    t_resolve = PythonOperator(
        task_id="auto_resolve_stabilized_alerts",
        python_callable=auto_resolve_stabilized_alerts,
    )

    t_stale >> t_resolve

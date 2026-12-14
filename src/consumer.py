"""Real-time Kafka consumer processing IoT telemetry and writing to MySQL."""

import json
import logging
import signal
import sys
import time
from typing import Any, Dict, List, Optional

from kafka import KafkaConsumer
from kafka.errors import KafkaError
import pymysql

from src.config import KafkaConfig, MySQLConfig
from src.processing import evaluate_telemetry

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [CONSUMER] %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

_running = True

INSERT_READING_SQL = """
INSERT IGNORE INTO sensor_readings_raw (
    event_id, machine_id, temperature, humidity, machine_speed,
    vibration, machine_status, health_score, is_anomaly, anomaly_reason,
    event_timestamp
) VALUES (
    %(event_id)s, %(machine_id)s, %(temperature)s, %(humidity)s, %(machine_speed)s,
    %(vibration)s, %(machine_status)s, %(health_score)s, %(is_anomaly)s, %(anomaly_reason)s,
    %(event_timestamp)s
)
"""

INSERT_ALERT_SQL = """
INSERT INTO machine_alerts (
    event_id, machine_id, alert_type, severity,
    metric_value, threshold_value, message
) VALUES (
    %(event_id)s, %(machine_id)s, %(alert_type)s, %(severity)s,
    %(metric_value)s, %(threshold_value)s, %(message)s
)
"""


def _handle_shutdown(signum: int, _frame: object) -> None:
    global _running
    logger.info("Received signal %s, shutting down consumer...", signum)
    _running = False


def connect_mysql_with_retry(cfg: MySQLConfig) -> Optional[pymysql.connections.Connection]:
    """Wait until MySQL is reachable and return a connection."""
    attempt = 0
    while _running:
        attempt += 1
        try:
            conn = pymysql.connect(
                host=cfg.host,
                port=cfg.port,
                user=cfg.user,
                password=cfg.password,
                database=cfg.database,
                cursorclass=pymysql.cursors.DictCursor,
                autocommit=False,
            )
            logger.info("Connected to MySQL at %s:%d/%s", cfg.host, cfg.port, cfg.database)
            return conn
        except pymysql.MySQLError as exc:
            wait = min(10, 2 + attempt)
            logger.warning("MySQL not ready (%s). Retrying in %ds...", exc, wait)
            time.sleep(wait)
    return None


def create_consumer_with_retry(cfg: KafkaConfig) -> Optional[KafkaConsumer]:
    """Wait until Kafka is reachable and return an initialized KafkaConsumer."""
    attempt = 0
    while _running:
        attempt += 1
        try:
            consumer = KafkaConsumer(
                cfg.topic,
                bootstrap_servers=cfg.bootstrap_servers,
                group_id=cfg.consumer_group,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                max_poll_records=50,
            )
            logger.info(
                "Subscribed to Kafka topic '%s' as group '%s'",
                cfg.topic,
                cfg.consumer_group,
            )
            return consumer
        except KafkaError as exc:
            wait = min(10, 2 + attempt)
            logger.warning("Kafka not ready (%s). Retrying in %ds...", exc, wait)
            time.sleep(wait)
    return None


def load_machine_thresholds(conn: pymysql.connections.Connection) -> Dict[str, Dict[str, float]]:
    """Fetch per-machine thresholds from the MySQL master table."""
    with conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT machine_id, max_temp_threshold, max_vibration_threshold, min_speed_threshold
            FROM machines
            """
        )
        rows = cursor.fetchall()
    return {
        row["machine_id"]: {
            "max_temp_threshold": float(row["max_temp_threshold"]),
            "max_vibration_threshold": float(row["max_vibration_threshold"]),
            "min_speed_threshold": float(row["min_speed_threshold"]),
        }
        for row in rows
    }


def persist_batch(
    conn: pymysql.connections.Connection,
    readings: List[Dict[str, Any]],
    alerts: List[Dict[str, Any]],
) -> None:
    """Persist processed telemetry readings and alerts inside one MySQL transaction."""
    conn.ping(reconnect=True)
    with conn.cursor() as cursor:
        if readings:
            cursor.executemany(INSERT_READING_SQL, readings)
        if alerts:
            cursor.executemany(INSERT_ALERT_SQL, alerts)
    conn.commit()


def main() -> int:
    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    mysql_cfg = MySQLConfig.from_env()
    kafka_cfg = KafkaConfig.from_env()

    conn = connect_mysql_with_retry(mysql_cfg)
    consumer = create_consumer_with_retry(kafka_cfg)
    if conn is None or consumer is None:
        return 0

    thresholds_map = load_machine_thresholds(conn)
    last_refresh = time.monotonic()
    total_processed = 0

    try:
        while _running:
            if time.monotonic() - last_refresh >= 60.0:
                thresholds_map = load_machine_thresholds(conn)
                last_refresh = time.monotonic()

            records_by_partition = consumer.poll(timeout_ms=1000)
            if not records_by_partition:
                continue

            batch_readings: List[Dict[str, Any]] = []
            batch_alerts: List[Dict[str, Any]] = []

            for messages in records_by_partition.values():
                for msg in messages:
                    payload = msg.value
                    machine_id = payload.get("machine_id")
                    enriched, alerts = evaluate_telemetry(
                        payload,
                        thresholds=thresholds_map.get(machine_id),
                    )
                    batch_readings.append(enriched)
                    batch_alerts.extend(alerts)

            persist_batch(conn, batch_readings, batch_alerts)
            consumer.commit()
            total_processed += len(batch_readings)

            if total_processed % 50 < len(batch_readings):
                logger.info(
                    "Processed %d events (last batch: %d readings, %d alerts)",
                    total_processed,
                    len(batch_readings),
                    len(batch_alerts),
                )
    except Exception as exc:
        logger.exception("Consumer loop failed: %s", exc)
        return 1
    finally:
        consumer.close()
        conn.close()
        logger.info("Consumer stopped after processing %d events", total_processed)
    return 0


if __name__ == "__main__":
    sys.exit(main())

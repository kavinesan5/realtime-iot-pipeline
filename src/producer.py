"""Real-time IoT factory telemetry producer publishing to Apache Kafka."""

import json
import logging
import signal
import sys
import time
from typing import Optional

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

from src.config import KafkaConfig, SimulationConfig
from src.processing import DEFAULT_MACHINE_PROFILES, generate_telemetry_event

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

_running = True


def _handle_shutdown(signum: int, _frame: object) -> None:
    global _running
    logger.info("Received signal %s, shutting down producer...", signum)
    _running = False


def ensure_topic(bootstrap_servers: str, topic: str, num_partitions: int = 3) -> None:
    """Create the Kafka topic if it does not already exist."""
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        admin.create_topics(
            new_topics=[
                NewTopic(name=topic, num_partitions=num_partitions, replication_factor=1)
            ],
            validate_only=False,
        )
        logger.info("Created Kafka topic '%s' with %d partitions", topic, num_partitions)
    except TopicAlreadyExistsError:
        logger.info("Kafka topic '%s' already exists", topic)
    finally:
        admin.close()


def create_producer_with_retry(bootstrap_servers: str) -> Optional[KafkaProducer]:
    """Wait until Kafka is reachable and return an initialized KafkaProducer."""
    attempt = 0
    while _running:
        attempt += 1
        try:
            ensure_topic(bootstrap_servers, KafkaConfig.from_env().topic)
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5,
            )
            logger.info("Connected to Kafka broker at %s", bootstrap_servers)
            return producer
        except KafkaError as exc:
            wait = min(10, 2 + attempt)
            logger.warning("Kafka not ready (%s). Retrying in %ds...", exc, wait)
            time.sleep(wait)
    return None


def main() -> int:
    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    kafka_cfg = KafkaConfig.from_env()
    sim_cfg = SimulationConfig.from_env()
    producer = create_producer_with_retry(kafka_cfg.bootstrap_servers)
    if producer is None:
        return 0

    profiles = list(DEFAULT_MACHINE_PROFILES.values())
    sent_count = 0

    try:
        while _running:
            for profile in profiles:
                if not _running:
                    break
                event = generate_telemetry_event(
                    profile,
                    anomaly_probability=sim_cfg.anomaly_probability,
                )
                producer.send(
                    kafka_cfg.topic,
                    key=profile.machine_id,
                    value=event,
                )
                sent_count += 1

            producer.flush()
            if sent_count % 25 == 0:
                logger.info("Published %d telemetry events to '%s'", sent_count, kafka_cfg.topic)
            time.sleep(sim_cfg.interval_seconds)
    except Exception as exc:
        logger.exception("Producer loop failed: %s", exc)
        return 1
    finally:
        producer.flush()
        producer.close()
        logger.info("Producer stopped after publishing %d events", sent_count)
    return 0


if __name__ == "__main__":
    sys.exit(main())

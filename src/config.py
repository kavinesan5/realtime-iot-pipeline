"""Shared configuration helpers for Kafka, MySQL, and simulation."""

from dataclasses import dataclass
import os


@dataclass(frozen=True)
class KafkaConfig:
    """Kafka connection and topic settings."""

    bootstrap_servers: str
    topic: str
    consumer_group: str

    @classmethod
    def from_env(cls) -> "KafkaConfig":
        """Load Kafka configuration from environment variables."""
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            topic=os.getenv("KAFKA_TOPIC", "factory.iot.telemetry"),
            consumer_group=os.getenv("KAFKA_CONSUMER_GROUP", "iot-mysql-sink-group"),
        )


@dataclass(frozen=True)
class MySQLConfig:
    """MySQL warehouse connection settings."""

    host: str
    port: int
    database: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> "MySQLConfig":
        """Load MySQL configuration from environment variables."""
        return cls(
            host=os.getenv("MYSQL_HOST", "mysql"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE", "iot_factory"),
            user=os.getenv("MYSQL_USER", "iot_user"),
            password=os.getenv("MYSQL_PASSWORD", "iot_pass"),
        )


@dataclass(frozen=True)
class SimulationConfig:
    """Telemetry simulation parameters."""

    interval_seconds: float
    anomaly_probability: float

    @classmethod
    def from_env(cls) -> "SimulationConfig":
        """Load simulation parameters from environment variables."""
        return cls(
            interval_seconds=float(os.getenv("PRODUCER_INTERVAL_SECONDS", "1.5")),
            anomaly_probability=float(os.getenv("ANOMALY_PROBABILITY", "0.08")),
        )

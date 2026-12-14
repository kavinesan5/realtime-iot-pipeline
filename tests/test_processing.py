"""Unit tests for IoT telemetry generation and stream evaluation logic."""

import random
import unittest

from src.processing import (
    DEFAULT_MACHINE_PROFILES,
    evaluate_telemetry,
    generate_telemetry_event,
)


class TestTelemetryProcessing(unittest.TestCase):
    """Verify telemetry event generation, health scoring, and alert triggers."""

    def test_generate_telemetry_event_has_expected_fields(self) -> None:
        profile = DEFAULT_MACHINE_PROFILES["MCH-001"]
        rng = random.Random(42)
        event = generate_telemetry_event(profile, anomaly_probability=0.0, rng=rng)

        expected_keys = {
            "event_id",
            "machine_id",
            "temperature",
            "humidity",
            "machine_speed",
            "vibration",
            "machine_status",
            "event_timestamp",
        }
        self.assertEqual(set(event.keys()), expected_keys)
        self.assertEqual(event["machine_id"], "MCH-001")
        self.assertIn(event["machine_status"], {"RUNNING", "IDLE"})

    def test_evaluate_healthy_telemetry_scores_high(self) -> None:
        event = {
            "event_id": "evt-healthy-1",
            "machine_id": "MCH-001",
            "temperature": 63.5,
            "humidity": 45.0,
            "machine_speed": 1750.0,
            "vibration": 2.4,
            "machine_status": "RUNNING",
            "event_timestamp": "2026-12-14 10:00:00.000",
        }
        enriched, alerts = evaluate_telemetry(event)
        self.assertEqual(enriched["health_score"], 100.0)
        self.assertEqual(enriched["is_anomaly"], 0)
        self.assertIsNone(enriched["anomaly_reason"])
        self.assertEqual(alerts, [])

    def test_evaluate_overheat_and_vibration_triggers_alerts(self) -> None:
        event = {
            "event_id": "evt-anom-1",
            "machine_id": "MCH-001",
            "temperature": 91.5,
            "humidity": 50.0,
            "machine_speed": 1700.0,
            "vibration": 9.2,
            "machine_status": "CRITICAL",
            "event_timestamp": "2026-12-14 10:01:00.000",
        }
        enriched, alerts = evaluate_telemetry(event)
        self.assertEqual(enriched["is_anomaly"], 1)
        self.assertLess(enriched["health_score"], 50.0)
        self.assertEqual(len(alerts), 2)
        alert_types = {a["alert_type"] for a in alerts}
        self.assertEqual(alert_types, {"HIGH_TEMPERATURE", "HIGH_VIBRATION"})

    def test_evaluate_custom_mysql_thresholds_override_defaults(self) -> None:
        event = {
            "event_id": "evt-custom-1",
            "machine_id": "MCH-002",
            "temperature": 75.0,
            "humidity": 45.0,
            "machine_speed": 350.0,
            "vibration": 4.0,
            "machine_status": "RUNNING",
            "event_timestamp": "2026-12-14 10:02:00.000",
        }
        custom_thresholds = {
            "max_temp_threshold": 70.0,
            "max_vibration_threshold": 6.0,
            "min_speed_threshold": 500.0,
        }
        enriched, alerts = evaluate_telemetry(event, thresholds=custom_thresholds)
        self.assertEqual(enriched["is_anomaly"], 1)
        alert_types = {a["alert_type"] for a in alerts}
        self.assertEqual(alert_types, {"HIGH_TEMPERATURE", "LOW_SPEED"})


if __name__ == "__main__":
    unittest.main()

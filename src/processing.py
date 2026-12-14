"""Telemetry generation, validation, health scoring, and anomaly detection."""

from dataclasses import dataclass
from datetime import datetime, timezone
import random
from typing import Any, Dict, List, Optional, Tuple
import uuid


@dataclass(frozen=True)
class MachineProfile:
    """Baseline operating parameters and thresholds for a factory machine."""

    machine_id: str
    base_temp: float
    base_humidity: float
    base_speed: float
    base_vibration: float
    max_temp_threshold: float
    max_vibration_threshold: float
    min_speed_threshold: float
    max_speed_threshold: float


DEFAULT_MACHINE_PROFILES: Dict[str, MachineProfile] = {
    "MCH-001": MachineProfile("MCH-001", 62.0, 44.0, 1750.0, 2.8, 82.0, 6.5, 800.0, 2600.0),
    "MCH-002": MachineProfile("MCH-002", 68.0, 48.0, 1150.0, 3.9, 88.0, 8.0, 400.0, 1800.0),
    "MCH-003": MachineProfile("MCH-003", 76.0, 38.0, 1450.0, 2.2, 95.0, 5.5, 600.0, 2200.0),
    "MCH-004": MachineProfile("MCH-004", 56.0, 42.0, 2100.0, 1.9, 78.0, 5.0, 900.0, 2900.0),
    "MCH-005": MachineProfile("MCH-005", 52.0, 50.0, 1300.0, 2.5, 75.0, 6.0, 500.0, 2000.0),
}

VALID_STATUSES = {"RUNNING", "IDLE", "WARNING", "CRITICAL", "MAINTENANCE"}


def generate_telemetry_event(
    profile: MachineProfile,
    anomaly_probability: float = 0.08,
    rng: Optional[random.Random] = None,
) -> Dict[str, Any]:
    """Generate a realistic factory machine telemetry payload."""
    rand = rng or random
    roll = rand.random()

    temperature = profile.base_temp + rand.gauss(0, 2.2)
    humidity = max(15.0, min(95.0, profile.base_humidity + rand.gauss(0, 2.5)))
    machine_speed = max(0.0, profile.base_speed + rand.gauss(0, 65.0))
    vibration = max(0.2, profile.base_vibration + rand.gauss(0, 0.45))
    machine_status = "RUNNING"

    if roll < anomaly_probability:
        anomaly_kind = rand.choice(["overheat", "vibration_spike", "speed_drop"])
        if anomaly_kind == "overheat":
            temperature = profile.max_temp_threshold + rand.uniform(3.5, 12.0)
            vibration += rand.uniform(0.5, 1.8)
            machine_status = "CRITICAL"
        elif anomaly_kind == "vibration_spike":
            vibration = profile.max_vibration_threshold + rand.uniform(1.2, 4.0)
            temperature += rand.uniform(2.0, 6.0)
            machine_status = "CRITICAL"
        else:
            machine_speed = max(80.0, profile.min_speed_threshold * rand.uniform(0.3, 0.7))
            machine_status = "WARNING"
    elif roll < anomaly_probability + 0.05:
        machine_speed = 0.0
        vibration = round(rand.uniform(0.1, 0.35), 3)
        machine_status = "IDLE"

    return {
        "event_id": str(uuid.uuid4()),
        "machine_id": profile.machine_id,
        "temperature": round(temperature, 2),
        "humidity": round(humidity, 2),
        "machine_speed": round(machine_speed, 2),
        "vibration": round(vibration, 3),
        "machine_status": machine_status,
        "event_timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
    }


def evaluate_telemetry(
    event: Dict[str, Any],
    thresholds: Optional[Dict[str, float]] = None,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Validate, enrich with health_score, and detect threshold-based alerts."""
    machine_id = str(event["machine_id"])
    default_profile = DEFAULT_MACHINE_PROFILES.get(machine_id)

    max_temp = float(
        (thresholds or {}).get(
            "max_temp_threshold",
            default_profile.max_temp_threshold if default_profile else 85.0,
        )
    )
    max_vib = float(
        (thresholds or {}).get(
            "max_vibration_threshold",
            default_profile.max_vibration_threshold if default_profile else 7.5,
        )
    )
    min_speed = float(
        (thresholds or {}).get(
            "min_speed_threshold",
            default_profile.min_speed_threshold if default_profile else 500.0,
        )
    )

    temperature = float(event["temperature"])
    humidity = float(event["humidity"])
    machine_speed = float(event["machine_speed"])
    vibration = float(event["vibration"])
    status = str(event.get("machine_status", "RUNNING")).upper()
    if status not in VALID_STATUSES:
        status = "WARNING"

    reasons: List[str] = []
    alerts: List[Dict[str, Any]] = []
    penalty = 0.0

    if temperature > max_temp:
        excess = temperature - max_temp
        penalty += min(45.0, 20.0 + excess * 2.5)
        severity = "CRITICAL" if excess >= 5.0 else "HIGH"
        reasons.append(f"High temp ({temperature:.1f}C > {max_temp:.1f}C)")
        alerts.append(
            {
                "event_id": event["event_id"],
                "machine_id": machine_id,
                "alert_type": "HIGH_TEMPERATURE",
                "severity": severity,
                "metric_value": temperature,
                "threshold_value": max_temp,
                "message": f"{machine_id} temperature {temperature:.2f}C exceeded limit {max_temp:.2f}C",
            }
        )

    if vibration > max_vib:
        excess = vibration - max_vib
        penalty += min(45.0, 20.0 + excess * 6.0)
        severity = "CRITICAL" if excess >= 2.0 else "HIGH"
        reasons.append(f"High vibration ({vibration:.2f} > {max_vib:.2f} mm/s)")
        alerts.append(
            {
                "event_id": event["event_id"],
                "machine_id": machine_id,
                "alert_type": "HIGH_VIBRATION",
                "severity": severity,
                "metric_value": vibration,
                "threshold_value": max_vib,
                "message": f"{machine_id} vibration {vibration:.3f} mm/s exceeded limit {max_vib:.3f} mm/s",
            }
        )

    if status == "RUNNING" and machine_speed < min_speed:
        penalty += 20.0
        reasons.append(f"Low speed ({machine_speed:.0f} < {min_speed:.0f} RPM)")
        alerts.append(
            {
                "event_id": event["event_id"],
                "machine_id": machine_id,
                "alert_type": "LOW_SPEED",
                "severity": "MEDIUM",
                "metric_value": machine_speed,
                "threshold_value": min_speed,
                "message": f"{machine_id} speed {machine_speed:.1f} RPM dropped below {min_speed:.1f} RPM",
            }
        )

    if status == "CRITICAL" and not alerts:
        penalty += 35.0
        reasons.append("Critical machine status reported")
    elif status == "WARNING" and not alerts:
        penalty += 18.0
        reasons.append("Warning machine status reported")

    if humidity > 80.0 or humidity < 20.0:
        penalty += 5.0

    health_score = round(max(0.0, min(100.0, 100.0 - penalty)), 2)
    is_anomaly = 1 if (alerts or status in {"CRITICAL", "WARNING"}) else 0

    enriched = {
        "event_id": event["event_id"],
        "machine_id": machine_id,
        "temperature": round(temperature, 2),
        "humidity": round(humidity, 2),
        "machine_speed": round(machine_speed, 2),
        "vibration": round(vibration, 3),
        "machine_status": status,
        "health_score": health_score,
        "is_anomaly": is_anomaly,
        "anomaly_reason": "; ".join(reasons) if reasons else None,
        "event_timestamp": event["event_timestamp"],
    }
    return enriched, alerts

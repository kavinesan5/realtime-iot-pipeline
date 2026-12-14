# Real-Time Factory IoT Data Engineering Pipeline

End-to-end Dockerized data engineering pipeline simulating a smart factory floor with multiple machines streaming live telemetry through **Apache Kafka**, **Python**, **Apache Airflow**, **MySQL**, and a real-time **Streamlit** dashboard.

## Architecture

```text
+-------------------+      +-----------------------+      +-------------------------+
|  Factory Machines | ---> |  Python IoT Producer  | ---> |  Apache Kafka (KRaft)   |
| (MCH-001..005)    |      |  (src/producer.py)    |      |  factory.iot.telemetry  |
+-------------------+      +-----------------------+      +------------+------------+
                                                                       |
                                                                       v
+-------------------+      +-----------------------+      +-------------------------+
| Streamlit Live UI | <--- |   MySQL 8 Warehouse   | <--- |  Python Stream Consumer |
| localhost:8501    |      |   (iot_factory DB)    |      |  (src/consumer.py)      |
+-------------------+      +-----------+-----------+      +-------------------------+
                                       ^
                                       |
                           +-----------+-----------+
                           |    Apache Airflow     |
                           |    localhost:8080     |
                           |  - Hourly KPIs DAG    |
                           |  - Alert Audit DAG    |
                           +-----------------------+
```

## Monitored Telemetry Fields
- **Temperature (°C)**
- **Humidity (%)**
- **Machine Speed (RPM)**
- **Vibration (mm/s)**
- **Machine Status** (`RUNNING`, `IDLE`, `WARNING`, `CRITICAL`, `MAINTENANCE`)

## Quick Start (VS Code + Docker)
1. Start **Docker Desktop**.
2. Open this folder in **VS Code**.
3. Run `docker compose up -d --build` (or press `Cmd+Shift+B` to run the built-in VS Code build task).
4. Wait ~45 seconds for all services to become healthy (`docker compose ps`).

## Service URLs
| Service | URL | Credentials |
|---|---|---|
| **Live IoT Dashboard (Streamlit)** | http://localhost:8501 | None |
| **Apache Airflow UI** | http://localhost:8080 | `admin` / `admin` |
| **Kafka UI** | http://localhost:8082 | None |
| **MySQL Warehouse** | `localhost:3307` | `iot_user` / `iot_pass` (DB: `iot_factory`) |

## Project Structure
- `src/`: Python Kafka producer, stream consumer, shared config, and anomaly/health-score engine.
- `mysql/init/01_init.sql`: MySQL schema (`machines`, `sensor_readings_raw`, `machine_hourly_metrics`, `machine_alerts`) and 5 seeded machines.
- `airflow/dags/`: Automated ETL (`iot_hourly_aggregation_dag`) and alert auditing (`iot_anomaly_alert_audit_dag`).
- `dashboard/app.py`: Real-time Streamlit + Plotly monitoring dashboard.
- `tests/test_processing.py`: Unit tests for telemetry simulation and anomaly scoring.
- `.vscode/tasks.json`: One-click VS Code tasks to start, stop, view logs, and run tests.

CREATE DATABASE IF NOT EXISTS iot_factory;
USE iot_factory;

-- 1. Factory Machines Master Table
CREATE TABLE IF NOT EXISTS machines (
    machine_id VARCHAR(20) PRIMARY KEY,
    machine_name VARCHAR(100) NOT NULL,
    machine_type VARCHAR(60) NOT NULL,
    factory_zone VARCHAR(50) NOT NULL,
    max_temp_threshold DECIMAL(5,2) NOT NULL DEFAULT 85.00,
    max_vibration_threshold DECIMAL(5,2) NOT NULL DEFAULT 7.50,
    min_speed_threshold DECIMAL(8,2) NOT NULL DEFAULT 500.00,
    max_speed_threshold DECIMAL(8,2) NOT NULL DEFAULT 3000.00,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Real-Time Raw Telemetry Readings (Ingested by Kafka Consumer)
CREATE TABLE IF NOT EXISTS sensor_readings_raw (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL,
    machine_id VARCHAR(20) NOT NULL,
    temperature DECIMAL(6,2) NOT NULL,
    humidity DECIMAL(5,2) NOT NULL,
    machine_speed DECIMAL(8,2) NOT NULL,
    vibration DECIMAL(6,3) NOT NULL,
    machine_status VARCHAR(20) NOT NULL,
    health_score DECIMAL(5,2) NOT NULL,
    is_anomaly TINYINT(1) NOT NULL DEFAULT 0,
    anomaly_reason VARCHAR(255) DEFAULT NULL,
    event_timestamp DATETIME(3) NOT NULL,
    ingested_at TIMESTAMP(3) DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uq_event_id (event_id),
    INDEX idx_machine_time (machine_id, event_timestamp DESC),
    INDEX idx_anomaly_time (is_anomaly, event_timestamp DESC),
    INDEX idx_event_time (event_timestamp DESC),
    CONSTRAINT fk_raw_machine FOREIGN KEY (machine_id) REFERENCES machines(machine_id)
);

-- 3. Hourly Aggregated KPIs (Populated by Apache Airflow ETL DAG)
CREATE TABLE IF NOT EXISTS machine_hourly_metrics (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    metric_hour DATETIME NOT NULL,
    machine_id VARCHAR(20) NOT NULL,
    avg_temperature DECIMAL(6,2) NOT NULL,
    max_temperature DECIMAL(6,2) NOT NULL,
    avg_humidity DECIMAL(5,2) NOT NULL,
    avg_speed DECIMAL(8,2) NOT NULL,
    avg_vibration DECIMAL(6,3) NOT NULL,
    max_vibration DECIMAL(6,3) NOT NULL,
    reading_count INT NOT NULL,
    anomaly_count INT NOT NULL,
    uptime_pct DECIMAL(5,2) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY uq_hour_machine (metric_hour, machine_id),
    INDEX idx_metric_hour (metric_hour DESC),
    CONSTRAINT fk_hourly_machine FOREIGN KEY (machine_id) REFERENCES machines(machine_id)
);

-- 4. Machine Alerts Log (Created by Consumer, Audited/Resolved by Airflow)
CREATE TABLE IF NOT EXISTS machine_alerts (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(64) DEFAULT NULL,
    machine_id VARCHAR(20) NOT NULL,
    alert_type VARCHAR(50) NOT NULL,
    severity VARCHAR(20) NOT NULL,
    metric_value DECIMAL(8,3) NOT NULL,
    threshold_value DECIMAL(8,3) NOT NULL,
    message VARCHAR(255) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'OPEN',
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    resolved_at DATETIME(3) DEFAULT NULL,
    INDEX idx_alert_status_time (status, created_at DESC),
    INDEX idx_alert_machine (machine_id, created_at DESC),
    CONSTRAINT fk_alert_machine FOREIGN KEY (machine_id) REFERENCES machines(machine_id)
);

-- Seed 5 Factory Machines
INSERT INTO machines (
    machine_id, machine_name, machine_type, factory_zone,
    max_temp_threshold, max_vibration_threshold, min_speed_threshold, max_speed_threshold
) VALUES
    ('MCH-001', 'CNC Milling Unit A1', 'CNC_MILL', 'Zone-A (Machining)', 82.00, 6.50, 800.00, 2600.00),
    ('MCH-002', 'Hydraulic Press B2', 'HYDRAULIC_PRESS', 'Zone-B (Forming)', 88.00, 8.00, 400.00, 1800.00),
    ('MCH-003', 'Industrial Boiler C1', 'THERMAL_BOILER', 'Zone-C (Utilities)', 95.00, 5.50, 600.00, 2200.00),
    ('MCH-004', 'Assembly Robot Arm D4', 'ROBOTIC_ARM', 'Zone-D (Assembly)', 78.00, 5.00, 900.00, 2900.00),
    ('MCH-005', 'Packaging Conveyor E1', 'CONVEYOR', 'Zone-E (Packaging)', 75.00, 6.00, 500.00, 2000.00)
ON DUPLICATE KEY UPDATE
    machine_name = VALUES(machine_name),
    machine_type = VALUES(machine_type),
    factory_zone = VALUES(factory_zone);

CREATE DATABASE airflow_meta;
CREATE DATABASE superset_meta;
\connect iot_logistics_dw;

CREATE TABLE IF NOT EXISTS dim_city_zones(
    zone_id VARCHAR(10) PRIMARY KEY,
    zone_name VARCHAR(60) NOT NULL,
    district_side VARCHAR(20) NOT NULL,
    center_lat NUMERIC(9, 6) NOT NULL,
    center_lon NUMERIC(9, 6) NOT NULL,
    speed_limit_kmh NUMERIC(5, 1) NOT NULL,
    sla_target_min INT NOT NULL
);

INSERT INTO dim_city_zones (zone_id, zone_name, district_side, 
center_lat, center_lon, speed_limit_kmh, sla_target_min)
VALUES 
    ('Z01', 'Kadikoy_Moda', 'Anadolu', 40.985000, 29.028000, 50.0, 28),
    ('Z02', 'Besiktas_Levent', 'Avrupa', 41.069000, 29.013000, 50.0, 30),
    ('Z03', 'Sisli_Mecidiyekoy', 'Avrupa', 41.063000, 28.992000, 45.0, 32),
    ('Z04', 'Uskudar_Merkez', 'Anadolu', 41.026000, 29.015000, 50.0, 27),
    ('Z05', 'Atasehir_Finans', 'Anadolu', 40.992000, 29.112000, 60.0, 25),
    ('Z06', 'Maltepe_Sahil', 'Anadolu', 40.924000, 29.131000, 60.0, 30)
ON CONFLICT (zone_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS rt_zone_fleet_status_10s(
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    zone_id VARCHAR(10) NOT NULL,
    active_couriers BIGINT NOT NULL,
    avg_speed_kmh NUMERIC(6, 2) NOT NULL,
    avg_battery_pct NUMERIC(6, 2) NOT NULL,
    avg_cargo_temp_c NUMERIC(6, 2) NOT NULL,
    sla_delayed_count BIGINT NOT NULL,
    avg_lat NUMERIC(9, 6) NOT NULL,
    avg_lon NUMERIC(9, 6) NOT NULL,
    event_count BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, zone_id)  
);

CREATE TABLE IF NOT EXISTS rt_iot_fleet_alerts(
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    courier_id VARCHAR(30) NOT NULL,
    zone_id VARCHAR(10) NOT NULL,
    alert_type VARCHAR(50) NOT NULL,
    ping_count BIGINT NOT NULL,
    max_speed_kmh NUMERIC(6, 2) NOT NULL,
    min_battery_pct NUMERIC(6, 2) NOT NULL,
    max_cargo_temp_c NUMERIC(6, 2) NOT NULL,
    max_elapsed_min NUMERIC(6, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, courier_id, alert_type)
);

CREATE TABLE IF NOT EXISTS gold_daily_zone_sla_summary(
    report_date DATE NOT NULL,
    zone_id VARCHAR(10) NOT NULL,
    zone_name VARCHAR(60) NOT NULL,
    district_side VARCHAR(20) NOT NULL,
    active_couriers INT NOT NULL,
    completed_deliveries INT NOT NULL,
    avg_delivery_min NUMERIC(6, 2) NOT NULL,
    sla_compliance_pct NUMERIC(6, 2) NOT NULL,
    overspeed_rate_pct NUMERIC(6, 2) NOT NULL,
    cold_chain_breach_pct NUMERIC(6, 2) NOT NULL,
    PRIMARY KEY(report_date, zone_id)
);

CREATE TABLE IF NOT EXISTS gold_hourly_zone_heatmap(
    report_date DATE NOT NULL,
    hour_utc INT NOT NULL,
    zone_id VARCHAR(10) NOT NULL,
    zone_name VARCHAR(60) NOT NULL,
    active_couriers INT NOT NULL,
    avg_speed_kmh NUMERIC(6, 2) NOT NULL,
    avg_elapsed_min NUMERIC(6, 2) NOT NULL,
    telemetry_pings INT NOT NULL,
    PRIMARY KEY (report_date, hour_utc, zone_id)
);

CREATE TABLE IF NOT EXISTS pipeline_audit_log(
    audit_id SERIAL PRIMARY KEY,
    run_id VARCHAR(150) NOT NULL,
    report_date DATE NOT NULL,
    bronze_rows INT NOT NULL,
    clean_silver_rows INT NOT NULL,
    quarantined_rows INT NOT NULL,
    avg_sla_compliance_pct NUMERIC(6, 2) NOT NULL,
    status VARCHAR(30) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_rt_zone_fleet_status_10s_window_end ON rt_zone_fleet_status_10s(window_end);
CREATE INDEX IF NOT EXISTS idx_rt_iot_fleet_alerts_window_end ON rt_iot_fleet_alerts(window_end);
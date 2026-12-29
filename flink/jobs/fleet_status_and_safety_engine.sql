SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'execution.checkpointing.interval' = '10s';
SET 'table.exec.source.idle-timeout' = '2s';
SET 'pipeline.name' = 'IoT_Istanbul_Fleet_Status_And_Safety_Engine';

CREATE TABLE iot_kafka_telemetry (
    ping_id                 STRING,
    courier_id              STRING,
    zone_id                 STRING, 
    lat                     DECIMAL(9, 6),
    lon                     DECIMAL(9, 6),
    speed_kmh               DECIMAL(6, 2),
    battery_pct             DECIMAL(6, 2),
    cargo_temp_c            DECIMAL(6, 2),
    delivery_status         STRING,
    delivery_elapsed_min    DECIMAL(6, 2),
    event_ts                TIMESTAMP(3), 
    WATERMARK FOR event_ts AS event_ts - INTERVAL '3' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'iot.telemetry.v1',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-iot-fleet-cg',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.timestamp-format.standard' = 'SQL',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE pg_rt_zone_fleet_status_10s (
    window_start            TIMESTAMP(3),
    window_end              TIMESTAMP(3),
    zone_id                 STRING,
    active_couriers         BIGINT,
    avg_speed_kmh           DECIMAL(6, 2),
    avg_battery_pct         DECIMAL(6, 2),
    avg_cargo_temp_c        DECIMAL(6, 2),
    sla_delayed_count       BIGINT,
    avg_lat                 DECIMAL(9, 6),
    avg_lon                 DECIMAL(9, 6),
    event_count             BIGINT,
    PRIMARY KEY (window_start, zone_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres_dw:5432/__PG_DB__',
    'table-name' = 'rt_zone_fleet_status_10s',
    'username' = '__PG_USER__',
    'password' = '__PG_PASS__',
    'sink.buffer-flush.max-rows' = '10',
    'sink.buffer-flush.interval' = '1s'
);

CREATE TABLE pg_rt_iot_fleet_alerts(
    window_start            TIMESTAMP(3),
    window_end              TIMESTAMP(3),
    courier_id              STRING,
    zone_id                 STRING,
    alert_type              STRING,
    ping_count              BIGINT,
    max_speed_kmh           DECIMAL(6, 2),
    min_battery_pct         DECIMAL(6, 2),
    max_cargo_temp_c        DECIMAL(6, 2),
    max_elapsed_min         DECIMAL(6, 2),
    PRIMARY KEY (window_start, window_end, courier_id, alert_type) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres_dw:5432/__PG_DB__',
    'table-name' = 'rt_iot_fleet_alerts',
    'username' = '__PG_USER__',
    'password' = '__PG_PASS__',
    'sink.buffer-flush.max-rows' = '5',
    'sink.buffer-flush.interval' = '1s'
);

EXECUTE STATEMENT SET
BEGIN

-- 1. MOTOR: 10 Saniyelik Sabit Pencere (TUMBLE) -> Bölge Yoğunluğu & Canlı İstanbul Harita Koordinatları
INSERT INTO pg_rt_zone_fleet_status_10s
SELECT
    window_start,
    window_end,
    zone_id,
    COUNT(DISTINCT courier_id)                                              AS active_couriers,
    CAST(ROUND(AVG(speed_kmh), 2) AS DECIMAL(6, 2))                         AS avg_speed_kmh,
    CAST(ROUND(AVG(battery_pct), 2) AS DECIMAL(6, 2))                       AS avg_battery_pct,
    CAST(ROUND(AVG(cargo_temp_c), 2) AS DECIMAL(6, 2))                      AS avg_cargo_temp_c,
    SUM(
        CASE
            WHEN delivery_status = 'in_transit' AND delivery_elapsed_min > 30
            THEN 1
            ELSE 0
        END
    )                                                                       AS sla_delayed_count,
    CAST(ROUND(AVG(lat), 6) AS DECIMAL(9, 6))                               AS avg_lat,
    CAST(ROUND(AVG(lon), 6) AS DECIMAL(9, 6))                               AS avg_lon,
    COUNT(*)                                                                AS event_count
FROM TABLE(
    TUMBLE(TABLE iot_kafka_telemetry, DESCRIPTOR(event_ts), INTERVAL '10' SECOND)
)
WHERE lat BETWEEN 40.5 AND 41.5
  AND lon BETWEEN 28.5 AND 29.5
  AND speed_kmh BETWEEN 0 AND 160
  AND battery_pct BETWEEN 0 AND 100
GROUP BY window_start, window_end, zone_id;

-- 2. MOTOR: 30 Saniyelik Kayan Pencere (HOP - 10sn kayma) -> 4 Kurallı Saha Güvenlik & Soğuk Zincir Alarmları
INSERT INTO pg_rt_iot_fleet_alerts
SELECT
    window_start,
    window_end,
    courier_id,
    zone_id,
    CASE
        WHEN MAX(cargo_temp_c) > 8.0         THEN 'COLD_CHAIN_TEMP_BREACH'
        WHEN MIN(battery_pct) < 12.0         THEN 'LOW_BATTERY_STRAND_RISK'
        WHEN MAX(speed_kmh) > 75.0           THEN 'RECKLESS_OVERSPEED_HAZARD'
        ELSE 'SEVERE_SLA_DELAY'
    END                                                                     AS alert_type,
    COUNT(*)                                                                AS ping_count,
    MAX(speed_kmh)                                                          AS max_speed_kmh,
    MIN(battery_pct)                                                        AS min_battery_pct,
    MAX(cargo_temp_c)                                                       AS max_cargo_temp_c,
    MAX(delivery_elapsed_min)                                               AS max_elapsed_min
FROM TABLE(
    HOP(
        TABLE iot_kafka_telemetry,
        DESCRIPTOR(event_ts),
        INTERVAL '10' SECOND,
        INTERVAL '30' SECOND
    )
)
WHERE lat BETWEEN 40.5 AND 41.5
  AND lon BETWEEN 28.5 AND 29.5
  AND speed_kmh BETWEEN 0 AND 160
  AND battery_pct BETWEEN 0 AND 100
GROUP BY window_start, window_end, courier_id, zone_id
HAVING MAX(cargo_temp_c) > 8.0
    OR MIN(battery_pct) < 12.0
    OR MAX(speed_kmh) > 75.0
    OR MAX(delivery_elapsed_min) >= 40.0;

END;
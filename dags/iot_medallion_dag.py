from datetime import datetime, timedelta
import json
import logging
import os
import uuid

import psycopg2
from airflow import DAG
from airflow.decorators import task
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor


def get_dw_conn():
    return psycopg2.connect(
        host = os.getenv("POSTGRES_HOST", "postgres_dw"),
        port = int(os.getenv("POSTGRES_PORT", "5432")),
        dbname = os.getenv("POSTGRES_DB", "iot_logistics_dw"),
        user = os.getenv("POSTGRES_USER", "serhat_bde"),
        password = os.getenv("POSTGRES_PASSWORD", "")
    )

default_args = {
    "owner": "serhat_data_eng",
    "retries": 1,
    "retry_delay": timedelta(minutes = 1)
}

with DAG(
    dag_id = "iot_broadcast_medallion_daily",
    description = "Bronze JSONL -> Silver Parquet & Quarantine -> Gold PostgreSQL + DQ Audit",
    default_args = default_args,
    start_date = datetime(2026, 12, 29),
    schedule = "@daily",
    catchup = False,
    max_active_runs = 1,
    tags = ["capstone", "iot", "broadcast-join", "medallion"]
) as dag:
    @task
    def ensure_bronze_partition(ds: str) -> str:
        bronze_dir = f"/data_lake/bronze/dt={ds}"
        bronze_file = f"{bronze_dir}/telemetry.jsonl"

        if os.path.exists(bronze_file) and os.path.getsize(bronze_file) > 0:
            logging.info(f"Mevcut simülatör Bronze verisi bulundu: {bronze_file}")
            return bronze_file
        
        logging.warning(f"{bronze_file} bulunamadı; demo/test için örnek Bronze verisi üretiliyor...")
        os.makedirs(bronze_dir, exist_ok = True)
        sample_events = [
            {
                "ping_id": f"ping-{uuid.uuid4()}",
                "courier_id": f"courier-{uuid.uuid4()}",
                "zone_id": ["Z01","Z02","Z03","Z04","Z05","Z06"][i % 6],
                "lat": 0.0 if i == 5 else 40.985, 
                "lon": 0.0 if i == 5 else 29.028,
                "speed_kmh": 50.0,
                "battery_pct": 25.0,
                "cargo_temp_c": 6.0,
                "delivery_status": "delivered" if i % 5 == 0 else "in_transit", 
                "delivery_elapsed_min": 35, 
                "event_ts": f"{ds} 12:00:{i % 60:02d}.000"
            }
            for i in range(120)
        ]
        with open(bronze_file, "w", encoding = "utf-8") as bf:
            for ev in sample_events:
                bf.write(json.dumps(ev) + "\n")
        
        return bronze_file

    wait_bronze_file = FileSensor(
        task_id = "wait_bronze_file",
        filepath = "/data_lake/bronze/dt={{ ds }}/telemetry.jsonl",
        fs_conn_id="fs_default",
        poke_interval = 5,
        timeout = 60, 
        mode = "poke"
    )

    run_spark_medallion = BashOperator(
        task_id = "run_spark_medallion",
        bash_command = (
            "spark-submit "
            "--master 'local[2]' "
            "--driver-memory 1g "
            "--jars /opt/jars/postgresql-42.7.4.jar "
            "/opt/airflow/spark_jobs/iot_broadcast_medallion.py "
            "--process-date {{ ds }}"
        )
    )

    @task
    def dq_check_daily_sla(ds: str) -> float: 
        conn = get_dw_conn()
        try: 
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT COUNT(*), COALESCE(ROUND(AVG(sla_compliance_pct), 2), 0), COALESCE(MIN(sla_compliance_pct), 0)
                    FROM gold_daily_zone_sla_summary
                    WHERE report_date = %s;
                    """,
                    (ds,)
                )
                row_count, total_sla, min_sla = cur.fetchone()
        finally:
            conn.close()

        if row_count == 0:
            raise ValueError(f"DQ HATASI: gold_daily_zone_sla_summary tablosunda {ds} için hiç kayıt yok!")
        if float(min_sla) < 0:
            raise ValueError(f"DQ HATASI: Negatif gold_daily_zone_sla_summary tespit edildi ({min_sla})!")

        logging.info(f"DQ Daily Summary BAŞARILI -> Bölge SLA: {row_count}, Ortalama SLA: ${total_sla}")
        return float(total_sla)
    
    @task
    def dq_check_hourly_heatmap(ds: str) -> int: 
        conn = get_dw_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM gold_hourly_zone_heatmap WHERE report_date = %s;",
                    (ds,)
                )
                hourly_count = cur.fetchone()[0]
        finally:
          conn.close()

        if hourly_count == 0:
            raise ValueError(f"DQ HATASI: gold_hourly_zone_heatmap tablosunda {ds} için kayıt oluşmadı!")

        logging.info(f"DQ Hourly Zone Heatmap BAŞARILI -> Saatlik profil satırı: {hourly_count}")
        return int(hourly_count)
    
    @task
    def write_audit_log(avg_sla_compliance_pct: float, ds: str = None, run_id: str = None) -> None:
        metrics_path = f"/data_lake/metrics/dt={ds}/spark_metrics.json"
        with open(metrics_path, "r", encoding = "utf-8") as mf:
            metrics = json.load(mf)
        
        conn = get_dw_conn()
        try: 
            with conn:
                with conn.cursor() as cur: 
                    cur.execute(
                        """
                        INSERT INTO pipeline_audit_log(
                            run_id, report_date, bronze_rows, 
                            clean_silver_rows, quarantined_rows,
                            avg_sla_compliance_pct, status
                        ) 
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            run_id,
                            ds,
                            metrics["bronze_rows"],
                            metrics["clean_silver_rows"],
                            metrics["quarantined_rows"],
                            avg_sla_compliance_pct,
                            "SUCCESS"
                        )
                    )
        finally:
            conn.close()

        logging.info(f"Denetim kaydı pipeline_audit_log tablosuna yazıldı: {metrics}")
    
    bronze_ready = ensure_bronze_partition(ds="{{ ds }}")
    daily_sla = dq_check_daily_sla(ds="{{ ds }}")
    hourly_heatmap = dq_check_hourly_heatmap(ds="{{ ds }}")
    audit_done = write_audit_log(avg_sla_compliance_pct=daily_sla)

    bronze_ready >> wait_bronze_file >> run_spark_medallion >> [daily_sla, hourly_heatmap]
    [daily_sla, hourly_heatmap] >> audit_done

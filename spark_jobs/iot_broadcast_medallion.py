import argparse
import json
import logging
import os

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F 
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


logging.basicConfig(
    level = logging.INFO,
    format = "%(asctime)s | %(levelname)s | %(message)s"
)


def clear_gold_partition(report_date: str, db_cfg: dict) -> None:
    conn = psycopg2.connect(
        host = db_cfg["host"],
        port = db_cfg["port"],
        user = db_cfg["user"],
        password = db_cfg["password"],
        dbname = db_cfg["dbname"],
    )
    try: 
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM gold_daily_zone_sla_summary WHERE report_date = %s;", (report_date,))
                cur.execute("DELETE FROM gold_hourly_zone_heatmap WHERE report_date = %s;", (report_date,))
    finally:
        conn.close()


def run_iot_broadcast_medallion(process_date: str) -> None:
    bronze_file = f"/data_lake/bronze/dt={process_date}/telemetry.jsonl"
    silver_clean_dir = f"/data_lake/silver/clean_telemetry/dt={process_date}/"
    silver_quarantine_dir = f"/data_lake/silver/quarantine/dt={process_date}/"
    metrics_dir = f"/data_lake/metrics/dt={process_date}"
    os.makedirs(metrics_dir, exist_ok=True)

    db_cfg = {
        "host": os.getenv("POSTGRES_HOST", "postgres_dw"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "iot_logistics_dw"),
        "user": os.getenv("POSTGRES_USER", "serhat_bde"),
        "password": os.getenv("POSTGRES_PASSWORD", ""),
    }
    jdbc_url = f"jdbc:postgresql://{db_cfg['host']}:{db_cfg['port']}/{db_cfg['dbname']}"

    spark = (
        SparkSession.builder.appName(f"IoT_Broadcast_Medallion_{process_date}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("ping_id", StringType(), True),
        StructField("courier_id", StringType(), True),
        StructField("zone_id", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True),
        StructField("speed_kmh", DoubleType(), True),
        StructField("battery_pct", DoubleType(), True),
        StructField("cargo_temp_c", DoubleType(), True),
        StructField("delivery_status", StringType(), True),
        StructField("delivery_elapsed_min", DoubleType(), True),
        StructField("event_ts", StringType(), True),
    ])

    df_bronze = spark.read.schema(schema).json(bronze_file)
    bronze_count = df_bronze.count()

    df_dedup = df_bronze.dropDuplicates(["ping_id"])

    # 1. Silver: IoT Donanım Sensör Arızalarını Karantinaya Ayır 
    df_tagged = df_dedup.withColumn(
        "reject_reason", 
        F.when(
            F.col("ping_id").isNull() | F.col("courier_id").isNull() | F.col("zone_id").isNull(),
            F.lit("MISSING_IDENTIFIERS"),
        )
        .when(
            F.col("lat").isNull()
            | F.col("lon").isNull()
            | (~F.col("lat").between(40.5, 41.5))
            | (~F.col("lon").between(28.5, 29.5)),
            F.lit("GPS_NULL_ISLAND_OR_OUT_OF_BOUNDS"),
        )
        .when(
            F.col("battery_pct").isNull() | (~F.col("battery_pct").between(0.0, 100.0)),
            F.lit("BATTERY_SENSOR_FAULT"),
        )
        .when(
            F.col("speed_kmh").isNull() | (~F.col("speed_kmh").between(0.0, 160.0)),
            F.lit("SPEED_SENSOR_FAULT"),
        )
        .otherwise(F.lit(None)),
    )

    df_quarantine = df_tagged.filter(F.col("reject_reason").isNotNull())
    quarantine_count = df_quarantine.count()
    df_quarantine.write.mode("overwrite").parquet(silver_quarantine_dir)

    df_silver = df_tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    df_silver.write.mode("overwrite").parquet(silver_clean_dir)


    # 2. Yıldız Şeması Boyut Tablosunu Oku & Sıfır-Shuffle BROADCAST HASH JOIN Yap
    df_zones = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "dim_city_zones")
        .option("user", db_cfg["user"])
        .option("password", db_cfg["password"])
        .option("driver", "org.postgresql.Driver")
        .load()
        .select("zone_id", "zone_name", "district_side", "speed_limit_kmh", "sla_target_min")
    )

    df_enriched = df_silver.join(F.broadcast(df_zones), on = "zone_id", how = "inner").cache()
    clean_count = df_enriched.count()
    df_enriched.createOrReplaceTempView("enriched_telemetry")

    
    # 3. Gold Tablo 1: Her Bölgenin Kendi Özel SLA ve Hız Sınırına Göre Günlük Performansı
    df_daily_sla = spark.sql(f"""
        SELECT
            TO_DATE('{process_date}') AS report_date,
            zone_id,
            zone_name,
            district_side,
            CAST(COUNT(DISTINCT courier_id) AS INT) AS active_couriers,
            CAST(SUM(CASE WHEN delivery_status = 'delivered' THEN 1 ELSE 0 END) AS INT) AS completed_deliveries,
            COALESCE(
                ROUND(AVG(CASE WHEN delivery_status = 'delivered' THEN delivery_elapsed_min END), 2), 0.0) AS avg_delivery_min,
            COALESCE(
                ROUND(
                    100.0 * SUM(
                        CASE
                            WHEN delivery_status = 'delivered' AND delivery_elapsed_min <= sla_target_min
                            THEN 1 ELSE 0
                        END
                    ) / NULLIF(SUM(CASE WHEN delivery_status = 'delivered' THEN 1 ELSE 0 END), 0), 2
                ), 100.0
            ) AS sla_compliance_pct,
            ROUND(
                100.0 * SUM(CASE WHEN speed_kmh > CAST(speed_limit_kmh AS DOUBLE) THEN 1 ELSE 0 END) / NULLIF (COUNT(*), 0), 2) AS overspeed_rate_pct,
            ROUND(
                100.0 * SUM(CASE WHEN cargo_temp_c > 8.0 THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0),
                2
            ) AS cold_chain_breach_pct
        FROM enriched_telemetry
        GROUP BY zone_id, zone_name, district_side
    """)

    
    # 4. Gold Tablo 2: Saatlik x Bölgesel Trafik Hızı ve Yoğunluk Isı Haritası (Superset Heatmap)
    df_hourly_heatmap = spark.sql(f"""
        SELECT
            TO_DATE('{process_date}') AS report_date,
            CAST(HOUR(TO_TIMESTAMP(event_ts)) AS INT) AS hour_utc,
            zone_id,
            zone_name,
            CAST(COUNT(DISTINCT courier_id) AS INT) AS active_couriers,
            ROUND(AVG(speed_kmh), 2) AS avg_speed_kmh,
            ROUND(AVG(delivery_elapsed_min), 2) AS avg_elapsed_min,
            CAST(COUNT(*) AS INT) AS telemetry_pings
        FROM enriched_telemetry
        GROUP BY CAST(HOUR(TO_TIMESTAMP(event_ts)) AS INT), zone_id, zone_name
    """)

    clear_gold_partition(process_date, db_cfg)

    for df_out, table_name in [
        (df_daily_sla, "gold_daily_zone_sla_summary"),
        (df_hourly_heatmap, "gold_hourly_zone_heatmap"),
    ]:
        (
            df_out.write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", table_name)
            .option("user", db_cfg["user"])
            .option("password", db_cfg["password"])
            .option("driver", "org.postgresql.Driver")
            .mode("append")
            .save()
        )

    metrics = {
        "report_date": process_date,
        "bronze_rows": int(bronze_count),
        "clean_silver_rows": int(clean_count),
        "quarantined_rows": int(quarantine_count),
    }
    with open(f"{metrics_dir}/spark_metrics.json", "w", encoding="utf-8") as mf:
        json.dump(metrics, mf, indent=2)

    logging.info(f"IoT Broadcast Medallion tamamlandı -> {metrics}")
    df_enriched.unpersist()
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--process-date", required=True)
    args = parser.parse_args()
    run_iot_broadcast_medallion(args.process_date)
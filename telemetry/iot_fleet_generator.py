from datetime import datetime, timezone
import json
import logging
import os
import random
import time

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

logging.basicConfig(
    level = logging.INFO,
    format = "%(asctime)s | %(levelname)s | %(message)s"
)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "iot.telemetry.v1")
FLEET_SIZE = int(os.getenv("FLEET_SIZE", 60))
BRONZE_BASE_DIR = "/data_lake/bronze"

# İstanbul 6 bölge GPS merkezleri (dim_city_zones ile uyumlu)
ZONE_CENTERS = {
    "Z01": (40.985000, 29.028000),  # Kadikoy_Moda
    "Z02": (41.069000, 29.013000),  # Besiktas_Levent
    "Z03": (41.063000, 28.992000),  # Sisli_Mecidiyekoy
    "Z04": (41.026000, 29.015000),  # Uskudar_Merkez
    "Z05": (40.992000, 29.112000),  # Atasehir_Finans
    "Z06": (40.924000, 29.131000),  # Maltepe_Sahil
}

ZONE_IDS = list(ZONE_CENTERS.keys())


def now_utc_sql_ts() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def ensure_topic(num_partitions: int = 6) -> None:
    admin = KafkaAdminClient(bootstrap_servers = BOOTSTRAP_SERVERS, client_id = "iot_admin")
    try:
        if TOPIC_NAME in admin.list_topics():
            logging.info(f"Topic zaten mevcut: '{TOPIC_NAME}'")
            return
        topic = NewTopic(name = TOPIC_NAME, num_partitions = num_partitions, replication_factor = 1)
        admin.create_topics(new_topics = [topic], validate_only = False)
        logging.info(f"Yeni Topic oluşturuldu -> '{TOPIC_NAME}' ({num_partitions}) Partition")
    except TopicAlreadyExistsError:
        logging.info(f"Topic zaten mevcut: '{TOPIC_NAME}'")
    finally:
        admin.close()


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers = BOOTSTRAP_SERVERS,
        client_id = "iot_fleet_generator",
        acks = "all",
        key_serializer = lambda k: k.encode("utf-8"),
        value_serializer = lambda v: json.dumps(v).encode("utf-8")
    )


def init_fleet(size: int) -> list[dict]:
    fleet = []
    for idx in range(1, size + 1):
        zid = ZONE_IDS[(idx -1) % len(ZONE_IDS)]
        clat, clon = ZONE_CENTERS[zid]
        fleet.append({
            "courier_id": f"courier_{idx:03d}",
            "zone_id": zid,
            "lat": clat + random.uniform(-0.006, 0.006),
            "lon": clon + random.uniform(-0.006, 0.006),
            "battery_pct": 9.5 if idx in (13, 42) else random.uniform(35.0, 98.0),
            "elapsed_min": 38.0 if idx in (8,31) else random.uniform(2.0, 22.0),
            "target_duration": random.uniform(41.0, 48.0) if idx in (8, 31, 55) else random.uniform(16.0, 33.0),
        })
    return fleet


def step_courier(c: dict, seq: int) -> dict:
    clat, clon = ZONE_CENTERS[c["zone_id"]]
    # Bölge merkezinden çok uzaklaşmadan gerçekçi sokak hareketi 
    c["lat"] = round(clat + max(-0.010, min (0.010, (c["lat"] - clat) + random.uniform(-0.0008, 0.0008))), 6)
    c["lon"] = round(clon + max(-0.010, min(0.010, (c["lon"] - clon) + random.uniform(-0.0008, 0.0008))), 6)
    
    c["battery_pct"] = round(c["battery_pct"] - random.uniform(0.03, 0.10), 2)
    if c["battery_pct"] < 5.0:
        c["battery_pct"] = 98.0 # İstasyon batarya değişimi (swap)

    c["elapsed_min"] = round(c["elapsed_min"] + random.uniform(0.4, 1.1), 2)
    if c["elapsed_min"] >= c["target_duration"]:
        status = "delivered"
        reported_elapsed = c["elapsed_min"]
        c["elapsed_min"] = 1.0
        c["target_duration"] = random.uniform(16.0, 38.0)
    else: 
        status = "in_transit"
        reported_elapsed = c["elapsed_min"]

    # Normal değerler + belirli kuryelerde gerçekçi saha krizleri 
    idx_num = int(c["courier_id"].split("_")[1])
    speed = round(random.uniform(78.0, 92.0) if idx_num in (7, 19) else random.uniform(18.0, 56.0), 2)
    cargo_temp = round(random.uniform(9.5, 12.8) if idx_num in (25, 51) else random.uniform(2.0, 5.6), 2)
    lat, lon, battery = c["lat"], c["lon"], c["battery_pct"]

    # %2.5 ihtimalle gerçek IoT donanım sensör arızası (Silver Karantina için)
    fault_roll = random.random()
    if fault_roll < 0.012:
        lat, lon = 0.0, 0.0 # Tünelde uygu kaybı -> Null Island (0, 0)
    elif fault_roll < 0.019:
        battery = 145.0 # Bozuk batarya voltaj okuması
    elif fault_roll < 0.025:
        speed = -15.0 # Bozuk tekerlek hız enkoderi
    
    return {
        "ping_id": f"iot-{int(time.time() * 1000)}-{seq}",
        "courier_id": c["courier_id"],
        "zone_id": c["zone_id"],
        "lat": lat, 
        "lon": lon,
        "speed_kmh": speed,
        "battery_pct": battery, 
        "cargo_temp_c": cargo_temp, 
        "delivery_status": status,
        "delivery_elapsed_min": reported_elapsed,
        "event_ts": now_utc_sql_ts(),
    }


def append_bronze(ping: dict) -> None: 
    date_str = ping["event_ts"][:10]
    bronze_dir = f"{BRONZE_BASE_DIR}/dt={date_str}"
    os.makedirs(bronze_dir, exist_ok=True)
    with open(f"{bronze_dir}/telemetry.jsonl", "a", encoding = "utf-8") as bf:
        bf.write(json.dumps(ping) + "\n")


def main() -> None: 
    ensure_topic(num_partitions = 6)
    producer = create_producer()
    fleet = init_fleet(size = FLEET_SIZE)
    logging.info(f"İstanbul IoT Filosu aktif! {FLEET_SIZE} kuryeden canlı telemetri akıyor...")
    seq = 0
    while True:
            for courier in fleet:
                seq += 1
                ping = step_courier(courier, seq)
                producer.send(TOPIC_NAME, key = ping["courier_id"], value = ping)
                append_bronze(ping)
            
            producer.flush()
            if seq % 300 == 0:
                logging.info(
                    f"[IOT TELEMETRI] {seq} sensör sinyali işlendi | Örnek: {ping['courier_id']} "
                    f"({ping['zone_id']}) -> {ping['speed_kmh']} km/s | Batarya: %{ping['battery_pct']} | Çanta: {ping['cargo_temp_c']}°C"
                )
            time.sleep(0.5)
        

if __name__ == "__main__":
    main()


            
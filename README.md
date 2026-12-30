# 🚍 Smart City Courier Fleet, Cold-Chain IoT & Geo-Analytics Lakehouse Platform

İstanbul'un 6 lojistik bölgesinde sahada görev yapan 60 kuryelik filodan akan canlı **GPS, hız, batarya ve soğuk zincir (`°C`)** IoT sensör telemetrisini (**Apache Kafka + Apache Flink**) ile gerçek zamanlı harita koordinatlarına ve saha güvenlik alarmlarına dönüştüren; eşzamanlı olarak **Yıldız Şeması (`Star Schema`)** ve **PySpark `Broadcast Hash Join`** mimarisiyle (**Apache Spark + Apache Airflow**) donanım sensör arızalarını karantinaya ayırıp bölge bazlı SLA uyum analizlerini **PostgreSQL**, **Grafana (`Geomap`)** ve **Apache Superset** üzerinde sunan uçtan uca veri mühendisliği platformu.

---

## 🏗️ Mimari Tasarım (Geo-IoT Lambda + Star-Schema Medallion Lakehouse)

1. **🟢 Durumlu (Stateful) IoT Telemetri Akışı:** Sahadaki 60 kuryenin gerçekçi sokak hareketini, batarya deşarj/değişim döngüsünü, soğuk zincir çanta sıcaklığını ve tünel içi **Null Island `(0.0, 0.0)`** GPS kaybı / voltaj sıçraması gibi gerçek donanım arızalarını dar bantlı M2M formatında (`zone_id` koduyla) Kafka'ya ve Bronze Data Lake'e akıtır.
2. **🔴 Hız Katmanı (Speed Layer — Flink 1.19 Stateful SQL):** İstanbul **Coğrafi Sınır Kutusu (`Geo-Bounding Box`)** filtresiyle bozuk GPS sinyallerini canlı akışta eler; `10sn TUMBLE` pencerelerde bölgesel canlı filo yoğunluğu ve harita ağırlık merkezlerini, `30sn / 10sn HOP` pencerelerde ise **4 kurallı saha güvenlik alarmlarını** PostgreSQL'e `Upsert` eder.
3. **🔵 Yığın Katmanı (Batch Layer — Airflow + PySpark 3.5 `Broadcast Join`):** Yüz binlerce sensör sinyalini tekilleştirir, bozuk donanım okumalarını **Silver Karantina** katmanına ayırır ve temiz Parquet verisini PostgreSQL'deki `dim_city_zones` boyut tablosuyla **Sıfır-Shuffle `Broadcast Hash Join` (`F.broadcast`)** yaparak her bölgeyi kendi özel hız sınırı ve SLA teslimat hedefiyle denetler.

```mermaid
flowchart LR
    IOT["60-Courier Stateful IoT Fleet\n(GPS, Battery, Cold-Chain °C)"] -->|"key=courier_id"| KFK["Apache Kafka 3.9 (KRaft)\n6 Partitions"]
    IOT -->|"telemetry.jsonl"| BRZ[("Data Lake: Bronze")]

    KFK --> FLK["Apache Flink 1.19 SQL\n(Geo-Bounding Box + 4 Safety Rules)"]
    FLK -->|"10s TUMBLE & 30s HOP Upsert"| PGRT[("PostgreSQL 16: rt_*")]
    DIM[("PostgreSQL 16: dim_city_zones\n(Istanbul 6 Zones Dimension)")] --> GRF["Grafana 11.3 (:3000)\nCanlı İstanbul Geomap Kokpiti"]
    PGRT --> GRF

    BRZ --> SPK["PySpark 3.5 Engine\n(F.broadcast Star-Schema Join)"]
    DIM -->|"Zero-Shuffle Broadcast"| SPK
    AIR["Apache Airflow 2.10 (:8080)\nOrkestrasyon & DQ Gates"] -.->|"Tetikler & Denetler"| SPK
    SPK -->|"Null Island (0,0) & Sensor Faults"| QRN[("Data Lake: Silver Quarantine")]
    SPK -->|"Temiz Parquet"| SLV[("Data Lake: Silver Clean")]
    SPK -->|"Idempotent DELETE + APPEND"| PGGOLD[("PostgreSQL 16: gold_* & audit")]
    PGGOLD --> SUP["Apache Superset 4.1 (:8088)\nSLA & Saatlik Yoğunluk Stüdyosu"]
```

---

## 🛠️ Teknoloji Yığını ve Öne Çıkan Mühendislik Çözümleri

| Katman | Teknoloji | Öne Çıkan Mühendislik Kararı |
| :--- | :--- | :--- |
| **IoT Veri Üretimi** | Python `3.12` + `kafka-python-ng` | Durumlu (stateful) kurye fiziği, M2M dar bantlı `zone_id` yükü ve `%2.5` donanım sensör arızası enjeksiyonu |
| **Mesaj Omurgası** | Apache Kafka `3.9.0` (KRaft) | 6 Partition, `key=courier_id` ile dengeli iş yükü ve kesintisiz Watermark ilerleyişi |
| **Akış İşleme** | Apache Flink `1.19.1` | Geo-Bounding Box (`40.5–41.5 N, 28.5–29.5 E`), `11 cm` GPS hassasiyeti (`NUMERIC(9,6)`) ve 4 kurallı güvenlik motoru |
| **Yığın & Star Schema** | PySpark `3.5.3` | `F.broadcast(df_zones)` ile **Sıfır-Shuffle Broadcast Hash Join**, donanım karantinası ve bölge özel SLA denetimi |
| **Orkestrasyon & DQ** | Apache Airflow `2.10.4` | Paralel Veri Kalite Kapıları (`DQ Gates`), `pipeline_audit_log` ve `800K+` satır bellek yönetimi |
| **Veri Ambarı** | PostgreSQL `16` | Yıldız Şeması (`dim_city_zones` + `rt_*` + `gold_*`) ve izole `airflow_meta` / `superset_meta` veritabanları |
| **Coğrafi & Analitik BI** | Grafana `11.3` & Superset `4.1.1` | OpenStreetMap tabanlı **Canlı İstanbul `Geomap` Haritası** + sıfır tıklamalı Superset 4.1 Bootstrap |

---

## 🚨 Canlı Yakalanan 4 Saha Güvenlik Kuralı ve Donanım Karantinası

* **`COLD_CHAIN_TEMP_BREACH`:** Gıda/ilaç taşıyan soğuk zincir çantasının `8.0 °C` üzerine çıkması.
* **`LOW_BATTERY_STRAND_RISK`:** Aktif teslimattaki elektrikli kurye bataryasının `%12.0` altına düşmesi.
* **`RECKLESS_OVERSPEED_HAZARD`:** Şehir içi trafikte `75.0 km/s` üzeri tehlikeli hız yapılması.
* **`SEVERE_SLA_DELAY`:** Aktif teslimat süresinin `40.0` dakikayı aşması.
* **Silver Donanım Karantinası:** Tünel içi uydu kaybı (`GPS_NULL_ISLAND_OR_OUT_OF_BOUNDS`), voltaj sıçraması (`BATTERY_SENSOR_FAULT`) ve enkoder hatası (`SPEED_SENSOR_FAULT`) kayıtları silinmez; kanıt olarak `silver/quarantine` Parquet dizinine ayrılır.

---

## 📂 Proje Klasör Yapısı

```text
smart_city_iot_logistics/
├── .env.example                           # Şifresiz ortam değişkenleri şablonu
├── docker-compose.yml                     # Modüler profilli (stream / batch / bi / all) altyapı
├── sql/
│   └── 01_init_iot_dw.sql                 # Star Schema (dim_city_zones + İstanbul 6 bölge + rt_* + gold_*)
├── telemetry/                             # 60 kuryelik durumlu İstanbul GPS & Soğuk Zincir üreteci
├── flink/
│   ├── Dockerfile                         # Kafka ve JDBC konektörlü Flink 1.19 imajı
│   └── jobs/fleet_status_and_safety_engine.sql
├── airflow/
│   └── Dockerfile                         # OpenJDK 17 + PySpark 3.5.3 entegre Airflow imajı
├── spark_jobs/
│   └── iot_broadcast_medallion.py         # Sensör karantinası ve F.broadcast() Star-Schema Join
├── dags/
│   └── iot_medallion_dag.py               # Günlük Medallion DAG ve paralel DQ kontrolleri
├── grafana/
│   ├── dashboards/iot_istanbul_fleet_cockpit.json
│   └── provisioning/                      # Otomatik PostgreSQL datasource & dashboard ayarları
└── superset/
    ├── Dockerfile                         # PostgreSQL sürücülü Superset 4.1.1 imajı
    ├── superset_config.py                 # Ortam değişkeni tabanlı güvenli yapılandırma
    └── superset_bootstrap.sh              # Otomatik DB şema kurulumu ve veri ambarı kaydı
```

---

## 🚀 Hızlı Kurulum ve Çalıştırma (Quickstart)

### 1. Ortam Değişkenlerini Hazırlayın
```bash
cp .env.example .env
# .env dosyasındaki CHANGE_ME alanlarını kendi yerel şifrelerinizle güncelleyin
```

### 2. Çekirdek Yıldız Şeması Veri Ambarını Başlatın (PostgreSQL 16)
```bash
docker compose up -d postgres_dw
```

### 3. Canlı IoT Telemetri Akışı ve Flink Güvenlik Motorunu Çalıştırın (`stream` Profili)
```bash
docker compose --profile stream up --build -d

# Flink SQL sürekli harita ve 4 kurallı saha güvenlik motorunu kümeye gönderin:
docker exec iot_flink_jobmanager bash -c '
  sed -e "s/__PG_DB__/$POSTGRES_DB/g" \
      -e "s/__PG_USER__/$POSTGRES_USER/g" \
      -e "s/__PG_PASS__/$POSTGRES_PASSWORD/g" \
      /opt/flink/jobs/fleet_status_and_safety_engine.sql > /tmp/run_job.sql &&
  /opt/flink/bin/sql-client.sh -f /tmp/run_job.sql &&
  rm -f /tmp/run_job.sql
'
```
* **Flink Web UI:** `http://localhost:8081`
* **Grafana Canlı İstanbul Harita Kokpiti:** `http://localhost:3000`

### 4. Broadcast Join Medallion Batch & Veri Kalite Hattını Çalıştırın (`batch` Profili)
*(16 GB RAM'li sistemlerde isteğe bağlı olarak önce `docker compose --profile stream stop telemetry_generator kafka flink-jobmanager flink-taskmanager` komutuyla akış katmanını dinlenmeye alabilirsiniz.)*
```bash
docker compose --profile batch up --build -d
```
* **Airflow Web UI:** `http://localhost:8080` (`iot_broadcast_medallion_daily` DAG'ı).

### 5. Coğrafi Harita ve Kurumsal BI Katmanı (`bi` Profili)
```bash
docker compose --profile bi up --build -d
```
* **Grafana Canlı İstanbul `Geomap` Kokpiti:** `http://localhost:3000`
* **Apache Superset 4.1 SLA & Yoğunluk Stüdyosu:** `http://localhost:8088` (`IoT_Logistics_Postgres_DW` otomatik tanımlı gelir).
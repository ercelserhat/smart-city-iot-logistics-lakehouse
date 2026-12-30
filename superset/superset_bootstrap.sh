#!/bin/bash
set -e

echo "[SUPERSET] Metadata veritabani semasi guncelleniyor..."
superset db upgrade

echo "[SUPERSET] Admin kullanicisi olusturuluyor..."
superset fab create-admin \
  --username "${SUPERSET_ADMIN_USER}" \
  --firstname Serhat \
  --lastname BDE \
  --email serhat@bigdata.com \
  --password "${SUPERSET_ADMIN_PASSWORD}" || true

echo "[SUPERSET] Roller ve yetkiler baslatiliyor..."
superset init

echo "[SUPERSET] IoT_Logistics_Postgres_DW veri ambari otomatik kaydediliyor..."
superset set-database-uri \
  -d "IoT_Logistics_Postgres_DW" \
  -u "postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres_dw:5432/${POSTGRES_DB}"

echo "[SUPERSET] Web sunucusu baslatiliyor (Port 8088)..."
exec /usr/bin/run-server.sh
#!/bin/bash
# =====================================================================
#  ClickHouse başlangıç betiği
#  Sadece veritabanı İLK KEZ oluşturulurken çalışır.
#  Bu dosyayı değiştirdiyseniz:  docker compose down -v  ve  docker compose up -d
#
#  Kafka kanalı -> kafka_* tablosu -> MATERIALIZED VIEW -> kalıcı tablo
# =====================================================================
set -e

clickhouse client -n \
  --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
  --database "$CLICKHOUSE_DB" <<-EOSQL

-- =========================================================
-- 1) HAM ÖLÇÜMLER  (Kafka kanalı: ${TOPIC_HAM}, gönderen: SUMO köprüsü)
-- =========================================================

-- Asıl tablo: veriler burada kalıcı durur
CREATE TABLE IF NOT EXISTS ham_olcumler
(
    kosu_id          LowCardinality(String),
    kavsak           LowCardinality(String),
    yon              LowCardinality(String),
    sim_zamani       Float64,
    kuyruk           UInt32,
    bekleme          Float64,
    hiz              Float64,
    doluluk          Float64,
    gecen_arac       UInt32,
    aktif_plan       LowCardinality(String),
    gonderim_zamani  DateTime64(3),
    alinma_zamani    DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (kosu_id, kavsak, yon, gonderim_zamani);

-- Kafka tablosu: kanalı dinler, veri tutmaz
CREATE TABLE IF NOT EXISTS kafka_ham
(
    kosu_id String, kavsak String, yon String, sim_zamani Float64,
    kuyruk UInt32, bekleme Float64, hiz Float64, doluluk Float64,
    gecen_arac UInt32, aktif_plan String, gonderim_zamani Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '${KAFKA_IC_ADRES}',
         kafka_topic_list = '${TOPIC_HAM}',
         kafka_group_name = 'clickhouse_ham',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100,
         input_format_skip_unknown_fields = 1;

-- Taşıyıcı: Kafka tablosuna gelen her mesajı asıl tabloya yazar
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_ham TO ham_olcumler AS
SELECT kosu_id, kavsak, yon, sim_zamani, kuyruk, bekleme, hiz, doluluk,
       gecen_arac, aktif_plan,
       fromUnixTimestamp64Milli(gonderim_zamani) AS gonderim_zamani
FROM kafka_ham;

EOSQL

echo "ClickHouse tablolari olusturuldu."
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

-- =========================================================
-- 2) KAVŞAK ÖZETLERİ  (Kafka kanalı: ${TOPIC_OZET}, gönderen: Spark)
--    Spark aynı pencereyi birden çok kez güncelleyebilir;
--    ReplacingMergeTree en son halini tutar. Sorgularda FINAL kullanın.
-- =========================================================
CREATE TABLE IF NOT EXISTS kavsak_ozetleri
(
    kosu_id              LowCardinality(String),
    kavsak               LowCardinality(String),
    yon                  LowCardinality(String),
    pencere_baslangic    DateTime64(3),
    pencere_bitis        DateTime64(3),
    ort_kuyruk           Float64,
    max_kuyruk           UInt32,
    ort_bekleme          Float64,
    ort_hiz              Float64,
    ort_doluluk          Float64,
    gecen_arac           UInt32,
    kayit_sayisi         UInt32,
    son_gonderim_zamani  DateTime64(3),
    ozet_zamani          DateTime64(3)
)
ENGINE = ReplacingMergeTree(ozet_zamani)
ORDER BY (kosu_id, kavsak, yon, pencere_bitis);

CREATE TABLE IF NOT EXISTS kafka_ozet
(
    kosu_id String, kavsak String, yon String,
    pencere_baslangic Int64, pencere_bitis Int64,
    ort_kuyruk Float64, max_kuyruk UInt32, ort_bekleme Float64,
    ort_hiz Float64, ort_doluluk Float64, gecen_arac UInt32,
    kayit_sayisi UInt32, son_gonderim_zamani Int64, ozet_zamani Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '${KAFKA_IC_ADRES}',
         kafka_topic_list = '${TOPIC_OZET}',
         kafka_group_name = 'clickhouse_ozet',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_ozet TO kavsak_ozetleri AS
SELECT kosu_id, kavsak, yon,
       fromUnixTimestamp64Milli(pencere_baslangic)   AS pencere_baslangic,
       fromUnixTimestamp64Milli(pencere_bitis)       AS pencere_bitis,
       ort_kuyruk, max_kuyruk, ort_bekleme, ort_hiz, ort_doluluk,
       gecen_arac, kayit_sayisi,
       fromUnixTimestamp64Milli(son_gonderim_zamani) AS son_gonderim_zamani,
       fromUnixTimestamp64Milli(ozet_zamani)         AS ozet_zamani
FROM kafka_ozet;

-- =========================================================
-- 3) SİNYAL KARARLARI  (Kafka kanalı: ${TOPIC_KOMUT}, gönderen: karar servisi)
-- =========================================================
CREATE TABLE IF NOT EXISTS sinyal_kararlari
(
    kosu_id              LowCardinality(String),
    kavsak               LowCardinality(String),
    eski_plan            LowCardinality(String),
    yeni_plan            LowCardinality(String),
    yogunluk             LowCardinality(String),
    sebep                String,
    son_gonderim_zamani  DateTime64(3),
    karar_zamani         DateTime64(3)
)
ENGINE = MergeTree
ORDER BY (kosu_id, kavsak, karar_zamani);

CREATE TABLE IF NOT EXISTS kafka_komut
(
    kosu_id String, kavsak String, eski_plan String, yeni_plan String,
    yogunluk String, sebep String,
    son_gonderim_zamani Int64, karar_zamani Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '${KAFKA_IC_ADRES}',
         kafka_topic_list = '${TOPIC_KOMUT}',
         kafka_group_name = 'clickhouse_komut',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_komut TO sinyal_kararlari AS
SELECT kosu_id, kavsak, eski_plan, yeni_plan, yogunluk, sebep,
       fromUnixTimestamp64Milli(son_gonderim_zamani) AS son_gonderim_zamani,
       fromUnixTimestamp64Milli(karar_zamani)        AS karar_zamani
FROM kafka_komut;

-- =========================================================
-- 4) SİNYAL UYGULAMALARI + GECİKME  (Kafka kanalı: ${TOPIC_UYGULAMA}, gönderen: SUMO köprüsü)
--    uctan_uca_gecikme_ms = ışığın değiştiği an - verinin SUMO'dan çıktığı an
-- =========================================================
CREATE TABLE IF NOT EXISTS sinyal_uygulamalari
(
    kosu_id              LowCardinality(String),
    kavsak               LowCardinality(String),
    plan                 LowCardinality(String),
    sim_zamani           Float64,
    son_gonderim_zamani  DateTime64(3),
    karar_zamani         DateTime64(3),
    uygulama_zamani      DateTime64(3),
    analiz_gecikme_ms    Int64 MATERIALIZED toUnixTimestamp64Milli(karar_zamani)    - toUnixTimestamp64Milli(son_gonderim_zamani),
    uygulama_gecikme_ms  Int64 MATERIALIZED toUnixTimestamp64Milli(uygulama_zamani) - toUnixTimestamp64Milli(karar_zamani),
    uctan_uca_gecikme_ms Int64 MATERIALIZED toUnixTimestamp64Milli(uygulama_zamani) - toUnixTimestamp64Milli(son_gonderim_zamani)
)
ENGINE = MergeTree
ORDER BY (kosu_id, kavsak, uygulama_zamani);

CREATE TABLE IF NOT EXISTS kafka_uygulama
(
    kosu_id String, kavsak String, plan String, sim_zamani Float64,
    son_gonderim_zamani Int64, karar_zamani Int64, uygulama_zamani Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '${KAFKA_IC_ADRES}',
         kafka_topic_list = '${TOPIC_UYGULAMA}',
         kafka_group_name = 'clickhouse_uygulama',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_uygulama TO sinyal_uygulamalari AS
SELECT kosu_id, kavsak, plan, sim_zamani,
       fromUnixTimestamp64Milli(son_gonderim_zamani) AS son_gonderim_zamani,
       fromUnixTimestamp64Milli(karar_zamani)        AS karar_zamani,
       fromUnixTimestamp64Milli(uygulama_zamani)     AS uygulama_zamani
FROM kafka_uygulama;

EOSQL

echo "ClickHouse tablolari olusturuldu."
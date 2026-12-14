"""
Spark Structured Streaming: trafik.ham -> pencere özetleri -> trafik.ozet

Her kavşak x giriş yönü için, kayan zaman pencerelerinde
(varsayılan: 30 saniyelik pencere, 10 saniyede bir kayar) özet çıkarır:
ortalama/en yüksek kuyruk, ortalama bekleme, hız, doluluk, geçen araç sayısı.

Spark SADECE analiz yapar, kontrol kararı VERMEZ.
Kararı karar servisi (decision_service) bu özetlere bakarak verir.

Bütün ayarlar ortam değişkenlerinden okunur (bkz. .env ve docker-compose.yml).
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

# ---------------------------------------------------------------------
# Ayarlar (.env -> docker-compose.yml -> ortam değişkenleri)
# ---------------------------------------------------------------------
KAFKA_ADRES = os.getenv("KAFKA_IC_ADRES", "kafka:9092")
TOPIC_HAM = os.getenv("TOPIC_HAM", "trafik.ham")
TOPIC_OZET = os.getenv("TOPIC_OZET", "trafik.ozet")
PENCERE = os.getenv("SPARK_PENCERE", "30 seconds")        # pencere uzunluğu
KAYDIRMA = os.getenv("SPARK_KAYDIRMA", "10 seconds")      # pencerenin kayma adımı
GECIKME_TOLERANSI = os.getenv("SPARK_WATERMARK", "5 seconds")  # geç gelen veri payı
TETIK = os.getenv("SPARK_TETIK", "2 seconds")             # ne sıklıkla hesaplasın
CHECKPOINT = os.getenv("SPARK_CHECKPOINT", "/tmp/spark-checkpoint/trafik_ozet")

# trafik.ham mesajının şeması (docs/mesaj_formati.md ile aynı)
HAM_SEMA = StructType([
    StructField("kosu_id", StringType()),
    StructField("kavsak", StringType()),
    StructField("yon", StringType()),
    StructField("sim_zamani", DoubleType()),
    StructField("kuyruk", LongType()),
    StructField("bekleme", DoubleType()),
    StructField("hiz", DoubleType()),
    StructField("doluluk", DoubleType()),
    StructField("gecen_arac", LongType()),
    StructField("aktif_plan", StringType()),
    StructField("gonderim_zamani", LongType()),
])


def olcumleri_coz(ham_df):
    """Kafka'dan gelen ham baytları JSON olarak çözüp sütunlara ayırır."""
    return (
        ham_df
        .select(F.from_json(F.col("value").cast("string"), HAM_SEMA).alias("m"))
        .select("m.*")
        .where(F.col("kavsak").isNotNull() & F.col("gonderim_zamani").isNotNull())
        # Olay zamanı: ölçümün SUMO'dan gönderildiği an (milisaniye -> zaman damgası)
        .withColumn("olay_zamani", F.timestamp_millis(F.col("gonderim_zamani")))
    )


def ozet_hesapla(olcum_df):
    """Kayan pencerelerle kavşak x yön başına özet çıkarır."""
    pencereli = (
        olcum_df
        # Watermark: GECIKME_TOLERANSI kadar geç gelen veriyi de kabul et,
        # pencere bu süre de geçince kapanır ve sonucu BİR KEZ yazılır.
        .withWatermark("olay_zamani", GECIKME_TOLERANSI)
        .groupBy(
            F.window("olay_zamani", PENCERE, KAYDIRMA).alias("pencere"),
            "kosu_id", "kavsak", "yon",
        )
        .agg(
            F.round(F.avg("kuyruk"), 2).alias("ort_kuyruk"),
            F.max("kuyruk").alias("max_kuyruk"),
            F.round(F.avg("bekleme"), 2).alias("ort_bekleme"),
            F.round(F.avg("hiz"), 2).alias("ort_hiz"),
            F.round(F.avg("doluluk"), 2).alias("ort_doluluk"),
            F.sum("gecen_arac").alias("gecen_arac"),
            F.count(F.lit(1)).alias("kayit_sayisi"),
            # Penceredeki en yeni ölçümün gönderim zamanı (gecikme ölçümü için)
            F.max("gonderim_zamani").alias("son_gonderim_zamani"),
        )
    )
    return pencereli.select(
        "kosu_id", "kavsak", "yon",
        F.unix_millis(F.col("pencere.start")).alias("pencere_baslangic"),
        F.unix_millis(F.col("pencere.end")).alias("pencere_bitis"),
        "ort_kuyruk", "max_kuyruk", "ort_bekleme", "ort_hiz", "ort_doluluk",
        "gecen_arac", "kayit_sayisi", "son_gonderim_zamani",
        F.unix_millis(F.current_timestamp()).alias("ozet_zamani"),
    )


def kafka_mesajina_cevir(ozet_df):
    """Her özet satırını Kafka mesajına çevirir: anahtar = kavşak, değer = JSON."""
    return ozet_df.select(
        F.col("kavsak").alias("key"),
        F.to_json(F.struct(*ozet_df.columns)).alias("value"),
    )


def main():
    spark = (
        SparkSession.builder
        .appName("trafik_ozet")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[trafik_ozet] Kafka: {KAFKA_ADRES}  {TOPIC_HAM} -> {TOPIC_OZET}")
    print(f"[trafik_ozet] Pencere: {PENCERE}, kayma: {KAYDIRMA}, "
          f"watermark: {GECIKME_TOLERANSI}, tetik: {TETIK}")

    ham = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_ADRES)
        .option("subscribe", TOPIC_HAM)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    cikti = kafka_mesajina_cevir(ozet_hesapla(olcumleri_coz(ham)))

    sorgu = (
        cikti.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_ADRES)
        .option("topic", TOPIC_OZET)
        .option("checkpointLocation", CHECKPOINT)
        .outputMode("append")
        .trigger(processingTime=TETIK)
        .start()
    )
    print("[trafik_ozet] Akış başladı, veri bekleniyor...")
    sorgu.awaitTermination()


if __name__ == "__main__":
    main()
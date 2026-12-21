"""
Deney koşularının ClickHouse'daki verilerini CSV olarak dışa aktarır.
analyze_results.py bu dosyaları bulursa kuyruk uzunluğu ve plan değişikliği
sayısını da analize ekler.

Deneyleri çalıştıran bilgisayarda, sistem açıkken (docker compose up -d) çalıştırın:
    py experiments/clickhouse_disa_aktar.py

Çıktı: experiments/sonuclar/clickhouse_kuyruk.csv
       experiments/sonuclar/clickhouse_kararlar.csv
       experiments/sonuclar/clickhouse_gecikme.csv
"""
import base64
import os
import urllib.parse
import urllib.request

ADRES = os.getenv("CLICKHOUSE_ADRES", "http://localhost:8123")
KULLANICI = os.getenv("CLICKHOUSE_USER", "trafik")
SIFRE = os.getenv("CLICKHOUSE_PASSWORD", "trafik123")
KLASOR = os.getenv("SONUC_KLASORU", "experiments/sonuclar")

# Sadece deney koşuları: <senaryo>_<sabit|adaptif>_seed<n>
DENEY = "match(kosu_id, '^(normal|ani_artis|serit_kapanmasi)_(sabit|adaptif)_seed[0-9]+$')"

SORGULAR = {
    # Her koşu için: her simülasyon adımında kavşaktaki toplam kuyruk (4 yönün toplamı),
    # bunun ortalaması ve en büyüğü
    "clickhouse_kuyruk.csv": f"""
        SELECT kosu_id, round(avg(k), 3) AS ort_kuyruk, max(k) AS max_kuyruk
        FROM (SELECT kosu_id, kavsak, sim_zamani, sum(kuyruk) AS k
              FROM trafik.ham_olcumler WHERE {DENEY}
              GROUP BY kosu_id, kavsak, sim_zamani)
        GROUP BY kosu_id ORDER BY kosu_id""",
    # Plan değişikliği kararları (sabit koşularda da üretildi ama uygulanmadı;
    # analizde sadece adaptif koşular sayılır)
    "clickhouse_kararlar.csv": f"""
        SELECT kosu_id, kavsak, eski_plan, yeni_plan, yogunluk, sebep,
               toUnixTimestamp64Milli(karar_zamani) AS karar_zamani_ms
        FROM trafik.sinyal_kararlari WHERE {DENEY}
        ORDER BY kosu_id, karar_zamani""",
    # Uçtan uca gecikme (sadece adaptif koşularda ışık gerçekten değişti)
    "clickhouse_gecikme.csv": f"""
        SELECT kosu_id, count() AS uygulama_sayisi,
               round(avg(uctan_uca_gecikme_ms)) AS ort_gecikme_ms,
               round(quantile(0.95)(uctan_uca_gecikme_ms)) AS p95_gecikme_ms,
               round(avg(analiz_gecikme_ms)) AS ort_analiz_ms,
               round(avg(uygulama_gecikme_ms)) AS ort_uygulama_ms
        FROM trafik.sinyal_uygulamalari WHERE {DENEY}
        GROUP BY kosu_id ORDER BY kosu_id""",
}


def sorgula(sql):
    url = ADRES + "/?" + urllib.parse.urlencode({"query": sql + " FORMAT CSVWithNames"})
    istek = urllib.request.Request(url)
    kimlik = base64.b64encode(f"{KULLANICI}:{SIFRE}".encode()).decode()
    istek.add_header("Authorization", f"Basic {kimlik}")
    with urllib.request.urlopen(istek, timeout=60) as cevap:
        return cevap.read().decode("utf-8")


def main():
    os.makedirs(KLASOR, exist_ok=True)
    for dosya, sql in SORGULAR.items():
        icerik = sorgula(sql)
        yol = os.path.join(KLASOR, dosya)
        with open(yol, "w", encoding="utf-8", newline="") as f:
            f.write(icerik)
        print(f"{yol}: {max(icerik.count(chr(10)) - 1, 0)} satır")


if __name__ == "__main__":
    main()
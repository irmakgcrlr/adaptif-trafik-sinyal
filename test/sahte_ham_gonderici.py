"""
Sahte trafik verisi gönderici (SUMO olmadan test için).

trafik.ham kanalına, İrem'in SUMO köprüsünün göndereceği formatta
sahte ölçümler gönderir. Spark, ClickHouse ve Grafana'yı SUMO hazır
olmadan denemek için kullanılır.

Kullanım (proje klasöründe):
    py test/sahte_ham_gonderici.py                       # normal trafik, Ctrl+C'ye kadar
    py test/sahte_ham_gonderici.py --senaryo yogun       # 60. sn'den sonra K1 kuzey sıkışır
    py test/sahte_ham_gonderici.py --sure 120 --hiz 5    # 120 sim-saniye, 5 kat hızlı
    py test/sahte_ham_gonderici.py --kuru                # Kafka'ya göndermeden ekrana yazar
"""
import argparse
import json
import math
import os
import random
import time

KAVSAKLAR = ["K1", "K2", "K3"]
YONLER = ["kuzey", "guney", "dogu", "bati"]


def argumanlar():
    p = argparse.ArgumentParser(description="Sahte trafik.ham verisi gönderir")
    p.add_argument("--kafka", default=os.getenv("KAFKA_ADRES", "localhost:9094"),
                   help="Kafka adresi (varsayılan: localhost:9094)")
    p.add_argument("--topic", default=os.getenv("TOPIC_HAM", "trafik.ham"))
    p.add_argument("--senaryo", choices=["normal", "yogun"], default="normal",
                   help="yogun: 60. sim-saniyeden sonra K1 kuzey kuyruğu büyür")
    p.add_argument("--sure", type=int, default=0,
                   help="Kaç sim-saniye çalışsın (0 = Ctrl+C'ye kadar)")
    p.add_argument("--hiz", type=float, default=1.0,
                   help="1 sim-saniye kaç kat hızlı geçsin (1 = gerçek zaman)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--kosu-id", default=None)
    p.add_argument("--kuru", action="store_true",
                   help="Kafka'ya göndermeden mesajları ekrana yaz")
    return p.parse_args()


def olcum_uret(rnd, kavsak, yon, t, senaryo):
    """Bir kavşak-yön için gerçekçi görünen sahte ölçüm üretir."""
    # Işık döngüsü gibi dalgalanan temel kuyruk (90 sn periyot).
    # Kuzey-güney ile doğu-batı ters fazda: biri yeşilken öbürü kırmızı.
    faz = 0 if yon in ("kuzey", "guney") else math.pi
    temel = 4 + 3 * math.sin(2 * math.pi * t / 90 + faz)

    # Yoğun senaryo: 60. saniyeden sonra K1 kuzeyde kuyruk giderek artar
    if senaryo == "yogun" and kavsak == "K1" and yon == "kuzey" and t >= 60:
        temel += min(18, (t - 60) * 0.25)

    kuyruk = max(0, int(round(temel + rnd.gauss(0, 1))))
    hiz = max(0.0, 13.0 - 0.6 * kuyruk + rnd.gauss(0, 0.8))         # m/s
    doluluk = min(100.0, max(0.0, kuyruk * 5.5 + rnd.gauss(0, 3)))  # yüzde
    bekleme = max(0.0, kuyruk * rnd.uniform(5, 15))                 # saniye
    gecen = rnd.choice([0, 0, 1, 1, 2]) if hiz > 3 else rnd.choice([0, 0, 0, 1])
    return {
        "kuyruk": kuyruk,
        "bekleme": round(bekleme, 1),
        "hiz": round(hiz, 2),
        "doluluk": round(doluluk, 1),
        "gecen_arac": gecen,
    }


def main():
    a = argumanlar()
    rnd = random.Random(a.seed)
    kosu_id = a.kosu_id or f"test_{a.senaryo}_{time.strftime('%Y%m%d_%H%M%S')}"

    uretici = None
    if not a.kuru:
        from kafka import KafkaProducer
        uretici = KafkaProducer(bootstrap_servers=a.kafka, linger_ms=20)
        print(f"Kafka'ya bağlanıldı: {a.kafka}  kanal: {a.topic}")
    print(f"Koşu kimliği: {kosu_id}  (Durdurmak için Ctrl+C)")

    t = 0
    toplam = 0
    try:
        while a.sure == 0 or t < a.sure:
            for kavsak in KAVSAKLAR:
                for yon in YONLER:
                    mesaj = {
                        "kosu_id": kosu_id,
                        "kavsak": kavsak,
                        "yon": yon,
                        "sim_zamani": float(t),
                        **olcum_uret(rnd, kavsak, yon, t, a.senaryo),
                        "aktif_plan": "normal",
                        "gonderim_zamani": int(time.time() * 1000),
                    }
                    metin = json.dumps(mesaj, ensure_ascii=False)
                    if a.kuru:
                        print(metin)
                    else:
                        # Kafka byte bekler: anahtar ve mesaj metnini UTF-8'e çeviriyoruz
                        uretici.send(a.topic, key=kavsak.encode("utf-8"),
                                     value=metin.encode("utf-8"))
                    toplam += 1
            if t % 10 == 0:
                print(f"sim_zamani={t:>5}  gönderilen toplam mesaj={toplam}")
            t += 1
            time.sleep(1.0 / a.hiz)
    except KeyboardInterrupt:
        print("\nDurduruldu.")
    finally:
        if uretici:
            uretici.flush(10)
            uretici.close()
        print(f"Bitti. Toplam {toplam} mesaj.")


if __name__ == "__main__":
    main()
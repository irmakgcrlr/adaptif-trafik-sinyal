"""Karar servisi: trafik.ozet'i okur, gerekirse sinyal.komut'a plan değişikliği yazar."""
import json
import os
import time

import yaml
from kafka import KafkaConsumer, KafkaProducer

KAFKA_ADRES = os.getenv("KAFKA_ADRES", "localhost:9094")
# Kanal (topic) adları .env'den gelir; yoksa varsayılanlar kullanılır
TOPIC_OZET = os.getenv("TOPIC_OZET", "trafik.ozet")
TOPIC_KOMUT = os.getenv("TOPIC_KOMUT", "sinyal.komut")

with open("config/config.yaml", encoding="utf-8") as f:
    AYAR = yaml.safe_load(f)["karar"]

YON_PLAN = {
    "kuzey": "kuzey_guney_oncelik",
    "guney": "kuzey_guney_oncelik",
    "dogu": "dogu_bati_oncelik",
    "bati": "dogu_bati_oncelik",
}

# Durum her koşu için ayrı tutulur (anahtarın başında kosu_id var).
# Böylece bir koşudan kalan plan bilgisi sonraki koşuya taşınmaz.
yuksek_sayac = {}   # (kosu_id, kavsak, yon) -> üst üste kaç pencere YÜKSEK
dusuk_sayac = {}    # (kosu_id, kavsak, yon) -> üst üste kaç pencere DÜŞÜK
aktif_plan = {}     # (kosu_id, kavsak) -> şu anki plan
son_degisim = {}    # (kosu_id, kavsak) -> son plan değişikliğinin zamanı (sn)


def yogunluk_seviyesi(kuyruk):
    """Ortalama kuyruğu üç seviyeye ayırır.
    dusuk : kuyruk < cikis_esigi            (normale dönülebilir)
    orta  : cikis_esigi <= kuyruk <= giris_esigi (histerezis bandı, plan DEĞİŞMEZ)
    yuksek: kuyruk > giris_esigi            (öncelik planına geçilebilir)"""
    if kuyruk > AYAR["giris_esigi"]:
        return "yuksek"
    if kuyruk < AYAR["cikis_esigi"]:
        return "dusuk"
    return "orta"


def karar_ver(ozet):
    kosu, kavsak, yon = ozet["kosu_id"], ozet["kavsak"], ozet["yon"]
    anahtar = (kosu, kavsak, yon)
    kavsak_anahtari = (kosu, kavsak)
    seviye = yogunluk_seviyesi(ozet["ort_kuyruk"])

    # Bu yön kaç penceredir üst üste yüksek / düşük? Orta seviye ikisini de sıfırlar.
    yuksek_sayac[anahtar] = yuksek_sayac.get(anahtar, 0) + 1 if seviye == "yuksek" else 0
    dusuk_sayac[anahtar] = dusuk_sayac.get(anahtar, 0) + 1 if seviye == "dusuk" else 0

    simdi = time.time()
    if simdi - son_degisim.get(kavsak_anahtari, 0) < AYAR["min_aralik_sn"]:
        return None  # son değişiklikten beri min_aralik_sn geçmedi

    mevcut = aktif_plan.get(kavsak_anahtari, "normal")
    if yuksek_sayac[anahtar] >= AYAR["ardisik_pencere"]:
        # GİRİŞ: bu yön ardisik_pencere kadar üst üste yüksek -> o yöne öncelik
        yeni, yogunluk = YON_PLAN[yon], "yuksek"
        sebep = f"{yon} ort_kuyruk > {AYAR['giris_esigi']}, {AYAR['ardisik_pencere']} ardisik pencere"
    elif mevcut != "normal" and all(
            sayi >= AYAR["cikis_ardisik_pencere"]
            for (ks, kv, _), sayi in dusuk_sayac.items() if ks == kosu and kv == kavsak):
        # ÇIKIŞ: kavşağın TÜM yönleri cikis_ardisik_pencere kadar üst üste düşük -> normal
        yeni, yogunluk = "normal", "dusuk"
        sebep = (f"tum yonler ort_kuyruk < {AYAR['cikis_esigi']}, "
                 f"{AYAR['cikis_ardisik_pencere']} ardisik pencere")
    else:
        return None  # orta seviye ya da şart henüz dolmadı: plan aynı kalır

    if yeni == mevcut:
        return None

    aktif_plan[kavsak_anahtari] = yeni
    son_degisim[kavsak_anahtari] = simdi
    return {
        "kosu_id": ozet["kosu_id"],
        "kavsak": kavsak,
        "eski_plan": mevcut,
        "yeni_plan": yeni,
        "yogunluk": yogunluk,
        "sebep": sebep,
        "son_gonderim_zamani": ozet["son_gonderim_zamani"],
        "karar_zamani": int(time.time() * 1000),
    }


def main():
    tuketici = KafkaConsumer(
        TOPIC_OZET,
        bootstrap_servers=KAFKA_ADRES,
        group_id="karar_servisi",
        auto_offset_reset="latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    uretici = KafkaProducer(bootstrap_servers=KAFKA_ADRES)
    print("Karar servisi trafik.ozet'i dinliyor...")

    for kayit in tuketici:
        komut = karar_ver(kayit.value)
        if komut:
            uretici.send(TOPIC_KOMUT, key=komut["kavsak"].encode("utf-8"),
                         value=json.dumps(komut).encode("utf-8"))
            uretici.flush()
            print(f"{komut['kavsak']}: {komut['eski_plan']} -> {komut['yeni_plan']} ({komut['sebep']})")


if __name__ == "__main__":
    main()
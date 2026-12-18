"""Karar servisi: trafik.ozet'i okur, gerekirse sinyal.komut'a plan değişikliği yazar."""
import json
import os
import time

import yaml
from kafka import KafkaConsumer, KafkaProducer

KAFKA_ADRES = os.getenv("KAFKA_ADRES", "localhost:9094")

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
ardisik = {}        # (kosu_id, kavsak, yon) -> üst üste kaç pencere yüksek
son_kuyruk = {}     # (kosu_id, kavsak, yon) -> son ort_kuyruk
aktif_plan = {}     # (kosu_id, kavsak) -> şu anki plan
son_degisim = {}    # (kosu_id, kavsak) -> son plan değişikliğinin zamanı (sn)




def karar_ver(ozet):
    kosu, kavsak, yon = ozet["kosu_id"], ozet["kavsak"], ozet["yon"]
    anahtar = (kosu, kavsak, yon)
    kavsak_anahtari = (kosu, kavsak)
    kuyruk = ozet["ort_kuyruk"]
    son_kuyruk[anahtar] = kuyruk

    if kuyruk > AYAR["giris_esigi"]:
        ardisik[anahtar] = ardisik.get(anahtar, 0) + 1
    else:
        ardisik[anahtar] = 0

    simdi = time.time()
    if simdi - son_degisim.get(kavsak_anahtari, 0) < AYAR["min_aralik_sn"]:
        return None  # son değişiklikten beri 90 sn geçmedi

    mevcut = aktif_plan.get(kavsak_anahtari, "normal")
    if ardisik[anahtar] >= AYAR["ardisik_pencere"]:
        yeni, yogunluk = YON_PLAN[yon], "yuksek"
        sebep = f"{yon} ort_kuyruk > {AYAR['giris_esigi']}, {AYAR['ardisik_pencere']} ardisik pencere"
    elif mevcut != "normal" and all(
            k < AYAR["cikis_esigi"] for (ks, kv, _), k in son_kuyruk.items()
            if ks == kosu and kv == kavsak):
        yeni, yogunluk = "normal", "normal"
        sebep = f"tum yonler ort_kuyruk < {AYAR['cikis_esigi']}"
    else:
        return None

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
        "trafik.ozet",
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
            uretici.send("sinyal.komut", key=komut["kavsak"].encode("utf-8"),
                         value=json.dumps(komut).encode("utf-8"))
            uretici.flush()
            print(f"{komut['kavsak']}: {komut['eski_plan']} -> {komut['yeni_plan']} ({komut['sebep']})")


if __name__ == "__main__":
    main()
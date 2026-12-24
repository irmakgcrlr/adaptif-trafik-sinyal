"""SUMO köprüsü: sensörleri her adımda okur, trafik.ham'a gönderir,
sinyal.komut'u dinleyip ışık planını değiştirir."""
import json
import os
import sys
import time

import yaml
from kafka import KafkaConsumer, KafkaProducer

if "SUMO_HOME" in os.environ:
    sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci  # noqa: E402

KAFKA_ADRES = os.getenv("KAFKA_ADRES", "localhost:9094")
# Kanal (topic) adları .env'den gelir; yoksa varsayılanlar kullanılır
TOPIC_HAM = os.getenv("TOPIC_HAM", "trafik.ham")
TOPIC_KOMUT = os.getenv("TOPIC_KOMUT", "sinyal.komut")
TOPIC_UYGULAMA = os.getenv("TOPIC_UYGULAMA", "sinyal.uygulama")
KOSU_ID = os.getenv("KOSU_ID", "normal_sabit_seed1")
SENARYO = os.getenv("SENARYO", "normal")
SURE = int(os.getenv("SURE", "3600"))  # simülasyon kaç saniye
MOD = os.getenv("MOD", "adaptif")  # "sabit" ya da "adaptif"


def sumo_baslat(ag_dosyasi):
    komut = [
        "sumo",
        "-n", ag_dosyasi,
        "-a", "sumo/sinyal_planlari.add.xml,sumo/sensorler.add.xml",
        "-r", f"sumo/senaryolar/{SENARYO}.rou.xml",
        "--seed", os.getenv("SEED", "1"),
        "--no-step-log", "true",
        "--tripinfo-output", f"sonuclar/{KOSU_ID}_tripinfo.xml",
        "--tripinfo-output.write-unfinished", "true",
    ]
    traci.start(komut)


def sensorleri_grupla():
    """{("K1", "kuzey"): [E2 id'leri]} ve {"K1": [E1 id'leri]} döndürür."""
    e2_gruplari, e1_gruplari = {}, {}
    for sensor_id in traci.lanearea.getIDList():
        kavsak, yon, _ = sensor_id.split("_", 2)
        e2_gruplari.setdefault((kavsak, yon), []).append(sensor_id)
    for sensor_id in traci.inductionloop.getIDList():
        kavsak = sensor_id.split("_", 1)[0]
        e1_gruplari.setdefault(kavsak, []).append(sensor_id)
    return e2_gruplari, e1_gruplari


def yonu_olc(sensorler, onceki_araclar):
    """Bir kavşak-yön grubunun ölçümlerini döndürür."""
    seritler = [traci.lanearea.getLaneID(s) for s in sensorler]
    kuyruk = sum(traci.lanearea.getJamLengthVehicle(s) for s in sensorler)
    bekleme = sum(traci.lane.getWaitingTime(l) for l in seritler)
    hiz = sum(traci.lane.getLastStepMeanSpeed(l) for l in seritler) / len(seritler)
    doluluk = sum(traci.lanearea.getLastStepOccupancy(s) for s in sensorler) / len(sensorler)
    simdiki_araclar = set()
    for s in sensorler:
        simdiki_araclar.update(traci.lanearea.getLastStepVehicleIDs(s))
    gecen_arac = len(onceki_araclar - simdiki_araclar)
    olcum = {
        "kuyruk": kuyruk,
        "bekleme": round(bekleme, 1),
        "hiz": round(hiz, 2),
        "doluluk": round(doluluk, 1),
        "gecen_arac": gecen_arac,
    }
    return olcum, simdiki_araclar


def komutlari_uygula(tuketici, uretici, kavsaklar):
    """sinyal.komut'tan gelen komutlarla ışık planını değiştirir."""
    if MOD != "adaptif":
        return  # sabit modda komutlar görmezden gelinir
    kayitlar = tuketici.poll(timeout_ms=0)
    for mesajlar in kayitlar.values():
        for kayit in mesajlar:
            komut = kayit.value
            if komut["kosu_id"] != KOSU_ID:
                continue  # başka bir koşunun komutu
            traci.trafficlight.setProgram(kavsaklar[komut["kavsak"]], komut["yeni_plan"])
            uygulama = {
                "kosu_id": KOSU_ID,
                "kavsak": komut["kavsak"],
                "plan": komut["yeni_plan"],
                "sim_zamani": traci.simulation.getTime(),
                "son_gonderim_zamani": komut["son_gonderim_zamani"],
                "karar_zamani": komut["karar_zamani"],
                "uygulama_zamani": int(time.time() * 1000),
            }
            uretici.send(TOPIC_UYGULAMA, key=komut["kavsak"].encode("utf-8"),
                         value=json.dumps(uygulama).encode("utf-8"))
            print(f"{komut['kavsak']} -> {komut['yeni_plan']}")


def main():
    with open("config/config.yaml", encoding="utf-8") as f:
        konfig = yaml.safe_load(f)
    kavsaklar = konfig["kavsaklar"]
    uretici = KafkaProducer(bootstrap_servers=KAFKA_ADRES)
    tuketici = KafkaConsumer(
        TOPIC_KOMUT,
        bootstrap_servers=KAFKA_ADRES,
        auto_offset_reset="latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    sumo_baslat(konfig["sumo"]["ag_dosyasi"])
    for tls_id in kavsaklar.values():
        traci.trafficlight.setProgram(tls_id, "normal")
    e2_gruplari, _ = sensorleri_grupla()
    onceki = {grup: set() for grup in e2_gruplari}
    adim_suresi = 1.0 / float(os.getenv("HIZ", "1"))

    for _ in range(SURE):
        baslangic = time.time()
        traci.simulationStep()
        komutlari_uygula(tuketici, uretici, kavsaklar)
        sim_zamani = traci.simulation.getTime()
        for (kavsak, yon), sensorler in e2_gruplari.items():
            olcum, onceki[(kavsak, yon)] = yonu_olc(sensorler, onceki[(kavsak, yon)])
            mesaj = {
                "kosu_id": KOSU_ID,
                "kavsak": kavsak,
                "yon": yon,
                "sim_zamani": sim_zamani,
                **olcum,
                "aktif_plan": traci.trafficlight.getProgram(kavsaklar[kavsak]),
                "gonderim_zamani": int(time.time() * 1000),
            }
            uretici.send(TOPIC_HAM, key=kavsak.encode("utf-8"),
                         value=json.dumps(mesaj).encode("utf-8"))
        bekle = adim_suresi - (time.time() - baslangic)
        if bekle > 0:
            time.sleep(bekle)

    uretici.flush()
    tuketici.close()
    traci.close()
    print(f"{KOSU_ID} bitti: {SURE} sn simule edildi")


if __name__ == "__main__":
    main()
"""SUMO köprüsü: sensörleri her adımda okur, trafik.ham'a gönderir."""
import json
import os
import sys
import time

import yaml
from kafka import KafkaProducer

if "SUMO_HOME" in os.environ:
    sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci  # noqa: E402

KAFKA_ADRES = os.getenv("KAFKA_ADRES", "localhost:9094")
KOSU_ID = os.getenv("KOSU_ID", "normal_sabit_seed1")
SENARYO = os.getenv("SENARYO", "normal")
SURE = int(os.getenv("SURE", "3600"))  # simülasyon kaç saniye




def sumo_baslat():
    komut = [
        "sumo",
        "-n", "sumo/ag/akbelen.net.xml",
        "-a", "sumo/sinyal_planlari.add.xml,sumo/sensorler.add.xml",
        "-r", f"sumo/senaryolar/{SENARYO}.rou.xml",
        "--seed", os.getenv("SEED", "1"),
        "--no-step-log", "true",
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




def main():
    with open("config/config.yaml", encoding="utf-8") as f:
        kavsaklar = yaml.safe_load(f)["kavsaklar"]
    uretici = KafkaProducer(bootstrap_servers=KAFKA_ADRES)
    sumo_baslat()
    e2_gruplari, _ = sensorleri_grupla()
    onceki = {grup: set() for grup in e2_gruplari}
    adim_suresi = 1.0 / float(os.getenv("HIZ", "1"))

    for _ in range(SURE):
        baslangic = time.time()
        traci.simulationStep()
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
            uretici.send("trafik.ham", key=kavsak.encode("utf-8"),
                         value=json.dumps(mesaj).encode("utf-8"))
        bekle = adim_suresi - (time.time() - baslangic)
        if bekle > 0:
            time.sleep(bekle)

    uretici.flush()
    traci.close()
    print(f"{KOSU_ID} bitti: {SURE} sn simule edildi")


if __name__ == "__main__":
    main()
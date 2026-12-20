"""18 deney koşusunu sırayla çalıştırır: 3 senaryo x (sabit, adaptif) x 3 seed.

Her koşu `docker compose run --rm ... sumo-kopru` ile yapılır ve
experiments/sonuclar/<kosu_id>_tripinfo.xml dosyasını üretir.

Kullanım (repo kökünden):
    py experiments/run_experiments.py          # eksik koşuları çalıştırır
    py experiments/run_experiments.py --kuru   # sadece komutları yazdırır
    py experiments/run_experiments.py --yeniden  # bitmiş koşuları da tekrar eder

Yarıda kalırsa tekrar çalıştırmak yeter: tamamlanmış koşular atlanır.
"""
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

KOK = Path(__file__).resolve().parents[1]          # repo kökü
SONUC = KOK / "experiments" / "sonuclar"
GUNLUK = SONUC / "kosu_gunlugu.txt"

SENARYOLAR = ["normal", "ani_artis", "serit_kapanmasi"]
SEEDLER = [1, 2, 3]
SURE = 3600                                        # her koşu aynı uzunlukta (sim. saniyesi)
HIZ = {"sabit": 20, "adaptif": 2}                  # adaptif en fazla 2 (Spark pencereleri gerçek saatle)
ADAPTIF_SONRASI_BEKLEME = 30                       # sn: Spark'ın son pencereleri kapansın

ALTYAPI = ["kafka", "kafka-init", "clickhouse", "grafana", "spark", "karar-servisi"]


def kosu_listesi():
    """Önce 9 sabit (hızlı), sonra 9 adaptif koşu."""
    return [(senaryo, mod, seed)
            for mod in ("sabit", "adaptif")
            for senaryo in SENARYOLAR
            for seed in SEEDLER]


def tamamlandi_mi(dosya):
    """tripinfo dosyası SUMO düzgün kapanınca </tripinfos> ile biter."""
    if not dosya.exists():
        return False
    with open(dosya, "rb") as f:
        f.seek(max(0, dosya.stat().st_size - 200))
        return b"</tripinfos>" in f.read()


def yaz(mesaj):
    satir = f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {mesaj}"
    print(satir, flush=True)
    with open(GUNLUK, "a", encoding="utf-8") as f:
        f.write(satir + "\n")


def main():
    kuru = "--kuru" in sys.argv
    yeniden = "--yeniden" in sys.argv
    SONUC.mkdir(parents=True, exist_ok=True)

    if not kuru:
        yaz("Altyapı açılıyor: " + ", ".join(ALTYAPI))
        subprocess.run(["docker", "compose", "up", "-d", *ALTYAPI], cwd=KOK, check=True)
        time.sleep(30)  # Spark ve karar servisi Kafka'ya bağlansın

    kosular = kosu_listesi()
    for sira, (senaryo, mod, seed) in enumerate(kosular, start=1):
        kosu_id = f"{senaryo}_{mod}_seed{seed}"
        dosya = SONUC / f"{kosu_id}_tripinfo.xml"
        if tamamlandi_mi(dosya) and not yeniden:
            yaz(f"{sira}/{len(kosular)} {kosu_id}: zaten var, atlandı")
            continue

        komut = ["docker", "compose", "run", "--rm",
                 "-e", f"KOSU_ID={kosu_id}", "-e", f"SENARYO={senaryo}",
                 "-e", f"MOD={mod}", "-e", f"SEED={seed}",
                 "-e", f"SURE={SURE}", "-e", f"HIZ={HIZ[mod]}",
                 "sumo-kopru"]
        if kuru:
            print(" ".join(komut))
            continue

        yaz(f"{sira}/{len(kosular)} {kosu_id}: başladı (HIZ={HIZ[mod]})")
        baslangic = time.time()
        sonuc = subprocess.run(komut, cwd=KOK)
        dakika = (time.time() - baslangic) / 60
        if sonuc.returncode == 0 and tamamlandi_mi(dosya):
            yaz(f"{sira}/{len(kosular)} {kosu_id}: bitti ({dakika:.1f} dk)")
        else:
            yaz(f"{sira}/{len(kosular)} {kosu_id}: HATA (kod {sonuc.returncode}), devam ediliyor")
        if mod == "adaptif":
            time.sleep(ADAPTIF_SONRASI_BEKLEME)

    if not kuru:
        eksik = [k for k in kosular
                 if not tamamlandi_mi(SONUC / f"{k[0]}_{k[1]}_seed{k[2]}_tripinfo.xml")]
        yaz(f"Bitti. Eksik koşu sayısı: {len(eksik)}")


if __name__ == "__main__":
    main()

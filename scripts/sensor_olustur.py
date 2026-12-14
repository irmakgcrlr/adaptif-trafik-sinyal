"""Her kavşağın giriş şeritlerine E2, çıkış şeritlerine E1 sensörü koyar.
Çıktı: sumo/sensorler.add.xml"""
import math
import os
import sys

import yaml

if "SUMO_HOME" in os.environ:
    sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import sumolib  # noqa: E402

KONFIG = "config/config.yaml"
CIKTI = "sumo/sensorler.add.xml"
E2_BOY = 50  # metre: kavşaktan geriye doğru izlenen mesafe


def giris_yonu(serit):
    """Şeridin kavşağa hangi yönden GELDİĞİNİ bulur."""
    (x0, y0), (x1, y1) = serit.getShape()[-2:]
    aci = math.degrees(math.atan2(x1 - x0, y1 - y0)) % 360
    if aci >= 315 or aci < 45:
        return "guney"   # araç kuzeye gidiyor, yani güneyden geliyor
    if aci < 135:
        return "bati"    # doğuya gidiyor, batıdan geliyor
    if aci < 225:
        return "kuzey"   # güneye gidiyor, kuzeyden geliyor
    return "dogu"        # batıya gidiyor, doğudan geliyor


    

with open(KONFIG, encoding="utf-8") as f:
    konfig = yaml.safe_load(f)
ag = sumolib.net.readNet(konfig["sumo"]["ag_dosyasi"])

satirlar = ["<additional>"]
for kavsak, isik_id in konfig["kavsaklar"].items():
    isik = ag.getTLS(isik_id)
    giren, cikan = set(), set()
    for baglantilar in isik.getLinks().values():
        for giris_serit, cikis_serit, _ in baglantilar:
            giren.add(giris_serit)
            cikan.add(cikis_serit)

    for serit in sorted(giren, key=lambda s: s.getID()):
        yon = giris_yonu(serit)
        son = math.floor((serit.getLength() - 0.1) * 10) / 10
        bas = max(0, son - E2_BOY)
        satirlar.append(
            f'    <laneAreaDetector id="{kavsak}_{yon}_{serit.getID()}" lane="{serit.getID()}" '
            f'pos="{bas:.1f}" endPos="{son}" period="1" file="NUL"/>')

    for serit in sorted(cikan, key=lambda s: s.getID()):
        satirlar.append(
            f'    <inductionLoop id="{kavsak}_cikis_{serit.getID()}" lane="{serit.getID()}" '
            f'pos="{min(5, serit.getLength() / 2):.1f}" period="1" file="NUL"/>')

satirlar.append("</additional>")
with open(CIKTI, "w", encoding="utf-8") as f:
    f.write("\n".join(satirlar) + "\n")
print(f"{CIKTI} yazildi: {len(satirlar) - 2} sensor")
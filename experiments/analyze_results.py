"""
Deney sonuçlarının analizi: sabit süreli vs adaptif sinyal kontrolü.

Girdi : experiments/sonuclar/<senaryo>_<mod>_seed<n>_tripinfo.xml  (SUMO tripinfo)
        experiments/sonuclar/clickhouse_*.csv  (isteğe bağlı, clickhouse_disa_aktar.py üretir)
Çıktı : experiments/analiz/
          kosu_metrikleri.csv      her koşu için metrikler (18 satır)
          senaryo_ozet.csv         senaryo x mod için ortalama ve standart sapma (3 seed)
          karsilastirma.csv/.md    sabit vs adaptif, % iyileşme (rapora hazır tablo)
          grafik_*.png             her metrik için karşılaştırma grafiği
          grafik_hepsi.png         bütün metrikler tek görselde

Kullanım (proje klasöründe):
    py experiments/analyze_results.py
"""
import argparse
import glob
import os
import re
import xml.etree.ElementTree as ET

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

SENARYO_ADI = {"normal": "Normal gün", "ani_artis": "Yayla dönüşü\n(ani artış)",
               "serit_kapanmasi": "Şerit kapanması\n(bayram)"}
SENARYO_SIRA = ["normal", "ani_artis", "serit_kapanmasi"]
MOD_ADI = {"sabit": "Sabit süreli", "adaptif": "Adaptif"}
MOD_RENK = {"sabit": "#257de0", "adaptif": "#f47230"}   # doğrulanmış kategorik renkler

# metrik: (başlık, birim, daha_kucuk_iyi)
METRIKLER = {
    "ort_bekleme_sn":   ("Ortalama bekleme süresi", "sn / araç", True),
    "ort_zaman_kaybi_sn": ("Ortalama zaman kaybı", "sn / araç", True),
    "ort_seyahat_sn":   ("Ortalama seyahat süresi", "sn / araç", True),
    "ort_durus":        ("Ortalama duruş sayısı", "duruş / araç", True),
    "ort_hiz_kmsa":     ("Ortalama hız", "km/sa", False),
    "throughput_saat":  ("Throughput (tamamlanan araç)", "araç / saat", False),
    "yolda_kalan":      ("Simülasyon sonunda yolda kalan", "araç", True),
}


def kosu_oku(dosya, sure_sn):
    """Bir tripinfo dosyasından o koşunun metriklerini hesaplar."""
    kosu_id = os.path.basename(dosya).replace("_tripinfo.xml", "")
    m = re.match(r"(.+)_(sabit|adaptif)_seed(\d+)$", kosu_id)
    if not m:
        return None
    senaryo, mod, seed = m.group(1), m.group(2), int(m.group(3))

    araclar = []
    for t in ET.parse(dosya).getroot().iter("tripinfo"):
        if t.get("id") == "kapali_serit":   # şeridi kapatan duran araç, trafik değil
            continue
        araclar.append({k: float(t.get(k)) for k in
                        ("arrival", "duration", "routeLength", "waitingTime",
                         "waitingCount", "timeLoss", "departDelay")})
    df = pd.DataFrame(araclar)
    tamam = df[df["arrival"] >= 0]           # varışa ulaşanlar
    # Yolda kalanlar (write-unfinished) bekleme, zaman kaybı ve duruşa DAHİL edilir;
    # seyahat süresi ve hız sadece tamamlanan yolculuklardan hesaplanır.
    # Zaman kaybına ağa giriş gecikmesi (departDelay) de eklenir.
    return {
        "kosu_id": kosu_id, "senaryo": senaryo, "mod": mod, "seed": seed,
        "arac_sayisi": len(df),
        "tamamlanan": len(tamam),
        "yolda_kalan": len(df) - len(tamam),
        "ort_bekleme_sn": df["waitingTime"].mean(),
        "ort_zaman_kaybi_sn": (df["timeLoss"] + df["departDelay"]).mean(),
        "ort_seyahat_sn": tamam["duration"].mean(),
        "ort_durus": df["waitingCount"].mean(),
        "ort_hiz_kmsa": (tamam["routeLength"] / tamam["duration"]).mean() * 3.6,
        "throughput_saat": len(tamam) / (sure_sn / 3600),
    }


def clickhouse_ekle(kosu, klasor):
    """clickhouse_disa_aktar.py çıktıları varsa kuyruk ve karar sayılarını ekler."""
    ek = {}
    f = os.path.join(klasor, "clickhouse_kuyruk.csv")
    if os.path.exists(f):
        k = pd.read_csv(f, encoding="utf-8-sig")
        kosu = kosu.merge(k[["kosu_id", "ort_kuyruk", "max_kuyruk"]], on="kosu_id", how="left")
        METRIKLER["ort_kuyruk"] = ("Ortalama kavşak kuyruğu", "araç", True)
        ek["kuyruk"] = True
    f = os.path.join(klasor, "clickhouse_kararlar.csv")
    if os.path.exists(f):
        k = pd.read_csv(f, encoding="utf-8-sig")
        # Sabit koşularda da karar servisi komut üretti ama köprü uygulamadı:
        # sadece adaptif koşuların kararları sayılır.
        k = k[k["kosu_id"].str.contains("_adaptif_")]
        sayi = k.groupby("kosu_id").size().rename("plan_degisikligi").reset_index()
        kosu = kosu.merge(sayi, on="kosu_id", how="left")
        kosu.loc[kosu["mod"] == "adaptif", "plan_degisikligi"] = \
            kosu.loc[kosu["mod"] == "adaptif", "plan_degisikligi"].fillna(0)
        ek["kararlar"] = True
    return kosu, ek


def grafik_ciz(ax, ozet, metrik):
    baslik, birim, _ = METRIKLER[metrik]
    x = range(len(SENARYO_SIRA))
    genislik = 0.36
    for i, mod in enumerate(["sabit", "adaptif"]):
        satir = ozet[ozet["mod"] == mod].set_index("senaryo").reindex(SENARYO_SIRA)
        konum = [xi + (i - 0.5) * (genislik + 0.02) for xi in x]
        cubuk = ax.bar(konum, satir[f"{metrik}_ort"], genislik,
                       yerr=satir[f"{metrik}_std"], color=MOD_RENK[mod],
                       label=MOD_ADI[mod], error_kw={"elinewidth": 1, "capsize": 3,
                                                     "ecolor": "#666666"})
        ax.bar_label(cubuk, fmt="%.1f", padding=3, fontsize=8, color="#191919")
    ax.set_title(baslik, fontsize=11, color="#191919", loc="left")
    ax.set_ylabel(birim, fontsize=9, color="#666666")
    ax.set_xticks(list(x), [SENARYO_ADI[s] for s in SENARYO_SIRA], fontsize=9)
    ax.spines[["top", "right"]].set_visible(False)
    ax.spines[["left", "bottom"]].set_color("#bbbbbb")
    ax.tick_params(colors="#666666")
    ax.grid(axis="y", color="#eeeeee", linewidth=0.8)
    ax.set_axisbelow(True)
    ax.margins(y=0.15)


def main():
    p = argparse.ArgumentParser(description="Deney sonuçlarını analiz eder")
    p.add_argument("--sonuclar", default="experiments/sonuclar")
    p.add_argument("--cikti", default="experiments/analiz")
    p.add_argument("--sure", type=float, default=3600, help="Simülasyon süresi (sn)")
    a = p.parse_args()
    os.makedirs(a.cikti, exist_ok=True)

    dosyalar = sorted(glob.glob(os.path.join(a.sonuclar, "*_tripinfo.xml")))
    kosu = pd.DataFrame([r for r in (kosu_oku(f, a.sure) for f in dosyalar) if r])
    if kosu.empty:
        raise SystemExit(f"{a.sonuclar} içinde tripinfo dosyası bulunamadı.")
    kosu, ek = clickhouse_ekle(kosu, a.sonuclar)
    kosu = kosu.sort_values(["senaryo", "mod", "seed"])
    kosu.round(3).to_csv(os.path.join(a.cikti, "kosu_metrikleri.csv"), index=False)
    print(f"{len(kosu)} koşu okundu.")

    # Senaryo x mod: 3 seed'in ortalaması ve standart sapması
    metrikler = [m for m in METRIKLER if m in kosu.columns]
    ozet = kosu.groupby(["senaryo", "mod"])[metrikler].agg(["mean", "std"])
    ozet.columns = [f"{m}_{'ort' if s == 'mean' else 'std'}" for m, s in ozet.columns]
    ozet = ozet.reset_index()
    ozet.round(3).to_csv(os.path.join(a.cikti, "senaryo_ozet.csv"), index=False)

    # Karşılaştırma tablosu: sabit vs adaptif, % iyileşme
    satirlar = []
    for s in SENARYO_SIRA:
        for m in metrikler:
            baslik, birim, kucuk_iyi = METRIKLER[m]
            sab = ozet[(ozet.senaryo == s) & (ozet["mod"] == "sabit")][f"{m}_ort"].iloc[0]
            ada = ozet[(ozet.senaryo == s) & (ozet["mod"] == "adaptif")][f"{m}_ort"].iloc[0]
            if sab == 0:
                iyilesme = 0.0 if ada == 0 else float("nan")
            else:
                iyilesme = ((sab - ada) / sab if kucuk_iyi else (ada - sab) / sab) * 100
            satirlar.append({"senaryo": s, "metrik": baslik, "birim": birim,
                             "sabit": round(sab, 2), "adaptif": round(ada, 2),
                             "iyilesme_yuzde": round(iyilesme, 1)})
    kars = pd.DataFrame(satirlar)
    kars.to_csv(os.path.join(a.cikti, "karsilastirma.csv"), index=False)

    with open(os.path.join(a.cikti, "karsilastirma.md"), "w", encoding="utf-8") as f:
        f.write("# Sabit süreli vs adaptif kontrol (3 seed ortalaması)\n\n")
        f.write("% iyileşme: pozitif = adaptif daha iyi.\n\n")
        for s in SENARYO_SIRA:
            f.write(f"## {SENARYO_ADI[s].replace(chr(10), ' ')}\n\n")
            f.write("| Metrik | Birim | Sabit | Adaptif | İyileşme |\n|---|---|---:|---:|---:|\n")
            for _, r in kars[kars.senaryo == s].iterrows():
                f.write(f"| {r.metrik} | {r.birim} | {r.sabit:.2f} | {r.adaptif:.2f} | "
                        f"{r.iyilesme_yuzde:+.1f}% |\n")
            f.write("\n")
        if "kararlar" in ek:
            f.write("## Plan değişikliği sayısı (adaptif koşular)\n\n")
            f.write("| Senaryo | Ortalama plan değişikliği |\n|---|---:|\n")
            for s in SENARYO_SIRA:
                v = kosu[(kosu.senaryo == s) & (kosu["mod"] == "adaptif")]["plan_degisikligi"].mean()
                f.write(f"| {SENARYO_ADI[s].replace(chr(10), ' ')} | {v:.1f} |\n")

    # Grafikler
    for m in metrikler:
        fig, ax = plt.subplots(figsize=(6.4, 3.8), dpi=150)
        grafik_ciz(ax, ozet, m)
        ax.legend(frameon=False, fontsize=9, loc="upper left")
        fig.tight_layout()
        fig.savefig(os.path.join(a.cikti, f"grafik_{m}.png"))
        plt.close(fig)

    sutun = 2
    satir_sayisi = (len(metrikler) + 1) // sutun
    fig, eksenler = plt.subplots(satir_sayisi, sutun, figsize=(12, 3.6 * satir_sayisi), dpi=130)
    eksenler = eksenler.flatten()
    for ax, m in zip(eksenler, metrikler):
        grafik_ciz(ax, ozet, m)
    for ax in eksenler[len(metrikler):]:
        ax.axis("off")
    eksenler[0].legend(frameon=False, fontsize=9, loc="upper left")
    fig.suptitle("Sabit süreli vs adaptif sinyal kontrolü (3 seed ortalaması, hata çubuğu: std)",
                 fontsize=12, color="#191919")
    fig.tight_layout()
    fig.savefig(os.path.join(a.cikti, "grafik_hepsi.png"))
    plt.close(fig)

    # Ekrana kısa özet
    print("\nOrtalama bekleme süresi (sn/araç):")
    for s in SENARYO_SIRA:
        r = kars[(kars.senaryo == s) & (kars.metrik == METRIKLER["ort_bekleme_sn"][0])].iloc[0]
        print(f"  {s:16s} sabit {r.sabit:6.1f}  adaptif {r.adaptif:6.1f}  iyileşme {r.iyilesme_yuzde:+.1f}%")
    print(f"\nÇıktılar: {a.cikti}/")


if __name__ == "__main__":
    main()
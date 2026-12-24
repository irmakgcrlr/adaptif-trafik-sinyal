# Adaptif Trafik Sinyal Kontrol Sistemi

Gerçek bir yol ağında (Akbelen Bulvarı, Mersin, üç bağlantılı kavşak) trafiği SUMO ile simüle eden,
ölçümleri gerçek zamanlı işleyen ve yoğunluk eşiği aşıldığında ışık planını kendiliğinden değiştiren sistem.
Makine öğrenmesi kullanılmaz; kararlar eşik kurallarıyla verilir.

## Nasıl çalışır?

![Mimari ve veri akışı şeması](docs/gorseller/mimari.png)

1. **SUMO köprüsü** her simülasyon saniyesinde kuyruk, bekleme, hız ve doluluğu okuyup Kafka'ya yazar.
2. **Spark** bunları 30 saniyelik kayan pencerelerde özetler. Karar vermez.
3. **Karar servisi** eşik kurallarını uygular, gerekirse yeni ışık planını komut olarak gönderir.
4. **Köprü** planı SUMO'da değiştirir ve uygulama zamanını kaydeder.
5. **ClickHouse** bütün kanalları saklar, **Grafana** canlı gösterir.

Kanalların ve mesajların ayrıntısı: [docs/mesaj_formati.md](docs/mesaj_formati.md)

## Gereksinimler

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Linux'ta Docker Engine + Compose v2)
- Git
- İlk çalıştırmada internet (Docker imajları, Spark'ın Kafka paketi ve Grafana eklentisi indirilir)
- Boş portlar: 3000, 4040, 8123, 9094 (`.env` dosyasından değiştirilebilir)

SUMO'yu ya da Python'u bilgisayara kurmak gerekmez, ikisi de Docker imajının içindedir.
Python yalnızca deneyleri toplu çalıştırmak ve sonuçları analiz etmek için gerekir.

## Çalıştırma

```bash
git clone <bu deponun GitHub adresi>
cd adaptif-trafik-sinyal
docker compose up -d
```

Bütün servisler açılır ve `.env` dosyasında seçili simülasyon kendiliğinden başlar
(varsayılan: `serit_kapanmasi` senaryosu, adaptif mod, 15 dakika).

| Adres | Ne var? | Giriş |
|---|---|---|
| http://localhost:3000 | Grafana: Dashboards > Trafik > Adaptif Trafik – Canlı İzleme | `admin` / `admin123` |
| http://localhost:8123/play | ClickHouse sorgu ekranı | `trafik` / `trafik123` |
| http://localhost:4040 | Spark arayüzü | yok |

Panoda üç kavşağın yoğunluğu, seçili ışık planı, kuyruk, bekleme, hız, plan değişikliklerinin
zaman çizelgesi ve uçtan uca gecikme görülür. İlk plan değişikliği birkaç dakika içinde gelir.

### Panodan örnek görüntüler

Görüntüler geliştirme sırasındaki örnek bir çalışmadan alınmıştır; deney sonucu değildir.

![Grafana panosu: kavşak yoğunluğu, aktif ışık planları, işlenen kayıt, gecikme ve kuyruk](docs/gorseller/grafana_ust_kisim.png)
*Örnek çalışma: üç kavşağın anlık durumu ve kuyruk grafiği*

![Grafana panosu: ortalama hız, ortalama bekleme ve ışık planı zaman çizelgesi](docs/gorseller/grafana_plan_zaman_cizelgesi.png)
*Örnek çalışma: hız, bekleme ve ışık planı zaman çizelgesi*

![Grafana panosu: sinyal plan değişiklikleri ve uçtan uca gecikme](docs/gorseller/grafana_kararlar_gecikme.png)
*Örnek çalışma: plan değişiklikleri ve uçtan uca gecikme*

### Kontrol ve kapatma

Durumu ve günlükleri görmek için:

```bash
docker compose ps -a
docker compose logs -f sumo-kopru karar-servisi
```

`kafka-init` ve simülasyonu biten `sumo-kopru` konteynerlerinin `Exited (0)` görünmesi normaldir.

**İlk açılışta:** Spark, Kafka paketini indirirken simülasyon başlamış olabilir. Pano boş kalırsa
`docker compose logs spark` içinde "Akış başladı" yazısını bekleyip simülasyonu yeniden başlatın:

```bash
docker compose restart sumo-kopru
```

Kapatmak için `docker compose down`, kayıtlı verileri de silmek için `docker compose down -v`.

## Başka senaryo çalıştırma

`.env` dosyasının Simülasyon bölümünü değiştirip `docker compose up -d` komutunu tekrar verin.

| Ayar | Değerler |
|---|---|
| `SENARYO` | `normal`, `ani_artis`, `serit_kapanmasi` |
| `MOD` | `adaptif` (karar servisi ışığı değiştirir), `sabit` (değiştirmez) |
| `SEED` | rastgelelik tohumu |
| `SURE` | simülasyon süresi (saniye) |
| `HIZ` | 1 = gerçek zaman, 2 = iki kat hızlı. Adaptif modda en fazla 2 önerilir |
| `KOSU_ID` | koşunun adı; her koşuda farklı verin |

| Senaryo | Açıklama |
|---|---|
| `normal` | Sıradan gün trafiği |
| `ani_artis` | Yayla dönüşü: 20. ile 40. dakika arasında kuzeyden ani talep artışı (etkisini görmek için `SURE` en az 2400) |
| `serit_kapanmasi` | Bayram trafiği: bir şerit kapalı, kuzey girişinde ve yan yolda yüksek talep |

## Karar kuralı

Ayarlar `config/config.yaml` dosyasındadır.

- 30 saniyelik ortalama kuyruk **8'i geçerse yüksek**, **4'ün altındaysa düşük**, arası orta sayılır.
- Bir yön art arda **3 pencere yüksek** kalırsa o yöne öncelik veren plan seçilir.
- Kavşağın bütün yönleri art arda **3 pencere düşük** kalırsa normal plana dönülür.
- Aynı kavşakta iki değişiklik arasında **en az 90 saniye** geçer.

## Deneyler

3 senaryo x 2 mod (sabit, adaptif) x 3 seed = 18 koşu. Python 3.11 veya üstü gerekir.
Linux ve macOS'ta `py` yerine `python3` yazın.

```bash
py -m pip install -r requirements.txt
py experiments/run_experiments.py          # eksik koşuları çalıştırır, hepsi yaklaşık 5 saat
py experiments/clickhouse_disa_aktar.py    # kuyruk, karar ve gecikme verilerini CSV'ye yazar
py experiments/analyze_results.py          # tabloları ve grafikleri üretir
```

Depoda 18 koşunun sonuçları hazır olduğundan ilk komut bitmiş koşuları atlar.
Hepsini baştan çalıştırmak için `--yeniden` ekleyin.

- Ham sonuçlar: `experiments/sonuclar/`
- Tablolar ve grafikler: `experiments/analiz/` (özet: [karsilastirma.md](experiments/analiz/karsilastirma.md))

Ortalama bekleme süresi (3 seed ortalaması):

| Senaryo | Sabit | Adaptif | İyileşme |
|---|---:|---:|---:|
| Normal | 20,5 sn | 20,5 sn | %0 |
| Ani artış | 51,6 sn | 24,7 sn | %52,1 |
| Şerit kapanması | 107,0 sn | 41,0 sn | %61,6 |

![Sabit ve adaptif kontrolün bütün metriklerde karşılaştırması](experiments/analiz/grafik_hepsi.png)
*18 deney koşusunun sonuçları: sabit ve adaptif kontrol, 3 seed ortalaması*

## Klasör yapısı

```
docker-compose.yml   bütün servisler
.env                 servis, kanal ve simülasyon ayarları
config/              kavşak kimlikleri ve karar eşikleri
sumo/                yol ağı, senaryolar, sinyal planları, sensörler
sumo_bridge/         SUMO <-> Kafka köprüsü
spark_jobs/          pencere özetleri
decision_service/    karar servisi
clickhouse/          tabloları kuran betik
grafana/             hazır veri kaynağı ve pano
docker/              köprü ve karar servisinin imajı
experiments/         deney ve analiz betikleri, sonuçlar
scripts/             harita ve sensör üretme betikleri
test/                SUMO olmadan deneme için sahte veri gönderici
docs/                mesaj formatı ve README görselleri
```

## Başka bir yol ağıyla kullanma

Bu adımlar için bilgisayarda SUMO 1.29 ve `pyyaml` kurulu olmalıdır.

1. OSM haritasını `sumo/ham_harita/` içine koyup `scripts/harita_olustur.bat` içindeki dosya adlarını ve sınırları değiştirin, çalıştırın.
2. `config/config.yaml` içine yeni ağ dosyasını ve kavşakların trafik ışığı kimliklerini yazın.
3. `sumo/sinyal_planlari.add.xml` içinde her kavşak için `normal`, `kuzey_guney_oncelik` ve `dogu_bati_oncelik` planlarını tanımlayın.
4. `py scripts/sensor_olustur.py` ile sensörleri yeniden üretin.
5. `sumo/senaryolar/` içindeki akışların başlangıç ve bitiş yollarını yeni ağa göre yazın.

Pano K1, K2, K3 adlarını kullanır; kavşak adlarını aynı bırakmak yeterlidir.

## Veri kaynağı ve kütüphaneler

Harita verisi: © OpenStreetMap katkıcıları (ODbL). Trafik talebi sentetiktir.

Eclipse SUMO / TraCI 1.29, Apache Kafka 3.8, Apache Spark 3.5.8, ClickHouse 24.8, Grafana 11.3,
kafka-python, PyYAML, pandas, matplotlib.

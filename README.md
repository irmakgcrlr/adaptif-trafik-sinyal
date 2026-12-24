# 🚦 Adaptif Trafik Sinyal Kontrol Sistemi

**Gerçek zamanlı büyük veri altyapısıyla, trafiğe göre kendini ayarlayan trafik ışıkları.**

Mersin'de Akbelen Bulvarı üzerindeki art arda üç sinyalize kavşak SUMO ile simüle edilir.
Sensör ölçümleri Kafka üzerinden akar, Spark ile 30 saniyelik pencerelerde özetlenir.
Bir yönde sıkışma oluşursa karar servisi o yöne daha uzun yeşil veren ışık planına geçer.
Bütün veriler ClickHouse'ta saklanır ve Grafana panosunda canlı izlenir.
Makine öğrenmesi kullanılmaz: kararlar ölçüme dayalı, açıklanabilir eşik kurallarıyla verilir.

Sistem tek komutla başlar: `docker compose up -d`

### Öne çıkan sonuçlar (18 koşu, 3 seed ortalaması)

| Senaryo | Ortalama bekleme (sabit → adaptif) | İyileşme |
|---|---|---:|
| Normal gün | 20,5 sn → 20,5 sn | **%0**, hiç gereksiz müdahale yok |
| Yayla dönüşü (ani artış) | 51,6 sn → 24,7 sn | **%52,1** |
| Şerit kapanması (bayram) | 107,0 sn → 41,0 sn | **%61,6** |

Ölçümden ışığın değişmesine kadar geçen uçtan uca gecikme: **yaklaşık 9,3 sn**.

---

## İçindekiler

- [Nasıl çalışır?](#nasıl-çalışır)
- [Kullanılan teknolojiler](#kullanılan-teknolojiler)
- [Gereksinimler](#gereksinimler)
- [Hızlı başlangıç](#hızlı-başlangıç)
- [Canlı izleme panosu](#canlı-izleme-panosu)
- [Başka senaryo çalıştırma](#başka-senaryo-çalıştırma)
- [Karar kuralı](#karar-kuralı)
- [Deneyler ve sonuçlar](#deneyler-ve-sonuçlar)
- [Uçtan uca gecikme](#uçtan-uca-gecikme)
- [Sorun giderme](#sorun-giderme)
- [Klasör yapısı](#klasör-yapısı)
- [Başka bir yol ağıyla kullanma](#başka-bir-yol-ağıyla-kullanma)
- [Veri kaynağı ve lisanslar](#veri-kaynağı-ve-lisanslar)

---

## Nasıl çalışır?

![Mimari ve veri akışı şeması](docs/gorseller/mimari.png)

Sistem yedi Docker servisinden oluşur. SUMO köprüsü, Spark, karar servisi ve ClickHouse birbirleriyle
**yalnızca Kafka üzerinden** haberleşir. Grafana ise doğrudan ClickHouse'u sorgular.
Bu sayede analiz (Spark) ve kontrol (karar servisi) katmanları birbirinden bağımsızdır.
Her bileşen ayrı bir konteynerde çalışır; sahte veri göndericisi sayesinde sistem SUMO olmadan da denenebilir.

1. **SUMO köprüsü** simülasyonu TraCI ile adım adım ilerletir. Her simülasyon saniyesinde 3 kavşak × 4 yön için
   kuyruk, bekleme, hız, doluluk ve geçen araç sayısını ölçüp `trafik.ham` kanalına yazar. Ağda 117 sensör vardır;
   ölçümler kavşaktan geriye 100 metreyi izleyen 89 alan sensörüne (E2) ve bulundukları şeritlere dayanır.
   Çıkıştaki 28 döngü sensörü (E1) tanımlıdır, ölçümlerde kullanılmaz.
2. **Spark Structured Streaming** bu ölçümleri kavşak ve yön bazında 30 saniyelik, 10 saniyede bir kayan
   pencerelerde özetler ve `trafik.ozet` kanalına yazar. Karar vermez.
3. **Karar servisi** özetlere eşik kurallarını uygular. Gerekirse yeni ışık planını `sinyal.komut` kanalına gönderir.
4. **SUMO köprüsü** komutu alır, planı SUMO'da değiştirir ve uygulama zamanını `sinyal.uygulama` kanalına yazar.
5. **ClickHouse** dört kanalı Kafka tablo motoruyla doğrudan okuyup kalıcı tablolara yazar. **Grafana** bu tabloları canlı gösterir.

### Kafka kanalları

| Kanal | Gönderen | Okuyan | İçerik |
|---|---|---|---|
| `trafik.ham` | SUMO köprüsü | Spark, ClickHouse | kuyruk, bekleme, hız, doluluk, geçen araç, aktif plan |
| `trafik.ozet` | Spark | karar servisi, ClickHouse | 30 sn pencere ortalamaları |
| `sinyal.komut` | karar servisi | SUMO köprüsü, ClickHouse | eski/yeni plan, yoğunluk, sebep |
| `sinyal.uygulama` | SUMO köprüsü | ClickHouse | uygulanan plan ve zaman damgaları |

Her mesaj bir koşu kimliği (`kosu_id`) ve milisaniye zaman damgaları taşır. Böylece art arda yapılan
koşular birbirine karışmaz ve uçtan uca gecikme bu damgalardan hesaplanır.
Alanların ayrıntısı: [docs/mesaj_formati.md](docs/mesaj_formati.md)

---

## Kullanılan teknolojiler

| Katman | Teknoloji | Görevi |
|---|---|---|
| Simülasyon | Eclipse SUMO / TraCI 1.29 | Trafik simülasyonu, sensörler, ışık planlarının değiştirilmesi |
| Harita | OpenStreetMap + netconvert | Gerçek yol ağının SUMO ağına dönüştürülmesi |
| Mesajlaşma | Apache Kafka 3.8.0 (KRaft) | Köprü, Spark, karar servisi ve ClickHouse arasındaki veri akışı |
| Akış işleme | Apache Spark 3.5.8 (Structured Streaming) | Kayan pencerelerle gerçek zamanlı özet |
| Karar | Python 3.11 | Eşik tabanlı sinyal kontrolü |
| Saklama | ClickHouse 24.8 | Kafka'dan doğrudan okuma, zaman serisi saklama, gecikme hesabı |
| İzleme | Grafana 11.3.0 | Canlı pano |
| Dağıtım | Docker Compose | Tek komutla bütün sistemi başlatma |
| Analiz | pandas, matplotlib | Deney sonuçlarının tablo ve grafikleri |

Bütün ayarlar (sürümler, portlar, kanal adları, Spark pencereleri, simülasyon) `.env` dosyasında,
kavşak kimlikleri ve karar eşikleri `config/config.yaml` dosyasındadır.
Bunları değiştirmek için koda dokunmak gerekmez. Deney planı (senaryolar, seed'ler, süre) `experiments/run_experiments.py` dosyasının başındadır.

---

## Gereksinimler

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Windows'ta WSL 2 ile; Linux'ta Docker Engine ve Compose v2)
- Git
- İlk çalıştırmada internet (Docker imajları, Spark'ın Kafka paketi ve Grafana eklentisi indirilir)
- Boş portlar: 3000, 4040, 8123, 9094 (`.env` dosyasından değiştirilebilir)

SUMO'yu ya da Python'u bilgisayara kurmak gerekmez, ikisi de Docker imajının içindedir.
Python yalnızca deneyleri toplu çalıştırmak ve sonuçları analiz etmek için gerekir.

---

## Hızlı başlangıç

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

Durumu ve günlükleri görmek için:

```bash
docker compose ps -a
docker compose logs -f sumo-kopru karar-servisi
```

`kafka-init` ve simülasyonu biten `sumo-kopru` konteynerlerinin `Exited (0)` görünmesi normaldir.

Kapatmak için:

```bash
docker compose down        # verileri korur
docker compose down -v     # ClickHouse ve Grafana verilerini de siler
```

---

## Canlı izleme panosu

Panoda üç kavşağın anlık yoğunluğu, aktif ışık planı, ClickHouse'a saniyede yazılan kayıt sayısı,
kuyruk, hız ve bekleme grafikleri, plan değişikliklerinin zaman çizelgesi, karar listesi ve uçtan uca
gecikme görülür. Yoğunluk, plan, kuyruk, hız ve bekleme panelleri en son veri gönderen koşuyu;
karar listesi ve gecikme panelleri seçili zaman aralığındaki bütün koşuları gösterir. İlk plan değişikliği birkaç dakika içinde gelir.

> Görüntüler geliştirme sırasındaki örnek bir çalışmadan alınmıştır, deney sonucu değildir.

![Grafana panosu: kavşak yoğunluğu, aktif ışık planları, işlenen kayıt, gecikme ve kuyruk](docs/gorseller/grafana_ust_kisim.png)
*Üç kavşağın anlık durumu, saniyede işlenen kayıt, ortalama gecikme ve kuyruk grafiği*

![Grafana panosu: ortalama hız, ortalama bekleme ve ışık planı zaman çizelgesi](docs/gorseller/grafana_plan_zaman_cizelgesi.png)
*Hız, bekleme ve ışık planı zaman çizelgesi*

![Grafana panosu: sinyal plan değişiklikleri ve uçtan uca gecikme](docs/gorseller/grafana_kararlar_gecikme.png)
*Plan değişiklikleri ve uçtan uca gecikme*

---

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

| Senaryo | Ne temsil eder? | Talep |
|---|---|---|
| `normal` | Sıradan bir gün. Yanlış alarm testi: hiç plan değişmemeli | toplam 1420 araç |
| `ani_artis` | Yaz akşamı yayla dönüşü: 20. ile 40. dakika arasında kuzeyden +600 araç/saat | toplam 1620 araç |
| `serit_kapanmasi` | Bayram trafiği: kuzey girişinde bir şerit kapalı, Akbelen ve yan yolda yüksek talep | toplam 2200 araç |

`ani_artis` senaryosunun etkisini görmek için `SURE` en az 2400 olmalıdır.

---

## Karar kuralı

Her kavşakta döngüsü 90 sn olan üç hazır plan vardır: dengeli **normal** plan, **kuzey-güney öncelik**
ve **doğu-batı öncelik** (öncelikli yöne 60 sn, diğer yöne 20 sn yeşil; K1'de
1 sn'lik hepsi kırmızı faz yüzünden kuzey-güney yeşili 1 sn kısadır). Eşikler `config/config.yaml` dosyasındadır.

- 30 saniyelik ortalama kuyruk **8'i geçerse yüksek**, **4'ün altındaysa düşük**, arası orta sayılır.
  Orta bant histerezis içindir, plan değiştirmez.
- Bir yön art arda **3 pencere yüksek** kalırsa o yöne öncelik veren plan seçilir.
- Kavşağın bütün yönleri art arda **3 pencere düşük** kalırsa normal plana dönülür.
- Aynı kavşakta iki değişiklik arasında **en az 90 saniye** geçer.

Eşikler ölçüme göre seçilmiştir: normal senaryoda (seed 1) 30 saniyelik ortalama kuyruk en fazla 7,4 araçtır,
bu yüzden giriş eşiği 8'dir. Diğer seed'lerde kuyruk tek bir pencerede 8,3'e kadar çıkabilir; art arda 3 pencere
kuralı bunu eler ve normal günde yanlış alarm oluşmaz.

---

## Deneyler ve sonuçlar

**3 senaryo × 2 mod (sabit, adaptif) × 3 seed = 18 koşu**, her biri 3600 simülasyon saniyesi.
İki mod aynı kodu, aynı rota dosyalarını ve aynı seed'leri kullanır. Tek fark, sabit modda köprünün
karar komutlarını uygulamamasıdır. Sabit koşular zaman kazanmak için `HIZ=20`, adaptif koşular `HIZ=2` ile
çalıştırılmıştır; `HIZ` simülasyonun gerçek saate göre ne kadar hızlı
aktığını belirler ve sabit modda sonucu değiştirmez.

Deneyler için Python 3.11 veya üstü gerekir. Linux ve macOS'ta `py` yerine `python3` yazın.

```bash
py -m pip install -r requirements.txt
py experiments/run_experiments.py          # eksik koşuları çalıştırır, hepsi yaklaşık 5 saat
py experiments/clickhouse_disa_aktar.py    # kuyruk, karar ve gecikme verilerini CSV'ye yazar
py experiments/analyze_results.py          # tabloları ve grafikleri üretir
```

Depoda 18 koşunun sonuçları hazır olduğu için `run_experiments.py` bitmiş koşuları atlar.
Hepsini baştan çalıştırmak için `--yeniden` ekleyin.

> **Dikkat:** `clickhouse_disa_aktar.py` komutunu yalnızca 18 koşuyu bu bilgisayarda çalıştırdıysanız ve sistem açıksa
> kullanın. Yeni klonlanmış depoda veritabanı boş olduğu için hazır CSV dosyalarının üzerine boş dosya yazar.
> Hazır sonuçlardan tabloları yeniden üretmek için `pip install` ve `analyze_results.py` komutları yeterlidir.

- Ham sonuçlar (SUMO tripinfo ve ClickHouse CSV'leri): `experiments/sonuclar/`
- Tablolar ve grafikler: `experiments/analiz/` (bütün tablolar: [karsilastirma.md](experiments/analiz/karsilastirma.md))

### Özet tablo

| Ölçüt | Ani artış: sabit → adaptif | İyileşme | Şerit kapanması: sabit → adaptif | İyileşme |
|---|---|---:|---|---:|
| Bekleme (sn/araç) | 51,56 → 24,71 | **%52,1** | 106,98 → 41,03 | **%61,6** |
| Zaman kaybı (sn/araç) | 89,90 → 49,02 | %45,5 | 170,60 → 72,63 | %57,4 |
| Seyahat süresi (sn) | 259,97 → 215,87 | %17,0 | 302,88 → 231,41 | %23,6 |
| Duruş sayısı (/araç) | 3,01 → 1,54 | %48,9 | 6,67 → 2,36 | %64,6 |
| Ortalama hız (km/sa) | 35,81 → 38,69 | %8,0 | 32,80 → 35,72 | %8,9 |
| Tamamlanan (araç/sa) | 1545,3 → 1546,7 | %0,1 | 1922,7 → 2052,0 | %6,7 |
| Sonunda yolda kalan | 74,7 → 73,3 | %1,8 | 277,3 → 148,0 | %46,6 |
| Plan değişikliği (koşu başına) | 2 | | 9,7 | |

Normal senaryoda karar servisi hiç plan değiştirmemiş, iki mod birebir aynı sonucu vermiştir.

![Sabit ve adaptif kontrolün bütün metriklerde karşılaştırması](experiments/analiz/grafik_hepsi.png)
*18 deney koşusunun sonuçları: sabit ve adaptif kontrol, 3 seed ortalaması, hata çubuğu: standart sapma*

---

## Uçtan uca gecikme

Uçtan uca gecikme, penceredeki en yeni ölçümün köprüden çıktığı andan o pencereye dayanan plan
değişikliğinin ışığa uygulandığı ana kadar geçen gerçek süredir.

| Senaryo | Uygulama sayısı | Ortalama | Ölçüm → karar | Karar → ışık |
|---|---:|---:|---:|---:|
| Ani artış | 6 | 9,3 sn | 8,6 sn | 0,7 sn |
| Şerit kapanması | 29 | 9,3 sn | 8,7 sn | 0,6 sn |

Gecikmenin büyük kısmı tasarım gereğidir: Spark bir pencereyi, bitişinden sonra **5 sn watermark**
dolmadan kapatmaz, ardından en çok **2 sn tetik** aralığı beklenir. Kalan süre Kafka okuma-yazma ve
hesaplamadır. Kararın ışığa uygulanması ortalama 1 saniyeden kısa sürer. Watermark ve tetik süresi `.env`
dosyasından küçültülerek gecikme azaltılabilir.

Köprü her simülasyon saniyesinde 12 kayıt üretir: bir koşu 43.200, 18 koşu 777.600 ham kayıttır.

---

## Sorun giderme

| Belirti | Çözüm |
|---|---|
| Pano boş, Spark yeni açıldı | İlk açılışta Spark, Kafka paketini indirirken simülasyon başlamış olabilir. `docker compose logs spark` içinde "Akış başladı" yazısını bekleyip `docker compose restart sumo-kopru` çalıştırın. |
| Panoda bazı paneller boş | Sağ üstteki zaman aralığının simülasyonun çalıştığı zamanı kapsadığından emin olun. |
| `port is already allocated` hatası | `.env` dosyasında ilgili portu (`GRAFANA_PORT`, `CLICKHOUSE_HTTP_PORT` vb.) değiştirin. |
| ClickHouse tablo değişikliği görünmüyor | Tablolar yalnızca ilk açılışta kurulur. `docker compose down -v` ile verileri silip yeniden başlatın. |
| Windows'ta `python` bulunamıyor | `py` komutunu kullanın. |
| Windows'ta `.sh` betikleri hata veriyor | Depo satır sonlarını `.gitattributes` ile LF tutar. Depoyu yeniden klonlayın. |

---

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

---

## Başka bir yol ağıyla kullanma

Bu adımlar için bilgisayarda SUMO 1.29 (`SUMO_HOME` tanımlı) ve `pyyaml` kurulu olmalıdır.

1. OSM haritasını `sumo/ham_harita/` içine koyup `scripts/harita_olustur.bat` içindeki dosya adlarını ve sınırları değiştirin, çalıştırın.
2. `config/config.yaml` içine yeni ağ dosyasını ve kavşakların trafik ışığı kimliklerini yazın.
3. `sumo/sinyal_planlari.add.xml` içinde her kavşak için `normal`, `kuzey_guney_oncelik` ve `dogu_bati_oncelik` planlarını tanımlayın.
4. `py scripts/sensor_olustur.py` ile sensörleri yeniden üretin.
5. `sumo/senaryolar/` içindeki akışların başlangıç ve bitiş yollarını yeni ağa göre yazın.

Pano K1, K2, K3 adlarını kullanır; kavşak adlarını aynı bırakmak yeterlidir.

---

## Veri kaynağı ve lisanslar

Harita verisi: © OpenStreetMap katkıcıları (ODbL). Trafik talebi sentetiktir; sinyal süreleri ve
talepler gerçek sayıma değil varsayıma dayanır. Sonuçlarda mutlak değerler değil, aynı koşullardaki
sabit ve adaptif karşılaştırması anlamlıdır.

Kullanılan açık kaynak yazılımlar: Eclipse SUMO / TraCI 1.29, Apache Kafka 3.8.0, Apache Spark 3.5.8,
ClickHouse 24.8, Grafana 11.3.0, kafka-python, PyYAML, pandas, matplotlib.

Bu proje Kocaeli Üniversitesi Yazılım Geliştirme I dersi kapsamında geliştirilmiştir.

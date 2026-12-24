# Mesaj formatı

Servisler birbirine yalnızca Kafka kanalları (topic) üzerinden bağlıdır. Bütün mesajlar JSON'dur ve
mesaj anahtarı (key) kavşak adıdır. Kanal adları `.env` dosyasından değiştirilebilir.

| Kanal | Gönderen | Okuyan |
|---|---|---|
| `trafik.ham` | SUMO köprüsü | Spark, ClickHouse |
| `trafik.ozet` | Spark | karar servisi, ClickHouse |
| `sinyal.komut` | karar servisi | SUMO köprüsü, ClickHouse |
| `sinyal.uygulama` | SUMO köprüsü | ClickHouse |

Ortak alanlar:

- `kosu_id`: koşunun adı, ör. `ani_artis_adaptif_seed2`
- `kavsak`: `K1`, `K2` ya da `K3`
- `yon`: aracın geldiği yön (`kuzey`, `guney`, `dogu`, `bati`)
- `sim_zamani`: simülasyon saniyesi
- Diğer `..._zamani` alanları ve pencere başlangıç/bitişleri: gerçek saat, epoch milisaniye

## trafik.ham

Her simülasyon saniyesinde, her kavşak ve yön için bir mesaj.

| Alan | Açıklama |
|---|---|
| `kosu_id`, `kavsak`, `yon`, `sim_zamani` | ortak alanlar |
| `kuyruk` | sensör alanında kuyrukta bekleyen araç sayısı |
| `bekleme` | o yöndeki araçların toplam bekleme süresi (sn) |
| `hiz` | şeritlerin ortalama hızı (m/s) |
| `doluluk` | sensörlerin ortalama doluluğu (%) |
| `gecen_arac` | son adımda sensör alanından çıkan araç sayısı |
| `aktif_plan` | kavşakta o an çalışan sinyal planı |
| `gonderim_zamani` | mesajın SUMO köprüsünden çıktığı an |

## trafik.ozet

Spark'ın 30 saniyelik, 10 saniyede bir kayan pencerelerinin sonucu.

| Alan | Açıklama |
|---|---|
| `kosu_id`, `kavsak`, `yon` | ortak alanlar |
| `pencere_baslangic`, `pencere_bitis` | pencerenin sınırları |
| `ort_kuyruk`, `max_kuyruk` | ortalama ve en yüksek kuyruk (araç) |
| `ort_bekleme`, `ort_hiz`, `ort_doluluk` | ham ölçümlerin pencere ortalaması |
| `gecen_arac` | penceredeki toplam |
| `kayit_sayisi` | pencereye giren ham mesaj sayısı |
| `son_gonderim_zamani` | penceredeki en yeni ham ölçümün gönderim zamanı |
| `ozet_zamani` | özetin hesaplandığı an |

## sinyal.komut

Yalnızca plan değişeceği zaman gönderilir.

| Alan | Açıklama |
|---|---|
| `kosu_id`, `kavsak` | ortak alanlar |
| `eski_plan`, `yeni_plan` | `normal`, `kuzey_guney_oncelik` ya da `dogu_bati_oncelik` |
| `yogunluk` | kararı doğuran seviye: `yuksek` ya da `dusuk` |
| `sebep` | kararın yazılı açıklaması |
| `son_gonderim_zamani` | özetten aynen taşınır (gecikme hesabı için) |
| `karar_zamani` | kararın verildiği an |

## sinyal.uygulama

Köprü planı SUMO'da değiştirdikten hemen sonra gönderir.

| Alan | Açıklama |
|---|---|
| `kosu_id`, `kavsak`, `sim_zamani` | ortak alanlar |
| `plan` | uygulanan plan |
| `son_gonderim_zamani`, `karar_zamani` | komuttan aynen taşınır |
| `uygulama_zamani` | ışığın değiştiği an |

Uçtan uca gecikme = `uygulama_zamani` - `son_gonderim_zamani`. ClickHouse bunu
`sinyal_uygulamalari` tablosunda `uctan_uca_gecikme_ms` sütununda hesaplar.

# Sabit süreli vs adaptif kontrol (3 seed ortalaması)

% iyileşme: pozitif = adaptif daha iyi.

## Normal gün

| Metrik | Birim | Sabit | Adaptif | İyileşme |
|---|---|---:|---:|---:|
| Ortalama bekleme süresi | sn / araç | 20.53 | 20.53 | +0.0% |
| Ortalama zaman kaybı | sn / araç | 39.80 | 39.80 | +0.0% |
| Ortalama seyahat süresi | sn / araç | 199.83 | 199.83 | +0.0% |
| Ortalama duruş sayısı | duruş / araç | 1.27 | 1.27 | +0.0% |
| Ortalama hız | km/sa | 39.62 | 39.62 | +0.0% |
| Throughput (tamamlanan araç) | araç / saat | 1346.67 | 1346.67 | +0.0% |
| Simülasyon sonunda yolda kalan | araç | 73.33 | 73.33 | +0.0% |
| Ortalama kavşak kuyruğu | araç | 2.79 | 2.79 | +0.0% |

## Yayla dönüşü (ani artış)

| Metrik | Birim | Sabit | Adaptif | İyileşme |
|---|---|---:|---:|---:|
| Ortalama bekleme süresi | sn / araç | 51.56 | 24.71 | +52.1% |
| Ortalama zaman kaybı | sn / araç | 89.90 | 49.02 | +45.5% |
| Ortalama seyahat süresi | sn / araç | 259.97 | 215.87 | +17.0% |
| Ortalama duruş sayısı | duruş / araç | 3.01 | 1.54 | +48.9% |
| Ortalama hız | km/sa | 35.81 | 38.69 | +8.0% |
| Throughput (tamamlanan araç) | araç / saat | 1545.33 | 1546.67 | +0.1% |
| Simülasyon sonunda yolda kalan | araç | 74.67 | 73.33 | +1.8% |
| Ortalama kavşak kuyruğu | araç | 4.96 | 3.55 | +28.5% |

## Şerit kapanması (bayram)

| Metrik | Birim | Sabit | Adaptif | İyileşme |
|---|---|---:|---:|---:|
| Ortalama bekleme süresi | sn / araç | 106.98 | 41.03 | +61.6% |
| Ortalama zaman kaybı | sn / araç | 170.60 | 72.63 | +57.4% |
| Ortalama seyahat süresi | sn / araç | 302.88 | 231.41 | +23.6% |
| Ortalama duruş sayısı | duruş / araç | 6.67 | 2.36 | +64.6% |
| Ortalama hız | km/sa | 32.80 | 35.72 | +8.9% |
| Throughput (tamamlanan araç) | araç / saat | 1922.67 | 2052.00 | +6.7% |
| Simülasyon sonunda yolda kalan | araç | 277.33 | 148.00 | +46.6% |
| Ortalama kavşak kuyruğu | araç | 7.54 | 7.64 | -1.3% |

## Plan değişikliği sayısı (adaptif koşular)

| Senaryo | Ortalama plan değişikliği |
|---|---:|
| Normal gün | 0.0 |
| Yayla dönüşü (ani artış) | 2.0 |
| Şerit kapanması (bayram) | 9.7 |

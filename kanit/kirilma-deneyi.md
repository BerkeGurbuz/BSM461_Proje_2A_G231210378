# Z11 — Kırılma deneylerinin kanıtı (dizin)

Yönerge (Bölüm 7) Z11 kanıtını `kanit/kirilma-deneyi.*` adıyla istiyor. Dört deney ve iki düzeltme sonrası tekrar
için ayrı günlükler tuttuk; bu dosya hangi deneyin hangi dosyada olduğunu ve raporun hangi bölümünde yorumlandığını
gösterir. Bütün deneyler `is/kirilma_deneyi.sh` ile çalıştırıldı; sonuçlar `is/akis_kontrol.py` ile Kafka'daki
mesajlara karşı satır satır doğrulandı. Sayıların hepsi `kanit/olcumler.csv`'de de var.

| Deney | Ne yapıldı | Komut | Kanıt dosyaları | Rapor |
|---|---|---|---|---|
| K1 — yük | Üretici 240 s boyunca 80, 400 ve 1000 olay/s gönderdi | `bash is/kirilma_deneyi.sh yuk 80` (400, 1000) | `kirilma-yuk-80.txt`, `kirilma-yuk-80-akis.txt`, `kirilma-yuk-400*.txt`, `kirilma-yuk-1000*.txt` | §11.1, Tablo 11.2 |
| K1 çözüm | 1000 olay/s, parti başına 100.000 mesaj | `bash is/kirilma_deneyi.sh yuk 1000 m100k --max-ofset 100000` | `kirilma-yuk-1000m100k.txt`, `kirilma-yuk-1000m100k-akis.txt` | §11.1, Tablo 11.2 |
| K2 — Kafka düşer | Akış ve üretici çalışırken Kafka 62 s durduruldu | `bash is/kirilma_deneyi.sh kafka` | `kirilma-kafka.txt`, `kirilma-kafka-akis-1.txt`, `kirilma-kafka-uretici.txt` | §11.2, Tablo 11.3 |
| K2b — teslim sayacıyla | Aynı deney, üreticide `on_delivery` sayacı | `bash is/kirilma_deneyi.sh kafka b` | `kirilma-kafka-b.txt`, `kirilma-kafka-b-akis-1.txt`, `kirilma-kafka-b-uretici.txt` | §11.2, Tablo 11.4 |
| K3 — Elasticsearch düşer | Akış `--es` ile çalışırken ES 63 s durduruldu; akış çöktü, aynı checkpoint ile yeniden başlatıldı | `bash is/kirilma_deneyi.sh es` | `kirilma-es.txt`, `kirilma-es-akis-1.txt`, `kirilma-es-akis-2.txt`, `kirilma-es-uretici.txt` | §11.3, Tablo 11.5–11.6 |
| K3b — yeniden denemeyle | Aynı deney, ES'e yazmada 180 s'ye kadar yeniden deneme | `bash is/kirilma_deneyi.sh es b` | `kirilma-es-b.txt`, `kirilma-es-b-akis-1.txt`, `kirilma-es-b-uretici.txt` | §11.3, Tablo 11.7 |
| K4 — S3 düşer | Toplu iş T1/T2'yi yazarken S3 49 s durduruldu | `bash is/kirilma_deneyi.sh s3` | `kirilma-s3.txt`, `kirilma-s3-toplu.txt`, `kirilma-s3-yeniden.txt`, `kirilma-s3-surum.txt` | §11.4, Tablo 11.8 |

Kod, yapılandırma ya da hesapla bulunan kırılma noktaları (K5–K9) için ayrı deney yapılmadı; gerekçeleri raporun
§11.5 bölümünde ve Tablo 11.1'de.

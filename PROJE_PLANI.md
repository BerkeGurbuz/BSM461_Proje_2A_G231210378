# BSM 461 — Büyük Veriye Giriş · Dönem Projesi · Çalışma Planı

> Bu dosya projenin **tek doğruluk kaynağıdır**. Her oturumda önce bunu oku, iş bittikçe kutucukları işaretle,
> alınan kararları ve ölçümleri "Karar Defteri" / "Ölçüm Defteri" bölümlerine yaz.
> Kaynak: `OdevDosyasi-SXfIqAHJHE2o2b3SVcVxbA.pdf` (27 sayfa, Dr. Öğr. Üyesi Sümeyye Kaynak, 2026-2027 Güz).

---

## 0. Kritik bilgiler

| | |
|---|---|
| **Son teslim** | **11 Aralık 2026 Cuma 23.59** — geç teslim KABUL EDİLMEZ, ara teslim yok |
| **Ağırlık** | Genel notun %25'i (vize ile aynı) |
| **Grup** | 3 kişi, aynı şube |
| **Sunum** | 13–14. hafta, kurayla · 10 dk sunum + 2 dk soru |
| **Kit** | https://github.com/sumeyyekaynak/bsm461-proje-kit |
| **Projenin tek cümlesi** | "Bu sistemi ben kurdum, her parçasının neden orada olduğunu biliyorum ve nerede kırılacağını söyleyebilirim." |

### ⏱️ Kalan süre takvimi (2026-12-07 itibarıyla — 4 gün)

| Gün | Hedef |
|---|---|
| **Pzt 7 Ara** | Adım 3 ✅ · Adım 4 (Z1 hesap) · Adım 5 (Z0 taslak) · Adım 6 (Parquet/kodek ölçümleri) · Adım 7 (sıcak nokta) |
| **Sal 8 Ara** | Adım 8 (toplu iş + explain + Spark UI + performans ×3 + 2 grafik) · Adım 10 (Delta + Ctrl+C deneyi) |
| **Çar 9 Ara** | Adım 11 (akış: konu, watermark deneyi, yeniden başlatma) · Adım 9 (Mongo) · Adım 12 (pano) |
| **Per 10 Ara** | Adım 14 (kırılma deneyleri) · Adım 13, 15 · rapor birleştirme · README |
| **Cum 11 Ara** | Adım 16–18: rapor PDF, sunum PDF, sıfırdan çalıştırma testi, `teslim` etiketi, SABIS — **23.59** |

### Grup bilgileri

- [x] **Şablon:** `satis` (Şablon 2 — Gerçek zamanlı satış ve stok takibi) · Kafka konusu: `satislar`
- [x] **Grup kodu:** `G231210378`
- [x] **Şube:** `2A`
- [x] **Grup üyeleri (3 kişi):** Berke Gürbüz, Emirhan Çoruh, Tarık Toplu (G231210010, hocaya 2026-12-07'de e-postayla bildirildi)
  - Grup kodu değişmez: yönerge s.27 "Grup kodu, grup kurulduğunda belirlenir ve değişmez" (Tarık'ın no'su daha küçük olsa da). Katkı beyanı 3 üyeyle.
  - [ ] Tarık GitHub deposuna eklenecek (kullanıcı)
- [x] **Depo adı:** `BSM461_Proje_2A_G231210378`
- [x] **Rapor dosyası:** `BSM461_Proje_2A_G231210378.pdf` · **Sunum:** `BSM461_Proje_2A_G231210378_sunum.pdf`
- [x] **Ortam:** Docker Desktop kuruldu (2026-12-03) · RAM 16 GB → Docker'a 7–8 GB verilebilir (ES+Kibana dahil yeter)

### Satış şablonu özeti (bizim şablonumuz)

- **Veri:** `uretici.py --sablon satis` · alanlar: `olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur`
  (`tur` = satış / iade / stok girişi)
- **Başlangıç stoğu:** `s3://ham/satis_baslangic_stok.csv`
- **Boyut tabloları:** `urunler.csv` (kategori, marka, maliyet), `magazalar.csv` (şehir, metrekare) → `s3://ham/boyut/satis/`
- **Örnek akış soruları:** hangi ürünün stoku kritik eşiğin altına düştü? · mağaza başına saatlik ciro
- **Örnek toplu sorular:** en çok satan / en çok iade edilen ürünler · mağaza karşılaştırması · iade oranı
- **Öne çıkan katman:** tablo biçimi ve SQL analiz (**H9 / Z7 Delta**) · akış (H10–H11)
- **Tuzak:** aynı satış iki kez gelirse stok yanlış düşer → **idempotentlik (H3)** gerçek sorun → `siparis_id` ile tekrar ayıklama, tam bir kez teslim
- **Z9:** Şablon 2 → **pano** (Kibana: `--profile pano` + sonuçları ES'e yaz · ya da Grafana · ya da Python grafikleri)
- **KVKK:** kişisel alan büyük olasılıkla yok (müşteri bilgisi yok) — veri sözlüğünde doğrulanıp yazılacak

### 🎴 SENARYO KARTI (G231210378 · satis) — `kanit/senaryo.txt`

| Koşul | Değer | Hangi kararı belirler |
|---|---|---|
| Sistem | bir mağaza zinciri | — |
| Ortalama hız | **40 olay/s** (satış/iade/stok) | Z1 hacim, Z8 bölüm sayısı |
| Tepe yük | en yoğun saatte ortalamanın **2 katı** (80 olay/s) | Z1 kapasite, Z11 yük deneyi |
| Uyarı süresi | akış sorusunun cevabı en geç **120 s** | Z8 trigger + çıktı kipi |
| Geç veri | olayların **%1**'i en fazla **30 dk** geç | Z8 watermark |
| Kayıp sınırı | geç kalıp atılan ≤ olayların **%0,1**'i | Z8 watermark |
| Saklama | ham veri **365 gün** | Z1 depolama hacmi |
| Servis sorgusu | **p99 ≤ 2000 ms** | Z6 servis deposu |

**⚡ Kartın ana çelişkisi (Z8'in kalbi, sunumda "en önemli karar" adayı):**
Geç olaylar %1 ve 30 dk'ya kadar geç → kayıp ≤ %0,1 olması için watermark ≈ **30 dk** olmalı (kısa watermark
geç olayların çoğunu atar → kayıp ~%1'e yaklaşır, sınırın 10 katı). Ama uyarı **120 s** içinde çıkmalı.
`append` kipi pencere ancak watermark geçince yazar (≥30 dk gecikme) → uyarı sınırını çiğner.
**Aday çözüm:** watermark 30 dk + `update` çıktı kipi + ≤60 s trigger → ara sonuç 120 s içinde çıkar, geç gelenler
pencereyi sonradan düzeltir. Bedeli: durum (state) büyür, sonuç "kesin" değil "düzeltilebilir". → deneyle ölçülecek
(watermark 2 dk vs 30 dk; kart oranı vs `--gec-orani 0.3`).

### Altın kurallar (asla unutma)

1. **Ölçüm kuralı:** "daha hızlı / daha iyi" denen her yerde ölçülmüş bir sayı olmalı. Ölçümün nasıl alındığı yazılır (veri boyutu, makine, kaç tekrar).
2. **ASLA uydurma sayı yazma** → o bileşen SIFIR. Raporda olup `kanit/olcumler.csv`'de olmayan sayı kalmayacak.
3. **ASLA uydurma kaynak/alıntı** → rapordan −10.
4. Her bileşen iki soruyu cevaplar: **Ne yaptınız? Neden böyle yaptınız?** + alternatif tartışması (Tam puan için şart).
5. Bulgular **bizim verimizden** (grup kodu ile üretilen) sorgu + ölçümle gösterilir, üretici kodundan değil.
6. Eşikler / hızlar / gecikmeler **senaryo kartından** gelir.
7. README adımlarıyla sistem sıfırdan ayağa kalkmalı (yoksa Z5 ve Z8 yarı puan).
8. Ham veri (büyük dosyalar) depoya **konmaz** — üretim komutu `--grup` ile yazılır.
9. Yapay zekâ kullanımı **beyan edilecek** (Z12).
10. Kitin sadeleştirmeleri (tek Kafka düğümü, tek kopya, güvenlik kapalı) Z0, Z3, Z11'de **tartışma malzemesidir**.

---

## 1. Şablonlar (seçim referansı)

| # | Şablon | Konu (Kafka) | Alanlar | Boyut tablosu | Öne çıkan | Tuzak |
|---|---|---|---|---|---|---|
| 1 | `log` Web log | `web-loglari` | olay_zamani, ip, yontem, yol, durum, bayt, sure_ms, ajan | ip_bilgisi.csv (ülke, kurum türü) | ES arama+pano (H8 zorunlu), akış | Birkaç IP trafiğin çoğu → bölüm anahtarı |
| 2 | `satis` Satış/stok | `satislar` | olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur | urunler.csv, magazalar.csv, başlangıç stoğu | Delta + SQL (H9), akış | Çift satış → stok yanlış (idempotentlik) |
| 3 | `iot` Sensör | `sensorler` | olay_zamani, sensor_id, bolge, sicaklik, nem, titresim | sensorler.csv (model, kurulum yılı) | Pencere/watermark/geç veri (H11), bölümleme | `--gec-orani` ile watermark ölç |
| 4 | `haber` Haber | `haberler` | olay_zamani, haber_id, kaynak, kategori, baslik, metin | kaynaklar.csv | Ters indeks + Türkçe analizör (H8 zorunlu) | "ihracatımızdan" → "ihracat" bulunmalı |

Örnek sorular (zorunlu değil):
- **Log** — akış: son 5 dk 5xx oranı eşiği aştı mı; en yavaş yol · toplu: saate göre trafik, en çok hata üreten yollar, bot oranı
- **Satış** — akış: kritik stok altına düşen ürün; mağaza başına saatlik ciro · toplu: en çok satan/iade edilen, mağaza karşılaştırması, iade oranı
- **IoT** — akış: son 10 dk normal dışı sensör; susan sensör · toplu: bölge bazında günlük desen, anomali sıklığı, sensör başına veri kaybı
- **Haber** — akış: son 1 saatte en çok geçen konular; kategori başına haber hızı · toplu: kaynak karşılaştırması, konuların zaman içinde seyri

**Soru kuralı:** ≥2 akış + ≥2 toplu soru; aynı türden ikisi tekrar olmasın (biri eşik aşımı, öteki sıralama/eğilim).

---

## 2. Puanlama (100) — öncelik sırası

| Bileşen | Puan | Öncelik |
|---|---|---|
| **Z11** Nerede kırılır | **20** | 🔴 |
| **Z5** Toplu işleme | **10** | 🔴 |
| **Z8** Akış hattı | **10** | 🔴 |
| **Sunum** | **10** | 🔴 |
| Z0 Mimari + garanti tablosu | 8 | 🟠 |
| Z3 Bölümleme/çoğaltma/tutarlılık | 7 | 🟠 |
| Z10 Veri kalitesi | 7 | 🟠 |
| Z2 Dosya biçimi | 5 | 🟡 |
| Z7 Tablo biçimi | 5 | 🟡 |
| Z12 + rapor düzeni + çalıştırılabilirlik | 5 | 🟡 |
| Z6 Servis deposu | 4 | 🟡 |
| Z1 Ölçek | 3 | 🟢 |
| Z4 Nesne deposu | 3 | 🟢 |
| Z9 Arama/pano | 3 | 🟢 |

Düzeyler: **Tam %100** (çalışıyor + ölçüm/hesap + alternatif) · **İyi %70** (ölçüm zayıf/alternatif yok) · **Kısmi %40** ("kitte öyleydi") · **Yok %0**.
Yapılamayan bileşen → neden yapılamadığını ve nasıl yapılması gerektiğini yaz (Kısmi alabilir). Hiç söz edilmeyen = 0.

### Doğrudan puan kaybı
| Durum | Sonuç |
|---|---|
| Ölçülmemiş sayı | O bileşen 0 |
| Uydurma kaynak | Rapordan −10 |
| README ile ayağa kalkmıyor | Z5, Z8 yarı puan |
| Başka grubun işi | Proje 0 + disiplin |
| `teslim` etiketi geç/taşınmış | Teslim etmemiş sayılır |

---

## 3. Yapılacaklar — 18 adım (checklist)

Komutlar kit klasöründe (depo kökü, `docker-compose.yml` yanında) çalışır.
`docker compose exec araclar …` = Python araçları · `docker compose exec spark …` = Spark işleri.

### Adım 1 — Grup, şablon, depo
- [x] Şablon seçildi → `satis`
- [x] Grup kodu belirlendi → `G231210378`
- [x] Yerel git deposu başlatıldı (`main`, `core.autocrlf=false`; .gitignore'a PDF ve büyük veri eklendi)
- [x] Açık (public) GitHub deposu: `BSM461_Proje_2A_G231210378` (remote eklendi 2026-12-03, Emirhan depoda 2026-12-07)
- [ ] İş bölümü konuşuldu (bkz. §6)
- **Rapora:** kapak (grup kodu, üyeler, şube, şablon)

### Adım 2 — Kit kurulumu ve doğrulama
- [x] Docker Desktop 29.10.1 + Compose v5.8.1 kuruldu; Docker 16 CPU, 7,6 GiB bellek görüyor
  - ⚠️ Bash'te `docker` PATH'te yoksa: `export PATH="/c/Program Files/Docker/Docker/resources/bin:$PATH"`
  - 🔧 **docker-compose.yml değişikliği:** s3 healthcheck `localhost` → `127.0.0.1` (busybox wget localhost'u IPv6 ::1'e
    çözüyor, SeaweedFS yalnız IPv4 dinliyor → s3 "unhealthy" kalıyor, spark/araclar başlamıyordu). **README'de yazılacak.**
    Bu aynı zamanda Z11 için gerçek bir "kırılma" örneği: sağlık kontrolü yanlış pozitif → bağımlı servisler hiç kalkmadı.
  - Ortam (2026-12-03): Windows 11, i7-11800H, 15,8 GB RAM, Hypervisor çalışıyor; WSL ve Docker yoktu.
  - WSL 2 varsayılanı RAM'in yarısı (~7,9 GB) → kit için yeterli, `.wslconfig` gerekmez.
- [x] Kit indirildi (commit `bf6b716`, 2026-11-24), içeriği depo köküne kopyalandı
  - Not: köke gelen `README.md` kitin README'si; teslimden önce **bizim** sıfırdan-çalıştırma README'mizle değiştirilecek (kitinki `kanit/`e değil, referans olarak tutulabilir).
- [x] `docker compose up -d` (ilk kurulum ~10 dk, imajlar ~3,4 GB)
- [x] Doğrulama — hepsi ✅ (metin kanıtı: `kanit/ortam-dogrula.txt`, 2026-12-03 17:12)
- [x] **Kullanıcı:** Git Bash'te `./dogrula.sh --tam` çalıştırıp ekran görüntüsünü `kanit/ortam.png` olarak kaydetti
- Doğrulama komutları (Windows/PowerShell'de):
  ```
  docker compose exec araclar python araclar/dogrula.py
  docker compose exec spark spark-submit is/dogrula_spark.py
  ```
  (Git Bash'te: `./dogrula.sh --tam`)
- [x] Hiç ❌ yok (açılmamış ES/Mongo için ➖ normal)
- [x] Ekran görüntüsü → `kanit/ortam.png`
- **Rapora:** Ek — ortam kanıtı

### Adım 3 — Veriyi tanı
- [x] Senaryo kartı → `kanit/senaryo.txt` (özeti §0'da)
  ```
  docker compose exec araclar python araclar/senaryo.py --grup <kod> --sablon <şablon>
  ```
- [x] Üreticiyi kısa çalıştır ve oku → `kanit/ornek-akis-olaylari.txt` (2026-12-07)
  ```
  docker compose exec araclar python araclar/uretici.py --grup <kod> --sablon <şablon> --hiz 5 --sure 10
  docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic <konu> --from-beginning --max-messages 20
  ```
- [x] **Veri sözlüğü** → `rapor/RAPOR_TASLAK.md` Ek A (kaynak: `analiz/veri_profili.py` → `kanit/veri-profili.txt`)
- [x] **4 kusur** verimizden: ürün 1 %21,12 · 28 dk geç olay (S000000002) · 5.940 tekrar · 6.029 kirli (%0,201)
- [x] **2 akış + 2 toplu soru** yazıldı (taslak, kullanıcı onayı bekliyor):
  - A1 akış·eşik: stoku kritik eşiğin (20 adet = en küçük stok girişi partisi) altına düşen ürün
  - A2 akış·sıralama: son 1 saatte mağaza başına ciro sıralaması
  - T1 toplu·sıralama: en çok satan/iade edilen ürünler + kategori iade oranı + brüt kâr (urunler join)
  - T2 toplu·desen: gün×saat satış deseni + şehir/mağaza m² başına ciro (magazalar join)
- [x] **KVKK notu** (taslak): kişisel alan yok; müşteri no eklenirse tuzlu hash
- **Rapora:** Özet (4 soru) · kapak (senaryo kartı) · Ek (veri sözlüğü) · Bölüm 10 (KVKK)

### Adım 4 — Ölçek · Z1
- [x] Senaryo kartından ortalama hız ve tepe çarpanı; ortalamaya mı tepeye mi göre tasarım → gerekçe (akış tepeye, depolama ortalamaya)
- [x] Olay başına ortalama bayt **ölçüldü**: 153,3 + 1 = 154,3 bayt
- [x] 194,6 GB/yıl JSON → 13,6 GB/yıl Parquet zstd (÷14,3)
- [x] Tek makine yeter (hacim); dağıtık = dayanıklılık için · ⚠️ H1 eşik tablosu satırını kullanıcı ders notundan ekleyecek
- [x] 10× (1,95 TB/yıl) ve 100× (19,5 TB/yıl) analizi → rapor §4
- **Rapora:** Bölüm 4 · her sayının birimi ve kaynağı yazılı

### Adım 5 — Mimari taslak · Z0
- [x] Omurga şeması kendi sistemimiz için (bilinmeyenlere "?") → rapor §3
- [x] Garanti tablosu iskeleti → rapor §3
- [x] Taslak depoda (`rapor/RAPOR_TASLAK.md`)
- **Rapora:** Bölüm 3 (taslak)

### Adım 6 — Toplu veri + Parquet · Z2, Z4
- [x] Toplu veri üretildi 2026-12-07: 3.000.000 olay, 14 gün (11-23…12-06), 46 s, 14 dosya, 459,8 MB JSON
- Toplu veri üretme komutu (~35–46 sn):
  ```
  docker compose exec araclar python araclar/uretici.py --grup <kod> --sablon <şablon> --toplu 3000000 --gun 14
  ```
  (yeniden çalıştırma eskisini siler; eklemek için `--ekle`; boyut tabloları `s3://ham/boyut/<şablon>/`)
- [x] İskelet yerine kendi ölçüm işimiz çalıştı (`is/bicim_olcum.py`); iskelet Adım 8'de yeniden yazıldı:
  ```
  docker compose exec -T spark spark-submit is/toplu_is.py      # --ui-bekle 300 → Spark UI açık kalır
  ```
- [x] JSON 462,8 MB · snappy 51,2 / **zstd 32,4** / gzip 37,0 MB · sorgu JSON 1,96 s vs zstd 0,31 s (3 tekrar) → `kanit/bicim-olcum.txt`
- [x] `tarih=` düzeni; düz yazım 18 dosya (2,90 MB) vs repartition 14 dosya (3,66 MB)
- [x] **Kirli veri sayımı**: 6.029 kirli, 5.940 tekrar → `olcumler.csv`
- **Rapora:** Bölüm 5 (biçim + nesne deposu)

### Adım 7 — Bölüm anahtarı ve sıcak nokta · Z3
- [x] Aday anahtarlar: urun_id, magaza_id, tarih, siparis_id, magaza_id+urun_id
- [x] urun_id 1,98 · magaza_id 2,57 · tarih 2,59 · siparis_id 1,00 · bileşik 1,26 → `kanit/sicak-nokta.txt`
- [x] Tuzlama (7 sıcak ürün, 0–7 tuz): 1,98 → 1,42
- [x] Tekrar 5.940; ayıklanmasaydı satış adedi +16.018, net ciro +20,78 M TL (%0,199) → rapor §6
- [x] Olay kaydı C (PC/EC) · görünüm A (PA/EL) → rapor §6
- [x] Çoğaltma tablosu → rapor §6
- **Rapora:** Bölüm 6

### Adım 8 — Toplu iş + hızlandırma · Z5
- [x] `is/toplu_is.py` yeniden yazıldı: elle şema → karantina + dedup → `satis_olaylar` (Delta, zstd, tarih) → T1 (urunler join) / T2 (magazalar join) → 6 Delta tablosu; 46,8 / 46,4 / 52,8 s → `kanit/toplu-is.txt`
- [x] `explain(mode="formatted")` → `kanit/explain-1.txt`; satır satır yorum rapor §7 (PushedFilters, ReadSchema budama, BroadcastHashJoin, tek Exchange)
- [x] Map / shuffle / reduce: partial_sum → Exchange(kategori, 8) → final sum (rapor §7 tablosu)
- [x] Spark UI ekran görüntüleri: `kanit/spark-ui-jobs.png` (119 iş), `spark-ui-stage.png` (Stage 10, görev 0,3–14 s), `spark-ui-sql.png` (T1, BroadcastHashJoin) → rapor §7
- [x] **Performans ×3** (`is/performans.py` → `kanit/performans.txt`, ısınma + 3 tekrar): K1 broadcast 2,08× · K2 shuffle 200→8 1,67× · K3 bölüm budama 14→1 dosya 1,50×
- [x] Kirli veri kararı: karantina tablosu (6.029), tekrar dedup (5.928) — neden: rapor §7
- [x] **3 grafik** (`analiz/grafikler.py`, yerel Python + matplotlib) → `rapor/sekil/`; bulgu cümleleri rapor §7
- **Rapora:** Bölüm 7 ✅

### Adım 9 — Servis deposu · Z6
- [x] Erişim deseni tablosu (S1–S5): p99 3,2–9,5 ms ≪ 2000 ms (akış yazarken, 1000 tekrar) → `kanit/servis-olcum.txt`, rapor §9
- [x] Depo: **Elasticsearch 8.15.3** (`docker compose --profile pano up -d`) — toplama/sıralama + Kibana aynı veri; doğruluk kaynağı Delta
- [x] Veri modeli: gömme (kategori/marka, şehir); `_id` = iş anahtarı (idempotent); `dynamic: strict` · `is/servis_es.py`, `is/es_yukle.py`, `is/akis_satis.py --es`
- [x] Shard: hash(_id) → dengeli; monoton anahtar (pencere/zaman) aralık parçalamada sıcak parça → rapor §9
- **Rapora:** Bölüm 9 ✅

### Adım 10 — Tablo biçimi · Z7
- [x] Toplu çıktı Delta tablosu (6 tablo, `s3a://tablolar/`, Adım 8)
- [x] İkinci yazma: v0 13 gün → v1 yeni gün (append) → v2 aynı gün yanlışlıkla tekrar → v3 RESTORE (4,55 s) · `is/delta_deney.py --mod surum` → `kanit/delta-surum.txt`
- [x] `DESCRIBE HISTORY` + `versionAsOf`: v1 / v2 son gün cirosu 730,37 / 1.460,74 M TL, 200.407 tekrar
- [x] **Atomik yazma deneyi** (SIGINT = Ctrl+C, süreç grubuna): 18. s'de kesme → Delta 2.988.043 satır, yalnızca v0; Parquet 0 dosya + okuma HATA → `kanit/delta-kesinti.txt` (8. s'deki deneme: ikisi de sağlam, yazma henüz başlamamıştı)
- [x] Tablo biçimi olmasaydı: veri kaybı, çift yükleme geri alınamaz, yarım okuma → rapor §5.x
- **Rapora:** Bölüm 5 ✅

### Adım 11 — Akış hattı · Z8
- [x] Konu: 3 bölüm, anahtar `urun_id` (tepe 12 KB/s → hacim değil paralellik belirler); ölçülen en dolu bölüm 1,24× (%41,3); sıra yalnızca ürün içinde
  ```
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 3
  ```
- [x] Üretici `acks=all` + idempotent (kit varsayılanı) → rapor §8
- [x] Çalıştır:
  ```
  docker compose exec spark spark-submit is/akis_satis.py --ad ana          # A1 stok + uyarı, A2 5 dk ciro → Delta
  docker compose exec araclar python araclar/uretici.py --grup G231210378 --sablon satis --hiz 40
  docker compose exec -T spark spark-submit is/akis_kontrol.py --ad ana     # Kafka "gerçeği" ile karşılaştır
  ```
- [x] `is/akis_satis.py`: watermark 30 dk, 5 dk sabit pencere, update kipi, 30 s tetik, foreachBatch MERGE → Delta; A1 + A2
- [x] Çekişme: kayıp 0 ve uyarı ≤57 s tutuldu; ödün = sonuç kesinliği (30 dk düzeltilebilir) + durum (3,5×)
- [x] 🔴 **Watermark deneyi** D1 (kart, %0,97 geç) / D2 (%30 geç): w30 eksik 0 / 0 · w2 eksik 139 (%0,83) / 4.269 (%25,5) · dedupsuz fazla 37 / 39 → `kanit/akis-d1*`, `akis-d2*`
- [x] **Yeniden başlatma** D3 (Ctrl+C, 40 s kapalı): 3.686 + 10.747 = 14.433 = Kafka; eksik 0, fazla 0, stok hatası 0, çift uyarı 0 → `kanit/akis-d3-*`
- [x] **Teslim garantisi:** uçtan uca tam bir kez = checkpoint (ofset + durum) + MERGE + txnVersion'lı append
- **Rapora:** Bölüm 8 ✅

### Adım 12 — Arama / pano · Z9
- [x] Kibana panosu kodla kuruldu (`analiz/pano_kur.py`): A1 kritik stok + uyarılar, A2 son 1 saat sıralama + 5 dk zaman serisi, T2 ısı haritası, T1 kategori; 30 s yenileme → `kanit/pano-kibana.png`
- **Rapora:** Bölüm 9 ✅

### Adım 13 — Bulgular · Z10
- [x] KVKK notu son hâli (kişisel alan yok → maskeleme uygulanmadı; sadakat kartı eklenirse tuzlu özet; güvenlik kapalı → üretimde TLS) → rapor §10
- [x] Kirli veri tek tablo (Tablo 10.1): toplu + akış · eksik/null, tekrar, geç, çarpık · ne yapıldı · yapılmasaydı (ölçülü)
- [x] Üç grafik temiz `satis_olaylar`'dan (Adım 8), bulgu cümleleri §7'de
- [ ] (İsteğe bağlı) akış çıktısından grafik — yapılmadı, pano bu işi görüyor
- ⚠️ Eksik: akış kirli mesajları ayrı tabloya/konuya yazmıyor (yalnızca filtre; Kafka'da 7 gün) → raporda açıkça yazıldı
- **Rapora:** Bölüm 10

### Adım 14 — Sistemi kır · Z11 🔴 %20
- [x] **9 kırılma noktası** tablosu (K1–K9): kırılma noktası · tetikleyen · belirti · ne yaparsınız → rapor Tablo 11.1
- [x] **4'ü gerçekten denendi** (`bash is/kirilma_deneyi.sh yuk|kafka|es|s3`), kanıt → `kanit/kirilma-*.txt`:
  - K1 yük 80 / 400 / 1000 olay/s: 80 ve 400 sorunsuz; 1000'de akış ≈597 mesaj/s'de tıkandı (tavan maxOffsetsPerTrigger 20000 / 30 s), 61.467 mesaj kuyrukta, uyarı p95 80,1 s
  - K2 Kafka 62 s kapalı: üretici bellekte bekletti, kayıp 0; akış durmadı (parti 98,5 s); üretici hata görmedi (K5 sessiz kayıp riski)
  - K3 ES 63 s kapalı: akış 25 s'de çöktü (URLError), yeniden başlatınca tam bir kez + ES = Delta 488/488; ama uyarı p95 208 s > 120 s
  - K4 S3 49 s kapalı (toplu iş): iş bekledi, 119,4 s'de bitti; kesintili ve normal sürüm farkı 0 satır
- Komut adayları (kullanılanlar):
  ```
  docker compose stop kafka    # sonra: docker compose start kafka
  docker compose stop s3       # toplu iş yazarken
  ... uretici.py ... --hiz <tepe>      # kartın tepe çarpanına göre
  ... uretici.py ... --gec-orani 0.5
  ```
- [x] Her deneyde: ne görüldü · neye bakınca · gerçek sistemde ne yapılırdı → rapor §11.1–11.5
- (Hedef: Tam puan için birden fazlasını denemek iyi olur)
- **Rapora:** Bölüm 11 (en az 2 sayfa)

### Adım 15 — Mimari son hâl · Z0
- [x] Şemada "?" yok, her bileşenin **ürün adı + sürümü** yazılı → `rapor/sekil/sekil0_omurga.png` (kaynak `omurga.html`)
- [x] Garanti tablosunun her hücresi dolu (Tablo 3.1, 8 ok; ③ sütunu K2–K4 deneylerinden)
- [x] Kitin sadeleştirmeleri ve üretimde ne olması gerektiği açıkça yazılı (Tablo 3.2)
- **Rapora:** Bölüm 3 (son hâl)

### Adım 16 — Rapor · Z12
- [x] Bölüm 6 başlıkları sırayla dolduruldu (§4) — 1–13 + Kaynakça + Ek A–C; §4 H1 eşik tablosu eklendi (Tablo 4.2, H1 ders notu §7 — kullanıcı paylaştı)
- [x] Özet en son: ne kuruldu + en önemli 3 bulgu
- [ ] Yapay zekâ beyanı: hangi araç, hangi adımda, ne kadarı — Tablo 12.1/12.2 yazıldı; **paylar üyelerce düzeltilecek (TODO)**
- [x] Katkı beyanı, 3 üye onayı — Tablo 13.1 dolduruldu, üç üye 08.12.2026'da onayladı
- [x] **Tüm sayılar `kanit/olcumler.csv` ile karşılaştırıldı** — `sayi_denetim.py`; kalan farklar yuvarlama
- [x] ≤25 sayfa (ekler hariç), ≥11 punto, şekil/tablo numaralı ve başlıklı, sayılar birimli, kaynaklar kaynakçada — 23 sayfa (ana metin + kaynakça 20, ekler 3), 11 pt

### Adım 17 — Son kontrol
- [x] Kodu en az yazan üye boş klasörde README'den sıfırdan ayağa kaldırdı
  (`docker compose --profile arama --profile pano --profile servis down -v` — bütün veriyi siler!)
- [ ] Teslim listesi (§5) işaretlendi
- [x] Dosya adları: `BSM461_Proje_<şube>_<grupkodu>.pdf`, `…_sunum.pdf` — `rapor/BSM461_Proje_2A_G231210378(_sunum).pdf`
- [ ] `git tag teslim && git push origin teslim && git rev-parse teslim` → hash rapor kapağına
- [ ] SABIS'e bir üye yükledi (11 Aralık 23.59'dan önce)

### Adım 18 — Sunum
- [x] Sunum PDF (ilk slayt: doldurulmuş omurga şeması) — teslimle birlikte SABIS'e — `rapor/SUNUM.html` → 11 slayt
- [ ] (İsteğe bağlı) akış hattının ekran kaydı — canlı demo aksarsa
- [ ] Her üye bir bölüm anlatıyor; herkes her kararı savunabiliyor (prova)
- [ ] Sunum 10 dakikada bitiyor

---

## 4. Rapor yapısı (bu sırayla)

| # | Bölüm | Bileşen | Uzunluk |
|---|---|---|---|
| 1 | Kapak: grup kodu, şube, üyeler, şablon · senaryo kartı · depo bağlantısı · teslim commit kimliği | — | 1 s |
| 2 | Özet: 2 akış + 2 toplu soru, ne kuruldu, en önemli 3 bulgu | — | ½ s |
| 3 | Mimari: omurga şeması + garanti tablosu | Z0 | 2 s |
| 4 | Ölçek ve eşik kararı | Z1 | 1 s |
| 5 | Depolama: biçim, nesne deposu, tablo biçimi | Z2, Z4, Z7 | 3 s |
| 6 | Bölümleme, çoğaltma, tutarlılık | Z3 | 2 s |
| 7 | Toplu hat | Z5 | 3 s |
| 8 | Akış hattı | Z8 | 3 s |
| 9 | Servis deposu ve arama / pano | Z6, Z9 | 2 s |
| 10 | Veri kalitesi ve bulgular: KVKK, kirli veri, grafikler | Z10 | 2 s |
| 11 | 🔴 Bu sistem nerede kırılır? | Z11 | **≥2 s** |
| 12 | Yapay zekâ kullanım beyanı | Z12 | ½ s |
| 13 | Katkı beyanı | — | ½ s |
| Ek | Ortam kanıtı, veri sözlüğü, uzun kodlar, ek ölçümler | — | sınırsız |

Raporda kod: yalnızca bir kararı açıklayan kısa parçalar.

---

## 5. Teslim ve depo düzeni

| # | Teslim | Nereye | Biçim |
|---|---|---|---|
| 1 | Rapor | SABIS | PDF, ≤25 sayfa (ekler hariç) |
| 2 | Sunum | SABIS | PDF, ilk slayt omurga şeması |
| 3 | Katkı beyanı | Raporun son sayfası | 3 üye adı + onay |
| 4 | Kod | Açık GitHub deposu | README ile sıfırdan çalışır |
| 5 | Kanıtlar | Depoda `kanit/` | ekran görüntüsü, günlük, ölçüm |

```
BSM461_Proje_<şube>_<grupkodu>/
├── README.md              sıfırdan çalıştırma, adım adım komutlar
├── docker-compose.yml     kitten; değişiklikler README'de yazılı
├── is/                    Spark işleri (toplu + akış)
├── analiz/                Python/R analiz betikleri, grafikler
├── uretici/               (yalnızca kitinki değiştirildiyse)
└── kanit/
    ├── ortam.png
    ├── senaryo.txt
    ├── spark-ui-*.png
    ├── explain-*.txt
    ├── olcumler.csv       bütün ölçümler: ne, kaç kez, sonuç
    └── kirilma-deneyi.*
```

Depo teslimden sonra sunumlar bitene kadar açık kalır, silinmez.

---

## 6. Sunum biçimi (12 dk)

| Dakika | İçerik |
|---|---|
| 0–2 | Doldurulmuş omurga şeması |
| 2–5 | En önemli 2 karar + gerekçe + ölçüm |
| 5–7 | Canlı gösterim / ekran kaydı (akış hattı veri işliyor) |
| 7–9 | Nerede kırılır — denenen kırılma ve sonucu |
| 9–10 | Analizden bir bulgu |
| 10–12 | Sorular (kişiye yöneltilebilir) |

İş bölümü önerisi: (1) Z2, Z4, Z5, Z7 · (2) Z3, Z6, Z8, Z9 · (3) Z1, Z10, Z11 derleme · Z0 ve Z11 birlikte.

---

## 7. Teknik referans

- **Kit bileşenleri:** Kafka 4.0 (KRaft) · S3 = SeaweedFS (`localhost:8333`, kovalar `ham`, `islenmis`, `tablolar`) · Spark 3.5 + Delta Lake · Elasticsearch + Kibana (isteğe bağlı) · MongoDB (isteğe bağlı)
- **Profiller:** `--profile servis` (MongoDB) · `--profile arama` (ES) · `--profile pano` (Kibana + ES)
- **Spark UI:** http://localhost:4040
- **Ham veri yolu:** `s3://ham/<şablon>/tarih=…/` · boyut tabloları `s3://ham/boyut/<şablon>/`
- **Veri miktarı önerisi:** toplu ≥ birkaç milyon olay, akış ≥50 olay/s
- **Teslim garantisi:** tam bir kez = checkpoint (offset) + atomik/idempotent yazma + çift gönderimleri ayıklama. Yalnızca checkpoint = en az bir kez.
- **Exchange açıklama kalıbı:** "Exchange (n) X yüzünden var: …; öncesindeki partial aggregate sayesinde ağdan yalnızca ara sonuçlar geçer." · PushedFilters ve ReadSchema = pushdown kanıtı · broadcast join bir Exchange'i kaldırır.
- Başka araçlar (Flink, Iceberg, Cassandra, Grafana…) serbest; koşul: tüm zorunlu bileşenler karşılanır + gerekçe.

---

## 8. Karar Defteri

> Her kararı buraya yaz: ne, neden, hangi ölçüm/hesap, hangi alternatif reddedildi.

| Tarih | Bileşen | Karar | Gerekçe (ölçüm / senaryo kartı) | Reddedilen alternatif |
|---|---|---|---|---|
| 2026-12-07 | Z2 | Parquet + **zstd** | 32,4 MB (14,3×), sorgu 0,31 s — en küçük ve en hızlı | snappy (51,2 MB), gzip (37,0 MB) |
| 2026-12-07 | Z4 | S3/Delta `tarih=` bölümleme | budama + 365 gün saklama + ekleme kolaylığı | urun_id (500 klasör, çarpık) |
| 2026-12-07 | Z3 | Kafka anahtarı `urun_id` kalır (1×); 100×'te `magaza_id+urun_id` | ürün içi sıra; 1×'te sıcak bölüm ~17 olay/s | siparis_id (sıra bozulur) |
| 2026-12-07 | Z3 | Sıcak ürünlere tuzlama | 1,98 → 1,42 | anahtar değişimi |
| 2026-12-07 | Z3 | Olay kaydı C (PC/EC), görünüm A (PA/EL) | kayıp satış geri alınamaz; eski pano düzelir | tümü A |
| 2026-12-07 | Z10 | Kirli kayıt → karantina Delta tablosu; tekrar → `dropDuplicates(siparis_id)` | inceleme/geri yükleme izi kalsın; tekrar ciroyu %0,199 şişiriyor | atmak (iz kaybı), tahminle doldurmak (uydurma veri) |
| 2026-12-07 | Z5 | Ürün/mağaza join'i **broadcast** | SMJ 1,09 s → BHJ 0,52 s (2,08×); çarpık urun_id shuffle'ı yok | sort-merge join, tuzlamalı join |
| 2026-12-07 | Z5 | `shuffle.partitions = 8` (kit ayarı korunur) | 200 → 8: 0,85 → 0,51 s (1,67×, AQE kapalı) | Spark varsayılanı 200 |
| 2026-12-07 | Z5 | Sorgularda `tarih` filtresiyle bölüm budama | 14 → 1 dosya, 0,52 → 0,35 s | tam tarama |
| 2026-12-07 | Z5 | Grafikler yerel Python'da (matplotlib) | spark/araclar imajında matplotlib yok; Dockerfile'a dokunmamak için | araclar imajını yeniden derlemek |
| 2026-12-07 | Z7 | Tüm toplu çıktılar Delta; hatalı yüklemede `RESTORE` ile geri dönüş | Ctrl+C deneyinde Delta sağlam, Parquet veri kaybetti; RESTORE 4,55 s | çıplak Parquet + elle dosya silme |
| 2026-12-07 | Z8 | Watermark **30 dk** + `update` kipi + 30 s tetik | kayıp: w30 0 vs w2 %0,83 (sınır %0,1); uyarı p95 26,5 s (≤57 s üst sınır) | 2 dk watermark (8× sınır), append kipi (uyarı ≥30 dk) |
| 2026-12-07 | Z8 | Konu 3 bölüm, anahtar urun_id | tepe 12 KB/s; 3 paralel okuma; en dolu bölüm 1,24× | 1 bölüm (paralellik yok), siparis_id anahtarı (ürün sırası bozulur) |
| 2026-12-07 | Z8 | A2: 5 dk sabit pencere, 1 saatlik sıralama panoda | 1 saat/5 dk kayan pencere 12× durum | akışta kayan pencere |
| 2026-12-07 | Z8 | Exactly-once: checkpoint + MERGE + txnAppId/txnVersion | D3: Ctrl+C sonrası eksik 0, fazla 0, çift uyarı 0 | düz append (en az bir kez) |
| 2026-12-07 | Z6 | Servis deposu Elasticsearch, gömme model, `_id` = iş anahtarı | p99 ≤ 9,5 ms; Kibana aynı veriyi okur; replay'de çift belge yok | MongoDB (pano için ikinci araç), referans modeli (ES'te join yok) |
| 2026-12-07 | Z9 | Pano Kibana, kodla kurulur, 30 s yenileme | akış tetiğiyle aynı; tekrarlanabilir | elle kurulan pano |
| 2026-12-08 | Z11 | Yük tavanı: kart ölçeğinde değişiklik yok; 10× ölçekte `maxOffsetsPerTrigger` büyütülür (`--max-ofset`) | 80 ve 400 olay/s doğru; 1000'de 597 mesaj/s tavanı (parti süresi yükten bağımsız ≈24 s) | yürütücü eklemek (parti süresi zaten sabit maliyet) |
| 2026-12-08 | Z11 | ES düşmesi: önerilen çözüm gözetmen + ES'i Delta değişiklik akışından ayrı işle beslemek (uygulanmadı, raporda öneri) | K3: akış ES yüzünden 3 dk 17 s durdu, uyarı p95 208 s | akış içinde ES hatasını yutmak (ES ile Delta ayrışır) |
| 2026-12-08 | Z10 | Akışta kirli mesaj yalnızca filtreleniyor; eksik olarak raporda yazıldı (üretimde DLQ konusu) | Kafka saklaması 168 saat → iz 7 gün sonra kaybolur | akış koduna sonradan karantina eklemek (deneyler eski kodla koşmuştu) |
| 2026-12-08 | Grup | Tarık Toplu (G231210010) katıldı; grup kodu G231210378 kalır, kapakta not | Yönerge s.27: kod kuruluşta belirlenir, değişmez | kodu G231210010 yapıp bütün veri ve ölçümleri yeniden almak |
| 2026-12-08 | Z9 | Eksi stok panoda olduğu gibi gösterilir, 0'a kırpılmaz | Üretici stoktan bağımsız satış üretiyor; 15:45'te 7/500 ürün eksi (en düşük −66) | `greatest(stok, 0)` (sayım hatasını gizler) |
| 2026-12-08 | Z11 | ES yazımına üstel bekleyişli yeniden deneme (en çok 180 s; 429/502/503/504 ve bağlantı hatası) | K3: akış 25 s'de çöktü; K3b: çökmedi, ES = Delta 488/488, görünme p95 93,6 s | akışı çökmeye bırakıp gözetmenle yeniden başlatmak (3 dk 17 s kesinti) |
| 2026-12-08 | Z10 | Akış karantinası ayrı akış sorgusu (`karantina`, Delta append), önceki satırdaki "yalnızca filtre" kararının yerini alır | A1/A2 durum şeması ve checkpoint'ler değişmesin; K3b/K2b: 25/25, çift 0 | A1/A2 foreachBatch içinde yazmak (durum şeması değişir) |
| 2026-12-08 | Z11 | Üreticiye `on_delivery` teslim sayacı + `flush(60)` sonunda kalan kontrolü | K2: kesinti uygulamada görünmüyordu; K2b: bekleyen 2.807'ye çıktı, sonra 12.028/12.028 onay | diske yazan yerel tampon (kapsam dışı, raporda öneri) |
| 2026-12-03 | Ortam | s3 healthcheck `localhost`→`127.0.0.1` | IPv6 ::1 çözümü → yanlış "unhealthy"; elle `wget 127.0.0.1:9333` çalıştı | Healthcheck'i kaldırmak (bağımlılık sırası bozulur) |

## 9. Ölçüm Defteri

> Asıl kayıt `kanit/olcumler.csv`'dedir; burada kısa özet tutulur.

| Ölçüm | Değer | Birim | Tekrar | Kaynak / komut |
|---|---|---|---|---|
| Spark paralellik (local[*]) | 16 | çekirdek | 1 | `defaultParallelism` |
| 1000 satır yerel yazma soğuk / sıcak | 8,8 / 1,0–1,1 | s | 1 / 2 | isinma.py — ilk iş JVM ısınması taşıyor |
| 3M satır yerel Parquet yazma | 7,6 | s | 1 | isinma.py |
| 3M satır s3a Parquet yazma | 26,4 | s | 1 | isinma.py (yerelin ~3,5×) |
| 3M satır s3a oku + groupBy | 7,7 | s | 1 | isinma.py |
| Heartbeat NPE (zararsız) | 4/5 | çalıştırma | 5 | soğuk açılışta BlockManager geç hazır → Z11 |
| s3a `_temporary` FileNotFound | 1/3 | çalıştırma | 3 | rename tabanlı commit kırılgan → Z4/Z7 |
| Toplu iş uçtan uca | 46,8 / 46,4 / 52,8 | s | 3 | `is/toplu_is.py` → `kanit/toplu-is.txt` |
| Karantina / tekrar / temiz | 6.029 / 5.928 / 2.988.043 | satır | 1 | `is/toplu_is.py` |
| Tekrar ayıklanmasaydı | +16.018 adet · +20,78 M TL (%0,199) | — | 1 | `is/toplu_is.py` |
| K1 SMJ → broadcast | 1,09 → 0,52 (2,08×) | s | 3 | `is/performans.py` (ilk çalıştırma 2,51×) |
| K2 shuffle 200 → 8 | 0,85 → 0,51 (1,67×) | s | 3 | `is/performans.py` (ilk 1,58×) |
| Delta v0/v1/v2 → RESTORE | 2,79 M / 2,99 M / 3,19 M → 2,99 M (4,55 s) | satır | 1 | `is/delta_deney.py --mod surum` |
| Ctrl+C 18. s: Delta / Parquet | 2.988.043 / 0 dosya + HATA | — | 1 | `kanit/delta-kesinti.txt` |
| Akış D1 kayıp w30 / w2 / dedupsuz | 0 / 139 (%0,83) / +37 | olay | 1 | `kanit/akis-d1*.txt` |
| Akış D2 (%30 geç) kayıp w30 / w2 | 0 / 4.269 (%25,5) | olay | 1 | `kanit/akis-d2*.txt` |
| Uyarı gecikmesi p50/p95/max D1 | 8,3 / 26,5 / 27,0 | s | 35 uyarı | `is/akis_kontrol.py` |
| Yeniden başlatma D3 | 3.686 + 10.747 = 14.433 mesaj; eksik 0, fazla 0 | — | 1 | `kanit/akis-d3-*.txt` |
| Servis p99 S1…S5 | 9,5 / 5,6 / 4,1 / 3,2 / 3,5 | ms | 1000 | `analiz/servis_olcum.py` |
| Z11 K1 yük 80 / 400 / 1000 olay/s: uyarı p95 | 19,7 / 17,2 / 80,1 | s | 1 | `kanit/kirilma-yuk-*.txt` |
| Z11 K1 1000 olay/s: işlenen hız · kuyrukta kalan | 597 mesaj/s · 61.467 | — | 1 | `kanit/kirilma-yuk-1000*.txt` |
| Z11 K2 Kafka 62 s kapalı: kayıp / uyarı p95 | 0 / 29,7 s | — | 1 | `kanit/kirilma-kafka*.txt` |
| Z11 K3 ES 63 s kapalı: akış çöktü; ES=Delta / uyarı p95 | 488/488 / 208,3 s | — | 1 | `kanit/kirilma-es*.txt` |
| Z11 K4 S3 49 s kapalı: toplu iş süresi / sürüm farkı | 119,4 s / 0 satır | — | 1 | `kanit/kirilma-s3*.txt` |
| Z11 K3b ES kapalı (yeniden deneme ile): ES bekleme / görünme p50·p95·max / ES=Delta | 73 s / 25,5·93,6·96,6 s (0/25 > 120 s) / 488/488 | — | 1 | `kanit/kirilma-es-b*.txt` |
| Z11 K2b Kafka 62 s kapalı (teslim sayacı ile): olay / onay / hata / kalan · en çok bekleyen | 12.000 / 12.028 / 0 / 0 · 2.807 | mesaj | 1 | `kanit/kirilma-kafka-b*.txt` |
| Z11 K2b akış: eksik / fazla · stok hatalı · görünme p95 · karantina | 0 / 0 · 0/488 · 32,4 s · 25/25 (çift 0) | — | 1 | `kanit/kirilma-kafka-b-akis-1.txt` |
| Z11 K1b 1000 olay/s, `--max-ofset 100000`: işlenen / uyarı p95 | 240.499/240.499 / 14,4 s | — | 1 | `kanit/kirilma-yuk-1000m100k*.txt` |
| Z4 küçük dosya (akis_ana_uyari): OPTIMIZE önce → sonra | 53 → 1 dosya; okuma 0,26 → 0,18 s | — | 3 | `is/kucuk_dosya.py` → `kanit/kucuk-dosya.txt` |
| Z9 pano akışı (40 olay/s, 600 s): eksi stoklu ürün / stok<20 (15:45) | 7 / 22 (500 üründen) | ürün | 1 | ES `satis-stok` `_count` |
| K3 bölüm budama 14 → 1 gün | 0,52 → 0,35 (1,50×) · 14 → 1 dosya | s | 3 | `is/performans.py` (ilk 1,37×) |

> ⚠️ Ölçüm notu (Z5 performans kararı için): ilk iş JVM ısınması içerir → **süre ölçerken ısınma işini ayır**
> ve en az 3 tekrar al. Heartbeat NPE satırları soğuk açılışta zararsızdır; sonuçlar doğrudur.

## 10. İlerleme Günlüğü

| Tarih | Yapılan | Sıradaki |
|---|---|---|
| 2026-12-03 | Ödev yönergesi analiz edildi, bu plan oluşturuldu | Şablon, grup kodu, şube, ortam bilgisi alınacak; kit kurulacak |
| 2026-12-03 | Grup bilgileri işlendi: satis · G231210378 · 2A · Berke Gürbüz, Emirhan Çoruh | Docker Desktop kurulumu, kit indirme, git deposu |
| 2026-12-03 | Kit (bf6b716) köke kopyalandı, git init, `kanit/` ve `analiz/` açıldı | Kullanıcı: WSL + Docker Desktop kurulumu, GitHub deposu · Sonra: `docker compose up -d` + doğrulama |
| 2026-12-08 | Adım 13–15 + 16–18 (kullanıcı dışarıdayken): Z11 kırılma deneyleri K1 yük 80/400/1000 + K1b `--max-ofset`, K2 Kafka, K3 ES, K4 S3 → rapor §11 · Z4 küçük dosya/OPTIMIZE · §3 omurga şeması + garanti tablosu, §10 kirli veri, kaynakça, Ek C · pano yeniden çekildi (eksi stok açıklandı) · README baştan · rapor PDF 23 s + sunum PDF 11 slayt (`rapor/pdf_yap.py`) | Kullanıcı: §4 H1 eşik satırı, §12 YZ payları, §13 katkı + onay, sıfırdan çalıştırma testi, commit + `git tag teslim` + push → hash kapağa, PDF yeniden üret, SABIS, sunum provası |
| 2026-12-08 | Tarık Toplu gruba eklendi · §4 H1 eşik tablosu · §12 YZ beyanı + Tablo 12.3 · §13 katkı · iyileştirmeler: ES yeniden deneme, akış karantinası, üretici teslim sayacı → K3b ve K2b yeniden denendi, rapor §11 / slayt 7, 9 / SUNUM_NOTLARI güncellendi | Kullanıcı: Tarık'ı GitHub'a ekle, onay sütunu, sıfırdan çalıştırma testi, commit + `teslim` etiketi, yedek ekran kaydı, prova, SABIS yüklemesi |
| 2026-12-07 | Adım 4–7: Z1 hesap, Z0 taslak, biçim/kodek ölçümü (zstd), küçük dosya, sıcak nokta + tuzlama, CAP/PACELC → rapor §3–6 | Adım 8: toplu iş |
| 2026-12-07 | Adım 9 + 12: ES servis deposu (akış + toplu yazım), p99 ölçümü, Kibana panosu kodla → rapor §9 | Adım 14: sistemi kır (≥3, ≥1 denenecek) · Adım 13 bulgular · Adım 15 mimari son hâl |
| 2026-12-07 | Adım 11: akış hattı (A1 stok+uyarı, A2 ciro), konu 3 bölüm, watermark deneyi D1/D2, yeniden başlatma D3 (exactly-once) → rapor §8 | Adım 9: servis deposu (ES) + Adım 12: Kibana panosu |
| 2026-12-07 | Spark UI görüntüleri (3) eklendi → rapor §7 · Adım 10: Delta sürümleri + RESTORE, Ctrl+C deneyi (Delta sağlam, Parquet veri kaybı) → rapor §5.x | Adım 11: akış hattı (A1 stok, A2 pencere, watermark, yeniden başlatma) |
| 2026-12-07 | Adım 8: toplu iş yeniden yazıldı (karantina, dedup, T1/T2, 6 Delta tablo), explain yorumu, performans ×3 (broadcast, shuffle, budama), 3 grafik + bulgular → rapor §7 | Kullanıcı: Spark UI görüntüsü · Adım 10: Delta zaman yolculuğu + Ctrl+C |
| 2026-12-07 | ortam.png eklendi, Emirhan depoda · Adım 3 bitti: örnek akış, 3M toplu veri, veri profili (sözlük + 4 kusur), 4 soru taslağı, KVKK → `rapor/RAPOR_TASLAK.md` | Kullanıcı soruları onaylasın · Adım 4–7 |
| 2026-12-03 | Docker kuruldu, remote eklendi (BerkeGurbuz/BSM461_Proje_2A_G231210378), s3 healthcheck düzeltildi, doğrulama ✅, senaryo kartı alındı | Adım 3: üreticiyi kısa çalıştır, veri sözlüğü, 4 kusur, 4 soru, KVKK · kullanıcı: ortam.png |

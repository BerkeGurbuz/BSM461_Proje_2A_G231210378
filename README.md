# BSM 461 Dönem Projesi — Gerçek zamanlı satış ve stok takibi

**Grup G231210378 · Şube 2A · Şablon 2 (`satis`)** — Berke Gürbüz, Emirhan Çoruh, Tarık Toplu
Sakarya Üniversitesi, BSM 461 Büyük Veriye Giriş, 2026-2027 Güz

Bir mağaza zincirinin satış, iade ve stok girişi olaylarını uçtan uca işleyen bir büyük veri hattı:

```
uretici.py ─▶ Kafka 4.0 (satislar, 3 bölüm) ─▶ Spark 3.5 Structured Streaming ─▶ Delta (S3) + Elasticsearch 8.15 ─▶ Kibana panosu
     └──────▶ S3 / SeaweedFS (ham JSON, 14 gün) ─▶ Spark 3.5 toplu iş ─▶ Delta Lake 3.2 (zstd, tarih bölümlü) ─▶ ES ─┘
```

| Soru | Tür | Nerede |
|---|---|---|
| A1 — Hangi ürünün anlık stoğu 20'nin altına düştü? (≤120 s) | akış | `is/akis_satis.py` |
| A2 — Son 1 saatte mağaza başına ciro sıralaması | akış | `is/akis_satis.py` + pano |
| T1 — Ürün/kategori bazında satış, iade oranı, brüt kâr | toplu | `is/toplu_is.py` |
| T2 — Gün × saat deseni, mağaza başına m² cirosu | toplu | `is/toplu_is.py` |

Rapor: `rapor/BSM461_Proje_2A_G231210378.pdf` · Sunum: `rapor/BSM461_Proje_2A_G231210378_sunum.pdf` ·
Bütün ölçümler: `kanit/olcumler.csv`.

---

## 1. Gereksinimler

Docker Desktop (Windows'ta WSL 2 arka ucu) · 16 GB RAM önerilir (Elasticsearch + Kibana + Spark aynı anda) ·
20 GB boş disk · ilk kurulumda internet (imajlar ~3 GB, Spark kütüphaneleri ~300 MB).
Grafikler için yerel Python 3 + `pip install matplotlib pandas` (Spark imajında matplotlib yok).
Ayrıntılar ve sık sorunlar: kitin özgün README'si → [`rapor/kit/KIT_README.md`](rapor/kit/KIT_README.md).

**Windows / Git Bash:** komutlardan önce `export MSYS_NO_PATHCONV=1` çalıştırın; yoksa Git Bash `/opt/...` gibi
yolları Windows yoluna çevirir ve `docker compose exec` komutları bozulur. PowerShell'de gerek yoktur.

## 2. Kitte yaptığımız değişiklikler

| Dosya | Değişiklik | Neden |
|---|---|---|
| `docker-compose.yml` | `s3` healthcheck'inde `localhost` → `127.0.0.1` | Kapsayıcıda `localhost` IPv6 `::1`'e çözülüyor, SeaweedFS yalnızca IPv4 dinliyor → s3 hep "unhealthy" kalıyor, bağımlı servisler başlamıyordu |
| `dogrula.sh` | başa `export MSYS_NO_PATHCONV=1` | Git Bash'te kapsayıcı adı filtresi Windows yoluna çevrilip "kafka çalışmıyor" hatası veriyordu |
| `.gitignore` | ödev PDF'i, `veri/`, `*.parquet`, `*.jsonl`, rapor ara çıktıları | büyük/üretilmiş dosyalar depoya girmesin |
| `araclar/uretici.py` | akış kipinde `produce(..., on_delivery=…)` teslim geri çağrısı; onaylanan / hatalı / kuyrukta kalan mesaj sayısı yazılır; son `flush` 10 → 60 s (`[BSM461 G231210378]` yorumlu blok) | Z11 K5: kodda teslim kontrolü yoktu, Kafka uzun süre yoksa kayıp sessiz kalırdı. Üretilen veri (olaylar, tohum, kusurlar) **değişmedi** |

Kitin geri kalanı (Dockerfile, `spark-defaults.conf`, üreticinin veri üreten kısmı) değiştirilmedi.

## 3. Sıfırdan çalıştırma

Proje kökünde, sırayla. Süreler bu bilgisayarda (16 çekirdek, 16 GB) ölçüldü.

```bash
# 3.1 Ortam (ilk seferde 5–15 dk)
docker compose --profile pano up -d          # çekirdek (kafka, s3, spark, araclar) + Elasticsearch + Kibana
docker compose ps                            # kafka, s3, elasticsearch "healthy" olmalı
bash dogrula.sh --tam | tee kanit/ortam-dogrula.txt     # ortam doğrulama

# 3.2 Veri: 14 günlük 3 milyon olay (≈46 s) + senaryo kartı
docker compose exec araclar python araclar/uretici.py --grup G231210378 --sablon satis --toplu 3000000 --gun 14
#   Not: tarih aralığı üreticinin çalıştığı günden geriye 14 gündür. Rapordaki veri 7 Aralık 2026'da üretildi
#   (2026-11-23…12-06). Başka bir gün üretilirse tarihler kayar; olaylar ve toplamlar aynı kalır, gün bazlı sayılar
#   biraz değişebilir. Betiklerde sabit tarih yok: son gün veriden bulunur.
docker compose exec -T araclar python araclar/senaryo.py --grup G231210378 --sablon satis > kanit/senaryo.txt

# 3.3 Veriyi tanı (veri sözlüğü, dört kusur, çarpıklık) → kanit/veri-profili.txt
docker compose exec -T araclar python analiz/veri_profili.py > kanit/veri-profili.txt

# 3.4 Biçim/kodek ve küçük dosya ölçümü (Z2, Z4), sıcak nokta ve tuzlama (Z3)
docker compose exec -T spark spark-submit is/bicim_olcum.py 2>&1 | tee kanit/bicim-olcum.txt
docker compose exec -T spark spark-submit is/sicak_nokta.py 2>&1 | tee kanit/sicak-nokta.txt

# 3.5 Toplu hat (Z5, Z10): temizleme → Delta → T1/T2 (≈50 s) + explain + performans kararları
docker compose exec -T spark spark-submit is/toplu_is.py 2>&1 | tee kanit/toplu-is.txt
docker compose exec -T spark spark-submit is/performans.py 2>&1 | tee kanit/performans.txt
python analiz/grafikler.py                   # yerel Python → rapor/sekil/*.png
#   Spark UI için: docker compose exec spark spark-submit is/toplu_is.py --ui-bekle 600  → http://localhost:4040

# 3.6 Tablo biçimi (Z7): sürümler + RESTORE, Ctrl+C atomik yazma deneyi
docker compose exec -T spark spark-submit is/delta_deney.py --mod surum 2>&1 | tee kanit/delta-surum.txt
docker compose exec -T spark spark-submit is/delta_deney.py --mod hazirla
docker compose exec spark spark-submit is/delta_deney.py --mod yaz --bicim delta      # "YAZMA BASLADI"dan ~18 s sonra Ctrl+C
docker compose exec spark spark-submit is/delta_deney.py --mod yaz --bicim parquet    # aynısı
docker compose exec -T spark spark-submit is/delta_deney.py --mod kontrol

# 3.7 Servis deposu (Z6): ES indeksleri + toplu sonuçlar
docker compose exec -T spark spark-submit is/es_yukle.py --sifirla

# 3.8 Akış hattı (Z8) — üç terminal
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 3
docker compose exec spark spark-submit is/akis_satis.py --ad ana --es           # 1. terminal: akış (Ctrl+C ile durur)
docker compose exec araclar python araclar/uretici.py --grup G231210378 --sablon satis --hiz 40   # 2. terminal
docker compose exec -T araclar python analiz/pano_kur.py                         # 3. terminal: Kibana panosu
#   Pano: http://localhost:5601/app/dashboards#/view/satis-pano
docker compose exec -T spark spark-submit is/akis_kontrol.py --ad ana --es       # akış bitince: Kafka "gerçeği" ile karşılaştır
docker compose exec -T araclar python analiz/servis_olcum.py --tekrar 1000 | tee kanit/servis-olcum.txt   # servis p50/p95/p99
docker compose exec -T spark spark-submit is/kucuk_dosya.py --ad ana | tee kanit/kucuk-dosya.txt   # Z4: akış tablolarında küçük dosya + OPTIMIZE (rapor Tablo 5.2)

# 3.9 Akış deneyleri (Z8): watermark (D1 kart oranı, D2 %30 geç) ve yeniden başlatma (D3) — ayrıntı rapor §8
docker compose exec spark spark-submit is/akis_satis.py --ad d1 --konu satislar_d1 --deney --sure 560
docker compose exec araclar python araclar/uretici.py --grup G231210378 --sablon satis --hiz 40 --sure 420 --konu satislar_d1
docker compose exec -T spark spark-submit is/akis_kontrol.py --ad d1 --konu satislar_d1
docker compose exec spark spark-submit is/akis_satis.py --ad d2 --konu satislar_d2 --deney --sure 560     # D2: %30 geç
docker compose exec araclar python araclar/uretici.py --grup G231210378 --sablon satis --hiz 40 --sure 420 --konu satislar_d2 --gec-orani 0.3
docker compose exec -T spark spark-submit is/akis_kontrol.py --ad d2 --konu satislar_d2
bash is/akis_yeniden_baslat.sh                                                   # D3 (≈9 dk)

# 3.10 Sistemi kır (Z11) — rapor §11
bash is/kirilma_deneyi.sh yuk 80          # ayrıca 400, 1000 (her biri ≈ 6 dk)
bash is/kirilma_deneyi.sh yuk 1000 m100k --max-ofset 100000   # K1 çözüm denemesi: parti başına 100.000 mesaj
bash is/kirilma_deneyi.sh kafka           # K2: Kafka ≈ 60 s kapalı (ölçülen 62 s; ≈ 10 dk)
bash is/kirilma_deneyi.sh kafka b         # K2b: teslim sayacıyla aynı deney → kanit/kirilma-kafka-b*.txt
bash is/kirilma_deneyi.sh es              # K3: ES ≈ 60 s kapalı (ölçülen 63 s; ≈ 9 dk)
bash is/kirilma_deneyi.sh es b            # K3b: ES'e yeniden denemeyle aynı deney → kanit/kirilma-es-b*.txt
bash is/kirilma_deneyi.sh s3              # K4: toplu iş yazarken S3 ≈ 45 s kapalı (ölçülen 49 s; ≈ 2 dk)
#   Deney → kanıt dosyası → rapor bölümü eşlemesi: kanit/kirilma-deneyi.md
docker compose exec -T spark spark-submit is/toplu_is.py --explain /tmp/explain-s3b.txt > kanit/kirilma-s3-yeniden.txt
docker compose exec -T spark spark-submit is/kirilma_s3_surum.py | tee kanit/kirilma-s3-surum.txt   # kesintili sürüm = normal sürüm mü?

# 3.11 Rapor ve sunum PDF'i (yerel Python + Chrome; pip install markdown pymupdf)
python rapor/derle.py                        # RAPOR_TASLAK.md → RAPOR.md; `teslim` etiketi varsa commit kimliğini kapağa yazar
python rapor/pdf_yap.py rapor/RAPOR.md rapor/BSM461_Proje_2A_G231210378.pdf   # kapak + içindekiler; ana metin ≤ 25 sayfa kontrolü
python rapor/pdf_yap.py rapor/SUNUM.html rapor/BSM461_Proje_2A_G231210378_sunum.pdf
```

**Durdurmak:** `docker compose --profile pano stop` · **Her şeyi silmek (geri alınamaz):**
`docker compose --profile arama --profile pano --profile servis down -v`

## 4. Dosyalar

| Yol | Ne yapar |
|---|---|
| `is/toplu_is.py` | Toplu hat: ham JSON → karantina + tekrar ayıklama → `satis_olaylar` (Delta, zstd, tarih) → T1/T2 tabloları, explain |
| `is/performans.py` | Üç performans kararının önce/sonra ölçümü (broadcast join, shuffle bölüm sayısı, bölüm budama) |
| `is/bicim_olcum.py`, `is/sicak_nokta.py` | Z2/Z4 biçim-kodek-küçük dosya ölçümü; Z3 anahtar dağılımı ve tuzlama |
| `is/delta_deney.py` | Z7: Delta sürümleri, zaman yolculuğu, RESTORE; Ctrl+C ile atomik yazma deneyi (Delta vs Parquet) |
| `is/akis_satis.py` | Akış hattı: A1 stok + uyarı, A2 5 dk pencereli ciro; watermark 30 dk; Delta MERGE; `--es` ile ES'e de yazar |
| `is/akis_kontrol.py` | Kafka konusunu toplu okuyup akış çıktılarını doğrular (kayıp, çift sayım, stok, uyarı gecikmesi, ES=Delta) |
| `is/akis_yeniden_baslat.sh`, `is/kirilma_deneyi.sh`, `is/kirilma_s3_surum.py` | D3 yeniden başlatma deneyi; Z11 kırılma deneyleri; S3 kesintisinde yazılan Delta sürümünün doğrulaması |
| `is/servis_es.py`, `is/es_yukle.py` | ES indeks şemaları + bulk yazma; toplu sonuçları ES'e yükleme |
| `analiz/veri_profili.py` | DuckDB ile ham veri profili (veri sözlüğü, kusurlar, çarpıklık) |
| `analiz/grafikler.py` | Rapor şekilleri (matplotlib) |
| `analiz/servis_olcum.py`, `analiz/pano_kur.py` | Servis sorgusu gecikme ölçümü; Kibana panosunu API ile kurma |
| `is/akis_iskelet.py` | Kitin akış iskeleti (değiştirilmedi; `akis_satis.py` bundan türetildi) |
| `rapor/` | `RAPOR_TASLAK.md` (rapor kaynağı; düzeltmeler buraya) → `derle.py` → `RAPOR.md`, `SUNUM.html`, `sekil/` (şekiller, `omurga.html` şema kaynağı), `pdf_yap.py` (PDF üretimi: kapak, içindekiler, sayfa düzeni), `font/` (kod yazı tipi Anonymous Pro, SIL OFL; metin Calibri/Cambria, Linux’ta ölçüleri aynı Carlito/Caladea), `SUNUM_NOTLARI.md` (slayt notları + soru-cevap) |
| `kanit/` | Ekran görüntüleri, çıktı günlükleri, `olcumler.csv` (her ölçüm: ne, kaç tekrar, nasıl) |
| `PROJE_PLANI.md` | Çalışma planı, karar defteri, ölçüm defteri, ilerleme günlüğü |

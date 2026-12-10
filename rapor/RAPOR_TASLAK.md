# BSM 461 Dönem Projesi — Rapor Taslağı (G231210378 · satis)

> Bu dosya raporun ham taslağıdır; bölümler adım adım dolar, sonunda PDF'e çevrilir.
> Her sayı `kanit/olcumler.csv` içinde karşılığı olan bir ölçümdür. Kaynak dosya/komut parantez içinde.

---

## 1. Kapak (taslak)

| | |
|---|---|
| Kurum | Sakarya Üniversitesi · Bilgisayar Mühendisliği |
| Ders | BSM 461 Büyük Veriye Giriş — Dönem Projesi (2026-2027 Güz) |
| Ders sorumlusu | Dr. Öğr. Üyesi Sümeyye Kaynak |
| Başlık | Mağaza Zincirinde Gerçek Zamanlı Satış ve Stok Takibi |
| Alt başlık | Kafka, Spark, Delta Lake ve Elasticsearch ile iki yollu büyük veri hattı |
| Grup kodu | G231210378 |
| Şube | 2A |
| Üyeler | Berke Gürbüz (G231210390) · Emirhan Çoruh (G231210378) · Tarık Toplu (G231210010) |
| Şablon | Şablon 2 — Gerçek zamanlı satış ve stok takibi (`satis`) |
| Depo | https://github.com/BerkeGurbuz/BSM461_Proje_2A_G231210378 |
| Teslim commit'i | _(teslim etiketi oluşturulunca yazılacak)_ |
| Teslim tarihi | 11 Aralık 2026 |

**Grup kodu notu.** Grup iki kişiyle (Berke Gürbüz, Emirhan Çoruh) kuruldu ve bildirildi; grup kodu o zaman iki
üyenin en küçük numarası olarak belirlendi (G231210378). Tarık Toplu (G231210010) gruba sonradan katıldı. Yönergenin "üye değişti" sorusuna verdiği cevaba göre [1] grup kodu kuruluşta belirlenir ve değişmez.
Bu yüzden bütün veri, üretici komutları ve ölçümler G231210378 koduyla. Durum ders sorumlusuna 7 Aralık 2026'da e-postayla bildirildi.

**Tablo 1.1 — senaryo kartı** (`kanit/senaryo.txt`)

| Koşul | Değer |
|---|---|
| Sistem | bir mağaza zinciri |
| Ortalama hız | saniyede 40 satış/iade/stok olayı |
| Tepe yük | en yoğun saatte ortalamanın 2 katı |
| Uyarı süresi | akış sorusunun cevabı en geç 120 saniyede çıkmalı |
| Geç veri | olayların %1'i en fazla 30 dakika geç gelir |
| Kayıp sınırı | sayıma girmeyen (geç kalıp atılan): olayların en fazla %0,1'i |
| Saklama | ham veri 365 gün saklanır |
| Servis sorgusu | p99 en fazla 2000 ms |

---

## 2. Özet

**Ne kurduk?** Bir mağaza zincirinin satış, iade ve stok girişi olaylarını iki yoldan işleyen bir hat (Şekil 3.1):
olaylar Kafka'ya gelir, Spark Structured Streaming ürün stoğunu ve 5 dakikalık mağaza cirosunu 30 s'de bir günceller,
sonuçları Delta Lake tablolarına (doğruluk kaynağı) ve Elasticsearch'e yazar, Kibana panosu gösterir. Ham olaylar
S3'te gün bölümlü durur; Spark toplu işi 3 M olayı 46–53 s'de temizler, Delta'ya yazar ve ürün/kategori ile gün×saat/
mağaza analizlerini üretir. Bütün sayılar bu bilgisayarda ölçüldü ve `kanit/olcumler.csv`'de yöntemiyle kayıtlı.

**En önemli üç bulgu:**

1. **Kartın çelişkisi ölçülerek çözüldü.** Geç olaylar 30 dk'ya kadar geliyor, uyarı ise 120 s içinde çıkmalı.
   30 dk watermark + `update` kipiyle kayıp **0** (2 dk watermark: %0,83, sınırın 8 katı) ve uyarı gecikmesi p95
   **26,5 s**. Ödün sonucun kesinliğinden ve bellekten verildi (§8).
2. **Tablo biçimi ve tam bir kez teslim deneyle gösterildi.** Yazmanın ortasında Ctrl+C: çıplak Parquet tablo
   **bütün veriyi kaybetti**, Delta tablo bozulmadı. Akış durdurulup aynı checkpoint ile başlatıldığında 14.433
   mesajın her biri tam bir kez işlendi: eksik 0, fazla 0, çift uyarı 0 (§5.1, §8).
3. **Sistem nerede kırılır?** Kartın tepe yükü (80 olay/s) ve 10 katı ortalama (400 olay/s) sorunsuz; 1000 olay/s'de
   akış saniyede ≈ 600 mesajda tıkandı, kuyruk büyüdü ve uyarı gecikmesi p95 80 s'ye çıktı. Tavanı işlem gücü değil,
   parti başına mesaj sınırı koyuyordu: sınır 100.000'e çıkınca aynı yük eksiksiz işlendi (p95 14,4 s). ES'in
   düşmesi ilk sürümde bütün akışı durdurdu ve uyarı sınırını çiğnetti (p95 208 s); ES'e yeniden deneme ekleyince
   aynı kesintide akış ayakta kaldı, uyarılar p95 93,6 s'de göründü (§11).

**İş bulgusu:** ciro cuma 19:00'da pazartesi 09:00'un ≈ 8 katı; tekrar eden olaylar ayıklanmasaydı ciro 20,78 M TL
fazla görünecekti (§10).

### Sorularımız

Sorular, verimizde bulduğumuz desenlere (çok çarpık ürün dağılımı, cuma/cumartesi ve akşam tepesi, iade olayları)
ve senaryo kartına (120 s uyarı, %1 geç veri) göre seçildi. Aynı türden iki soru birbirini tekrar etmez:
her türde biri **eşik/uyarı**, öteki **sıralama/desen** sorusudur.

**Tablo 2.1 — dört soru**

| # | Tür | Soru | Neden bu soru? |
|---|---|---|---|
| A1 | Akış · eşik | **Hangi ürünün anlık stoku kritik eşiğin altına düştü?** (stok = başlangıç stoğu + stok girişi − satış + iade; uyarı en geç 120 s içinde) | Şablonun asıl işi; tekrar eden olay stoğu yanlış düşürür → idempotentlik burada gerçek sorun. Çok satan ürünler (ürün 1 olayların %21'i) en hızlı tükenecek olanlardır |
| A2 | Akış · sıralama | **Son 1 saatte mağaza başına ciro ve en çok ciro yapan mağazalar** (pencereli, birkaç dakikada bir güncellenen sıralama) | Geç olaylar (%1, ≤30 dk) pencere sonucunu değiştirir → watermark kararının ölçüleceği soru |
| T1 | Toplu · sıralama | **En çok satan / en çok iade edilen ürünler ve kategori bazında iade oranı ile brüt kâr** (`urunler.csv` join: kategori, marka, birim_maliyet) | Boyut tablosuyla join zorunlu; çarpık `urun_id` join/groupBy'da sıcak nokta yaratır (Z3/Z5) |
| T2 | Toplu · desen | **Satışların gün × saat deseni ve şehir/mağaza bazında metrekare başına ciro** (`magazalar.csv` join: şehir, metrekare) | Veride cuma/cumartesi ve 19:00 tepesi var; mağaza verimliliği yalnızca boyut tablosuyla ölçülebilir |

**A1 kritik eşik değeri:** 20 adet — verideki en küçük stok girişi partisi (`stok_girisi` olaylarında `adet` en az 20,
en çok 200; `kanit/veri-profili.txt` §3). Stok bir partinin altına inince yeniden sipariş zamanıdır. Akışta eşik
`--esik` seçeneğiyle değiştirilebilir. Ürün bazlı tüketim hızına göre eşik seçmeyi denemedik: sentetik veride stok
girişleri tüketimi karşılamadığı için (§8 notu) bu ölçüm anlamlı olmazdı.

---

## 3. Mimari — Z0

![Şekil 3.1](sekil/sekil0_omurga.png){: style="max-height:92mm"}
**Şekil 3.1.** Omurga şeması. Her kutuda ürün adı ve sürümü; daire içindeki numaralar Tablo 3.1'in satırları.
Sürümler çalışan kapsayıcılardan okundu (`docker-compose.yml` imajları, `spark-defaults.conf`, `confluent_kafka.version()`).

**Neden iki yol?** Akış yolu A1/A2'yi saniyeler içinde cevaplar (kart: uyarı ≤ 120 s). Toplu yol T1/T2'yi bütün
geçmiş üzerinden, günde bir kez hesaplar. İki yol da sonucunu aynı Delta tablolarına (doğruluk kaynağı) ve aynı
servis deposuna yazar. Pano ikisini birlikte gösterir.

**Tablo 3.1 — garanti tablosu** (her ok için; "kitte" = bu bilgisayar, "üretimde" = Tablo 3.2)

| # | Ok | ① Kaç kopya? | ② Sıra garantisi? | ③ Ağ bölünürse / hedef düşerse ne olur? |
|---|---|---|---|---|
| 1 | Kaynak → Kafka | Üretici belleğinde 1; aracıda kitte 1 (RF=1), üretimde 3 (`min.insync.replicas=2`) | Yalnızca bölüm içinde (aynı `urun_id`). İdempotent üretici yeniden denemede sırayı bozmaz, kopya yazmaz | **Denendi (K2):** üretici mesajları bellekte bekletir, aracı dönünce gönderir; 62 s'lik kesintide kayıp 0. Bekleme üreticinin zaman aşımını geçerse mesaj düşer (K5); artık `on_delivery` sayacı bunu gösterir (K2b: 12.028 / 12.028 onay). Kitte C seçimi: aracıya ulaşmayan yazma onaylanmaz |
| 2 | Kafka → Akış | Ofset ve durum S3 checkpoint'inde, kitte 1 kopya | Bölüm içinde ofset sırası. Olay zamanına göre sıra yok (%1 geç) → 30 dk watermark | **Denendi (K2):** akış durmaz, parti bekler (98,5 s), aracı dönünce checkpoint'teki ofsetten devam eder; eksik 0, fazla 0 |
| 3 | Akış → Delta (`akis_*`) | Kitte 1 (tek S3 düğümü) | Sıra gerekmiyor: `MERGE` mutlak değer yazar, uyarı append'i `txnVersion` ile tekil → tam bir kez (D3) | Yazma başarısız olursa parti tamamlanmaz; yeniden başlatmada aynı parti aynı ofsetlerle tekrar yazılır, çift kayıt olmaz (D3) |
| 4 | Akış → ES | 1 birincil parça, 0 kopya | Yok; `_id` = iş anahtarı, son yazan kazanır. Aynı parti tekrar yazılırsa aynı belge, aynı değer | **Denendi (K3):** ilk sürümde akış 25 s'de çöktü; yeniden başlatınca aynı parti aynı `_id`'lerle yazıldı, ES = Delta (488/488). **K3b:** 180 s'ye kadar yeniden deneme ile akış çökmedi, uyarı görünme p95 93,6 s. Ödün: ES beklenirken Delta güncellemesi de bekler |
| 5 | Kaynak → Ham S3 | Kitte 1 (tek SeaweedFS düğümü, kopya yok) | Yok (dosya başına, gün bölümü) | Denenmedi. Kitte toplu veri üreticiden doğrudan yazılıyor; S3 yoksa üretim hata verir. Üretimde Kafka → S3 bağlayıcısı Kafka'daki 7 günlük tampondan yetişir |
| 6 | Ham → Toplu → Delta | Kitte 1 | Gerekmiyor: olaylar `olay_zamani` ile gruplanır, yazma `overwrite` ve atomik (Delta commit) | **Denendi (K4):** 49 s'lik kesintide iş bekledi, 119,4 s'de doğru bitti (sürüm farkı 0). Uzun kesintide commit oluşmaz, önceki sürüm geçerli kalır (§5.1) |
| 7 | Delta → ES (toplu yükleme) | 1 parça, 0 kopya | Yok; `_id` iş anahtarı → yeniden yükleme idempotent | ES yoksa `_bulk` hata verir, iş durur; yeniden çalıştırma aynı belgeleri üzerine yazar |
| 8 | ES → Kibana | Kibana kendi durumunu ES'te tutar | Pano 30 s'de bir sorgular; sıra yok | ES yoksa paneller hata gösterir, veri kaybı yok (§11 K3) |

**Tablo 3.2 — kitin [2] tek bilgisayar sadeleştirmeleri ve üretimde ne olmalı**

| Bileşen | Kitte | Üretimde | Neden |
|---|---|---|---|
| Kafka | 1 aracı, RF=1, KRaft denetleyicisi aynı düğümde | 3 aracı (ayrı denetleyici çekirdeği), RF=3, `min.insync.replicas=2`, raf/AZ dağılımı | Bir düğüm ölünce yazma sürer, onaylanmış mesaj kaybolmaz (§6) |
| S3 / SeaweedFS | 1 düğüm, kopya yok | Bulut S3 ya da 3 kopya / silme kodlaması | Ham veri tek doğruluk kaynağı; disk ölümü veri kaybı demek |
| Spark | `local[16]`, sürücü 1 GB, tek süreç | Küme (YARN/Kubernetes), ayrı sürücü ve yürütücüler; akış işi ayrı, toplu iş ayrı kaynak havuzunda | Yürütücü ölümünde görev yeniden çalışır; toplu iş akışın kaynağını yemez (§11 K1) |
| Checkpoint | Aynı S3, tek kopya | Çok kopyalı S3, RocksDB durum deposu | Durum 30 dk'lık olayı tutar (§8), JVM belleğine sığmayabilir |
| Elasticsearch | 1 düğüm, 0 kopya | 3 düğüm, 1 kopya; aylık indeks, 12 ay saklama | Sorgu yolu tek düğüme bağlı kalmasın |
| Güvenlik | Kapalı (şifre, TLS yok) | TLS + kimlik doğrulama (Kafka SASL, ES/Kibana kullanıcıları, S3 erişim anahtarları kasada) | KVKK ve iç tehdit (§10) |
| İzleme | Yok (günlükler elle okunuyor) | Kafka tüketici gecikmesi (lag), parti süresi, ES sağlığı için alarm | §11'deki her belirti bir alarm olmalı |
| Ham veri girişi | Üretici toplu veriyi doğrudan S3'e yazar | Kafka → S3 arşiv bağlayıcısı (ör. Kafka Connect) | Tek giriş noktası; toplu ve akış aynı olayları görür |

---

## 4. Ölçek ve eşik kararı — Z1 (Adım 4)

**Girdiler:** hız ve saklama senaryo kartından; olay boyutu **ölçüldü**: ortalama 153,3 bayt JSON + 1 bayt satır sonu
= **154,3 bayt/olay** (`veri_profili.py`, 3 M olay; Spark'ın okuduğu toplam 462,8 MB ÷ 3 M = 154,3 bayt ile tutarlı).
Sıkıştırma oranı §5'te **ölçüldü**: Parquet+zstd JSON'un 1/14,3'ü.

**Tablo 4.1 — hacim: 1×, 10×, 100×**

| | 1× (kart) | 10× | 100× |
|---|---|---|---|
| Ortalama hız | 40 olay/s | 400 olay/s | 4.000 olay/s |
| Tepe (2×) | 80 olay/s | 800 olay/s | 8.000 olay/s |
| Tepe giriş bant genişliği | 12,3 KB/s (0,10 Mbit/s) | 123,4 KB/s (0,99 Mbit/s) | 1.234 KB/s (9,9 Mbit/s) |
| Günde olay | 3,456 M | 34,56 M | 345,6 M |
| Günde ham JSON | 0,533 GB | 5,33 GB | 53,3 GB |
| **365 gün ham JSON** | **194,6 GB** | **1,95 TB** | **19,5 TB** |
| 365 gün Parquet zstd (÷14,3) | 13,6 GB | 136 GB | 1,36 TB |

Hesap: `olay/s × 154,3 bayt × 86.400 s × 365 gün` (ör. 40 × 154,3 × 86.400 × 365 = 194,6 × 10⁹ bayt).

**Ortalamaya mı tepeye mi?** İki ayrı karar:

- **Akış yolu (Kafka + akış işi) tepeye göre** planlanır: kartın uyarı sınırı 120 s. Tepe saat (cuma/cumartesi 18–20,
  `veri-profili.txt` §7) bir saat sürer; ortalamaya göre boyutlanmış bir hat o saat boyunca geri kalır ve uyarı
  sınırını kaçırır. Tamponlayıp sonra yetişmek burada kabul edilemez.
- **Depolama ortalamaya göre** planlanır: diskteki hacim birikimlidir, tepe yalnızca günlük toplamı değiştirir.

**Tek makine mi, dağıtık mı?** 1× ölçekte veri tek makineye rahatça sığar: yıllık ham JSON 194,6 GB (tek bir diskin
küçük bir kısmı), Parquet'le 13,6 GB; tepe giriş 0,10 Mbit/s. İşlem hızı da sorun değil: bu bilgisayarda Spark 3 M
olayı (≈ 0,9 günlük veri) JSON'dan 1,96 s'de, Parquet'ten 0,31 s'de sorguladı (`bicim-olcum.txt`).
Ders notunun tanımına göre bir veri problemi ancak "mevcut donanımınızda makul bir sürede tek makineyle
çözülemiyorsa" büyüktür (H1 §2.3 [7]). Tablo 4.1'deki hacimleri H1'in eşik tablosuna (H1 §7) koyunca yerimiz şöyle çıkıyor:

**Tablo 4.2 — H1 eşik tablosunda yerimiz** (hacimler Tablo 4.1'den; "durum" ve "doğru araç" sütunları ders notundan)

| Ölçek | 365 gün ham JSON → H1 satırı | 365 gün Parquet → H1 satırı | H1'e göre doğru araç (ham JSON satırı) |
|---|---|---|---|
| **1× (kart)** | 194,6 GB → **100–500 GB**: "Belleğe sığmaz, diske sığar" | 13,6 GB → 10–100 GB | DuckDB, Polars — **hâlâ tek makine** |
| 10× | 1,95 TB → **500 GB – birkaç TB**: "Tek sunucuda mümkün, ama zorlanır" | 136 GB → 100–500 GB | Güçlü tek sunucu **veya** küçük küme — "ölçün, karar verin" |
| 100× | 19,5 TB → **> birkaç TB**: "Tek makine gerçekten yetmiyor" | 1,36 TB → 500 GB – birkaç TB | Dağıtık sistem (Spark, dağıtık depolama) |

Kart ölçeğinde H1'in karar ağacı da aynı sonuca varıyor: 10–500 GB → "Diske sığar? Evet" → "hâlâ tek makine". Ham
veri 365 gün saklandığı için hacim 194,6 GB civarında sabitleniyor, yani "sürekli büyüyor" dalına girmiyoruz.
Parquet'e geçince bir basamak daha aşağı iniyoruz (H1 §3: dosya biçimi hattan geçmesi gereken baytı küçültür). Sınır
10× ölçekte geçiliyor: H1 burada "ölçün, karar verin" diyor. 100× ölçekte ise dağıtık sistem kaçınılmaz.
Yani dağıtık mimari bu ölçekte **hacim** için değil, **dayanıklılık** için gerekir: tek Kafka düğümü ya da tek disk
ölürse veri gider (Z3, Z11). Akış yolunun Kafka'ya ihtiyacı da hacimden değil, tamponlama ve yeniden oynatma
garantisinden geliyor (H1 §12, ② ve ③ kutuları).

**Gerçek ölçekte ilk ne tıkanır?**

- 10×: yıllık 1,95 TB ham JSON hâlâ tek sunucuya sığar; ama 365 günlük ham JSON'u Spark ile **yeniden taramak**
  pahalılaşır → toplu işler yalnızca Parquet/Delta ve `tarih` bölüm budaması ile çalışmalı.
- 100×: yıllık 19,5 TB ham JSON tek makinenin diskini aşar → S3 gibi dağıtık nesne deposu ve çok düğümlü Spark
  kümesi gerekir. Kafka'da sıcak bölüm sorunu büyür: anahtar `urun_id` iken ürün 1 trafiğin %21'ini tek bölüme
  yollar (tepe 8.000 olay/s'nin ≈1.700'ü tek bölüme) → bileşik anahtar ya da tuzlama (Z3).

---

## 5. Depolama: biçim, nesne deposu, tablo biçimi — Z2, Z4, Z7 (Adım 6)

Ölçüm ortamı: i7-11800H, Docker Desktop 7,6 GiB, Spark 3.5.3 `local[16]`, sürücü 1 GB; veri 3 M olay, 14 gün.
Her sorgu süresi = 1 ısınma çalıştırması (sayılmadı) + 3 tekrarın ortalaması (`is/bicim_olcum.py` → `kanit/bicim-olcum.txt`).

**Tablo 5.1 — JSON ve üç kodekle Parquet**

| Biçim | Boyut | JSON'a oran | Yazma süresi (1 kez) | Sorgu: iadeleri ürüne göre topla | Tüm sütunları okuma |
|---|---|---|---|---|---|
| JSON (elle şema) | 462,8 MB | 1× | — | 1,96 s (1,64 / 2,18 / 2,06) | — |
| Parquet snappy | 51,2 MB | 9,0× küçük | 10,76 s ¹ | 0,51 s (0,77 / 0,34 / 0,42) | 0,43 s |
| **Parquet zstd** | **32,4 MB** | **14,3× küçük** | 5,06 s | **0,31 s** (0,30 / 0,32 / 0,30) | 0,40 s |
| Parquet gzip | 37,0 MB | 12,5× küçük | 7,37 s | 0,33 s (0,39 / 0,30 / 0,29) | 0,37 s |

¹ snappy ilk yazılan biçimdi; yazma süresi yazma yolunun ısınmasını da içeriyor olabilir (yazmalar tekrarlanmadı) —
bu yüzden yazma süreleri karar için kullanılmadı.

**Karar: Parquet + zstd.** En küçük dosya (JSON'un %7,0'si) ve en hızlı sorgu (JSON'dan 6,3× hızlı). gzip'ten
%12 küçük ve okuması onunla aynı düzeyde; snappy (Spark varsayılanı) zstd'den 1,6× büyük. Alternatif snappy'nin
avantajı genelde daha az CPU'dur; bizim ölçümümüzde sorgu süresinde zstd'nin aleyhine bir fark görmedik, ve 365 günlük
saklamada boyut farkı (21,6 GB'a karşı 13,6 GB/yıl) daha önemli.

**Şema:** JSON'u şema çıkarımıyla okumak 4,33 s, elle şemayla 1,15 s (tek ölçüm). Çıkarım tüm veriyi şema için bir
kez fazladan okur; ayrıca kirli kayıtlar yüzünden tip yanlış çıkarılabilir. Toplu iş elle şema kullanır.

**Projection / predicate pushdown:** §7'deki `explain()` çıktısının `PushedFilters` ve `ReadSchema` satırları.

**S3 dizin düzeni:** `s3://ham/satis/tarih=YYYY-MM-DD/` (ham) ve `s3://tablolar/satis/tarih=…/` (Delta). Neden `tarih`?
(1) Sorgularımızın çoğu bir tarih aralığına bakar → bölüm budaması; (2) 365 günlük saklama süresi dolan günü tek bir
önek silerek uygular; (3) yeni gün eklemek eski bölümlere dokunmaz. `urun_id` ile bölümlemek 500 klasör × gün
demektir ve çarpık ürün yüzünden boyutlar çok dengesiz olur (Z3).

**Küçük dosya problemi:** düz `partitionBy("tarih")` 18 dosya (ortalama 2,90 MB), önce `repartition("tarih")`
yapınca gün başına 1 dosya = 14 dosya (ortalama 3,66 MB). Sorgu süresinde fark ölçülemeyecek kadar küçük
(0,47 s'ye karşı 0,51 s). Bu veride sorun değil; asıl risk **akış çıktısında**: 30 s'lik her tetik yeni dosyalar
yazar. Bunu 15 dakikalık ana akışın (31 parti) Delta tablolarında ölçtük (`is/kucuk_dosya.py` → `kanit/kucuk-dosya.txt`):

**Tablo 5.2 — akış tablolarında küçük dosyalar ve `OPTIMIZE`**

| Tablo | Geçerli dosya (ort. boyut) | Diskteki Parquet (eski sürümler dahil) / sürüm | `OPTIMIZE` sonrası | Tam okuma önce → sonra |
|---|---|---|---|---|
| `akis_ana_stok` (MERGE) | 8 (3,3 KB) | 220 / 28 | 1 dosya (11,9 KB), 1,4 s | 0,28 → 0,22 s |
| `akis_ana_uyari` (append) | **53 (2,1 KB)** | 75 / 29 | 1 dosya (3,7 KB), 1,1 s | 0,26 → 0,18 s |
| `akis_ana_ciro_w30` (MERGE) | 8 (2,0 KB) | 218 / 28 | 1 dosya (4,3 KB), 0,6 s | 0,19 → 0,17 s |

Append tablosu her partide yeni bir dosya ekliyor. MERGE tabloları ise her partide değişen dosyaları yeniden yazıyor:
geçerli dosya az ama eski sürümlerin dosyaları diskte birikiyor (sürüm başına ≈ 8). Hesapla, günde 2.880 partide bu
tablo başına ≈ 22.000 dosya demek (ölçmedik). **Karar:** saatte bir `OPTIMIZE` (birleştirme) ve günde bir `VACUUM`
(saklama süresi dolan eski dosyaları siler; zaman yolculuğu penceresini de o kadar kısaltır).

**HDFS yerine nesne deposunun bedeli:** S3'te klasör yoktur, "klasör listeleme" anahtar öneki üzerinde sayfalı bir
LIST isteğidir; çok dosyalı bölümlerde iş planlaması yavaşlar. Daha önemlisi **atomik yeniden adlandırma yoktur**:
Spark'ın varsayılan yazıcısı önce `_temporary/` altına yazıp sonra yeniden adlandırır; S3'te bu kopyala+sil demektir
ve yarıda kalırsa yarım çıktı görünür. Bunu gördük: bir denemede `s3a://…/_temporary/…` için `FileNotFoundException`
alındı (`olcumler.csv`, 2026-12-03). Çözüm tablo biçimi (Z7, §5.1).

### 5.1 Tablo biçimi — Delta Lake (Z7)

Toplu hattın bütün çıktıları Delta tablosu (`s3a://tablolar/`, §7). Delta, Parquet dosyalarının yanına bir işlem
günlüğü (`_delta_log/000…N.json`) koyar. Tablonun hangi sürümünde hangi dosyaların geçerli olduğunu bu günlük söyler.
Yazma, ancak günlüğe yeni bir commit dosyası eklenince görünür olur.

**Tablo 5.3 — Delta sürümleri ve zaman yolculuğu** (`is/delta_deney.py --mod surum` → `kanit/delta-surum.txt`):

| Sürüm | İşlem | Satır | Son günün (12-06) satış cirosu | Tekrar eden `siparis_id` |
|---|---|---|---|---|
| v0 | WRITE (Overwrite) — ilk 13 gün | 2.787.636 | — | 0 |
| v1 | WRITE (Append) — yeni gün eklendi | 2.988.043 | 730,37 M TL | 0 |
| v2 | WRITE (Append) — **aynı gün yanlışlıkla ikinci kez** yüklendi | 3.188.450 | **1.460,74 M TL** (2×) | **200.407** |
| v3 | **RESTORE TO VERSION AS OF 1** (4,55 s) | 2.988.043 | 730,37 M TL | 0 |

`versionAsOf` ile v1 ve v2 yan yana okunduğunda hata hemen görülüyor: aynı günün cirosu iki katına çıkmış ve
200.407 sipariş tekrar ediyor. `RESTORE` veriyi kopyalamıyor, günlüğe "v1'in dosya listesi geçerlidir" diyen bir
commit ekliyor. Hatalı yükleme silinmiyor, v2 olarak denetim izinde kalıyor. v2'nin dosyası diskte duruyor (15 veri
dosyası). Zaman yolculuğunu mümkün kılan da bu; `VACUUM` saklama süresi dolunca bu dosyaları siler.

**Atomik yazma deneyi — Ctrl+C** (`kanit/delta-kesinti.txt`): aynı 2.988.043 satırlık tablo hem Delta hem çıplak
Parquet olarak hazırlandı. İkisinin de üzerine ~29,9 M satırlık bir `overwrite` başlatıldı (kesintisiz yazma süresi:
Delta 29,7 s, Parquet 29,1 s) ve yazma sürerken süreç grubuna SIGINT gönderildi (terminaldeki Ctrl+C ile aynı sinyal).

**Tablo 5.4 — yazma ortasında Ctrl+C: Delta ve çıplak Parquet**

| Deneme | Delta sonrası | Çıplak Parquet sonrası |
|---|---|---|
| 8. saniyede kesme | 2.988.043 satır, sağlam | 2.988.043 satır, sağlam (yazma henüz shuffle/planlama aşamasındaydı, hedefe dokunulmamıştı) |
| **18. saniyede kesme** | **2.988.043 satır, 14 dosya; geçmişte yalnızca v0**: tablo bozulmadı | **0 dosya; okuma HATA** `UNABLE_TO_INFER_SCHEMA`: eski 14 dosya silinmiş, yenisi yazılmamış → **veri kaybı** |

**Neden?** Çıplak Parquet'te `overwrite` iki ayrı adımdır: önce hedef klasördeki eski dosyalar silinir, sonra yeni
dosyalar yazılır. Arada kesilen iş, okuyucuya boş bir klasör bırakır. Delta'da yeni dosyalar yazılırken eski sürüm
geçerliliğini korur; tek "atomik an" günlüğe `00…01.json` commit dosyasının konmasıdır. Kesinti o andan önce olursa
sürüm hiç oluşmaz. Yarım kalan dosyalar varsa bile hiçbir sürüm onlara işaret etmez, `VACUUM` bunları temizler.

**Tablo biçimi olmasaydı yaşanacak hatalar:** (1) yukarıdaki gibi yarıda kalan bir günlük yeniden yüklemede o güne ait
bütün satışlar panodan ve T1/T2'den kaybolur. Stok (A1) yeniden hesaplanırsa yanlış çıkar. (2) Aynı gün iki kez
yüklenirse ciro iki katına çıkar ve geri dönmenin tek yolu elle dosya silmektir; hangi dosyanın hangi yüklemeden
geldiği de bilinmez. (3) Yazma sürerken okuyan bir sorgu, yarısı eski yarısı yeni dosyaları görebilir. Delta'da okuyucu
her zaman bir commit'in tam görüntüsünü okur.

---

## 6. Bölümleme, çoğaltma, tutarlılık — Z3 (Adım 7)

**Tablo 6.1 — aday bölüm anahtarları** (3 M olay, 8 bölüm, `pmod(hash(anahtar), 8)`; `is/sicak_nokta.py` → `kanit/sicak-nokta.txt`)

| Aday | Farklı değer | En büyük anahtarın payı | En dolu bölüm ÷ ortalama | Yorum |
|---|---|---|---|---|
| `urun_id` | 500 | %21,1 (ürün 1) | **1,98** | Sıcak nokta: bir bölüm ortalamanın 2 katı iş alır |
| `magaza_id` | 20 | %10,7 | **2,57** | Düşük kardinalite: 20 değer 8 bölüme dengeli dağılamaz |
| `tarih` | 14 | %10,4 | **2,59** | Düşük kardinalite + cuma/cumartesi yükü; bir bölüm boş |
| `siparis_id` | 2,99 M | %0,03 | 1,00 | Kusursuz denge ama ürün bazlı gruplamayı ve sırayı bozar |
| `magaza_id + urun_id` | 10.214 | %2,3 | 1,26 | İyi denge, (mağaza, ürün) içinde sıra korunur |
| **`urun_id + tuz`** | 550 | %2,7 | **1,42** | Tuzlama sonrası (aşağıda) |

**Tuzlama (önce / sonra):** olay sayısı ortalamanın 10 katından fazla olan 7 ürüne (1–7) `pmod(hash(siparis_id), 8)`
ile 0–7 arası tuz eklendi; diğer ürünlerde tuz = 0. En dolu bölüm ÷ ortalama **1,98 → 1,42**. Tuz `siparis_id`'den
türetildiği için aynı olay her çalıştırmada aynı tuzu alır (deterministik). Bedeli: tuzlanmış anahtarla yapılan
toplamanın sonunda tuzsuz anahtara göre ikinci bir toplama gerekir.

**Karar:**

- **S3 / Delta:** `tarih` ile bölümleme (denge için değil, budama ve saklama için — Z4).
- **Kafka konusu:** anahtar `urun_id`, 3 bölüm (§8). Gerekçe: A1 stok sorusu ürün bazlı; aynı
  ürünün olayları aynı bölümde sıralı gelir. 1× ölçekte sıcak bölüm sorun değil (tepe 80 olay/s'nin ~%21'i ≈ 17 olay/s
  tek bölüme). 100× ölçekte bileşik anahtar `magaza_id+urun_id` (1,26) önerilir.
- **Spark toplamaları:** `groupBy(urun_id).sum()` gibi işlerde Spark önce her görevde kısmi toplam yapar (combiner),
  bu yüzden çarpıklık sınırlı etkiler; tuzlama, birleştirilemeyen işlerde (join, pencere fonksiyonu) gerekir.
  Toplu işte ürün join'i broadcast olduğu için `urun_id` üzerinde shuffle hiç yok (§7, K1).

**İdempotentlik — bir olay iki kez gelirse:** toplu veride **5.940** birebir tekrar var (%0,198). Ayıklamazsak T1'deki
satış adetleri ve ciro şişer; A1'de stok olduğundan fazla düşer. Tekrarların hepsi aynı `siparis_id` ve aynı içeriğe
sahip → `siparis_id` doğal bir tekillik anahtarı: toplu işte `dropDuplicates(["siparis_id"])`, akışta
watermark'lı `dropDuplicates`, servis deposunda `siparis_id`/`urun_id` ile üzerine yazma (upsert).
**Ölçüm (`is/toplu_is.py`):** tekrarlar ayıklanmasaydı T1'de satış adedi **16.018 adet** fazla (8.082.390 yerine
8.066.372) ve net ciro **20,78 milyon TL** (%0,199) fazla çıkardı.

**Tablo 6.2 — çoğaltma düzeni**

| Bileşen | Kitte | Üretimde | Neden |
|---|---|---|---|
| Kafka | 1 düğüm, RF=1 | 3 düğüm, RF=3, `min.insync.replicas=2` | Bir düğüm ölünce yazma sürer ve onaylanmış mesaj kaybolmaz |
| S3 (SeaweedFS) | 1 düğüm, kopya yok | 3 kopya ya da silme kodlaması (bulut S3 zaten çok AZ'li) | Disk ölümünde ham veri — tek doğruluk kaynağı — gitmesin |
| Spark | `local[16]`, tek süreç | Sürücü + çok yürütücülü küme | Durum checkpoint'i S3'te; yürütücü ölümünde görev yeniden çalışır |
| Servis deposu | 1 düğüm, replika 0 | 3 düğüm, 1 replika | Sorgu yolu tek düğüme bağlı kalmasın |

**Tutarlılık — ağ bölünmesinde C mi A mı?** (CAP ve PACELC çerçevesi: H1 §9 [7].) Bölünmeye göre iki ayrı seçim yapıyoruz:

- **Olay kaydı (POS → Kafka): C.** `acks=all` + `min.insync.replicas=2` [5] ile yeterli kopyaya ulaşılamayan bölüme
  yazma reddedilir; onaylanan bir satış asla kaybolmaz. Mağaza tarafında olaylar yerel tamponda bekler.
  **PACELC: PC/EC** — bölünmede tutarlılık, normalde de gecikme yerine tutarlılık (her yazma ISR'nin onayını bekler).
- **Stok/ciro görünümü (servis deposu → pano): A.** Bölünmede pano biraz eski veriyi göstermeye devam eder; stok
  uyarısı geç gelir ama sistem cevap vermeyi sürdürür. **PACELC: PA/EL**.
- Neden böyle? Kaybolan bir satış stoğu kalıcı olarak yanlış yapar (geri döndürülemez); birkaç dakika eski bir pano
  ise kendiliğinden düzelir.

---

## 7. Toplu hat — Z5 (Adım 8)

**Hat** (`is/toplu_is.py` → `kanit/toplu-is.txt`): ham JSON elle şemayla okunur → kirli kayıtlar karantinaya ayrılır →
`siparis_id` ile tekrarlar ayıklanır → olay tablosu Delta + zstd, `tarih` bölümlü (gün başına tek dosya) → T1 ve T2
sonuç tabloları Delta olarak yazılır. Altı tablo: `satis_karantina`, `satis_olaylar`, `t1_urun`, `t1_kategori`,
`t2_gun_saat`, `t2_magaza` (`s3a://tablolar/`). Uçtan uca süre 3 çalıştırmada **46,8 / 46,4 / 52,8 s**.

**Tablo 7.1 — temizleme kararı (Z10)**

| Adım | Satır | Karar ve gerekçe |
|---|---|---|
| Ham | 3.000.000 | — |
| Kirli → karantina | **6.029** (%0,201) | Atmıyoruz, ayrı tabloya alıyoruz: hangi kaynağın bozuk ürettiği sonradan incelenebilsin, düzeltilip geri yüklenebilsin. Tahminle doldurmuyoruz: eksik `adet` ya da `urun_id` uydurma veri olur. Nedenler: `birim_fiyat_yok` 1.028, `urun_id_yok` 1.027, `adet_yok` 1.005, `siparis_id_yok` 995, `magaza_id_yok` 995, `tur_yok` 979 |
| Tekrar → ayıklandı | **5.928** | `dropDuplicates(["siparis_id"])`. Profildeki 5.940 tekrarın 12'si kirli kopyaydı ve karantinada kaldı |
| Temiz olay | **2.988.043** | — |

**Tablo 7.2 — fiziksel plan, T1 kategori sorgusu** (`kanit/explain-1.txt`), aşağıdan yukarı:

| # | Operatör | Ne oluyor |
|---|---|---|
| (1) | `Scan parquet` — `PreparedDeltaFileIndex` | Delta günlüğünden dosya listesi alınır. **PushedFilters: `In(tur,[iade,satis])`, `IsNotNull(urun_id)`**: filtre Parquet okuyucusuna itilir (satır grubu istatistikleriyle atlanabilir). **ReadSchema** yalnızca 4 sütun: `siparis_id`, `magaza_id`, `olay_zamani` hiç okunmaz (sütun budama, Z2) |
| (2)–(3) | `Filter`, `Project` | İtilen filtre satır düzeyinde yeniden uygulanır; gereksiz `tarih` atılır |
| (4)–(5) | `Scan csv` + `Filter` | `urunler.csv`, yalnızca `urun_id, kategori, birim_maliyet` (`marka` budandı) |
| (6) | `BroadcastExchange` | 500 satırlık ürün tablosu tüm görevlere kopyalanır (eşik 10 MB'ın çok altında) |
| (7) | `BroadcastHashJoin` | Büyük taraf **hiç karıştırılmadan** (shuffle yok) bellekteki karma tabloyla eşleşir: çarpık `urun_id` (%21) burada sıcak nokta yaratmaz |
| (9) | `HashAggregate` (partial_sum) | Her görev kendi kategorilerini önceden toplar (combiner) → shuffle'a en çok 8 kategori × görev sayısı satır gider |
| (10) | `Exchange hashpartitioning(kategori, 8)` | **Tek shuffle**; 8 bölüm (`spark.sql.shuffle.partitions`) |
| (11)–(12) | `HashAggregate` (final) + `Project` | Kısmi toplamlar birleşir; `iade_orani` hesaplanır |
| (13) | `AdaptiveSparkPlan isFinalPlan=false` | AQE açık; plan çalışma anında yeniden ayarlanabilir |

**Tablo 7.3 — performans kararları, önce / sonra** (`is/performans.py` → `kanit/performans.txt`; T1 sorgusu, `noop` yazıcıyla
tam hesaplama, ısınma + 3 tekrar ortalaması):

| Karar | Önce | Sonra | Hızlanma | Yorum |
|---|---|---|---|---|
| K1 join: sort-merge → **broadcast** | 1,09 s | 0,52 s | **2,08×** | Sort-merge'de iki taraf da `urun_id` ile karıştırılır ve sıralanır; broadcast'te büyük taraf yerinde kalır |
| K2 shuffle bölümü: 200 → **8** (AQE kapalı) | 0,85 s | 0,51 s | **1,67×** | 3 M satır için 200 bölüm, çoğu boş ya da küçük 200 görev demek; görev başlatma yükü işi aşar |
| K3 bölüm budama: 14 gün → **1 gün** (`tarih = 2026-12-06`) | 0,52 s · 14 dosya | 0,35 s · **1 dosya** | **1,50×** | Planda `PartitionFilters: [(tarih = 2026-12-06)]`. Veri 14 kat azaldı ama süre yalnızca 1,5 kat: bu boyutta sabit maliyet (Delta günlüğü, broadcast, iş planlama) baskın |

Aynı betiğin ilk çalıştırması 2,51× / 1,58× / 1,37× verdi. Katsayılar oynuyor ama üç kararın yönü değişmedi.
Tuzlamayı join'de ayrıca ölçmedik: broadcast join seçildiği için `urun_id` üzerinde shuffle yok. Tuzlama ancak iki
büyük tablo `urun_id` ile join edilirse gerekir (bölüm dağılımına etkisi §6'da ölçüldü).
**Spark UI** (`spark-submit is/toplu_is.py --ui-bekle 600` → http://localhost:4040):

- `kanit/spark-ui-jobs.png`: hat 119 Spark işinden oluşuyor. Çoğu Delta'nın kendi işleri (`Compute snapshot`,
  `Filtering files for query`): her Delta okuma/yazması önce işlem günlüğünü okuyor. Küçük tablolarda bu sabit maliyet
  hesaplamanın kendisinden büyük (K3'teki 1,5× sınırının nedeni).
- `kanit/spark-ui-stage.png` (Stage 10: ham JSON okuma + karantina yazma): 17 görev, 441,6 MiB / 3.000.000 satır.
  Görev girdisi 9,3–31,1 MiB, süre **0,3 s – 14 s (medyan 7 s)**. Aşamanın süresini en yavaş görev belirliyor
  (14 s). Dosyalar gün başına bir tane ve gün hacimleri farklı (164 bin – 311 bin olay), bu yüzden bölmeler eşit değil.
  Süredeki farkın kalanı S3 okuma yarışından olabilir. Bu bir varsayım, ölçmedik.
- `kanit/spark-ui-sql.png` (T1 sorgusu): explain'deki plan çalışırken görünüyor. `Scan parquet` 14 dosya, 37,0 MiB,
  2.988.043 satır okuyor. `Filter` (satış + iade) sonrası 2.808.059 satır kalıyor. `BroadcastExchange` 500 satır
  (1.027,9 KiB, toplama 50 ms). `BroadcastHashJoin` çıktısı 2.808.059 satır, yani her olayın ürünü bulundu.


---

## 8. Akış hattı — Z8 (Adım 11)

**Hat** (`is/akis_satis.py`): Kafka `satislar` → JSON ayrıştırma → kirli kayıt ayıklama → watermark (30 dk) içinde
`siparis_id` ile tekrar ayıklama → iki durumlu sorgu, 30 s tetik, `update` çıktı kipi, `foreachBatch` ile Delta'ya:

- **A1 stok:** ürün başına çalışan toplam (başlangıç stoğu + stok girişi − satış + iade). Stok **20'nin altına
  indiği partide** bir uyarı satırı (`akis_*_uyari`) yazılır. Her partide tekrar tekrar uyarı yazılmaz.
- **A2 ciro:** 5 dk'lık sabit pencerede mağaza başına net ciro. "Son 1 saatin sıralaması" panoda son 12 pencere
  toplanarak yapılır. Bu sayede akışta 1 saatlik kayan pencerenin 12 kat durum maliyeti oluşmaz.
- Doğrulama (`is/akis_kontrol.py`): konu toplu okunarak "gerçek" hesaplanır (kirli, tekrar, geç olay, bölüm dağılımı)
  ve çıktı tablolarıyla satır satır karşılaştırılır.

**Konu tasarımı — 3 bölüm, anahtar `urun_id`:** Kartın tepe hızı 80 olay/s × 153 bayt ≈ 12 KB/s. Tek bölüm bunu
rahatça taşır, yani bölüm sayısını hacim değil paralellik belirliyor. Spark her Kafka bölümünü bir görevle okur:
3 bölüm 3 paralel okuma görevi demek. Üretimde de 3 aracıya birer lider dağıtılabilir. Ölçülen dağılım (D1, 16.837
mesaj): bölümler %22,7 / **%41,3** / %35,9, yani en dolu bölüm ortalamanın **1,24** katı. `urun_id = 1`'in
düştüğü bölüm sıcak. **Sıra garantisi** yalnızca bölüm içinde, yani aynı ürünün olayları arasında geçerli. A1 bir
toplam olduğu için sıra sonucu değiştirmez. Geç gelen olaylar (%1) zaten olay zamanına göre sırasız gelir.

**Üretici:** `acks=all` + idempotent (kitteki varsayılan). Aracı onayı tüm ISR'den bekler ve üreticinin yeniden
denemesi aynı mesajı iki kez yazmaz. Bedeli, her gönderimin en yavaş kopyayı beklemesi (kitte RF=1 olduğu için fark
yok). Üreticinin **kasıtlı** tekrarları (%0,22) farklı gönderimler olduğu için idempotentlik bunları yakalamaz. Onları
akıştaki `siparis_id` ayıklaması temizliyor.

**Tablo 8.1 — watermark deneyi** (aynı akışta üç A2 varyantı; üretici 7 dk, 40 olay/s; `kanit/akis-d1*.txt`, `akis-d2*.txt`):

| | **D1** — kart oranı | **D2** — `--gec-orani 0.3` |
|---|---|---|
| Üreticinin gönderdiği → Kafka'daki mesaj | 16.800 → 16.837 (37 tekrar) | 16.800 → 16.839 (39 tekrar) |
| Kirli / tekil geçerli olay | 35 / **16.765** | 40 / **16.760** |
| Geç olay (Kafka'ya varış − olay zamanı > 10 s) | 162 (%0,97); 152'si > 2 dk; en geç 30,0 dk | 5.104 (%30,45); 4.843'ü > 2 dk |
| **w30** — 30 dk watermark + dedup (**karar**) | 16.765 → **eksik 0**, fazla 0; 130 pencere×mağaza satırının hepsi doğru | 16.760 → **eksik 0**, fazla 0; 160 satırın hepsi doğru |
| **w2** — 2 dk watermark + dedup | 16.626 → **eksik 139 (%0,829)** | 12.491 → **eksik 4.269 (%25,5)** |
| **w30_dedupsuz** — 30 dk, tekrar ayıklamasız | 16.802 → **fazla 37** (ciro +122.607 TL) | 16.799 → fazla 39 |
| Durum satırı (7 dk sonunda) w30 / w2 | 16.865 / 4.791 | 16.298 / 3.421 |

- 2 dk watermark kart oranında bile olayların %0,83'ünü sayım dışı bırakıyor. Bu, kayıp sınırının (%0,1) **8 katı**.
  Düşen olay sayısı, 2 dakikadan geç gelen olaylardan (152) biraz az, çünkü watermark yalnızca parti sınırlarında
  (30 s) ilerliyor. Spark'ın `numRowsDroppedByWatermark` sayacı (D1'de 139) dışarıdan ölçülen eksikle birebir aynı.
- 30 dk watermark iki oranda da hiçbir olayı düşürmedi: üreticinin en geç olayı 30,0 dk.
- Tekrar ayıklaması olmasaydı sayım tam olarak tekrar sayısı kadar şişiyor (37 ve 39). Fazlalığın tek kaynağı
  üreticinin çift gönderimi.

**Uyarı süresi ↔ geç veri ↔ kayıp sınırı — hangisinden ödün verdik?** Kayıptan ödün vermedik (30 dk watermark,
ölçülen kayıp 0). Uyarı süresinden de vermedik: `update` kipi [3] her partide ara sonucu yazıyor, pencerenin
kapanmasını (30 dk) beklemiyor. **Ödün, sonucun kesinliğinden ve bellekten** verildi:
(1) A2 pencere değerleri geç olay geldikçe 30 dk boyunca düzeltilir, pano "şimdilik" değeri gösterir.
(2) Durum 30 dakikalık olayı tutar: 7 dakika sonunda w30'da 16.865, w2'de 4.791 satır (3,5×). Hesapla, kalıcı
durumda 40 olay/s × 1.800 s ≈ 72.000 satıra çıkar. Bu bir hesap, ölçülmedi.
`append` kipi seçilseydi uyarı ancak watermark geçince, yani ≥ 30 dk sonra çıkardı (kart: ≤ 120 s).

**Uyarı gecikmesi (A1):** D1'de 35 uyarı (32 ürün). Ürünün partideki son olayının Kafka'ya ulaşmasından uyarının
yazılmasına kadar geçen süre **p50 8,3 s · p95 26,5 s · en çok 27,0 s**. D2'de 10,5 / 23,2 / 26,5 s. Eşiği aşan olay,
partinin son olayından en çok bir tetik aralığı (30 s) önce gelmiş olabilir. Bu yüzden üst sınır ≈ 27 + 30 = **57 s
< 120 s**. Parti süreleri ortalama 17–21 s, en çok 27,9 s (aynı Spark uygulamasında 4 sorgu birlikte).
A1 stok doğruluğu: D1'de 498, D2'de 500 ürünün **hepsi** Kafka'dan hesaplanan gerçekle aynı. Tekrar ayıklanmasaydı
stok toplamda 218 adet (D1) yanlış düşecekti.

_Not (sentetik veri):_ Başlangıç stokları 30–189 adet ve çok satan ürünler birkaç dakikada eksiye iniyor (ör. ürün 13:
31 → −21). Uyarı mantığı çalışıyor, ama üreticideki stok girişleri tüketimi karşılamıyor. Bu gerçek bir stok kurgusu
değil.

_Bilinen sorun:_ `dropDuplicatesWithinWatermark` ardından `groupBy` gelince Spark 3.5.3'te
`NoSuchElementException: None.get` (`StreamingDeduplicateWithinWatermarkExec.eventTimeCol`) alındı. Tekrarlar birebir
kopya olduğu için `dropDuplicates(["siparis_id","olay_zamani"])` + watermark ile aynı sonuç elde edildi.

**Yeniden başlatma deneyi** (`is/akis_yeniden_baslat.sh` → `kanit/akis-d3-*.txt`): üretici 6 dk boyunca 40 olay/s
gönderdi. Akış 2. dakikada Ctrl+C (SIGINT) ile durduruldu, üretici göndermeye devam ederken 40 s kapalı kaldı ve
**aynı checkpoint** ile yeniden başlatıldı.

**Tablo 8.2 — yeniden başlatma deneyi (D3)**

| | Değer |
|---|---|
| Kafka'daki mesaj | 14.433 (üretici 14.400 + 33 tekrar) |
| 1. çalıştırmanın okuduğu + 2. çalıştırmanın okuduğu | 3.686 + 10.747 = **14.433**: her mesaj tam bir kez okundu |
| A2 sayılan olay / beklenen tekil olay | 14.370 / 14.370 → **eksik 0, fazla 0**; 117 pencere×mağaza satırının hepsi doğru |
| A1 stoğu hatalı ürün | **0** / 495 |
| Uyarı | 32 uyarı, 32 farklı ürün → **çift uyarı yok** |
| Uyarı gecikmesi p50 / p95 / en çok | 9,3 / 44,1 / 48,1 s. Yeniden başlatma sonrası ilk parti, kapalı kalınan sürede biriken olayları işledi |

**Teslim garantisi: uçtan uca tam bir kez (exactly-once), deneyle gösterildi.** Üç parçası var:
(1) **Kaynak yeniden oynatılabilir.** İşlenen Kafka ofsetleri her partiden önce checkpoint'e (`offsets/`) yazılır.
Yeniden başlayan iş son tamamlanmamış partiyi aynı ofset aralığıyla yeniden kurar. `startingOffsets` yalnızca ilk
başlatmada kullanılır.
(2) **Durum checkpoint'te.** Tekrar ayıklama ve toplama durumu parti sürümüyle birlikte S3'te saklanır. Yeniden
başlayan iş, kaldığı partinin durumundan devam eder.
(3) **Çıktı idempotent.** Stok ve ciro tablolarına `MERGE` mutlak değer yazar, aynı parti iki kez yazılsa sonuç
aynı kalır. Uyarı tablosu ekleme (append) olduğu için Delta'nın `txnAppId` + `txnVersion = batchId` seçenekleriyle
yazılıyor [4]: aynı parti numarası ikinci kez gelirse Delta yazmayı atlıyor.
Bu üçünden biri eksik olsaydı garanti **en az bir kez**e düşerdi. Ör. uyarı tablosuna düz `append` yapılsaydı, yarıda
kalan bir partinin yeniden oynatılması aynı uyarıyı iki kez yazabilirdi. Üreticinin kendi tekrarları (%0,22) bu
mekanizmanın dışında kalıyor, onları `siparis_id` ayıklaması temizliyor.

---

## 9. Servis deposu ve arama / pano — Z6, Z9 (Adım 9, 12)

**Tablo 9.1 — erişim deseni ve sorgu gecikmesi** (ölçüm: `analiz/servis_olcum.py` → `kanit/servis-olcum.txt`; her sorgu 50 ısınma + 1.000 tekrar,
istemci tarafında ölçüldü; akış aynı anda 30 s'de bir yazarken):

| # | Sorgu | Kim, ne sıklıkla | Sınır (kart) | p50 / p95 / **p99** / en çok (ms) |
|---|---|---|---|---|
| S1 | Bir ürünün anlık stoğu (`GET satis-stok/_doc/<urun_id>`) | Mağaza POS / ürün ekranı; en sık sorgu | p99 ≤ 2.000 ms | 1,5 / 5,9 / **9,5** / 45,6 |
| S2 | Kritik stoktaki ürünler (`kritik:true`, stoğa göre artan) | Pano ve satın alma ekranı, 30 s'de bir | p99 ≤ 2.000 ms | 1,8 / 3,9 / **5,6** / 13,8 |
| S3 | Son 1 saatte mağaza ciro sıralaması (`terms` + `sum` toplaması) | Pano, 30 s'de bir | p99 ≤ 2.000 ms | 1,6 / 3,2 / **4,1** / 100,3 |
| S4 | Son 20 stok uyarısı | Pano / uyarı ekranı, 30 s'de bir | p99 ≤ 2.000 ms | 1,3 / 2,5 / **3,2** / 3,8 |
| S5 | T1: iade oranı en yüksek 10 ürün | Analist, günde birkaç kez | p99 ≤ 2.000 ms | 1,3 / 2,7 / **3,5** / 11,0 |

Yazma tarafı: akış her 30 s'de güncellenen ürünlerin stok belgelerini (en çok 500), değişen ciro pencerelerini ve
yeni uyarıları `_bulk` ile yazıyor. Toplu sonuçlar (T1 500, T2 20 + 98 belge) günde bir kez yükleniyor
(`is/es_yukle.py`). Ölçüm anındaki boyut: stok 384, ciro 49, uyarı 9, T1 500 belge. Sınırla aradaki ~200 katlık
pay küçük veriden de geliyor. Hesapla, ciro indeksi yılda 20 mağaza × 288 pencere/gün × 365 ≈ 2,1 M belgeye çıkar.
Bu bir hesap, o boyutta ölçmedik.

**Depo seçimi: Elasticsearch 8.15.3** [6]. (1) Dört sorgudan üçü filtre, sıralama ya da toplama. ES bunları ters indeks ve
sütun deposuyla (doc values) belge taramadan cevaplıyor. (2) Kibana doğrudan ES'ten okuyor: servis deposu ile pano
aynı veriyi görüyor, ikinci bir kopya yok. (3) Kitte hazır. **Bedeli:** ES yakın-gerçek-zamanlı. Yazılan belge ancak
indeks yenilenince (`refresh_interval: 5s`) aranabilir hâle geliyor, yani yazdıktan hemen sonra okuma garanti değil.
İşlem (transaction) de yok. Bu yüzden ES **doğruluk kaynağı değil**: asıl kayıt Delta'da (`akis_*` tabloları), ES
yeniden doldurulabilir bir görünüm. Reddedilen alternatif MongoDB: anahtarla okumada eşdeğer, ama pano için ayrı bir
araç ve ikinci bir veri yolu gerekirdi.

**Veri modeli — gömme (denormalize):** ES'te join yok, bu yüzden stok belgesine ürünün `kategori` ve `marka` bilgisi,
ciro belgesine mağazanın `sehir` bilgisi yazılıyor. Boyut tabloları küçük (500 ve 20 satır) ve neredeyse hiç
değişmiyor, bu yüzden gömmenin güncelleme maliyeti düşük. Referans modeli her sorguda ikinci bir okuma gerektirirdi.
**Belge kimliği iş anahtarı:** `stok/<urun_id>`, `ciro/<pencere>_<magaza_id>`, `uyari/<urun_id>-<parti>`. Aynı sonuç
iki kez yazılırsa belge üzerine yazılır, kopya oluşmaz. Akışın tam bir kez garantisi (§8) ES'e de böyle taşınıyor:
ES yazımı Delta'dan önce yapılıyor. ES hata verirse parti yeniden oynatılır, aynı `_id`'ler yeniden yazılır.
`dynamic: strict`: şemada olmayan bir alan gelirse yazma hata verir, sessizce yeni alan açılmaz.

**Parça (shard) anahtarı ve monoton artan anahtar riski:** ES belgeyi `hash(_id) mod parça_sayısı` ile bir parçaya
yollar. `_id` olarak `urun_id` ya da `pencere_magaza` kullanmak yazmaları parçalara dengeli dağıtır. Akış zaten ürün
başına tek belge yazdığı için çarpık `urun_id`'nin (%21) yazma yükü de dengeli. **Risk:** aralık (range) tabanlı
parçalayan bir depoda (MongoDB aralık parçalama, HBase) anahtar `pencere` ya da `uyari_zamani` gibi monoton artan bir
alan olsaydı, her yeni yazma en sondaki parçaya düşerdi. Tek bir sıcak parça oluşur ve diğerleri boşta kalırdı.
Bunun ES'teki karşılığı günlük indeks deseni (`satis-ciro-2026.12.07`). O desende de bütün yazma bugünün indeksine
gider, ama bu kasıtlı bir seçimdir: eski indeksler salt-okunur kalır ve saklama süresi dolunca bütünüyle silinir.
**Kitte:** her indeks 1 birincil parça, 0 kopya (tek düğüm). **Üretimde:** 3 düğüm, 1 birincil + 1 kopya. Ciro ve
uyarı için aylık indeks olur, 12 aydan eskisi silinir.

**Pano (Z9)** — `analiz/pano_kur.py` Kibana'nın kayıtlı nesne API'siyle kuruyor (elle tıklama yok, tekrarlanabilir)
→ http://localhost:5601/app/dashboards#/view/satis-pano

![Şekil 9.1](../kanit/pano-kibana.png){: style="max-height:108mm"}
**Şekil 9.1.** Kibana panosu `satis-pano`, akış çalışırken (`kanit/pano-kibana.png`).

**Tablo 9.2 — pano panelleri**

| Panel | Soru | Veri kaynağı | Güncellenme |
|---|---|---|---|
| Kritik stoktaki ürünler (tablo) | A1 | `satis-stok`, `kritik:true` | akış, 30 s |
| Son stok uyarıları (tablo; gecikme sütunuyla) | A1 | `satis-uyari` | akış, 30 s |
| Son 1 saat mağaza başına net ciro (çubuk) | A2 | `satis-ciro`, son 12 pencerenin toplamı | akış, 30 s |
| 5 dk'lık pencerelerde toplam ciro (çizgi) | A2 | `satis-ciro`, panonun zaman aralığı | akış, 30 s |
| Gün × saat ortalama günlük ciro (ısı haritası) | T2 | `satis-t2-gun-saat` | toplu, günde 1 |
| Kategori bazında net ciro ve brüt kâr (çubuk) | T1 | `satis-t1-urun` | toplu, günde 1 |

Pano kendini 30 s'de bir yeniliyor (akış tetiğiyle aynı). Varsayılan zaman aralığı son 1 saat. Zaman serisinin
başındaki küçük pencereler geç olaylardan geliyor: olay zamanı 30 dk'ya kadar geride olduğu için akış başlamadan önceki
pencerelere de birkaç olay düşüyor. Şekil 9.1, ES'in akış indeksleri sıfırlanıp yeni bir akış (`--ad pano`, 40 olay/s) başlatıldıktan
birkaç dakika sonra alındı (`kanit/pano-akis.txt`).

**Eksi stok.** Şekil 9.1'deki kritik stok tablosunda eksi değerler var (örneğin ürün 22: −105). Bunun sebebi hat değil, veri
üreticisi. `uretici.py` olay türünü stoktan bağımsız seçiyor (%90 satış, %4 iade, %6 stok girişi) ve stokta ürün
kalmasa da satış üretiyor. Akış bu farkı gizlemiyor ve stoğu 0'a kırpmıyor. Gerçek bir mağazada eksi stok
sayım hatasına ya da stoğa girmeden satılan ürüne işaret eder, yani bakılması gereken bir durumdur. 15:45'te
500 ürünün 7'sinin stoğu eksideydi (en düşük −66), 22'si eşiğin (20) altındaydı. Bu sayılar ES `satis-stok`
indeksine `_count` sorgusuyla alındı.

---

## Ek A — Veri sözlüğü (Adım 3)

Kaynak: `analiz/veri_profili.py` → `kanit/veri-profili.txt`; 3.000.000 olaylık toplu veri (14 gün, 2026-11-23…2026-12-06),
`uretici.py --grup G231210378 --sablon satis --toplu 3000000 --gun 14`. Akış örneği: `kanit/ornek-akis-olaylari.txt`.

**Tablo A.1 — veri sözlüğü**

| Alan | Anlamı | Tip (JSON → Spark) | Örnek | Değer aralığı / farklı değer | Eksik alan | null |
|---|---|---|---|---|---|---|
| `olay_zamani` | Olayın mağazada gerçekleştiği an (UTC, ISO-8601) | string → timestamp | `2026-11-27T18:46:10.994Z` | 2026-11-23 06:00 … 2026-12-06 19:59 UTC | 0 | 0 |
| `siparis_id` | Olayın tekil kimliği (satış/iade/stok fişi) | string | `S000286916` | 2.993.066 farklı | 499 | 496 |
| `magaza_id` | Mağaza kimliği → `magazalar.csv` | int | `17` | 1–20 (20 farklı) | 473 | 522 |
| `urun_id` | Ürün kimliği → `urunler.csv` | int | `24` | 1–500 (500 farklı) | 516 | 511 |
| `adet` | Satılan / iade edilen / stoğa giren miktar | int | `3` | satış ve iade 1–5 · stok girişi 20–200 | 533 | 472 |
| `birim_fiyat` | Ürünün satış birim fiyatı (TL) | double | `2285.76` | 15,04 – 2.495,79 (499 farklı) | 503 | 525 |
| `tur` | Olay türü | string | `satis` | `satis` %89,96 · `stok_girisi` %6,02 · `iade` %3,99 | 492 | 487 |

**Kafka:** konu `satislar`, mesaj anahtarı `urun_id` (kitteki üretici). Olay başına ortalama JSON boyutu **153,3 bayt** (en az 123, en çok 165).

**Tablo A.2 — boyut tabloları** (`s3://ham/boyut/satis/`)

| Dosya | Satır | Join anahtarı | Sütunlar |
|---|---|---|---|
| `urunler.csv` | 500 | `urun_id` | kategori, marka, birim_maliyet |
| `magazalar.csv` | 20 | `magaza_id` | sehir, metrekare |
| `s3://ham/satis_baslangic_stok.csv` | 500 | `urun_id` | baslangic_stok |

---

## Ek B — Dört kusur, verimizden örnekler

**Tablo B.1 — dört kusur**

| Kusur | Verimizde ne gördük | Sayı | Kanıt |
|---|---|---|---|
| **Çarpık anahtar** | `urun_id = 1` tek başına olayların **%21,12**'si (633.398 olay); en büyük ÷ ortalama = **105,6**. İlk 5 ürün (%1) olayların **%44,42**'si; profildeki p99 ölçüsü (`ilk_yuzde1`) eşikteki 6 ürünü kapsıyor ve %47,15 veriyor. `magaza_id` ise dengeli: en büyük pay %10,75, en büyük ÷ ortalama 2,1 | — | `veri-profili.txt` §6 |
| **Geç olay** | Akışta `S000000002`: `olay_zamani` 13:15:59 ama Kafka'ya ulaşma (CreateTime) 13:44:21 → **28 dk geç**. Senaryo: olayların %1'i ≤30 dk geç | D1 akışında 162 olay (%0,97) > 10 s geç, en geç 30,0 dk | `ornek-akis-olaylari.txt`, `akis-d1-kontrol.txt` |
| **Tekrar eden olay** | Birebir aynı satır iki kez yazılmış (aynı `siparis_id`, aynı içerik), ör. `S000713963` | **5.940** fazlalık satır (%0,198) | `veri-profili.txt` §5 |
| **Kirli kayıt** | Bir alanı hiç olmayan ya da `null` olan kayıtlar; `olay_zamani` dışındaki 6 alanın her birinde ~500 eksik + ~500 null | **6.029** kayıt (%0,201) | `veri-profili.txt` §2, §4 |

---

## 10. Veri kalitesi ve bulgular — Z10 (Adım 13)

**Tablo 10.1 — kirli veri: kaç kayıt, hangi kusur, ne yaptık** (toplu: 3 M olay, `kanit/toplu-is.txt`;
akış: D1, 7 dk × 40 olay/s, `kanit/akis-d1-kontrol.txt`)

| Kusur | Toplu hatta | Akış hattında (D1) | Ne yaptık | Yapmasaydık (ölçüldü) |
|---|---|---|---|---|
| Eksik ya da `null` alan | **6.029** kayıt (%0,201); 6 alanın her birinde ~1.000 | **35** mesaj (%0,21) | Toplu: `satis_karantina` Delta tablosuna, `karantina_nedeni` sütunuyla. Akış: ayrı sorguyla `akis_<ad>_karantina` Delta tablosuna, ham mesaj + bölüm/ofset + `neden` (K3b'de 25/25) | Eksik `adet`/`birim_fiyat` ciroda `null` → toplam bozulur; eksik `urun_id` stoğu hiçbir ürüne yazılamaz |
| Tekrar eden olay | **5.928** ayıklandı (`siparis_id`) | **37** mesaj (%0,22) | `dropDuplicates`: toplu `siparis_id`; akış `siparis_id + olay_zamani`, 30 dk watermark içinde | T1: +16.018 adet, **+20,78 M TL** (%0,199) · A2: +37 olay, +122.607 TL · A1: stok toplam 218 adet yanlış |
| Geç olay | Etkisiz: toplu iş olay zamanına göre bölümler, geç gelen olay doğru güne yazılır | **162** (%0,97) > 10 s; en geç 30,0 dk | Watermark 30 dk + `update` kipi (§8) | 2 dk watermark: 139 olay (%0,83) sayım dışı, kayıp sınırının 8 katı |
| Çarpık anahtar | `urun_id = 1` olayların %21,12'si | En dolu Kafka bölümü ortalamanın 1,24 katı | Ürün join'i broadcast (shuffle yok); 100× ölçekte tuzlama/bileşik anahtar (§6) | Sort-merge join 2,08× yavaş (K1) |

**Neden atmak ya da tahminle doldurmak değil?** Karantina, bozuk kaydı üreten kaynağın (hangi mağaza, hangi alan)
sonradan bulunmasını ve düzeltilen kaydın geri yüklenmesini sağlar. Tahminle doldurmak (ör. eksik `adet` yerine
ortalama) stoğa ve ciroya uydurma veri yazmak olur. İlk sürümde akış kirli mesajları yalnızca ayıklıyordu; mesajlar
yalnızca Kafka'nın 7 günlük saklaması (`log.retention.hours=168`) boyunca duruyordu. Sonradan akışa ayrı bir
**karantina sorgusu** (dead letter queue) ekledik: kirli mesaj ham hâliyle, Kafka bölüm/ofsetiyle ve nedeniyle
(`urun_id yok`, `tur gecersiz` …) `akis_<ad>_karantina` Delta tablosuna yazılıyor. A1/A2'nin durum şemasına
dokunmamak için ayrı sorgu seçtik. K3b deneyinde Kafka'daki 25 kirli mesajın 25'i karantinadaydı, çift yazım 0
(`akis_kontrol.py`, `kanit/kirilma-es-b.txt`). §8'deki D1–D3 deneyleri ilk sürümle koştu.

**KVKK notu — gerçekte ne yaptık:** Veri sözlüğündeki (Ek A) yedi alanın hiçbiri bir gerçek kişiyi doğrudan ya da
dolaylı tanımlamıyor: müşteri kimliği, ad, telefon, kart numarası, IP adresi ya da konum yok. `siparis_id` bir fiş
numarası ve tek başına bir kişiye bağlanamıyor. `magaza_id` bir tüzel kişinin şubesi. Bu yüzden maskeleme ya da
kısaltma **uygulamadık**. Servis deposuna ve panoya yalnızca ürün, mağaza ve pencere düzeyinde toplamlar gidiyor.
**Risk ve önlem:** Gerçek bir sistemde fişe sadakat kartı numarası eklenirse o alan kişisel veri olur. O durumda
(1) alan ham katmana yazılmadan önce tuzlu özetle (salted hash) takma ada çevrilir, tuz ayrı bir anahtar kasasında
tutulur; (2) toplu ve servis katmanlarına yalnızca takma ad taşınır; (3) 365 günlük ham veri saklaması KVKK'nın "işlendikleri amaçla bağlantılı, sınırlı ve ölçülü olma" ve "işlendikleri
amaç için gerekli olan süre kadar muhafaza edilme" ilkelerine (md. 4/2-ç, d [8]) göre gerekçelendirilir, süresi
dolan `tarih=` bölümü silinir (§5). Kitte
güvenlik kapalı (ES, Kafka, S3 şifresiz); üretimde TLS ve kimlik doğrulama şart.

### Bulgular

Üç şekil de T1/T2 sonuç tablolarından çizildi (`analiz/sonuc/*.csv` → `analiz/grafikler.py`); bu tablolar temizlenmiş 2.988.043 olaydan hesaplandı. Şekil 10.1 ve 10.2 T2'yi, Şekil 10.3 T1'i cevaplıyor.

![Şekil 10.1](sekil/sekil1_gun_saat_ciro.png)
**Şekil 10.1 (T2).** Ciro cuma ve cumartesi akşamında yoğunlaşıyor. En yoğun dilim cuma 19:00 (günlük ortalama
**120,5 M TL**); en sakin dilim pazartesi 09:00 (14,8 M TL), yani yaklaşık **8 kat** fark var. Cuma günlük cirosu
(1.132 M TL) pazartesinin (598 M TL) **1,9 katı**. 18, 19 ve 20 saat dilimleri (18:00–21:00) tüm cironun **%30,4**'ünü getiriyor.
→ Personel ve stok yenileme cuma/cumartesi 17:00 öncesine planlanmalı.

![Şekil 10.2](sekil/sekil2_magaza_m2_ciro.png)
**Şekil 10.2 (T2).** Mağazaların satış sayısı metrekareye göre üç kademede (~96 bin, ~192 bin, ~289 bin satış), kademe
içinde neredeyse sabit. Bu yüzden her kademenin **en küçük** mağazası m² başına en çok ciroyu yapıyor. Eskişehir #9
(352 m²) **1,107 M TL/m²** ile ilk sırada; aynı şehrin #19 mağazası (581 m²) 0,668 M TL/m² ile son sırada.
Metrekare ile m² cirosu arasında korelasyon **r = −0,40**. → 550–600 m² mağazalar alanını en az verimli kullananlar.

![Şekil 10.3](sekil/sekil3_kategori_ciro_kar.png)
**Şekil 10.3 (T1).** Net cironun **%26,6**'sı "ev" kategorisinden geliyor, ama bu kategori en düşük brüt kâr marjlı
ikinci kategori (%26,6). Sebebi tek ürün: `urun_id = 1` tüm satış adedinin **%21,1**'i. Oyuncak ve spor kategorilerinin
marjı en yüksek (%38,5). İade oranı kategoriler arasında çok dar bir aralıkta (%4,39–%4,52), ürün bazında ise en az
1.000 satışlı ürünlerde %1,9 ile %7,5 arasında değişiyor. En yüksek iade oranı `urun_id = 479` (kırtasiye, %7,5).
→ İade incelemesi kategori düzeyinde değil, ürün düzeyinde yapılmalı.

_Not:_ Veri kitteki sentetik üreticiden geliyor. Kademeli mağaza hacmi ve eşit iade oranları büyük olasılıkla üreticinin
kurgusu, gerçek bir perakende deseni olarak sunulmamalı.

---

## 11. Bu sistem nerede kırılır? — Z11

Dört kırılmayı **gerçekten denedik**: yük, Kafka'nın düşmesi, Elasticsearch'ün düşmesi ve toplu iş yazarken S3'ün
düşmesi. Her deney kendi Kafka konusunu ve checkpoint'ini kullandı (`bash is/kirilma_deneyi.sh yuk|kafka|es|s3`).
Sonuçlar her seferinde `is/akis_kontrol.py` ile Kafka'daki gerçeğe karşı satır satır doğrulandı. Kanıtlar
`kanit/kirilma-*.txt` dosyalarında. Beş kırılma noktasını da kod, yapılandırma ya da hesapla bulduk.

**Tablo 11.1 — kırılma noktaları**

| # | Kırılma noktası | Tetikleyen | Belirti: neye bakınca görülür? | Ne yaparsınız? | Durum |
|---|---|---|---|---|---|
| K1 | Akışın işleme tavanı | Olay hızı ≈ 600/s'yi geçer (kartın 10× tepesi 800/s) | Spark ilerleme kaydında okunan satır < gelen mesaj; Kafka tüketici gecikmesi büyür; parti süresi tetik aralığına (30 s) dayanır; uyarı gecikmesi artar | `maxOffsetsPerTrigger` büyütülür (100.000 ile 1000 olay/s'de kuyruk 0, uyarı p95 14,4 s); tüketici gecikmesine alarm | **Denendi** (80, 400, 1000 olay/s + çözüm) |
| K2 | Tek Kafka aracısı (RF=1) | Aracı düşer ya da ağdan kopar | Üretici günlüğünde `FAIL … Connection refused`; akışta bir parti 98,5 s sürer, uyarı gelmez | 3 aracı, RF=3, `min.insync.replicas=2`; üreticide teslim geri çağrısı (uygulandı, K2b) | **Denendi** (62 s kapalı, K2 + K2b) |
| K3 | Servis deposu (tek ES düğümü) | ES düşer | Akış süreci 25 s içinde `URLError` ile çıkar; pano donar; uyarı gecikmesi 120 s'yi aşar | **Uygulandı:** ES'e yazmada 180 s'ye kadar yeniden deneme (K3b: akış çökmedi, görünme p95 93,6 s). Ayrıca gözetmen; ES'i Delta'nın değişiklik akışından ayrı beslemek; ES 3 düğüm | **Denendi + düzeltildi** (63 s kapalı, K3b) |
| K4 | Nesne deposu toplu iş yazarken düşer | S3 (SeaweedFS) kapanır | Hata yok; iş süresi 2,5 katına çıkar (119,4 s) | İş süresi alarmı; uzun kesintide Delta sayesinde yeniden çalıştırmak güvenli | **Denendi** (49 s kapalı) |
| K5 | Üreticinin sessiz kaybı | Kafka, üreticinin mesaj zaman aşımından uzun süre yok | İlk sürümde hiçbir şey: kodda teslim geri çağrısı yoktu. Şimdi bekleyen sayacı büyür, zaman aşımında "TESLİM EDİLEMEDİ" | **Uygulandı:** `on_delivery` ile onay/hata/bekleyen sayacı (K2b: kesintide bekleyen 2.807'ye çıktı, sonra 12.028/12.028 onay). Kalan: diske yazan yerel tampon | Kodda bulundu + **düzeltildi** (K2b) |
| K6 | Tek kopya disk | Kafka ya da S3 diski ölür | Veri kalıcı olarak gider; geri dönüş yok | RF=3, S3'te 3 kopya / silme kodlaması (Tablo 3.2) | Yapılandırmada (RF=1); yıkıcı olduğu için denenmedi |
| K7 | Sıcak Kafka bölümü | Ürün 1 olayların %21'i | Bölüm 1 mesajların %41,5'ini alıyor (her deneyde 1,24–1,25 kat) | 100× ölçekte bileşik anahtar `magaza_id+urun_id` (1,26) ya da tuzlama (§6) | Ölçüldü; 1× ölçekte zararsız |
| K8 | Akış durumunun belleği | 30 dk watermark × yüksek hız | Durum satırı: 1000 olay/s'de 5 dk'da 178.722 satır | RocksDB durum deposu, kümede daha çok bellek | Ölçüldü + hesap (aşağıda) |
| K9 | Sağlık kontrolünün yanlış alarmı | Kapsayıcıda `localhost` IPv6'ya çözülüyor | s3 "unhealthy", Spark ve araçlar hiç başlamadı | Sağlık kontrolünde `127.0.0.1` (README §2) | Kurulumda gerçekten yaşandı |

### 11.1 K1 — Yük: akış nerede yetişemez?

Akış (`--es` ile, iki sorgu) çalışırken üretici 240 s boyunca sabit hızda gönderdi. Akış 330 s sonra kendiliğinden durdu.

**Tablo 11.2 — yük deneyi** (`kanit/kirilma-yuk-{80,400,1000}.txt`)

| | 80 olay/s (kart tepesi) | 400 olay/s (10× ortalama) | 1000 olay/s | **1000 olay/s, parti sınırı 100.000** |
|---|---|---|---|---|
| Kafka'ya gelen mesaj | 19.242 | 96.201 | 240.499 | 240.499 |
| Akışın okuduğu (A1 sorgusu) | 19.242 | 96.201 | **179.032** (≈ 597 mesaj/s) | **240.499** |
| Akış durduğunda okunmamış kuyruk | 0 | 0 | **61.467** | 0 |
| Parti süresi ort. / en çok (A1) | 25,2 / 30,2 s | 23,9 / 30,6 s | 23,9 / 31,6 s | 23,7 / 32,0 s |
| Uyarı gecikmesi p50 / p95 / en çok | 6,8 / 19,7 / 30,0 s | 3,5 / 17,2 / 26,4 s | **23,7 / 80,1 / 84,2 s** | 2,9 / 14,4 / 21,3 s |
| A2 sayılan olay (eksik) | 19.159 (0) | 95.792 (0) | 178.289 (**61.241**, %25,6) | 239.530 (0) |
| A1 stoğu hatalı ürün | 0 / 500 | 0 / 500 | 499 / 500 (yetişmedi) | 0 / 500 |

**Ne gördük?** Parti süresi 80 ile 1000 olay/s arasında **değişmedi** (≈ 24–25 s). Yani süreyi veri miktarı değil,
her partinin sabit işi belirliyor: iki sorgunun her biri Delta'dan stoğu okuyor, `MERGE` yapıyor ve ES'e yazıyor.
Tavanı bizim koyduğumuz sınır çiziyor: parti başına en çok 20.000 mesaj (`maxOffsetsPerTrigger`) ve 30 s tetik →
en çok ≈ 667 mesaj/s. Ölçülen 597 mesaj/s bu tavanın altında. 1000 olay/s'de akış saniyede ≈ 400 mesaj geride
kaldı, kuyruk büyüdü ve uyarı gecikmesi deney boyunca arttı (p95 80 s). Deney uzasaydı 120 s sınırı aşılacaktı.
Bu kayıp değil: mesajlar Kafka'da duruyor, akış yeniden başlarsa kaldığı ofsetten okur. 1000 olay/s'deki "eksik"
satırlar, akış durduğunda henüz okunmamış mesajlar.

**Neye bakınca görülür?** Kafka tüketici gecikmesi (konudaki son ofset − akışın işlediği ofset). Spark'ın
ilerleme kaydında gelen hız (`inputRowsPerSecond`) işlenen hızı (`processedRowsPerSecond`) geçerse ve parti süresi
tetik aralığına yaklaşırsa hat geride kalıyor demektir.

**Gerçek ölçekte:** kartın tepesi (80 olay/s) tavanın ≈ 7 katı altında. 10× ölçekte ortalama (400) yetişiyor ama
tepe saat (800 olay/s) yetişemez. Hesap: (800 − 597) × 3.600 s ≈ 731.000 mesaj, yani bir tepe saatinin sonunda
≈ 20 dk geride kalma. Bu bir hesap, ölçmedik.

**Çözümü denedik:** aynı 1000 olay/s yükünü parti sınırı 100.000 mesajla (`--max-ofset 100000`) tekrarladık
(son sütun). Akış 240.499 mesajın hepsini işledi, doğruluk tam, uyarı p95 14,4 s'ye indi. Parti süresi yine
≈ 24 s: partiye 30.000 mesaj girmesi süreyi uzatmadı. Yeni tavan hesapla ≈ 100.000 / 30 s ≈ 3.300 olay/s, ama bu
hızı ölçmedik; o hızda sabit maliyet yerine veri miktarı belirleyici olabilir. Sınırı tamamen kaldırmak da doğru
değil: uzun bir kesintiden sonra ilk parti bütün birikmiş kuyruğu tek seferde almaya çalışır ve sürücünün
belleğini zorlar. Sınır, tepe hızın birkaç katına göre seçilmeli.

### 11.2 K2 — Kafka düşerse

Akış ve üretici (40 olay/s) çalışırken üreticinin 90. saniyesinde `docker compose stop kafka` verildi.
Kafka 62 s kapalı kaldı, `start` sonrası 25 s içinde sağlıklıydı (`kanit/kirilma-kafka.txt`).

**Tablo 11.3 — K2: Kafka 62 s kapalıyken sonuçlar**

| | Sonuç |
|---|---|
| Üreticinin gönderdiği → Kafka'daki mesaj | 12.000 → 12.028 (28'i kasıtlı tekrar): **kesintide kayıp 0** |
| Üretici ne yaptı? | Mesajları bellekte bekletti. Yalnızca librdkafka günlüğüne 7 `FAIL` satırı yazdı (`Connection refused`, `Failed to resolve 'kafka:29092'`); uygulama hata görmedi |
| Akış ne yaptı? | **Durmadı.** Kafka istemcisi yeniden bağlandı. Kesintiye denk gelen parti 98,5 s sürdü (bu çalıştırmanın ortalaması 15,9 s), sonra yetişti |
| Doğruluk | A2 eksik 0, fazla 0, 107 pencere×mağaza satırının hepsi doğru; A1 stoğu hatalı ürün 0 / 488 |
| Uyarı gecikmesi p50 / p95 / en çok | 6,4 / 29,7 / 40,7 s (sınır 120 s) |

**Yorum:** Kısa bir kesintiyi sistem kendiliğinden atlattı, çünkü iki uçta da tampon var: üretici belleği ve
Kafka'nın ofset tabanlı okuması. Kesinti boyunca uyarı üretilmedi; pano eski veriyi gösterdi. Bu, §6'daki seçimimizle
uyumlu: olay kaydında C (kayıp yok), görünümde A. **Kırılgan taraf üretici (K5):** bekleme bellekte. Kesinti
üreticinin mesaj zaman aşımını geçerse ya da mağaza bilgisayarı yeniden başlarsa bekleyen satışlar kaybolur; ilk
sürümde bu kayıp sessizdi (düzeltme: K2b).
`acks=all` + idempotentlik yalnızca aracıya ulaşan mesajı korur. **Üretimde:** RF=3 ile tek aracının düşmesi kesinti
bile yaratmaz (lider başka aracıya geçer); üreticide `on_delivery` geri çağrısıyla hata sayılır (K2b'de uygulandı)
ve ulaşamayan mesajlar diske yazılır (uygulanmadı).

**K2b — teslim kontrolünü ekleyip yeniden denedik.** Üreticiye `on_delivery` geri çağrısı ekledik: Kafka'nın
onayladığı, hata verdiği ve kuyrukta bekleyen mesajlar sayılıyor; hata ya da kalan mesaj varsa "TESLİM EDİLEMEDİ"
yazılıyor. Veri üreten kısma dokunmadık. Deney aynıydı: Kafka 62 s kapalı, 40 olay/s
(`bash is/kirilma_deneyi.sh kafka b` → `kanit/kirilma-kafka-b*.txt`).

**Tablo 11.4 — K2 ve K2b karşılaştırması**

| | K2 (ilk sürüm) | K2b (teslim kontrolü ile) |
|---|---|---|
| Kesinti üreticide görünüyor mu? | Hayır; yalnızca librdkafka günlüğünde `FAIL` satırları | **Evet:** onay sayacı 3.606'da durdu, bekleyen mesaj 43'ten **2.807'ye** çıktı |
| Kesinti sonrası | — | Bekleyenlerin hepsi gönderildi: 12.000 olay → **12.028 / 12.028 onay**, teslim hatası 0, kuyrukta kalan 0 |
| Akış doğruluğu (A2 eksik / fazla · A1 hatalı ürün) | 0 / 0 · 0 / 488 | 0 / 0 · 0 / 488 |
| Uyarı gecikmesi p95 / en çok | 29,7 / 40,7 s | 31,9 / 42,9 s (görünme gecikmesi 32,4 / 43,4 s; 120 s'yi aşan 0 / 25) |
| Akış karantinası | — | 25 / 25 kirli mesaj, çift yazım 0 |

**Yorum:** 62 s'de kayıp yine yok. Fark şu: kayıp olsaydı artık sessiz olmazdı. Bekleyen sayacı kesintiyi
saniyeler içinde gösteriyor; buna alarm bağlanabilir. Mesaj zaman aşımı (librdkafka varsayılanı 300 s [9]) dolarsa
sayaç "teslim hatası" olarak artar. Kalan risk: bekleme hâlâ bellekte. Süreç ölürse bekleyen satışlar gider;
bunun çözümü diske yazan yerel tampon (uygulanmadı).

### 11.3 K3 — Elasticsearch düşerse

Akış `--es` ile çalışırken ve üretici 40 olay/s gönderirken `docker compose stop elasticsearch` verildi; ES 63 s
kapalı kaldı (`kanit/kirilma-es*.txt`).

**Tablo 11.5 — K3: kesintinin zaman çizelgesi**

| Saat | Ne oldu? |
|---|---|
| 15:17:11 | ES durduruldu |
| 15:17:36 | **Akış çöktü (25 s sonra):** A2'nin `foreachBatch`'i ES'e yazarken `URLError: Temporary failure in name resolution` aldı; betik diğer sorguyu da durdurdu |
| 15:18:31 | ES yeniden sağlıklı |
| 15:20:53 | Akış **aynı checkpoint** ile yeniden başlatıldı (deney betiği üreticinin bitmesini bekledi) → akış 3 dk 17 s kapalı kaldı |

**Tablo 11.6 — K3: doğruluk ve uyarı gecikmesi**

| Doğruluk | Sonuç |
|---|---|
| 1. + 2. çalıştırmanın okuduğu (A1 / A2) | 3.166 + 8.862 = 12.028 / 1.966 + 10.062 = 12.028 = Kafka: **her mesaj tam bir kez** |
| A2 eksik / fazla · A1 stoğu hatalı ürün | 0 / 0 · 0 / 488 |
| **ES ile Delta stoğu farklı ürün** | **0** (Delta 488 ürün, ES 488 belge) |
| Uyarı gecikmesi p50 / p95 / en çok | 47,0 / **208,3** / 210,3 s → **120 s sınırı aşıldı** |

**Yorum:** Veri tarafı sağlam: ES'e yazma Delta'dan önce yapıldığı için (§9) çöken parti hiçbir yere yarım
yazılmadı. Yeniden başlayan akış aynı partiyi aynı `_id`'lerle tekrar yazdı; sonunda ES ve Delta birebir aynı.
**Kırılan şey bağımlılık:** servis deposu düşünce doğruluk kaynağının (Delta) güncellenmesi de durdu ve uyarı
sınırı çiğnendi. ES yalnızca bir görünüm olmasına rağmen bütün hattı durdurabiliyor. **Belirti:** akış sürecinin
çıkması (`HATA a2_w30 … URLError`), panonun güncellenmemesi, uyarı gecikmesinin artması. **Ne yaparsınız:**
(1) akış işini bir gözetmen (Kubernetes, systemd) çökünce yeniden başlatır; ES 63 s'de geri geldiği için kesinti
dakikalarca değil saniyelerce sürerdi. (2) Daha iyisi bağlaşımı koparmak: akış yalnızca Delta'ya yazar, ES'i ayrı
bir iş Delta'nın değişiklik akışından (change data feed) besler. O zaman ES düşse bile stok ve uyarılar Delta'da
güncellenmeye devam eder, ES geri gelince yetişir. (3) Üretimde ES 3 düğüm + 1 kopya olduğu için tek düğümün düşmesi
yazmayı durdurmaz.

**K3b — düzeltip yeniden denedik.** En ucuz çözümü uyguladık: `servis_es.py` ES'e ulaşamayınca hemen hata vermek
yerine 180 s'ye kadar artan aralıklarla (2, 4, 8, 15 s) yeniden deniyor. Parti bu sürede bekliyor; Delta'ya yazma
yine ES'ten sonra. Uyarı tablosuna ES yazımı bittikten sonraki anı gösteren `yazilma_zamani` sütununu ekledik.
Böylece ölçülen gecikme ES beklemesini de içeriyor. Deney aynıydı: ES 63 s kapalı, 40 olay/s
(`bash is/kirilma_deneyi.sh es b` → `kanit/kirilma-es-b*.txt`).

**Tablo 11.7 — K3 ve K3b karşılaştırması**

| | K3 (ilk sürüm) | K3b (yeniden deneme ile) |
|---|---|---|
| Akış süreci | 25 s sonra çöktü, 3 dk 17 s kapalı | **Çökmedi**; 7 yeniden deneme satırı, ES için toplam 73 s bekledi |
| En uzun parti (A1 / A2) | — | 89,5 / 80,2 s, sonra yetişti |
| Kafka'daki mesaj → işlenen | 3.166 + 8.862 = 12.028 (iki çalıştırma) | 12.028 (tek çalıştırma) |
| A2 eksik / fazla · A1 stoğu hatalı ürün | 0 / 0 · 0 / 488 | 0 / 0 · 0 / 488 |
| ES ile Delta stoğu farklı ürün | 0 | 0 (488 / 488) |
| Uyarının görünme gecikmesi p50 / p95 / en çok | 47,0 / **208,3** / 210,3 s | 25,5 / **93,6** / 96,6 s; 120 s'yi aşan **0 / 25** |

**Yorum:** 63 s'lik bir ES kesintisi artık ne doğruluğu ne de uyarı sınırını bozuyor. Bedeli, kesinti boyunca
Delta'nın da beklemesi; bağlaşım küçüldü ama tamamen kopmadı. Kesinti 180 s'yi geçerse akış yine çöker ve K3'teki
duruma döneriz. Bu yüzden (1) gözetmen ve (2) ES'i Delta'dan ayrı besleme önerileri geçerli. Akışın yanında
çalışan karantina sorgusu bu deneyde Kafka'daki 25 kirli mesajın 25'ini yakaladı, çift yazım 0 (§10).

### 11.4 K4 — Toplu iş yazarken S3 düşerse

Toplu iş (`is/toplu_is.py`) olay tablosunu yazıp sayımları bitirdiği anda (`Z10 ham satir` satırı)
`docker compose stop s3` verildi. S3 49 s kapalı kaldı, açıldıktan 12 s sonra sağlıklıydı (`kanit/kirilma-s3*.txt`).

**Tablo 11.8 — K4: S3 49 s kapalıyken toplu iş**

| | Sonuç |
|---|---|
| İş ne yaptı? | **Çökmedi, bekledi.** S3A istemcisi bağlantıyı yeniden denedi; hata satırı basılmadı |
| Uçtan uca süre | **119,4 s** (aynı işin normal süresi 46–53 s; hemen ardından normal çalıştırma 42,0 s) |
| T1 tablosunun commit anı | 12:25:41 UTC, yani S3 geri geldikten sonra: yazma kesinti boyunca bekledi |
| Kesintili çalıştırmanın Delta sürümü (v5) ile normal çalıştırmanınki (v6) | 5 tablonun hepsinde **farklı satır 0** (`versionAsOf` + iki yönlü `exceptAll`, `is/kirilma_s3_surum.py`) |

**Yorum:** Kısa kesinti, S3A istemcisinin yeniden deneme süresi içinde kaldı. İş doğru sonucu yalnızca geç üretti.
Kesinti daha uzun sürseydi iş hata verecekti. Bunu denemedik, ama ne olacağı §5.1'teki Ctrl+C deneyiyle aynı: commit
atılmadığı için tablonun önceki sürümü geçerli kalır, okuyucu yarım veri görmez. İş `overwrite` ile yazdığı için
yeniden çalıştırmak güvenli (idempotent). **Belirti** sessiz: hata yok, yalnızca süre 2,5 katına çıktı. **Ne
yaparsınız:** iş süresine üst sınır alarmı (ör. normal sürenin 2 katı) ve S3 erişilebilirliğine sağlık kontrolü;
üretimde çok kopyalı nesne deposu tek düğüm kesintisini zaten gizler. Çıplak Parquet'te (Delta olmadan) aynı kesinti
iş yarıda çökerse tabloyu boş bırakırdı (§5.1).

### 11.5 Kod ve hesapla bulunanlar

- **K8 — durum belleği:** 30 dk watermark, durumun son 30 dk'nın olaylarını tutması demek. 1000 olay/s'de akış 5 dk
  sonunda 178.722 durum satırı tutuyordu (ölçüldü). Kalıcı durumda 1000 × 1.800 s ≈ 1,8 M satır olur (hesap).
  Kitte durum sürücünün 1 GB'lık JVM belleğinde (`HDFSBackedStateStoreProvider`). Üretimde RocksDB durum deposu
  durumu diske taşır.
- **K6 — tek kopya:** Tablo 3.2. Kitte bir disk hatası ham veriyi, Kafka'daki 7 günlük tamponu ve checkpoint'leri
  birlikte götürür. Bunu denemek için birimi silmek gerekirdi; yıkıcı olduğu için denemedik.
- **K9 — yanlış sağlık kontrolü:** kurulumun ilk gününde yaşadık. Bağımlılık sırası doğruydu, kontrolün kendisi
  yanlıştı. Belirti, çalışan bir servisin "unhealthy" görünmesiydi.

**Hangisi ilk kırılır?** Kart ölçeğinde hiçbiri: 80 olay/s'de bütün sonuçlar doğru, uyarı p95 19,7 s. Ölçek büyüyünce
ilk kırılan **K1** (≈ 600 olay/s). Kırıldığı yerde veri kaybolmuyor, uyarı gecikiyor. En tehlikelisi ise **K6**, çünkü
tek kopyada kayıp kalıcı. Bu yüzden üretime geçişte ilk iş çoğaltma (Tablo 3.2), ikinci iş tüketici gecikmesi alarmı.

---

## 12. Yapay zekâ kullanım beyanı — Z12

**Tablo 12.1 — araç ve kullanım biçimi**

| | |
|---|---|
| Araç | **Claude Code** (Anthropic), VS Code eklentisi; model Claude Opus |
| Nasıl kullanıldı | Terminal ve dosya erişimi olan bir kodlama yardımcısı olarak: komutları çalıştırdı, çıktıları okudu, kod ve rapor metni yazdı |
| Teslim öncesi inceleme | **Claude** (Anthropic, claude.ai), model Claude Opus 5.5 — 9–10 Aralık 2026: projeyi yönergeye karşı denetledi, toplu iş sonuçlarını bağımsız olarak yeniden hesapladı, raporun biçimini ve PDF betiğini yeniden yazdı |

**Tablo 12.2 — adım adım yapay zekâ payı**

| Adım | Yapay zekânın payı | Bizim payımız |
|---|---|---|
| Ödev yönergesinin özetlenmesi, çalışma planı (`PROJE_PLANI.md`) | Plan dosyasını ve kontrol listesini yazdı | Şablon, grup kodu, şube, üye bilgisi; planın onayı |
| Kit kurulumu, ortam sorunu (s3 healthcheck) | Hatanın nedenini buldu, düzeltmeyi önerdi | Docker kurulumu, GitHub deposu, `kanit/ortam.png` |
| Veri profili, sorular (A1, A2, T1, T2) | Profil betiğini yazıp çalıştırdı, soru taslağını önerdi | Soruların seçimi ve onayı |
| Spark işleri (`is/*.py`), analiz betikleri (`analiz/*.py`), kabuk betikleri | Kodun büyük kısmını yazdı ve çalıştırdı | Kodu grup olarak inceledik (ayrıntı Ek D, Tablo D.1) |
| Ölçümler ve deneyler | Çalıştırdı, `kanit/olcumler.csv`'ye işledi | Spark UI ekran görüntüleri (`kanit/spark-ui-*.png`): `BroadcastHashJoin`'li sorguyu Spark UI'da bulup çektik |
| Rapor metni | Taslağın büyük kısmını yazdı | §4 için H1 ders notunu sağladık (Tablo 4.2 ondan); üye değişikliğini ve grup kodu sorusunu biz getirdik; taslağı okuyup düzenledik |
| Son iyileştirmeler (Ek D) | Kodu yazdı, doğrulama deneylerini (K2b, K3b) çalıştırdı | Raporda zayıflık olarak yazılan noktalardan hangilerinin düzeltileceğine biz karar verdik; değişen kodu inceledik |
| Teslim öncesi inceleme ve rapor biçimi | Raporu yönergeyle madde madde karşılaştırdı; üreticiyi grup koduyla yeniden çalıştırıp T1/T2'yi DuckDB ile ayrıca hesapladı (Spark çıktılarıyla fark 0); bulduğu hataları düzeltti (Ek B'de ilk 5 ürünün payı, Tablo 11.1'de K4 süresi, numarasız tablolar); 11 puntoluk yeni sayfa düzenini, kapağı ve içindekileri hazırladı | Düzeltilecek maddeleri biz seçtik; değişiklikleri okuyup onayladık |

İncelediğimiz dosyalar ve yaptığımız değişiklikler tek tek Ek D'de (Tablo D.1).

**Doğrulama kuralı:** Rapordaki her sayı bir komutun çıktısından geliyor ve `kanit/olcumler.csv`'de yöntemiyle
kayıtlı. Yapay zekânın ürettiği hiçbir sayı ölçülmeden rapora girmedi; hesapla bulunan değerler (ör. Z1 hacimleri,
durum boyutu tahmini) "hesap" diye işaretli. Kaynak olarak yalnızca kitin dosyaları, ders yönergesi, H1 ders notu, araçların resmî belgeleri ve KVKK metni
kullanıldı (Kaynakça [1]–[9]).

---

## 13. Katkı beyanı

**Tablo 13.1 — katkı beyanı**

| Üye | Öğrenci no | Katkı | Onay |
|---|---|---|---|
| Berke Gürbüz | G231210390 | Ortam kurulumu (Docker, GitHub deposu); mimari ve omurga şeması (§3), veri profili, senaryo ve soruların seçimi (§2), ölçek ve eşik kararı (§4), biçim, küçük dosya ve Delta deneyleri (§5), bölümleme ve sıcak nokta (§6), watermark kararı ve akış hattı (§8); sunumda slayt 1–4 | Okudum, onaylıyorum |
| Emirhan Çoruh | G231210378 | Toplu hat ve performans kararları (§7), Spark UI incelemesi, servis deposu ve Kibana panosu (§9), kırılma noktaları ve yük deneyi (§11.1); sunumda slayt 5–8 | Okudum, onaylıyorum |
| Tarık Toplu | G231210010 | Bileşen kesinti deneyleri: Kafka, ES, S3 ve iyileştirme sonrası tekrarları (§11.2–11.4), iş bulgusu (§10), özet; sunumda slayt 9–11 | Okudum, onaylıyorum |

---

## Kaynakça

1. S. Kaynak, *BSM 461 Büyük Veriye Giriş — Dönem Projesi · Ödev Yönergesi*, Sakarya Üniversitesi, Bilgisayar Mühendisliği, 2026-2027 Güz.
2. S. Kaynak, *bsm461-proje-kit* (commit `bf6b716`), https://github.com/sumeyyekaynak/bsm461-proje-kit — üretici, senaryo kartı, `docker-compose.yml`.
3. Apache Spark 3.5.3 belgeleri, *Structured Streaming Programming Guide* (watermark, çıktı kipleri, `foreachBatch`, checkpoint), https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html
4. Delta Lake belgeleri, *Table streaming reads and writes* ("Idempotent table writes in foreachBatch": `txnAppId` / `txnVersion`) ve *Table utility commands* (tablo geçmişi, `RESTORE`, `OPTIMIZE`, `VACUUM`), https://docs.delta.io/
5. Apache Kafka 4.0 belgeleri (idempotent üretici, `acks`, `min.insync.replicas`), https://kafka.apache.org/documentation/
6. Elasticsearch 8.15 başvuru belgeleri, https://www.elastic.co/guide/en/elasticsearch/reference/8.15/index.html
7. S. Kaynak, *BSM 461 Büyük Veriye Giriş — Hafta 1 · Ders Notu: Veri Tek Makineye Sığmadığında*, Sakarya Üniversitesi, Bilgisayar Mühendisliği, 2026-2027 Güz. Metinde "H1" diye anılıyor (§2.3 tanım, §3 üç darboğaz, §7 eşik tablosu, §9 CAP ve PACELC, §12 omurga).
8. 6698 sayılı Kişisel Verilerin Korunması Kanunu, md. 4 (Genel ilkeler), Resmî Gazete, 7 Nisan 2016, Sayı 29677.
9. librdkafka yapılandırma belgesi, *CONFIGURATION.md* (`message.timeout.ms`, varsayılan 300.000 ms), https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md

---

## Ek C — Ortam ve Spark UI kanıtları

![Şekil C.1](../kanit/ortam.png)
**Şekil C.1.** `./dogrula.sh --tam` çıktısı (2026-12-03): Kafka yaz/oku, S3 kovaları, DuckDB, Spark → S3, Delta zaman yolculuğu, Spark → Kafka. ES ve MongoDB o an kapalıydı (profilsiz başlatma) (`kanit/ortam.png`, metni `kanit/ortam-dogrula.txt`).

![Şekil C.2](../kanit/spark-ui-jobs.png)
**Şekil C.2.** Spark UI, Jobs sekmesi: toplu hat 119 Spark işi (`kanit/spark-ui-jobs.png`).

![Şekil C.3](../kanit/spark-ui-stage.png)
**Şekil C.3.** Spark UI, Stage 10: 17 görev, görev süreleri 0,3–14 s (`kanit/spark-ui-stage.png`).

![Şekil C.4](../kanit/spark-ui-sql.png){: style="max-height:150mm"}
**Şekil C.4.** Spark UI, SQL sekmesi, T1 sorgusu: `BroadcastExchange` → `BroadcastHashJoin` (`kanit/spark-ui-sql.png`).

---

## Ek D — İncelediğimiz kod ve yaptığımız değişiklikler

**Tablo D.1 — incelediğimiz kod ve yaptığımız değişiklikler** (§12)

| Dosya · bölüm | Ne inceledik? | Ne değiştirdik / düzelttik? | Neden? |
|---|---|---|---|
| `is/servis_es.py` · `_istek()` | ES'e her isteğin nasıl gittiğini, hata olunca ne olduğunu | Bağlantı hatası ya da 429/502/503/504 alınınca hemen çökmek yerine 180 s'ye kadar artan aralıklarla (2, 4, 8, 15 s) yeniden deneme | K3: ES 63 s kapalıyken bütün akış çöktü, uyarı 208 s gecikti |
| `is/akis_satis.py` · `a1_yaz()` | Bir partide yazma sırası: önce ES, sonra Delta; uyarının `txnVersion` ile tek sefer eklenmesi | Uyarı tablosuna `yazilma_zamani` sütunu (ES yazımı bittikten sonraki an) | ES beklenirken `uyari_zamani` gecikmeyi olduğundan küçük gösterirdi; artık görünme gecikmesi ölçülüyor |
| `is/akis_satis.py` · kirli kayıt süzgeci (`temiz_kosul`) | Kirli mesajın yalnızca filtrelenip atıldığını | Ayrı bir `karantina` sorgusu: kirli mesaj ham hâliyle, bölüm/ofset ve nedeniyle `akis_<ad>_karantina` Delta tablosuna | §10'da "eksik bıraktığımız iş" olarak yazmıştık; Kafka saklaması 7 gün olduğu için iz kayboluyordu. A1/A2'ye sütun eklemedik, durum şemaları ve eski checkpoint'ler bozulmasın |
| `araclar/uretici.py` · `akis()` | `produce()`'un yalnızca yerel kuyruğa koyduğunu, teslimin kontrol edilmediğini | `on_delivery` geri çağrısıyla onay / hata / kuyrukta kalan sayacı; hata varsa "TESLİM EDİLEMEDİ" uyarısı; son `flush` 10 → 60 s | K5: uzun Kafka kesintisinde kayıp sessiz kalırdı. Veri üreten kısma dokunmadık (aynı tohum, aynı olaylar) |
| `is/akis_kontrol.py` | Kafka'daki "gerçek" ile akış çıktısını nasıl karşılaştırdığını | Görünme gecikmesi (p50/p95/en çok, 120 s'yi aşan sayısı) ve karantina = Kafka'daki kirli mesaj kontrolü | Yeni iki özelliğin ölçülebilmesi için |
| `is/kirilma_deneyi.sh` · `kafka`, `es` | Deneyin adımları ve kanıt dosyaları | Ek parametre (`es b`): yeni deney eski kanıtın üzerine yazmıyor; yeniden deneme ve teslim satırları kanıta ekleniyor | İlk deneylerin kanıtı (K2, K3) karşılaştırma için korunsun |

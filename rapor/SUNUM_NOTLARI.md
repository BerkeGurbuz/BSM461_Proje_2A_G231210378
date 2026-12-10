# Sunum notları ve soru-cevap — G231210378

Sunum 10 dakika, ardından 2 dakika soru. Her slayt yaklaşık 50 saniye. Bölüşüm önerisi:
**Berke slayt 1–4 · Emirhan 5–8 · Tarık 9–11.**
Sayıların hepsi raporda ve `kanit/olcumler.csv` dosyasında var. Sunumda yalnızca slayttaki sayıları söyleyin.

---

## Slayt notları

**1 · Kapak ve omurga şeması (Berke).** Önce slaytın üstündeki proje adını ve ekibi tek cümleyle tanıtın ("Biz G231210378, mağaza zinciri için gerçek zamanlı satış ve stok takibi kurduk"). Sonra şemayı soldan sağa anlatın:
- Mağaza olayı Kafka'ya gelir; Spark akış işi 30 saniyede bir stoğu ve ciroyu günceller.
- Sonuç iki yere yazılır: Delta (doğruluk kaynağı) ve Elasticsearch (hızlı sorgu). Kibana ES'ten okur.
- Alt yol: ham olaylar S3'te durur, gecelik Spark işi bunları Delta'ya işler.
- Daire içindeki numaralar garanti tablosunun satırlarıdır. "Her okun bir garantisi var" cümlesini söyleyin.

**2 · Senaryo ve sorular (Berke).** Kartın iki zor koşulu: uyarı en geç 120 saniyede çıkmalı, ama olayların %1'i
30 dakikaya kadar geç geliyor. Soruları verimizden seçtik. Ürün 1 olayların %21'ini oluşturuyor; satışlar cuma ve
cumartesi akşamı tepe yapıyor.

**3 · Karar 1: watermark (Berke).** Çelişki şu: watermark kısa olursa geç gelen olaylar sayılmaz, uzun olursa sonuç
geç çıkar sanılır. Çözümümüz 30 dk watermark ile `update` kipi; sonuç her partide güncelleniyor, watermark'ın dolmasını
beklemiyor. Aynı akışta üç seçeneği yarıştırdık:

| Seçenek | Sonuç |
|---|---|
| 2 dk watermark | %0,83 olay kayboldu (sınırın 8 katı) |
| 30 dk watermark | kayıp 0 |
| Tekrar ayıklamasız | 122.607 TL fazla ciro |

Bunlara rağmen uyarılar p95 26,5 saniyede çıktı.

**4 · Karar 2: Delta ve tam bir kez (Berke).**
- Yazmanın ortasında Ctrl+C: çıplak Parquet tablonun bütün verisi gitti, Delta tablo bozulmadı.
- Akışı durdurup aynı checkpoint ile yeniden başlattık: 14.433 mesajın hepsi tam bir kez işlendi.
- Neden çalıştığı: checkpoint ofsetleri ve durumu tutuyor; çıktı MERGE (mutlak değer) ve `txnVersion` ile yazılıyor.

**5 · Toplu hat (Emirhan).**
- 3 M olay 46–53 saniyede işleniyor. Önce 6.029 kirli kayıt karantinaya ayrılıyor, sonra 5.928 tekrar ayıklanıyor.
  Ayıklamasaydık ciro 20,78 M TL fazla görünürdü.
- Üç hızlandırma ve ölçülen kazançları: broadcast join 2,08×, 8 shuffle bölümü 1,67×, tarih budaması 1,50×.
- `explain` çıktısında `BroadcastHashJoin` ve tek `Exchange` görülüyor.

**6 · Pano (Emirhan).** Panoda dört akış paneli (A1, A2) ve iki toplu panel (T1, T2) var. Canlı gösterim yaparsanız
akışı ve üreticiyi sunumdan 5 dakika önce başlatın. Eksi stok görünürse: üretici stoğa bakmadan satış üretiyor. Biz
stoğu 0'a kırpmıyoruz, çünkü gerçek hayatta eksi stok sayım hatası demek ve görünmesi gerekir.

**7 · Kırılma noktaları (Emirhan).** Dört kırılma noktasını gerçekten denedik. Her biri için tabloda üç şey var:
belirti, neye bakılacağı, ne yapılacağı.

**8 · Yük (Emirhan).**
- 1000 olay/s'de akış saniyede yaklaşık 600 mesajda tıkandı. Sebep işlemci değil, parti başına 20.000 mesaj sınırı.
- Sınırı 100.000'e çıkarınca aynı yükün hepsi işlendi; uyarılar p95 14,4 saniyede çıktı.

**9 · Bileşen düşerse (Tarık).**
- Kafka 62 saniye kapalı: kayıp olmadı. Teslim sayacı ekleyip tekrarladık (K2b): kesinti artık görünüyor (bekleyen
  2.807), sonra 12.028 / 12.028 onay.
- ES kapalı: ilk sürümde akış çöktü, uyarılar 208 saniye gecikti. Yeniden deneme ekleyip tekrarladık (K3b): akış
  çökmedi, uyarılar p95 93,6 saniyede göründü, 120 saniyeyi aşan uyarı olmadı.
- S3 kapalı: toplu iş bekledi ve doğru bitti.

**10 · İş bulgusu (Tarık).** Cuma 19:00 cirosu pazartesi 09:00'un yaklaşık 8 katı; 18:00–21:00 arası günlük cironun
%30,4'ü. Öneri: personeli ve stok yenilemeyi buna göre planlamak. Veri sentetik olduğu için desen üreticinin kurgusu
olabilir; bunu kendiniz söyleyin.

**11 · Özet (Tarık).** Kartın bütün koşulları ölçüldü ve sağlandı. İlk kırılan nokta akış tavanıydı (bir ayarla
aşıldı); en tehlikelisi tek kopya.

---

## Hocanın sorabileceği sorular

### Mimari ve ölçek

**Bu veri için Spark/Kafka gerçekten gerekli mi?**
Hacim için gerekli değil. Yılda 194,6 GB ham JSON, Parquet ile 13,6 GB; H1 tablosunda bu "hâlâ tek makine" satırı
(rapor Tablo 4.2). Kafka'yı tamponlama ve yeniden oynatma garantisi için, Delta'yı atomik yazma ve sürüm için
kullandık. 10 kat ölçekte H1 "ölçün, karar verin" diyor; 100 kat ölçekte dağıtık sistem şart.

**Ortalamaya mı tepeye mi göre boyutlandırdınız?**
İkisi farklı karar. Akış yolu tepeye göre boyutlandırıldı: uyarı 120 saniyede çıkmalı ve tepe saat bir saat sürüyor;
ortalamaya göre kurulmuş bir hat o saat boyunca geride kalır. Depolama ise ortalamaya göre, çünkü diskteki hacim
birikimli.

**Neden JSON değil Parquet + zstd?**
Ölçtük: zstd ile veri JSON'un 1/14,3'üne iniyor, sorgu 1,96 saniyeden 0,31 saniyeye düşüyor. zstd, gzip'ten %12
daha küçük ve sorgusu onunla aynı düzeyde; snappy (Spark'ın varsayılanı) ise zstd'den 1,6 kat büyük.

### Kafka ve akış

**Kafka konusunda neden 3 bölüm, neden anahtar `urun_id`?**
Aynı ürünün olayları aynı bölüme düşüyor; böylece stok hesabında sıra korunuyor. 3 bölüm üç paralel okuma sağlıyor.
En dolu bölüm ortalamanın 1,24 katı. `siparis_id` anahtar olsaydı aynı ürünün olayları farklı bölümlere dağılır,
sıra bozulurdu.

**Watermark 30 dakikaysa uyarı nasıl 120 saniyede çıkıyor?**
`update` kipi sayesinde. Bu kipte sonuç her partide (30 saniyede bir) yazılıyor. Watermark yalnızca durumun ne zaman
silineceğini belirliyor. Bedeli bellek: 30 dakikalık durum tutuluyor.

**Tekrar eden olayı nasıl ayıklıyorsunuz?**
`siparis_id` ve `olay_zamani` ile, watermark içinde `dropDuplicates`. Anahtarda zaman olduğu için durum watermark
geçince siliniyor; sınırsız büyümüyor.

**"Tam bir kez" nasıl sağlanıyor?**
Üç parçayla:
1. Checkpoint Kafka ofsetlerini ve durumu tutuyor.
2. Stok ve ciro MERGE ile mutlak değer olarak yazılıyor; aynı parti iki kez yazılsa sonuç değişmiyor.
3. Uyarılar Delta'ya `txnAppId`/`txnVersion` = parti numarasıyla ekleniyor; tekrar oynatılan parti atlanıyor.

D3 deneyinde eksik ve fazla olay 0 çıktı.

### Depolama ve toplu iş

**Ctrl+C deneyinde Parquet neden veri kaybetti?**
Overwrite önce eski dosyaları siliyor, sonra yenilerini yazıyor; arada kesilirse tablo boş kalıyor. Delta'da ise yazma
ancak günlüğe commit dosyası eklenince görünür oluyor. Kesinti olursa eski sürüm geçerli kalıyor.

**Sıcak anahtar sorunu var mı?**
Var: ürün 1 olayların %21'i. Toplu işte broadcast join kullandığımız için shuffle yok, sorun oluşmuyor. Gruplamada
tuzlama denedik: en dolu bölümün ortalamaya oranı 1,98'den 1,42'ye indi.

**Küçük dosya sorunu?**
Akış her 30 saniyede yeni dosya yazıyor. Uyarı tablosunda 53 küçük dosya birikti; OPTIMIZE bunları tek dosyada
birleştirdi ve okuma 0,26 saniyeden 0,18 saniyeye indi. Üretimde OPTIMIZE gece çalışan bir iş olur.

### Servis deposu ve tutarlılık

**Neden Elasticsearch, neden MongoDB değil?**
Dört sorgunun üçü filtre, sıralama ya da toplama; Kibana da doğrudan ES'ten okuyor. Ölçülen p99 ≤ 9,5 ms, kart sınırı
2000 ms. Belgeler gömülü model: ES'te join olmadığı için kategori ve şehir bilgisi belgenin içinde.

**CAP'te hangi tarafı seçtiniz?**
İkiye ayırdık:
- **Olay kaydında C (PC/EC):** kaybolan bir satış stoğu kalıcı olarak bozar.
- **Pano ve stok görünümünde A (PA/EL):** birkaç dakika eski bir pano kendiliğinden düzelir.

**ES ile Delta ayrışabilir mi?**
Parti içinde önce ES'e, sonra Delta'ya yazıyoruz. ES hata verirse parti başarısız sayılıyor ve yeniden oynatılıyor.
Belge kimliği iş anahtarı olduğu için aynı belge üzerine yazılıyor. K3'te ES = Delta, 488/488 çıktı.

### Kırılma deneyleri

**1000 olay/s'de neden tıkandı, işlemci mi yetmedi?**
Hayır. Parti süresi yükten bağımsız olarak yaklaşık 24 saniye çıktı; işin çoğu sabit maliyet (Delta MERGE ve ES
yazımı). Tavanı 20.000 mesaj/parti ÷ 30 s ≈ 667 mesaj/s sınırı koyuyordu; ölçülen 597/s. Sınırı 100.000 yapınca
aynı yük eksiksiz işlendi.

**Kafka düşünce veri kaybolmadı mı?**
62 saniyelik kesintide kayıp olmadı: üretici mesajları bellekte bekletti. İlk sürümde üretici mesajın teslim edilip
edilmediğini kontrol etmiyordu, yani uzun bir kesintide kayıp sessiz olurdu. Teslim kontrolü (`on_delivery`) ekleyip
deneyi tekrarladık (K2b): kesinti boyunca onay sayacı 3.606'da durdu, bekleyen mesaj 2.807'ye çıktı; Kafka dönünce
hepsi gitti: 12.028 / 12.028 onay, teslim hatası 0, kuyrukta kalan 0. Akışta eksik 0, fazla 0. Kalan risk: bekleme
hâlâ bellekte; süreç ölürse bekleyenler gider (çözüm diske tampon, uygulamadık).

**ES düşünce ne oldu?**
İlk sürümde akış 25 saniyede çöktü ve uyarılar 208 saniye gecikti. ES'e yazmaya 180 saniyeye kadar yeniden deneme
ekledik ve aynı deneyi tekrarladık (K3b): akış çökmedi, ES'i toplam 73 saniye bekledi, uyarılar p95 93,6 saniyede
göründü (25 uyarının hiçbiri 120 saniyeyi aşmadı), ES = Delta. Sınırı: kesinti 180 saniyeyi geçerse akış yine çöker.
Kalıcı çözüm ES'i Delta'dan ayrı bir işle beslemek.

**ES beklerken uyarı gecikmesini nasıl ölçtünüz?**
Uyarı zamanı ES'e yazmadan önce alınıyordu; beklemeyi göstermezdi. Delta'ya yazılma anını (`yazilma_zamani`) ekledik.
Delta'ya yazma ES bittikten sonra yapıldığı için bu süre beklemeyi de içeriyor.

**Akışta bozuk mesajlar ne oluyor?**
İlk sürümde filtrelenip atılıyordu. Şimdi ham hâliyle ve nedeniyle `akis_<ad>_karantina` Delta tablosuna yazılıyor.
Kontrol betiği karantinadaki satır sayısını Kafka'daki kirli mesaj sayısıyla karşılaştırıyor: K3b'de 25 / 25, çift
yazım 0. K2b'de de 25 / 25, çift yazım 0.

### Süreç

**Yapay zekâyı nasıl kullandınız?**
Rapor §12'de yazıyor. Kodun ve metnin büyük kısmını Claude Code yazdı ve çalıştırdı. Biz şunları yaptık: kurulum,
soruların seçimi, Spark UI ekran görüntüleri, H1 eşik tablosu, kodun ve raporun incelenmesi. Kural şuydu: ölçülmemiş
hiçbir sayı rapora girmedi; her sayı `kanit/olcumler.csv`'de yöntemiyle kayıtlı.

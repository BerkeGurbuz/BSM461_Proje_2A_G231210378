# -*- coding: utf-8 -*-
"""TOPLU HAT — G231210378 · satış şablonu (Z5, Z10).   Kit iskeletinden yeniden yazıldı.

  docker compose exec -T spark spark-submit is/toplu_is.py 2>&1 | tee kanit/toplu-is.txt
  docker compose exec spark spark-submit is/toplu_is.py --ui-bekle 300   # Spark UI 5 dk açık kalsın

Akış:
  ham JSON (s3a://ham/satis/, elle şema)
    → temizleme: kirli kayıt → karantina tablosu; tekrar → siparis_id ile ayıklanır
    → olay tablosu: Delta + zstd, tarih bölümlü                      s3a://tablolar/satis_olaylar
    → T1: ürün ve kategori bazında satış / iade / iade oranı / brüt kâr  (urunler.csv ile join)
    → T2: gün × saat deseni ve mağaza başına m² cirosu                   (magazalar.csv ile join)
    → sonuç tabloları: s3a://tablolar/t1_urun, t1_kategori, t2_gun_saat, t2_magaza
    → explain(formatted) → kanit/explain-1.txt
Her ölçüm "OLCUM|ad|deger|birim|tekrar|not" satırı basar.
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--explain", default="/kit/kanit/explain-1.txt")
ap.add_argument("--ui-bekle", type=int, default=0, help="iş bitince Spark UI'yi kaç saniye açık tut")
a = ap.parse_args()

spark = (SparkSession.builder.appName("toplu-satis")
         .config("spark.sql.session.timeZone", "Europe/Istanbul")      # T2 saat deseni TR saatiyle
         .config("spark.sql.parquet.compression.codec", "zstd")        # Z2 kararı (kanit/bicim-olcum.txt)
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

HAM = "s3a://ham/satis/"
BOYUT = "s3a://ham/boyut/satis/"
TAB = "s3a://tablolar/"


def olcum(ad, deger, birim, tekrar=1, not_=""):
    print(f"OLCUM|{ad}|{deger}|{birim}|{tekrar}|{not_}", flush=True)


def oku(ad):
    return spark.read.format("delta").load(TAB + ad)


# ── 1. Ham veri, elle şemayla (Z2: çıkarım tüm veriyi bir kez fazladan okur) ──
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()), T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()), T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()), T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
])
t0 = time.time()
ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_zamani")))
n_ham = ham.count()

# ── 2. Temizleme (Z10) ──
# Karar: kirli kaydı atmıyoruz, KARANTİNAYA alıyoruz. Toplamlara etkisi küçük (%0,2), ama hangi kaynağın
# bozuk veri ürettiğini sonradan incelemek ve gerekirse düzeltip geri yüklemek için kayıt saklanmalı.
# Düzeltmiyoruz: eksik adet / urun_id / tur tahmin edilemez; tahmin uydurma veri olurdu.
ZORUNLU = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
kirli_kosul = F.lit(False)
for s in ZORUNLU:
    kirli_kosul = kirli_kosul | F.col(s).isNull()
kirli_kosul = kirli_kosul | ~F.col("tur").isin("satis", "iade", "stok_girisi") | (F.col("adet") <= 0)

kirli = ham.filter(kirli_kosul).withColumn(
    "karantina_nedeni", F.concat_ws(",", *[F.when(F.col(s).isNull(), F.lit(f"{s}_yok")) for s in ZORUNLU]))
gecerli = ham.filter(~kirli_kosul)
# Tekrar: aynı siparis_id = aynı olay (veri profili: tekrar eden siparis_id'lerin içeriği birebir aynı).
# Ayıklanmazsa satış adedi, ciro ve stok çift sayılır (idempotentlik — ölçümü aşağıda).
temiz = gecerli.dropDuplicates(["siparis_id"])

t = time.time()
kirli.write.format("delta").mode("overwrite").save(TAB + "satis_karantina")
(temiz.repartition("tarih")                       # Z4: her gün tek dosya → küçük dosya yok
      .write.format("delta").mode("overwrite").partitionBy("tarih").save(TAB + "satis_olaylar"))
olcum("Z5 temizleme + Delta yazma suresi", f"{time.time()-t:.1f}", "s", 1, "karantina + olay tablosu")

n_kirli = oku("satis_karantina").count()
olaylar = oku("satis_olaylar")
n_temiz = olaylar.count()
olcum("Z10 ham satir", n_ham, "satir")
olcum("Z10 karantinaya alinan kirli kayit", n_kirli, "satir", 1, f"%{100*n_kirli/n_ham:.3f}")
olcum("Z10 ayiklanan tekrar (siparis_id)", n_ham - n_kirli - n_temiz, "satir", 1, "dropDuplicates(siparis_id)")
olcum("Z10 temiz olay", n_temiz, "satir")
print("── karantina nedenleri ──")
oku("satis_karantina").groupBy("karantina_nedeni").count().orderBy(F.desc("count")).show(truncate=False)

# ── 3. Boyut tabloları ──
urunler = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "magazalar.csv")

# ── 4. T1 — ürün ve kategori: satış, iade, iade oranı, net ciro, brüt kâr ──
# İade, satışın tersine kayıt: net ciro ve brüt kârdan düşülür.
isaret = F.when(F.col("tur") == "satis", 1).otherwise(-1)


def t1(df, anahtar):
    return (df.filter(F.col("tur").isin("satis", "iade"))
              .join(urunler, "urun_id")            # urunler 500 satır → broadcast hash join beklenir (explain)
              .groupBy(*anahtar)
              .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
                   F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
                   F.round(F.sum(isaret * F.col("adet") * F.col("birim_fiyat")), 2).alias("net_ciro"),
                   F.round(F.sum(isaret * F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet"))), 2)
                    .alias("brut_kar"))
              .withColumn("iade_orani", F.round(F.col("iade_adet") / F.col("satis_adet"), 4)))


t1_urun = t1(olaylar, ["urun_id", "kategori", "marka"])
t1_kategori = t1(olaylar, ["kategori"])

# explain: raporda satır satır yorumlanacak plan (Z5)
plan = spark._jvm.PythonSQLUtils.explainString(t1_kategori._jdf.queryExecution(), "formatted")
with open(a.explain, "w", encoding="utf-8") as f:
    f.write("# T1 kategori sorgusu — explain(mode='formatted') · is/toplu_is.py\n\n" + plan)
print(f"explain yazıldı: {a.explain}")

t = time.time()
t1_urun.write.format("delta").mode("overwrite").save(TAB + "t1_urun")
t1_kategori.write.format("delta").mode("overwrite").save(TAB + "t1_kategori")
olcum("Z5 T1 hesap+yazma suresi", f"{time.time()-t:.1f}", "s", 1, "urun + kategori tablolari")

# Tekrarlar ayıklanmasaydı sonuç ne kadar şişerdi? (Z3 idempotentlik, ölçüm)
yanlis = t1(gecerli, ["kategori"]).agg(F.sum("satis_adet").alias("a"), F.sum("net_ciro").alias("c")).first()
dogru = oku("t1_kategori").agg(F.sum("satis_adet").alias("a"), F.sum("net_ciro").alias("c")).first()
olcum("Z3 tekrar ayiklanmasaydi satis adedi fazlasi", yanlis["a"] - dogru["a"], "adet", 1,
      f"ayiklanmis {dogru['a']} / ayiklanmamis {yanlis['a']}")
olcum("Z3 tekrar ayiklanmasaydi net ciro fazlasi", f"{yanlis['c'] - dogru['c']:.2f}", "TL", 1,
      f"%{100*(yanlis['c'] - dogru['c'])/dogru['c']:.3f}")

# ── 5. T2 — gün × saat deseni ve mağaza başına m² cirosu ──
satislar = olaylar.filter(F.col("tur") == "satis")
gun_sayisi = satislar.groupBy(F.dayofweek("olay_zamani").alias("gun_no")).agg(
    F.countDistinct("tarih").alias("gun_sayisi"))
t2_gun_saat = (satislar
               .groupBy(F.dayofweek("olay_zamani").alias("gun_no"),          # 1 = pazar … 7 = cumartesi
                        F.date_format("olay_zamani", "EEEE").alias("gun"),
                        F.hour("olay_zamani").alias("saat"))
               .agg(F.count("*").alias("satis_sayisi"),
                    F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("ciro"))
               .join(gun_sayisi, "gun_no")
               .withColumn("ort_gunluk_ciro", F.round(F.col("ciro") / F.col("gun_sayisi"), 2)))

t2_magaza = (satislar.join(magazalar, "magaza_id")
             .groupBy("magaza_id", "sehir", "metrekare")
             .agg(F.count("*").alias("satis_sayisi"),
                  F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("ciro"))
             .withColumn("ciro_m2", F.round(F.col("ciro") / F.col("metrekare"), 2)))

t = time.time()
t2_gun_saat.write.format("delta").mode("overwrite").save(TAB + "t2_gun_saat")
t2_magaza.write.format("delta").mode("overwrite").save(TAB + "t2_magaza")
olcum("Z5 T2 hesap+yazma suresi", f"{time.time()-t:.1f}", "s", 1, "gun_saat + magaza tablolari")
olcum("Z5 toplu is toplam suresi", f"{time.time()-t0:.1f}", "s", 1, "okuma -> temizleme -> 6 Delta tablosu")

print("\n── T1: kategori bazında (net ciroya göre) ──")
oku("t1_kategori").orderBy(F.desc("net_ciro")).show(truncate=False)
print("── T1: en çok satan 5 ürün ──")
oku("t1_urun").orderBy(F.desc("satis_adet")).show(5, truncate=False)
print("── T1: iade oranı en yüksek 5 ürün (en az 1000 adet satış) ──")
oku("t1_urun").filter("satis_adet >= 1000").orderBy(F.desc("iade_orani")).show(5, truncate=False)
print("── T2: m² başına ciro — en yüksek 5 / en düşük 5 mağaza ──")
oku("t2_magaza").orderBy(F.desc("ciro_m2")).show(5, truncate=False)
oku("t2_magaza").orderBy("ciro_m2").show(5, truncate=False)
print("── T2: şehir bazında m² cirosu ──")
oku("t2_magaza").groupBy("sehir").agg(F.sum("ciro").alias("ciro"), F.sum("metrekare").alias("m2")) \
    .withColumn("ciro_m2", F.round(F.col("ciro") / F.col("m2"), 2)).orderBy(F.desc("ciro_m2")).show(truncate=False)
print("── T2: en yoğun 5 gün×saat dilimi (ortalama günlük ciro) ──")
oku("t2_gun_saat").orderBy(F.desc("ort_gunluk_ciro")).show(5, truncate=False)

# Küçük sonuç tabloları (en çok 500 satır) grafik için CSV'ye: analiz/grafikler.py okur
import csv, os   # spark imajında pandas yok → csv modülü
os.makedirs("/kit/analiz/sonuc", exist_ok=True)
for ad in ["t1_kategori", "t1_urun", "t2_gun_saat", "t2_magaza"]:
    df = oku(ad)
    with open(f"/kit/analiz/sonuc/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(df.columns); w.writerows(df.collect())
print("sonuç CSV'leri: analiz/sonuc/")

if a.ui_bekle:
    print(f"Spark UI http://localhost:4040 — {a.ui_bekle} s açık kalacak (ekran görüntüsü için)", flush=True)
    time.sleep(a.ui_bekle)
spark.stop()

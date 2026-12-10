# -*- coding: utf-8 -*-
"""Adım 8 — Z5 performans kararları: ÖNCE / SONRA ölçümü (ısınma + 3 tekrar, ortalama).

  docker compose exec -T spark spark-submit is/performans.py 2>&1 | tee kanit/performans.txt

Girdi: is/toplu_is.py'nin yazdığı s3a://tablolar/satis_olaylar (Delta, tarih bölümlü) + urunler.csv.
Ölçülen kararlar (hepsi T1 sorgusu üzerinde; sonuç "noop" yazıcıyla tamamen hesaplatılır):
  K1  join stratejisi     : sort-merge join (broadcast kapalı)  vs  broadcast hash join
  K2  shuffle bölüm sayısı: 200 (Spark varsayılanı, AQE kapalı)  vs  8 (spark-defaults.conf)
  K3  bölüm budama        : tarih filtresi olmadan tüm tablo  vs  tarih = son gün (partition pruning)
"""
import time
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("performans").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
TEKRAR = 3

olaylar = spark.read.format("delta").load("s3a://tablolar/satis_olaylar")
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")


def olcum(ad, deger, birim, tekrar=1, not_=""):
    print(f"OLCUM|{ad}|{deger}|{birim}|{tekrar}|{not_}", flush=True)


def t1(df):
    isaret = F.when(F.col("tur") == "satis", 1).otherwise(-1)
    return (df.filter(F.col("tur").isin("satis", "iade")).join(urunler, "urun_id")
              .groupBy("urun_id", "kategori")
              .agg(F.sum(isaret * F.col("adet") * F.col("birim_fiyat")).alias("net_ciro")))


def calistir(df):
    df.write.format("noop").mode("overwrite").save()


def tekrarla(ad, kur, not_=""):
    """kur(): sorguyu kuran fonksiyon (ayarlar çağrıdan önce verilir)."""
    calistir(kur())                                       # ısınma
    s = []
    for _ in range(TEKRAR):
        t = time.time(); calistir(kur()); s.append(time.time() - t)
    ort = sum(s) / len(s)
    olcum(ad, f"{ort:.2f}", "s", TEKRAR, (not_ + "; " if not_ else "") + "tekrarlar: " + " / ".join(f"{x:.2f}" for x in s))
    return ort


def plan_ozet(df):
    import re
    p = spark._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), "simple")
    join = [ad for ad in ("BroadcastHashJoin", "SortMergeJoin") if ad in p]
    pf = re.findall(r"PartitionFilters: \[([^\]]*)\]", p)
    return f"{join} PartitionFilters={pf}"


spark.range(1000).count()   # JVM ısınması

# ── K1: join stratejisi ──
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
print("K1 önce plan:", plan_ozet(t1(olaylar)))
once = tekrarla("Z5 K1 T1 sort-merge join (broadcast kapali)", lambda: t1(olaylar))
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
print("K1 sonra plan:", plan_ozet(t1(olaylar)))
sonra = tekrarla("Z5 K1 T1 broadcast hash join", lambda: t1(olaylar))
olcum("Z5 K1 hizlanma (SMJ / broadcast)", f"{once/sonra:.2f}", "kat")

# ── K2: shuffle bölüm sayısı ── (AQE bölümleri birleştirebildiği için farkı görmek üzere kapatılır)
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", "200")
once = tekrarla("Z5 K2 T1 shuffle.partitions=200 (AQE kapali)", lambda: t1(olaylar))
spark.conf.set("spark.sql.shuffle.partitions", "8")
sonra = tekrarla("Z5 K2 T1 shuffle.partitions=8 (AQE kapali)", lambda: t1(olaylar))
olcum("Z5 K2 hizlanma (200 / 8 bolum)", f"{once/sonra:.2f}", "kat", 1, "16 cekirdek local[*]")
spark.conf.set("spark.sql.adaptive.enabled", "true")

# ── K3: bölüm budama (tarih) ──
son_gun = olaylar.agg(F.max("tarih")).first()[0]
filtreli = lambda: t1(olaylar.filter(F.col("tarih") == F.lit(son_gun)))
print("K3 plan:", plan_ozet(filtreli()))
olcum("Z5 K3 okunan veri dosyasi - tum tablo", len(olaylar.inputFiles()), "dosya")
olcum("Z5 K3 okunan veri dosyasi - tarih filtresi", len(olaylar.filter(F.col("tarih") == F.lit(son_gun)).inputFiles()),
      "dosya", 1, "Delta bolum budama")
once = tekrarla("Z5 K3 T1 tum tablo (14 gun)", lambda: t1(olaylar))
sonra = tekrarla("Z5 K3 T1 tarih filtresi (1 gun, bolum budama)", filtreli, f"tarih = {son_gun}")
olcum("Z5 K3 hizlanma (14 gun / 1 gun)", f"{once/sonra:.2f}", "kat")

spark.stop()

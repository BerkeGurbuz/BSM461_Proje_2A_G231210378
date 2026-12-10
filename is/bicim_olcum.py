# -*- coding: utf-8 -*-
"""Adım 6 — Z2 (dosya biçimi) ve Z4 (nesne deposu) ölçümleri.

  docker compose exec spark spark-submit is/bicim_olcum.py 2>&1 | tee kanit/bicim-olcum.txt

Ölçer:
  1. Şema çıkarımı ile elle verilen şemanın JSON okuma süresi (H2)
  2. JSON → Parquet: snappy / zstd / gzip — boyut, yazma süresi, dosya sayısı
  3. Aynı sorgunun JSON ve üç Parquet üzerinde süresi (ısınma + 3 tekrar, ortalama)
  4. Küçük dosya problemi: partitionBy("tarih") düz yazma vs repartition("tarih") ile yazma (Z4)
Her ölçüm "OLCUM|" ile başlayan bir satır basar; kanit/olcumler.csv'ye bu satırlardan aktarılır.
"""
import time
from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("bicim-olcum").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()

HAM = "s3a://ham/satis/"
HEDEF = "s3a://islenmis/bicim/"
TEKRAR = 3

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.LongType()),
    T.StructField("urun_id", T.LongType()),
    T.StructField("adet", T.LongType()),
    T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
])


def olcum(ad, deger, birim, tekrar=1, not_=""):
    print(f"OLCUM|{ad}|{deger}|{birim}|{tekrar}|{not_}", flush=True)


def boyut(yol):
    """S3'teki bir klasörün toplam bayt ve dosya sayısı (_delta_log/_SUCCESS dahil değil)."""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    it = fs.listFiles(p, True)
    toplam, n = 0, 0
    while it.hasNext():
        f = it.next()
        ad = f.getPath().getName()
        if ad.startswith("_") or ad.startswith("."):
            continue
        toplam += f.getLen(); n += 1
    return toplam, n


def sure(f):
    t = time.time(); f(); return time.time() - t


def sorgu(df):
    # Aynı sorgu her biçimde: iadeleri ürüne göre topla (filtre + 2 sütun + groupBy)
    return (df.filter(F.col("tur") == "iade").groupBy("urun_id")
              .agg(F.sum("adet").alias("iade_adet")).count())


def tekrarla(ad, f):
    f()                                    # ısınma (sonuç sayılmaz)
    s = [sure(f) for _ in range(TEKRAR)]
    ort = sum(s) / len(s)
    olcum(ad, f"{ort:.2f}", "s", TEKRAR, "tekrarlar: " + " / ".join(f"{x:.2f}" for x in s))
    return ort


# ── 0. Isınma: JVM/S3A bağlantısı (ilk iş JIT maliyetini taşır, ölçüme katılmaz) ──
spark.range(1000).count()

# ── 1. Ham JSON boyutu ve şema çıkarımı vs elle şema ──
json_bayt, json_dosya = boyut(HAM)
olcum("Z2 ham JSON toplam boyut", f"{json_bayt/1e6:.1f}", "MB", 1, f"{json_dosya} dosya")
olcum("Z2 JSON okuma - sema cikarimi (inferSchema)", f"{sure(lambda: spark.read.json(HAM).count()):.2f}", "s", 1,
      "tum veri sema icin bir kez fazladan okunur")
olcum("Z2 JSON okuma - elle sema", f"{sure(lambda: spark.read.schema(SEMA).json(HAM).count()):.2f}", "s", 1, "")

ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_zamani")))

# ── 2. Üç kodekle Parquet ──
for kodek in ["snappy", "zstd", "gzip"]:
    yol = f"{HEDEF}kodek_{kodek}/"
    t = sure(lambda: ham.repartition("tarih").write.mode("overwrite")
             .option("compression", kodek).partitionBy("tarih").parquet(yol))
    b, n = boyut(yol)
    olcum(f"Z2 Parquet {kodek} boyut", f"{b/1e6:.1f}", "MB", 1,
          f"{n} dosya; JSON'un %{100*b/json_bayt:.1f}'i; sikistirma orani {json_bayt/b:.1f}x")
    olcum(f"Z2 Parquet {kodek} yazma suresi", f"{t:.2f}", "s", 1, "repartition(tarih)+partitionBy(tarih)")

# ── 3. Aynı sorgu: JSON vs Parquet ──
tekrarla("Z2 sorgu suresi JSON (elle sema)", lambda: sorgu(spark.read.schema(SEMA).json(HAM)))
for kodek in ["snappy", "zstd", "gzip"]:
    yol = f"{HEDEF}kodek_{kodek}/"
    tekrarla(f"Z2 sorgu suresi Parquet {kodek}", lambda: sorgu(spark.read.parquet(yol)))
    tekrarla(f"Z2 tam okuma (tum sutunlar) Parquet {kodek}",
             lambda: spark.read.parquet(yol).select(F.sum(F.hash(*SEMA.fieldNames()))).collect())

# ── 4. Küçük dosya problemi (Z4) ──
duz = f"{HEDEF}kucuk_dosya_duz/"
t = sure(lambda: ham.write.mode("overwrite").partitionBy("tarih").parquet(duz))
b, n = boyut(duz)
olcum("Z4 duz partitionBy(tarih) dosya sayisi", n, "dosya", 1,
      f"ortalama {b/n/1e6:.2f} MB/dosya; toplam {b/1e6:.1f} MB; yazma {t:.1f} s")
b2, n2 = boyut(f"{HEDEF}kodek_snappy/")
olcum("Z4 repartition(tarih)+partitionBy(tarih) dosya sayisi", n2, "dosya", 1,
      f"ortalama {b2/n2/1e6:.2f} MB/dosya; toplam {b2/1e6:.1f} MB")
tekrarla("Z4 sorgu suresi - duz yazim (cok dosya)", lambda: sorgu(spark.read.parquet(duz)))

spark.stop()

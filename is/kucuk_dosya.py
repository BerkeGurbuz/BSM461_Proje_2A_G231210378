# -*- coding: utf-8 -*-
"""Z4 — akış çıktısında küçük dosya sorunu ve Delta OPTIMIZE (önce / sonra).

  docker compose exec -T spark spark-submit is/kucuk_dosya.py --ad ana | tee kanit/kucuk-dosya.txt

Akışın 30 s'lik her partisi Delta tablolarına yeni dosya yazar. Ölçülenler: geçerli sürümdeki dosya sayısı ve
ortalama boyutu, diskteki toplam Parquet dosyası (eski sürümler dahil), sürüm sayısı, tam okuma süresi
(ısınma + 3 tekrar); sonra OPTIMIZE ve aynı ölçümler.
"""
import argparse, statistics, time
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

ap = argparse.ArgumentParser()
ap.add_argument("--ad", default="ana")
a = ap.parse_args()
spark = SparkSession.builder.appName("kucuk-dosya").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()


def olcum(ad, deger, birim, tekrar=1, not_=""):
    print(f"OLCUM|Z4 {ad}|{deger}|{birim}|{tekrar}|{not_}", flush=True)


def disk_parquet(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    it = p.getFileSystem(hconf).listFiles(p, True)
    n = 0
    while it.hasNext():
        if it.next().getPath().getName().endswith(".parquet"):
            n += 1
    return n


def okuma_suresi(yol):
    spark.read.format("delta").load(yol).write.format("noop").mode("overwrite").save()     # ısınma
    s = []
    for _ in range(3):
        t = time.time()
        spark.read.format("delta").load(yol).write.format("noop").mode("overwrite").save()
        s.append(time.time() - t)
    return statistics.mean(s), s


for tablo in ["stok", "uyari", "ciro_w30"]:
    yol = f"s3a://tablolar/akis_{a.ad}_{tablo}"
    dt = DeltaTable.forPath(spark, yol)
    for evre in ["once", "sonra"]:
        d = dt.detail().select("numFiles", "sizeInBytes").first()
        surum = dt.history().count()
        ort, s = okuma_suresi(yol)
        olcum(f"akis_{a.ad}_{tablo} {evre}: gecerli dosya / ort. boyut / diskteki parquet / surum",
              f"{d['numFiles']} / {d['sizeInBytes']/max(d['numFiles'],1)/1024:.1f} KB / {disk_parquet(yol)} / {surum}",
              "-", 1, f"tam okuma {ort:.2f} s (isinma + 3 tekrar: {' / '.join(f'{x:.2f}' for x in s)})")
        if evre == "once":
            t = time.time()
            dt.optimize().executeCompaction()
            olcum(f"akis_{a.ad}_{tablo} OPTIMIZE suresi", f"{time.time()-t:.1f}", "s")
spark.stop()

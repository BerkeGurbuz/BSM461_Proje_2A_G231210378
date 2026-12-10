# -*- coding: utf-8 -*-
"""Toplu sonuçları (T1/T2 Delta tabloları) servis deposuna (Elasticsearch) yükler; akış indekslerini kurar.

  docker compose --profile pano up -d
  docker compose exec -T spark spark-submit is/es_yukle.py            # indeksleri kur + T1/T2 yükle
  docker compose exec -T spark spark-submit is/es_yukle.py --sifirla  # akış indeksleri dahil hepsini silip kur

Toplu iş (is/toplu_is.py) günde bir kez çalışır → bu yükleme de günde bir kez; _id iş anahtarı olduğu için
yeniden çalıştırmak belgeleri çoğaltmaz, üzerine yazar.
"""
import argparse, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession
from servis_es import indeks_kur, toplu_yaz, SEMALAR

ap = argparse.ArgumentParser()
ap.add_argument("--sifirla", action="store_true")
a = ap.parse_args()

spark = SparkSession.builder.appName("es-yukle").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

for ad in SEMALAR:
    indeks_kur(ad, sil=a.sifirla)
print("indeksler:", ", ".join("satis-" + ad for ad in SEMALAR))

YUKLE = {"t1-urun": ("t1_urun", lambda s: s["urun_id"]),
         "t2-magaza": ("t2_magaza", lambda s: s["magaza_id"]),
         "t2-gun-saat": ("t2_gun_saat", lambda s: f"{s['gun_no']}-{s['saat']}")}
for ad, (tablo, kimlik) in YUKLE.items():
    t = time.time()
    satirlar = [r.asDict() for r in spark.read.format("delta").load(f"s3a://tablolar/{tablo}").collect()]
    n = toplu_yaz(ad, satirlar, kimlik)
    print(f"OLCUM|Z6 ES yukleme satis-{ad}|{n}|belge|1|{time.time()-t:.2f} s (Delta okuma + bulk)", flush=True)
spark.stop()

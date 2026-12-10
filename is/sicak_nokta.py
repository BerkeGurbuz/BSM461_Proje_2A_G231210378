# -*- coding: utf-8 -*-
"""Adım 7 — Z3 bölüm anahtarı seçimi ve sıcak nokta ölçümü.

  docker compose exec spark spark-submit is/sicak_nokta.py 2>&1 | tee kanit/sicak-nokta.txt

Her aday anahtar için:
  • en büyük anahtarın toplamdaki payı (%)
  • 8 bölüme hash ile dağıtıldığında (Kafka/Spark'ın yaptığı gibi) en dolu bölüm ÷ ortalama
Sonra en çarpık anahtar (urun_id) için tuzlama uygulanır ve aynı ölçüm tekrarlanır (önce / sonra).
Girdi: Adım 6'da yazılan snappy Parquet (s3a://islenmis/bicim/kodek_snappy/).
"""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("sicak-nokta").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BOLUM = 8
df = spark.read.parquet("s3a://islenmis/bicim/kodek_snappy/").cache()
toplam = df.count()


def olcum(ad, deger, birim, not_=""):
    print(f"OLCUM|{ad}|{deger}|{birim}|1|{not_}", flush=True)


def dagilim(ad, *sutunlar):
    """sutunlar: anahtarı oluşturan sütunlar (bileşik anahtar için birden fazla)."""
    d = df.filter(F.concat_ws("|", *[F.col(s).cast("string") for s in sutunlar]).isNotNull())
    anahtar = F.concat_ws("|", *[F.col(s).cast("string") for s in sutunlar])
    en_buyuk = d.groupBy(anahtar.alias("k")).count().agg(F.max("count"), F.countDistinct("k")).first()
    bolumler = (d.groupBy(F.pmod(F.hash(anahtar), F.lit(BOLUM)).alias("b")).count()
                 .agg(F.max("count").alias("mx"), F.avg("count").alias("ort"), F.min("count").alias("mn")).first())
    # avg yalnızca dolu bölümler üzerinden; boş bölüm varsa ideal ortalama toplam/BOLUM olmalı
    ideal_ort = d.count() / BOLUM
    olcum(f"Z3 {ad} en buyuk anahtar payi", f"{100*en_buyuk[0]/toplam:.2f}", "%", f"{en_buyuk[1]} farkli anahtar")
    olcum(f"Z3 {ad} 8 bolum: en dolu / ortalama", f"{bolumler['mx']/ideal_ort:.2f}", "kat",
          f"en dolu {bolumler['mx']}, en bos {bolumler['mn']}, ideal ortalama {ideal_ort:.0f}")
    print(f"--- {ad}: bölüm başına satır", flush=True)
    (d.groupBy(F.pmod(F.hash(anahtar), F.lit(BOLUM)).alias("bolum")).count().orderBy("bolum").show())


print(f"toplam satır: {toplam:,}")
dagilim("urun_id", "urun_id")
dagilim("magaza_id", "magaza_id")
dagilim("tarih", "tarih")
dagilim("siparis_id", "siparis_id")
dagilim("magaza_id+urun_id (bilesik)", "magaza_id", "urun_id")

# ── Tuzlama: sıcak ürünlere 0..7 arası tuz ekle (tuz siparis_id'den türetilir → aynı olay hep aynı tuzu alır) ──
# Yalnızca payı ortalamanın 10 katından büyük ürünler tuzlanır; diğerleri tuz = 0 kalır.
esik = 10 * toplam / 500
sicak = [r["urun_id"] for r in df.groupBy("urun_id").count().filter(F.col("count") > esik).collect()]
olcum("Z3 tuzlanan sicak urun sayisi", len(sicak), "urun", f"esik: ortalamanin 10 kati = {esik:.0f} olay; urunler {sorted(sicak)}")
df = df.withColumn("tuz", F.when(F.col("urun_id").isin(sicak), F.pmod(F.hash("siparis_id"), F.lit(BOLUM))).otherwise(F.lit(0)))
dagilim("urun_id+tuz (tuzlama sonrasi)", "urun_id", "tuz")

spark.stop()

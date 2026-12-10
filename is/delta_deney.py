# -*- coding: utf-8 -*-
"""Adım 10 — Z7 tablo biçimi (Delta Lake): sürümler, zaman yolculuğu, geri alma ve atomik yazma deneyi.

Girdi: is/toplu_is.py'nin yazdığı s3a://tablolar/satis_olaylar (2.988.043 temiz olay, 14 gün).

  # 1) Sürüm geçmişi + zaman yolculuğu + RESTORE
  docker compose exec -T spark spark-submit is/delta_deney.py --mod surum 2>&1 | tee kanit/delta-surum.txt

  # 2) Atomik yazma deneyi: aynı tabloyu Delta ve çıplak Parquet olarak hazırla, büyük bir üzerine yazmayı
  #    YARIDA KES (Ctrl+C = SIGINT), sonra iki tablonun durumunu karşılaştır. Komutlar: kanit/delta-kesinti.txt
  docker compose exec -T spark spark-submit is/delta_deney.py --mod hazirla
  docker compose exec spark spark-submit is/delta_deney.py --mod yaz --bicim delta     # "YAZMA BASLADI" sonrası Ctrl+C
  docker compose exec spark spark-submit is/delta_deney.py --mod yaz --bicim parquet   # aynısı
  docker compose exec -T spark spark-submit is/delta_deney.py --mod kontrol
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--mod", required=True, choices=["surum", "hazirla", "yaz", "kontrol"])
ap.add_argument("--bicim", choices=["delta", "parquet"])
ap.add_argument("--kat", type=int, default=5, help="yaz modunda olay tablosu kaç kez çoğaltılsın")
a = ap.parse_args()

spark = (SparkSession.builder.appName(f"delta-deney-{a.mod}")
         .config("spark.sql.parquet.compression.codec", "zstd").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()

OLAYLAR = "s3a://tablolar/satis_olaylar"
SURUM = "s3a://tablolar/z7_satis"
K_DELTA = "s3a://tablolar/z7_kesinti_delta"
K_PARQUET = "s3a://islenmis/z7_kesinti_parquet"


def olcum(ad, deger, birim, tekrar=1, not_=""):
    print(f"OLCUM|{ad}|{deger}|{birim}|{tekrar}|{not_}", flush=True)


def dosyalar(yol):
    """(veri dosyası sayısı, toplam MB, _temporary altındaki dosya, _delta_log json sayısı)"""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return None
    it = fs.listFiles(p, True)
    veri = bayt = gecici = log = 0
    while it.hasNext():
        f = it.next()
        yol_s, ad = f.getPath().toString(), f.getPath().getName()
        if "/_temporary/" in yol_s:
            gecici += 1
        elif "/_delta_log/" in yol_s:
            log += ad.endswith(".json")
        elif ad.endswith(".parquet"):
            veri += 1; bayt += f.getLen()
    return veri, round(bayt / 1e6, 1), gecici, log


def gecmis(yol):
    (spark.sql(f"DESCRIBE HISTORY delta.`{yol}`")
          .select("version", "timestamp", "operation",
                  F.col("operationParameters.mode").alias("mode"),
                  F.col("operationMetrics.numOutputRows").alias("yazilan_satir"),
                  F.col("operationMetrics.numFiles").alias("dosya"))
          .orderBy("version").show(truncate=False))


olaylar = spark.read.format("delta").load(OLAYLAR)
son_gun = olaylar.agg(F.max("tarih")).first()[0]

# ─────────────────────────────────────────────────────────────────────────────
if a.mod == "surum":
    # v0: ilk 13 gün
    olaylar.filter(F.col("tarih") < F.lit(son_gun)).write.format("delta").mode("overwrite") \
        .partitionBy("tarih").save(SURUM)
    # v1: yeni gün eklendi (günlük toplu yükleme)
    olaylar.filter(F.col("tarih") == F.lit(son_gun)).write.format("delta").mode("append").save(SURUM)
    # v2: HATA — aynı gün yanlışlıkla bir kez daha yüklendi (iş iki kez tetiklendi)
    olaylar.filter(F.col("tarih") == F.lit(son_gun)).write.format("delta").mode("append").save(SURUM)

    print("── DESCRIBE HISTORY ──"); gecmis(SURUM)
    print("── Zaman yolculuğu: her sürümde satır sayısı ve son günün cirosu ──")
    for v in range(3):
        d = spark.read.format("delta").option("versionAsOf", v).load(SURUM)
        n = d.count()
        ciro = d.filter((F.col("tarih") == F.lit(son_gun)) & (F.col("tur") == "satis")) \
            .agg(F.sum(F.col("adet") * F.col("birim_fiyat"))).first()[0] or 0
        tekrar = n - d.dropDuplicates(["siparis_id"]).count()
        olcum(f"Z7 versionAsOf={v} satir", n, "satir", 1, f"son gun ({son_gun}) satis cirosu {ciro:.2f} TL; tekrar eden siparis_id {tekrar}")

    # Hatayı fark ettik (v2'de siparis_id tekrar ediyor) → v1'e geri dön. RESTORE yeni bir sürüm (v3) yazar,
    # geçmiş silinmez: hatalı yükleme de denetim izinde kalır.
    t = time.time()
    spark.sql(f"RESTORE TABLE delta.`{SURUM}` TO VERSION AS OF 1")
    olcum("Z7 RESTORE TO VERSION AS OF 1 suresi", f"{time.time()-t:.2f}", "s", 1, "yalnizca _delta_log'a yeni commit; veri kopyalanmaz")
    n = spark.read.format("delta").load(SURUM).count()
    olcum("Z7 RESTORE sonrasi satir", n, "satir", 1, "v1 ile ayni olmali")
    print("── RESTORE sonrası DESCRIBE HISTORY ──"); gecmis(SURUM)
    v, mb, _, log = dosyalar(SURUM)
    olcum("Z7 z7_satis veri dosyasi / _delta_log commit", f"{v} / {log}", "dosya", 1,
          f"{mb} MB; v2'nin dosyalari diskte duruyor (VACUUM'a kadar) - zaman yolculugunu mumkun kilan bu")

# ─────────────────────────────────────────────────────────────────────────────
elif a.mod == "hazirla":
    for yol in (K_DELTA, K_PARQUET):        # temiz başlangıç: önceki denemelerin sürümleri/dosyaları silinir
        p = jvm.org.apache.hadoop.fs.Path(yol)
        p.getFileSystem(hconf).delete(p, True)
    olaylar.write.format("delta").mode("overwrite").save(K_DELTA)
    olaylar.write.mode("overwrite").parquet(K_PARQUET)
    for ad, yol in [("delta", K_DELTA), ("parquet", K_PARQUET)]:
        n = (spark.read.format("delta").load(yol) if ad == "delta" else spark.read.parquet(yol)).count()
        olcum(f"Z7 kesinti oncesi {ad} satir", n, "satir", 1, f"dosyalar (veri, MB, _temporary, delta_log): {dosyalar(yol)}")

# ─────────────────────────────────────────────────────────────────────────────
elif a.mod == "yaz":
    # Büyük bir "düzeltme" yazması: tüm tablo yeniden yazılıyor (overwrite), ~kat × 3 M satır, 60 dosya
    buyuk = olaylar
    for i in range(1, a.kat):
        buyuk = buyuk.unionByName(olaylar.withColumn("siparis_id", F.concat(F.col("siparis_id"), F.lit(f"-{i}"))))
    buyuk = buyuk.repartition(60)
    yol = K_DELTA if a.bicim == "delta" else K_PARQUET
    print(f"YAZMA BASLADI {time.strftime('%H:%M:%S')} bicim={a.bicim} hedef={yol} satir~{a.kat}x", flush=True)
    t = time.time()
    w = buyuk.write.mode("overwrite")
    (w.format("delta").save(yol) if a.bicim == "delta" else w.parquet(yol))
    print(f"YAZMA BITTI {time.time()-t:.1f} s (kesilmedi)", flush=True)

# ─────────────────────────────────────────────────────────────────────────────
elif a.mod == "kontrol":
    for ad, yol in [("delta", K_DELTA), ("parquet", K_PARQUET)]:
        print(f"── {ad}: {yol}")
        print("   dosyalar (veri, MB, _temporary, delta_log):", dosyalar(yol))
        try:
            n = (spark.read.format("delta").load(yol) if ad == "delta" else spark.read.parquet(yol)).count()
            olcum(f"Z7 kesinti sonrasi {ad} satir", n, "satir", 1, f"dosyalar {dosyalar(yol)}")
        except Exception as e:
            olcum(f"Z7 kesinti sonrasi {ad} okuma", "HATA", "-", 1, str(e).splitlines()[0][:160])
        if ad == "delta":
            gecmis(yol)

spark.stop()

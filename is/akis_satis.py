# -*- coding: utf-8 -*-
"""AKIŞ HATTI — G231210378 · satış (Z8). Kit iskeletinden (is/akis_iskelet.py) türetildi.

  docker compose exec spark spark-submit is/akis_satis.py --ad ana              # A1 + A2, Ctrl+C'ye kadar
  docker compose exec spark spark-submit is/akis_satis.py --ad d1 --deney --sure 420   # + watermark/dedup karşılaştırması

Kafka 'satislar' → JSON ayrıştır → kirli kayıt ayıkla → tekrar ayıkla (siparis_id, watermark içinde)
  A1  ürün başına çalışan stok = başlangıç stoğu + stok_girisi − satis + iade  → stok 20'nin ALTINA İNDİĞİ AN uyarı
      çıktı: s3a://tablolar/akis_<ad>_stok (MERGE, ürün başına 1 satır) + akis_<ad>_uyari (idempotent append)
  A2  5 dk'lık pencerede mağaza başına ciro ve olay sayısı (son 1 saatin sıralaması panoda 12 pencere toplanarak)
      çıktı: s3a://tablolar/akis_<ad>_ciro_<varyant> (MERGE, pencere×mağaza başına 1 satır)
Karantina: kirli mesajlar (eksik/boş alan, geçersiz tur) ham hâliyle → akis_<ad>_karantina (Delta, append, tek sefer)
--deney ile aynı akışta A2'nin üç varyantı: w30 (karar: 30 dk watermark + dedup) · w2 (2 dk + dedup) · w30_dedupsuz

Teslim garantisi: Kafka ofsetleri + durum checkpoint'te (s3a://islenmis/_checkpoint/akis/<ad>/…); çıktı yazımları
yeniden oynatmada aynı sonucu verir (MERGE mutlak değer yazar; uyarı eklemesi Delta txnAppId/txnVersion ile tek sefer).
"""
import argparse, json, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--ad", default="ana", help="çalıştırma adı: checkpoint ve tablo adlarına eklenir")
ap.add_argument("--konu", default="satislar")
ap.add_argument("--watermark", default="30 minutes", help="kartta: olayların %%1'i en fazla 30 dk geç")
ap.add_argument("--tetik", default="30 seconds", help="uyarı ≤120 s: tetik + işlem süresi bunun altında kalmalı")
ap.add_argument("--esik", type=int, default=20)
ap.add_argument("--deney", action="store_true", help="A2'yi 3 varyantla çalıştır (watermark ve dedup deneyi)")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra düzgünce dursun (0 = Ctrl+C)")
ap.add_argument("--es", action="store_true", help="sonuçları servis deposuna (Elasticsearch) da yaz (Z6/Z9)")
ap.add_argument("--max-ofset", type=int, default=20000,
                help="parti başına en çok Kafka mesajı; tavan ≈ max-ofset / tetik (Z11 yük deneyi)")
a = ap.parse_args()

spark = (SparkSession.builder.appName(f"akis-satis-{a.ad}")
         .config("spark.sql.parquet.compression.codec", "zstd")
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()

TAB = f"s3a://tablolar/akis_{a.ad}_"
CP = f"s3a://islenmis/_checkpoint/akis/{a.ad}/"
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"


def var_mi(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol + "/_delta_log")
    return p.getFileSystem(hconf).exists(p)


def merge(df, yol, anahtar):
    """Mutlak değerle upsert: aynı mikro-parti iki kez işlenirse sonuç değişmez (idempotent)."""
    if not var_mi(yol):
        df.write.format("delta").mode("append").save(yol)
        return
    df.createOrReplaceTempView("guncel")
    kosul = " AND ".join(f"h.{k} = g.{k}" for k in anahtar)
    df.sparkSession.sql(f"MERGE INTO delta.`{yol}` h USING guncel g ON {kosul} "
                        f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


# ── 1. Kafka'dan oku ──
# startingOffsets=earliest: iş İLK kez başlarken konudaki her şeyi okur; sonraki başlatmalarda bu ayar yok sayılır,
# kaldığı ofset checkpoint'ten okunur (yeniden başlatma deneyi bunu sınar).
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", a.konu)
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", a.max_ofset)
       .load())

olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("islem_zamani"))
              .select("o.*", "islem_zamani")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
ZORUNLU = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
temiz_kosul = F.col("tur").isin("satis", "iade", "stok_girisi")
for s in ZORUNLU:
    temiz_kosul = temiz_kosul & F.col(s).isNotNull()
gecerli = olaylar.filter(temiz_kosul)

# ── 1b. Karantina (DLQ, Z10): kirli mesaj atılmaz, ham hâliyle ve nedeniyle ayrı Delta tablosuna yazılır ──
# Ayrı bir sorgu: A1/A2'nin durum şeması değişmesin diye `olaylar`a sütun eklenmedi. Delta akış yazıcısı
# checkpoint'teki parti numarasıyla tek sefer yazar (yeniden oynatmada çift satır yok).
_k = (ham.select(F.col("value").cast("string").alias("ham_mesaj"), F.col("partition").alias("bolum"),
                 F.col("offset").alias("ofset"), F.col("timestamp").alias("islem_zamani"),
                 F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
         .select("ham_mesaj", "bolum", "ofset", "islem_zamani", "o.*")
         .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
_neden = F.concat_ws(", ", *[F.when(F.col(s).isNull(), F.lit(f"{s} yok")) for s in ZORUNLU],
                     F.when(F.col("tur").isNotNull() & ~F.col("tur").isin("satis", "iade", "stok_girisi"),
                            F.lit("tur gecersiz")))
karantina = (_k.filter(~F.coalesce(temiz_kosul, F.lit(False)))
               .select("ham_mesaj", "bolum", "ofset", "islem_zamani", _neden.alias("neden")))


def tekilles(df, wm):
    # Tekrar eden olay = aynı siparis_id (üreticinin tekrarları birebir kopya: olay_zamani da aynı).
    # Anahtarda olay_zamani olduğu için durum watermark geçince silinir (sonsuz büyümez).
    # Not: dropDuplicatesWithinWatermark + groupBy Spark 3.5.3'te None.get hatası verdi (kanit/akis-*.txt).
    return df.withWatermark("olay_zamani", wm).dropDuplicates(["siparis_id", "olay_zamani"])


# ── 2. A1: anlık stok ──
baslangic = (spark.read.option("header", True).option("inferSchema", True)
             .csv("s3a://ham/satis_baslangic_stok.csv")).cache()
if a.es:   # servis deposu: belgelere gömülecek boyut bilgisi (ES'te join yok)
    from servis_es import indeks_kur, toplu_yaz
    for _ad in ("stok", "uyari", "ciro"):
        indeks_kur(_ad)
    _oku = lambda d: spark.read.option("header", True).option("inferSchema", True).csv(f"s3a://ham/boyut/satis/{d}.csv")
    URUN = {r["urun_id"]: (r["kategori"], r["marka"]) for r in _oku("urunler").collect()}
    SEHIR = {r["magaza_id"]: r["sehir"] for r in _oku("magazalar").collect()}
degisim = (F.when(F.col("tur") == "satis", -F.col("adet"))
            .when(F.col("tur") == "iade", F.col("adet"))
            .otherwise(F.col("adet")))                                   # stok_girisi
a1 = (tekilles(gecerli, a.watermark)
      .groupBy("urun_id")
      .agg(F.sum(degisim).alias("net_degisim"), F.count("*").alias("olay_sayisi"),
           F.max("islem_zamani").alias("son_kafka_zamani")))


def a1_yaz(batch, batch_id):
    yeni = (batch.join(baslangic, "urun_id")
                 .withColumn("stok", F.col("baslangic_stok") + F.col("net_degisim")))
    if var_mi(TAB + "stok"):
        onceki = spark.read.format("delta").load(TAB + "stok").select("urun_id", F.col("stok").alias("onceki_stok"))
        yeni = yeni.join(onceki, "urun_id", "left")
    else:
        yeni = yeni.withColumn("onceki_stok", F.lit(None).cast("long"))
    yeni = yeni.withColumn("onceki_stok", F.coalesce("onceki_stok", "baslangic_stok")).cache()
    # Uyarı yalnızca eşiğin ALTINA İNİLDİĞİ partide (her partide tekrar tekrar değil)
    uyari = (yeni.filter((F.col("stok") < a.esik) & (F.col("onceki_stok") >= a.esik))
                 .select("urun_id", "onceki_stok", "stok", "son_kafka_zamani",
                         F.current_timestamp().alias("uyari_zamani"), F.lit(batch_id).alias("parti"))
                 .withColumn("gecikme_s", F.col("uyari_zamani").cast("double") - F.col("son_kafka_zamani").cast("double")))
    uyari = uyari.cache()
    guncel = yeni.select("urun_id", "baslangic_stok", "net_degisim", "stok", "olay_sayisi", "son_kafka_zamani",
                         F.current_timestamp().alias("guncelleme"))
    if a.es:
        # ES, Delta'dan ÖNCE: ES hata verirse Delta'ya hiç yazılmamış olur, parti yeniden oynatılınca uyarı da
        # yeniden hesaplanır. _id iş anahtarı olduğu için yeniden yazım belge çoğaltmaz (idempotent).
        def gom(d):
            d["kategori"], d["marka"] = URUN.get(d["urun_id"], (None, None))
            return d
        toplu_yaz("stok", [gom(dict(r.asDict(), kritik=r["stok"] < a.esik)) for r in guncel.collect()],
                  lambda d: d["urun_id"])
        toplu_yaz("uyari", [gom(r.asDict()) for r in uyari.collect()], lambda d: f"{d['urun_id']}-{d['parti']}")
    # yazilma_zamani: bu yazma sorgusunun başladığı an = ES yazımı (yeniden denemeler dahil) BİTTİKTEN sonra.
    # uyari_zamani ise uyarının hesaplandığı an; aradaki fark ES beklemesidir (Z11 K3b).
    (uyari.withColumn("yazilma_zamani", F.current_timestamp())
          .write.format("delta").mode("append").option("mergeSchema", "true")
          .option("txnAppId", f"akis-{a.ad}-uyari").option("txnVersion", batch_id)   # tekrar oynatmada atlanır
          .save(TAB + "uyari"))
    merge(guncel, TAB + "stok", ["urun_id"])
    yeni.unpersist(); uyari.unpersist()


# ── 3. A2: 5 dk'lık pencerede mağaza cirosu ──
isaret = F.when(F.col("tur") == "satis", 1).when(F.col("tur") == "iade", -1).otherwise(0)


def a2(df):
    return (df.groupBy(F.window("olay_zamani", "5 minutes").alias("w"), "magaza_id")
              .agg(F.round(F.sum(isaret * F.col("adet") * F.col("birim_fiyat")), 2).alias("ciro"),
                   F.count("*").alias("olay_sayisi"), F.max("islem_zamani").alias("son_kafka_zamani"))
              .select(F.col("w.start").alias("pencere"), "magaza_id", "ciro", "olay_sayisi", "son_kafka_zamani"))


varyantlar = {"w30": a2(tekilles(gecerli, a.watermark))}
if a.deney:
    varyantlar["w2"] = a2(tekilles(gecerli, "2 minutes"))
    varyantlar["w30_dedupsuz"] = a2(gecerli.withWatermark("olay_zamani", a.watermark))


def a2_yazici(ad):
    def yaz(batch, batch_id):
        merge(batch, TAB + f"ciro_{ad}", ["pencere", "magaza_id"])
        if a.es and ad == "w30":
            toplu_yaz("ciro", [dict(r.asDict(), sehir=SEHIR.get(r["magaza_id"])) for r in batch.collect()],
                      lambda d: f"{d['pencere'].isoformat()}_{d['magaza_id']}")
    return yaz


sorgular = [a1.writeStream.queryName("a1_stok").outputMode("update").foreachBatch(a1_yaz)
              .option("checkpointLocation", CP + "a1").trigger(processingTime=a.tetik).start()]
for ad, df in varyantlar.items():
    sorgular.append(df.writeStream.queryName(f"a2_{ad}").outputMode("update").foreachBatch(a2_yazici(ad))
                      .option("checkpointLocation", CP + f"a2_{ad}").trigger(processingTime=a.tetik).start())
sorgular.append(karantina.writeStream.queryName("karantina").format("delta").outputMode("append")
                .option("checkpointLocation", CP + "karantina").trigger(processingTime=a.tetik)
                .start(TAB + "karantina"))
print(f"AKIS BASLADI {time.strftime('%H:%M:%S')} ad={a.ad} sorgular={[q.name for q in sorgular]} "
      f"watermark={a.watermark} tetik={a.tetik}", flush=True)


def ozet():
    for q in sorgular:
        pr = [p for p in q.recentProgress if p.get("numInputRows", 0) > 0 or p.get("stateOperators")]
        girdi = sum(p["numInputRows"] for p in pr)
        dusen = sum(op.get("numRowsDroppedByWatermark", 0) for p in pr for op in p.get("stateOperators", []))
        sure = [p["durationMs"].get("triggerExecution", 0) for p in pr]
        durum = [sum(op.get("numRowsTotal", 0) for op in p.get("stateOperators", [])) for p in pr]
        print(f"OLCUM|Z8 {a.ad} {q.name} parti / girdi satiri / watermark ile dusen|{len(pr)} / {girdi} / {dusen}|-|1|"
              f"parti suresi ort {sum(sure)/max(len(sure),1)/1000:.2f} s, en cok {max(sure or [0])/1000:.2f} s; "
              f"son durum satiri {durum[-1] if durum else 0}", flush=True)
    if a.es:
        from servis_es import BEKLEME, YENIDEN_DENEME_S
        print(f"OLCUM|Z11 {a.ad} ES yeniden denemede beklenen toplam sure|{BEKLEME['toplam_s']:.0f}|s|1|"
              f"sinir {YENIDEN_DENEME_S:.0f} s/istek", flush=True)


try:
    t0 = time.time()
    while all(q.isActive for q in sorgular) and (not a.sure or time.time() - t0 < a.sure):
        time.sleep(5)
    for q in sorgular:
        if q.exception():
            print("HATA", q.name, q.exception())
finally:
    ozet()
    for q in sorgular:
        q.stop()
    print(f"AKIS DURDU {time.strftime('%H:%M:%S')}", flush=True)

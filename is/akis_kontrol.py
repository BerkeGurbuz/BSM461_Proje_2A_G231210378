# -*- coding: utf-8 -*-
"""Adım 11 — akış deneylerinin doğruluk kontrolü (Z8).

  docker compose exec -T spark spark-submit is/akis_kontrol.py --ad d1

Kafka konusunu TOPLU okuyup "gerçek"i çıkarır (kaç mesaj, kaç kirli, kaç tekrar, kaç geç olay, bölüm dağılımı),
sonra akış çıktı tablolarıyla (s3a://tablolar/akis_<ad>_*) karşılaştırır: sayıma girmeyen olay, çift sayım,
stok doğruluğu, uyarı gecikmesi.
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--ad", required=True)
ap.add_argument("--konu", default="satislar")
ap.add_argument("--es", action="store_true", help="ES satis-stok ile Delta stok tablosunu karşılaştır")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"akis-kontrol-{a.ad}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()
TAB = f"s3a://tablolar/akis_{a.ad}_"
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"


def olcum(ad, deger, birim, not_=""):
    print(f"OLCUM|Z8 {a.ad} {ad}|{deger}|{birim}|1|{not_}", flush=True)


def var_mi(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol + "/_delta_log")
    return p.getFileSystem(hconf).exists(p)


k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
     .option("subscribe", a.konu).option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
     .select("partition", "offset", F.col("timestamp").alias("islem_zamani"),
             F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
     .select("partition", "offset", "islem_zamani", "o.*")
     .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
     .withColumn("gecikme_s", F.col("islem_zamani").cast("double") - F.col("olay_zamani").cast("double"))).cache()

kosul = F.col("tur").isin("satis", "iade", "stok_girisi")
for s in ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]:
    kosul = kosul & F.col(s).isNotNull()
gecerli = k.filter(kosul)
tekil = gecerli.dropDuplicates(["siparis_id", "olay_zamani"]).cache()

n_mesaj, n_gecerli, n_tekil = k.count(), gecerli.count(), tekil.count()
olcum("kafka mesaj", n_mesaj, "mesaj")
olcum("kirli mesaj", n_mesaj - n_gecerli, "mesaj", f"%{100*(n_mesaj-n_gecerli)/n_mesaj:.2f}")
olcum("tekrar mesaj (siparis_id+olay_zamani)", n_gecerli - n_tekil, "mesaj", f"%{100*(n_gecerli-n_tekil)/n_gecerli:.2f}")
olcum("tekil gecerli olay", n_tekil, "olay")
g = tekil.agg(F.sum((F.col("gecikme_s") > 10).cast("int")).alias("gec"),
              F.sum((F.col("gecikme_s") > 120).cast("int")).alias("gec2"),
              F.sum((F.col("gecikme_s") > 1800).cast("int")).alias("gec30"),
              F.max("gecikme_s").alias("mx")).first()
olcum("gec olay (gecikme > 10 s)", g["gec"], "olay", f"%{100*g['gec']/n_tekil:.2f}; > 2 dk: {g['gec2']}; > 30 dk: {g['gec30']}; en gec {g['mx']/60:.1f} dk")

print("── Kafka bölüm dağılımı (anahtar = urun_id) ──")
b = k.groupBy("partition").count().orderBy("partition").collect()
for r in b:
    print(f"   bölüm {r['partition']}: {r['count']} mesaj (%{100*r['count']/n_mesaj:.1f})")
olcum("en dolu bolum / ortalama", f"{max(r['count'] for r in b) / (n_mesaj/len(b)):.2f}", "kat", f"{len(b)} bolum")

# ── A2 varyantları: sayıma giren olay ──
for v, beklenen, ad in [("w30", n_tekil, "tekil"), ("w2", n_tekil, "tekil"), ("w30_dedupsuz", n_tekil, "tekil")]:
    yol = TAB + f"ciro_{v}"
    if not var_mi(yol):
        continue
    t = spark.read.format("delta").load(yol).agg(F.sum("olay_sayisi").alias("n"), F.sum("ciro").alias("c")).first()
    fark = beklenen - t["n"]
    olcum(f"A2 {v} sayilan olay", t["n"], "olay",
          f"beklenen {beklenen} ({ad}); eksik {fark} (%{100*fark/beklenen:.3f}); fazla {max(-fark,0)}; ciro {t['c']:.2f}")

# A2 w30 cirosunun doğruluğu: pencere × mağaza bazında Kafka'dan hesaplanan gerçek ile karşılaştır
if var_mi(TAB + "ciro_w30"):
    isaret = F.when(F.col("tur") == "satis", 1).when(F.col("tur") == "iade", -1).otherwise(0)
    gercek = (tekil.groupBy(F.window("olay_zamani", "5 minutes").start.alias("pencere"), "magaza_id")
                   .agg(F.round(F.sum(isaret * F.col("adet") * F.col("birim_fiyat")), 2).alias("gercek_ciro")))
    cikti = spark.read.format("delta").load(TAB + "ciro_w30")
    j = gercek.join(cikti, ["pencere", "magaza_id"], "full")
    hatali = j.filter(F.coalesce(F.abs(F.col("gercek_ciro") - F.col("ciro")), F.lit(1e9)) > 0.05).count()
    olcum("A2 w30 hatali pencere x magaza", hatali, "satir", f"toplam {j.count()} satir")

# ── A1: stok doğruluğu ve uyarılar ──
if var_mi(TAB + "stok"):
    baslangic = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/satis_baslangic_stok.csv")
    degisim = (F.when(F.col("tur") == "satis", -F.col("adet")).when(F.col("tur") == "iade", F.col("adet"))
                .otherwise(F.col("adet")))
    gercek = (tekil.groupBy("urun_id").agg(F.sum(degisim).alias("net")).join(baslangic, "urun_id")
                   .withColumn("gercek_stok", F.col("baslangic_stok") + F.col("net")))
    stok = spark.read.format("delta").load(TAB + "stok")
    j = gercek.join(stok.select("urun_id", "stok"), "urun_id", "full")
    hatali = j.filter(F.coalesce(F.col("gercek_stok") != F.col("stok"), F.lit(True))).count()
    olcum("A1 stogu hatali urun", hatali, "urun", f"{j.count()} urun; tabloda 20'nin altinda {stok.filter('stok < 20').count()} urun")
    # Tekrar ayıklanmasaydı stok ne kadar yanlış düşerdi?
    yanlis = gecerli.groupBy("urun_id").agg(F.sum(degisim).alias("net_yanlis"))
    fark = gercek.join(yanlis, "urun_id").agg(F.sum(F.abs(F.col("net") - F.col("net_yanlis")))).first()[0]
    olcum("A1 dedup olmasaydi toplam stok sapmasi", fark, "adet", "tum urunlerde |dogru - tekrarli| toplami")
if a.es and var_mi(TAB + "stok"):
    # Servis deposu (ES) ile doğruluk kaynağı (Delta) aynı stoğu mu gösteriyor?
    import json, urllib.request
    govde = json.dumps({"size": 1000, "_source": ["urun_id", "stok"]}).encode()
    r = urllib.request.Request("http://elasticsearch:9200/satis-stok/_search", data=govde,
                               headers={"Content-Type": "application/json"})
    es_stok = {h["_source"]["urun_id"]: h["_source"]["stok"]
               for h in json.loads(urllib.request.urlopen(r, timeout=30).read())["hits"]["hits"]}
    delta_stok = {r["urun_id"]: r["stok"] for r in spark.read.format("delta").load(TAB + "stok").collect()}
    farkli = sum(1 for u, s in delta_stok.items() if es_stok.get(u) != s)
    olcum("ES ile Delta stogu farkli urun", farkli, "urun", f"Delta {len(delta_stok)} urun, ES {len(es_stok)} belge")

if var_mi(TAB + "uyari"):
    u = spark.read.format("delta").load(TAB + "uyari")
    s = u.agg(F.count("*").alias("n"), F.countDistinct("urun_id").alias("urun"),
              F.expr("percentile_approx(gecikme_s, 0.5)").alias("p50"),
              F.expr("percentile_approx(gecikme_s, 0.95)").alias("p95"), F.max("gecikme_s").alias("mx")).first()
    if s["n"]:
        olcum("A1 uyari sayisi", s["n"], "uyari", f"{s['urun']} farkli urun")
        olcum("A1 uyari gecikmesi p50 / p95 / max", f"{s['p50']:.1f} / {s['p95']:.1f} / {s['mx']:.1f}", "s",
              "uyari_zamani - urunun partideki son olayinin Kafka'ya ulasmasi; kart siniri 120 s")
        if "yazilma_zamani" in u.columns:   # ES (yeniden denemeler dahil) bittikten sonra Delta'ya yazılma anı
            g = (u.filter(F.col("yazilma_zamani").isNotNull())
                  .withColumn("gor", F.col("yazilma_zamani").cast("double") - F.col("son_kafka_zamani").cast("double"))
                  .agg(F.count("*").alias("n"), F.expr("percentile_approx(gor, 0.5)").alias("p50"),
                       F.expr("percentile_approx(gor, 0.95)").alias("p95"), F.max("gor").alias("mx"),
                       F.sum((F.col("gor") > 120).cast("int")).alias("asan")).first())
            if g["n"]:
                olcum("A1 uyari gorunme gecikmesi p50 / p95 / max", f"{g['p50']:.1f} / {g['p95']:.1f} / {g['mx']:.1f}",
                      "s", f"yazilma_zamani (ES + Delta yazildiktan sonra) - son olayin Kafka zamani; "
                           f"120 s'yi asan {g['asan']}/{g['n']}")
    print("── ilk 5 uyarı ──")
    u.orderBy("uyari_zamani").show(5, truncate=False)

if var_mi(TAB + "karantina"):    # akış karantinası (DLQ) = Kafka'daki kirli mesajlar mı?
    q = spark.read.format("delta").load(TAB + "karantina")
    n_q, n_q_tekil = q.count(), q.select("bolum", "ofset").distinct().count()
    olcum("karantina satiri / Kafka'daki kirli mesaj", f"{n_q} / {n_mesaj - n_gecerli}", "mesaj",
          f"tekil (bolum, ofset) {n_q_tekil} -> cift yazim {n_q - n_q_tekil}")
    print("── karantina nedenleri ──")
    q.groupBy("neden").count().orderBy(F.desc("count")).show(10, truncate=False)
spark.stop()

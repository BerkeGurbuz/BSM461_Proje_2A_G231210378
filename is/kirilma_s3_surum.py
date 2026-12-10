# Adım 14 — K4 kanıtı: S3 kesintisi sırasında yazılan Delta sürümü ile sonraki normal çalıştırmanın sürümü aynı mı?
# docker compose exec -T spark spark-submit is/kirilma_s3_surum.py | tee kanit/kirilma-s3-surum.txt
from pyspark.sql import SparkSession
from delta.tables import DeltaTable
spark = SparkSession.builder.appName("s3-surum-kontrol").getOrCreate(); spark.sparkContext.setLogLevel("ERROR")
for t in ["satis_olaylar", "t1_urun", "t1_kategori", "t2_gun_saat", "t2_magaza"]:
    yol = f"s3a://tablolar/{t}"
    h = DeltaTable.forPath(spark, yol).history(3).select("version", "timestamp", "operation").collect()
    v = h[0]["version"]
    a = spark.read.format("delta").option("versionAsOf", v - 1).load(yol)
    b = spark.read.format("delta").option("versionAsOf", v).load(yol)
    fark = a.exceptAll(b).count() + b.exceptAll(a).count()
    print(f"OLCUM|Z11 s3 {t}: kesintili surum v{v-1} ile normal surum v{v} farkli satir|{fark}|satir|1|"
          f"v{v-1} {h[1]['timestamp']} {a.count()} satir; v{v} {h[0]['timestamp']} {b.count()} satir", flush=True)

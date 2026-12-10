# -*- coding: utf-8 -*-
"""Adım 3 + Adım 6.5 — Ham satış verisinin profili: veri sözlüğü, dört kusur, çarpıklık, olay boyutu.

Çalıştırma (önce toplu veri üretilmiş olmalı):
  docker compose exec araclar python analiz/veri_profili.py > kanit/veri-profili.txt

DuckDB ile doğrudan s3://ham/satis/ altındaki JSONL dosyalarını okur (Spark'ın açılış maliyeti olmadan).
Eksik alan ile boş (null) değeri ayırt edebilmek için her satır ham JSON nesnesi olarak okunur.
"""
import time
import duckdb

c = duckdb.connect()
c.execute("""INSTALL httpfs; LOAD httpfs;
SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';""")

HAM = "s3://ham/satis/*/*.jsonl"
ALANLAR = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]


def baslik(s):
    print(f"\n{'=' * 78}\n{s}\n{'=' * 78}")


def tablo(sql):
    print(c.sql(sql))


t0 = time.time()
# Ham satırları JSON nesnesi + metin uzunluğu olarak bir kez yükle
c.execute(f"""CREATE TABLE ham AS
  SELECT json AS j, strlen(json::VARCHAR) AS bayt, filename AS dosya
  FROM read_ndjson_objects('{HAM}', filename=true)""")
print(f"yükleme süresi: {time.time() - t0:.1f} s")

baslik("1. HACİM VE OLAY BOYUTU")
tablo("""SELECT count(*) AS satir, count(DISTINCT dosya) AS dosya_sayisi,
          round(sum(bayt)/1e6, 1) AS toplam_json_MB_satir_sonu_haric,
          round(avg(bayt), 1) AS ort_bayt_olay, min(bayt) AS min_bayt, max(bayt) AS max_bayt
   FROM ham""")
tablo("""SELECT regexp_extract(dosya, 'tarih=([0-9-]+)', 1) AS tarih, count(*) AS olay
   FROM ham GROUP BY 1 ORDER BY 1""")

baslik("2. VERİ SÖZLÜĞÜ — alan başına tip, örnek, eksik ve boş sayısı")
for a in ALANLAR:
    tablo(f"""SELECT '{a}' AS alan,
       mode(json_type(j, '$.{a}')) FILTER (WHERE json_type(j, '$.{a}') <> 'NULL') AS json_tipi,
       any_value(j->>'$.{a}') FILTER (WHERE j->>'$.{a}' IS NOT NULL) AS ornek,
       count(*) FILTER (WHERE json_type(j, '$.{a}') IS NULL) AS eksik_alan,
       count(*) FILTER (WHERE json_type(j, '$.{a}') = 'NULL') AS bos_null,
       count(*) FILTER (WHERE (j->>'$.{a}') = '') AS bos_metin,
       count(DISTINCT j->>'$.{a}') AS farkli_deger
     FROM ham""")

# Tipli görünüm (eksik/boş alanlar NULL olur)
c.execute("""CREATE VIEW olay AS SELECT
   TRY_CAST(j->>'$.olay_zamani' AS TIMESTAMPTZ) AS olay_zamani,
   j->>'$.siparis_id' AS siparis_id,
   TRY_CAST(j->>'$.magaza_id' AS INT) AS magaza_id,
   TRY_CAST(j->>'$.urun_id' AS INT) AS urun_id,
   TRY_CAST(j->>'$.adet' AS INT) AS adet,
   TRY_CAST(j->>'$.birim_fiyat' AS DOUBLE) AS birim_fiyat,
   j->>'$.tur' AS tur, j::VARCHAR AS ham_metin
 FROM ham""")

baslik("3. DEĞER ARALIKLARI")
tablo("""SELECT min(olay_zamani) AS ilk, max(olay_zamani) AS son,
          min(magaza_id) mag_min, max(magaza_id) mag_max, min(urun_id) urun_min, max(urun_id) urun_max,
          min(adet) adet_min, max(adet) adet_max, min(birim_fiyat) fiyat_min, max(birim_fiyat) fiyat_max
   FROM olay""")
tablo("""SELECT tur, count(*) AS olay, round(100.0*count(*)/sum(count(*)) OVER (), 2) AS yuzde,
          min(adet) AS adet_min, max(adet) AS adet_max
   FROM olay GROUP BY tur ORDER BY olay DESC""")

baslik("4. KUSUR 1 — KİRLİ KAYIT (en az bir alanı eksik ya da boş)")
kosul = " OR ".join(f"json_type(j, '$.{a}') IS NULL OR json_type(j, '$.{a}') = 'NULL'" for a in ALANLAR)
tablo(f"SELECT count(*) AS kirli_kayit, round(100.0*count(*)/(SELECT count(*) FROM ham), 3) AS yuzde FROM ham WHERE {kosul}")
tablo(f"SELECT j::VARCHAR AS ornek_kirli_kayit FROM ham WHERE {kosul} LIMIT 5")

baslik("5. KUSUR 2 — TEKRAR EDEN OLAY")
tablo("""SELECT count(*) AS toplam,
          count(DISTINCT ham_metin) AS farkli_tam_satir,
          count(*) - count(DISTINCT ham_metin) AS birebir_tekrar_fazlasi,
          count(DISTINCT siparis_id) AS farkli_siparis_id,
          count(*) FILTER (WHERE siparis_id IS NOT NULL) - count(DISTINCT siparis_id) AS siparis_id_tekrar_fazlasi
   FROM olay""")
tablo("""SELECT siparis_id, count(*) AS kac_kez, count(DISTINCT ham_metin) AS farkli_icerik
   FROM olay WHERE siparis_id IS NOT NULL GROUP BY 1 HAVING count(*) > 1
   ORDER BY kac_kez DESC, siparis_id LIMIT 5""")
tablo("""WITH t AS (SELECT siparis_id FROM olay WHERE siparis_id IS NOT NULL GROUP BY 1 HAVING count(*) > 1 LIMIT 1)
   SELECT ham_metin AS ornek_tekrar FROM olay WHERE siparis_id IN (SELECT siparis_id FROM t)""")

baslik("6. KUSUR 3 — ÇARPIK ANAHTAR (sıcak nokta adayları)")
for anahtar in ["urun_id", "magaza_id"]:
    tablo(f"""WITH s AS (SELECT {anahtar} AS anahtar, count(*) AS n FROM olay WHERE {anahtar} IS NOT NULL GROUP BY 1)
       SELECT '{anahtar}' AS anahtar_adi, count(*) AS farkli_anahtar,
              round(100.0*max(n)/sum(n), 2) AS en_buyuk_pay_yuzde,
              arg_max(anahtar, n) AS en_buyuk_anahtar,
              round(100.0*sum(n) FILTER (WHERE n >= (SELECT quantile_disc(n, 0.99) FROM s))/sum(n), 2) AS ilk_yuzde1_anahtar_payi,
              round(max(n)/avg(n), 1) AS en_buyuk_div_ortalama
       FROM s""")
    tablo(f"""SELECT {anahtar}, count(*) AS olay, round(100.0*count(*)/sum(count(*)) OVER (), 2) AS yuzde
       FROM olay WHERE {anahtar} IS NOT NULL GROUP BY 1 ORDER BY olay DESC LIMIT 5""")

baslik("7. ZAMAN DESENİ (ön bakış — Adım 8 grafiklerine girdi)")
tablo("""SELECT dayname(olay_zamani AT TIME ZONE 'Europe/Istanbul') AS gun, count(*) AS olay
   FROM olay WHERE olay_zamani IS NOT NULL GROUP BY 1 ORDER BY olay DESC""")
tablo("""SELECT hour(olay_zamani AT TIME ZONE 'Europe/Istanbul') AS saat_tr, count(*) AS olay
   FROM olay WHERE olay_zamani IS NOT NULL GROUP BY 1 ORDER BY 1""")

baslik("8. BOYUT TABLOLARI")
tablo("SELECT * FROM read_csv_auto('s3://ham/boyut/satis/urunler.csv') LIMIT 3")
tablo("SELECT count(*) AS urun FROM read_csv_auto('s3://ham/boyut/satis/urunler.csv')")
tablo("SELECT * FROM read_csv_auto('s3://ham/boyut/satis/magazalar.csv') LIMIT 3")
tablo("SELECT * FROM read_csv_auto('s3://ham/satis_baslangic_stok.csv') LIMIT 3")

print(f"\ntoplam süre: {time.time() - t0:.1f} s")

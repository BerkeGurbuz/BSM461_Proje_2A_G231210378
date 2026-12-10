# -*- coding: utf-8 -*-
"""Adım 9 — Z6 servis deposu: erişim desenindeki sorguların gecikmesi (p50/p95/p99), senaryo kartı p99 ≤ 2000 ms.

  docker compose exec -T araclar python analiz/servis_olcum.py --tekrar 1000 | tee kanit/servis-olcum.txt

Akış (is/akis_satis.py --es) yazarken çalıştırılırsa ölçüm yazma yükü altındadır. Gecikme istemci tarafında
(istek gönderme → cevabın gelmesi) ölçülür; ES'in kendi "took" süresi ayrıca verilir.
"""
import argparse, random, statistics, sys, time
sys.path.insert(0, "/kit/araclar")
from elasticsearch import Elasticsearch
from ortak import ES_ADRES

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=1000)
a = ap.parse_args()
es = Elasticsearch(ES_ADRES, request_timeout=30)
r = random.Random(461)

SORGULAR = {
    "S1 urunun anlik stogu (GET _id)":
        lambda: es.options(ignore_status=404).get(index="satis-stok", id=r.randint(1, 500)),   # olayı gelmemiş ürün: 404
    "S2 kritik stoktaki urunler (stok<20, artan)":
        lambda: es.search(index="satis-stok", query={"term": {"kritik": True}}, sort=[{"stok": "asc"}], size=50),
    "S3 son 1 saat magaza ciro siralamasi (toplama)":
        lambda: es.search(index="satis-ciro", size=0, query={"range": {"pencere": {"gte": "now-1h"}}},
                          aggs={"m": {"terms": {"field": "magaza_id", "size": 20, "order": {"c": "desc"}},
                                      "aggs": {"c": {"sum": {"field": "ciro"}}}}}),
    "S4 son 20 uyari":
        lambda: es.search(index="satis-uyari", sort=[{"uyari_zamani": "desc"}], size=20),
    "S5 T1 iade orani en yuksek 10 urun (>=1000 satis)":
        lambda: es.search(index="satis-t1-urun", query={"range": {"satis_adet": {"gte": 1000}}},
                          sort=[{"iade_orani": "desc"}], size=10),
}


def yuzdelik(x, p):
    x = sorted(x)
    return x[min(len(x) - 1, int(round(p / 100 * (len(x) - 1))))]


for ad in ["satis-stok", "satis-uyari", "satis-ciro", "satis-t1-urun"]:
    print(f"{ad}: {es.count(index=ad)['count']} belge")
for ad, f in SORGULAR.items():
    for _ in range(50):          # ısınma (bağlantı havuzu, ES önbellekleri)
        f()
    ms, took = [], []
    for _ in range(a.tekrar):
        t = time.perf_counter(); y = f(); ms.append(1000 * (time.perf_counter() - t))
        if "took" in y:
            took.append(y["took"])
    ek = f"ES took ort {statistics.mean(took):.1f} ms" if took else "GET (took yok)"
    print(f"OLCUM|Z6 {ad}|{yuzdelik(ms,50):.1f} / {yuzdelik(ms,95):.1f} / {yuzdelik(ms,99):.1f} / {max(ms):.1f}|"
          f"ms (p50/p95/p99/max)|{a.tekrar}|{ek}", flush=True)

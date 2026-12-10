# -*- coding: utf-8 -*-
"""Servis deposu (Z6) — Elasticsearch yardımcıları. Spark sürücüsünden (yalnızca standart kütüphane) kullanılır:
is/akis_satis.py --es  ve  is/es_yukle.py.

Veri modeli: GÖMME (denormalize). ES'te join yok; pano ve servis sorguları tek belgeden cevaplanmalı. Bu yüzden
stok belgesine ürünün kategori/markası, ciro belgesine mağazanın şehri gömülür (boyut tabloları küçük ve nadiren
değişir). Belge kimliği (_id) iş anahtarıdır → aynı sonuç iki kez yazılırsa üzerine yazılır (idempotent).
"""
import datetime as dt
import json
import os
import time
import urllib.error
import urllib.request

ES = "http://elasticsearch:9200"
ONEK = "satis-"
# Z11 K3 sonrası: ES'e ulaşılamazsa (bağlantı hatası, 429/502/503/504) hemen çökmek yerine en çok bu kadar saniye
# yeniden denenir (2, 4, 8, 15, 15 … s arayla). Süre dolarsa istisna yine fırlar → akış partisi başarısız sayılır.
YENIDEN_DENEME_S = float(os.environ.get("ES_YENIDEN_DENEME_S", "180"))
BEKLEME = {"toplam_s": 0.0}   # bu süreçte yeniden denemede beklenen toplam süre (akış ölçümü için)

_K, _I, _L, _D, _T, _F = ({"type": t} for t in ["keyword", "integer", "long", "double", "date", "float"])
SEMALAR = {
    # akış (A1/A2) — her 30 s'lik partide güncellenir
    "stok": {"urun_id": _I, "kategori": _K, "marka": _K, "baslangic_stok": _I, "net_degisim": _I, "stok": _I,
             "kritik": {"type": "boolean"}, "olay_sayisi": _L, "son_kafka_zamani": _T, "guncelleme": _T},
    "uyari": {"urun_id": _I, "kategori": _K, "marka": _K, "onceki_stok": _I, "stok": _I, "parti": _L,
              "son_kafka_zamani": _T, "uyari_zamani": _T, "gecikme_s": _F},
    "ciro": {"pencere": _T, "magaza_id": _I, "sehir": _K, "ciro": _D, "olay_sayisi": _L, "son_kafka_zamani": _T},
    # toplu (T1/T2) — günde bir kez
    "t1-urun": {"urun_id": _I, "kategori": _K, "marka": _K, "satis_adet": _L, "iade_adet": _L, "net_ciro": _D,
                "brut_kar": _D, "iade_orani": _D},
    "t2-magaza": {"magaza_id": _I, "sehir": _K, "metrekare": _I, "satis_sayisi": _L, "ciro": _D, "ciro_m2": _D},
    "t2-gun-saat": {"gun_no": _I, "gun": _K, "saat": _I, "satis_sayisi": _L, "ciro": _D, "gun_sayisi": _I,
                    "ort_gunluk_ciro": _D},
}


def _istek(yontem, yol, govde=None, ndjson=False):
    veri = None
    if govde is not None:
        veri = (govde if isinstance(govde, str) else json.dumps(govde)).encode("utf-8")
    r = urllib.request.Request(ES + yol, data=veri, method=yontem, headers={
        "Content-Type": "application/x-ndjson" if ndjson else "application/json"})
    bas, ara = time.time(), 2.0
    while True:
        try:
            with urllib.request.urlopen(r, timeout=30) as y:
                return json.loads(y.read() or b"{}")
        except urllib.error.HTTPError as e:
            if yontem == "HEAD" or e.code == 404:
                return None
            if e.code not in (429, 502, 503, 504) or time.time() - bas >= YENIDEN_DENEME_S:
                raise RuntimeError(f"ES {yontem} {yol}: {e.code} {e.read()[:300]!r}")
            neden = f"HTTP {e.code}"
        except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
            if time.time() - bas >= YENIDEN_DENEME_S:
                raise
            neden = str(getattr(e, "reason", e))[:80]
        print(f"ES_YENIDEN_DENEME {time.strftime('%H:%M:%S')} {yontem} {yol} · {neden} · {ara:.0f} s sonra "
              f"(beklenen {time.time() - bas:.0f}/{YENIDEN_DENEME_S:.0f} s)", flush=True)
        time.sleep(ara)
        BEKLEME["toplam_s"] += ara
        ara = min(ara * 2, 15.0)


def indeks_kur(ad, sil=False):
    """1 birincil parça (shard), 0 kopya: tek düğümlü kitte kopya atanamaz (sarı yerine yeşil küme).
    dynamic=strict: beklenmeyen alan gelirse yazma hata verir (sessizce yeni alan açılmaz)."""
    yol = "/" + ONEK + ad
    if sil:
        _istek("DELETE", yol)
    if _istek("GET", yol) is None:
        _istek("PUT", yol, {"settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "5s"},
                            "mappings": {"dynamic": "strict", "properties": SEMALAR[ad]}})


def _deger(v):
    if isinstance(v, dt.datetime):
        return (v if v.tzinfo else v.replace(tzinfo=dt.timezone.utc)).isoformat()
    if isinstance(v, dt.date):
        return v.isoformat()
    return v


def toplu_yaz(ad, satirlar, kimlik):
    """satirlar: dict listesi; kimlik: satırdan _id üreten fonksiyon. Hata olursa istisna fırlatır
    (akış partisi başarısız sayılır ve yeniden oynatılır — _id sabit olduğu için çift yazım olmaz)."""
    if not satirlar:
        return 0
    alanlar = set(SEMALAR[ad])
    govde = []
    for s in satirlar:
        govde.append(json.dumps({"index": {"_index": ONEK + ad, "_id": str(kimlik(s))}}))
        govde.append(json.dumps({k: _deger(v) for k, v in s.items() if k in alanlar}, ensure_ascii=False))
    y = _istek("POST", "/_bulk", "\n".join(govde) + "\n", ndjson=True)
    if y.get("errors"):
        hata = next(i["index"]["error"] for i in y["items"] if "error" in i["index"])
        raise RuntimeError(f"ES bulk hatası ({ad}): {hata}")
    return len(satirlar)

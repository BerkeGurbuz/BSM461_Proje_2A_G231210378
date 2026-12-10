# -*- coding: utf-8 -*-
"""Adım 12 — Z9 pano: Kibana'da "Satış — canlı stok ve ciro" panosunu kodla kurar (elle tıklama yok, tekrarlanabilir).

  docker compose --profile pano up -d
  docker compose exec -T araclar python analiz/pano_kur.py
  → http://localhost:5601/app/dashboards#/view/satis-pano

Veri: Elasticsearch satis-* indeksleri. Akış indeksleri (stok, uyari, ciro) is/akis_satis.py --es ile her 30 s'de,
toplu indeksler (t1-urun, t2-*) is/es_yukle.py ile günde bir kez güncellenir. Pano 30 s'de bir kendini yeniler.
"""
import json, urllib.request

KIBANA = "http://kibana:5601"
MAVI, TURUNCU = "#257de0", "#f47230"


def istek(yontem, yol, govde):
    r = urllib.request.Request(KIBANA + yol, data=json.dumps(govde).encode(), method=yontem,
                               headers={"Content-Type": "application/json", "kbn-xsrf": "true"})
    with urllib.request.urlopen(r, timeout=30) as y:
        return json.loads(y.read())


def nesne(tur, kimlik, ozellik, referans=()):
    istek("POST", f"/api/saved_objects/{tur}/{kimlik}?overwrite=true",
          {"attributes": ozellik, "references": list(referans)})
    print("kuruldu:", tur, kimlik)


# ── Veri görünümleri (tablolar için) ──
for kimlik, desen, zaman in [("dv-satis-stok", "satis-stok", None), ("dv-satis-uyari", "satis-uyari", "uyari_zamani")]:
    ozellik = {"title": desen, "name": desen}
    if zaman:
        ozellik["timeFieldName"] = zaman
    nesne("index-pattern", kimlik, ozellik)


def vega(kimlik, baslik, spec):
    spec = {"$schema": "https://vega.github.io/schema/vega-lite/v5.json",   # başlık panelde
            "config": {"axis": {"gridColor": "#e7e7e7", "labelColor": "#666666", "titleColor": "#666666"},
                       "view": {"stroke": None}}, **spec}
    nesne("visualization", kimlik, {
        "title": baslik, "description": "", "uiStateJSON": "{}",
        "visState": json.dumps({"title": baslik, "type": "vega", "aggs": [],
                                "params": {"spec": json.dumps(spec, ensure_ascii=False, indent=1)}}),
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                  "filter": []})}})


# 1) A2 — son 1 saatte mağaza başına net ciro sıralaması (son 12 adet 5 dk'lık pencerenin toplamı)
vega("satis-a2-siralama", "A2 · Son 1 saat — mağaza başına net ciro (TL)", {
    "data": {"url": {"index": "satis-ciro", "body": {
        "size": 0, "query": {"range": {"pencere": {"gte": "now-1h"}}},
        "aggs": {"m": {"terms": {"field": "magaza_id", "size": 20, "order": {"c": "desc"}},
                       "aggs": {"c": {"sum": {"field": "ciro"}}, "s": {"terms": {"field": "sehir", "size": 1}}}}}}},
        "format": {"property": "aggregations.m.buckets"}},
    "transform": [{"calculate": "datum.s.buckets[0].key + ' #' + datum.key", "as": "magaza"}],
    "mark": {"type": "bar", "color": MAVI, "cornerRadiusEnd": 3},
    "encoding": {"y": {"field": "magaza", "type": "nominal", "sort": "-x", "title": None},
                 "x": {"field": "c.value", "type": "quantitative", "title": "Net ciro (TL)"},
                 "tooltip": [{"field": "magaza", "title": "Mağaza"},
                             {"field": "c.value", "title": "Net ciro", "format": ",.0f"}]}})

# 2) A2 — 5 dk'lık pencerelerde toplam ciro (panonun zaman aralığına uyar)
vega("satis-a2-zaman", "A2 · 5 dk'lık pencerelerde toplam net ciro (TL)", {
    "data": {"url": {"index": "satis-ciro", "body": {
        "size": 0, "query": {"range": {"pencere": {"%timefilter%": True}}},
        "aggs": {"z": {"date_histogram": {"field": "pencere", "fixed_interval": "5m"},
                       "aggs": {"c": {"sum": {"field": "ciro"}}}}}}},
        "format": {"property": "aggregations.z.buckets"}},
    "mark": {"type": "line", "color": MAVI, "strokeWidth": 2, "point": {"size": 40, "filled": True}},
    "encoding": {"x": {"field": "key", "type": "temporal", "title": None, "axis": {"format": "%H:%M"}},
                 "y": {"field": "c.value", "type": "quantitative", "title": "Net ciro (TL)"},
                 "tooltip": [{"field": "key", "type": "temporal", "title": "Pencere", "format": "%H:%M"},
                             {"field": "c.value", "title": "Net ciro", "format": ",.0f"}]}})

# 3) T2 — gün × saat ısı haritası (toplu, 14 gün)
vega("satis-t2-isi", "T2 · Gün × saat — ortalama günlük ciro (milyon TL, 14 gün)", {
    "data": {"url": {"index": "satis-t2-gun-saat", "body": {"size": 200, "query": {"match_all": {}}}},
             "format": {"property": "hits.hits"}},
    "transform": [{"calculate": "['','Pazar','Pazartesi','Salı','Çarşamba','Perşembe','Cuma','Cumartesi']"
                                "[datum._source.gun_no]", "as": "gun"},
                  {"calculate": "(datum._source.gun_no + 5) % 7", "as": "sira"},
                  {"calculate": "datum._source.ort_gunluk_ciro / 1e6", "as": "ciro_m"}],
    "mark": {"type": "rect"},
    "encoding": {"x": {"field": "_source.saat", "type": "ordinal", "title": "Saat"},
                 "y": {"field": "gun", "type": "ordinal", "title": None, "sort": {"field": "sira"}},
                 "color": {"field": "ciro_m", "type": "quantitative", "title": "M TL",
                           "scale": {"range": ["#cce3fd", "#84b9f3", "#338ced", "#1b64be", "#0e3d7e"]}},
                 "tooltip": [{"field": "gun"}, {"field": "_source.saat", "title": "saat"},
                             {"field": "ciro_m", "title": "M TL", "format": ".1f"}]}})

# 4) T1 — kategori bazında net ciro ve brüt kâr (toplu)
vega("satis-t1-kategori", "T1 · Kategori bazında net ciro ve brüt kâr (milyar TL, 14 gün)", {
    "data": {"url": {"index": "satis-t1-urun", "body": {
        "size": 0, "aggs": {"k": {"terms": {"field": "kategori", "size": 20},
                                  "aggs": {"c": {"sum": {"field": "net_ciro"}}, "b": {"sum": {"field": "brut_kar"}}}}}}},
        "format": {"property": "aggregations.k.buckets"}},
    "transform": [{"calculate": "datum.c.value / 1e9", "as": "Net ciro"},
                  {"calculate": "datum.b.value / 1e9", "as": "Brüt kâr"},
                  {"fold": ["Net ciro", "Brüt kâr"], "as": ["olcu", "deger"]}],
    "mark": {"type": "bar", "cornerRadiusEnd": 3},
    "encoding": {"y": {"field": "key", "type": "nominal", "title": None, "sort": "-x"},
                 "yOffset": {"field": "olcu"},
                 "x": {"field": "deger", "type": "quantitative", "title": "milyar TL"},
                 "color": {"field": "olcu", "type": "nominal", "title": None,
                           "scale": {"domain": ["Net ciro", "Brüt kâr"], "range": [MAVI, TURUNCU]}},
                 "tooltip": [{"field": "key", "title": "kategori"}, {"field": "olcu"},
                             {"field": "deger", "format": ".2f"}]}})


# ── Tablolar (kayıtlı aramalar) ──
def arama(kimlik, baslik, dv, sorgu, sutunlar, siralama):
    nesne("search", kimlik, {
        "title": baslik, "columns": sutunlar, "sort": [siralama],
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({
            "query": {"query": sorgu, "language": "kuery"}, "filter": [],
            "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}},
        [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": dv}])


arama("satis-a1-kritik", "A1 · Kritik stoktaki ürünler (stok < 20)", "dv-satis-stok", "kritik : true",
      ["urun_id", "kategori", "marka", "stok", "olay_sayisi", "guncelleme"], ["stok", "asc"])
arama("satis-a1-uyari", "A1 · Son stok uyarıları", "dv-satis-uyari", "",
      ["urun_id", "kategori", "onceki_stok", "stok", "gecikme_s"], ["uyari_zamani", "desc"])

# ── Pano ──
yerlesim = [("satis-a1-kritik", "search", 0, 0, 24, 15), ("satis-a1-uyari", "search", 24, 0, 24, 15),
            ("satis-a2-siralama", "visualization", 0, 15, 24, 17), ("satis-a2-zaman", "visualization", 24, 15, 24, 17),
            ("satis-t2-isi", "visualization", 0, 32, 28, 15), ("satis-t1-kategori", "visualization", 28, 32, 20, 15)]
paneller, referanslar = [], []
for i, (kimlik, tur, x, y, w, h) in enumerate(yerlesim):
    paneller.append({"type": tur, "panelIndex": str(i), "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)},
                     "embeddableConfig": {}, "panelRefName": f"panel_{i}"})
    referanslar.append({"name": f"panel_{i}", "type": tur, "id": kimlik})
nesne("dashboard", "satis-pano", {
    "title": "Satış — canlı stok ve ciro (G231210378)",
    "description": "Akış (A1, A2) her 30 s; toplu (T1, T2) günde bir. Kaynak: Elasticsearch satis-*",
    "panelsJSON": json.dumps(paneller), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
    "timeRestore": True, "timeFrom": "now-1h", "timeTo": "now", "refreshInterval": {"pause": False, "value": 30000},
    "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}},
    referanslar)
print("pano: http://localhost:5601/app/dashboards#/view/satis-pano")

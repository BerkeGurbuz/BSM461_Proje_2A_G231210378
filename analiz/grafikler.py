# -*- coding: utf-8 -*-
"""Adım 8 — T1/T2 grafikleri (rapor §7).   Yerel Python'da çalışır (spark imajında matplotlib yok):

  pip install matplotlib pandas
  python analiz/grafikler.py          # girdi: analiz/sonuc/*.csv (is/toplu_is.py yazar) → çıktı: rapor/sekil/*.png

Renkler: dataviz başvuru paleti (sıralı mavi rampa; kategorik 1 = mavi, 2 = turuncu), doğrulayıcıdan geçti.
"""
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap

KOK = Path(__file__).resolve().parent.parent
SONUC, SEKIL = KOK / "analiz" / "sonuc", KOK / "rapor" / "sekil"
SEKIL.mkdir(parents=True, exist_ok=True)

MUREKKEP, IKINCIL, IZGARA, EKSEN = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
MAVI, TURUNCU = "#257de0", "#f47230"
RAMPA = LinearSegmentedColormap.from_list("mavi", ["#cce3fd", "#84b9f3", "#338ced", "#1b64be", "#0e3d7e"])

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "text.color": MUREKKEP,
    "axes.edgecolor": EKSEN, "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL, "ytick.color": IKINCIL,
    "axes.spines.top": False, "axes.spines.right": False, "figure.dpi": 150, "savefig.bbox": "tight",
})
GUN_TR = {1: "Pazar", 2: "Pazartesi", 3: "Salı", 4: "Çarşamba", 5: "Perşembe", 6: "Cuma", 7: "Cumartesi"}
SIRA = [2, 3, 4, 5, 6, 7, 1]   # pazartesiden pazara


# ── Şekil 1 (T2): gün × saat — ortalama günlük ciro ısı haritası ──
gs = pd.read_csv(SONUC / "t2_gun_saat.csv")
tablo = gs.pivot(index="gun_no", columns="saat", values="ort_gunluk_ciro").reindex(SIRA) / 1e6
fig, ax = plt.subplots(figsize=(8, 3.4))
im = ax.imshow(tablo.values, cmap=RAMPA, aspect="auto")
ax.set_xticks(range(len(tablo.columns)), [f"{s:02d}" for s in tablo.columns])
ax.set_yticks(range(len(tablo.index)), [GUN_TR[g] for g in tablo.index])
ax.set_xlabel("Saat (Europe/Istanbul)")
for s in ax.spines.values():
    s.set_visible(False)
ax.tick_params(length=0)
# Seçici etiket: yalnızca en yüksek 3 hücre
duz = tablo.stack().sort_values(ascending=False)
for (g, s), v in duz.head(3).items():
    ax.text(list(tablo.columns).index(s), list(tablo.index).index(g), f"{v:.0f}",
            ha="center", va="center", color="white", fontsize=8, fontweight="bold")
cb = fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02)
cb.outline.set_visible(False)
cb.set_label("Ortalama günlük ciro (milyon TL)", color=IKINCIL)
ax.set_title("Satış cirosu gün ve saate göre — 14 günün ortalaması", loc="left", fontsize=10, color=MUREKKEP)
fig.savefig(SEKIL / "sekil1_gun_saat_ciro.png")
plt.close(fig)

# ── Şekil 2 (T2): mağaza başına m² cirosu ──
m = pd.read_csv(SONUC / "t2_magaza.csv").sort_values("ciro_m2")
fig, ax = plt.subplots(figsize=(7, 4.6))
etiket = [f"{r.sehir} #{r.magaza_id} ({r.metrekare} m²)" for r in m.itertuples()]
ax.barh(etiket, m["ciro_m2"] / 1e3, color=MAVI, height=0.7, edgecolor="white", linewidth=1)
ax.xaxis.grid(True, color=IZGARA, linewidth=0.6)
ax.set_axisbelow(True)
ax.tick_params(axis="y", length=0)
ax.set_xlabel("14 günlük ciro / metrekare (bin TL)")
for y in [0, len(m) - 1]:   # seçici etiket: en düşük ve en yüksek
    v = m["ciro_m2"].iloc[y] / 1e3
    ax.text(v + 10, y, f"{v:,.0f}".replace(",", "."), va="center", fontsize=8, color=MUREKKEP)
ax.set_title("Mağaza başına metrekare cirosu", loc="left", fontsize=10)
fig.savefig(SEKIL / "sekil2_magaza_m2_ciro.png")
plt.close(fig)

# ── Şekil 3 (T1): kategori bazında net ciro ve brüt kâr ──
k = pd.read_csv(SONUC / "t1_kategori.csv").sort_values("net_ciro")
fig, ax = plt.subplots(figsize=(7, 3.8))
y = range(len(k))
h = 0.38
ax.barh([i + h / 2 + 0.01 for i in y], k["net_ciro"] / 1e9, height=h, color=MAVI, label="Net ciro")
ax.barh([i - h / 2 - 0.01 for i in y], k["brut_kar"] / 1e9, height=h, color=TURUNCU, label="Brüt kâr")
ax.set_yticks(list(y), [f"{r.kategori}  (iade %{100*r.iade_orani:.1f})".replace(".", ",") for r in k.itertuples()])
for i, r in enumerate(k.itertuples()):
    ax.text(r.net_ciro / 1e9 + 0.02, i + h / 2, f"{r.net_ciro/1e9:.2f}".replace(".", ","), va="center", fontsize=7.5)
    ax.text(r.brut_kar / 1e9 + 0.02, i - h / 2, f"{r.brut_kar/1e9:.2f}".replace(".", ","), va="center", fontsize=7.5)
ax.xaxis.grid(True, color=IZGARA, linewidth=0.6)
ax.set_axisbelow(True)
ax.tick_params(axis="y", length=0)
ax.set_xlabel("milyar TL (14 gün; iadeler düşülmüş)")
ax.legend(frameon=False, loc="lower right")
ax.set_title("Kategori bazında net ciro ve brüt kâr", loc="left", fontsize=10)
fig.savefig(SEKIL / "sekil3_kategori_ciro_kar.png")
plt.close(fig)

print("yazıldı:", *sorted(p.name for p in SEKIL.glob("*.png")))

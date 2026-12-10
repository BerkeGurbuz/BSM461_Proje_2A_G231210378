# -*- coding: utf-8 -*-
"""Adım 16/18 — Markdown → HTML → PDF (Chrome ya da Edge, headless). Yerel Python 3 + `pip install markdown pymupdf`.

  python rapor/derle.py
  python rapor/pdf_yap.py rapor/RAPOR.md rapor/BSM461_Proje_2A_G231210378.pdf --png
  python rapor/pdf_yap.py rapor/SUNUM.html rapor/BSM461_Proje_2A_G231210378_sunum.pdf     # hazır HTML

Rapor düzeni (yalnızca .md girdi için):
  - Kapak, RAPOR.md'nin "1. Kapak" bölümündeki tablodan ve senaryo kartından kurulur (tek sayfa).
  - İçindekiler sayfa numaralı: PDF önce bir kez basılır, başlıkların sayfası PDF yer imlerinden okunur, sonra
    numaralar yazılıp yeniden basılır. PDF'te yer imleri (bölüm listesi) de kalır.
  - Yazı tipleri: başlıklar Cambria, gövde Calibri (Linux'ta aynı ölçülerdeki Caladea / Carlito), kod
    rapor/font/ klasöründeki Anonymous Pro (SIL OFL). Bütün yazılar en az 11 punto (yönerge, Bölüm 6).
  - PDF bilgileri (başlık, yazarlar, konu) grup bilgileriyle doldurulur.
Sonunda sayfa sayısını ve ana metnin (ekler hariç) 25 sayfa sınırına uyup uymadığını yazar.
"""
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

import markdown

try:
    import pymupdf as fitz
except ImportError:  # eski PyMuPDF sürümleri
    import fitz

SINIR = 25
YAZARLAR = "Berke Gürbüz, Emirhan Çoruh, Tarık Toplu"
PDF_BILGI = {
    "rapor": {"title": "BSM 461 Dönem Projesi Raporu — G231210378 · Mağaza zincirinde gerçek zamanlı satış ve stok takibi",
              "subject": "BSM 461 Büyük Veriye Giriş — Dönem Projesi Raporu (Şube 2A, Şablon 2)"},
    "sunum": {"title": "BSM 461 Dönem Projesi Sunumu — G231210378 · Mağaza zincirinde gerçek zamanlı satış ve stok takibi",
              "subject": "BSM 461 Büyük Veriye Giriş — Dönem Projesi Sunumu (Şube 2A, Şablon 2)"},
}

CSS = r"""
@font-face { font-family: "RKod"; src: url("font/AnonymousPro-Regular.ttf"); font-weight: 400; }
@font-face { font-family: "RKod"; src: url("font/AnonymousPro-Bold.ttf"); font-weight: 700; }

@page {
  size: A4; margin: 16.5mm 15mm 14.5mm 15mm;
  @top-left { content: "BSM 461 Büyük Veriye Giriş — Dönem Projesi Raporu"; font: 11pt Calibri, Carlito, sans-serif;
              color: #7f7f7f; vertical-align: bottom; padding-bottom: 2.5mm; border-bottom: 0.5pt solid #bfbfbf; }
  @top-right { content: "Grup G231210378"; font: 11pt Calibri, Carlito, sans-serif;
               color: #7f7f7f; vertical-align: bottom; padding-bottom: 2.5mm; border-bottom: 0.5pt solid #bfbfbf; }
  @bottom-center { content: counter(page); font: 11pt Calibri, Carlito, sans-serif; color: #404040;
                   vertical-align: top; padding-top: 3mm; }
}
@page :first { margin: 0;
  @top-left { content: none; border: none; } @top-right { content: none; border: none; } @bottom-center { content: none; } }

* { box-sizing: border-box; }
html { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
body { margin: 0; font-family: Calibri, Carlito, "Segoe UI", Arial, sans-serif; font-size: 11pt; line-height: 1.2;
       color: #000; }
:root { --lacivert: #1f3864; --mavi: #2e74b5; --cizgi: #a6a6a6; --zemin: #deeaf6; }

/* ── kapak ── */
.kapak { height: 297mm; overflow: hidden; break-after: page; padding: 20mm 22mm 14mm; display: flex;
         flex-direction: column; text-align: center; }
.k-kurum { font: 700 14pt/1.35 Cambria, Caladea, Georgia, serif; color: var(--lacivert); letter-spacing: 0.4pt; }
.k-ders { font: 700 12pt/1.4 Cambria, Caladea, Georgia, serif; color: #262626; margin-top: 5mm; letter-spacing: 0.3pt; }
.k-cizgi { border-top: 1.2pt solid var(--lacivert); width: 40mm; margin: 7mm auto; }
.k-baslik { font: 700 22pt/1.2 Cambria, Caladea, Georgia, serif; color: var(--lacivert); text-wrap: balance; }
.k-alt { font: italic 13pt/1.35 Cambria, Caladea, Georgia, serif; color: #404040; margin-top: 3mm; }
.k-kisiler { display: flex; justify-content: center; gap: 20mm; margin-top: 10mm; text-align: left; }
.k-et { font: 700 11pt Cambria, Caladea, Georgia, serif; color: var(--lacivert); letter-spacing: 0.6pt;
        border-bottom: 0.6pt solid var(--cizgi); padding-bottom: 1mm; margin-bottom: 1.5mm; }
.k-kisi { line-height: 1.5; }
.k-kisi code { margin-left: 3mm; background: none; }
.kapak table { text-align: left; }
.kapak table.kv { margin-top: 8mm; }
.kapak table.kv td:first-child { width: 33mm; }
.kapak .tb { text-align: left; margin-top: 6mm; }
table.senaryo td:nth-child(odd) { font-weight: 700; width: 20%; background: #f2f2f2; }
table.senaryo td:nth-child(even) { width: 30%; }
.kapak .not { text-align: justify; color: #262626; margin-top: 4mm; }
.k-yer { margin-top: auto; font: 700 12pt Cambria, Caladea, Georgia, serif; color: #262626; letter-spacing: 0.4pt; }

/* ── içindekiler ── */
.icindekiler { break-after: page; }
.ic-baslik { font: 700 16pt Cambria, Caladea, Georgia, serif; color: var(--lacivert); margin: 0 0 5mm; }
.ic-satir { display: flex; align-items: baseline; gap: 1.5mm; padding: 1.05mm 0; }
.ic-satir .no { flex: none; width: 8mm; font-weight: 700; }
.ic-satir .ad { flex: none; font-weight: 700; }
.ic-satir .zz { flex: none; color: #595959; }
.ic-satir .nokta { flex: 1; border-bottom: 1pt dotted #7f7f7f; transform: translateY(-1mm); margin: 0 1mm; }
.ic-satir .sf { flex: none; min-width: 7mm; text-align: right; }
.ic-satir.alt .no, .ic-satir.alt .ad { font-weight: 400; }
.ic-satir.alt { padding-left: 8mm; }
.ic-ek { font: 700 12pt Cambria, Caladea, Georgia, serif; color: var(--lacivert); margin: 5mm 0 1mm; }
.ic-not { color: #595959; margin: 1mm 0 0; }

/* ── bölümler ── */
h2 { font: 700 15pt/1.25 Cambria, Caladea, Georgia, serif; color: var(--lacivert); margin: 6.5mm 0 2.5mm;
     padding-bottom: 1.2mm; border-bottom: 0.8pt solid var(--lacivert); break-after: avoid; }
h2 .z { font-weight: 400; color: #595959; font-size: 12pt; }
h3 { font: 700 12.5pt/1.25 Cambria, Caladea, Georgia, serif; color: var(--mavi); margin: 4mm 0 1.3mm; break-after: avoid; }
p, li { margin: 1mm 0; }
ul, ol { margin: 1mm 0 2mm; padding-left: 6.5mm; }
li > p { margin: 0.6mm 0; }
a { color: var(--mavi); text-decoration: none; }
code { font-family: "RKod", Consolas, monospace; font-size: 11pt; background: #f2f2f2; padding: 0 0.5mm;
       overflow-wrap: anywhere; }
code.k { white-space: nowrap; overflow-wrap: normal; }
blockquote { margin: 2mm 0; padding: 1.5mm 3.5mm; border-left: 1mm solid var(--mavi); background: #f2f2f2; }
hr { display: none; }

.tb { margin: 3.4mm 0 1.2mm; break-after: avoid; }
table { width: 100%; border-collapse: collapse; font-size: 11pt; line-height: 1.14; margin: 0 0 3mm; }
thead { display: table-header-group; }
tr { break-inside: avoid; }
th, td { padding: 0.8mm 1.5mm; vertical-align: top; text-align: left; border: 0.5pt solid var(--cizgi); }
thead th { background: var(--zemin); font-weight: 700; }
table:not(:has(thead)) td:first-child { font-weight: 700; width: 24%; background: #f2f2f2; }

figure { margin: 3mm 0 4mm; break-inside: avoid; }
figure img { display: block; max-width: 100%; max-height: 74mm; margin: 0 auto 1.5mm; }
figcaption { text-align: center; color: #262626; padding: 0 6mm; }

#ek-a { break-before: page; }
#b13 { break-inside: avoid; }
"""


def chrome_bul():
    adaylar = [os.environ.get("CHROME"),
               r"C:\Program Files\Google\Chrome\Application\chrome.exe",
               r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
               os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"),
               r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
               "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
               shutil.which("google-chrome"), shutil.which("google-chrome-stable"),
               shutil.which("chromium"), shutil.which("chromium-browser"), shutil.which("msedge")]
    for a in adaylar:
        if a and os.path.exists(a):
            return a
    sys.exit("Chrome/Edge bulunamadı. Yolunu CHROME ortam değişkeniyle verin.")


def bas(html_yol, pdf_yol):
    komut = [chrome_bul(), "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
             "--generate-pdf-document-outline", "--run-all-compositor-stages-before-draw",
             "--virtual-time-budget=10000", f"--print-to-pdf={pdf_yol}", pathlib.Path(html_yol).as_uri()]
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        komut.insert(1, "--no-sandbox")
    subprocess.run(komut, check=True, capture_output=True, timeout=240)


def pdf_bilgisi(pdf_yol, tur):
    """PDF'in başlık, yazar, konu alanlarını grup bilgileriyle doldurur (yer imleri korunur)."""
    d = fitz.open(pdf_yol)
    m = dict(d.metadata or {})
    m.update(title=PDF_BILGI[tur]["title"], author=YAZARLAR, subject=PDF_BILGI[tur]["subject"],
             keywords="BSM 461, büyük veri, Kafka, Spark, Delta Lake, Elasticsearch, G231210378",
             creator="rapor/pdf_yap.py")
    d.set_metadata(m)
    gecici = pdf_yol + ".tmp"
    d.save(gecici, garbage=3, deflate=True)
    d.close()
    os.replace(gecici, pdf_yol)


def satir_ici(md):
    """Tek satırlık Markdown → HTML (<p> olmadan)."""
    h = markdown.markdown(md.strip())
    return re.sub(r"^<p>|</p>$", "", h)


# ── kapak ──
def kapak_html(kapak_md):
    kv = dict(re.findall(r"(?m)^\| ([^|]+?) \| (.+?) \|$", kapak_md.split("**Tablo 1.1")[0]))
    kv = {k.strip(): v.strip() for k, v in kv.items() if k.strip() not in ("", "---")}
    sen_md = kapak_md[kapak_md.index("**Tablo 1.1"):]
    sen_baslik = satir_ici(sen_md.split("\n", 1)[0])
    sen = [(a.strip(), b.strip()) for a, b in re.findall(r"(?m)^\| ([^|]+) \| ([^|]+) \|$", sen_md)
           if a.strip() not in ("Koşul", "---")]
    not_m = re.search(r"(?s)(\*\*Grup kodu notu\.\*\*.*?)\n\n", kapak_md)
    kurum = [x.strip() for x in kv["Kurum"].split("·")]
    ders = kv["Ders"].split(" — ")[0]
    uyeler = "".join(f'<div class="k-kisi">{m.group(1).strip()}<code>{m.group(2)}</code></div>'
                     for m in re.finditer(r"([^·(]+?) \((G\d+)\)", kv["Üyeler"]))
    satirlar = "".join(f"<tr><td>{k}</td><td>{satir_ici(kv[k])}</td></tr>"
                       for k in ("Grup kodu", "Şube", "Şablon", "Depo", "Teslim commit'i"))
    sen_satir = ""
    for i in range(0, len(sen), 2):
        sen_satir += "<tr>" + "".join(f"<td>{a}</td><td>{satir_ici(b)}</td>" for a, b in sen[i:i + 2]) + "</tr>"
    tarih = kv.get("Teslim tarihi", "")
    return f"""<div class="kapak">
<div class="k-kurum">{kurum[0].upper()}<br>{(kurum[1] + ' Bölümü').upper() if len(kurum) > 1 else ''}</div>
<div class="k-ders">{ders.upper()}<br>DÖNEM PROJESİ RAPORU</div>
<div class="k-cizgi"></div>
<div class="k-baslik">{kv['Başlık']}</div>
<div class="k-alt">{kv['Alt başlık']}</div>
<div class="k-kisiler"><div><div class="k-et">HAZIRLAYANLAR</div>{uyeler}</div>
<div><div class="k-et">DERS SORUMLUSU</div><div class="k-kisi">{kv.get('Ders sorumlusu', '')}</div></div></div>
<table class="kv"><tbody>{satirlar}</tbody></table>
<p class="tb">{sen_baslik}</p><table class="senaryo"><tbody>{sen_satir}</tbody></table>
<p class="not">{satir_ici(not_m.group(1)) if not_m else ''}</p>
<div class="k-yer">SAKARYA · {tarih.split(' ', 1)[-1].upper() if tarih else ''}</div>
</div>"""


# ── gövde ──
def bolum_bilgisi(ic):
    """h2 metni → (anahtar, numara, ad, Z kodları, id)."""
    metin = re.sub(r"<[^>]+>", "", ic).strip()
    if m := re.match(r"(\d+)\.\s+(.*)", metin):
        anahtar = no = m.group(1)
        ad, kimlik = m.group(2), f"b{anahtar}"
        no += "."
    elif m := re.match(r"Ek ([A-Z]) — (.*)", metin):
        anahtar, no, ad, kimlik = f"Ek {m.group(1)}", f"Ek {m.group(1)}", m.group(2), f"ek-{m.group(1).lower()}"
    else:
        anahtar, no, ad, kimlik = metin, "", metin, "kaynakca"
    zler = []
    if " — " in ad and re.fullmatch(r"Z\d+(,\s*Z\d+)*", ad.rsplit(" — ", 1)[1]):
        ad, z = ad.rsplit(" — ", 1)
        zler = re.findall(r"Z\d+", z)
    return anahtar, no, ad, zler, kimlik


def govde_html(govde_md):
    h = markdown.markdown(govde_md, extensions=["tables", "fenced_code", "attr_list", "md_in_html"])
    h = re.sub(r"<thead>\s*<tr>\s*(?:<th>\s*</th>\s*)+</tr>\s*</thead>", "", h)       # boş başlık satırı
    h = re.sub(r"<p><strong>(Tablo [0-9A-Z]+\.\d+)", r'<p class="tb"><strong>\1', h)
    h = re.sub(r"<code>([^<\s]{1,18})</code>", r'<code class="k">\1</code>', h)        # kısa kod bölünmesin
    h = re.sub(r"<p>(<img [^>]*>)\s*(<strong>Şekil.*?)</p>", r"<figure>\1<figcaption>\2</figcaption></figure>", h, flags=re.S)
    bolumler, cikti = [], []
    for parca in re.split(r"(?=<h2>)", h):
        m = re.match(r"<h2>(.*?)</h2>", parca, re.S)
        if not m:
            cikti.append(parca)
            continue
        anahtar, no, ad, zler, kimlik = bolum_bilgisi(m.group(1))
        bolumler.append(dict(anahtar=anahtar, no=no, ad=ad, zler=zler, kimlik=kimlik))
        baslik_metni = f"{no} {ad}".strip() if not anahtar.startswith("Ek") else f"{no} — {ad}"
        z = f' <span class="z">({", ".join(zler)})</span>' if zler else ""
        cikti.append(f'<section id="{kimlik}"><h2>{baslik_metni}{z}</h2>{parca[m.end():]}</section>')
    return "".join(cikti), bolumler


def icindekiler_html(bolumler, sayfalar):
    def satir(no, ad, zler, sf, alt=False):
        zz = f'<span class="zz">({", ".join(zler)})</span>' if zler else ""
        return (f'<div class="ic-satir{" alt" if alt else ""}"><span class="no">{no}</span><span class="ad">{ad}</span>'
                f'{zz}<span class="nokta"></span><span class="sf">{sf}</span></div>')
    ana = [satir("1.", "Kapak ve senaryo kartı", [], 1)]
    ana += [satir(b["no"], b["ad"], b["zler"], sayfalar.get(b["kimlik"], "00"))
            for b in bolumler if not b["anahtar"].startswith("Ek")]
    ekler = [satir(b["no"], b["ad"], [], sayfalar.get(b["kimlik"], "00"))
             for b in bolumler if b["anahtar"].startswith("Ek")]
    for i, e in enumerate(ekler):
        ekler[i] = e.replace('<span class="no">', '<span class="no" style="width:12mm">', 1)
    return (f'<div class="icindekiler"><div class="ic-baslik">İÇİNDEKİLER</div>{"".join(ana)}'
            f'<div class="ic-ek">EKLER</div>{"".join(ekler)}'
            f'<p class="ic-not">Ekler yönergedeki 25 sayfa sınırına dahil değildir. Bölüm başlıklarındaki Z kodları '
            f'yönergedeki zorunlu bileşenlerdir.</p></div>')


def rapor_html(md_yol, sayfalar):
    md = pathlib.Path(md_yol).read_text(encoding="utf-8")
    md = re.sub(r"\A# .*\n+", "", md)
    i1, i2 = md.index("## 1. Kapak"), md.index("## 2. ")
    govde, bolumler = govde_html(md[i2:])
    sayfa = (f'<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8">'
             f'<title>{PDF_BILGI["rapor"]["title"]}</title><meta name="author" content="{YAZARLAR}">'
             f'<style>{CSS}</style></head><body>{kapak_html(md[i1:i2])}{icindekiler_html(bolumler, sayfalar)}'
             f'{govde}</body></html>')
    return sayfa, bolumler


def baslik_sayfalari(pdf_yol, bolumler):
    """PDF yer imlerinden her h2'nin sayfası (yer imi yoksa metin araması)."""
    d = fitz.open(pdf_yol)
    yer = [(baslik, sf) for duzey, baslik, sf, *_ in d.get_toc(simple=False) if duzey == 1]
    if len(yer) == len(bolumler):
        return {b["kimlik"]: sf for b, (_, sf) in zip(bolumler, yer)}, d.page_count
    sonuc, bas_sf = {}, 2
    for b in bolumler:
        for i in range(bas_sf, d.page_count):
            if b["ad"][:28] in d[i].get_text():
                sonuc[b["kimlik"]] = i + 1
                bas_sf = i
                break
    return sonuc, d.page_count


def main():
    kaynak, hedef = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
    if not kaynak.endswith(".md"):
        bas(kaynak, hedef)
        pdf_bilgisi(hedef, "sunum" if "sunum" in os.path.basename(hedef).lower() else "rapor")
        print(f"{hedef}: {fitz.open(hedef).page_count} sayfa")
        return
    html_yol = kaynak[:-3] + ".html"
    sayfa, bolumler = rapor_html(kaynak, {})
    pathlib.Path(html_yol).write_text(sayfa, encoding="utf-8")
    with tempfile.TemporaryDirectory() as gecici:
        ilk = os.path.join(gecici, "ilk.pdf")
        bas(html_yol, ilk)
        sayfalar, _ = baslik_sayfalari(ilk, bolumler)
    sayfa, _ = rapor_html(kaynak, sayfalar)
    pathlib.Path(html_yol).write_text(sayfa, encoding="utf-8")
    bas(html_yol, hedef)
    son, toplam = baslik_sayfalari(hedef, bolumler)
    if son != sayfalar:
        print("UYARI: içindekiler sayfa numaraları ikinci basımda kaydı:", sayfalar, "→", son)
    pdf_bilgisi(hedef, "rapor")
    ana = son.get("ek-a", toplam + 1) - 1
    print(f"{hedef}: {toplam} sayfa · ana metin {ana} sayfa (sınır {SINIR}) {'TAMAM' if ana <= SINIR else 'AŞILDI'}")
    for b in bolumler:
        print(f"  s.{son.get(b['kimlik'], '?'):>2}  {b['no']:>5}  {b['ad']}")
    if "--png" in sys.argv:
        klasor = os.path.join(os.path.dirname(hedef), "_onizleme")
        os.makedirs(klasor, exist_ok=True)
        for f in pathlib.Path(klasor).glob("s[0-9][0-9].png"):
            f.unlink()
        for i, s in enumerate(fitz.open(hedef)):
            s.get_pixmap(dpi=70).save(os.path.join(klasor, f"s{i + 1:02d}.png"))


if __name__ == "__main__":
    main()

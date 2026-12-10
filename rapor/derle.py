# -*- coding: utf-8 -*-
"""Adım 16 — rapor/RAPOR_TASLAK.md → rapor/RAPOR.md (bölüm sırası, başlık temizliği, teslim commit'i).

  python rapor/derle.py
  python rapor/pdf_yap.py rapor/RAPOR.md rapor/BSM461_Proje_2A_G231210378.pdf --png

Düzeltmeler her zaman RAPOR_TASLAK.md'ye yapılır; RAPOR.md bu betikle üretilir (elle düzenlemeyin).
Depoda `teslim` etiketi varsa kapaktaki "Teslim commit'i" satırına etiketin commit kimliği otomatik yazılır
(git tag teslim → git push origin teslim → python rapor/derle.py → python rapor/pdf_yap.py …).
"""
import re
import subprocess

s = open("rapor/RAPOR_TASLAK.md", encoding="utf-8").read()
govde = s[s.index("## 1. Kapak"):]
parcalar = re.split(r"(?m)^(?=## )", govde)
bolum = {}
for p in parcalar:
    if not p.strip():
        continue
    bas = p.split("\n", 1)[0]
    bas_yeni = re.sub(r" \((taslak|Adım[^)]*)\)", "", bas)
    p = bas_yeni + p[len(bas):]
    p = re.sub(r"\n---\s*$", "\n", p.rstrip()) + "\n\n"
    anahtar = re.match(r"## (\d+|Ek [A-Z]|Kaynakça)", bas_yeni).group(1)
    bolum[anahtar] = p
sira = [str(i) for i in range(1, 14)] + ["Kaynakça"] + sorted(k for k in bolum if k.startswith("Ek "))
eksik = [k for k in sira if k not in bolum]
assert not eksik, eksik

# Teslim commit'i: `teslim` etiketi varsa onun kimliği, yoksa taslaktaki yer tutucu kalır
try:
    sonuc = subprocess.run(["git", "rev-parse", "teslim^{commit}"], capture_output=True, text=True, timeout=20)
    teslim = sonuc.stdout.strip() if sonuc.returncode == 0 else ""
except (OSError, subprocess.SubprocessError):
    teslim = ""
if re.fullmatch(r"[0-9a-f]{40}", teslim):
    bolum["1"] = re.sub(r"(?m)^\| Teslim commit'i \|.*\|$", f"| Teslim commit'i | `{teslim}` |", bolum["1"])
    print("Teslim commit'i kapağa yazıldı:", teslim)
else:
    print("UYARI: `teslim` etiketi bulunamadı; kapakta yer tutucu kaldı (git tag teslim ile oluşturun).")

cikti = ["# BSM 461 Büyük Veriye Giriş — Dönem Projesi Raporu\n\n"] + [bolum[k] for k in sira]
open("rapor/RAPOR.md", "w", encoding="utf-8", newline="").write("".join(cikti))
print("RAPOR.md:", sum(len(x) for x in cikti), "karakter;", sira)
kalan = re.findall(r"TODO[^)]*", "".join(cikti))
if kalan:
    print(f"UYARI: {len(kalan)} TODO kaldı:")
    for t in kalan:
        print("  -", t[:90])

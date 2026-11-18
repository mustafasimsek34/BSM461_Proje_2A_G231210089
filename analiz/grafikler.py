"""Toplu sorgu CSV'lerinden iki analiz grafiği ve mimari şeması üretir."""
import argparse
import csv
import json
from collections import defaultdict
from datetime import date
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt


def csv_oku(yol):
    with yol.open(encoding="utf-8-sig", newline="") as dosya:
        return list(csv.DictReader(dosya))


def mimari(cikti):
    fig, ax = plt.subplots(figsize=(11.2, 4.4))
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    kutular = {
        "uretici": (.085, .49, "Satış üreticisi\nPython 3.12", "#e5eff4"),
        "kafka": (.27, .76, "Kafka 4.0.0\n8 bölüm", "#e2f0eb"),
        "akis": (.49, .76, "Spark 3.5.3\nAkış / checkpoint", "#e2f0eb"),
        "mongo": (.70, .76, "MongoDB 7.0\nCiro ve stok", "#e2f0eb"),
        "pano": (.91, .76, "Python 3.12\nPano", "#e2f0eb"),
        "s3": (.27, .23, "SeaweedFS 4.48\nS3 · JSONL", "#dfeaf8"),
        "toplu": (.49, .23, "Spark 3.5.3\nToplu SQL", "#dfeaf8"),
        "delta": (.70, .23, "Delta 3.2.1\nParquet · S3", "#dfeaf8"),
        "analiz": (.91, .23, "Python\nAnaliz grafikleri", "#dfeaf8"),
    }
    for basla, bitir in [
        ((.142, .56), (.219, .685)), ((.337, .76), (.402, .76)),
        ((.577, .76), (.624, .76)), ((.776, .76), (.840, .76)),
        ((.142, .42), (.212, .305)), ((.353, .23), (.424, .23)),
        ((.557, .23), (.632, .23)), ((.766, .23), (.835, .23)),
        ((.307, .314), (.445, .671))
    ]:
        ax.annotate("", bitir, basla, zorder=1,
                    arrowprops={"arrowstyle": "->", "color": "#4c6577", "lw": 1.4})
    for x, y, metin, renk in kutular.values():
        ax.text(x, y, metin, ha="center", va="center", fontsize=11, color="#193449", zorder=2,
                bbox={"boxstyle": "round,pad=.55", "fc": renk, "ec": "#7796aa"})
    ax.text(.405, .49, "Stok ve mağaza boyutları", fontsize=9, color="#4c6577")
    fig.savefig(cikti, dpi=180, bbox_inches="tight", pad_inches=.14)
    plt.close(fig)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--kanit", type=Path, default=Path("kanit"))
    p.add_argument("--cikti", type=Path)
    a = p.parse_args()
    cikti = a.cikti or a.kanit
    cikti.mkdir(parents=True, exist_ok=True)
    kategori = sorted(csv_oku(a.kanit / "sonuc_kategori.csv"), key=lambda r: float(r["toplam_ciro"]))
    oranlar = [float(r["iade_orani_yuzde"] or 0) for r in kategori]
    adlar = [r["kategori"] for r in kategori]
    fig, (ciro, iade) = plt.subplots(1, 2, sharey=True, figsize=(10, 4.5), layout="constrained")
    for ax in (ciro, iade):
        ax.set_axisbelow(True)
        ax.grid(axis="x", alpha=.18)
        ax.spines[["top", "right", "left"]].set_visible(False)
    ciro.barh(adlar, [float(r["toplam_ciro"]) / 1e9 for r in kategori], color="#086f75")
    iade.barh(adlar, oranlar, color="#c46336")
    ciro.set_xlabel("Brüt satış cirosu (milyar TL)")
    iade.set_xlabel("İade adedi / satış adedi (%)")
    fig.suptitle("Kategori bazında satış cirosu ve iade oranı", weight="bold")
    fig.savefig(cikti / "analiz-kategori.png", dpi=180)
    plt.close(fig)

    sehir, toplam = defaultdict(dict), defaultdict(float)
    for r in csv_oku(a.kanit / "sonuc_sehir_gunluk.csv"):
        gun = date.fromisoformat(r["tarih"])
        deger = float(r["gunluk_ciro"])
        sehir[r["sehir"]][gun] = deger
        toplam[r["sehir"]] += deger
    liderler = sorted(toplam, key=toplam.get, reverse=True)[:5]
    gunler = sorted({gun for satir in sehir.values() for gun in satir})
    fig, ax = plt.subplots(figsize=(10, 4.5), layout="constrained")
    for ad in liderler:
        ax.plot(gunler, [sehir[ad].get(gun, 0) / 1e6 for gun in gunler], marker="o", ms=3, label=ad)
    ax.xaxis.set_major_locator(mdates.AutoDateLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%d.%m"))
    ax.grid(axis="y", alpha=.18)
    ax.spines[["top", "right"]].set_visible(False)
    ax.set_ylabel("Günlük brüt ciro (milyon TL)")
    ax.set_xlabel("Tarih (Türkiye saati)")
    ax.set_title("Toplam cirosu en yüksek beş şehrin günlük satışı", weight="bold")
    ax.legend(ncol=len(liderler), loc="upper center", bbox_to_anchor=(.5, -.16), frameon=False)
    fig.savefig(cikti / "analiz-sehir.png", dpi=180)
    plt.close(fig)
    mimari(cikti / "mimari.png")

    lider = kategori[-1]
    iade_lideri = kategori[oranlar.index(max(oranlar))]
    bulgular = {
        "kategori": (f"{lider['kategori'].capitalize()} {float(lider['toplam_ciro']) / 1e9:.2f} milyar TL ile en yüksek "
                     f"ciroya ulaştı. En yüksek iade oranı %{float(iade_lideri['iade_orani_yuzde']):.2f} "
                     f"ile {iade_lideri['kategori']} kategorisinde görüldü."),
        "sehir": (f"{liderler[0]}, {toplam[liderler[0]] / 1e9:.2f} milyar TL ile dönem toplamında birinci oldu. "
                  f"İkinci sırada {toplam[liderler[1]] / 1e9:.2f} milyar TL ile {liderler[1]} yer aldı.")
                  if len(liderler) > 1 else f"{liderler[0]} toplam {toplam[liderler[0]] / 1e6:.2f} milyon TL ciro üretti.",
    }
    (cikti / "analiz-bulgular.json").write_text(json.dumps(bulgular, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()

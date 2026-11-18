"""MongoDB sonuçlarını beş saniyede bir yenileyen yerel satış panosu."""
import html
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pymongo.errors import PyMongoError

from satis_deposu import KRITIK_ESIK, SatisDeposu

DEPO = SatisDeposu(os.getenv("SATIS_DB", "satis_servis_v2"))
YENILEME = 5


def tl(kurus):
    return f"{kurus / 100:,.2f}".translate(str.maketrans(",.", ".,"))


def icerik():
    once = DEPO.db.ayar.find_one({"_id": "akis"})
    tarih = DEPO.son_tarih()
    ciro = DEPO.sehir_cirosu(tarih) if tarih else []
    stok = DEPO.kritik_stok()
    sonra = DEPO.db.ayar.find_one({"_id": "akis"})
    durum = "İlk akış grubu bekleniyor."
    if sonra and sonra.get("guncelleme"):
        an = sonra["guncelleme"].strftime("%d.%m.%Y %H:%M:%S UTC")
        durum = f"Son yazılan grup {sonra['son_batch']} · {an}"
    if once != sonra or (sonra and "yazilan_batch" in sonra):
        durum = "Akış grubu yazılıyor. Tablolarda geçici değerler görünebilir."
    en_yuksek = max((r["ciro_kurus"] for r in ciro), default=1) or 1
    sehirler = "".join(
        f'<tr><th scope="row">{html.escape(r["sehir"])}</th>'
        f'<td><meter min="0" max="{en_yuksek}" value="{r["ciro_kurus"]}"></meter></td>'
        f'<td>{tl(r["ciro_kurus"])} ₺</td><td>{r["islem_sayisi"]}</td></tr>'
        for r in ciro
    )
    urunler = "".join(
        f'<tr><th scope="row">#{r["_id"]}</th><td>{r["baslangic_stok"]}</td><td>{r["stok"]}</td></tr>'
        for r in stok
    )
    sehirler = sehirler or '<tr><td colspan="4">Henüz satış kaydı yok.</td></tr>'
    urunler = urunler or '<tr><td colspan="3">Kritik stok kaydı yok.</td></tr>'
    gun = html.escape(tarih) if tarih else "Satış günü bekleniyor"
    return f"""
    <header><h1>Satış ve stok</h1><p>{durum}</p></header>
    <main>
      <section><h2>Şehirlerin günlük cirosu</h2><p>{gun} · Türkiye saati</p>
        <table><thead><tr><th>Şehir</th><th>Dağılım</th><th>Ciro</th><th>İşlem</th></tr></thead>
        <tbody>{sehirler}</tbody></table>
      </section>
      <section><h2>Kritik stok</h2><p>{len(stok)} ürün · {KRITIK_ESIK} adet ve altı</p>
        <table><thead><tr><th>Ürün</th><th>Başlangıç</th><th>Güncel</th></tr></thead>
        <tbody>{urunler}</tbody></table>
      </section>
    </main>"""


class Pano(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/":
            self.send_error(404)
            return
        try:
            govde, kod = icerik(), 200
        except PyMongoError as hata:
            self.log_error("%s", hata)
            govde, kod = "<h1>Satış ve stok</h1><p>MongoDB bağlantısı bekleniyor.</p>", 503
        sayfa = f"""<!doctype html><html lang="tr"><head><meta charset="utf-8">
        <meta name="viewport" content="width=device-width,initial-scale=1">
        <meta http-equiv="refresh" content="{YENILEME}">
        <title>Satış ve stok</title>
        <style>
          *{{box-sizing:border-box}}body{{margin:auto;max-width:1200px;padding:32px 20px;
          background:#eff5f7;color:#172e3a;font:16px system-ui,sans-serif}}
          h1,h2,p{{margin:0 0 12px}}header{{background:#123444;color:#fff;padding:24px;
          border-radius:16px;margin-bottom:20px}} main{{display:grid;gap:20px;
          grid-template-columns:minmax(0,3fr) minmax(0,2fr)}}
          section{{border-radius:16px;background:#fff;padding:20px;overflow:auto}}
          table{{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}}
          th,td{{padding:10px 8px;border-bottom:1px solid #dce8ec;text-align:left}}
          meter{{width:100%;min-width:36px;accent-color:#087a75}}
          footer{{color:#355460;margin-top:18px}}
          @media(max-width:760px){{main{{grid-template-columns:1fr}}}}
        </style></head><body>{govde}
        <footer>Kaynak MongoDB · {YENILEME} saniyede bir yenilenir</footer></body></html>"""
        veri = sayfa.encode("utf-8")
        self.send_response(kod)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(veri)))
        self.end_headers()
        self.wfile.write(veri)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8050), Pano).serve_forever()

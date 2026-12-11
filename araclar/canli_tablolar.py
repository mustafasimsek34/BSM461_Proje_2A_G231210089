"""Panonun MongoDB sorgularını terminale beş saniyede bir, alt alta yazdırır."""
import os
import time
from datetime import datetime

from satis_deposu import KRITIK_ESIK, SatisDeposu


def goster(depo):
    gun = depo.son_tarih()
    sehirler = depo.sehir_cirosu(gun) if gun else []
    stoklar = depo.kritik_stok()
    print(f"\n==== {datetime.now().astimezone():%H:%M:%S %Z} | Satış günü: {gun or 'bekleniyor'} ====")
    print(f"{'Şehir':<18} {'Ciro (TL)':>18} {'İşlem sayısı':>14}")
    for r in sehirler:
        ciro = f"{r['ciro_kurus'] / 100:,.2f}".translate(str.maketrans(",.", ".,"))
        print(f"{r['sehir']:<18} {ciro:>18} {r['islem_sayisi']:>14}")
    if not sehirler:
        print("İlk satış grubu bekleniyor.")
    print(f"\nKritik stok (≤ {KRITIK_ESIK}) · {len(stoklar)} ürün · en düşük 10 stok")
    print(f"{'Ürün':<12} {'Başlangıç':>12} {'Güncel stok':>14}")
    for r in stoklar[:10]:
        print(f"{r['_id']:<12} {r['baslangic_stok']:>12} {r['stok']:>14}")
    if not stoklar:
        print("Kritik eşikte ürün yok.")
    print("Canlı satış panosu → http://localhost:8050/", flush=True)
    return bool(sehirler)


if __name__ == "__main__":
    depo = SatisDeposu(os.getenv("SATIS_DB", "satis_servis_v2"))
    try:
        while True:
            if goster(depo):
                time.sleep(5)
            else:
                while not depo.son_tarih():
                    time.sleep(1)
    except KeyboardInterrupt:
        pass

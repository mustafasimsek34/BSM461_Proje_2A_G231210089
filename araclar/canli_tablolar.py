"""Panonun MongoDB sorgularını terminale beş saniyede bir, alt alta yazdırır."""
import argparse
import os
import re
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oturum", help="Satış üreticisinin yazdırdığı oturum kimliği.")
    parser.add_argument("--gonderilen", type=int, help="Üreticinin raporladığı benzersiz olay sayısı.")
    args = parser.parse_args()
    if (args.oturum is None) != (args.gonderilen is None):
        parser.error("--oturum ve --gonderilen birlikte verilmelidir.")
    if args.oturum and (not re.fullmatch(r"[a-f0-9]{32}", args.oturum) or args.gonderilen < 0):
        parser.error("Geçerli üretici oturumu ve negatif olmayan olay sayısı girin.")
    depo = SatisDeposu(os.getenv("SATIS_DB", "satis_servis_v2"))
    if args.oturum:
        kayitlar = depo.db.olay.count_documents({"_id": {"$regex": f"^{args.oturum}-"}})
        print(f"Gönderilen: {args.gonderilen} | Defterdeki benzersiz olay: {kayitlar} "
              f"| Henüz defterde görünmeyen: {args.gonderilen - kayitlar}")
        raise SystemExit(0)
    try:
        while True:
            goster(depo)
            time.sleep(5)
    except KeyboardInterrupt:
        pass

"""Docker üzerinde gecikme, tekrar, checkpoint ve Kafka kesintisi deneyleri."""
import argparse
import json
import math
import platform
import subprocess
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event, Thread


def bekle(kosul, sure=180):
    bitis = time.monotonic() + sure
    while time.monotonic() < bitis:
        sonuc = kosul()
        if sonuc:
            return sonuc
        time.sleep(0.15)
    raise TimeoutError("MongoDB sonucu beklenen sürede görünmedi")


def p99(veri):
    return round(sorted(veri)[math.ceil(len(veri) * .99) - 1], 3)


def kapsayici(a):
    from confluent_kafka import Producer
    from ortak import KAFKA, SATIS_BOLUM, satis_konusu
    from satis_deposu import SatisDeposu

    if a.adim == "hazirla":
        satis_konusu(a.konu)
        return
    depo = SatisDeposu(a.db)
    basla = datetime.fromisoformat(a.an)
    onaylar, hatalar = [], []
    p = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True,
                  "partitioner": "murmur2", "message.timeout.ms": 4000 if a.adim == "kesinti" else 30000})

    def gonder(kimlik, an=basla, urun=1, adet=1, tur="satis", magaza=1, anahtar=None, konu=None):
        olay = {"olay_zamani": an.isoformat(), "siparis_id": kimlik, "magaza_id": magaza,
                "urun_id": urun, "adet": adet, "birim_fiyat": 10, "tur": tur}
        def onay(hata, mesaj):
            if hata:
                hatalar.append(str(hata))
            else:
                onaylar.append(mesaj.partition())
        p.produce(konu or a.konu, key=str(anahtar or kimlik).encode(),
                  value=json.dumps(olay).encode(), on_delivery=onay)
        p.poll(0)

    def bosalt():
        bekleyen = p.flush(35)
        if (bekleyen or hatalar) and a.adim != "kesinti":
            raise RuntimeError({"bekleyen": bekleyen, "ilk_hatalar": hatalar[:3]})

    def gorunur(kimlik):
        olay = depo.db.olay.find_one({"_id": kimlik})
        if olay:
            meta = depo.db.ayar.find_one({"_id": "akis"})
            return meta.get("son_batch", -1) >= olay["batch"]
        return False

    if a.adim == "su-isareti":
        for i in range(2):
            gonder(f"isaret-{i}", basla + timedelta(milliseconds=i), tur="iade")
            bosalt()
            bekle(lambda: gorunur(f"isaret-{i}"))
        zaman = time.monotonic()
        gec_sayi = round(a.adet * a.gec / 100)
        gec_kimlikler = set()
        gonderim, gorunme = {}, {}
        bitir = Event()

        def izle():
            son_batch = -1
            while not bitir.is_set():
                meta = depo.db.ayar.find_one({"_id": "akis"})
                if meta and meta.get("son_batch", -1) > son_batch:
                    batch = meta["son_batch"]
                    for olay in depo.db.olay.find({"batch": {"$gt": son_batch, "$lte": batch}}, {"_id": 1}):
                        gorunme[olay["_id"]] = time.monotonic()
                    son_batch = batch
                bitir.wait(.1)

        izleyici = Thread(target=izle, daemon=True)
        izleyici.start()
        try:
            for i in range(a.adet):
                kimlik = f"olay-{i:05}"
                gec = i * gec_sayi // a.adet != (i + 1) * gec_sayi // a.adet
                if gec:
                    gec_kimlikler.add(kimlik)
                # Geç olaylar 30–120 saniye aralığına eşit aralıklarla yayılır.
                yas = round(30 + 90 * (len(gec_kimlikler) - 1) / max(gec_sayi - 1, 1)) if gec else 0
                gonderim[kimlik] = time.monotonic()
                gonder(kimlik, basla - timedelta(seconds=yas) if gec else basla + timedelta(seconds=1),
                       urun=i % 499 + 1)
                time.sleep(max(0, zaman + (i + 1) / a.hiz - time.monotonic()))
            bosalt()
            # Her bölümde bariyere ulaşıldığında önceki kayıtların hepsi tüketilmiştir.
            bolumler = {}
            for i in range(1000):
                kimlik = f"bariyer-{i}"
                gonder(kimlik, basla + timedelta(seconds=2), tur="iade")
                bosalt()
                bolumler.setdefault(onaylar[-1], kimlik)
                if len(bolumler) == SATIS_BOLUM:
                    break
            assert len(bolumler) == SATIS_BOLUM
            bekle(lambda: all(kimlik in gorunme for kimlik in bolumler.values()))
        finally:
            bitir.set()
            izleyici.join()
        alinanlar = {s["_id"] for s in depo.db.olay.find({"_id": {"$regex": "^olay-"}}, {"_id": 1})}
        gecikmeler = [gorunme[kimlik] - gonderim[kimlik] for kimlik in alinanlar]
        sonuc = {"gonderilen": a.adet, "alinan": len(alinanlar),
                 "gec_gonderilen": gec_sayi, "gec_atilan": len(gec_kimlikler - alinanlar),
                 "toplam_kayip": a.adet - len(alinanlar), "olay_saniye": a.hiz,
                 "watermark_dakika": a.watermark, "gec_orani_yuzde": a.gec,
                 "olaydan_mongo_p99_s": p99(gecikmeler), "olaydan_mongo_en_yavas_s": round(max(gecikmeler), 3)}
        assert sonuc["toplam_kayip"] == sonuc["gec_atilan"], sonuc
    elif a.adim == "kural":
        stok = depo.db.stok.find_one({"_id": 500})["baslangic_stok"]
        adet = max(1, stok - 19)
        gecikmeler = []
        for i, tur in enumerate(("satis", "iade", "stok_girisi")):
            kimlik = f"kural-{i}"
            simdi = datetime.now(timezone.utc)
            zaman = time.perf_counter()
            gonder(kimlik, simdi, urun=500, adet=adet if i == 0 else 3, tur=tur)
            if i == 0:
                gonder(kimlik, simdi, urun=500, adet=adet, tur=tur)
            bosalt()
            bekle(lambda: gorunur(kimlik))
            gecikmeler.append(round(time.perf_counter() - zaman, 3))
            beklenen = stok - adet + i * 3
            assert depo.db.stok.find_one({"_id": 500})["stok"] == beklenen
            assert (500 in {r["_id"] for r in depo.kritik_stok()}) == (beklenen <= 20)

        tarih = depo.son_tarih()
        sorgular = {"sehir": lambda: depo.sehir_cirosu(tarih), "kritik": depo.kritik_stok}
        sorgu_p99 = {}
        for ad, sorgu in sorgular.items():
            for _ in range(10):
                sorgu()
            sureler = []
            for _ in range(200):
                zaman = time.perf_counter()
                sorgu()
                sureler.append((time.perf_counter() - zaman) * 1000)
            sorgu_p99[ad] = p99(sureler)
        sonuc = {"stok_baslangic": stok, "stok_son": stok - adet + 6,
                 "ayni_satis_kafka_kopyasi": 2, "ayni_satis_defter_kaydi": depo.db.olay.count_documents({"_id": "kural-0"}),
                 "olaydan_mongodb_saniye": gecikmeler, "mongo_p99_ms": sorgu_p99, "sorgu_tekrari": 200}
    elif a.adim == "biriktir":
        gonder("yeniden-baslat", urun=500, adet=2)
        bosalt()
        assert not gorunur("yeniden-baslat")
        sonuc = {"spark_dururken_kafka_onayi": len(onaylar)}
    elif a.adim in ("dogrula", "toparlandi"):
        kimlik = "yeniden-baslat" if a.adim == "dogrula" else "toparlandi"
        if a.adim == "toparlandi":
            gonder(kimlik, urun=500, adet=2)
            bosalt()
        bekle(lambda: gorunur(kimlik))
        stoklar, cirolar, islemler = Counter(), Counter(), Counter()
        for olay in depo.db.olay.find():
            satis = olay["tur"] == "satis"
            stoklar[olay["urun_id"]] += -olay["adet"] if satis else olay["adet"]
            if satis:
                anahtar = f"{olay['tarih']}|{olay['sehir']}"
                cirolar[anahtar] += olay["kurus"]
                islemler[anahtar] += 1
        assert depo.db.stok.count_documents({}) == 500
        assert depo.db.ciro.count_documents({}) == len(cirolar)
        assert all(r["stok"] == r["baslangic_stok"] + stoklar[r["_id"]] for r in depo.db.stok.find())
        assert all((r["ciro_kurus"], r["islem_sayisi"]) == (cirolar[r["_id"]], islemler[r["_id"]])
                   for r in depo.db.ciro.find())
        sonuc = {"olay": kimlik, "defter_kaydi": depo.db.olay.count_documents({"_id": kimlik}),
                 "stok_ve_ciro_defterle_uyumlu": True,
                 "checkpoint_id": depo.db.ayar.find_one({"_id": "akis"})["checkpoint_id"]}
    elif a.adim == "kesinti":
        gonder("kesinti-sirasinda", urun=500)
        bosalt()
        assert not onaylar and hatalar
        sonuc = {"kafka_onayi": len(onaylar), "teslim_hatasi": hatalar}
    else:
        # Aynı gerçek, grup koduna özgü üretici örneğini iki Kafka anahtarıyla yolla.
        import random
        from uretici import uretec
        ornek = uretec("satis", random.Random(0), "G231210089")
        satirlar = [ornek(basla) for _ in range(a.adet)]
        sonuc = {}
        for alan in ("urun_id", "siparis_id"):
            konu = f"{a.konu}-{alan}"
            satis_konusu(konu)
            onaylar.clear()
            for r in satirlar:
                gonder(r["siparis_id"], urun=r["urun_id"], adet=r["adet"], tur=r["tur"],
                       magaza=r["magaza_id"], anahtar=r[alan], konu=konu)
            bosalt()
            sayilar = [onaylar.count(i) for i in range(SATIS_BOLUM)]
            assert sum(sayilar) == a.adet
            sonuc[alan] = {"bolumler": sayilar, "en_yogun_ortalamaya_oran": round(max(sayilar) * SATIS_BOLUM / a.adet, 3)}
    print(json.dumps(sonuc, ensure_ascii=False))


def ana_makine(a):
    kimlik = time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:5]
    klasor = Path(a.kanit) / kimlik
    klasor.mkdir(parents=True)
    compose = ["docker", "compose", "--profile", "servis"]
    sonuc = {"makine": platform.platform(), "olay_saniye": a.hiz, "deneyler": []}

    def calistir(*komut, izinli=(0,), stderr=False):
        islem = subprocess.run(komut, capture_output=True, text=True, encoding="utf-8", errors="replace")
        with (klasor / "komutlar.log").open("a", encoding="utf-8") as dosya:
            dosya.write(f"{datetime.now(timezone.utc).isoformat()} $ {' '.join(komut)}\n{islem.stdout}{islem.stderr}\n")
        if islem.returncode not in izinli:
            raise RuntimeError(f"{' '.join(komut)} çıkış {islem.returncode}: {islem.stderr[-1800:]}")
        return islem.stdout + (islem.stderr if stderr else "")

    def dan(adim, konu, db, watermark=2, gec=5, adet=a.adet):
        cikti = calistir(*compose, "exec", "-T", "araclar", "python", "araclar/akis_deneyi.py",
                         "--adim", adim, "--konu", konu, "--db", db, "--an", datetime.now(timezone.utc).isoformat(),
                         "--watermark", str(watermark), "--gec", str(gec), "--adet", str(adet), "--hiz", str(a.hiz))
        return json.loads(cikti.strip().splitlines()[-1]) if adim != "hazirla" else None

    calistir(*compose, "up", "-d", "--wait", "araclar", "spark", "mongo")
    calistir(*compose, "run", "--rm", "--no-deps", "s3-kur")
    calistir(*compose, "exec", "-T", "araclar", "python", "araclar/uretici.py",
             "--sablon", "satis", "--grup", "G231210089", "--boyutlar")
    if a.cikti == "s3":
        konu = f"deney-s3-{kimlik}"
        db = konu.replace("-", "_")
        dan("hazirla", konu, db)
        calistir(*compose, "run", "-d", "--no-deps", "--name", konu,
                 "-e", f"SATIS_DB={db}", "-e", f"SATIS_KONU={konu}", "-e", "SATIS_WATERMARK=2 minutes",
                 "satis-akis", "/opt/spark/bin/spark-submit", "--master", "local[2]",
                 "is/akis_iskelet.py", "--sablon", "satis", "--cikti", "s3")
        try:
            dan("su-isareti", konu, db, adet=20)
            sonuc["kural_ve_gecikme"] = dan("kural", konu, db)
            calistir("docker", "stop", konu)
            sonuc["checkpoint_birikim"] = dan("biriktir", konu, db)
            calistir("docker", "start", konu)
            sonuc["checkpoint_dogrulama"] = dan("dogrula", konu, db)
            satir = calistir(*compose, "exec", "-T", "spark", "/opt/spark/bin/spark-submit",
                             "--master", "local[2]", "--conf", "spark.ui.enabled=false",
                             "is/akis_s3_dogrula.py", db)
            sonuc["s3_dogrulama"] = json.loads(satir.strip().splitlines()[-1])
        finally:
            calistir("docker", "stop", konu)
            (klasor / "spark.log").write_text(calistir("docker", "logs", konu, stderr=True), encoding="utf-8")
            calistir("docker", "rm", konu)
            (klasor / "sonuc.json").write_text(json.dumps(sonuc, ensure_ascii=False, indent=2), encoding="utf-8")
        print(klasor / "sonuc.json")
        return
    sonuc["docker"] = json.loads(calistir("docker", "info", "--format",
                                        '{"cpu":{{.NCPU}},"bellek_bayt":{{.MemTotal}},"surum":{{json .ServerVersion}}}'))
    sonuc["kafka_bolumleri"] = dan("bolum", f"bolum-{kimlik}", "kullanilmiyor", adet=4000)
    for index, (wm, gec) in enumerate(((1, 5), (2, 5), (2, 30))):
        konu = f"deney-{kimlik}-{index}"
        db = konu.replace("-", "_")
        dan("hazirla", konu, db)
        calistir(*compose, "run", "-d", "--no-deps", "--name", konu, "-e", f"SATIS_DB={db}",
                 "-e", f"SATIS_KONU={konu}", "-e", f"SATIS_WATERMARK={wm} minutes", "satis-akis")
        try:
            sonuc["deneyler"].append(dan("su-isareti", konu, db, wm, gec))
            if index == 1:
                sonuc["kural_ve_gecikme"] = dan("kural", konu, db)
                calistir("docker", "stop", konu)
                try:
                    sonuc["checkpoint_birikim"] = dan("biriktir", konu, db)
                finally:
                    calistir("docker", "start", konu)
                sonuc["checkpoint_dogrulama"] = dan("dogrula", konu, db)
                if a.kirilma:
                    try:
                        calistir(*compose, "stop", "kafka")
                        sonuc["kafka_kesintisi"] = dan("kesinti", konu, db)
                    finally:
                        calistir(*compose, "up", "-d", "--wait", "kafka")
                    try:
                        sonuc["kafka_toparlanma"] = dan("toparlandi", konu, db)
                    except RuntimeError:
                        calistir("docker", "restart", konu)
                        sonuc["kafka_toparlanma"] = dan("toparlandi", konu, db)
                        sonuc["kafka_toparlanma"]["spark_yeniden_baslatildi"] = True
        finally:
            calistir("docker", "stop", konu)
            (klasor / f"spark-{index}.log").write_text(calistir("docker", "logs", konu, stderr=True), encoding="utf-8")
            calistir("docker", "rm", konu)
            (klasor / "sonuc.json").write_text(json.dumps(sonuc, ensure_ascii=False, indent=2), encoding="utf-8")
    print(klasor / "sonuc.json")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--adim")
    p.add_argument("--konu")
    p.add_argument("--db")
    p.add_argument("--an")
    p.add_argument("--watermark", type=int, default=2)
    p.add_argument("--gec", type=int, default=5)
    p.add_argument("--adet", type=int, default=200)
    p.add_argument("--hiz", type=int, default=50)
    p.add_argument("--kanit", default="kanit/akis-deneyleri")
    p.add_argument("--cikti", choices=("mongo", "s3"), default="mongo",
                   help="s3 ile ayrı bir S3 ve MongoDB yeniden başlatma deneyi yapar.")
    p.add_argument("--kirilma", action="store_true", help="Yerel Kafka hizmetini geçici olarak durdur")
    a = p.parse_args()
    kapsayici(a) if a.adim else ana_makine(a)

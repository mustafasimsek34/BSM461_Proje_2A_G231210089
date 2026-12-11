"""Satış akışının MongoDB yazma ve sorgulama modeli."""
from collections import Counter
from datetime import datetime, timezone

from pymongo import MongoClient, UpdateOne

from ortak import MONGO_ADRES

KRITIK_ESIK = 20


class SatisDeposu:
    def __init__(self, veritabani):
        self.client = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=3000,
                                  connectTimeoutMS=3000, socketTimeoutMS=10000, tz_aware=True)
        self.db = self.client[veritabani]

    def hazirla(self, kimlik, konu, watermark, urunler):
        meta = {"_id": "akis", "checkpoint_id": kimlik, "konu": konu, "watermark": watermark}
        self.db.ayar.update_one({"_id": "akis"}, {"$setOnInsert": meta}, upsert=True)
        eski = self.db.ayar.find_one({"_id": "akis"})
        if any(eski[k] != v for k, v in meta.items()):
            raise RuntimeError("MongoDB akış kimliği uyuşmuyor. Aynı checkpoint ve ayarları kullanın.")
        if not eski.get("stok_alt_sinir"):
            self.db.olay.create_index([("batch", 1), ("partition", 1), ("offset", 1)])
            self.db.stok.update_many({"stok": {"$lt": 0}}, {"$set": {"stok": 0}})
            self.db.ayar.update_one({"_id": "akis"}, {"$set": {"stok_alt_sinir": True}})
        if eski.get("hazir"):
            return
        self.db.olay.create_index("batch")
        self.db.ciro.create_index([("tarih", 1), ("ciro_kurus", -1), ("sehir", 1)])
        self.db.stok.create_index([("stok", 1), ("_id", 1)])
        self.db.stok.bulk_write([
            UpdateOne({"_id": urun}, {"$setOnInsert": {"stok": stok, "baslangic_stok": stok}}, upsert=True)
            for urun, stok in urunler.items()
        ], ordered=False)
        self.db.ayar.update_one({"_id": "akis"}, {"$set": {"hazir": True}})

    def yaz(self, satirlar, batch):
        self.db.ayar.update_one({"_id": "akis"}, {"$set": {"yazilan_batch": batch}})
        yazma = []
        for satir in satirlar:
            veri = satir.asDict()
            kimlik = veri.pop("siparis_id")
            yazma.append(UpdateOne({"_id": kimlik}, {"$setOnInsert": {**veri, "batch": batch}}, upsert=True))
            if len(yazma) == 1000:
                self.db.olay.bulk_write(yazma, ordered=False)
                yazma.clear()
        if yazma:
            self.db.olay.bulk_write(yazma, ordered=False)

        stoklar = {r["_id"]: r["stok"] for r in self.db.stok.find({}, {"stok": 1})}
        degisen = set()
        kuruslar, islemler = Counter(), Counter()
        for olay in self.db.olay.find({"batch": batch}).sort([("partition", 1), ("offset", 1)]):
            satis = olay["tur"] == "satis"
            urun = olay["urun_id"]
            fark = -olay["adet"] if satis else olay["adet"]
            stoklar[urun] = max(0, stoklar[urun] + fark)
            degisen.add(urun)
            if satis:
                anahtar = (olay["tarih"], olay["sehir"])
                kuruslar[anahtar] += olay["kurus"]
                islemler[anahtar] += 1

        simdi = datetime.now(timezone.utc)
        for (tarih, sehir), kurus in kuruslar.items():
            anahtar = {"_id": f"{tarih}|{sehir}"}
            self.db.ciro.update_one(anahtar, {"$setOnInsert": {
                "tarih": tarih, "sehir": sehir, "ciro_kurus": 0, "islem_sayisi": 0}}, upsert=True)
            self.db.ciro.update_one({**anahtar, "son_batch": {"$ne": batch}},
                                    {"$inc": {"ciro_kurus": kurus, "islem_sayisi": islemler[tarih, sehir]},
                                     "$set": {"son_batch": batch, "guncelleme": simdi}})
        for urun in degisen:
            self.db.stok.update_one({"_id": urun, "son_batch": {"$ne": batch}},
                                    {"$set": {"stok": stoklar[urun], "son_batch": batch, "guncelleme": simdi}})
        self.db.ayar.update_one({"_id": "akis"}, {"$set": {"son_batch": batch, "guncelleme": simdi},
                                                "$unset": {"yazilan_batch": ""}})

    def son_tarih(self):
        satir = self.db.ciro.find_one(sort=[("tarih", -1)], projection={"tarih": 1})
        return satir["tarih"] if satir else None

    def sehir_cirosu(self, tarih):
        return list(self.db.ciro.find({"tarih": tarih}, {"_id": 0, "sehir": 1, "ciro_kurus": 1,
                                                        "islem_sayisi": 1})
                    .sort([("ciro_kurus", -1), ("sehir", 1)]))

    def kritik_stok(self):
        return list(self.db.stok.find({"stok": {"$lte": KRITIK_ESIK}}, {"stok": 1, "baslangic_stok": 1})
                    .sort([("stok", 1), ("_id", 1)]))

"""Satış projesinin iki toplu analiz sorgusu."""
from pyspark.sql import functions as F


def kategori_sorgusu(tablo, urunler):
    return (tablo.join(urunler, "urun_id")
            .groupBy("kategori")
            .agg(
                F.round(F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat")).otherwise(0)), 2)
                .alias("toplam_ciro"),
                F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"),
                F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"))
            .withColumn("iade_orani_yuzde", F.round(100 * F.col("iade_adedi") / F.col("satis_adedi"), 2))
            .orderBy(F.desc("toplam_ciro")))


def sehir_sorgusu(tablo, magazalar):
    return (tablo.filter(F.col("tur") == "satis")
            .join(F.broadcast(magazalar), "magaza_id")
            .groupBy("sehir", "tarih")
            .agg(F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("gunluk_ciro"),
                 F.count("siparis_id").alias("islem_sayisi"))
            .orderBy("tarih", F.desc("gunluk_ciro")))

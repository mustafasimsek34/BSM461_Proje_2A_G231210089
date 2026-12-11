"""Mevcut Delta tablosunda aynı toplu sorguları Spark UI için çalıştırır."""
import argparse
import time

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession, functions as F
from toplu_sorgular import kategori_sorgusu, sehir_sorgusu


p = argparse.ArgumentParser(description=__doc__)
p.add_argument("--bekle", type=int, default=180)
a = p.parse_args()
spark = SparkSession.builder.appName("toplu-satis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
print("Spark UI → http://localhost:4040/", flush=True)
try:
    tablo = spark.read.format("delta").load("s3a://tablolar/satis")
except AnalysisException as hata:
    if hata.getErrorClass() != "PATH_NOT_FOUND":
        raise
    print("Satış Delta tablosu henüz oluşmadı. README adım 6’daki toplu üretim ve analiz komutlarını çalıştırıp bu komutu tekrarlayın.", flush=True)
    print("Spark UI denetimi için küçük bir Spark işi çalıştırılıyor.", flush=True)
    spark.range(100).count()
else:
    urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")
    magazalar = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/magazalar.csv")
    print(f"Kategori sayısı {len(kategori_sorgusu(tablo, F.broadcast(urunler)).collect())}.", flush=True)
    print(f"Şehir ve gün satırları {len(sehir_sorgusu(tablo, magazalar).collect())}.", flush=True)
print(f"SPARK_UI_HAZIR · {a.bekle} saniye açık → http://localhost:4040/", flush=True)
time.sleep(a.bekle)
spark.stop()

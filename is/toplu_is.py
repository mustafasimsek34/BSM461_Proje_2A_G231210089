# -*- coding: utf-8 -*-
import argparse, csv, os, time, uuid
from contextlib import redirect_stdout
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from toplu_sorgular import kategori_sorgusu, sehir_sorgusu

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["satis"])
ap.add_argument("--tekrar", type=int, default=3)
ap.add_argument("--ui-bekle", type=int, default=0, help="Spark UI için iş sonunda açık kalma süresi (saniye)")
ap.add_argument("--kanit", default="/kit/kanit", help="Bu çalıştırmanın çıktı klasörü")
a = ap.parse_args()
if a.tekrar < 1:
    ap.error("--tekrar en az 1 olmalı")

spark = (SparkSession.builder
         .appName(f"toplu-{a.sablon}")
         .config("spark.sql.session.timeZone", "Europe/Istanbul")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
print("Spark UI → http://localhost:4040/", flush=True)

os.makedirs(a.kanit, exist_ok=True)
olcumler = []

def ekle_olcum(kategori, metrik, deger, birim, aciklama=""):
    olcumler.append([kategori, metrik, deger, birim, aciklama])
    print(f"[ÖLÇÜM] {kategori} | {metrik}: {deger} {birim} ({aciklama})")

def s3_boyut_ve_sayi(yol):
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(conf)
    if not fs.exists(p):
        return 0, 0
    it = fs.listFiles(p, True)
    toplam_bayt = 0
    dosya_sayisi = 0
    while it.hasNext():
        f = it.next()
        if not f.getPath().getName().startswith(("_", ".")):
            toplam_bayt += f.getLen()
            dosya_sayisi += 1
    return dosya_sayisi, toplam_bayt

HAM = "s3a://ham/satis/"
PARQUET = "s3a://islenmis/satis/"
TABLO = "s3a://tablolar/satis"
KARANTINA = "s3a://tablolar/satis_karantina"

# 1. Elle Şema Vererek Ham Veriyi Oku (Z2 - Schema-on-read optimizasyonu)
sema = StructType([
    StructField("olay_zamani", StringType(), True),
    StructField("siparis_id", StringType(), True),
    StructField("magaza_id", IntegerType(), True),
    StructField("urun_id", IntegerType(), True),
    StructField("adet", IntegerType(), True),
    StructField("birim_fiyat", DoubleType(), True),
    StructField("tur", StringType(), True),
])

alanlar = F.array(*(F.lit(ad) for ad in sema.fieldNames()))
ham = (spark.read.text(HAM)
       .select(F.from_json("value", sema).alias("olay"),
               F.from_json("value", "map<string,string>").alias("ham_alanlar"))
       .select("olay.*",
               F.col("ham_alanlar").isNull().alias("gecersiz_json"),
               (F.size(F.array_except(alanlar, F.map_keys("ham_alanlar"))) > 0).alias("eksik_alan"),
               (F.size(F.array_intersect(alanlar, F.map_keys(F.map_filter(
                   "ham_alanlar", lambda _, deger: deger.isNull())))) > 0).alias("null_alan"),
               (F.size(F.array_intersect(alanlar, F.map_keys(F.map_filter(
                   "ham_alanlar", lambda _, deger: F.trim(deger) == "")))) > 0).alias("bos_metin"))
       .withColumn("olay_ts", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_ts")))
ham.cache()
kalite_ozeti = ham.agg(F.count("*").alias("toplam"),
                      *[F.count_if(ad).alias(ad)
                        for ad in ("eksik_alan", "null_alan", "bos_metin", "gecersiz_json")]).first()
toplam_ham = kalite_ozeti["toplam"]
ekle_olcum("Z2_Format", "JSON_Satir_Sayisi", toplam_ham, "satir", "Ham veri toplam kayit")
for ad, metrik, aciklama in (
    ("eksik_alan", "Eksik_Alanli_Kayit", "En az bir beklenen anahtar bulunmuyor"),
    ("null_alan", "Null_Degerli_Kayit", "En az bir beklenen anahtar açıkça JSON null"),
    ("bos_metin", "Bos_Metinli_Kayit", "En az bir beklenen alan boş metin"),
    ("gecersiz_json", "Gecersiz_JSON_Kayit", "JSON nesnesine ayrıştırılamayan satır"),
):
    ekle_olcum("Z10_Kalite", metrik, kalite_ozeti[ad], "satir", aciklama)

# 2. Kirli Veri Analizi ve Temizleme (Z10)
gecerlilik = F.coalesce(
    F.col("olay_ts").isNotNull() & (F.length(F.trim("siparis_id")) > 0) &
    F.col("urun_id").between(1, 500) & F.col("magaza_id").between(1, 20) &
    (F.col("adet") > 0) & (F.col("birim_fiyat") > 0) &
    ~F.isnan("birim_fiyat") & F.col("tur").isin("satis", "iade", "stok_girisi"),
    F.lit(False)
)
eksik_null = ham.filter(~gecerlilik)
kirli_sayisi = eksik_null.count()
eksik_null.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(KARANTINA)

gecerli = ham.filter(gecerlilik).select(*sema.fieldNames(), "olay_ts", "tarih")
gecerli_sayisi = gecerli.count()
temiz = gecerli.dropDuplicates(["siparis_id"]).cache()
temiz_sayisi = temiz.count()
tekrar_sayisi = gecerli_sayisi - temiz_sayisi
assert toplam_ham == kirli_sayisi + tekrar_sayisi + temiz_sayisi

ekle_olcum("Z10_Kalite", "Kirli_Eksik_Kayit", kirli_sayisi, "adet", "Karantinaya ayrılan benzersiz ham satır sayısı")
ekle_olcum("Z10_Kalite", "Tekrar_Eden_Kayit", tekrar_sayisi, "adet", "Ayni siparis_id tekrari")
ekle_olcum("Z10_Kalite", "Temiz_Kayit_Sayisi", temiz_sayisi, "adet", "Analize giren net kayit")

# 3. Sıkıştırma Kodekleri ve Boyut Karşılaştırması (Z2, Z4)
json_dosya, json_bayt = s3_boyut_ve_sayi(HAM)
ekle_olcum("Z2_Format", "Ham_JSON_Boyut", json_bayt, "bayt", f"{json_dosya} JSONL dosyası")
ekle_olcum("Z1_Olcek", "Ortalama_Olay", round(json_bayt / toplam_ham, 3), "bayt", "Satır sonu dahil")

# İki biçim aynı kayıtları ve aynı seçili sütunları kullanır.
ornek = temiz.select(*sema.fieldNames()).repartition(8)
json_hedef = "s3a://islenmis/test_json/"
ornek.write.mode("overwrite").json(json_hedef)
json_dosya, json_bayt = s3_boyut_ve_sayi(json_hedef)
ekle_olcum("Z2_Format", "Kontrol_JSON_Boyut", json_bayt, "bayt", f"{json_dosya} dosya")

okuyucular = {"JSON": lambda: spark.read.schema(sema).json(json_hedef)}

for kodek in ["snappy", "zstd", "gzip"]:
    hedef = f"s3a://islenmis/test_{kodek}/"
    t0 = time.time()
    ornek.write.mode("overwrite").option("compression", kodek).parquet(hedef)
    yazma_sn = round(time.time() - t0, 2)

    okuyucular[f"Parquet_{kodek}"] = lambda hedef=hedef: spark.read.parquet(hedef)
    d_sayi, d_bayt = s3_boyut_ve_sayi(hedef)
    ekle_olcum("Z2_Kodek", f"Parquet_{kodek}_Boyut", d_bayt, "bayt", f"{d_sayi} dosya")
    ekle_olcum("Z2_Kodek", f"Parquet_{kodek}_Yazma", yazma_sn, "saniye", f"{temiz_sayisi} satır")

def format_sorgusu(oku):
    return oku().agg(F.count("*"), F.sum("adet")).first()


ham.unpersist()
temiz.unpersist()
spark.catalog.clearCache()
beklenen = format_sorgusu(okuyucular["JSON"])
for oku in okuyucular.values():
    assert format_sorgusu(oku) == beklenen  # JVM ve istemci ısınması ölçüm dışı
adlar = list(okuyucular)
for tekrar in range(a.tekrar):
    sira = tekrar % len(adlar)
    for ad in adlar[sira:] + adlar[:sira]:
        basla = time.perf_counter()
        sonuc = format_sorgusu(okuyucular[ad])
        sure = time.perf_counter() - basla
        assert sonuc == beklenen
        ekle_olcum("Z2_Ayni_Sorgu", f"{ad}_{tekrar + 1}", round(sure, 4), "saniye",
                   f"COUNT(*)={sonuc[0]}, SUM(adet)={sonuc[1]}")
temiz.cache()

# Ana Parquet çıktısını tarih bölümlemeli (partitionBy) olarak yaz
temiz.write.mode("overwrite").partitionBy("tarih").option("compression", "snappy").parquet(PARQUET)
pq_dosya, pq_bayt = s3_boyut_ve_sayi(PARQUET)
ekle_olcum("Z4_Depo", "Tarih_Bolumlu_Parquet_Dosya", pq_dosya, "adet",
           f"Toplam {pq_bayt} bayt, ort {round(pq_bayt/max(pq_dosya,1))} bayt/dosya")

# 4. Sıcak Nokta (Hot Spot) Analizi (Z3)
for anahtar in ["urun_id", "magaza_id"]:
    dagilim = temiz.groupBy(anahtar).count().orderBy(F.desc("count")).collect()
    en_buyuk = dagilim[0]["count"]
    pay = round(100 * en_buyuk / temiz_sayisi, 2)
    # 8 bölüme hash dağıtımı simülasyonu
    bolumler = temiz.withColumn("bolum", F.pmod(F.hash(F.col(anahtar)), F.lit(8))).groupBy("bolum").count().collect()
    sayilar = [r["count"] for r in bolumler]
    dengesizlik = round(max(sayilar) / (sum(sayilar) / 8), 2)
    ekle_olcum("Z3_Bolumleme", f"{anahtar}_EnBuyukPay", pay, "yuzde", f"En yogun anahtar: {dagilim[0][anahtar]}")
    ekle_olcum("Z3_Bolumleme", f"{anahtar}_MaxBolOrt_8Bolum", dengesizlik, "kat", "8 bolumde en dolu / ortalama")

# 5. Delta Lake Yazma ve Zaman Yolculuğu (Z7)
temiz.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("tarih").save(TABLO)
test_tablo = f"s3a://tablolar/satis-surum-deneyi/{uuid.uuid4().hex}"
temiz.write.format("delta").mode("errorifexists").partitionBy("tarih").save(test_tablo)
ek = min(temiz_sayisi, 100)
temiz.limit(ek).write.format("delta").mode("append").save(test_tablo)
print("\n--- DELTA LAKE GEÇMİŞİ (DESCRIBE HISTORY) ---")
spark.sql(f"DESCRIBE HISTORY delta.`{test_tablo}`").select("version", "timestamp", "operation").show(truncate=False)
v0_sayisi = spark.read.format("delta").option("versionAsOf", 0).load(test_tablo).count()
v1_sayisi = spark.read.format("delta").option("versionAsOf", 1).load(test_tablo).count()
assert (v0_sayisi, v1_sayisi) == (temiz_sayisi, temiz_sayisi + ek)
ekle_olcum("Z7_Delta", "Surum_0_Satir", v0_sayisi, "satir", test_tablo)
ekle_olcum("Z7_Delta", "Surum_1_Satir", v1_sayisi, "satir", f"{ek} ek satır, {test_tablo}")

# 6. Toplu Sorgular, Join Stratejisi Performans Ölçümü ve Explain (Z5)
tablo = spark.read.format("delta").load(TABLO)
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/magazalar.csv")

# Performans Kararı: Broadcast Join KAPALI (SortMergeJoin) vs AÇIK (BroadcastHashJoin) - 3'er tekrar
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
sureler_smj = []
for _ in range(3):
    t0 = time.time()
    s1 = kategori_sorgusu(tablo, urunler)
    s1.collect()
    sureler_smj.append(time.time() - t0)

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760") # 10 MB Broadcast açık
sureler_bhj = []
for _ in range(3):
    t0 = time.time()
    s1_opt = kategori_sorgusu(tablo, F.broadcast(urunler))
    s1_opt.collect()
    sureler_bhj.append(time.time() - t0)

ort_smj = round(sum(sureler_smj) / 3, 3)
ort_bhj = round(sum(sureler_bhj) / 3, 3)
ekle_olcum("Z5_Performans", "SortMergeJoin_Ort_3Tekrar", ort_smj, "saniye", "Broadcast kapali join")
ekle_olcum("Z5_Performans", "BroadcastJoin_Ort_3Tekrar", ort_bhj, "saniye", "Broadcast acik join")

# Explain çıktısını kanit/explain-1.txt dosyasına kaydet
def df_to_csv(df, dosya_yolu):
    satirlar = df.collect()
    with open(dosya_yolu, "w", newline="", encoding="utf-8") as f:
        yazici = csv.writer(f)
        yazici.writerow(df.columns)
        for r in satirlar:
            yazici.writerow([r[c] for c in df.columns])

def explain_kaydet(df, ad):
    with open(os.path.join(a.kanit, ad), "w", encoding="utf-8") as f, redirect_stdout(f):
        df.explain(mode="formatted")


explain_kaydet(s1_opt, "explain-1.txt")
print("\n--- TOPLU SORGU 1: KATEGORİ BAZLI CİRO VE İADE ORANI ---")
s1_opt.show(truncate=False)
df_to_csv(s1_opt, os.path.join(a.kanit, "sonuc_kategori.csv"))

# Toplu Sorgu 2: Şehir ve Mağaza Bazlı Günlük Satış Performansı
s2 = sehir_sorgusu(tablo, magazalar)
print("\n--- TOPLU SORGU 2: ŞEHİR VE GÜNLÜK SATIŞ PERFORMANSI ---")
s2.show(15, truncate=False)
df_to_csv(s2, os.path.join(a.kanit, "sonuc_sehir_gunluk.csv"))
explain_kaydet(s2, "explain-2.txt")

# Tüm ölçümleri kanit/olcumler.csv dosyasına yaz
with open(os.path.join(a.kanit, "olcumler.csv"), "w", newline="", encoding="utf-8") as f:
    yazici = csv.writer(f)
    yazici.writerow(["Kategori", "Metrik", "Deger", "Birim", "Aciklama"])
    yazici.writerows(olcumler)

print("\n[TAMAMLANDI] Tum olcumler kanit/olcumler.csv ve kanit/explain-1.txt dosyalarina kaydedildi.")
if a.ui_bekle:
    print(f"Spark UI için {a.ui_bekle} saniye bekleniyor (http://localhost:4040).", flush=True)
    time.sleep(a.ui_bekle)
spark.stop()

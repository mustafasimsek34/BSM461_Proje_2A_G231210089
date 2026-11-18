"""Ayrı bir S3 tablosunda Delta yayınından hemen önce süreç kesintisi."""
import argparse
import json
import os

from pyspark.sql import SparkSession


p = argparse.ArgumentParser(description=__doc__)
p.add_argument("adim", choices=["kur", "kes", "dogrula"])
p.add_argument("yol")
a = p.parse_args()
if not a.yol.startswith("s3a://tablolar/atomiklik-deneyi/"):
    p.error("Deney için s3a://tablolar/atomiklik-deneyi/ altında yeni bir yol girin")

spark = SparkSession.builder.appName(f"delta-atomiklik-{a.adim}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

if a.adim == "kur":
    spark.range(1000).write.format("delta").mode("errorifexists").save(a.yol)
    spark.range(1000, 1100).write.format("delta").mode("append").save(a.yol)
elif a.adim == "kes":
    # Delta 3.2.1 iç API'si, yeni Parquet nesnelerini yazar. Commit bundan sonra yapılır.
    delta_log = spark._jvm.org.apache.spark.sql.delta.DeltaLog.forTable(spark._jsparkSession, a.yol)
    txn = delta_log.startTransaction()
    dosyalar = txn.writeFiles(spark.range(1100, 1200).coalesce(1)._jdf)
    assert dosyalar.size() > 0
    print(json.dumps({"olay": "Parquet yazıldı, süreç Delta commit öncesi kesildi",
                      "hazirlanan_dosya": dosyalar.apply(0).path(),
                      "hazirlanan_dosya_sayisi": dosyalar.size()}), flush=True)
    os._exit(91)
else:
    gecmis = [r.asDict() for r in spark.sql(f"DESCRIBE HISTORY delta.`{a.yol}`")
              .select("version", "operation").collect()]
    delta = spark.read.format("delta")
    v0 = delta.option("versionAsOf", 0).load(a.yol).count()
    v1 = spark.read.format("delta").option("versionAsOf", 1).load(a.yol).count()
    guncel = spark.read.format("delta").load(a.yol).count()
    fiziksel = spark.read.parquet(a.yol).count()
    assert [r["version"] for r in gecmis] == [1, 0]
    assert (v0, v1, guncel, fiziksel) == (1000, 1100, 1100, 1200)
    print(json.dumps({"yol": a.yol, "gecmis": gecmis, "v0": v0, "v1": v1, "delta_guncel": guncel,
                      "dogrudan_parquet": fiziksel}, ensure_ascii=False), flush=True)

spark.stop()

"""Kafka satış olaylarını MongoDB'deki ciro ve stok görünümlerine işler."""
import argparse
import json
import os
import sys
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "araclar"))
from ortak import KAFKA, SATIS_KONU
from satis_deposu import SatisDeposu


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sablon", required=True, choices=["satis"])
    parser.add_argument("--konu", default=os.getenv("SATIS_KONU", SATIS_KONU))
    parser.add_argument("--veritabani", default=os.getenv("SATIS_DB", "satis_servis_v2"))
    parser.add_argument("--checkpoint", default=os.getenv("SATIS_CHECKPOINT"))
    parser.add_argument("--watermark", default=os.getenv("SATIS_WATERMARK", "2 minutes"))
    parser.add_argument("--tetikleme", default=os.getenv("SATIS_TETIKLEME", "5 seconds"))
    parser.add_argument("--cikti", choices=["mongo", "s3"], default=os.getenv("SATIS_CIKTI", "mongo"),
                        help="s3 seçildiğinde MongoDB panosuna ek olarak Delta olay tablosu yazılır.")
    args = parser.parse_args()
    checkpoint = Path(args.checkpoint or f"/checkpoint/{args.veritabani}").resolve()
    spark = (SparkSession.builder.appName("akis-satis")
             .config("spark.sql.session.timeZone", "Europe/Istanbul")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    magazalar = spark.read.option("header", True).schema(
        "magaza_id INT, sehir STRING, metrekare INT"
    ).csv("s3a://ham/boyut/satis/magazalar.csv").select("magaza_id", "sehir")
    stok = spark.read.option("header", True).schema(
        "urun_id INT, baslangic_stok INT"
    ).csv("s3a://ham/satis_baslangic_stok.csv")
    urunler = {r.urun_id: r.baslangic_stok for r in stok.collect()}
    if not urunler or None in urunler or None in urunler.values():
        raise ValueError("Başlangıç stok dosyası eksik veya geçersiz")

    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", KAFKA)
             .option("subscribe", args.konu).option("startingOffsets", "earliest")
             .option("failOnDataLoss", "true").load())
    sema = ("olay_zamani TIMESTAMP, siparis_id STRING, magaza_id INT, urun_id INT, "
            "adet INT, birim_fiyat DECIMAL(14,2), tur STRING")
    olaylar = (kafka.select(F.from_json(F.col("value").cast("string"), sema).alias("olay"),
                            "partition", "offset")
               .select("olay.*", "partition", "offset")
               .filter(F.col("olay_zamani").isNotNull() &
                       (F.col("olay_zamani") <= F.current_timestamp() + F.expr("INTERVAL 30 SECONDS")) &
                       (F.length(F.trim("siparis_id")) > 0) & (F.col("adet") > 0) &
                       (F.col("birim_fiyat") > 0) &
                       F.col("tur").isin("satis", "iade", "stok_girisi") &
                       F.col("urun_id").isin(list(urunler)))
               .join(F.broadcast(magazalar), "magaza_id")
               .withWatermark("olay_zamani", args.watermark)
               .dropDuplicatesWithinWatermark(["siparis_id"])
               .select("siparis_id", "urun_id", "tur", "adet", "sehir", "partition", "offset",
                       F.date_format("olay_zamani", "yyyy-MM-dd").alias("tarih"),
                       (F.col("birim_fiyat") * 100 * F.col("adet")).cast("long").alias("kurus")))
    depo = SatisDeposu(args.veritabani)
    delta = None
    if args.cikti == "s3":
        yol = f"s3a://tablolar/satis-akis/{args.veritabani}"
        if not DeltaTable.isDeltaTable(spark, yol):
            spark.createDataFrame([], olaylar.schema).write.format("delta").mode("errorifexists").save(yol)
        delta = DeltaTable.forPath(spark, yol)

    def yaz(batch, batch_id):
        kimlik = (checkpoint / "metadata").read_text(encoding="utf-8").splitlines()[0]
        depo.hazirla(json.loads(kimlik)["id"], args.konu, args.watermark, urunler)
        if delta is None:
            depo.yaz(batch.toLocalIterator(), batch_id)
            return
        batch.persist()
        try:
            if not batch.isEmpty():
                (delta.alias("hedef").merge(batch.alias("olay"), "hedef.siparis_id = olay.siparis_id")
                 .whenNotMatchedInsertAll().execute())
            depo.yaz(batch.toLocalIterator(), batch_id)
        finally:
            batch.unpersist()

    query = (olaylar.writeStream.foreachBatch(yaz).outputMode("append")
             .option("checkpointLocation", checkpoint.as_uri())
             .trigger(processingTime=args.tetikleme).start())
    son_batch = -1
    try:
        while not query.awaitTermination(2):
            for ilerleme in query.recentProgress:
                batch = ilerleme["batchId"]
                if batch > son_batch and ilerleme["numInputRows"]:
                    print("SPARK_PROGRESS " + json.dumps(ilerleme), flush=True)
                    son_batch = batch
    finally:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()

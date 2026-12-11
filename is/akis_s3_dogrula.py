"""Yeniden başlatma deneyi için S3 Delta tablosunda olay kimliğini doğrular."""

import argparse
import json

from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("veritabani")
    parser.add_argument("--olay", default="yeniden-baslat")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("akis-s3-dogrula").getOrCreate()
    try:
        yol = f"s3a://tablolar/satis-akis/{args.veritabani}"
        delta = spark.read.format("delta").load(yol)
        adet = delta.where(F.col("siparis_id") == args.olay).count()
        print(json.dumps({"yol": yol, "olay": args.olay, "delta_kaydi": adet}), flush=True)
        if adet != 1:
            raise RuntimeError(f"{args.olay} için bir kayıt bekleniyordu, bulunan: {adet}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

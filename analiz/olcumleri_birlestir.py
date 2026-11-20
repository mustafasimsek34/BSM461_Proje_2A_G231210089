"""Toplu, akış, UI ve kesinti ölçümlerini kanit/olcumler.csv dosyasında birleştirir."""
import argparse
import csv
import json
from pathlib import Path


ALANLAR = ["Kategori", "Metrik", "Deger", "Birim", "Aciklama"]
EK_KATEGORILER = {"Z3_Kafka", "Z8_Akis", "Z6_Mongo", "Z7_Atomiklik", "Z5_UI", "Z11_Kirilma"}


def birlestir(dizin):
    csv_yolu = dizin / "olcumler.csv"
    with csv_yolu.open(encoding="utf-8-sig", newline="") as dosya:
        satirlar = [r for r in csv.DictReader(dosya) if r["Kategori"] not in EK_KATEGORILER]

    def ekle(kategori, metrik, deger, birim, kaynak):
        satirlar.append(dict(zip(ALANLAR, (kategori, metrik, deger, birim, kaynak))))

    for yol in sorted(dizin.rglob("sonuc.json"), key=lambda p: p.parent.name, reverse=True):
        akis = json.loads(yol.read_text(encoding="utf-8"))
        kosullar = {(d["watermark_dakika"], d["gec_orani_yuzde"]) for d in akis.get("deneyler", [])}
        if kosullar == {(1, 5), (2, 5), (2, 30)} and akis.get("kafka_toparlanma"):
            break
    else:
        raise ValueError("Üç watermark koşulunu ve Kafka toparlanmasını içeren deney bulunamadı")
    kaynak = yol.relative_to(dizin).as_posix()
    for deney in akis["deneyler"]:
        etiket = f"{deney['watermark_dakika']}dk_{deney['gec_orani_yuzde']}yuzde"
        for ad, birim in (("gonderilen", "olay"), ("gec_gonderilen", "olay"), ("alinan", "olay"),
                          ("gec_atilan", "olay"), ("olay_saniye", "olay/s"), ("olaydan_mongo_p99_s", "s"),
                          ("olaydan_mongo_en_yavas_s", "s")):
            ekle("Z8_Akis", f"{etiket}_{ad}", deney[ad], birim, kaynak)
    for ad, sonuc in akis["kafka_bolumleri"].items():
        ekle("Z3_Kafka", f"{ad}_en_yogun_ortalamaya_oran", sonuc["en_yogun_ortalamaya_oran"], "kat", kaynak)
        for bolum, olaylar in enumerate(sonuc["bolumler"]):
            ekle("Z3_Kafka", f"{ad}_bolum_{bolum}", olaylar, "olay", kaynak)
    q = akis["kural_ve_gecikme"]
    for ad, deger in q["mongo_p99_ms"].items():
        ekle("Z6_Mongo", f"mongo_p99_{ad}", deger, "ms", f"{q['sorgu_tekrari']} tekrar, {kaynak}")
    ekle("Z8_Akis", "tekrar_satis_kafka_kopyasi", q["ayni_satis_kafka_kopyasi"], "olay", kaynak)
    ekle("Z8_Akis", "tekrar_satis_mongo_defteri", q["ayni_satis_defter_kaydi"], "olay", kaynak)
    if "kafka_kesintisi" in akis:
        ekle("Z11_Kirilma", "kafka_kapaliyken_onay", akis["kafka_kesintisi"]["kafka_onayi"], "olay", kaynak)
    for ad in ("checkpoint_dogrulama", "kafka_toparlanma"):
        if ad in akis:
            ekle("Z11_Kirilma", ad, akis[ad]["defter_kaydi"], "olay", kaynak)

    for yol in sorted(dizin.glob("delta-*.log"), reverse=True):
        log = yol.read_text(encoding="utf-8")
        son = next((r for r in log.splitlines() if r.startswith('{"yol"') and "delta_guncel" in r), None)
        if son and "beklenen 91" in log:
            delta = json.loads(son)
            if delta["v0"] >= 1_000_000:
                break
    else:
        raise ValueError("Milyon satırlık Delta atomiklik kanıtı bulunamadı")
    for ad in ("v0", "v1", "delta_guncel", "dogrudan_parquet"):
        ekle("Z7_Atomiklik", f"atomiklik_{ad}", delta[ad], "satir", yol.name)

    ui_yolu = dizin / "spark-ui-gorevler.json"
    ui = json.loads(ui_yolu.read_text(encoding="utf-8"))
    ekle("Z5_UI", "tamamlanan_gorev", ui["tamamlanan_gorevler"], "gorev", ui_yolu.name)
    dagilim = ui["dagilim"]
    for q, sure in zip(dagilim["quantiles"], dagilim["duration"]):
        ekle("Z5_UI", f"gorev_suresi_p{int(q * 100)}", sure, "ms", ui_yolu.name)

    gecici = csv_yolu.with_suffix(".csv.tmp")
    with gecici.open("w", encoding="utf-8", newline="") as dosya:
        yazici = csv.DictWriter(dosya, fieldnames=ALANLAR)
        yazici.writeheader()
        yazici.writerows(satirlar)
    gecici.replace(csv_yolu)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--kanit", type=Path, default=Path("kanit"))
    birlestir(p.parse_args().kanit)

"""Ölçüm dosyalarından yönergedeki adlarla rapor ve sunum PDF'lerini üretir."""
import argparse
import csv
import json
import re
from pathlib import Path
from statistics import median
from xml.sax.saxutils import escape

import matplotlib
from reportlab import rl_config
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import Image, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

rl_config.invariant = 1
FONT_DIZIN = Path(matplotlib.get_data_path()) / "fonts/ttf"
for font in ["DejaVuSans", "DejaVuSans-Bold"]:
    pdfmetrics.registerFont(TTFont(font, str(FONT_DIZIN / f"{font}.ttf")))
MAVI = colors.HexColor("#143448")
SOLUK = colors.HexColor("#e8f2f5")
DEPO = "https://github.com/mustafasimsek34/BSM461_Proje_2A_G231210089"
AD = "BSM461_Proje_2A_G231210089"


def stil(adet, kalin=False, on=0, sonra=8, ortala=False):
    return ParagraphStyle(str(adet), fontName="DejaVuSans-Bold" if kalin else "DejaVuSans",
                          fontSize=adet, leading=adet * 1.38, textColor=MAVI, spaceBefore=on,
                          spaceAfter=sonra, alignment=TA_CENTER if ortala else 0, splitLongWords=True)


GOVDE, BASLIK, ALT, KAPAK = stil(11), stil(16, True, 15), stil(11, True, 8), stil(28, True)
BASLIK.keepWithNext = True


def yazi(metin, tasarim=GOVDE):
    return Paragraph(escape(str(metin)), tasarim)


def tablo(satirlar, genislik):
    nesne = Table([[yazi(h, ALT if i == 0 else GOVDE) for h in satir]
                   for i, satir in enumerate(satirlar)], colWidths=genislik, repeatRows=1, hAlign="LEFT")
    nesne.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), SOLUK), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                               ("LINEBELOW", (0, 0), (-1, -1), .3, colors.HexColor("#abc4cc")),
                               ("TOPPADDING", (0, 0), (-1, -1), 6)]))
    return nesne


def grafik(yol, genislik, azami_yukseklik=None):
    nesne = Image(str(yol))
    oran = genislik / nesne.drawWidth
    if azami_yukseklik:
        oran = min(oran, azami_yukseklik / nesne.drawHeight)
    nesne.drawWidth *= oran
    nesne.drawHeight *= oran
    return nesne


def altbilgi(tuval, belge):
    geni, _ = belge.pagesize
    tuval.setFillColor(MAVI)
    tuval.setFont("DejaVuSans", 11)
    tuval.drawString(belge.leftMargin, 1.1 * cm, "BSM 461  /  2A  /  G231210089")
    tuval.drawRightString(geni - belge.rightMargin, 1.1 * cm, str(belge.page))


def uret(a):
    k = a.kanit
    with (k / "olcumler.csv").open(encoding="utf-8-sig") as dosya:
        toplu = {r["Metrik"]: r for r in csv.DictReader(dosya)}

    olcum = lambda ad: toplu[ad]["Deger"]
    guncel_toplu = "JSON_1" in toplu
    if not guncel_toplu:
        raise ValueError("Rapor için aynı sorguyla alınan JSON ve Parquet ölçümleri gerekli.")
    if "2dk_5yuzde_alinan" not in toplu:
        raise ValueError("Önce analiz/olcumleri_birlestir.py çalıştırılmalı.")
    akis_yolu = k / toplu["2dk_5yuzde_alinan"]["Aciklama"]
    if a.akis and a.akis.resolve() != akis_yolu.resolve():
        raise ValueError("--akis ile seçilen deney, olcumler.csv içindeki akış kaynağıyla uyuşmuyor.")
    akis = json.loads(akis_yolu.read_text(encoding="utf-8"))
    bulgu = json.loads((k / "analiz-bulgular.json").read_text(encoding="utf-8"))
    fiziksel = int(olcum("atomiklik_dogrudan_parquet"))
    guncel = int(olcum("atomiklik_delta_guncel"))
    delta = (f"Delta sürüm 0 {olcum('atomiklik_v0')} satır, sürüm 1 {olcum('atomiklik_v1')} satır, "
             f"güncel okuma {guncel} satır. Commit öncesi kesilen yazma {fiziksel - guncel} satırı "
             f"Parquet nesnelerine ekledi. Doğrudan tarama {fiziksel} fiziksel satır gördü. "
             f"Kesinti günlüğü {toplu['atomiklik_delta_guncel']['Aciklama']}.")
    katkilar = json.loads(a.katki.read_text(encoding="utf-8-sig"))
    if a.commit and not re.fullmatch(r"[0-9a-f]{40}", a.commit):
        raise ValueError("--commit tam Git kimliği olmalı")
    a.cikti.mkdir(parents=True, exist_ok=True)
    rapor = SimpleDocTemplate(str(a.cikti / f"{AD}.pdf"), title="BSM 461 · Satış ve stok", pagesize=A4,
                              leftMargin=1.8 * cm, rightMargin=1.8 * cm, topMargin=1.5 * cm, bottomMargin=1.7 * cm)
    W = A4[0] - 3.6 * cm
    sayfa = [Spacer(1, 1.0 * cm), yazi("BSM 461 · Dönem projesi", ALT),
             yazi("Gerçek zamanlı satış ve stok takibi", KAPAK),
             yazi("2026–2027 Güz · Sakarya Üniversitesi · Şube 2A · Şablon 2"),
             yazi("Grup G231210089 · Öğretim üyesi Dr. Öğr. Üyesi Sümeyye Kaynak"),
             yazi("Salim Serhat Polat (G231210089) · Mustafa Şimşek (B241210383) · Sedat Mert (G231210383)"),
             Paragraph(f'Depo  <link href="{DEPO}">{DEPO}</link>', GOVDE),
             yazi("Teslim commit’i  " + (a.commit or "Henüz sabitlenmedi")),
             yazi("Tablo 1 · Gruba ait senaryo kartı", BASLIK),
             tablo([["Koşul", "Değer"], ["Ortalama ve tepe", "12.000 ve 96.000 olay/s"],
                    ["Uyarı süresi", "En çok 30 s"], ["Geç veri", "Olayların %5’i, en çok 120 s"],
                    ["Geç olay kaybı", "En çok %1"], ["Ham saklama", "30 gün"],
                    ["Servis sorgusu", "p99 en çok 50 ms"]], [W * .43, W * .57]),
             PageBreak()]

    def bolum(ad, *metinler):
        sayfa.append(yazi(ad, BASLIK))
        sayfa.extend(yazi(m) for m in metinler)

    bolum("2 · Özet",
          "Akışta hangi şehirler bugün en yüksek brüt satış cirosuna ulaştı? Başlangıç stoğu ve hareketler sonrası hangi ürünler 20 adet veya altına indi?",
          "Toplu analizde hangi kategoriler yüksek ciro veya iade oranı üretti? Cirosu en yüksek şehirlerin günlük satış seyri nasıl değişti?",
          bulgu["kategori"], bulgu["sehir"],
          f"Kafka ve Spark yerel olayları MongoDB’ye aktardı. %5 geç olay ve iki dakikalık watermark ile "
          f"{olcum('2dk_5yuzde_gonderilen')} olayın {olcum('2dk_5yuzde_alinan')} tanesi işlendi. "
          f"Sonucun depoda görünmesi en fazla {olcum('2dk_5yuzde_olaydan_mongo_en_yavas_s')} saniye sürdü.")
    bolum("3 · Mimari ve garantiler")
    sayfa += [grafik(k / "mimari.png", W * .89), yazi("Şekil 1 · Yerel çalışma mimarisi", ALT),
              yazi("Tablo 2 · Yerel bağlantı garantileri", ALT),
              tablo([["Bağlantı", "Yerelde kopya ve sıra", "Kesintide davranış"],
                     ["Üretici → Kafka", "RF=1. Bölümün ofset sırası.", "Broker’a erişilemiyorsa onay yok."],
                     ["Kafka → Spark", "1 checkpoint. Tek grup ilerlemesi.", "Aynı checkpoint ve kalıcı birimle devam."],
                     ["Üretici → S3", "1 nesne kopyası. Ham dosyalar güne göre yazılır.", "Yükleme hatası üretimi durdurur. Önceki nesneler görünür kalır."],
                     ["S3 → Spark akış/toplu", "1 nesne kopyası. Boyutlar iş başında okunur.", "S3 okuma hatası işi durdurur."],
                     ["Spark → Parquet/Delta", "1 nesne kopyası. Delta log sürümü.", "Yayımlanmamış Delta sürümü görünmez."],
                     ["Spark → MongoDB", "1 düğüm. Olay _id ve sonuç batch koşulu.", "Yarım grup sonraki başlangıçta yeniden uygulanır."],
                     ["MongoDB → Pano", "1 düğüm. Beş saniyelik okuma.", "Bağlantı hatası HTTP 503 olur."]],
                    [W * .23, W * .37, W * .40])]

    bayt = float(olcum("Ortalama_Olay")) if guncel_toplu else 155
    ham_tb = 12000 * bayt * 86400 * 30 / 1e12
    bolum("4 · Ölçek ve eşik kararı",
          f"Boyut hesabı {bayt:g} bayt/olay ile yapıldı. " +
          ("Bu değer ham JSONL nesnelerinin bayt toplamının satır sayısına bölümüdür."
           if guncel_toplu else "Bu değer yuvarlak kapasite varsayımıdır."),
          f"12.000 olay/s × {bayt:g} bayt × 86.400 s/gün × 30 gün = {ham_tb:.2f} TB ham veri. "
          f"10× yükte {ham_tb * 10:.2f} TB, 100× yükte {ham_tb * 100:.2f} TB ham veri. "
          f"Tepe girişleri sırasıyla {96000 * bayt / 1e6:.2f}, {960000 * bayt / 1e6:.2f} ve "
          f"{9600000 * bayt / 1e6:.2f} MB/s. Bunlar ondalık birimlerdir.",
          "Tek Spark sürücüsü ve tek MongoDB yazıcısı bu ölçeğin ilk kapasite sınırı adayıdır. "
          "10× yükte bölümler, Spark yürütücüleri ve Mongo shard’ları ölçülen tepe kapasitesine göre artırılır. "
          "100× yükte sıcak ürünler kovalara ayrılır, bölgeler arası ayrıştırma ve geri basınç sınırları gerekir.")
    sayfa.append(yazi("Ortalama günde 1.036.800.000 olay gelir. Saklama ortalama hacim üzerinden, "
                      "Kafka alımı ve akış işleme gecikmesini belirleyen kapasite ise tepe üzerinden planlanır."))
    bolum("5 · Depolama · Z2, Z4 ve Z7",
          "Spark aynı temiz kayıtları dört biçimde yazar ve her biçimde COUNT(*) ile SUM(adet) hesaplar. "
          "Ölçümden önce Spark önbelleği temizlenir. Isınma turundan sonra format sırası döndürülür.")
    if guncel_toplu:
        satirlar = [["Biçim", "Bayt", "Süreler (s) ve medyan"]]
        medyanlar = {}
        for ad in ["JSON", "Parquet_snappy", "Parquet_zstd", "Parquet_gzip"]:
            sureler = [float(olcum(key)) for key in toplu if key.startswith(f"{ad}_") and key.rsplit("_", 1)[-1].isdigit()]
            boyut = olcum("Kontrol_JSON_Boyut" if ad == "JSON" else f"{ad}_Boyut")
            medyanlar[ad] = f"{median(sureler):.4f}".replace(".", ",")
            satirlar.append([ad, boyut, " / ".join(f"{s:.4f}".replace(".", ",") for s in sureler)
                             + " · " + medyanlar[ad]])
        sayfa.extend([tablo(satirlar, [W * .29, W * .25, W * .46]), yazi("Tablo 3 · Aynı Spark sorgusu", ALT)])
        oran = int(olcum("Parquet_zstd_Boyut")) / int(olcum("Kontrol_JSON_Boyut"))
        sayfa.append(yazi(f"Zstd oranı %{oran * 100:.1f} ve 1× yükte tek kopya tahmini {ham_tb * oran:.2f} TB. "
                          f"Ayrı Delta deneyinde sürüm 0’da {olcum('Surum_0_Satir')}, sürüm 1’de "
                          f"{olcum('Surum_1_Satir')} satır ölçüldü."))
        pq = toplu["Tarih_Bolumlu_Parquet_Dosya"]
        sayfa.append(yazi(f"Tarih bölümlü çıktı {pq['Deger']} dosya üretti. {pq['Aciklama']}. "
                          "Zstd, sıkıştırma oranı ve yazma süresi birlikte değerlendirildiğinde 30 günlük arşiv hesabında kullanıldı."))
    else:
        sayfa.append(yazi("Aynı sorguyla ölçülen format tablosu ve yeni Delta sürüm sayıları bu raporda beklemededir."))
    if delta:
        sayfa.append(yazi(delta))
    sayfa.append(yazi("Tarih bölümlemesi gün filtrelerini ilgili dosyalara yönlendirir. Çok küçük nesneler listeleme ve açma "
                      "maliyetini yükseltir. Delta logu yalnızca geçerli Parquet dosyalarını görünür kılar."))

    bolum("6 · Bölümleme ve tutarlılık · Z3",
          "Sekiz Kafka bölümünün anahtarı siparis_id. Aynı satışın tekrarları aynı bölüme gider. Ürünün farklı olayları "
          "bölümler arası sıralanmaz. Kabul edilen artı ve eksi stoğun toplamı sıradan bağımsızdır.",
          "Yerel Kafka tek ISR kopyasıyla çalışır. Üretimde RF=3, minimum ISR=2 ve temiz lider seçimi, ağ bölünmesinde "
          "azınlığın yazmasını engeller. Normal koşulda ek kopya onayı beklenir. Üretim kararı PACELC açısından PC/EC yönündedir.")
    if akis.get("kafka_bolumleri"):
        for anahtar, deger in akis["kafka_bolumleri"].items():
            sayfa.append(yazi(f"{anahtar} · 4.000 Kafka teslimi · {deger['bolumler']} · en yoğun/ortalama "
                              f"{deger['en_yogun_ortalamaya_oran']:.3f} kat."))
    sayfa.append(yazi("Eşit dağılım varsayımıyla sekiz bölüm 96.000 olay/s tepede bölüm başına 12.000 olay/s gerektirir. "
                      "Sekiz bölüm yerel deney seçimidir. Üretim bölüm sayısı ölçülen bölüm başı sürdürülebilir hız ve kapasite payıyla belirlenir."))
    bolum("7 · Toplu hat · Z5",
          "Ham olaylar açık şemayla okunur. Geçersiz alanlar karantinaya, geçerli kayıtlar kimlik tekilleştirmesine gider. "
          "Ürün ve mağaza boyutlarıyla birleştirme sonrası iki sorgu çalışır.",
          "BroadcastExchange, küçük boyut tablosunu yürütücülere dağıtır. BroadcastHashJoin küçük sağ tabloyu hash olarak "
          "tutar. Exchange hashpartitioning kısmi toplamları aynı kategoriye göre birleştirir. Exchange rangepartitioning "
          "ciroya göre global sıralamaya hazırlık yapar. ReadSchema yalnızca ihtiyaç duyulan sütunları gösterir. "
          "PushedFilters içinde IsNotNull(urun_id), join alanı boş olan satırların taramada elenmesini sağlar.")
    if guncel_toplu:
        sayfa.append(yazi(f"Üç tekrarlı join karşılaştırması, ortalama SortMergeJoin "
                          f"{olcum('SortMergeJoin_Ort_3Tekrar')} s ve BroadcastHashJoin "
                          f"{olcum('BroadcastJoin_Ort_3Tekrar')} s."))
    ui_json = k / "spark-ui-gorevler.json"
    if ui_json.is_file():
        ui = json.loads(ui_json.read_text(encoding="utf-8"))
        sureler = ui["dagilim"]["duration"]
        sayfa.append(yazi(f"Spark UI aşama {ui['asama']} ve {ui['tamamlanan_gorevler']} tamamlanmış görev. "
                          f"Görev süresi min / medyan / max {sureler[0] / 1000:.3f} / {sureler[2] / 1000:.3f} / "
                          f"{sureler[-1] / 1000:.3f} s. "
                          "Ekran görüntüleri ve görev dağılımı JSON’u kanit/ altında."))
    bolum("8 · Akış hattı · Z8",
          "Türkiye günü, kapanmadan güncellenen bir takvim penceresidir. Stok açılıştan bu yana ürün başına birikir. "
          "Beş saniyelik tetikleme ve iki dakikalık watermark kullanılır. Spark geçmiş ofseti ve akış durumunu "
          "checkpoint’e yazar. MongoDB tek yazıcıyla, sonuç belgesi başına tekrar uygulamayı engeller.")
    if akis.get("deneyler"):
        makine = akis["docker"]
        sayfa.append(yazi(f"Deney ortamı {akis['makine']}, Docker {makine['surum']}, {makine['cpu']} vCPU, "
                          f"{makine['bellek_bayt'] / 2**30:.2f} GiB. Üretim hızı {akis['olay_saniye']} olay/s. "
                          "Her geç veri koşulunda bir kısa seri ölçüldü. 12.000 olay/s ortalama ve "
                          "96.000 olay/s tepe yalnızca mimari boyutlandırmada kullanıldı."))
        satirlar = [["Watermark / geç oranı", "Gönderilen / işlenen / atılan", "Uçtan MongoDB’ye p99 / max (s)"]]
        for d in akis["deneyler"]:
            satirlar.append([f"{d['watermark_dakika']} dk / %{d['gec_orani_yuzde']}",
                             f"{d['gonderilen']} / {d['alinan']} / {d['gec_atilan']}",
                             f"{d['olaydan_mongo_p99_s']} / {d['olaydan_mongo_en_yavas_s']}"])
        sayfa.extend([tablo(satirlar, [W * .30, W * .32, W * .38]), yazi("Tablo 4 · Geç olay ve MongoDB’ye varış", ALT)])
        normal = next((d for d in akis["deneyler"] if d["watermark_dakika"] == 2 and d["gec_orani_yuzde"] == 5), None)
        if normal:
            oran = normal["toplam_kayip"] / normal["gonderilen"] * 100
            en_yavas = normal["olaydan_mongo_en_yavas_s"]
            sayfa.append(yazi(f"Senaryo koşulunda ölçülen kayıp %{oran:g}. Hedef en çok %1. "
                              f"MongoDB’ye en yavaş varış {en_yavas:g} s. Hedef en çok 30 s. "
                              "Pano yenilemesi 0–5 s ekleyebilir."))
    else:
        sayfa.append(yazi("Geç olay, MongoDB görünürlük ve checkpoint deneyleri sonuç tablosu bekliyor."))
    sayfa.append(PageBreak())
    bolum("9 · Servis deposu ve pano · Z6, Z9",
          "MongoDB ciroyu gün ve şehir anahtarıyla, stoğu ürün kimliğiyle saklar. Ciro kuruş cinsindedir. Bileşik ciro "
          "indeksi tek güne erişip ciro sırasını destekler. Stok indeksi stok ≤20 aralığını tarar. Pano MongoDB’yi beş "
          "saniyede bir okur. Gün tek başına shard anahtarı olursa bugünün tüm yazıları tek shard’da toplanabilir.",
          "MongoDB, her görünümün alanlarını kendi belgesinde gömer. Pano her görünümü tek indeksli sorguyla "
          "okuyabildiği ve batch güncellemeleri aynı belgede koşullu uygulanabildiği için MongoDB seçildi.")
    q = akis.get("kural_ve_gecikme", {})
    p99 = q.get("mongo_p99_ms", {})
    sayfa.extend([yazi("Tablo 5 · Panonun erişim desenleri", ALT),
                  tablo([["Pano sorgusu", "Sıklık", "p99 hedefi", "Yerel p99"],
                         ["Güne göre şehir cirosu, azalan ciro sırası", "5 saniyede bir", "≤50 ms",
                          f"{p99['sehir']} ms" if "sehir" in p99 else "—"],
                         ["20 adet ve altındaki ürünler, düşük stok önce", "5 saniyede bir", "≤50 ms",
                          f"{p99['kritik']} ms" if "kritik" in p99 else "—"]],
                        [W * .41, W * .20, W * .18, W * .21])])
    if q:
        sayfa.append(yazi(f"Her sorgu, ölçüm dışı ısınmadan sonra {q['sorgu_tekrari']} kez çalıştırıldı."))
    if (k / "pano.png").is_file():
        sayfa.extend([grafik(k / "pano.png", W * .94, 11 * cm),
                      yazi("Şekil 2 · Canlı pano, şehir cirosu ve kritik stok", ALT)])
    sayfa.append(PageBreak())
    bolum("10 · Veri kalitesi, KVKK ve analiz · Z10",
          "Sentetik veride doğrudan müşteri alanı bulunmaz. Gerçek müşteri tablosuyla birleşebilen sipariş kimliği "
          "dolaylı tanımlayıcı olabilir. Pano kimlik yayımlamaz. Üretimde ham ve karantina erişimi kısıtlanır.")
    if guncel_toplu:
        sayfa.append(yazi(f"Ham {olcum('JSON_Satir_Sayisi')} = karantina {olcum('Kirli_Eksik_Kayit')} + "
                          f"geçerli tekrar {olcum('Tekrar_Eden_Kayit')} + temiz {olcum('Temiz_Kayit_Sayisi')} satır."))
        kusurlar = [["Kusur", "Etkilenen satır", "İşlem"]]
        for metrik, ad in (
            ("Eksik_Alanli_Kayit", "Eksik JSON anahtarı"), ("Null_Degerli_Kayit", "Açık JSON null"),
            ("Bos_Metinli_Kayit", "Boş metin"), ("Gecersiz_JSON_Kayit", "Geçersiz JSON nesnesi"),
        ):
            if metrik in toplu:
                kusurlar.append([ad, olcum(metrik), "Karantina"])
        kusurlar.append(["Geçerli sipariş kimliği tekrarı", olcum("Tekrar_Eden_Kayit"), "Tekilleştirme"])
        sayfa.extend([yazi("Tablo 6 · Ham veri kusurları ve işlem", ALT),
                      tablo(kusurlar, [W * .49, W * .25, W * .26]),
                      yazi("Bir satır birden fazla kusur taşıyabilir. Karantina toplamı her satırı bir kez sayar.")])
    else:
        sayfa.append(yazi("Yeni eşitlik kontrolü toplu işte uygulanıyor. Grafikler mevcut toplu sorgu CSV’lerinden üretildi."))
    sayfa += [PageBreak(), grafik(k / "analiz-kategori.png", W * .91), yazi("Şekil 3 · Kategori bazında ciro ve iade", ALT),
              yazi(bulgu["kategori"]), grafik(k / "analiz-sehir.png", W * .91),
              yazi("Şekil 4 · Günlük şehir cirosu", ALT), yazi(bulgu["sehir"]), PageBreak()]

    bolum("11 · Bu sistem nerede kırılır? · Z11")
    sayfa.extend([yazi("Tablo 7 · Kesinti, gözlem ve toparlanma", ALT),
                  tablo([["Tetikleyici", "Gözlem", "Toparlanma"],
                         ["Kafka broker durur", "Üretici teslim zaman aşımı, Spark ofset bekler.",
                          "Broker’ı başlat. Onaysız olayları ilk kimliğiyle yeniden gönder."],
                         ["Spark süreci durur", "Yeni olaylar Kafka’da kalır, MongoDB ilerlemez.",
                          "Aynı checkpoint ile başlat. Defteri, stokları ve ciroyu karşılaştır."],
                         ["Delta yazımı commit öncesi kesilir", "Fiziksel Parquet satırları artar. Delta geçmişi aynı kalır.",
                          "Son geçerli Delta sürümünü oku. Sahipsiz dosyaları saklama penceresinden sonra temizle."],
                         ["MongoDB erişimi kesilir", "Pano HTTP 503, akış sonuç yazımında durur.",
                          "MongoDB ve checkpoint erişimi dönünce aynı batch’i yeniden çalıştır."]],
                        [W * .25, W * .32, W * .43])])
    if akis.get("kafka_kesintisi"):
        sayfa.append(yazi("Kafka kesinti çıktısı  " + str(akis["kafka_kesintisi"]["teslim_hatasi"][0])))
    if akis.get("kafka_toparlanma"):
        sayfa.append(yazi("Kafka açıldıktan sonra yeni satış aynı akışın MongoDB defterine ulaştı ve ciro ile stok "
                          "defterden yeniden hesaplanıp doğrulandı."))
    if akis.get("checkpoint_dogrulama"):
        r = akis["checkpoint_dogrulama"]
        sayfa.append(yazi(f"Spark dururken üretilen olay, yeniden başlatma sonrası defterde {r['defter_kaydi']} kez "
                          f"görüldü. Checkpoint kimliği {r['checkpoint_id']}. Ciro ve stok defterle uyumlu."))
    if delta:
        sayfa.append(yazi(delta))
    sayfa.append(yazi("Kanıtlar  kanit/kirilma-deneyi.log, kanit/olcumler.csv ve bu dosyalarda belirtilen deney günlükleri.", ALT))
    sayfa.append(PageBreak())
    bolum("Kırılma sonrasında işletim",
          "Kafka üretici hatasında onay sayısı ve son hata denetlenir. Spark progress kaydında kaynak ofseti, inputRows "
          "ve watermark kaydı karşılaştırılır. Önce Kafka erişimi ve aynı konu doğrulanır, ardından gerekirse Spark "
          "aynı checkpoint ile yeniden başlatılır.",
          "MongoDB’de yazilan_batch alanı kısmi grubu izlemeye yarar. son_batch yazıldıktan sonra pano yenilemesi tamamlanır. "
          "Sonuç belgesinin güncellemesi atomiktir. Bir grup tamamlanana kadar koleksiyonlar farklı batch’leri gösterebilir. "
          "Broker veya disk kaybında yerel tek kopyanın sağladığı kapasite sınırlıdır.",
          "Kontrol sırasında Kafka’ya yazılıp MongoDB’ye yetişmemiş ofset aralığı, Spark progress kaydındaki bitiş ofsetleriyle "
          "karşılaştırılır. Kesintide Kafka onayı almayan olayın tekrar gönderiminden kaynak sorumludur. Olayın özgün kimliği korunur.",
          "Delta kesintisinde önce son commit sürümü okunur. Parquet nesneleri günlükten bağımsız tarandığında yayımlanmamış "
          "dosyaları da sayabilir. Sahipsiz dosya temizliği, devam eden işlemler ve okuyucular için uygulanan saklama süresine uymalıdır.")
    sayfa.append(PageBreak())
    bolum("12 · Yapay zekâ kullanım beyanı · Z12",
          "OpenAI Codex, mevcut proje ve PDF yönergesini incelemekte, Spark ve MongoDB akışını, pano arayüzünü, "
          "deney betiklerini, README, grafikler, rapor ve sunum taslağını hazırlamakta kullanıldı. Run sonuçları yalnızca "
          "çalıştırma kanıtları üzerinden belgeye alındı. Grup üyeleri teslimden önce kodu, gerekçeleri ve sonuçları gözden geçirir.",
          "Kaynaklar  BSM 461 Dönem Projesi yönergesi, kanit/senaryo.txt, Spark Structured Streaming 3.5 belgeleri, "
          "Delta Lake 3.2.1 TransactionalWrite ve DeltaLog kaynakları. Ayrıntılı bağlantılar analiz/tasarim.md dosyasındadır.")
    bolum("Ek · Olay alanları", "Ortam kontrolü, sorgu planları ve ölçüm tabloları kanit/ dizinindedir.")
    sayfa.extend([yazi("Tablo 8 · Satış olayı veri sözlüğü", ALT),
                  tablo([["Alan", "Tip", "Örnek", "Anlam"],
                         ["olay_zamani", "ISO 8601", "2026-11-16T10:32:00Z", "Olay zamanı"],
                         ["siparis_id", "Metin", "S000000014", "Sentetik olay kimliği"],
                         ["magaza_id", "Tamsayı", "19", "Mağaza anahtarı"], ["urun_id", "Tamsayı", "1", "Ürün anahtarı"],
                         ["adet", "Tamsayı", "3", "Hareket miktarı"], ["birim_fiyat", "Ondalık TL", "149.90", "Birim fiyat"],
                         ["tur", "Metin", "stok_girisi", "Satış, iade veya stok girişi"]],
                        [W * .22, W * .20, W * .31, W * .27])])
    if (k / "ortam.png").is_file():
        sayfa.extend([grafik(k / "ortam.png", W * .83), yazi("Şekil 5 · Başlangıç ortam denetimi", ALT)])
    sayfa.append(PageBreak())
    bolum("13 · Katkı beyanı", katkilar["aciklama"])
    sayfa.append(yazi("Tablo 9 · Ekipte görev dağılımı ve onay", ALT))
    katkilar_tablo = [["Üye", "Sorumluluk alanı", "Pay", "Onay"]]
    for uye in ("Salim Serhat Polat", "Mustafa Şimşek", "Sedat Mert"):
        kayit = katkilar[uye]
        katkilar_tablo.append([uye, kayit["katki"], "1/3", kayit["onay"]])
    sayfa.append(tablo(katkilar_tablo, [W * .23, W * .47, W * .09, W * .21]))
    sayfa.append(yazi("Üye imzaları", BASLIK))
    for uye in ("Salim Serhat Polat", "Mustafa Şimşek", "Sedat Mert"):
        sayfa.extend([Spacer(1, .5 * cm), yazi(f"{uye}     __________________________")])
    rapor.build(sayfa, onFirstPage=altbilgi, onLaterPages=altbilgi)

    sunum = SimpleDocTemplate(str(a.cikti / f"{AD}_sunum.pdf"), title="BSM 461 · Satış ve stok sunumu",
                              pagesize=landscape(A4), leftMargin=1.8 * cm, rightMargin=1.8 * cm,
                              topMargin=1.4 * cm, bottomMargin=1.6 * cm)
    slayt = []

    def slayt_ekle(baslik, sure, maddeler=(), gorsel=None):
        if slayt:
            slayt.append(PageBreak())
        slayt.extend([yazi(sure, stil(12, True)), yazi(baslik, stil(28, True))])
        slayt.extend(yazi(m, stil(17)) for m in maddeler)
        if gorsel:
            slayt.append(grafik(k / gorsel, 20 * cm, 10.2 * cm))

    slayt_ekle("Gerçek zamanlı satış ve stok", "0:00–2:00 · Mustafa Şimşek · G231210089",
               (f"Yerel deney {akis['olay_saniye']} olay/s. Mimari hesapta ortalama 12.000, tepe 96.000 olay/s.",),
               "mimari.png")
    slayt_ekle("Kafka bölüm anahtarı", "2:00–3:30 · Salim Serhat Polat",
               ("Sekiz bölüm ve siparis_id. Olay kopyaları aynı bölüme yönelir.",
                "Stok hareketleri kabul edilen olay kümesinden toplandığı için ürün çapında global sıra gerektirmez.")
               + tuple(f"{key} en dolu / ortalama {value['en_yogun_ortalamaya_oran']:.2f} kat."
                       for key, value in akis.get("kafka_bolumleri", {}).items()))
    slayt_ekle("Geç veri ve yanıt hedefi", "3:30–5:00 · Salim Serhat Polat",
               ("Beş saniye tetikleme ve iki dakika watermark. Ciro gün içinde güncellenir.",) +
               tuple(f"{r['watermark_dakika']} dk ve %{r['gec_orani_yuzde']} geç · "
                     f"{r['alinan']}/{r['gonderilen']} işlenen · en yavaş {r['olaydan_mongo_en_yavas_s']} s."
                     for r in akis.get("deneyler", [])))
    slayt_ekle("Canlı satış ve stok panosu", "5:00–7:00 · Sedat Mert",
               ("Şehirlerin günlük cirosu ve kritik stok sıralaması.",
                "MongoDB’den beş saniyede bir güncellenir."),
               "pano.png" if (k / "pano.png").is_file() else None)
    slayt_ekle("Broker ve Spark kesintisi", "7:00–9:00 · Sedat Mert ve Mustafa Şimşek",
               (("Kafka kapalıyken teslim hatası kaydedildi. Broker açıldıktan sonra yeni satış depoya ulaştı."
                 if akis.get("kafka_toparlanma") else "Kafka kapalıyken teslim hatası ve toparlanma denetlenir."),
                ("Spark yeniden başladı. Bekleyen satış ciro ve stoğu bir kez değiştirdi."
                 if akis.get("checkpoint_dogrulama") else "Spark checkpoint’inden ofset devamı denetlenir."),
                "Delta’da Parquet dosyası yazıldıktan sonra commit öncesi kesinti deneyi."))
    slayt_ekle("Kategori cirosu ve iade oranı", "9:00–10:00 · Mustafa Şimşek",
               (bulgu["kategori"], f"Aynı toplu sorgunun üç okumada medyanı JSON için {medyanlar['JSON']} s, "
                f"Parquet Zstd için {medyanlar['Parquet_zstd']} s."), "analiz-kategori.png")
    slayt_ekle("Sorular", "10:00–12:00", (DEPO,))
    sunum.build(slayt, onFirstPage=altbilgi, onLaterPages=altbilgi)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--kanit", type=Path, default=Path("kanit"))
    p.add_argument("--cikti", type=Path, default=Path("."))
    p.add_argument("--akis", type=Path)
    p.add_argument("--katki", type=Path, default=Path(__file__).with_name("katki.json"))
    p.add_argument("--commit", help="Teslim etiketinin gösterdiği Git commit kimliği")
    uret(p.parse_args())

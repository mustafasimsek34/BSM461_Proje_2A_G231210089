# BSM 461 · Gerçek zamanlı satış ve stok takibi

Şube **2A**, grup **G231210089**, şablon **2**. Satış, iade ve stok girişleri sentetik olarak üretilir. Canlı hat şehirlerin günlük brüt satış cirosunu ve kritik stoktaki ürünleri gösterir. Toplu hat kategorilerin satış cirosunu ve iade oranını, ayrıca şehirlerin günlük satış çizgisini hesaplar.

![Kafka ve Spark üzerinden canlı satış hattı ile S3 ve Delta üzerinden toplu analiz hattı](kanit/mimari.png)

## Sıfırdan çalıştırma

Komutları depo kökünde çalıştırın. Docker Desktop Linux kapsayıcıları ve Compose v2 gerekir. Docker’a en az 5 GB bellek ayırın. İlk kurulum imajları ve Spark’ın Maven bağımlılıklarını indirir. Windows’ta aşağıdaki komutlar PowerShell ile çalışır.

```powershell
docker compose --profile servis up -d --build --wait kafka s3 spark araclar mongo satis-pano
docker compose --profile servis run --rm --no-deps s3-kur
docker compose exec -T araclar python araclar/dogrula.py
docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[2]' is/dogrula_spark.py
docker compose exec -T araclar python araclar/senaryo.py --grup G231210089 --sablon satis
```

### Canlı hat

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup G231210089 --sablon satis --boyutlar
docker compose --profile servis up -d satis-akis
docker compose --profile servis logs -f satis-akis
```

Başka bir terminalde üreticiyi başlatın. Pano [localhost:8050](http://localhost:8050) adresinde MongoDB’den beş saniyede bir yenilenir.

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup G231210089 --sablon satis --hiz 50 --sure 60
```

- **Ciro** yalnızca satış olaylarından hesaplanır. Şehir mağaza boyutundan, gün olay zamanından ve Türkiye saatinden gelir. İade oranı toplu analizde ayrıca gösterilir. MongoDB ciroyu kuruş cinsinden tamsayı olarak saklar.
- **Stok** ürün başına tüm zinciri kapsar. Başlangıç değeri `s3://ham/satis_baslangic_stok.csv` dosyasından gelir. Satış stoğu düşürür, iade ve stok girişi artırır. **20 adet ve altı** kritik olarak gösterilir. Negatif değer, başlangıç değeri ve hareketler üzerinden hesaplanan açığı gösterir.
- **Hata ve yeniden başlatma** için `docker compose --profile servis restart satis-akis` kullanın. Aynı `spark-checkpoint` ve `mongo-veri` birimleri birlikte korunur. Yeni deney için yeni konu, MongoDB veritabanı ve checkpoint kullanılır. Yeni kodun konusu `satislar-v2` olduğu için önceki `satislar` konusu ayrı kalır.

### Toplu hat

İlk denemede 100.000 satırla başlayın. Teslim ölçeğindeki üretim için `--toplu 3000000 --gun 14` kullanın. Üretici, varsayılan olarak `ham/satis/` altındaki önceki ham satış nesnelerini yeniler.

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup G231210089 --sablon satis --toplu 100000 --gun 7
docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[2]' is/toplu_is.py --sablon satis --tekrar 3 --ui-bekle 180
```

Toplu iş, kalite ve performans ölçümlerini `kanit/olcumler.csv`, sorgu sonuçlarını `kanit/sonuc_*.csv`, planları `kanit/explain-*.txt` dosyalarına yazar. Farklı bir kanıt klasörü için `--kanit /kit/kanit/ornek` verilebilir. UI [localhost:4040](http://localhost:4040) adresinde iş bitene kadar açıktır. İş stdout’ta UI bekleme mesajını gösterince şu komut çalıştırılabilir.

```powershell
python araclar/spark_ui_kanit.py
python -m pip install matplotlib reportlab
python analiz/grafikler.py
```

Mevcut Delta tablosundan UI’ı yeniden açmak için `docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[3]' is/spark_ui_is.py` çalıştırın. `SPARK_UI_HAZIR` satırından sonra ekran görüntüsü komutunu yeniden çalıştırabilirsiniz.

## Deneyleri tekrarlama

```powershell
python araclar/akis_deneyi.py --adet 200 --hiz 50 --kirilma
powershell -ExecutionPolicy Bypass -File araclar/delta_deneyi.ps1
python analiz/olcumleri_birlestir.py
```

Akış deneyi %5 ve %30 geç olay koşullarını aynı yükte ölçer. Her koşul için ayrı bir Kafka konusu, MongoDB veritabanı, Spark kapsayıcısı ve checkpoint açar. `--kirilma` yerel Kafka servisini geçici olarak durdurur ve yeniden başlatır. Deney günlükleri ve JSON ölçümleri `kanit/akis-deneyleri/` içine yazılır.

Delta deneyinden önce toplu hattı **3.000.000 ham satır** ile çalıştırın. Deney, `tablolar/satis` tablosundan en az bir milyon temiz satış satırı alır. `tablolar/atomiklik-deneyi/` altında iki sürüm yazar ve aynı veri hacmindeki üçüncü yazmayı Parquet nesneleri oluşunca, commit öncesinde keser. Yeni Spark süreci iki Delta sürümünü ve fiziksel Parquet sayısını doğrular. Son komut, toplu işin CSV’sine akış, servis, Delta ve Spark UI ölçümlerini ekler.

## Tasarım ve teslim

- [Mimari, garanti tablosu, ölçek hesabı ve deney yöntemi](analiz/tasarim.md)
- [Akış gecikmesi, tekrar, bölümleme ve Kafka toparlanma sonuçları](kanit/akis-deneyleri/20261118-232002-195f7/sonuc.json)
- [Toplu ölçümler](kanit/olcumler.csv), [Spark aşamaları](kanit/spark-ui-asamalar.png) ve [görev süreleri](kanit/spark-ui-gorevler.png)
- [Kritik stok panosu](kanit/pano.png), [Kafka kesinti günlüğü](kanit/kirilma-deneyi.log) ve [temiz kurulum doğrulaması](kanit/temiz-kurulum.log)

SABİS dosyaları `BSM461_Proje_2A_G231210089.pdf` ve `BSM461_Proje_2A_G231210089_sunum.pdf` adlarıyla üretilir. Ölçümler ve grafikler hazır olduğunda `python analiz/belgeler.py --commit $(git rev-parse teslim)` komutu rapor kapağını teslim etiketiyle eşler. Katkı sayfası, üye adlarını anahtar ve her üye için `katki` ile `onay` alanlarını içeren bir JSON dosyası `--katki` seçeneğiyle verildiğinde doldurulur.

Son teslim kontrolünde kodu en az yazan grup üyesi güncel depoyu boş bir klasöre klonlar. Üstteki kurulum ve canlı hat komutlarıyla üreticiden panoya kadar sonuç gördüğünü doğrular. Raporun katkı sayfasında üç üyenin katkısı ve imzası yer alır.

Compose değişiklikleri arasında sekiz bölümlü satış konusu, Kafka için 30 günlük zaman sınırı, PyMongo kurulu Spark imajı, MongoDB/pano/akış servisleri ve kalıcı checkpoint birimi yer alır. `docker compose --profile servis stop` hizmetleri durdurur ve veriyi korur. `docker compose --profile servis down` birimleri koruyarak kapsayıcıları kaldırır.

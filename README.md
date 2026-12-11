# BSM 461 · Gerçek zamanlı satış ve stok takibi

Şube **2A**, grup **G231210089**, şablon **2**. Satış, iade ve stok girişleri sentetik olarak üretilir. Canlı hat şehirlerin günlük brüt satış cirosunu ve kritik stoktaki ürünleri gösterir. Toplu hat kategorilerin satış cirosunu ve iade oranını, ayrıca şehirlerin günlük satış çizgisini hesaplar.

![Kafka ve Spark üzerinden canlı satış hattı ile S3 ve Delta üzerinden toplu analiz hattı](kanit/mimari.png)

## Sıfırdan kurulum

### 1. Bilgisayarı hazırlayın

Kit için en az **8 GB sistem belleği** ve Docker’a ayrılmış **5 GB bellek** gerekir. İlk kurulumda Docker imajları, Python paketleri, DuckDB eklentisi ve Spark bağımlılıkları internetten iner. Canlı hat ve toplu analiz için Git ve Linux kapsayıcıları çalıştıran Docker yeterlidir. Java, Spark, Kafka, MongoDB ve Python proje imajlarında gelir.

| Sistem | Kurulum | Terminal |
| --- | --- | --- |
| Windows | Git for Windows ve Docker Desktop kurun. Docker Desktop’ta WSL 2 motoruyla Linux kapsayıcılarını başlatın. | PowerShell |
| macOS | Git ve işlemcinize uygun Docker Desktop (Apple Silicon veya Intel) kurun. Docker Desktop’ı açın. | Terminal |
| Linux | Dağıtımınıza uygun Docker Engine, Compose eklentisi ve Git kurun. Docker hizmetini başlatın ve terminal kullanıcısının bu hizmete erişebildiğini kontrol edin. | Bash |

Kurulum sayfaları: [Git](https://git-scm.com/downloads), [Docker Desktop](https://docs.docker.com/desktop/), [Linux için Docker Engine](https://docs.docker.com/engine/install/) ve [Compose eklentisi](https://docs.docker.com/compose/install/linux/).

Aşağıdaki komutları sırayla çalıştırın. Son satır `linux` yazmalı. Bir satır hata verirse devam etmeden önce ilgili aracı veya Docker bağlantısını düzeltin.

```sh
git --version
docker compose version
docker info --format '{{.OSType}}'
```

### 2. Projeyi GitHub’dan alın

Terminali projeyi saklamak istediğiniz, yazma izniniz olan bir klasörde açın. Aşağıdaki komutlar Windows PowerShell, macOS Terminal ve Linux Bash için ortaktır. Doğrudan `docker compose` ile başlayan komutları `docker-compose.yml` ile aynı klasörde çalıştırın.

```sh
git clone https://github.com/mustafasimsek34/BSM461_Proje_2A_G231210089.git
cd BSM461_Proje_2A_G231210089
docker compose --profile servis config --services
```

Listede `kafka`, `s3`, `s3-kur`, `spark`, `araclar`, `mongo`, `satis-pano` ve `satis-akis` bulunmalı. Varsayılan kurulum için .env dosyası veya bulut hesabı gerekmez.

**Daha önce aynı bilgisayarda kiti çalıştırdıysanız:** Yeni klasör tek başına temiz veri sağlamaz. Eski proje klasöründe `docker compose --profile arama --profile pano --profile servis down` ile eski kapsayıcıları kapatın. Yeni klonun kökünde `.env` adlı dosyaya tek satır olarak örneğin `COMPOSE_PROJECT_NAME=bsm461-temiz-01` yazın. Her temiz denemede daha önce kullanmadığınız bir ad seçin. Böylece eski veriler korunur ve yeni veri birimleri açılır. Sabit kapsayıcı adları nedeniyle iki kopyayı aynı anda çalıştırmayın.

### 3. Servisleri açın ve depolamayı hazırlayın

```sh
docker compose --profile servis up -d --build --wait kafka s3 spark araclar mongo satis-pano
docker compose --profile servis run --rm --no-deps s3-kur
docker compose --profile servis ps
```

İlk komut bitene kadar bekleyin. İkinci komut S3 uyumlu yerel depoda `ham`, `islenmis` ve `tablolar` kovalarını oluşturup kapanır. Altı uzun süreli servisin çalışıyor olduğunu kontrol edin.

### 4. Kafka, S3, MongoDB ve Spark bağlantılarını doğrulayın

```sh
docker compose exec -T araclar python araclar/dogrula.py
docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[2]' is/dogrula_spark.py
docker compose exec -T araclar python araclar/senaryo.py --grup G231210089 --sablon satis
```

İlk çıktıda Kafka, S3, DuckDB ve **MongoDB** başarılı olmalı. Elasticsearch bu şablonda isteğe bağlıdır. İkinci çıktı Spark’ın S3’e yazıp okuduğunu, Delta sürümünü ve Kafka okumasını doğrular. Sonunda “Spark tarafı çalışıyor” görünür. Son komut grubun senaryo kartını verir. Yönergedeki ortam ekran görüntüsünü almak için Bash bulunan sistemlerde (Windows’ta Git Bash) depo kökünden `bash dogrula.sh --tam` da çalıştırabilirsiniz.

### 5. Ayrı terminallerde satış akışı ve pano

Depoyla gelen `.env.canli.ornek` ilk gösterim için `satis-demo-01` Kafka konusunu ve `satis_demo_01` MongoDB veritabanını seçer. Yeni bir deney için proje kökünde bu dosyayı `.env.canli` adıyla kopyalayın ve hem konu hem veritabanı adındaki `01` değerini değiştirin. Aynı denemeyi yeniden başlatırken aynı ayarları kullanın. Konuyu ve veritabanını birlikte değiştirmek yeni bir checkpoint oluşturur.

#### Windows PowerShell

PowerShell’i `docker-compose.yml` dosyasının bulunduğu proje klasöründe açın. İlk terminalde `hazirla` komutunu çalıştırın. Bu adım sıfırdan açılışta gerekli servisleri başlatır, S3 kovalarını ve boyut tablolarını hazırlar, sekiz bölümlü Kafka konusunu oluşturur. Daha önce 3. adımı yaptıysanız aynı servisleri kullanır.

```powershell
.\bsm461-canli.cmd hazirla
```

İkinci terminalde aynı proje klasörünü açın ve Spark’ı başlatın.

```powershell
.\bsm461-canli.cmd akis
```

İlk terminale dönüp üreticiyi açın. Üretici varsayılan olarak saniyede 50 olay gönderir ve Ctrl+C’ye kadar çalışır. Süre sınırı için komutun sonuna örneğin `-Sure 30` ekleyin. İlk açılışta Spark’ın bağımlılıkları indirmesi birkaç dakika sürebilir. Tablolar, Spark ilk olay grubunu işleyince dolmaya başlar.

```powershell
.\bsm461-canli.cmd uret
```

Üçüncü terminalde aynı proje klasörünü açın ve tabloları başlatın.

```powershell
.\bsm461-canli.cmd tablo
```

Betik varsa `.env` dosyasındaki proje adını kullanır ve canlı ayarlar için `.env.canli.ornek` üzerine isteğe bağlı `.env.canli` dosyasını uygular. Ayarları değiştirince `hazirla` ve `akis` adımlarını tekrar çalıştırın.

**PowerShell başka bir klasörde açıkken.** Proje klasöründe bir kez `.\bsm461-canli.cmd kur` çalıştırın. Bu komut, Git kullanıcı ayarlarına bu klonu açan bir `bsm461-canli` takma adı ekler. Ardından herhangi bir klasörde `git bsm461-canli hazirla`, `git bsm461-canli akis`, `git bsm461-canli uret` ve `git bsm461-canli tablo` komutlarını aynı sırayla kullanabilirsiniz. Klonu taşırsanız yeni konumunda `kur` komutunu tekrar çalıştırın.

#### macOS ve Linux

Önce 1–4. adımları tamamlayın. Her yeni terminalde proje köküne geçin. Komutlar varsayılan canlı ayarları kullanır. Özel bir deneyde canlı Compose komutlarındaki `.env.canli.ornek` yolundan sonra `--env-file .env.canli` ekleyin ve üretici ile Kafka komutlarındaki konu adını da güncelleyin. Klon için ayrıca `.env` dosyasında proje adı tanımladıysanız onu ilk `--env-file .env` olarak ekleyin.

**Terminal 1 — Kafka konusunu hazırla ve olay üret**

Önce başlangıç tablolarını ve sekiz bölümlü konuyu oluşturun. Yeni konu adıyla başlamak eski konu, checkpoint ve verilerin korunmasını sağlar.

```sh
docker compose exec -T araclar python araclar/uretici.py --grup G231210089 --sablon satis --boyutlar
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satis-demo-01 --partitions 8 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic satis-demo-01
```

Terminal 2’de Spark’ı başlattıktan sonra geri dönüp üreticiyi çalıştırın. `--sure 0` üretimi Ctrl+C’ye kadar sürdürür.

```sh
docker compose exec araclar python -u araclar/uretici.py --grup G231210089 --sablon satis --konu satis-demo-01 --hiz 50 --sure 0
```

**Terminal 2 — Spark akış işini çalıştır**

```sh
docker compose --env-file .env.canli.ornek --profile servis up -d --build satis-pano
docker compose --env-file .env.canli.ornek --profile servis up --no-deps --build satis-akis
```

**Terminal 3 — Ciro ve stok tablolarını izle**

```sh
docker compose --env-file .env.canli.ornek --profile servis exec satis-pano python -u araclar/canli_tablolar.py
```

İki tablo her beş saniyede bir, önceki çıktılar silinmeden alt alta yazılır. Satışlar geldikçe şehirlerin işlem sayısı ve cirosu artar. Satış stoğu azaltır, iade ve stok girişi artırır. Stoğu **20 adet veya altına** düşen ürünler kritik listede görünür. Aynı sonuçları tarayıcıda da izleyebilirsiniz. [Satış panosu](http://localhost:8050/)

Terminal 2’deki `SPARK_PROGRESS` satırlarında işlenen olayları izleyin. Spark Türkiye saatine göre günlük şehir cirosunu ve ürünlerin anlık kritik stoğunu hesaplar. İş beş saniyede bir yeni sonuç yazar. İki dakikalık watermark geç olay kabulü ve tekilleştirme durumuna uygulanır. Canlı arayüzde **Structured Streaming** sekmesini açın. [Canlı Spark UI](http://localhost:4041/)

Mesaj anahtarı `siparis_id`. Sekiz bölümle, senaryodaki 12.000 olay/s ortalama için ideal dağılımda bölüm başına 1.500 olay/s, 96.000 olay/s tepe için 12.000 olay/s gerekir. Bölüm başına sürdürülebilir 12.000 olay/s üretim yükünde ayrıca sınanmalıdır. Sekiz bölüm bu projenin yerel deneyinde anahtar dağılımını karşılaştırmak için kullanıldı. [Bölümleme deneyi ve karar](analiz/tasarim.md#z3-ve-z8--kafka-watermark-ve-tekrarlar)

**Gösterimi bitirme.** Önce Terminal 1’de üreticiyi Ctrl+C ile durdurun. Son olaylar işlendiğinde Terminal 3’te tabloyu ve ardından Terminal 2’de Spark işini Ctrl+C ile durdurun. Toplu Spark UI, 6. adımdaki toplu iş çalışırken [4040 portundan](http://localhost:4040/) açılır.

### 6. Toplu analizi çalıştırın

İlk denemede 100.000 satırla başlayın. Teslim ölçeğindeki üretim için `--toplu 3000000 --gun 14` kullanın. Üretici, varsayılan olarak `ham/satis/` altındaki önceki ham satış nesnelerini yeniler.

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup G231210089 --sablon satis --toplu 100000 --gun 7
docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[2]' is/toplu_is.py --sablon satis --tekrar 3 --ui-bekle 180 --kanit /kit/kanit/yerel-toplu
```

Küçük denemenin sonuçları bilgisayarınızda `kanit/yerel-toplu/` altında oluşur. `sonuc_kategori.csv` ve `sonuc_sehir_gunluk.csv` dosyalarında veri satırları, `olcumler.csv` içinde süre ve satır sayıları, `explain-1.txt` ile `explain-2.txt` içinde sorgu planları görünmeli. Spark UI için işin 180 saniyelik bekleme aşamasında [localhost:4040](http://localhost:4040) adresini açın.

### 7. Kapatma ve sorun giderme

```sh
docker compose --profile servis down
```

Bu komut kapsayıcıları kapatır ve verileri korur. Canlı gösterime devam etmek için aynı deney ayarlarıyla 5. adımı izleyin. Yalnız toplu analiz için önce 3. adımla servisleri açın. `down -v` proje veri birimlerini de siler.

| Belirti | Kontrol |
| --- | --- |
| Docker motoruna bağlanılamıyor | Docker Desktop veya Linux’ta Docker hizmetini başlatın. 1. adımdaki `docker info` komutunu tekrar deneyin. |
| `no configuration file provided` | PowerShell’de 5. adımdaki `bsm461-canli` komutlarını kullanın. Doğrudan Docker komutu için önce `docker-compose.yml` dosyasının bulunduğu klasöre geçin. |
| `The argument ... to the -File parameter does not exist` | PowerShell’i proje klasöründe açın ve `.\bsm461-canli.cmd hazirla` çalıştırın. `bsm461-canli.cmd` görünmüyorsa GitHub’daki güncel sürümü alın. |
| `couldn't find env file` | Varsayılan canlı ayarlar için 5. adımdaki komutları kullanın. Özel ayar kullanıyorsanız dosya adının tam olarak `.env.canli` olduğunu kontrol edin. |
| Port veya kapsayıcı adı kullanımda | `docker ps` ile sahibini bulun. Bu kurulum 9092, 8333, 4040, 27017 ve 8050 portlarını kullanır. Eski kit çalışıyorsa kendi klasöründe kapatın. |
| İlk imaj veya Spark paketi inmiyor | Docker’ın internet/proxy erişimini kontrol edip hata veren adımı tekrarlayın. Bellek yetersizliğinde Docker’a ayrılan belleği kontrol edin. |
| Pano boş veya açılmıyor | `docker compose --profile servis ps -a` ve `docker compose --profile servis logs --tail 80 satis-akis satis-pano` çalıştırın. Boyut tablolarının oluşturulduğunu ve üreticinin olay gönderdiğini kontrol edin. |
| Linux’ta kanıt klasörüne yazma izni yok | Spark toplu işi kapsayıcıda root olarak çalışır. İşten önce klonda kendi kullanıcınızla yazılabilir bir çıktı klasörü oluşturun ve gerekirse yalnızca üretilen dosyaların sahipliğini düzeltin. |

## İsteğe bağlı deneyler ve belge üretimi

Bu bölümdeki deneyler için servisleri açık tutun. Ana makineden Docker çağıran akış deneyi ve grafik/PDF üretimi için Python 3.12 kullanabilirsiniz. Yalnızca bu ek araçlar için bir sanal ortam oluşturun. Windows PowerShell:

```powershell
py -3.12 -m venv .venv
.venv/Scripts/python.exe -m pip install matplotlib reportlab
```

macOS / Linux:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install matplotlib reportlab
```

Aşağıda ana makinede `python` ile başlayan komutlarda Windows için `.venv/Scripts/python.exe`, macOS/Linux için `.venv/bin/python` kullanın. Başka bir terminali yine depo kökünde açın. Spark UI açıkken aşağıdaki ilk komut aşama ve görev ekranlarını kaydeder. Chromium tabanlı tarayıcı otomatik bulunamazsa `--tarayici` ile yerel tarayıcınızın çalıştırılabilir dosya yolunu verin. İkinci komut toplu CSV’lerden grafikleri çizer.

```sh
python araclar/spark_ui_kanit.py --kanit kanit/yerel-toplu
python analiz/grafikler.py --kanit kanit/yerel-toplu
```

### Watermark ve yeniden başlatma deneyleri

**Watermark.** Sürekli üreticiyi durdurun. 5. adımda hazırladığınız Spark işini açık tutup Terminal 1’de eşit hız ve süreyle şu iki koşuyu yapın. Buradaki konu adını kendi deney konunuzla eşleştirin. Karşılaştırmada kusurlu kayıtları kapatıyoruz. Böylece gönderim başarılı ve Spark’ın Kafka geriliği sıfır olduğunda deftere girmeyen geç kayıtları ayrı inceleyebilirsiniz.

```sh
docker compose exec araclar python -u araclar/uretici.py --grup G231210089 --sablon satis --konu satis-demo-01 --hiz 50 --sure 60 --gec-orani 0.05 --kirli-orani 0
docker compose exec araclar python -u araclar/uretici.py --grup G231210089 --sablon satis --konu satis-demo-01 --hiz 50 --sure 60 --gec-orani 0.30 --kirli-orani 0
```

Her koşunun **Satış oturumu** ve **Üretilen** değerini not alın. Spark günlüğünde son grubun Kafka geriliği sıfıra indiğinde Terminal 3’te aşağıdaki komutta örnek kimliği kendi oturum kimliğinizle, `3000` değerini de kendi çıktınızla değiştirin. Kaynak satırları veya Kafka onayları tekrarları içerebilir. MongoDB olay defteri `siparis_id` başına bir kayıt tutar. `SPARK_PROGRESS` içindeki `numRowsDroppedByWatermark` alanı geç kayıt düşüşünü, `numDroppedDuplicateRows` ise Spark durumundaki tekrarları gösterir.

```sh
docker compose --profile servis exec -T satis-pano python araclar/canli_tablolar.py --oturum 0123456789abcdef0123456789abcdef --gonderilen 3000
```

**S3 ile yeniden başlatma.** Ayrı bir deney için `.env.canli.ornek` dosyasını `.env.canli` adıyla kopyalayın, yeni konu ve veritabanı adı seçin ve `SATIS_CIKTI=s3` yazın. Bu ayar, Spark’a `--cikti s3` seçeneğiyle aynı çıktı modunu verir. 5. adımdaki canlı akış adımlarını izleyin. Terminal 2’de Spark’ı Ctrl+C ile durdurun. Terminal 1’de üretici çalışırken birkaç olayın Kafka tarafından kabul edilmesini bekleyip Terminal 2’de aynı Spark başlatma komutunu yeniden çalıştırın. Aynı konu, veritabanı ve checkpoint korunmalı. Delta çıktısı `s3a://tablolar/satis-akis/<SATIS_DB>` altında oluşur.

S3 çıkışını kontrollü bir olay üzerinde sayan otomatik deney için önce `docker compose --profile servis build satis-akis`, ardından aşağıdaki komutu çalıştırın. Deney ayrı bir konu açar, Spark dururken `yeniden-baslat` olayını gönderir ve yeniden başladıktan sonra hem MongoDB’de hem Delta’da bir kez kaydedildiğini doğrular. Dosyanın yolu sonunda yazılır.

```sh
python araclar/akis_deneyi.py --cikti s3
```

Spark, Kafka ofsetlerini checkpoint ile sürdürür. Başarısız mikro gruplar tekrar işlenebilir. S3 Delta tablosuna `siparis_id` anahtarıyla yalnızca yeni olaylar eklenir. MongoDB olay defteri ve mikro grup kimliğiyle ciro ve stok güncellemelerini tekilleştirir. Böylece Kafka’da saklanan ve watermark tarafından kabul edilen olayların her iki depodaki sonucu bir kez uygulanır. İki depo yazımı ayrı işlemlerle tamamlanır. [Yeniden başlatma ölçümü](kanit/akis-s3-yeniden-baslatma.json)

Kesinti deneyini kendi yerel test ortamınızda çalıştırın. Normal akış işini önce durdurun, deney bitince tekrar açın.

```sh
docker compose --profile servis stop satis-akis
python araclar/akis_deneyi.py --adet 200 --hiz 50 --kirilma
docker compose --profile servis start satis-akis
```

Delta deneyi için aşağıdaki komutlardan **işletim sisteminize uygun olanı**, üç milyon satırlık toplu işlem tamamlandıktan sonra çalıştırın.

```powershell
# Windows PowerShell
powershell -ExecutionPolicy Bypass -File araclar/delta_deneyi.ps1
```

```sh
# macOS / Linux — bu isteğe bağlı deney için PowerShell 7 (pwsh) gerekir
pwsh -File araclar/delta_deneyi.ps1
```

Akış deneyi %5 ve %30 geç olay koşullarını aynı yükte ölçer. Her koşul için ayrı bir Kafka konusu, MongoDB veritabanı, Spark kapsayıcısı ve checkpoint açar. `--kirilma` yerel Kafka servisini geçici olarak durdurur ve yeniden başlatır. Deney günlükleri ve JSON ölçümleri `kanit/akis-deneyleri/` içine yazılır.

Delta deneyinden önce toplu hattı **3.000.000 ham satır** ile çalıştırın. Deney, `tablolar/satis` tablosundan en az bir milyon temiz satış satırı alır. `tablolar/atomiklik-deneyi/` altında iki sürüm yazar ve aynı veri hacmindeki üçüncü yazmayı Parquet nesneleri oluşunca, commit öncesinde keser. Yeni Spark süreci iki Delta sürümünü ve fiziksel Parquet sayısını doğrular. Tam bir yeni ölçüm seti üretmek için ayrı bir klonda toplu işi varsayılan kanıt klasörüyle (komuttan `--kanit /kit/kanit/yerel-toplu` seçeneğini çıkararak) çalıştırın ve aynı klonda UI kanıtını, akış ve Delta deneylerini yenileyin. Ardından `python analiz/olcumleri_birlestir.py` bu ölçümleri ana CSV’de birleştirir.

## Tasarım ve teslim

- [Mimari, garanti tablosu, ölçek hesabı ve deney yöntemi](analiz/tasarim.md)
- [50 olay/s ile son tamamlanmış akış, bölümleme ve Kafka toparlanma deneyi](kanit/kendi-testim/akis-20261119-000304/20261119-000304-916aa/sonuc.json)
- [Toplu ölçümler](kanit/olcumler.csv), [Spark aşamaları](kanit/spark-ui-asamalar.png) ve [görev süreleri](kanit/spark-ui-gorevler.png)
- [Kritik stok panosu](kanit/pano.png), [Kafka kesinti günlüğü](kanit/kirilma-deneyi.log) ve [temiz kurulum doğrulaması](kanit/temiz-kurulum.log)

SABİS’e bir üye iki PDF yükler. Raporun adı `BSM461_Proje_2A_G231210089.pdf`, sunumun adı `BSM461_Proje_2A_G231210089_sunum.pdf`. Katkı beyanı raporun son sayfasındadır. Üye sorumlulukları ve bildirilen onaylar `analiz/katki.json` dosyasından gelir.

Teslim ölçümleri üç ayrı deneye dayanır. Son toplu koşunun ölçümünde 3.000.000 ham satır ve üç JSON okumasının medyanı 5,8292 s bulunmuştur. Akış koşusunun kimliği `20261119-000304-916aa`. Delta atomiklik kanıtı `delta-20261118-233110-560cd2.log` dosyasıdır. Daha sonraki `delta-20261119-002530-05b64d.log` yalnızca başlatma çıktısı içerir. Spark UI görselleri ayrı bir Spark oturumundan alınmıştır. Önceki toplu iş günlüğü ve eski akış günlükleri geçmiş koşulara aittir. 12.000 olay/s ortalama ve 96.000 olay/s tepe, kapasite hesabının girdileridir.

`teslim` etiketi kodu, kanıtları, sunumu ve raporu üreten kaynakları sabitler. Rapor kapağı bu commit’in tam kimliğini içerdiği için son PDF, etiket oluşturulduktan sonra üretilir. Yayımlanmış teslim sürümünü yeniden üretirken ayrı bir klonda önce `git fetch --tags`, ardından `git switch --detach teslim` çalıştırın. Etiket henüz yayımlanmamışsa günlük kurulum için main dalıyla devam edin. Etiketli klonda aşağıdaki komutları kullanın (son satır PowerShell içindir; Bash/zsh için `python analiz/belgeler.py --commit "$(git rev-parse teslim)"`).

```powershell
python analiz/olcumleri_birlestir.py
python analiz/grafikler.py
python analiz/belgeler.py --commit (git rev-parse teslim)
```

Son teslim kontrolünde kodu en az yazan grup üyesi güncel depoyu boş bir klasöre klonlar. Üstteki kurulum ve canlı hat komutlarıyla üreticiden panoya kadar sonuç gördüğünü doğrular. Raporun katkı sayfasında üç üyenin katkısı ve imzası yer alır.

Compose değişiklikleri arasında sekiz bölümlü satış konusu, Kafka için 30 günlük zaman sınırı, PyMongo kurulu Spark imajı, MongoDB/pano/akış servisleri ve kalıcı checkpoint birimi yer alır. `docker compose --profile servis stop` hizmetleri durdurur ve veriyi korur. `docker compose --profile servis down` birimleri koruyarak kapsayıcıları kaldırır.

# BSM 461 · Gerçek zamanlı satış ve stok takibi

Şube **2A**, grup **G231210089**, şablon **2**. Satış, iade ve stok girişleri sentetik olarak üretilir. Canlı hat şehirlerin günlük brüt satış cirosunu ve kritik stoktaki ürünleri gösterir. Toplu hat kategorilerin satış cirosunu ve iade oranını, ayrıca şehirlerin günlük satış çizgisini hesaplar.

![Kafka ve Spark üzerinden canlı satış hattı ile S3 ve Delta üzerinden toplu analiz hattı](kanit/mimari.png)

## Sıfırdan kurulum

### 1. Bilgisayarı hazırlayın

Kit için en az **8 GB sistem belleği** ve Docker’a ayrılmış **5 GB bellek** gerekir. İlk kurulumda Docker imajları, Python paketleri, DuckDB eklentisi internetten iner. Spark’ın Kafka, S3 ve Delta bağlayıcıları imaj hazırlanırken indirilir. Aynı bilgisayardaki sonraki klonlar bu imajı kullanır. Canlı hat ve toplu analiz için Git ve Linux kapsayıcıları çalıştıran Docker yeterlidir. Java, Spark, Kafka, MongoDB ve Python proje imajlarında gelir.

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

**Aynı bilgisayarda daha önce çalıştırdıysanız**, önce eski klonda `docker compose --profile arama --profile pano --profile servis down` çalıştırın. Bu komut eski kapsayıcı adlarını ve portları boşaltır, veri birimlerini saklar. İki klonu sırayla çalıştırın.

Terminali projeyi saklamak istediğiniz, yazma izniniz olan bir klasörde açın. Sonraki adımları yeni klonun kökünde, `docker-compose.yml` dosyasının yanında çalıştırın.

```sh
git clone https://github.com/mustafasimsek34/BSM461_Proje_2A_G231210089.git
cd BSM461_Proje_2A_G231210089
```

**İlk Docker kurulum komutundan önce** yeni klona ayrı bir Compose proje adı verin. Bu ad, Kafka, MongoDB ve Spark checkpoint için ayrı veri birimleri açar. Proje kökünden verdiğiniz Compose komutları aynı `.env` dosyasını kullanır.

Windows PowerShell:

```powershell
if (-not (Test-Path -LiteralPath .env)) {
    $kimlik = [guid]::NewGuid().ToString('N').Substring(0, 12)
    "COMPOSE_PROJECT_NAME=bsm461-temiz-$kimlik" | Set-Content -LiteralPath .env -Encoding ascii
}
Get-Content -LiteralPath .env | Select-String '^COMPOSE_PROJECT_NAME='
```

macOS Terminal veya Linux Bash:

```sh
if [ ! -e .env ]; then
  printf 'COMPOSE_PROJECT_NAME=bsm461-temiz-%s-%s\n' "$(date +%Y%m%d%H%M%S)" "$RANDOM" > .env
fi
grep '^COMPOSE_PROJECT_NAME=' .env
```

`.env` dosyası önceden varsa ve komut proje adı göstermiyorsa dosyayı açıp daha önce kullanılmamış bir `COMPOSE_PROJECT_NAME` ekleyin. Mevcut denemeye devam ederken proje adını aynı tutun.

```sh
docker compose --profile servis config --services
```

Listede `kafka`, `s3`, `s3-kur`, `spark`, `araclar`, `mongo`, `satis-pano` ve `satis-akis` bulunmalı.

### 3. Servisleri açın ve depolamayı hazırlayın

```sh
docker compose --profile servis up -d --build --wait kafka s3 spark araclar mongo satis-pano
docker compose --profile servis run --rm --no-deps s3-kur
docker compose --profile servis ps
```

İlk komut bitene kadar bekleyin. İkinci komut S3 uyumlu yerel depoda `ham`, `islenmis` ve `tablolar` kovalarını oluşturup kapanır. Altı uzun süreli servisin çalışıyor olduğunu kontrol edin.

Mevcut klonu güncellediyseniz doğrulamadan önce 3. adımdaki ilk komutu yeniden çalıştırarak Spark imajını hazırlayın.

### 4. Kafka, S3, MongoDB ve Spark bağlantılarını doğrulayın

```sh
docker compose exec -T araclar python araclar/dogrula.py
docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[2]' is/dogrula_spark.py
docker compose exec -T araclar python araclar/senaryo.py --grup G231210089 --sablon satis
```

İlk çıktıda Kafka, S3, DuckDB ve **MongoDB** başarılı olmalı. Elasticsearch bu şablonda isteğe bağlıdır. İkinci çıktı Spark’ın S3’e yazıp okuduğunu, Delta sürümünü ve Kafka okumasını doğrular. Sonunda “Spark tarafı çalışıyor” görünür. Son komut grubun senaryo kartını verir. Yönergedeki ortam ekran görüntüsünü almak için Bash bulunan sistemlerde (Windows’ta Git Bash) depo kökünden `bash dogrula.sh --tam` da çalıştırabilirsiniz.

### 5. Canlı gösterim: iki terminal ve satış panosu

Önce 1–4. adımları tamamlayın. Her terminali aynı klonun kökünde, `docker-compose.yml` dosyasının bulunduğu klasörde açın. VS Code kullanıyorsanız proje klasörünü açtıktan sonra **Terminal → Yeni Terminal** ile ikinci veya üçüncü pencereyi oluşturabilirsiniz.

#### Terminal 1 — Olay üretimi

```sh
docker compose exec -T araclar python araclar/uretici.py --grup G231210089 --sablon satis --boyutlar
docker compose --profile servis up -d satis-akis
docker compose exec araclar python -u araclar/uretici.py --grup G231210089 --sablon satis --hiz 50 --sure 0
```

İlk komut ürünleri, mağazaları ve başlangıç stoklarını hazırlar. Son komut Kafka’ya saniyede yaklaşık 50 olay gönderir. `--sure 0` ile üretici **Ctrl+C** tuşlarına basana kadar çalışır. Terminal 1’i açık bırakıp Terminal 2’ye geçin. Bir dakikalık deneme için son komutta `--sure 60` kullanabilirsiniz.

#### Terminal 2 — Ciro ve stok tablolarını alt alta yazdırma

PowerShell’de aşağıdaki komut çalışan pano kapsayıcısını servis etiketinden bulur. Herhangi bir klasörden çalıştırabilirsiniz.

```powershell
$pano = @(docker ps -q --filter "label=com.docker.compose.service=satis-pano")
if ($pano.Count -eq 1) {
    docker exec -it $pano[0] python -u /kit/araclar/canli_tablolar.py
} else {
    Write-Host "Tek bir satis-pano servisi çalışmalı. Bulunan: $($pano.Count)"
}
```

macOS ve Linux’ta proje kökünden şu komutu kullanabilirsiniz:

```sh
docker compose --profile servis exec satis-pano python -u araclar/canli_tablolar.py
```

Betik beş saniyede bir zaman damgası ve iki tablo yazdırır. Önceki çıktılar terminal geçmişinde kalır. İlk tabloda her şehrin günlük cirosu ve işlem sayısı, ikincide stoğu 20 veya altına düşen ürünlerin sayısı ve en düşük stoklu ilk 10 ürün görünür. İlk Spark grubu işlenirken satış tablosu kısa süre boş kalabilir.

**Canlı kontrol:** Tarayıcıda [satış panosunu](http://localhost:8050/) açın. Terminal 1’de gönderilen olay sayısı artarken Terminal 2’de aynı şehrin iki farklı zamandaki işlem sayısını karşılaştırın. Panoda son yazılan grubun ilerlediğini ve en az bir şehirde pozitif ciro oluştuğunu kontrol edin. Kodu en az yazan ekip üyesi temiz kurulum kanıtı için bu çıktıları ve pano görüntüsünü kaydeder.

#### Terminal 3 (isteğe bağlı) — Spark UI ve toplu analiz

İlk iki terminal çalışmaya devam edebilir. Temiz kurulumda önce aşağıdaki **6. adımın iki komutunu Terminal 3’te** çalıştırın. Toplu iş sırasında [Spark UI](http://localhost:4040/) açılır. İş sonuçlarını yazınca terminal geri gelir. **Jobs** sekmesi işleri, **Stages** sekmesi aşamaları ve görev sürelerini gösterir.

Toplu analiz daha önce bu Docker ortamında tamamlandıysa mevcut Delta tablosundan arayüzü yeniden açmak için Terminal 3’te yalnızca şu komutu çalıştırın:

```powershell
$spark = @(docker ps -q --filter "label=com.docker.compose.service=spark")
if ($spark.Count -eq 1) {
    docker exec -it $spark[0] /opt/spark/bin/spark-submit --master "local[2]" /kit/is/spark_ui_is.py --bekle 600
} else {
    Write-Host "Tek bir spark servisi çalışmalı. Bulunan: $($spark.Count)"
}
```

Bu PowerShell komutu herhangi bir klasörden çalışır. macOS ve Linux’ta proje kökünden şu komutu kullanabilirsiniz:

```sh
docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[2]' is/spark_ui_is.py --bekle 600
```

Satış Delta tablosu henüz oluşturulmadıysa Terminal 3 küçük bir Spark denetim işi çalıştırır ve 4040 açık kalır. Gerçek satış sorgularını görmek için bu oturumu Ctrl+C ile kapatın, 6. adımdaki iki komutu sırasıyla tamamlayın ve Terminal 3 komutunu tekrar çalıştırın.

Terminal 2 her tablonun altında [canlı satış panosu](http://localhost:8050/) bağlantısını gösterir. Terminal 3 [Spark UI](http://localhost:4040/) bağlantısını Spark başlayınca ve sorgular tamamlandığında yazdırır. Yukarıdaki `--bekle 600` komutu sorgulardan sonra arayüzü 10 dakika açık tutar. VS Code ve Windows Terminal'de bağlantıyı Ctrl tuşuna basılı tutup tıklayarak açabilirsiniz.

**Gösterimi bitirme:** Terminal 1’de **Ctrl+C** ile üreticiyi durdurun. Son olayların tablolara yansımasını bekleyip Terminal 2’de **Ctrl+C** ile ekran çıktısını bitirin. Terminal 3’te toplu sonuçları kaydetmek istiyorsanız işin tamamlanmasını bekleyin. Servisleri kapatmak için 7. adıma geçin.

- **Ciro** yalnızca satış olaylarından hesaplanır. Şehir mağaza boyutundan, gün olay zamanından ve Türkiye saatinden gelir. İade oranı toplu analizde ayrıca gösterilir. MongoDB ciroyu kuruş cinsinden tamsayı olarak saklar.
- **Stok** ürün başına tüm zinciri kapsar. Başlangıç değeri `s3://ham/satis_baslangic_stok.csv` dosyasından gelir. Satış stoğu düşürür, iade ve stok girişi artırır. **20 adet ve altı** kritik olarak gösterilir. Negatif değer, başlangıç değeri ve hareketler üzerinden hesaplanan açığı gösterir.
- **Hata ve yeniden başlatma** için `docker compose --profile servis restart satis-akis` kullanın. Aynı `spark-checkpoint` ve `mongo-veri` birimleri birlikte korunur. Yeni deney için yeni konu, MongoDB veritabanı ve checkpoint kullanılır. Yeni kodun konusu `satislar-v2` olduğu için önceki `satislar` konusu ayrı kalır.

### 6. Toplu analizi çalıştırın

İlk denemede 100.000 satırla başlayın. Teslim ölçeğindeki üretim için `--toplu 3000000 --gun 14` kullanın. Üretici, varsayılan olarak `ham/satis/` altındaki önceki ham satış nesnelerini yeniler.

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup G231210089 --sablon satis --toplu 100000 --gun 7
docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[2]' is/toplu_is.py --sablon satis --tekrar 3 --kanit /kit/kanit/yerel-toplu
```

Küçük denemenin sonuçları bilgisayarınızda `kanit/yerel-toplu/` altında oluşur. `sonuc_kategori.csv` ve `sonuc_sehir_gunluk.csv` dosyalarında veri satırları, `olcumler.csv` içinde süre ve satır sayıları, `explain-1.txt` ile `explain-2.txt` içinde sorgu planları görünmeli. Ekran görüntüsü almak için toplu iş komutuna `--ui-bekle 180` ekleyebilir veya Terminal 3’teki Spark UI komutuyla arayüzü sonradan açabilirsiniz.

### 7. Kapatma ve sorun giderme

```sh
docker compose --profile servis down
```

Bu komut kapsayıcıları kapatır ve verileri korur. Daha sonra mevcut verilerle devam etmek için `docker compose --profile servis up -d` çalıştırın. `down -v` proje veri birimlerini de siler.

| Belirti | Kontrol |
| --- | --- |
| Docker motoruna bağlanılamıyor | Docker Desktop veya Linux’ta Docker hizmetini başlatın. 1. adımdaki `docker info` komutunu tekrar deneyin. |
| Port veya kapsayıcı adı kullanımda | `docker ps` ile sahibini bulun. Bu kurulum 9092, 8333, 4040, 27017 ve 8050 portlarını kullanır. Eski kit çalışıyorsa kendi klasöründe kapatın. |
| İlk imaj veya Spark paketi inmiyor | Docker’ın internet/proxy erişimini kontrol edip hata veren adımı tekrarlayın. Bellek yetersizliğinde Docker’a ayrılan belleği kontrol edin. |
| Pano boş veya açılmıyor | `docker compose --profile servis ps -a` ve `docker compose --profile servis logs --tail 80 satis-akis satis-pano` çalıştırın. Boyut tablolarının oluşturulduğunu ve üreticinin olay gönderdiğini kontrol edin. |
| Üretici çalışıyor, ciro ve stok sabit | Canlı akışın durumuna bakın. Günlükte `Partition ... offset was changed` varsa aşağıdaki adımlarla yeni bir canlı görünüm açın. |
| Linux’ta kanıt klasörüne yazma izni yok | Spark toplu işi kapsayıcıda root olarak çalışır. İşten önce klonda kendi kullanıcınızla yazılabilir bir çıktı klasörü oluşturun ve gerekirse yalnızca üretilen dosyaların sahipliğini düzeltin. |

#### Kafka konumu eski checkpoint ile uyuşmuyorsa

Bu işlem yerel demo içindir. Yeni klonun kökünde, `docker-compose.yml` ile aynı klasörde bulunan `.env` dosyasını açın veya oluşturun. Şu satırı ekleyin. Aynı anahtar zaten varsa değerini değiştirin. Her yeni denemede önceki denemelerden farklı bir ad seçin.

```dotenv
SATIS_DB=satis_canli_deneme02
```

Kurulumun 1–4. adımları tamamlandıysa aynı klasörde çalıştırın:

```sh
docker compose --profile servis up -d satis-akis satis-pano
docker compose --profile servis ps satis-akis satis-pano
```

Akış ve pano aynı yeni MongoDB veritabanını kullanır. Spark checkpoint yolunu bu addan türetir ve Kafka’da hâlâ bulunan olayları ilk grupta işler. Önceki veritabanı ve checkpoint saklanır. İlk grup birikmiş olaylar nedeniyle daha uzun sürebilir. Ardından 5. adımdaki üretici ve tablo komutlarıyla yeni satış geldikçe işlem sayısının arttığını kontrol edin. `4040` toplu Spark arayüzüdür. Canlı satışın ilerlediğini `8050` panosundan veya `satis-akis` günlüklerinden izleyin.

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

Kesinti deneyini kendi yerel test ortamınızda çalıştırın. Normal akış işini önce durdurun, deney bitince tekrar açın.

```sh
docker compose --profile servis stop satis-akis
python araclar/akis_deneyi.py --adet 200 --hiz 50 --kirilma
docker compose --profile servis up -d satis-akis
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

# Mimari, ölçek ve deney yöntemi

![Satış akışı ve toplu analiz omurgası](../kanit/mimari.png)

## Z0 · Garanti tablosu

| Bağlantı | Yerel kopya | Sıralama ve yazma | Ağ bölünmesinde davranış |
| --- | --- | --- | --- |
| Üretici → Kafka 4.0.0 | 1 broker kopyası | Bir bölümün ofset sırası. Üreticide `acks=all` ve idempotent gönderim. | Tek broker erişilemezse yazma durur. İstemci teslim hatasını kaydeder. |
| Kafka → Spark 3.5.3 | 1 Kafka kopyası ve 1 checkpoint birimi | Ofsetler, watermark ve durum checkpoint'e bağlı. Bir mikro grubun işlemleri yeniden denenebilir. | Spark aynı checkpoint ile devam eder. Saklama süresi geçtiyse `failOnDataLoss` işlemi durdurur. |
| S3 → Spark akış | 1 SeaweedFS kopyası | Ürün ve mağaza tabloları iş başında okunur. | Başlangıç okumaları başarısızsa akış başlamaz. |
| Üretici → SeaweedFS 4.48 → Spark toplu | 1 nesne kopyası | Nesne anahtarı üretim gününe göre. Sorgular olay zamanını kullanır. | Yazma veya okuma hatası işi durdurur. Toplu üretimde tüm nesneler tek işlemde yayınlanmaz. |
| Spark toplu → Parquet / Delta 3.2.1 | 1 nesne kopyası | Parquet dosyası bağımsızdır. Delta görünümü yalnızca logdaki geçerli dosyaları okur. | Yazılamayan commit görünmez. Önceki geçerli Delta sürümü, S3 erişimi varsa okunabilir. |
| Spark akış → MongoDB 7.0 | 1 MongoDB düğümü | Tek yazıcı. Olay defterinde benzersiz kimlik. Sonuç belgesinde grup kimliğiyle koşullu artış. | Yazılamayan grup hata verir ve Spark ilerlemeyi commit etmez. Bağlantı dönünce aynı checkpoint ile yeniden başlanır. |
| MongoDB → Python pano | 1 MongoDB düğümü | Her 5 saniyede gün ve kritik stok indeksleri okunur. | Mongo erişimi kesilirse pano HTTP 503 ve bağlantı durumu gösterir. |

## Z1 · Ölçek ve eşik

Senaryo 12.000 olay/s ortalama, 96.000 olay/s tepe ve 30 gün saklama ister. Ham depolama ortalama hızla ve kapasite rezerviyle, Kafka alımı ve akış işleme 8 katlık tepenin yaratacağı gecikmeyle boyutlandırılır. Formül `ortalama olay/s × ortalama bayt × 86.400 × 30`. Spark işi örnek JSONL nesnelerinin toplam baytını satır sayısına böler. Ham JSONL ve Kafka olayının boyutları ayrı değerlendirilir. Canlı üreticide oturum kimliği eklenmesi, sıkıştırma ve Kafka zarfı bayt miktarını etkiler.

Aşağıdaki hesapta **154,21 bayt/olay**, 14 JSONL nesnesindeki 462.631.139 baytın 3.000.000 satıra bölümüdür. Hız ve kapasite ondalık birimdedir. Kafka RF=3 sütunu, aynı ham baytla sıkıştırma öncesi kaba kapasiteyi gösterir. Zstd tahmini, ayrı biçim deneyindeki 42.596.976 / 421.999.430 bayt oranını kullanır. [Toplu ölçümler](../kanit/olcumler.csv)

| Yük | Ortalama / tepe (olay/s) | Ortalama / tepe giriş (MB/s) | 30 gün ham (TB) | Zstd tek kopya (TB) | Kafka RF=3 kaba (TB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1× | 12.000 / 96.000 | 1,85 / 14,80 | 4,80 | 0,48 | 14,39 |
| 10× | 120.000 / 960.000 | 18,51 / 148,04 | 47,97 | 4,84 | 143,90 |
| 100× | 1.200.000 / 9.600.000 | 185,05 / 1.480,42 | 479,65 | 48,42 | 1.438,96 |

Tek makine deney ortamı birkaç milyon satır içindir. Senaryoda ilk aday darboğaz, olayları Python sürücüsünden geçirip tek MongoDB’ye yazan akış işidir. 10× yükte bölüm sayısı ölçülen bölüm kapasitesi, tepe ve gecikme payıyla yeniden belirlenir. Spark işleyicileri ve nesne deposu dağıtılır, Mongo yazıları shard ve ön toplulaştırma üzerinden paralelleştirilir. 100× yükte kapasiteyi raf ve bölgeler arasında dağıtmak, sıcak ürünleri kovalara bölüp ikinci aşamada birleştirmek, nesne saklama sınıfları ve geri basınç sınırları gerekir. Bunlar kapasite tasarımıdır. Mevcut kanıtlar yerel deneyi kapsar.

## Z2, Z4 ve Z7 · Depolama

JSONL, Parquet Snappy, Zstd ve Gzip aynı temiz kayıt ve aynı yedi sütunla yazılır. Okuma sorgusu tüm biçimlerde `COUNT(*)` ve `SUM(adet)` döndürür. Spark önbelleği temizlenir, ölçümsüz bir ısınma turu yapılır, sıra tekrarlar arasında döndürülür. Sistem ve nesne istemcisinin önbelleği süreç içinde sıcak kalabilir. Ölçüm çoklu tekrar ve dosya baytıyla birlikte değerlendirilir.

Üç turda tüm biçimler 2.988.033 satır ve 28.124.599 adet döndürdü. Okuma medyanı JSON’da 5,8292 s, Snappy’de 0,5922 s, Zstd’de 0,4002 s ve Gzip’te 0,4915 s. Zstd, ölçülen üç kodek arasında en hızlı yazımı sağladı. Ana tarih bölümlü çıktının varsayılanı kitteki Snappy. Bu çıktı 112 dosya ve dosya başına ortalama 765.059 bayt üretti. Ölçüm sırasındaki Docker ortamı 8 vCPU ve 7,66 GiB belleğe sahipti. [Ölçümler](../kanit/olcumler.csv)

Ham nesneler `ham/satis/tarih=…/`, Parquet `islenmis/satis/tarih=…/` ve analitik Delta `tablolar/satis` altındadır. Tarih filtresi ilgili bölümleri seçebilir. Çok sayıda küçük nesne, S3 liste ve açma çağrılarını büyütür. Aynı tarih içindeki Parquet dosyaları ortalama boyut ve iş paralelliği elverdiğinde birleşebilir. S3'te dizin yeniden adlandırma taşımaya benzer kopyala/sil adımlarına dönüşebilir. Delta okuyucusu görünürlüğü işlem günlüğünden alır. Kapsam, yerel S3 uyumlu depoda tek Delta yazıcısını içerir.

Normal Delta tablosu yalnızca temiz olayları tutar. Zaman yolculuğu, ayrı tabloda ilk sürüm ve ardından 100 satır ekleyerek ölçülür. Atomiklik deneyi, ilk sürümdeki temiz satış kümesini tekrar Parquet nesnelerine yazar ve günlüğü yayımlamadan sonlanır. Yeni okuyucu her iki Delta sürümünü ve doğrudan Parquet sayısını kontrol eder. [Delta Lake 3.2.1 yazma kodu](https://github.com/delta-io/delta/blob/v3.2.1/spark/src/main/scala/org/apache/spark/sql/delta/files/TransactionalWrite.scala)

## Z3 ve Z8 · Kafka, watermark ve tekrarlar

Üretici satış olayını `siparis_id` ile sekiz bölüme dağıtır. Laboratuvar deneyi aynı 4.000 olayı `urun_id` ve `siparis_id` anahtarlarıyla ayrı Kafka konularına yollar ve teslim ofsetlerinin bölüm dağılımını karşılaştırır. Aynı olayın kopyaları aynı bölüme gider. Ürünün farklı hareketleri bölümler arası sıralanmaz. Stok işareti verilen hareketler toplandığı için sonuç, kabul edilen olay kümesine bağlıdır. Sıra-bağımlı stok rezervasyonu eklenecekse ürün bazlı sıralama yeniden tasarlanmalıdır.

Laboratuvarda RF=1 ile `acks=all` tek ISR kopyasını bekler. İdempotent üretici kendi yeniden denemelerini ayıklar. Uygulamanın aynı olayı iki defa göndermesi Spark ve MongoDB kimlik denetimine kalır. Üretimde başlangıç önerisi RF=3, minimum ISR=2 ve temiz lider seçimidir. Ağ bölünmesinde azınlık yazamaz. Sağlıklı ağda kopya onayı gecikmeyi artırır. Bu üretim tercihi PACELC açısından **PC/EC** yönündedir. Yerel tek düğümde ağ bölünmesi ve kopya çoğunluğu deneylenemez.

Ciro, Türkiye günü başına artımlı bir takvim penceresi. Stok, ürün başına açılıştan bu yana biriken hareket. Beş saniyelik tetikleme bulunan sonuçları gün kapanmadan yazar. İki dakikalık watermark, olay zamanı ilerlemesine bağlı olarak geç kayıtları ayıklar ve Spark'ın tekilleştirme durumunu sınırlar. Sınırda, en yeni olay daha ileri bir zaman taşıyorsa tam 120 saniye yaşındaki olay düşebilir. Deney önce watermark'ı işaretlerle ilerletir, sonra 30–120 saniye yaşlandırılmış olayları %5 ve %30 oranlarında aynı hızda ve aynı sayıda yollayıp sonuçları karşılaştırır. Gecikme gönderim öncesinden MongoDB grubunun tamamlandığı ana kadar izlenir. Pano yenilemesi ölçülen MongoDB gecikmesine 0–5 saniye daha ekleyebilir. [Spark Structured Streaming 3.5 belgeleri](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html)

| Watermark | Geç olay oranı | Gönderilen / geç / kabul / atılan | Kayıp | En yavaş MongoDB görünürlüğü |
| --- | ---: | --- | ---: | ---: |
| 1 dk | %5 | 200 / 10 / 193 / 7 | %3,5 | 9,845 s |
| 2 dk | %5 | 200 / 10 / 199 / 1 | %0,5 | 8,042 s |
| 2 dk | %30 | 200 / 60 / 199 / 1 | %0,5 | 10,211 s |

İki dakika, 50 olay/s hızındaki senaryo örneğinde %1 kayıp ve 30 saniye görünürlük hedeflerini karşıladı. Aynı deneyde Kafka bölüm başına en yoğun/ortalama oranı, ürün anahtarındaki 3,20’den sipariş kimliğinde 1,03’e düştü. [Akış sonuçları](../kanit/kendi-testim/akis-20261119-000304/20261119-000304-916aa/sonuc.json)

Standart satış üreticisiyle yapılan ek Windows koşusunda `--gec-orani 0.05` ve `--gec-orani 0.30` ayrı ayrı 20 saniye, 50 olay/s çalıştırıldı. İki dakikalık watermark ile her koşuda 1.000 olay gönderildi ve 1.000 benzersiz olay deftere ulaştı. Spark her iki koşuda da sıfır geç kayıt düşüşü bildirdi. Yukarıdaki kontrollü deney gecikmeyi 120 saniye sınırına kadar yayarak sınır durumunu ayrıca ölçer. [Standart üretici ölçümü](../kanit/watermark-uretici.json)

Kafka → Spark okuma ve MongoDB yazma Spark ofset commit edilmeden tekrar denenebilir. Olay defterinin benzersiz `_id` alanı aynı olayın ikinci kez kabulünü önler. Önceden kısmen yazılmış aynı batch, defterdeki batch kimliğinden yeniden hesaplanır. Ciro ve stok belgesinin artışı ve `son_batch` alanı aynı atomik MongoDB güncellemesindedir. Çökme halinde kabul edilen olayların sonuç etkisi tekilleşir. Farklı belgeler ve koleksiyonlar kısa süreli farklı batch'leri gösterebilir. MongoDB birimiyle Spark checkpoint birlikte saklanır ve tek yazıcıyla kullanılır.

`--cikti s3` açıkken olaylar ayrıca S3 üzerindeki Delta tablosuna yazılır. Delta `MERGE` işlemi daha önce kaydedilmiş `siparis_id` değerlerini yeniden eklemez. MongoDB ve Delta ayrı işlemlerle yazılır. Mikro grup yarıda kalırsa Spark aynı checkpoint ile tekrar çalıştırır ve her yazıcı kendi çıktısını tekilleştirir. Bu garanti Kafka’da hâlâ mevcut, geçerli ve watermark tarafından kabul edilen olaylar için geçerlidir. Kontrollü deneyde Spark dururken Kafka bir satış olayını onayladı. Yeniden başlatınca aynı olay MongoDB’de bir kez ve Delta’da bir kez bulundu. Ciro ve stok olay defteriyle uyuştu. [S3 yeniden başlatma deneyi](../kanit/akis-s3-yeniden-baslatma.json)

## Z5 · Spark planı

- `BroadcastExchange`, küçük ürün veya mağaza boyutunu yürütücülere gönderir. `BroadcastHashJoin … BuildRight`, boyutu sağ tarafta hash tablosuna alır. `SortMergeJoin` karşılaştırmasında iki taraf da anahtara göre yeniden bölümlenir ve sıralanır.
- `Exchange hashpartitioning(kategori, …)`, kısmi ciro ve adet değerlerini kategoriye göre aynı reduce bölümünde birleştirir. `Exchange rangepartitioning(toplam_ciro, …)`, sıralama için ciro aralıklarını bölümlere dağıtır. AQE küçük shuffle bölümlerini birleştirebilir.
- `PushedFilters` içindeki `IsNotNull(urun_id)` uygun olmayan join anahtarlarını taramada eler. İkinci sorgudaki `tur = satis` veri filtresinin aşağı itilmesi plan üzerinden incelenir. `ReadSchema` birinci sorgunun olay dosyasından sadece ürün kimliği, adet, fiyat ve tür okuduğunu gösterir. Tarih sütunu bölüm yolundan sağlanabilir.

## Z6 ve Z9 · Servis sorguları

MongoDB'de `ciro._id=gün|şehir` ve `stok._id=ürün` modelinin belgeleri, panonun ihtiyacı olan alanları gömer. Bir günün şehirleri `{tarih:1, ciro_kurus:-1, sehir:1}` ile, `stok ≤ 20` aralığı `{stok:1, _id:1}` ile taranır. Pano her ikisini 5 saniyede bir ister. MongoDB bu iki sorguya doğrudan bileşik indeks kullanır. Redis ile benzer okuma için sıralı kümeler ve ayrıca zaman/kalıcılık yönetimi gerekir. Yerel p99 deneyi, ölçüm dışı ısınma sonrasında her sorguyu 200 defa sürücüden çalıştırır. Hedef p99 en çok 50 ms. Üretimde `tarih` tek başına shard anahtarı olursa bugünün ciro yazıları tek shard'da yoğunlaşır. Olay defteri kimliği hash ile dağıtılabilir, çok sıcak ciro veya stok belgeleri kovalara bölünüp birleşik görünüm oluşturabilir.

Yerel p99 şehir sorgusunda 12,689 ms, kritik stok sorgusunda 3,200 ms ölçüldü. Bu değerler 50 ms hedefinin altındadır. Stok testi ürünü 150 adetten 19’a indirdi. İki Kafka kopyası tek satış etkisi yarattı. Sonraki iade ve stok girişi, üçer adet ekleyerek stoğu 25’e çıkardı. [Akış sonuçları](../kanit/kendi-testim/akis-20261119-000304/20261119-000304-916aa/sonuc.json)

## Z10 · Kalite, veri sözlüğü ve KVKK

| Alan | Tip | Örnek ve anlam |
| --- | --- | --- |
| olay_zamani | ISO 8601 zaman | `2026-11-16T10:32:00Z`; olay zamanı |
| siparis_id | Metin | `S000000014` veya oturum önekli sürüm; olay kimliği |
| magaza_id | Tamsayı | `19`; mağaza boyutu anahtarı |
| urun_id | Tamsayı | `1`; ürün veya stok boyutu anahtarı |
| adet | Pozitif tamsayı | `3`; hareket miktarı |
| birim_fiyat | Ondalık TL | `149.90`; birim fiyat |
| tur | Metin | `satis`, `iade` veya `stok_girisi` |

Toplu iş, ham = karantina + geçerli tekrar + temiz kontrolünü çalıştırır. Eksik alan, geçersiz değer ve türler Delta karantinasına ayrılır. Tekrarlar geçerli kayıtlar içinde sayılır. Çarpıklık Kafka dağılımında, geç olaylar watermark deneyinde ayrı ölçülür.

3.000.000 ham satır = 6.020 karantina + 5.947 geçerli tekrar + 2.988.033 temiz satır. Ham JSON denetiminde 3.036 satırda beklenen anahtar eksik, 2.984 satırda açık `null` bulundu. [Kalite ölçümleri](../kanit/olcumler.csv)

Olaylar sentetiktir. Müşteri adı, iletişim bilgisi, IP ve ödeme alanı bulunmaz. Gerçek sistemde sipariş kimliği müşteri kaydıyla birleşebiliyorsa dolaylı tanımlayıcı olarak ele alınır. Panoda kimlik yayımlanmaz. Gerçek veride kimlik ve karantina erişimi kısıtlanır, saklama süresi ve imha süreci tanımlanır. Şehir, kategori ve ürün grafikleri yalnızca toplulaştırılmış sonuçları içerir.

## Z11 · Kırılma noktaları

| Nokta ve tetikleyici | Belirti | Toparlanma ve kapsam |
| --- | --- | --- |
| Tek Kafka broker'ı durur | Üretici broker bağlantısı veya teslim zaman aşımı alır. Spark ofset alamaz ve ilerleme durur. | Kafka'yı başlat, yeni olayın MongoDB'ye geldiğini doğrula. Onaylanmamış olayları kaynakta aynı kimlikle yeniden gönder. Üretimde çoklu broker kullan. |
| Spark süreci durur veya bir batch yarıda kesilir | MongoDB son batch değişmez, Kafka'da gerilik büyür. Kısmi yazımda pano uyarı gösterir. | Aynı checkpoint ve MongoDB birimiyle yeniden başlat. Olay defteri, stok ve ciroyu tekrar sayımına karşı karşılaştır. |
| Delta Parquet nesnesi yazılırken commit öncesi iş durur | Nesne listesinde yeni dosya görünür, Delta geçmişi ilerlemez. | Delta görünümünden son geçerli sürümü oku. Sahipsiz dosyaları saklama penceresi sonunda bakım ile temizle. |
| Tek MongoDB düğümü erişilemez | Pano 503 verir ve akış yazımı bağlantı hatasıyla durur. | Depoya erişim dönünce aynı checkpoint'ten başlat. Uygun üretim ortamında çoğunluk onaylı replica set değerlendir. |

Kafka kapalıyken üretici sıfır onay ve `_MSG_TIMED_OUT` bildirdi. Broker yeniden açıldığında çalışan Spark oturumu yeni olayı aynı checkpoint kimliğiyle MongoDB’ye aktardı. Spark’ın kendi durdurma deneyinde de Kafka’da bekleyen bir olay yeniden başlatma sonrası deftere bir kez girdi. İki deneyde stok ve ciro defterden yeniden hesaplanarak karşılaştırıldı. [Canlı kesinti günlüğü](../kanit/kirilma-deneyi.log)

2.988.033 temiz satış satırı Parquet nesnelerine yazıldıktan sonra iş, commit öncesinde 91 koduyla kesildi. Doğrudan Parquet taraması 5.976.166 fiziksel satırı gördü. Son geçerli Delta sürümü 2.988.133 satır, sürüm 0 ise 2.988.033 satır döndürdü. [Delta günlüğü](../kanit/delta-20261118-233110-560cd2.log)

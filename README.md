# GBFS ile Dünya Bisiklet Paylaşım Sistemlerinin Canlı Akışı

Büyük Veri ve Açık Veri Analitiği dersi projesi. Üç şehrin bisiklet paylaşım sistemlerinden GBFS 2.3 verisi toplanır, akış hattıyla işlenir, analiz edilir ve görselleştirilir.

**Teknik referans:** [GBFS_Nihai_Veri_Sozlesmesi.md](GBFS_Nihai_Veri_Sozlesmesi.md) (v1.3). Şema, dönüşüm, zaman damgası, kalite, lisans, Kafka mesaj ve Raw Message Layer kuralları bu belgede tanımlıdır. Kod ve yapılandırma bu belgeye uymalıdır. Önceki sürümler değiştirilmeden [v1.2](GBFS_Nihai_Veri_Sozlesmesi_v1.2.md), [v1.1](GBFS_Nihai_Veri_Sozlesmesi_v1.1.md) ve [v1.0](GBFS_Nihai_Veri_Sozlesmesi_v1.0.md) dosyalarında saklanır; değişiklikler sözleşmenin 13. bölümündedir.

**Durum:** Gün 4 – Collector (tek seferlik), Kafka producer, teslimat takibi ve replay çalışıyor. Spark 4.2.0 ortamında Raw Message Layer (Kafka → Parquet) çalışıyor. Henüz Station Information / Station Status işleme, scheduler veya dashboard kodu yok.

## Veri kaynakları

| `system_id` | Sistem | Şehir | Saat dilimi | Dil | GBFS | Lisans |
| --- | --- | --- | --- | --- | --- | --- |
| `citi_bike` | Citi Bike | New York, ABD | America/New_York | `en` | 2.3 | Citi Bike Data Sharing Policy (kısmen doğrulandı) |
| `docomo_tokyo` | docomo bike share | Tokyo, Japonya | Asia/Tokyo | `ja` | 2.3 | CC BY 4.0 |
| `bicing` | Bicing | Barselona, İspanya | Europe/Madrid | `en` | 2.3 | Doğrulanmadı |

Endpoint adresleri, lisans bağlantıları ve kaynak gösterme metinleri `config/sources.yaml` dosyasındadır. Kaynakların hiçbiri API anahtarı veya özel istek başlığı istemez.

## Teknolojiler

Python, Apache Kafka, Apache Spark, Parquet, DuckDB, Streamlit, Docker

## Klasör yapısı

```
GBFS/
├── config/
│   ├── sources.yaml        # Üç kaynağın endpoint, saat dilimi, dil ve lisans bilgileri
│   └── settings.yaml       # Çekim aralıkları, HTTP zaman aşımları, kalite eşikleri, istisnalar, veri yolları
├── src/
│   ├── collectors/         # GBFS HTTP toplayıcıları
│   ├── kafka/              # Kafka producer, teslimat durumu ve replay
│   ├── processors/         # Spark işleme (raw_messages.py: Raw Message Layer)
│   ├── storage/            # Parquet ve DuckDB yazma/okuma
│   ├── analytics/          # Analiz sorguları
│   └── dashboard/          # Streamlit uygulaması
├── data/
│   ├── raw/                # API'den alınan orijinal JSON yanıtları (depoya eklenmez)
│   ├── processed/          # Parquet: raw_messages/ (Kafka mesajları); işlenmiş tablolar ileride
│   └── warehouse/          # DuckDB veritabanı
├── logs/                   # Uygulama logları
├── tests/                  # pytest testleri
├── docker/
│   └── spark/              # spark-defaults.conf, Kafka smoke test'i, Raw Message Layer doğrulaması
├── checkpoint/             # Spark streaming checkpoint'leri (depoya eklenmez)
├── .venv/                  # Python sanal ortamı (depoya eklenmez)
├── docker-compose.yml      # Kafka servisi (KRaft, tek broker)
├── docker-compose.spark.yml # Spark 4.2.0 servisi (Kafka'dan ayrı compose projesi)
├── .env.example            # Ortam değişkeni şablonu
├── .gitignore
├── requirements.txt
├── README.md
├── GBFS_Nihai_Veri_Sozlesmesi.md       # Veri sözleşmesi v1.3
├── GBFS_Nihai_Veri_Sozlesmesi_v1.2.md  # v1.2 arşivi (değiştirilmez)
├── GBFS_Nihai_Veri_Sozlesmesi_v1.1.md  # v1.1 arşivi (değiştirilmez)
└── GBFS_Nihai_Veri_Sozlesmesi_v1.0.md  # v1.0 arşivi (değiştirilmez)
```

## Kurulum

**Gereksinimler:**
- Python 3.13
- Java 17 veya 21 (PySpark için)
- Docker Desktop: Linux container modunda, WSL2 altyapısıyla
- Docker Compose v2 (`docker compose` komutu; Docker Desktop ile gelir)
- Kafka için ayrı kurulum gerekmez. Kafka, `apache/kafka:4.4.0` imajıyla Docker içinde çalışır.

**Windows (PowerShell):**

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env
```

PowerShell betik çalıştırmayı engellerse, etkinleştirme komutundan önce şunu çalıştırın: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`

**macOS / Linux:**

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
cp .env.example .env
```

Kurulumdan sonra `.env` dosyasındaki Kafka değerlerini ortamınıza göre gözden geçirin. Gizli değerleri yalnızca `.env` dosyasına yazın.

## Kafka (Docker)

`docker-compose.yml` tek bir servis tanımlar: `kafka`. Bu servis, KRaft modunda (ZooKeeper olmadan) çalışan tek broker'lı bir Kafka 4.4.0'dır. Compose proje adı `gbfs`, container adı `gbfs-kafka-1`'dir.

**Çalıştırma.** Önce Docker Desktop'ı başlatın ve Engine'in hazır olmasını bekleyin. Ardından proje kök dizininde:

```powershell
docker compose up -d       # Kafka'yı başlatır
docker compose ps          # Durum: "Up ... (healthy)" görünmeli
docker compose logs kafka  # Gerekirse loglar
```

Restart politikası tanımlı değildir. Docker Desktop yeniden başlatıldığında Kafka'yı `docker compose up -d` ile tekrar başlatın.

**Durdurma:**

```powershell
docker compose stop        # Container'ı durdurur, silmez
docker compose down        # Container'ı ve ağı kaldırır; Kafka verisi korunur
```

> **Uyarı:** `docker compose down -v` komutu `gbfs_kafka-data` volume'ünü siler. Bu, tüm topic'leri ve mesajları geri dönüşsüz olarak yok eder.

**Bağlantı adresleri:**

| Nereden | Adres | Örnek kullanım |
| --- | --- | --- |
| Windows host | `localhost:9092` | `.venv` içindeki Python collector ve producer (`.env`: `KAFKA_BOOTSTRAP_SERVERS`) |
| Docker ağı (`gbfs_default`) içinden | `kafka:29092` | Aynı ağdaki container'lar, ör. ileride Spark |

Host portu yalnızca yerel makineye açıktır (`127.0.0.1` ve `[::1]`). Container içinden `localhost:9092` adresi kullanılmaz; orada `localhost` container'ın kendisidir.

**Veri kalıcılığı.** Kafka verisi `gbfs_kafka-data` adlı Docker named volume'ünde (`/var/lib/kafka/data`) tutulur. Container yeniden başlatılsa da yeniden oluşturulsa da veri korunur. Bu durum test edildi.

**Test topic'i.** `gbfs-test` yalnızca bağlantı testleri içindir; proje topic'lerinden bağımsızdır. Topic listesini görmek için:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Git Bash kullanılıyorsa, `/opt/...` yolunun Windows yoluna çevrilmemesi için komutun başına `MSYS_NO_PATHCONV=1` ekleyin.

**Spark:** Kafka'yı `kafka:29092` üzerinden okuyabiliyor; veri işleme henüz yok (bkz. "Spark (Docker)"). Kafka'ya yalnızca collector yazıyor (aşağıdaki bölüm).

## Collector ve Kafka akışı

```
GBFS API ──> Collector ──> data/raw (gövde + .meta.json) ──> Kafka producer ──> Kafka (KRaft)
                                  ▲                                  │
                                  └──── kafka_delivery güncellenir ◄─┘
```

Collector her başarılı çekimi **önce diske**, sonra Kafka'ya yazar. Kafka kapalıysa veya erişilemiyorsa ham veri yine `data/raw` altına yazılır ve kayıt `failed` olarak işaretlenir. Başarısız API çekimleri Kafka'ya gönderilmez.

**Çalıştırma** (proje kök dizininde, `.venv` etkin, Kafka için `.env` gerekli):

```powershell
python -m src.collectors.collector             # çek, diske yaz, Kafka'ya gönder
python -m src.collectors.collector --no-kafka  # yalnızca diske yaz; kayıtlar "pending" kalır
```

Çıkış kodları: `0` bütün çekimler ve gönderimler başarılı · `1` en az biri başarısız · `2` yapılandırma hatası. Scheduler yoktur; her çalıştırma tek seferliktir.

**Mesaj modeli** (sözleşme 11.1):

| Öğe | Değer |
| --- | --- |
| Topic | `gbfs.station_information.raw`, `gbfs.station_status.raw`; her biri 1 partition, replikasyon 1, saklama 7 gün |
| Key | `system_id` (`citi_bike`, `docomo_tokyo`, `bicing`) |
| Value | API'nin orijinal JSON gövdesi; `data/raw` altındaki dosyayla bayt bayt aynı |
| Timestamp | `collected_at` (ms) |
| Header'lar | `collection_id`, `system_id`, `feed_name`, `feed_url`, `gbfs_version`, `language`, `collected_at`, `http_status`, `source_last_updated`, `ttl`, `record_count`, `raw_file`, `content_sha256` |
| Producer | gzip sıkıştırma, `acks=all`, `enable.idempotence=true`, `message.max.bytes` 5 MiB, `delivery.timeout.ms` 30000 |

Eksik topic'leri producer başlarken oluşturur; var olan topic'lere dokunmaz.

**Teslimat durumu.** Her başarılı çekimin `.meta.json` dosyasında bir `kafka_delivery` bölümü bulunur (sözleşme 11.2). Durum `pending` olarak başlar, sonra `delivered` veya `failed` olur. Bölümde `topic`, `attempts`, `last_attempt_at`, `delivered_at`, `partition`, `offset` ve `error_message` alanları vardır.

**Replay.** `pending` ve `failed` kayıtları yeniden göndermek için:

```powershell
python -m src.kafka.replay --dry-run          # yalnızca listele; Kafka'ya bağlanmaz, dosya değiştirmez
python -m src.kafka.replay                    # gönder
python -m src.kafka.replay --min-age-sec 0    # son 60 sn içindeki pending kayıtları da dahil et
```

- Replay ham dosyanın SHA-256 ve bayt sayısını doğrular; uyuşmazlıkta göndermez.
- Mesajı ilk gönderimle aynı topic, key, timestamp, header ve value ile üretir; `collection_id` değişmez.
- Ham JSON dosyasına dokunmaz; yalnızca `kafka_delivery` bölümünü günceller.
- `delivered` kayıtları yeniden göndermez.

Loglar `logs/collector.log` ve `logs/replay.log` dosyalarına yazılır.

> **Teslim garantisi en az bir kezdir (at-least-once).** Onayı alınamamış bir mesaj replay ile ikinci kez yazılabilir. Tüketiciler mükerrerleri `collection_id` header'ıyla ayıklamalı ve zaman sıralamasını offset'e göre değil `collected_at`'e göre yapmalıdır.

## Spark (Docker)

`docker-compose.spark.yml`, Kafka'dan ayrı bir compose projesidir (`gbfs-spark`). Kafka'nın `docker-compose.yml` dosyasını değiştirmez; Kafka'nın `gbfs_default` ağına `external` olarak katılır.

| Öğe | Değer |
| --- | --- |
| İmaj | `spark:4.2.0-java21-python3`: Spark 4.2.0, Scala 2.13, Java 21, Python 3.10 (resmi imaj, değiştirilmeden) |
| Servis / container | `spark` / `gbfs-spark-spark-1`. `spark-ivy-init` önbellek klasörüne bir kez sahiplik verip kapanır. |
| Kafka adresi | `kafka:29092`. Container içinden `localhost:9092` kullanılmaz. |
| Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0`, `spark-submit --packages` ile; bağımlılıkları arasında `kafka-clients` 3.9.2 ve `commons-pool2` 2.13.1 var. |
| Bellek | Container sınırı 3 GB, driver 1536 MB (`docker/spark/spark-defaults.conf`). `master` = `local[2]`. |
| `.venv` | PySpark 4.2.0 (`requirements.txt`), container ile aynı sürüm |

**Başlatma ve durdurma** (önce Kafka çalışıyor olmalı):

```powershell
docker compose up -d                                   # Kafka (gbfs_default ağını da oluşturur)
docker compose -f docker-compose.spark.yml up -d       # Spark
docker compose -f docker-compose.spark.yml ps -a
docker compose -f docker-compose.spark.yml down        # Spark'ı kaldırır; Kafka'ya, verilere ve önbelleğe dokunmaz
```

**Smoke test** (salt okunur; iki topic'i `startingOffsets=earliest` ve `includeHeaders=true` ile okuyup konsola yazar):

```powershell
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 /opt/gbfs/docker/spark/kafka_smoke_test.py
```

- Smoke test Kafka'ya yazmaz ve offset commit etmez. Kendi checkpoint'ini container içinde `/tmp`'de tutar ve sonunda siler.
- Connector yalnızca ilk çalıştırmada Maven Central'dan indirilir (internet gerekir); sonraki çalıştırmalarda önbellekten gelir.
- Git Bash kullanılıyorsa komutun başına `MSYS_NO_PATHCONV=1` ekleyin.

**Dizinler:**

| Container yolu | Kaynak | Erişim | Kullanım |
| --- | --- | --- | --- |
| `/opt/gbfs` | Proje kökü | Salt okunur | Kod ve `config/` |
| `/opt/gbfs/data/processed` | `data/processed` | Yazılabilir | Parquet çıktısı (`raw_messages/`) |
| `/opt/gbfs/checkpoint` | `checkpoint/` | Yazılabilir | Streaming checkpoint'leri (`raw_messages_*`) |
| `/opt/spark-ivy` | `gbfs_spark-ivy` named volume | Yazılabilir | Connector önbelleği (`spark.jars.ivy`) |

Bind mount'lar host dizinlerini kullandığı için Parquet ve checkpoint dosyaları container yeniden oluşturulsa da kalır. `docker compose -f docker-compose.spark.yml down -v` yalnızca `gbfs_spark-ivy` önbelleğini siler.

### Raw Message Layer (Kafka → Parquet)

`src/processors/raw_messages.py`, iki raw topic'i iki bağımsız streaming query ile okur ve mesajları **değiştirmeden** Parquet'e yazar (sözleşme 12. bölüm). Yazılan her satır şunları taşır:
- Kafka bilgileri: `topic`, `partition`, `offset`, `kafka_timestamp`, `key`;
- `value` (BINARY, bayt bayt) ve `headers`;
- header'lardan çıkarılan 13 metadata kolonu;
- `value_sha256`, `sha256_valid` ve `collected_date`.

Hiçbir mesaj silinmez veya ayıklanmaz; mükerrerler korunur.

```powershell
# Çalıştır: yeni Kafka mesajlarını işler ve durur (trigger availableNow)
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 /opt/gbfs/src/processors/raw_messages.py

# Doğrula (salt okunur): Parquet satırlarını Kafka'daki kaynak mesajlarla birebir karşılaştırır
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 /opt/gbfs/docker/spark/verify_raw_messages.py
```

| Topic | Parquet dizini | Checkpoint |
| --- | --- | --- |
| `gbfs.station_information.raw` | `data/processed/raw_messages/station_information/collected_date=…/` | `checkpoint/raw_messages_station_information/` |
| `gbfs.station_status.raw` | `data/processed/raw_messages/station_status/collected_date=…/` | `checkpoint/raw_messages_station_status/` |

- **Ayarlar:** ZSTD sıkıştırma, `TIMESTAMP_MICROS` (UTC), `failOnDataLoss=true`, batch başına en fazla 300 mesaj, tarih başına tek dosya (`coalesce(1)`).
- **`maxOffsetsPerTrigger` (300):** Mesaj **sayısını** sınırlar, veri boyutunu veya bellek kullanımını sınırlamaz; bir bellek garantisi değildir. 5 MiB'lık tek mesaj sınırıyla (sözleşme 11.1) teorik üst sınır batch başına 300 × 5 MiB = 1500 MiB sıkıştırmasız value'dur.
- **İlk ve sonraki çalıştırmalar:** İlk çalıştırma `startingOffsets=earliest` ile en baştan okur. Sonrakiler checkpoint'ten devam eder; yeni mesaj yoksa hiçbir dosya değişmez.
- **Seçenekler:** `--feeds station_status` yalnızca bir topic'i çalıştırır. `--max-offsets-per-trigger` batch başına mesaj sınırını değiştirir.
- **Checkpoint:** Çıktı dizini ve checkpoint birlikte korunmalı veya birlikte silinmelidir. Yalnızca birini silmek query'nin kaldığı yerden tutarlı devam etmesini bozar.
- **DuckDB ile okuma:** `read_parquet('data/processed/raw_messages/station_status/**/*.parquet', hive_partitioning = true)`.

## Windows ve Docker ortamlarının ayrımı

Proje iki ayrı çalışma ortamı kullanır:

| | Windows geliştirme ortamı | Docker Linux container ortamı |
| --- | --- | --- |
| Neler çalışır | Python 3.13 (`.venv`), VS Code, PySpark paketi, Java 21 | Kafka (`gbfs-kafka-1`), Spark (`gbfs-spark-spark-1`) |
| İşletim sistemi | Windows 11 | Linux (Docker Desktop'ın WSL2 sanal makinesi) |
| Kafka adresi | `localhost:9092` | `kafka:29092` |
| Dosya yolları | `C:\Users\...\GBFS\...` | Container içi yollar, ör. `/opt/kafka`, `/var/lib/kafka/data` |

Bu iki ortam aynı dosya sistemini veya aynı `localhost` adresini paylaşmaz. Proje dosyaları container'lara bağlanmamıştır. Kafka verisi Windows dosya sisteminde değil, Docker volume'ündedir.

## Windows ve Spark ile bilinen riskler

Bu maddeler henüz uygulanmadı. Spark kodu yazılırken ele alınacak.

| Risk | Belirti | Gerekli önlem |
| --- | --- | --- |
| `HADOOP_HOME` tanımlı değil; `winutils.exe` ve `hadoop.dll` yok | Spark yerel diske Parquet veya checkpoint yazarken `NativeIO` / `HADOOP_HOME and hadoop.home.dir are unset` hatası verir. | PySpark'ın içerdiği Hadoop sürümüyle uyumlu `winutils.exe` ve `hadoop.dll` dosyaları gerekir. `HADOOP_HOME` bunların bulunduğu klasörü göstermelidir. |
| Sistemin varsayılan Python'u 3.13 değil | Spark worker süreci farklı bir Python başlatırsa sürüm uyuşmazlığı hatası çıkar. | `PYSPARK_PYTHON` ve `PYSPARK_DRIVER_PYTHON` değişkenleri `.venv` içindeki Python'u göstermelidir. |
| `JAVA_HOME` tanımlı değil | Spark, `PATH` üzerindeki Java'yı kullanır. Birden fazla JDK varsa yanlış sürüm seçilebilir. | `JAVA_HOME` değişkenini JDK 17 veya 21 klasörüne ayarlayın. Boş değerle tanımlamayın. |
| Yolda boşluk (ör. `C:\Users\Ad Soyad\...`) | Spark'ın Windows başlatma betikleri boşluk içeren yollarda hata verebilir. | Hata görülürse proje veya `SPARK_HOME` / `HADOOP_HOME` klasörlerini boşluksuz bir yola taşıyın. |
| Spark'ın Kafka'dan okuması | Kafka connector `pip` ile kurulmaz; `spark-sql-kafka-0-10_2.13` JAR'ı çalışma anında Maven Central'dan indirilir. | Spark Docker'da çalışır (bkz. "Spark (Docker)"). Connector Spark ile aynı sürümdedir (4.2.0) ve `gbfs_spark-ivy` önbelleğinde tutulur. İlk çalıştırmada internet gerekir. |

`.env.example` dosyasında bu değişkenler için yorum satırı olarak şablon vardır.

## Yapılandırma

- **`config/sources.yaml`:** Kaynak tanımları. Adresler veri sözleşmesinden aynen alınmıştır. Her kaynak için lisans durumu (`license.status`) ve `raw_data_public: false` tanımlıdır.
- **`config/settings.yaml`:** Sözleşmedeki parametreler:
  - `collection`: `station_status` çekim aralığı 60 sn, `station_information` çekim aralığı 86400 sn
  - `http`: bağlantı zaman aşımı 5 sn, okuma zaman aşımı 15 sn, en fazla 3 deneme, bekleme tabanı 1 sn
  - `kafka`: topic adları, partition, replikasyon, saklama ve producer ayarları
  - `quality`: `last_reported` kalite eşikleri ve bilinen istasyon istisnaları (şu an boş)
- **`docker-compose.yml`:** Kafka servisi; listener'lar, KRaft ayarları ve named volume tanımı.
- **`.env`:** Gizli veya ortama özel değerler (Kafka bağlantısı, Windows/Spark yolları). Depoya eklenmez.

## Lisans ve kaynak gösterme

Verinin gösterildiği her çıktıda üç kaynağın kaynak gösterme metni yer almalıdır (sözleşme 9.2).

Ham kayıtlar ve `data/raw` klasöründeki orijinal JSON yanıtları yerel olarak tutulur ve depoya eklenmez. Üç kaynağın ham verisi de herkese açık paylaşılmaz (sözleşme 9.3, 9.4). Citi Bike ve Bicing için yeniden dağıtım izni doğrulanmamıştır.

# GBFS ile Dünya Bisiklet Paylaşım Sistemlerinin Canlı Akışı

Büyük Veri ve Açık Veri Analitiği dersi projesi. Üç şehrin bisiklet paylaşım sistemlerinden GBFS 2.3 verisi toplanır, akış hattıyla işlenir, analiz edilir ve görselleştirilir.

**Teknik referans:** [GBFS_Nihai_Veri_Sozlesmesi.md](GBFS_Nihai_Veri_Sozlesmesi.md) (v1.6). Şema, dönüşüm, zaman damgası, kalite, lisans, Kafka mesaj, Raw Message Layer, Station Information ve Station Status işlenmiş katmanı ile DuckDB zamansal katmanı kuralları bu belgede tanımlıdır. Kod ve yapılandırma bu belgeye uymalıdır. Önceki sürümler değiştirilmeden [v1.5](GBFS_Nihai_Veri_Sozlesmesi_v1.5.md), [v1.4](GBFS_Nihai_Veri_Sozlesmesi_v1.4.md), [v1.3](GBFS_Nihai_Veri_Sozlesmesi_v1.3.md), [v1.2](GBFS_Nihai_Veri_Sozlesmesi_v1.2.md), [v1.1](GBFS_Nihai_Veri_Sozlesmesi_v1.1.md) ve [v1.0](GBFS_Nihai_Veri_Sozlesmesi_v1.0.md) dosyalarında saklanır; değişiklikler sözleşmenin 16. bölümündedir.

**Durum:** Gün 7 – Collector (tek seferlik), Kafka producer, teslimat takibi ve replay çalışıyor. Spark 4.2.0 ortamında Raw Message Layer (Kafka → Parquet), Station Information ve Station Status işlenmiş katmanları (Raw Message Layer → Parquet) çalışıyor. DuckDB zamansal katmanı (`effective_collected_at` ve SI–SS ASOF LEFT JOIN görünümleri) çalışıyor. Henüz scheduler, veri kalite raporu veya dashboard kodu yok.

## Veri kaynakları

| `system_id` | Sistem | Şehir | Saat dilimi | Dil | GBFS | Lisans |
| --- | --- | --- | --- | --- | --- | --- |
| `citi_bike` | Citi Bike | New York, ABD | America/New_York | `en` | 2.3 | Citi Bike Data Sharing Policy (kısmen doğrulandı) |
| `docomo_tokyo` | docomo bike share | Tokyo, Japonya | Asia/Tokyo | `ja` | 2.3 | CC BY 4.0 |
| `bicing` | Bicing | Barselona, İspanya | Europe/Madrid | `en` | 2.3 | Doğrulanmadı |

Endpoint adresleri, lisans bağlantıları ve kaynak gösterme metinleri `config/sources.yaml` dosyasındadır. Kaynakların hiçbiri API anahtarı veya özel istek başlığı istemez.

## Teknolojiler

Python, Apache Kafka, Apache Spark, Parquet, DuckDB, Streamlit, Docker

Şu an kullanılanlar: Python (collector, producer, replay, testler), Kafka 4.4.0, Spark 4.2.0 (Docker), Parquet (ZSTD) ve Docker. DuckDB 2.0.1, Parquet katmanları üzerinde bellekte tanımlanan zamansal görünümler (`effective_collected_at`, SI–SS ASOF LEFT JOIN) için kullanılıyor; kalıcı `.duckdb` dosyası yok. Streamlit dashboard sonraki aşamadır.

## Klasör yapısı

```
GBFS/
├── config/
│   ├── sources.yaml        # Üç kaynağın endpoint, saat dilimi, dil ve lisans bilgileri
│   └── settings.yaml       # Çekim aralıkları, HTTP zaman aşımları, kalite eşikleri, istisnalar, veri yolları
├── src/
│   ├── collectors/         # GBFS HTTP toplayıcıları
│   ├── kafka/              # Kafka producer, teslimat durumu ve replay
│   ├── processors/         # Spark işleme (raw_messages.py: Raw Message Layer; station_information.py, station_status.py: işlenmiş katmanlar)
│   ├── storage/            # Parquet ve DuckDB yazma/okuma (henüz boş)
│   ├── analytics/          # DuckDB zamansal katmanı (temporal_views.py: görünümler; verify_temporal_views.py: doğrulama)
│   └── dashboard/          # Streamlit uygulaması (henüz boş)
├── data/
│   ├── raw/                # API'den alınan orijinal JSON yanıtları (depoya eklenmez)
│   ├── processed/          # Parquet: raw_messages/ (Kafka mesajları), station_information/, station_status/ (işlenmiş)
│   └── warehouse/          # DuckDB veritabanı için ayrıldı (boş; görünümler bellekte kurulur, .duckdb dosyası yok)
├── logs/                   # Uygulama logları
├── tests/                  # pytest testleri
├── docker/
│   └── spark/              # spark-defaults.conf, Kafka smoke test'i, Raw Message Layer, SI ve SS doğrulama/test betikleri
├── checkpoint/             # Spark streaming checkpoint'leri (depoya eklenmez)
├── .venv/                  # Python sanal ortamı (depoya eklenmez)
├── docker-compose.yml      # Kafka servisi (KRaft, tek broker)
├── docker-compose.spark.yml # Spark 4.2.0 servisi (Kafka'dan ayrı compose projesi)
├── .env.example            # Ortam değişkeni şablonu
├── .gitignore
├── requirements.txt
├── README.md
├── GBFS_Nihai_Veri_Sozlesmesi.md       # Veri sözleşmesi v1.6
├── GBFS_Nihai_Veri_Sozlesmesi_v1.5.md  # v1.5 arşivi (değiştirilmez)
├── GBFS_Nihai_Veri_Sozlesmesi_v1.4.md  # v1.4 arşivi (değiştirilmez)
├── GBFS_Nihai_Veri_Sozlesmesi_v1.3.md  # v1.3 arşivi (değiştirilmez)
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
| Docker ağı (`gbfs_default`) içinden | `kafka:29092` | Aynı ağdaki container'lar, ör. Spark |

Host portu yalnızca yerel makineye açıktır (`127.0.0.1` ve `[::1]`). Container içinden `localhost:9092` adresi kullanılmaz; orada `localhost` container'ın kendisidir.

**Veri kalıcılığı.** Kafka verisi `gbfs_kafka-data` adlı Docker named volume'ünde (`/var/lib/kafka/data`) tutulur. Container yeniden başlatılsa da yeniden oluşturulsa da veri korunur. Bu durum test edildi.

**Test topic'i.** `gbfs-test` yalnızca bağlantı testleri içindir; proje topic'lerinden bağımsızdır. Topic listesini görmek için:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Git Bash kullanılıyorsa, `/opt/...` yolunun Windows yoluna çevrilmemesi için komutun başına `MSYS_NO_PATHCONV=1` ekleyin.

**Spark:** Kafka'yı `kafka:29092` üzerinden okur ve Raw Message Layer'a yazar (bkz. "Spark (Docker)"). Spark Kafka'ya yazmaz ve offset commit etmez. Kafka'ya yalnızca collector ve replay yazar (aşağıdaki bölüm).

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
| `/opt/gbfs/data/processed` | `data/processed` | Yazılabilir | Parquet çıktısı (`raw_messages/`, `station_information/`, `station_status/`, geçici `_staging/`) |
| `/opt/gbfs/checkpoint` | `checkpoint/` | Yazılabilir | Streaming checkpoint'leri (`raw_messages_*`, `station_information`, `station_status`) |
| `/opt/spark-ivy` | `gbfs_spark-ivy` named volume | Yazılabilir | Connector önbelleği (`spark.jars.ivy`) |

Bind mount'lar host dizinlerini kullandığı için Parquet ve checkpoint dosyaları container yeniden oluşturulsa da kalır. `docker compose -f docker-compose.spark.yml down -v` yalnızca `gbfs_spark-ivy` önbelleğini siler.

### Çalıştırma sırası

Onaylanan sıra (sözleşme 2. bölüm):

```
Collector  →  onaylı replay (pending/failed kayıtlar)  →  Raw Message Layer  →  Station Information, Station Status  →  DuckDB zamansal görünümleri
```

- **Replay:** Yalnızca açıkça onaylandığında çalıştırılır. 26.11.2026 backfill'inden kalan 11 `pending` kayıt, 27.11.2026 21:32Z'de onaylı replay ile gönderildi (11/11 `delivered`; sözleşme 11.4). Şu an `pending` kayıt yok.
- **Neden bu sıra:** Replay, Raw Message Layer'dan önce çalışırsa, sonradan gelen ve daha erken toplanmış kopyalar işlenmiş katmanlara geç girmez (sözleşme 13.10/3, 14.5).
- **İşlenmiş katmanlar:** Station Information ve Station Status birbirinden bağımsızdır; ikisi de yalnızca Raw Message Layer'ı okur.
- **DuckDB zamansal görünümleri:** Ayrı bir işleme adımı değildir; Parquet katmanları üzerinde okuma anında, bağlantı başına tanımlanır (aşağıdaki "DuckDB zamansal katmanı" bölümü).
- **Komutlar:** Her adımın komutu aşağıdaki bölümlerdedir.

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

### Station Information işlenmiş katmanı (Raw Message Layer → Parquet)

`src/processors/station_information.py`, Raw Message Layer'daki Station Information mesajlarını sözleşmenin 3. bölümündeki şemaya dönüştürür (sözleşme 13. bölüm). Her istasyon tek satır olur. Aynı anlık görüntünün tekrarları ayıklanır.

**Çalıştırma sırası:** Önce Raw Message Layer, sonra Station Information. Kafka'ya bağlanmaz; `--packages` gerekmez.

```powershell
# 1. Raw Message Layer (yeni Kafka mesajı varsa yazar)
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 /opt/gbfs/src/processors/raw_messages.py

# 2. Station Information dönüşümü: yeni ham dosyaları işler ve durur (trigger availableNow)
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  /opt/gbfs/src/processors/station_information.py

# 3. Doğrula (salt okunur): satırları ham JSON'dan bağımsız olarak hesaplanan beklenen satırlarla karşılaştırır
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  /opt/gbfs/docker/spark/verify_station_information.py

# Uçtan uca akış testi (yalnızca container'ın /tmp dizinini kullanır; proje verisine dokunmaz)
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  /opt/gbfs/docker/spark/e2e_station_information.py
```

| | Yol |
| --- | --- |
| Girdi | `data/processed/raw_messages/station_information/` (yalnızca `_spark_metadata` günlüğündeki dosyalar) |
| Çıktı | `data/processed/station_information/collected_date=YYYY-MM-DD/batch-NNNNNN.zstd.parquet` |
| Checkpoint | `checkpoint/station_information/` |
| Geçici | `data/processed/_staging/station_information/` (yalnızca bir batch yazılırken var) |

**Kolonlar:** `system_id`, `station_id`, `name`, `lat`, `lon`, `capacity`, `source_last_updated`, `collection_id`, `collected_at`, `collected_date`. Sıkıştırma ZSTD, zaman damgaları `TIMESTAMP_MICROS` (UTC). Bölümleme yalnızca `collected_date` ile yapılır.

- **Onaylanan kurallar (27.11.2026):** Negatif `capacity` reddedilir. Opsiyonel alanda eksik alan ile JSON `null` NULL olur. JSON metni olmayan `station_id` reddedilir.
- **Tipler açıkça kontrol edilir:**
  - JSON, Spark'ın VARIANT tipiyle okunur.
  - `station_id` ve `name` JSON metni, `lat` ve `lon` JSON sayısı, `capacity` JSON tamsayısı olmalıdır. Uymayan istasyon reddedilir; değer dönüştürülmez.
  - Örneğin `"capacity": "10"` veya `10.0` geçersizdir.
  - `capacity` yoksa veya `null` ise NULL yazılır.
- **Geçersiz kayıtlar:** Çıktıya yazılmaz. Her batch'in sonunda standart çıktıya snapshot bazında şu bilgiler yazılır:
  - mesaj sayısı
  - yazılan ve reddedilen istasyon sayısı, ret nedenleriyle
  - `record_count − yazılan` farkı

  Orijinal içerik Raw Message Layer'da kalır.
- **Mükerrerler:** Anahtar `(system_id, source_last_updated)`, içerik `value_sha256`'dır.
  - Aynı içerik tek snapshot olarak yazılır: en erken `collected_at`, eşitlikte en küçük `collection_id`.
  - Daha önce yazılmış bir anahtarın kopyası yazılmaz. Watermark yoktur; replay ile gelen eski kayıtlar elenmez.
  - Sonradan gelen, daha erken `collected_at`'li bir kopya, yazılmış snapshot'ın `collected_at` değerini değiştirmez.
  - Bu etki SI–SS eşleştirmesinde DuckDB'de hesaplanan `effective_collected_at` ile giderilir (sözleşme 2. bölüm, 13.10/3, 15; uygulandı, aşağıdaki "DuckDB zamansal katmanı" bölümü). Fiziksel `collected_at` değiştirilmez.
  - Etkiyi azaltmak için yukarıdaki çalıştırma sırasına uyun.
- **Aynı anahtar, farklı içerik:** Veri tutarsızlığıdır. Query durur, o batch'ten hiçbir şey yazılmaz, checkpoint ilerlemez ve tutarsız anahtarlar yazdırılır. Karantina mekanizması henüz yoktur (sözleşme 13.10).
- **Tekrar çalıştırma:** Yeni ham dosya yoksa hiçbir dosya değişmez. Yarıda kalan bir batch aynı adlı dosyaları yeniden yazar; mükerrer dosya oluşmaz.
- **Checkpoint:** Çıktı dizini ile checkpoint birlikte korunmalı veya birlikte silinmelidir. Çıktı dolu ama checkpoint yoksa iş başlamaz.
- **DuckDB ile okuma:** `read_parquet('data/processed/station_information/**/*.parquet', hive_partitioning = true)`.

**İlk çalıştırma (27.11.2026):** 12 ham SI mesajından 8 snapshot çıktı. 4 mesaj, aynı içerikli mükerrerdi: Citi Bike ve docomo'da 2'şer. 11.082 satır yazıldı: Citi Bike 5.038, docomo 3.872, Bicing 2.172. Reddedilen istasyon 0. `verify_station_information.py` 21/21, `e2e_station_information.py` 30/30 geçti.

**Gün 6: ikinci çalıştırma, batch 1 (27.11.2026 ~21:45Z):** Replay edilen 5 SI mesajı işlendi ve 5 yeni snapshot oluştu (mükerrer 0, reddedilen 0, 7.475 satır, `batch-000001.zstd.parquet`). Toplam: 17 ham mesaj, **13 snapshot, 18.557 satır** (Citi Bike 7.557, docomo 7.742, Bicing 3.258). `verify_station_information.py` 21/21. Batch 0 kaydı yukarıda olduğu gibi duruyor (sözleşme 13.9).

### Station Status işlenmiş katmanı (Raw Message Layer → Parquet)

`src/processors/station_status.py`, Raw Message Layer'daki Station Status mesajlarını sözleşmenin 4. bölümündeki şemaya dönüştürür (sözleşme 14. bölüm).
- Mimari Station Information katmanıyla aynıdır: foreachBatch, `availableNow`, aynı dedup ve dosya kuralları.
- Mesaj doğrulama, dedup ve dosya bileşenleri `station_information.py`'den değiştirilmeden kullanılır.

**Çalıştırma sırası:** Önce Raw Message Layer (yukarıda, 1. adım), sonra Station Status. Station Information'dan bağımsızdır.

```powershell
# Station Status dönüşümü: yeni ham dosyaları işler ve durur (trigger availableNow)
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  /opt/gbfs/src/processors/station_status.py

# Doğrula (salt okunur): satırları ham JSON'dan bağımsız olarak hesaplanan beklenen satırlarla karşılaştırır
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  /opt/gbfs/docker/spark/verify_station_status.py

# Uçtan uca akış testi (yalnızca container'ın /tmp dizinini kullanır)
docker compose -f docker-compose.spark.yml exec spark /opt/spark/bin/spark-submit `
  /opt/gbfs/docker/spark/e2e_station_status.py
```

| | Yol |
| --- | --- |
| Girdi | `data/processed/raw_messages/station_status/` |
| Çıktı | `data/processed/station_status/collected_date=YYYY-MM-DD/batch-NNNNNN.zstd.parquet` |
| Checkpoint | `checkpoint/station_status/` |
| Geçici | `data/processed/_staging/station_status/` (yalnızca bir batch yazılırken var) |

**Kolonlar:** `system_id`, `station_id`, `collection_id`, `num_bikes_available`, `num_docks_available`, `is_installed`, `is_renting`, `is_returning`, `last_reported_raw`, `last_reported`, `last_reported_age_sec`, `last_reported_quality`, `source_last_updated`, `collected_at`, `collected_date`.

- **Boolean:**
  - JSON `true`/`false` ve JSON tamsayısı `1`/`0` kabul edilir; Citi Bike `1/0` gönderir.
  - `"true"`, `"1"`, `1.0` ve `2` reddedilir.
  - Eksik veya `null` değer reddedilir.
- **Sayaçlar:**
  - JSON tamsayısı olmalı ve negatif olmamalıdır; metin, ondalık sayı ve boolean reddedilir.
  - `num_bikes_available` zorunludur.
  - `num_docks_available` yoksa veya `null` ise NULL yazılır.
- **`last_reported`:**
  - JSON tamsayısı (POSIX sn) olmalıdır; birim dönüşümü yapılmaz.
  - TIMESTAMP aralığının dışındaki değer reddedilir (ör. milisaniye/mikrosaniye birimi).
  - Negatif, 2000 öncesi ve gelecek değerler `ANOMALOUS` olarak korunur.
- **Yaş ve kalite:**
  - `last_reported_age_sec = source_last_updated − last_reported_raw`; `collected_at` ve sistem saati kullanılmaz.
  - Kalite bayrağı (`OK` / `STALE` / `ANOMALOUS`) sözleşme 8.2'ye göre belirlenir.
  - Eşikler `config/settings.yaml` → `quality` ile aynıdır; container'da PyYAML olmadığı için kodda sabit olarak tanımlıdır ve testler eşitliği doğrular.
- **Mükerrerler ve tutarsızlık:**
  - Anahtar `(system_id, source_last_updated)`.
  - Aynı içerikte en erken `collected_at` seçilir, eşitlikte en küçük `collection_id`.
  - Farklı içerik gelirse query durur (`SnapshotConflictError`).
  - Geç gelen eski kopya için Station Information ile aynı karar geçerlidir: eşleştirmede `effective_collected_at` kullanılır (sözleşme 14.5, 15; uygulandı).
- **Geçersiz kayıtlar:** Çıktıya yazılmaz. Batch özetinde snapshot bazında ret nedenleri ve kalite dağılımı yazdırılır.
- **DuckDB ile okuma:** `read_parquet('data/processed/station_status/**/*.parquet', hive_partitioning = true)`.

**İlk çalıştırma (27.11.2026):**
- 12 ham SS mesajından 8 snapshot çıktı; 4 mesaj, aynı içerikli mükerrerdi.
- 11.082 satır yazıldı: Citi Bike 5.038, docomo 3.872, Bicing 2.172. Reddedilen istasyon 0.
- Kalite: `OK` 10.965, `STALE` 41, `ANOMALOUS` 76. `ANOMALOUS` satırların hepsi Citi Bike'ta ve `last_reported = 86400`.
- `verify_station_status.py` 27/27, `e2e_station_status.py` 24/24 geçti.

**Gün 6: ikinci çalıştırma, batch 1 (27.11.2026 ~21:46Z):**
- Replay edilen 6 SS mesajı işlendi ve 6 yeni snapshot oluştu (mükerrer 0, reddedilen 0, 9.994 satır, `batch-000001.zstd.parquet`).
- Batch 1 kalitesi: `OK` 9.884, `STALE` 34, `ANOMALOUS` 76. Citi Bike'ın replay edilen 2 snapshot'ında aynı 38 istasyon `last_reported = 86400` ile `ANOMALOUS`.
- Toplam: 18 ham mesaj, **14 snapshot, 21.076 satır** (Citi Bike 10.076, docomo 7.742, Bicing 3.258).
- Toplam kalite: `OK` **20.849**, `STALE` **75**, `ANOMALOUS` **152**.
- `verify_station_status.py` 27/27. Batch 0 kaydı yukarıda olduğu gibi duruyor (sözleşme 14.9).

## DuckDB zamansal katmanı

`src/analytics/temporal_views.py`, sözleşmenin 2. bölümündeki SI–SS eşleştirme kuralını DuckDB görünümleri (VIEW) olarak uygular (sözleşme 15. bölüm).
- **Görünümler bellektedir ve bağlantı başına tanımlanır.** Tablo, kalıcı `.duckdb` dosyası veya yeni Parquet dosyası oluşturulmaz.
- **Parquet katmanları yalnızca okunur.** Spark, Kafka ve checkpoint'lere dokunulmaz; Docker gerekmez.
- **Çalıştırma sırası:** Raw Message Layer ve iki işlenmiş katman çalıştırıldıktan sonra kullanılır. Görünümler her sorguda Parquet dosyalarının o anki hâlini okur.

**Kullanım** (Windows, proje kökünde, `.venv` etkin):

```powershell
.\.venv\Scripts\Activate.ps1
python -m src.analytics.temporal_views          # görünümleri bellekte kurar, her görünümün satır sayısını yazdırır
python -m src.analytics.verify_temporal_views   # salt okunur bağımsız doğrulama (çıkış kodu 0 = hepsi geçti)
python -m src.analytics.verify_temporal_views --stage asof   # tek aşama: station_information | station_status | asof | all
```

Python'dan:

```python
import duckdb
from src.analytics.temporal_views import create_temporal_views

con = duckdb.connect()            # bellekte
create_temporal_views(con)        # data/processed (config/settings.yaml → paths.processed)
con.sql("SELECT system_id, si_matched, count(*) FROM station_status_si_asof GROUP BY ALL")
```

| Görünüm | İçerik |
| --- | --- |
| `raw_messages_station_information`, `raw_messages_station_status` | Raw Message Layer (`read_parquet`, sözleşme 12.9) |
| `station_information`, `station_status` | İşlenmiş katmanlar (sözleşme 13.8, 14.8) |
| `station_information_effective` | SI kolonları + `effective_collected_at` |
| `station_status_effective` | SS kolonları + `effective_collected_at` |
| `station_status_si_asof` | SS kolonları + `effective_collected_at` + `si_collection_id`, `si_source_last_updated`, `si_effective_collected_at`, `name`, `lat`, `lon`, `capacity`, `si_matched`, `capacity_exceeded` |

**`effective_collected_at`** (sözleşme 15.3): Her snapshot `(system_id, source_last_updated)` için ilk gözlem zamanı. Hesaplama şöyle yapılır:
- İşlenmiş satırın `collection_id`'si ile Raw Message Layer'dan seçilen snapshot'ın içeriği (`value_sha256`) bulunur.
- Aynı anahtarlı, `sha256_valid = true` olan ve içeriği bununla aynı olan bütün ham kopyaların `MIN(collected_at)` değeri alınır.
- SHA-256'sı geçersiz veya içeriği farklı kopyalar sayılmaz.
- Fiziksel `collected_at` kolonu değişmez.
- SI ve SS aynı SQL şablonunu kullanır.

**ASOF LEFT JOIN** (sözleşme 15.4):

```sql
FROM station_status_effective AS ss
ASOF LEFT JOIN station_information_effective AS si
  ON  ss.system_id  = si.system_id
  AND ss.station_id = si.station_id
  AND ss.effective_collected_at >= si.effective_collected_at
```

- **Eşleşme:** İstasyon bazında. Her SS satırı, aynı istasyonun SS zamanına kadarki (eşit dahil) en güncel SI satırıyla eşleşir. Gelecekteki SI hiçbir zaman eşleşmez.
- **Karşılaştırılan zaman:** Toplama zamanıdır (`effective_collected_at`). `source_last_updated` ve `last_reported` kullanılmaz.
- **Eski snapshot ile eşleşme:** En güncel SI'de olmayan bir istasyon, eski SI kaydıyla eşleşir. Kullanılan görüntü `si_source_last_updated` / `si_collection_id` ile görülür.
- **SS satırları:** Hiçbiri silinmez, çoğaltılmaz veya değiştirilmez.
- **`si_matched`:** Uygun SI bulunduysa `true`, bulunamadıysa `false`. `false` olduğunda SI kolonları ve `capacity_exceeded` NULL olur.
- **`capacity_exceeded`:** `num_bikes_available + num_docks_available > capacity` (sözleşme 6.2 kural 9). Eşleşme yoksa, `capacity` NULL'sa veya `num_docks_available` NULL'sa değeri NULL'dur (değerlendirilemez). `capacity = 0` normal şekilde değerlendirilir. Satırlar reddedilmez, değerler düzeltilmez.

**Doğrulama (28.11.2026):**
- `verify_temporal_views.py` 29/29 (SI 9, SS 9, ASOF 11).
- `*_effective` satırları işlenmiş katmanlarla aynı: 18.557 / 21.076. `station_status_si_asof` 21.076 satır.
- **Eşleşen 21.076, eşleşmeyen 0**; gelecekteki SI ile eşleşme 0.
- `capacity_exceeded`: `true` 2 (Citi Bike), `false` 21.074, NULL 0.
- Bu veride `effective_collected_at` her satırda fiziksel `collected_at`'e eşit, çünkü mükerrer kopyaların hepsi seçilen çekimden sonra gelmiş. Geç gelen erken kopya davranışı `tests/test_temporal_views.py` ile doğrulanır.

## Testler

Birim testleri Windows'ta, `.venv` etkin bir PowerShell'de çalıştırılır (proje kökünde):

```powershell
.\.venv\Scripts\Activate.ps1
python -m pytest -q                                            # bütün birim testleri
python -m pytest tests/test_station_status.py -q               # tek dosya
python -m pytest tests/test_temporal_views.py -q               # DuckDB zamansal katmanı (birkaç saniye)
$env:GBFS_RUN_INTEGRATION = "1"; python -m pytest -m integration -v   # gerçek GBFS API'lerine bağlanır
```

- **Spark birim testleri:** Yerel bir SparkSession kullanır. Spark ile dosya yazmaz, bu yüzden `winutils.exe` gerekmez. Kafka'ya bağlanmaz.
- **DuckDB testleri** (`tests/test_temporal_views.py`, 24 test): Sentetik Parquet dosyalarını yalnızca pytest'in `tmp_path` dizinine DuckDB `COPY` ile yazar. Spark ve Docker gerektirmez. Kapsadığı durumlar:
  - geç gelen erken kopya (SI ve SS);
  - SHA-256'sı geçersiz veya içeriği farklı kopyaların dışlanması;
  - replay mükerrerleri;
  - eşit zamanda eşleşme ve gelecekteki SI ile eşleşmeme;
  - sistemler arası ayrım;
  - eski SI snapshot'ıyla eşleşme;
  - kapasite durumları;
  - doğrulama betiği;
  - Parquet dosyalarının değişmediği.
- **Venv:** `.venv` etkin değilse Spark'ın Python worker'ı sistemdeki başka bir Python'u seçebilir.
- **Entegrasyon testi:** Varsayılan olarak atlanır; gerçek GBFS API'lerine bağlanır.
- **Gün 7 (28.11.2026):** 323 test geçti, 1 test (entegrasyon) atlandı. Tam çalıştırma yaklaşık 11 dakika sürer. Gün 5 sonunda 299 test geçmişti; fark `tests/test_temporal_views.py`'deki 24 testtir.
- **Gerçek veri doğrulaması (Windows, Docker gerekmez):** `python -m src.analytics.verify_temporal_views` (salt okunur, bellekteki DuckDB).
- **Container testleri:** Dosya yazan akış testleri ve gerçek veri doğrulamaları Spark container'ında çalışır:
  - `verify_raw_messages.py`
  - `verify_station_information.py`, `e2e_station_information.py`
  - `verify_station_status.py`, `e2e_station_status.py`

  Komutları ilgili bölümlerdedir. `verify_*` betikleri salt okunurdur. `e2e_*` betikleri yalnızca container'ın `/tmp` dizinine yazar.

## Bilinen sınırlamalar ve sonraki aşamalar

Aşağıdakiler **henüz uygulanmadı** veya bilinen sınırlamadır:

| Konu | Durum / sözleşme |
| --- | --- |
| `is_installed` / `is_renting` / `is_returning` çapraz analizi | Veri kalitesi aşaması (sözleşme 14.10/5) |
| Kalıcı veri kalite tablosu ve kalıcı ret kayıtları | Şu an yalnızca batch özeti (standart çıktı) ve ham katmandan yeniden hesaplama (sözleşme 8.4, 13.7, 13.10/2). `si_matched = false` ve `capacity_exceeded = true` satırları `station_status_si_asof` görünümünde var, ama bunları sayan bir rapor yok (sözleşme 8.4, 15.10/3). |
| Boş katmanda DuckDB görünümleri | Bir feed'in Parquet dizininde hiç dosya yoksa `create_temporal_views` hata verir (`IO Error: No files found`); temiz kurulumda ilk işlemeden önce kullanılamaz (sözleşme 15.10/1) |
| Kalıcı DuckDB veritabanı | Yok; görünümler her bağlantıda yeniden kurulur, `data/warehouse/` boş (sözleşme 15.10/2) |
| Geç gelen erken kopyanın gerçek veride gözlenmesi | 28.11.2026 verisinde yok; `effective_collected_at` davranışı yalnızca sentetik testlerle doğrulandı (sözleşme 15.9, 15.10/4) |
| Farklı içerikli snapshot için karantina | Şu an query durur (sözleşme 13.5, 13.10/1) |
| Çakışma sonrası bildirim ve runbook | Yok (sözleşme 13.10/6) |
| Kafka saklama süresi (7 gün) dolmuş mesajların kurtarılması | Strateji yok; Raw Message Layer `failOnDataLoss=true` ile durur (sözleşme 11.5, 12.7, 13.10/7) |
| Scheduler ve Streamlit dashboard | Yok; bütün işler elle, tek seferlik çalıştırılır |

## Windows ve Docker ortamlarının ayrımı

Proje iki ayrı çalışma ortamı kullanır:

| | Windows geliştirme ortamı | Docker Linux container ortamı |
| --- | --- | --- |
| Neler çalışır | Python 3.13 (`.venv`), VS Code, PySpark paketi, Java 21, DuckDB zamansal görünümleri (`src/analytics/`) | Kafka (`gbfs-kafka-1`), Spark (`gbfs-spark-spark-1`) |
| İşletim sistemi | Windows 11 | Linux (Docker Desktop'ın WSL2 sanal makinesi) |
| Kafka adresi | `localhost:9092` | `kafka:29092` |
| Dosya yolları | `C:\Users\...\GBFS\...` | Container içi yollar, ör. `/opt/kafka`, `/var/lib/kafka/data` |

Bu iki ortam aynı `localhost` adresini paylaşmaz.
- **Kafka container'ı:** Proje dosyalarını görmez. Kafka verisi Windows dosya sisteminde değil, `gbfs_kafka-data` Docker volume'ündedir.
- **Spark container'ı:** Proje kökü bind mount ile salt okunur olarak `/opt/gbfs` altına bağlanır. `data/processed` ve `checkpoint/` yazılabilir olarak bağlanır (bkz. "Spark (Docker)" → Dizinler).

## Windows ve Spark ile bilinen riskler

Spark işleri Docker'da çalışır. Aşağıdaki riskler yalnızca Windows'ta yerel Spark kullanan birim testlerini ilgilendirir. Birim testleri dosya yazmadığı için `HADOOP_HOME` ve `winutils.exe` gerekmez. Testleri `.venv` etkin bir PowerShell'de çalıştırın (bkz. "Testler").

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

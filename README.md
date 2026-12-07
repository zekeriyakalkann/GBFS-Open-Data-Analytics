# GBFS ile Dünya Bisiklet Paylaşım Sistemlerinin Canlı Akışı

Büyük Veri ve Açık Veri Analitiği dersi projesi. Üç şehrin bisiklet paylaşım sistemlerinden GBFS 2.3 verisi toplanır, akış hattıyla işlenir, analiz edilir ve görselleştirilir.

**Kapsam:** New York (Citi Bike), Tokyo (docomo bike share) ve Barselona (Bicing) sistemlerinin `station_information` ve `station_status` beslemeleri. Ham yanıtlar değiştirilmeden saklanır; işlenmiş katmanlar ortak bir şemaya dönüştürülür. Sistemler yalnızca karşılaştırılabilir ölçülerle yan yana gösterilir ("Analitik kullanım notları" bölümü). Tahmin modeli ve bulut dağıtımı yoktur; proje tek bir bilgisayarda, Docker ile çalışır. Windows 11 üzerinde geliştirildi ve doğrulandı; "Kurulum" bölümünde macOS / Linux için Python ortamı adımları da vardır.

**Teknik referans:** [GBFS_Nihai_Veri_Sozlesmesi.md](GBFS_Nihai_Veri_Sozlesmesi.md) (v1.7). Şema, dönüşüm, zaman damgası, kalite, lisans, Kafka mesaj, sürekli çalışma, Raw Message Layer, Station Information ve Station Status işlenmiş katmanı ile DuckDB zamansal katmanı kuralları bu belgede tanımlıdır. Kod ve yapılandırma bu belgeye uymalıdır. Önceki sürümler değiştirilmeden [v1.6](GBFS_Nihai_Veri_Sozlesmesi_v1.6.md), [v1.5](GBFS_Nihai_Veri_Sozlesmesi_v1.5.md), [v1.4](GBFS_Nihai_Veri_Sozlesmesi_v1.4.md), [v1.3](GBFS_Nihai_Veri_Sozlesmesi_v1.3.md), [v1.2](GBFS_Nihai_Veri_Sozlesmesi_v1.2.md), [v1.1](GBFS_Nihai_Veri_Sozlesmesi_v1.1.md) ve [v1.0](GBFS_Nihai_Veri_Sozlesmesi_v1.0.md) dosyalarında saklanır; değişiklikler sözleşmenin 16. bölümündedir.

**Durum:** Teknik geliştirme tamamlandı. Şunlar çalışıyor:
- Collector (tek seferlik), Kafka producer, teslimat takibi ve replay.
- Sürekli çalışma: Collector Service (otomatik replay dahil) ve Spark Runner.
- Spark 4.2.0 ortamında Raw Message Layer (Kafka → Parquet), Station Information ve Station Status işlenmiş katmanları (Raw Message Layer → Parquet).
- DuckDB zamansal katmanı (`effective_collected_at` ve SI–SS ASOF LEFT JOIN görünümleri).
- Streamlit dashboard'u.

**72 saatlik toplama testi (02–05.12.2026):** 12.975 çekimin 12.962'si başarılı, 13'ü başarısız oldu. Başarılı çekimlerin hepsi Kafka'ya teslim edildi; başarısız çekimler Kafka'ya gönderilmedi.

**Uçtan uca pilot (06.12.2026; GBFS → Collector → Kafka → Spark → Parquet → DuckDB → Streamlit):** Sonuç **PASS WITH WARNINGS**. Bu pilotta kritik veri bütünlüğü sorunu bulunmadı; veri kaybı, mükerrer satır veya içerik çakışması yok. Bu sonuç yalnızca pilota aittir, 72 saatlik testi kapsamaz. Uyarılar çalışma ortamıyla ilgilidir (bkz. "Testler" → `PYSPARK_PYTHON` ve "Streamlit dashboard" → `--server.address`). Ayrıntılar: "Doğrulama sonuçları".

**Nerede ne var:**

| Konu | Bölüm |
| --- | --- |
| Mimari ve veri akışı | [Sistem mimarisi ve veri akışı](#sistem-mimarisi-ve-veri-akışı) |
| Kurulum ve başlatma | [Kurulum](#kurulum), [Uçtan uca çalıştırma](#uçtan-uca-çalıştırma) |
| Toplama ve Kafka | [Kafka (Docker)](#kafka-docker), [Collector ve Kafka akışı](#collector-ve-kafka-akışı) |
| İşleme | [Spark (Docker)](#spark-docker), [DuckDB zamansal katmanı](#duckdb-zamansal-katmanı) |
| Dashboard | [Streamlit dashboard](#streamlit-dashboard) |
| Testler ve sonuçlar | [Testler](#testler), [Doğrulama sonuçları](#doğrulama-sonuçları) |
| Veri kalitesi ve yorum | [Kaynak veri kalitesi gözlemleri](#kaynak-veri-kalitesi-gözlemleri-gün-9-28112026), [Analitik kullanım notları](#analitik-kullanım-notları) |
| Sınırlamalar | [Bilinen sınırlamalar ve açık konular](#bilinen-sınırlamalar-ve-açık-konular) |
| Yapılandırma ve lisans | [Yapılandırma](#yapılandırma), [Lisans ve kaynak gösterme](#lisans-ve-kaynak-gösterme) |
| Şema, kurallar ve değişiklik geçmişi | [Veri sözleşmesi v1.7](GBFS_Nihai_Veri_Sozlesmesi.md) |

## Veri kaynakları

| `system_id` | Sistem | Şehir | Saat dilimi | Dil | GBFS | Lisans |
| --- | --- | --- | --- | --- | --- | --- |
| `citi_bike` | Citi Bike | New York, ABD | America/New_York | `en` | 2.3 | Citi Bike Data Sharing Policy (kısmen doğrulandı) |
| `docomo_tokyo` | docomo bike share | Tokyo, Japonya | Asia/Tokyo | `ja` | 2.3 | CC BY 4.0 |
| `bicing` | Bicing | Barselona, İspanya | Europe/Madrid | `en` | 2.3 | Doğrulanmadı |

Endpoint adresleri, lisans bağlantıları ve kaynak gösterme metinleri `config/sources.yaml` dosyasındadır. Kaynakların hiçbiri API anahtarı veya özel istek başlığı istemez.

## Sistem mimarisi ve veri akışı

```
GBFS API (3 sistem)
   │  HTTP: station_status 60 sn, station_information 24 saat
   ▼
Collector Service ──> data/raw (orijinal JSON + .meta.json)
   │  aynı gövde, değiştirilmeden
   ▼
Kafka (gbfs.station_information.raw, gbfs.station_status.raw)
   │  Spark Runner, 300 sn'de bir
   ▼
Raw Message Layer (Parquet, mesajlar olduğu gibi)
   │  doğrulama, tip dönüşümü, tekilleştirme
   ▼
Station Information ve Station Status işlenmiş katmanları (Parquet)
   │  okuma anında, bellekte
   ▼
DuckDB zamansal görünümleri (effective_collected_at, SI–SS ASOF LEFT JOIN)
   │  salt okunur
   ▼
Streamlit dashboard'u
```

| Bileşen | Nerede çalışır | Kod | Ayrıntı |
| --- | --- | --- | --- |
| Collector Service, replay | Windows, `.venv` | `src/collectors/`, `src/kafka/`, `src/scheduler/` | "Collector ve Kafka akışı" |
| Kafka | Docker (`gbfs-kafka-1`) | `docker-compose.yml` | "Kafka (Docker)" |
| Spark işleri | Docker (`gbfs-spark-spark-1`) | `src/processors/` | "Spark (Docker)" |
| Spark Runner (işleri başlatır) | Windows, `.venv` | `src/scheduler/spark_runner.py` | "Spark Runner" |
| DuckDB görünümleri | Windows, `.venv` | `src/analytics/` | "DuckDB zamansal katmanı" |
| Dashboard | Windows, `.venv` | `src/dashboard/` | "Streamlit dashboard" |

- **Önce disk, sonra Kafka:** Kafka kapalıyken de ham veri kaydedilir; teslim edilemeyen kayıtlar replay ile gönderilir.
- **En az bir kez teslimat:** Mükerrer mesajlar Raw Message Layer'da korunur, işlenmiş katmanlarda ayıklanır.
- **Anlık değildir:** Toplamadan işlenmiş katmana gecikme Gün 12 ölçümünde medyan 294 sn'dir (173–436 sn). Dashboard sorgu sonuçlarını ayrıca 300 sn önbellekte tutar.

Kuralların tamamı veri sözleşmesinin 2. ve 11–15. bölümlerindedir.

## Teknolojiler

Python, Apache Kafka, Apache Spark, Parquet, DuckDB, Streamlit, Docker

Şu an kullanılanlar: Python (collector, producer, replay, Collector Service, Spark Runner, testler), Kafka 4.4.0, Spark 4.2.0 (Docker), Parquet (ZSTD) ve Docker. DuckDB 2.0.1, Parquet katmanları üzerinde bellekte tanımlanan zamansal görünümler (`effective_collected_at`, SI–SS ASOF LEFT JOIN) için kullanılıyor; kalıcı `.duckdb` dosyası yok. Streamlit 1.67.0 dashboard'u (`src/dashboard/`) bu görünümleri salt okunur kullanır.

## Klasör yapısı

```
GBFS/
├── config/
│   ├── sources.yaml        # Üç kaynağın endpoint, saat dilimi, dil ve lisans bilgileri
│   └── settings.yaml       # Çekim aralıkları, HTTP zaman aşımları, kalite eşikleri, istisnalar, veri yolları
├── src/
│   ├── collectors/         # GBFS HTTP toplayıcıları
│   ├── kafka/              # Kafka producer, teslimat durumu ve replay
│   ├── scheduler/          # Sürekli çalışma: Collector Service, otomatik replay, Spark Runner
│   ├── processors/         # Spark işleme (raw_messages.py: Raw Message Layer; station_information.py, station_status.py: işlenmiş katmanlar)
│   ├── storage/            # Ayrılmış, kullanılmıyor (yalnızca boş __init__.py)
│   ├── analytics/          # DuckDB zamansal katmanı (temporal_views.py: görünümler; verify_temporal_views.py: doğrulama)
│   └── dashboard/          # Streamlit dashboard'u (app.py: sayfa düzeni; charts.py: renkler ve grafikler; queries.py: sorgular ve metrikler)
├── data/
│   ├── raw/                # API'den alınan orijinal JSON yanıtları (depoya eklenmez)
│   ├── processed/          # Parquet: raw_messages/ (Kafka mesajları), station_information/, station_status/ (işlenmiş)
│   └── warehouse/          # DuckDB veritabanı için ayrıldı (boş; görünümler bellekte kurulur, .duckdb dosyası yok)
├── logs/                   # Uygulama logları, servis kilitleri ve durum dosyaları (status/)
├── tests/                  # pytest testleri
├── docker/
│   └── spark/              # spark-defaults.conf, Kafka smoke test'i, Raw Message Layer, SI ve SS doğrulama/test betikleri
├── checkpoint/             # Spark streaming checkpoint'leri (depoya eklenmez; temiz kurulumda elle oluşturulur)
├── .streamlit/             # Dashboard teması (config.toml)
├── .venv/                  # Python sanal ortamı (depoya eklenmez)
├── docker-compose.yml      # Kafka servisi (KRaft, tek broker)
├── docker-compose.spark.yml # Spark 4.2.0 servisi (Kafka'dan ayrı compose projesi)
├── .env.example            # Ortam değişkeni şablonu
├── .gitignore
├── requirements.txt
├── README.md
├── GBFS_Nihai_Veri_Sozlesmesi.md       # Veri sözleşmesi v1.7
├── GBFS_Nihai_Veri_Sozlesmesi_v1.6.md  # v1.6 arşivi (değiştirilmez)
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

**Spark için bir kez** (Windows PowerShell; proje kökünde, Docker Desktop açıkken). Bu adımlar PowerShell için yazılmıştır; dizini oluşturan `New-Item` komutu PowerShell'e özgüdür:

```powershell
docker pull spark:4.2.0-java21-python3
New-Item -ItemType Directory -Force checkpoint
```

- Spark compose dosyası imajı kendisi indirmez (`pull_policy: never`); imaj yerelde yoksa container başlamaz.
- `checkpoint/` depoda yoktur ve compose onu oluşturmaz (`create_host_path: false`); dizin yoksa container başlamaz.
- Kafka imajı `docker compose up -d` ile kendiliğinden indirilir.

## Uçtan uca çalıştırma

Bütün hattı başlatmak için sıra aşağıdadır. Her adımın ayrıntısı kendi bölümündedir.

**1. Servisler** (proje kökünde):

```powershell
docker compose up -d                                # Kafka; "healthy" olmasını bekleyin (docker compose ps)
docker compose -f docker-compose.spark.yml up -d    # Spark
```

**2. Üç ayrı PowerShell penceresinde**, her birinde `.venv` etkin (`.\.venv\Scripts\Activate.ps1`):

```powershell
python -m src.scheduler.collector_service                                  # toplama
python -m src.scheduler.spark_runner                                       # işleme, 300 sn'de bir
python -m streamlit run src/dashboard/app.py --server.address 127.0.0.1    # http://localhost:8501
```

- Temiz kurulumda dashboard'u ilk Spark döngüsü bittikten sonra açın; işlenmiş veri yokken gösterecek bir şey yoktur.
- Daha önce toplanmış veriyi görmek için yalnızca dashboard yeterlidir; Kafka ve Spark gerekmez.
- Açık sayfa kendiliğinden yenilenmez. Yeni veri için kenar çubuğundaki **Önbelleği temizle ve yenile** düğmesi kullanılır.

**Durdurma:** Önce Collector Service'i `Ctrl+C` ile durdurun. Kalan mesajların işlenmesi için Spark Runner'ın bir döngü daha tamamlamasını bekleyip onu ve dashboard'u da `Ctrl+C` ile durdurun. Sonra container'ları durdurun; veri ve checkpoint'ler korunur:

```powershell
docker compose -f docker-compose.spark.yml stop
docker compose stop
```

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

Çıkış kodları: `0` bütün çekimler ve gönderimler başarılı · `1` en az biri başarısız · `2` yapılandırma hatası. Bu komut tek seferliktir; sürekli toplama için aşağıdaki "Collector Service" kullanılır.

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

> **Teslim garantisi en az bir kezdir (at-least-once).** Onayı alınamamış bir mesaj replay ile ikinci kez yazılabilir. Tüketiciler mükerrerleri `collection_id` header'ıyla ayıklamalı ve zaman sıralamasını offset'e göre değil `collected_at`'e göre yapmalıdır. Raw Message Layer bu mükerrerleri korur; ayıklama işlenmiş katmanlarda yapılır (aşağıdaki "Raw Message Layer" bölümü, sözleşme 12.8).

### Collector Service (sürekli toplama)

`src/scheduler/collector_service.py`, tek seferlik collector'ın çekim adımlarını sürekli çalıştırır (sözleşme 11.6). Veri modeli aynıdır: aynı `data/raw` dosyaları, aynı `.meta.json` ve `kafka_delivery` bölümü, aynı Kafka mesajları.

```powershell
python -m src.scheduler.collector_service                    # Ctrl+C ile durur
python -m src.scheduler.collector_service --run-for-sec 600  # 10 dakika sonra kendiliğinden durur
python -m src.scheduler.collector_service --no-kafka         # yalnızca diske yaz; kayıtlar "pending" kalır
```

- **Çekim zamanları:**
  - Her (kaynak, besleme) çifti için bir worker vardır.
  - `station_status` 60 sn'lik sabit oranlı slotlarla çekilir; kaçırılan slotlar atlanır.
  - `station_information`, son başarılı çekimden 24 saat sonra çekilir; başarısız çekim 900 sn sonra yeniden denenir.
- **Korumalar:**
  - Boş disk 20 GiB'in altındaysa yeni çekim başlamaz.
  - Kafka kapalıyken çekimler diske yazılmaya devam eder ve kayıtlar `failed` olur; yeniden bağlanma en fazla 60 sn'de bir denenir.
- **Otomatik replay:**
  - Yukarıdaki replay mekanizmasını değiştirmeden kullanır.
  - Açılışta bir kez, sonra yalnızca gerektiğinde (en fazla 900 sn'de bir) ve Kafka yeniden erişilebilir olduğunda çalışır.
  - Son 300 sn içindeki `pending` kayıtları ve collector'ın o anda işlediği kayıtları atlar.
  - Bir kaydı bir çalışma boyunca en fazla 5 kez dener. Kalan kayıtlar elle replay'e kalır.
- **Tek örnek:** Kilit `logs/collector_service.lock`; ikinci örnek çıkış kodu `3` ile çıkar. Servis çalışırken tek seferlik collector ve replay komutlarını aynı anda kullanmayın.
- **Log ve durum:**
  - Log: `logs/collector_service-YYYYMMDD.log` (UTC günü, 14 gün saklanır).
  - Durum: `logs/status/collector.json`; yalnızca operasyonel bilgi taşır, veri değildir.
- **Çıkış kodları:** `0` düzgün durdu · `2` yapılandırma hatası · `3` başka bir örnek çalışıyor.
- **Ayarlar:** `config/settings.yaml` → `scheduler` (aşağıdaki "Yapılandırma" bölümü).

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

- **Replay:**
  - Elle çalıştırılan replay komutu yalnızca açıkça onaylandığında kullanılır.
  - Collector Service, teslim edilemeyen kayıtları otomatik replay ile gönderir (yukarıdaki "Collector Service" bölümü).
  - 26.11.2026 backfill'inden kalan 11 `pending` kayıt, 27.11.2026 21:32Z'de onaylı replay ile gönderildi (11/11 `delivered`; sözleşme 11.4).
- **Neden bu sıra:** Replay, Raw Message Layer'dan önce çalışırsa, sonradan gelen ve daha erken toplanmış kopyalar işlenmiş katmanlara geç girmez (sözleşme 13.10/3, 14.5). Sürekli çalışmada bu sıra her kayıt için garanti edilemez: otomatik replay, bir Spark döngüsünden sonra daha erken toplanmış bir kopya gönderebilir. Bu etkiyi `effective_collected_at` giderir (sözleşme 2. bölüm, 15.3).
- **Sürekli çalışma:** Spark Runner, Spark adımlarını bu sırayla her 300 sn'de bir çalıştırır (aşağıdaki "Spark Runner" bölümü).
- **İşlenmiş katmanlar:** Station Information ve Station Status birbirinden bağımsızdır; ikisi de yalnızca Raw Message Layer'ı okur.
- **DuckDB zamansal görünümleri:** Ayrı bir işleme adımı değildir; Parquet katmanları üzerinde okuma anında, bağlantı başına tanımlanır (aşağıdaki "DuckDB zamansal katmanı" bölümü).
- **Komutlar:** Her adımın komutu aşağıdaki bölümlerdedir.

### Spark Runner (sürekli işleme)

`src/scheduler/spark_runner.py`, aşağıda elle çalıştırılan dört Spark işini aynen ve sırayla çalıştırır (sözleşme 11.6):
1. `raw_messages.py --feeds station_information`
2. `raw_messages.py --feeds station_status`
3. `station_information.py`
4. `station_status.py`

Yeni bir işleme hattı yoktur. Runner Windows'ta, `.venv` içinde çalışır. İşleri mevcut Spark container'ında `docker compose -f docker-compose.spark.yml exec -T spark …` ile başlatır.

```powershell
python -m src.scheduler.spark_runner                      # Ctrl+C ile durur (çalışan aşamanın bitmesi beklenir)
python -m src.scheduler.spark_runner --max-cycles 3       # 3 döngüden sonra durur
python -m src.scheduler.spark_runner --reset-breaker all  # açık devre kesicileri elle sıfırlar
```

- **Döngüler:** 300 sn aralıklı, sabit oranlıdır; kaçırılan döngüler atlanır. Döngü süresi aralığın yarısını aşarsa WARNING yazılır; aralık değiştirilmez.
- **Hata ve zaman aşımı:**
  - Bir aşama başarısız olursa veya 900 sn'yi aşarsa o döngüde sonraki aşamalar çalışmaz.
  - Sonraki döngü checkpoint'lerden devam eder.
  - Runner checkpoint, çıktı ve staging dosyalarına dokunmaz.
- **Devre kesici:** İşlenmiş katman aşamalarından biri üç ardışık döngüde başarısız olursa o aşama `--reset-breaker` ile sıfırlanana kadar çalışmaz.
- **Ön koşullar:**
  - Kafka healthy değilse döngü atlanır.
  - Spark container'ı çalışmıyorsa runner mevcut container'ı başlatır ve kapanışta yalnızca kendi başlattığı container'ı durdurur. Durdurulan container'ın çıkış kodu 137'dir; bu beklenen bir durumdur.
- **Tek örnek:** Windows'ta `logs/spark_runner.lock`, container içinde `flock`. Kilit doluysa döngü "meşgul" sayılır.
- **Log ve durum:**
  - Log: `logs/spark_runner-YYYYMMDD.log`.
  - Spark'ın ham çıktısı: `logs/spark_output-YYYYMMDD.log`. İkisi de UTC günü ile adlandırılır ve 14 gün saklanır.
  - Durum ve devre kesiciler: `logs/status/spark.json`.
- **Çıkış kodları:** `0` düzgün durdu · `2` yapılandırma hatası · `3` başka bir runner çalışıyor.
- **Gün 12 kontrollü pilotu (06.12.2026; Collector Service 30 dk, Spark Runner 40 dk, `56344a0` sonrası kod):**
  - 8/8 döngü başarılı. 300 sn aralık aşılmadı, bu testte slot atlanmadı, sonda işlenmemiş mesaj kalmadı.
  - Veri içeren döngüler 227–251 sn sürdü (tipik ~228 sn; ilk döngü 266 sn). `processed_ss` aşaması ~118–142 sn.
  - Toplamadan işlenmiş katmana gecikme: en az 173 sn, en fazla 436 sn, medyan 294 sn.
  - Veri kaybı, mükerrer satır veya checkpoint tutarsızlığı yok.
- **`56344a0` etkisi:** Station Status aşamasında daha önce yazılmış snapshot'ların araması yalnızca batch'teki anahtarlarla sınırlandı. 72 saatlik çalışmanın sonunda eski kodla `processed_ss` ~240 sn, döngü ~350–360 sn sürüyor ve 300 sn aralığı aşıyordu; Gün 12'de `processed_ss` ~118–142 sn.
- **Birleşik pilot (28.11.2026, ~73 dk, Collector Service ile birlikte; tarihsel):** 15/15 döngü başarılı; döngü süresinin medyanı 146,8 sn. O günkü veri hacmi küçüktü; bu değer güncel performansı göstermez.

### Raw Message Layer (Kafka → Parquet)

`src/processors/raw_messages.py`, iki raw topic'i iki bağımsız streaming query ile okur ve mesajları **değiştirmeden** Parquet'e yazar (sözleşme 12. bölüm). Yazılan her satır şunları taşır:
- Kafka bilgileri: `topic`, `partition`, `offset`, `kafka_timestamp`, `key`;
- `value` (BINARY, bayt bayt) ve `headers`;
- header'lardan çıkarılan 13 metadata kolonu;
- `value_sha256`, `sha256_valid` ve `collected_date`.

Hiçbir mesaj silinmez veya ayıklanmaz; mükerrerler korunur.

**Mükerrerler ve tekil anahtar** (en az bir kez teslimat; sözleşme 12.8):
- Bu katmanda tekil anahtar `(topic, partition, offset)` üçlüsüdür.
- Aynı `collection_id` ve aynı SHA-256 farklı offset'lerde bulunabilir. Bu hata değildir. Örnek: Gün 8 kurtarma testinden kalan `c7e74383…` kopyası, `gbfs.station_status.raw` offset 84 ve 85.
- Aynı `collection_id` için farklı SHA-256 çelişkidir.
- Tekilleştirme işlenmiş katmanların sorumluluğundadır (Station Information ve Station Status bölümleri).
- `verify_raw_messages.py` bu kurallara göre kontrol eder; aynı içerikli tekrarları hata saymadan listeler (Gün 9, 28.11.2026: 27/27).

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
- **`capacity_exceeded`:** `num_bikes_available + num_docks_available > capacity` (sözleşme 6.2 kural 9). Eşleşme yoksa, `capacity` NULL'sa veya `num_docks_available` NULL'sa değeri NULL'dur (değerlendirilemez). `capacity = 0` normal şekilde değerlendirilir. Satırlar reddedilmez, değerler düzeltilmez. Hesaplama üç kaynakta aynıdır, ama **docomo'da `true` fiziksel kapasite ihlali olarak yorumlanamaz** (aşağıdaki "Kaynak veri kalitesi gözlemleri" bölümü; sözleşme 10.2, 15.7).

**Doğrulama (28.11.2026):**
- `verify_temporal_views.py` 29/29 (SI 9, SS 9, ASOF 11).
- `*_effective` satırları işlenmiş katmanlarla aynı: 18.557 / 21.076. `station_status_si_asof` 21.076 satır.
- **Eşleşen 21.076, eşleşmeyen 0**; gelecekteki SI ile eşleşme 0.
- `capacity_exceeded`: `true` 2 (Citi Bike), `false` 21.074, NULL 0.
- Bu veride `effective_collected_at` her satırda fiziksel `collected_at`'e eşit, çünkü mükerrer kopyaların hepsi seçilen çekimden sonra gelmiş. Geç gelen erken kopya davranışı `tests/test_temporal_views.py` ile doğrulanır.

## Kaynak veri kalitesi gözlemleri (Gün 9, 28.11.2026)

Gün 9'da üç bulgu salt okunur olarak incelendi; ham JSON dosyaları işlenmiş katmanlarla karşılaştırıldı. **Üç bulguda da boru hattı hatası yok:** ham ve işlenmiş değerler aynı. Kod, kalite eşikleri ve hesaplama kuralları değiştirilmedi; satırlar silinmedi veya düzeltilmedi.

Ayrıntılar, ölçümler ve doğrulanmayan yorumlar sözleşmenin 10.2 bölümündedir.

| Kaynak | Gözlem (ölçüm) | Doğrulanmayan | Sonuç |
| --- | --- | --- | --- |
| docomo | `capacity`, aynı andaki `bikes + docks` toplamına 5 SI snapshot'ının hepsinde eşit (9.675 / 9.675 satır). Değer sık değişiyor. `capacity_exceeded` 28.269 satır; oran SI yaşlandıkça %0'dan yaklaşık %21,6'ya çıkıyor. | Sağlayıcının (docomo / ODPT) alan tanımı okunmadı. Alanın GBFS 2.3'teki fiziksel kapasite anlamıyla uyuşmadığı bir çıkarımdır. | Hesaplama değişmez; değerler NULL yapılmaz, silinmez. `capacity_exceeded` **fiziksel kapasite ihlali olarak yorumlanamaz.** Dashboard bu ölçüyü kaynak semantiği uyarısıyla gösterir; sağlayıcının alan tanımının doğrulanması açıktır (sözleşme 15.10/7). |
| Citi Bike | 40 istasyonda `last_reported_raw = 86400` (1970-01-02T00:00:00Z); 4.272 satır `ANOMALOUS`. Bu satırların hepsinde `is_installed`, `is_renting` ve `is_returning` false; bisiklet ve boş yuva 0. Kalite sınıflandırması bağımsız hesapla aynı. | Kaynağın bu değeri neden kullandığı belgelenmedi. Kurulu olmayan istasyonlar için bir yer tutucu olduğu bir çıkarımdır. | `ANOMALOUS` sınıflandırması değişmez; `last_reported` NULL yapılmaz. Raporlama aşamasında ayrı bir alt grup olarak gösterilebilir; karar sözleşme 14.10/6'da bekliyor. |
| Citi Bike | `capacity_exceeded` 343 satır. Aşım 1–3; 152 istasyonda ve aralıklı. En çok W 54 St & 6 Ave'de (107 snapshot'ın 71'inde). `capacity` neredeyse sabit; GBFS fiziksel kapasite tanımıyla uyumlu. | Küçük aşımların nedeni (yayımlanan kapasitenin düşük olması veya e-bisiklet sayımı) belirlenemedi. | Kontrol korunur ve fiziksel kapasite tutarlılığı olarak yorumlanır. |

Bicing ayrıca incelenmedi.

## Analitik kullanım notları

Gün 9.5'teki hazırlık incelemesinin (28.11.2026, salt okunur) kalıcı sonuçları. Ayrı bir metrik görünümü veya veri katmanı yoktur.

Dashboard metrikleri tek bir görünümden hesaplanmaz (`src/dashboard/queries.py`):
- **`station_status_effective`:** Son güncelleme zamanı, snapshot metrikleri (KPI'lar, karşılaştırma tablosu, sistem zaman serileri, ısı haritası, toplama kapsamı) ve seçilen istasyonun zaman serisi. Bunlar SI alanı gerektirmez.
- **`station_status_si_asof`:** İstasyon tablosu (harita, istasyon listeleri, istasyon dağılımı) ve veri kalitesi sayımları. Bunlar SI alanlarını, `si_matched`'i veya `capacity_exceeded`'i kullanır.

Genel kurallar:

- **SI alanları gereken analizlerin kaynağı:** `station_status_si_asof`. SS alanlarını, `effective_collected_at`'i, eşleşen SI'dan gelen `name`, `lat`, `lon` ve `capacity` alanlarını, ayrıca `si_matched` ve `capacity_exceeded`'i tek görünümde verir. ASOF JOIN ve `effective_collected_at` mantığı olduğu gibi kullanılır (sözleşme 15).
- **Snapshot birimi:** `(system_id, source_last_updated)`. İşlenmiş katmanlar zaten tekilleştirilmiştir; ek tekilleştirme gerekmez.
- **Raw Message Layer metrik kaynağı değildir.** Mükerrer mesajları korur (sözleşme 12.8); yalnızca denetim ve toplama sağlığı için kullanılır.
- **Zaman ekseni:**
  - `effective_collected_at` kullanılır.
  - Kaynakların yayın aralıkları farklı (docomo yaklaşık 80 sn, Citi Bike ve Bicing 60 sn). Bu yüzden sistemler snapshot sayısıyla değil, sabit zaman aralıklarıyla karşılaştırılmalıdır.
  - Yerel saat veride yoktur; `config/sources.yaml` → `timezone` ile hesaplanır.
- **Ortak şemada olmayan alanlar** (`num_bikes_disabled`, `num_docks_disabled`, e-bisiklet sayıları) analiz edilemez (sözleşme 6.2, kural 10).

**Sistemler arası karşılaştırılabilirlik:**

| Ölçü | Durum |
| --- | --- |
| Toplama ve yayın zamanları, gecikme, SI yaşı | Karşılaştırılabilir |
| Kullanılabilir bisiklet (`num_bikes_available`) | İstasyon başına değer ve zaman içindeki eğilim karşılaştırılabilir. Mutlak toplam karşılaştırılamaz, çünkü filo büyüklükleri farklı. |
| Bisikletsiz istasyon payı (`bikes = 0`) | Çekinceyle karşılaştırılabilir. docomo'da `is_installed` / `is_renting` her zaman `true`; kapalı istasyonlar ayırt edilemez. |
| İstasyon sayısı | Ham sayı karşılaştırılabilir. Etkin istasyon sayısı kısmen: Citi Bike beslemesinde kurulu olmayan istasyonlar var (Gün 9'da 40; sayı gözlem dönemine göre değişir); docomo bayrakları doğrulanmadı. |
| Boş yuvaya dayalı ölçüler (toplam boş yuva, doluluk oranı, dolu istasyon payı) | **docomo için karşılaştırılamaz.** docomo `num_docks_available` diğer kaynaklardan farklı davranıyor; semantiği doğrulanmadı. |
| `last_reported` kalite oranları (`STALE`, `ANOMALOUS`) | **Karşılaştırılamaz.** docomo'da yaş her zaman 0 (sözleşme 7, kural 4). Citi Bike `ANOMALOUS` satırları yer tutucu değerden geliyor. |
| `capacity_exceeded` | **Karşılaştırılamaz.** docomo'da fiziksel anlamı yok (sözleşme 10.2, 15.7); Bicing incelenmedi. |

**Veri hacmi** (07.12.2026, salt okunur sayım):
- Station Status: 26.190.444 satır, 16.000 snapshot. Station Information: 53.591 satır, 34 snapshot.
- Kesintisiz dönem yaklaşık 72 saattir: 02.12.2026 18:04Z – 05.12.2026 18:04Z. Öncesinde (26, 28 ve 29.11) ve sonrasında (06.12) daha kısa, aralıklı toplamalar var.
- Bu hacim gün içi değişimi göstermeye yeter. Haftalık örüntü çıkarmaya yetmez; haftanın hiçbir günü için yeterli tekrar yoktur.

## Streamlit dashboard

`src/dashboard/` (Gün 11). Üç sistemin son durumunu, istasyonlarını, zaman serilerini ve veri kalitesini gösteren salt okunur bir arayüzdür.

**Veri kaynağı:**
- Yalnızca işlenmiş Parquet katmanları ve DuckDB zamansal görünümleri (`create_temporal_views`, yukarıdaki "DuckDB zamansal katmanı" bölümü) okunur.
- Raw Message Layer metrik kaynağı olarak kullanılmaz. `effective_collected_at` görünümlerinin girdisidir ve tarih seçicinin ilk gününü belirlemek için okunur.
- Hiçbir şey yazılmaz; kalıcı `.duckdb` dosyası oluşturulmaz.
- Ülke, şehir, saat dilimi ve lisans metinleri `config/sources.yaml`'dan okunur.

**Dosyalar:**
- `src/dashboard/app.py`: Streamlit giriş noktası ve sayfa düzeni.
- `src/dashboard/queries.py`: DuckDB bağlantısı, sorgular ve metrik hesapları (Streamlit'ten bağımsız, test edilebilir).
- `src/dashboard/charts.py`: Renkler, Altair grafikleri ve pydeck haritası (Streamlit'ten bağımsız). Sistem renkleri `system_id`'ye sabittir; filtreyle değişmez.
- `.streamlit/config.toml`: Açık tema ve yazı ayarları.

**Çalıştırma** (proje kökünde, `.venv` etkin; Collector, Kafka veya Spark gerekmez):

```powershell
.\.venv\Scripts\Activate.ps1
python -m streamlit run src/dashboard/app.py --server.address 127.0.0.1   # http://localhost:8501
```

`--server.address 127.0.0.1` ile sunucu yalnızca yerel arayüzü (localhost) dinler; dashboard'a yalnızca bu bilgisayardan `http://localhost:8501` adresiyle erişilir. Bu parametre verilmezse Streamlit bütün ağ arayüzlerini dinler ve aynı ağdaki başka cihazlar da dashboard'a erişebilir. Dashboard'u durdurmak için çalıştığı terminalde `Ctrl+C` kullanılır.

Tema, komut proje kökünde çalıştırıldığında okunur. Dashboard bu temayla işletim sistemi tercihinden bağımsız olarak açık açılır; Streamlit menüsünde tema seçeneği görünmez. Komut başka bir dizinden çalıştırılırsa Streamlit'in kendi teması kullanılır; kart ve grafik renklerinin koyu temaya uygun değerleri de tanımlıdır.

Haritanın altlığı (CARTO / OpenStreetMap) tarayıcı tarafından internetten yüklenir; diğer bölümlerin verisi yereldir.

`GBFS_DASHBOARD_PROCESSED_DIR` ortam değişkeni verilirse işlenmiş veri bu dizinden okunur (varsayılan `config/settings.yaml` → `paths.processed`). Testler bu değişkeni sentetik veriye yöneltmek için kullanır.

**Kenar çubuğu** (yukarıdan aşağıya):
- **Bölüm:** Genel bakış, Harita, İstasyonlar, Zaman serileri, Veri kalitesi. Yalnızca seçili bölümün sorguları çalışır.
- **Ülke** ve **Şehir / sistem:** Birden fazla seçilebilir. Birden fazla sistem seçildiğinde yalnızca karşılaştırılabilir ölçüler tek tabloda karşılaştırılır.
- **Tarih aralığı (UTC):** `effective_collected_at` günlerine göre. KPI'lar aralıktaki son snapshot'a aittir; aralık en güncel veriden önce bitiyorsa kartta bilgi gösterilir.
- **Zaman serisi aralığı:** 5 dakika, 15 dakika, 1 saat veya 6 saat.
- **İstasyon görünümü için sistem** ve **İstasyon (zaman serisi):** Harita, istasyon listeleri, saat × tarih ısı haritası ve istasyon serisi tek bir sistem üzerinde çalışır.
- **Önbelleği temizle ve yenile:** Sorgu sonuçlarını ve DuckDB bağlantısını yeniden oluşturur.

**Güncellik düğmesi** (başlık satırının sağında):
- Düğmede özet yazar, ör. "Veri güncel değil (3/3)". Veri 30 dakikadan eskiyse güncel sayılmaz.
- Açılan pencerede her sistem için son başarılı veri güncellemesi vardır: işlenmiş katmandaki en büyük `effective_collected_at`. UTC'de ve sistemin yerel saatinde gösterilir; kaynağın `last_updated` değeri, verinin yaşı ve uyarının tam metni de buradadır.

**Bölümler:**

| Bölüm | İçerik |
| --- | --- |
| Genel bakış | Sistem başına bir kart: verinin yaşı, sekiz KPI ve seçili aralıkta kullanılabilir bisikletin küçük trendi. Altında karşılaştırma tablosu. |
| Harita | Seçili sistemin istasyonları. Dolu daire bisikleti olan aktif istasyondur; yarıçapı bisiklet sayısının kareköküyle orantılıdır. Kırmızı halka bisikletsiz aktif istasyon, küçük gri nokta aktif olmayan istasyondur. İpucunda ad, bisiklet ve boş park yeri yazar. |
| İstasyonlar | En fazla bisiklet ve en çok boş park yeri (ilk 15), istasyon dağılımı, bisikletsiz ve boş park yeri olmayan istasyonlar. |
| Zaman serileri | Sistem başına kullanılabilir bisiklet, boş park yeri, boş ve dolu istasyon oranı; seçili sistemin saat × tarih ısı haritası; seçilen istasyonun serisi. |
| Veri kalitesi | Sistem başına `last_reported_quality` payları ve toplama kapsamı şeridi; altında sayım tablosu ve tanımlar. |

**KPI'lar** (son snapshot; aktif istasyon = `is_installed AND is_renting`):

| KPI | Tanım |
| --- | --- |
| Toplam istasyon | Snapshot'taki bütün istasyonlar |
| Aktif istasyon | `is_installed AND is_renting` |
| Kullanılabilir bisiklet | Aktif istasyonlarda `SUM(num_bikes_available)` |
| İstasyon başına ort. bisiklet | Toplam bisiklet / aktif istasyon |
| Kullanılabilir boş park yeri | Aktif istasyonlarda `SUM(num_docks_available)` |
| Occupancy rate | `SUM(bikes) / (SUM(bikes) + SUM(docks))`, aktif istasyonlarda |
| Boş istasyon oranı | `num_bikes_available = 0` olan aktif istasyon / aktif istasyon |
| Dolu istasyon oranı | `num_docks_available = 0` olan aktif istasyon / aktif istasyon |

Hesaplama kuralları:
- **NULL değerler sıfır sayılmaz.** Boş park yeri, bilinen `num_docks_available` değerlerinin toplamıdır. Occupancy onaylı formülün aynısıdır: `num_docks_available` NULL olan aktif istasyonun bisikletleri toplam bisiklete dahil kalır. NULL dock dolu sayılmaz; dolu istasyon oranının paydası bütün aktif istasyonlardır. NULL dock'lu aktif istasyon sayısı gösterilir. 05.12.2026 verisinde bu kolonda NULL yok.
- **Sıfıra bölünemez veya bilinmeyen değerler** "–" olarak gösterilir.
- **Zaman serileri snapshot tabanlıdır.** Zaman ekseni `effective_collected_at`'tir. Her nokta, sabit bir aralıktaki snapshot'ların basit ortalamasıdır; zaman ağırlıklandırılmaz.
- **Veri olmayan aralıklar** çizgiyle birleştirilmez, grafikte boşluk olarak görünür. Tek başına kalan veya çizgi olarak seçilemeyecek kadar kısa aralıklar noktayla işaretlenir.
- **İstasyon dağılımı** son snapshot'taki aktif istasyonlardan hesaplanır. Citi Bike ve Bicing'de istasyon doluluğudur: `bisiklet / (bisiklet + boş park yeri)`; `capacity` kullanılmaz. Boş park yeri NULL veya paydası 0 olan istasyon grafiğe girmez, sayısı ayrıca yazılır. docomo'da doluluk yerine bisiklet sayısının dağılımı gösterilir.
- **Saat × tarih ısı haritasında** hücre, sistemin yerel saatiyle o saatteki snapshot'ların ortalama kullanılabilir bisikletidir. Satırlar haftanın günü değil takvim tarihidir; verisi olmayan saat boş kalır. Yaz saati bitişinde tekrarlanan yerel saat tek hücrededir.
- **Toplama kapsamı şeridi** seçili aralığın her UTC saatindeki snapshot sayısıdır; snapshot'ı olmayan saat boş görünür. docomo daha seyrek yayımladığı için düşük sayı tek başına veri kaybı anlamına gelmez.
- **Sistemler ayrı grafiklerde gösterilir.** Şehirler arası saatlik veya günlük örüntü karşılaştırması yapılmaz.

**Sistemler arası karşılaştırma:**
- Karşılaştırma tablosunda toplam istasyon, aktif istasyon, istasyon başına ortalama bisiklet ve boş istasyon oranı yer alır.
- Mutlak toplamlar (bisiklet, boş park yeri) filo büyüklükleri farklı olduğu için tabloda yoktur.
- Occupancy rate ve dolu istasyon oranı docomo için "karşılaştırılamaz" olarak gösterilir (yukarıdaki "Analitik kullanım notları" bölümü).

**Veri kalitesi uyarıları** (uzun olanlar ilgili kartta "Veri notları" altındadır):
- **"Veri kalitesi" bölümü** seçili aralıkta mevcut kalite alanlarını sayar:
  - `last_reported_quality` (`OK` / `STALE` / `ANOMALOUS`);
  - `si_matched = false` (SI eşleşmesi yok);
  - `capacity_exceeded` (true / false / NULL).

  Yeni bir sınıflandırma üretilmez.
- **docomo:**
  - Park yerine dayalı ölçüler yalnızca docomo içinde okunur.
  - Aktiflik bayrakları doğrulanmamıştır.
  - `capacity` fiziksel kapasite değildir; `capacity_exceeded = true` fiziksel kapasite ihlali anlamına gelmez.
  - `last_reported` yaşı her zaman 0'dır.
- **Citi Bike:**
  - `last_reported_raw = 86400` olan satırlar kaynak davranışı olarak açıklanır.
  - Bu satırlar `ANOMALOUS` olarak kalır ve toplam ANOMALOUS sayısına dahildir.
- **Harita:** SI ile eşleşmeyen (koordinatı NULL) istasyonlar haritada gösterilmez; sayıları yazılır.

**Lisans:** Üç kaynağın `license.attribution` metni (sözleşme 9.2), her sayfanın altında değiştirilmeden gösterilir.

**Hata durumu:** Sorgu veya çizim hatasında kullanıcıya kısa bir mesaj gösterilir; ayrıntı uygulama loguna yazılır.

**Performans ve kaynaklar:**
- **DuckDB bağlantısı:** Bellekte, `st.cache_resource` ile bir kez kurulur. `configure_resources` ile 2 GB bellek ve 4 thread sınırı uygulanır.
- **Taşma dosyaları:** Proje dizinine değil, sistemin geçici dizinine (`%TEMP%\gbfs-dashboard-duckdb`) yazılır.
- **Sorgu sonuçları:** `st.cache_data` ile 300 sn (Spark Runner döngüsü) önbellekte tutulur.
- **Sorgu kapsamı:** Sorgular seçilen sistemle ve `effective_collected_at` tarih aralığıyla sınırlanır; `collected_date` yalnızca alt sınır budaması için kullanılır.

Gerçek veride ölçülen süreler (ölçüm 06.12.2026; 05.12.2026'ya kadar toplanan 26 milyon SS satırı, ilk çalıştırma). Arayüz yenilenmeden önce ölçüldü. Ölçümden sonra, aynı gün, tarih filtresi sorguları revize edildi; SQL sorguları `dfbf364` commit'inden beri değişmedi. Yeni arayüz bu yöntemle yeniden ölçülmedi:

| İşlem | Süre |
| --- | --- |
| İlk sayfa yükleme (Genel bakış) | ~9 sn |
| Önbellekten yeniden çizim | ~0,1 sn |
| Harita / istasyon listesi | ~1 sn |
| İstasyon zaman serisi | ~2 sn |
| Veri kalitesi (bütün aralık, ASOF görünümü) | ~17 sn |

Tablodaki süreler Streamlit `AppTest` ile, tarayıcı olmadan ölçüldü; tarayıcıda daha uzun sürer. Başsız tarayıcıda tek ölçüm (07.12.2026): ilk açılış 18,6 sn, Veri kalitesi'nin ilk açılışı 29,8 sn, önbellekten yeniden çizim 0,6–2,5 sn. Arayüzün yenilenmeden önceki sürümünde ilk açılış 18,0 sn, Veri kalitesi 27,7 sn ölçüldü.

## Testler

Birim testleri Windows'ta, `.venv` etkin bir PowerShell'de çalıştırılır (proje kökünde):

```powershell
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = (Resolve-Path ".\.venv\Scripts\python.exe").Path   # Spark worker'ı .venv Python'unu kullanır (yalnızca bu oturum)
python -m pytest -q                                            # bütün birim testleri
python -m pytest tests/test_station_status.py -q               # tek dosya
python -m pytest tests/test_temporal_views.py -q               # DuckDB zamansal katmanı (birkaç saniye)
python -m pytest tests/test_dashboard.py -q                    # Streamlit dashboard'u (sentetik Parquet + AppTest, ~30 sn)
$env:GBFS_RUN_INTEGRATION = "1"; python -m pytest -m integration -v   # gerçek GBFS API'lerine bağlanır
```

- **Spark birim testleri:** Yerel bir SparkSession kullanır. Spark ile dosya yazmaz, bu yüzden `winutils.exe` gerekmez. Kafka'ya bağlanmaz.
- **DuckDB testleri** (`tests/test_temporal_views.py`, 37 test): Sentetik Parquet dosyalarını yalnızca pytest'in `tmp_path` dizinine DuckDB `COPY` ile yazar. Spark ve Docker gerektirmez. Kapsadığı durumlar:
  - geç gelen erken kopya (SI ve SS);
  - SHA-256'sı geçersiz veya içeriği farklı kopyaların dışlanması;
  - replay mükerrerleri;
  - eşit zamanda eşleşme ve gelecekteki SI ile eşleşmeme;
  - sistemler arası ayrım;
  - eski SI snapshot'ıyla eşleşme;
  - kapasite durumları;
  - doğrulama betiği (bellek sınırı ve bölüm bölüm karşılaştırma dahil);
  - Parquet dosyalarının değişmediği.
- **Venv ve `PYSPARK_PYTHON`:** `PYSPARK_PYTHON` tanımlı değilse Spark'ın Python worker'ı `PATH`'teki `python`'u başlatır. Bu, `.venv`'dekinden farklı bir sürümse (ör. `PATH`'te 3.15, `.venv`'de 3.13) Spark testleri `PYTHON_VERSION_MISMATCH` hatasıyla düşer. Bu yüzden testlerden önce yukarıdaki komutla `PYSPARK_PYTHON` geçici olarak `.venv` Python'una yöneltilir. Ayar yalnızca o PowerShell oturumunda ve oradan başlatılan süreçlerde geçerlidir; sistem genelinde kalıcı ortam değişkeni veya `PATH` değişikliği önerilmez.
- **Entegrasyon testi:** Varsayılan olarak atlanır; gerçek GBFS API'lerine bağlanır.
- **Gün 7 (28.11.2026):** 323 test geçti, 1 test (entegrasyon) atlandı. Tam çalıştırma o gün yaklaşık 11 dakika sürdü. Gün 5 sonunda 299 test geçmişti; fark `tests/test_temporal_views.py`'deki 24 testtir.
- **Gün 9 (28.11.2026):** 619 test geçti, 1 test (entegrasyon) atlandı (toplam 620). Gün 7'den sonra eklenenler:
  - Sürekli çalışma testleri: `test_scheduler_*`, `test_collector_service.py`, `test_auto_replay.py`, `test_producer_close.py`, `test_recovery_fixes.py`, `test_spark_runner.py`. Kafka, Docker, ağ ve saat yerine sahte bileşenler kullanılır; bu testler gerçek servislere bağlanmaz.
  - `tests/test_verify_raw_messages.py`: `verify_raw_messages.py`'nin mükerrer kontrolleri (sözleşme 12.8). SparkSession başlatmaz.
- **Gün 12 (06.12.2026):** 684 test geçti, 1 test (entegrasyon) atlandı; yaklaşık 18 dakika.
- **Dashboard yenilemesinden sonra (07.12.2026, `64481d7`):** 716 test geçti, 1 test (entegrasyon) atlandı (toplam 717); yaklaşık 17 dakika. Tek uyarı, PySpark'ın pandas 3 desteğinin tam olmadığını bildiren `FutureWarning`'dir.
- **Gerçek veri doğrulaması (Windows, Docker gerekmez):** `python -m src.analytics.verify_temporal_views` (salt okunur, bellekteki DuckDB).
- **Container testleri:** Dosya yazan akış testleri ve gerçek veri doğrulamaları Spark container'ında çalışır:
  - `verify_raw_messages.py`
  - `verify_station_information.py`, `e2e_station_information.py`
  - `verify_station_status.py`, `e2e_station_status.py`

  Komutları ilgili bölümlerdedir. `verify_*` betikleri salt okunurdur. `e2e_*` betikleri yalnızca container'ın `/tmp` dizinine yazar.

### Doğrulama sonuçları

Gerçek veriyle yapılan son doğrulamalar. Önceki, küçük hacimli sonuçlar ilgili katman bölümlerinde tarihleriyle durur.

| Doğrulama | Tarih (UTC) | Sonuç |
| --- | --- | --- |
| 72 saatlik toplama (Collector Service) | 02.12 18:04 – 05.12.2026 18:04 | 12.975 çekim: 12.962 başarılı, 13 başarısız. Başarılıların hepsi Kafka'ya teslim edildi, başarısızlar gönderilmedi; atlanan slot yok. |
| 72 saatlik işleme (Spark Runner) | 02.12 18:04 – 05.12.2026 19:04 | 701/701 döngü başarılı. 175 döngü 300 sn'yi aştı ve her birinde bir sonraki döngü atlandı. Döngü süresi: medyan 267 sn, en fazla 445 sn. |
| `verify_raw_messages.py` | 05.12.2026 | 27/27 |
| `verify_station_information.py` | 05.12.2026 | 21/21 |
| `verify_station_status.py` | 05.12.2026 | 27/27; 26.053.680 satırda eksik veya fazla kayıt yok (~27 dk) |
| `verify_temporal_views.py` | 05.12.2026 | 29/29 (~4 dk) |
| Uçtan uca pilot (Collector Service 30 dk, Spark Runner 40 dk) | 06.12.2026 | 8/8 döngü; veri kaybı ve mükerrer satır yok ("Spark Runner" bölümü) |

- **Başarısız 13 çekim:** 7'si docomo'nun HTTP 404 yanıtı. 6'sı 03.12.2026 05:44Z ve 06:17Z'deki iki bağlantı kesintisinde, üç kaynakta birer çekim. Bu çekimlerde geçerli yanıt alınamadı ve başarısız çekimler sonradan tamamlanmaz. Sonraki çekimler kendi zamanlarında ayrıca yapıldı; bu yüzden başarısız çekimlerin yakınında başarılı çekimler bulunabilir.
- **Aşılan döngüler:** 72 saatlik çalışma, `56344a0` iyileştirmesinden önceki kodla yapıldı. İyileştirmeden sonraki süreler "Spark Runner" bölümündedir; 72 saatlik çalışma yeni kodla tekrarlanmadı.

## Bilinen sınırlamalar ve açık konular

Aşağıdakiler bilinen sınırlamadır veya **uygulanmadı**:

| Konu | Durum / sözleşme |
| --- | --- |
| `is_installed` / `is_renting` / `is_returning` çapraz analizi | Veri kalitesi aşaması (sözleşme 14.10/5) |
| Kalıcı veri kalite tablosu ve kalıcı ret kayıtları | Şu an yalnızca batch özeti (standart çıktı) ve ham katmandan yeniden hesaplama (sözleşme 8.4, 13.7, 13.10/2). `si_matched = false` ve `capacity_exceeded` değerleri `station_status_si_asof` görünümünde var. Streamlit dashboard'unun "Veri kalitesi" bölümü bunları seçili tarih aralığı için sistem bazında sayar ve gösterir; ayrı ve kalıcı bir veri kalite raporu dosyası üretilmez (sözleşme 8.4, 15.10/3). |
| Boş katmanda DuckDB görünümleri | Bir feed'in Parquet dizininde hiç dosya yoksa `create_temporal_views` hata verir (`IO Error: No files found`); temiz kurulumda ilk işlemeden önce kullanılamaz (sözleşme 15.10/1) |
| Kalıcı DuckDB veritabanı | Yok; görünümler her bağlantıda yeniden kurulur, `data/warehouse/` boş (sözleşme 15.10/2) |
| Geç gelen erken kopyanın gerçek veride gözlenmesi | 28.11.2026 verisinde ve 05.12.2026'da doğrulanan 26.053.680 Station Status satırında yok; `effective_collected_at`'in bu durumdaki davranışı yalnızca sentetik testlerle doğrulandı (sözleşme 15.9, 15.10/4) |
| Farklı içerikli snapshot için karantina | Şu an query durur (sözleşme 13.5, 13.10/1) |
| Çakışma sonrası bildirim ve runbook | Yok (sözleşme 13.10/6) |
| Kafka saklama süresi (7 gün) dolmuş mesajların kurtarılması | Strateji yok; Raw Message Layer `failOnDataLoss=true` ile durur (sözleşme 11.5, 12.7, 13.10/7) |
| Dashboard açılış süresi | Tarayıcıda ilk açılış ~19 sn, Veri kalitesi bölümü ~30 sn (07.12.2026, tek ölçüm; ASOF görünümü her sorguda Parquet'i tarar). Sonuç önbellekte tutulur (bkz. "Streamlit dashboard" → Performans). |
| Dashboard'un güncellenmesi | Anlık değildir ve açık sayfa kendiliğinden yenilenmez (bkz. "Uçtan uca çalıştırma"). |
| docomo `capacity_exceeded` | Hesaplama ve değerler değişmez; fiziksel kapasite ihlali olarak yorumlanamaz. Dashboard bu uyarıyı gösterir. Açık konu: sağlayıcının (docomo / ODPT) `capacity` alan tanımının doğrulanması (sözleşme 10.2, 15.10/7). |
| Citi Bike `last_reported = 86400` | `ANOMALOUS` olarak kalır. İstasyon sayısı sabit değildir, gözlem dönemine göre değişir: Gün 9'da (28.11.2026) 40 istasyon; Gün 12 kontrollü pilotunda (06.12.2026) 42 istasyon × 30 snapshot = 1.260 `ANOMALOUS` satır. Raporlamada ayrı alt grup olarak gösterilmesi karar bekliyor (sözleşme 10.2, 14.10/6). |
| Zamansal analiz için veri hacmi | Kesintisiz dönem yaklaşık 72 saat; haftalık örüntüler için yetersiz (yukarıdaki "Analitik kullanım notları" bölümü) |
| Spark Runner döngü süresi | Gün 12 kontrollü pilotunda (06.12.2026, `56344a0` sonrası) veri içeren döngüler 227–251 sn (tipik ~228 sn, 300 sn aralığın ~%76'sı), `processed_ss` ~118–142 sn; aralık aşılmadı ve slot atlanmadı. Döngü aralığın yarısını aştığı için her döngüde WARNING yazılır. Uzun vadeli büyüme ölçülmedi (bkz. "Spark Runner"). |
| `spark_output` log büyüklüğü | Pilotta günde yaklaşık 32 MB'lık büyüme hızı (lineer hesap); 14 gün saklanır |

## Windows ve Docker ortamlarının ayrımı

Proje iki ayrı çalışma ortamı kullanır:

| | Windows geliştirme ortamı | Docker Linux container ortamı |
| --- | --- | --- |
| Neler çalışır | Python 3.13 (`.venv`), VS Code, PySpark paketi, Java 21, DuckDB zamansal görünümleri (`src/analytics/`), Collector Service ve Spark Runner (`src/scheduler/`), Streamlit dashboard'u (`src/dashboard/`) | Kafka (`gbfs-kafka-1`), Spark (`gbfs-spark-spark-1`); Spark Runner'ın başlattığı Spark işleri |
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
| Sistemin varsayılan Python'u 3.13 değil (ör. `PATH`'te 3.15) | `PYSPARK_PYTHON` tanımlı değilse Spark worker süreci `PATH`'teki Python'u başlatır; sürüm `.venv`'dekinden farklıysa testler `PYTHON_VERSION_MISMATCH` hatasıyla düşer. | Testlerden önce `PYSPARK_PYTHON` geçici olarak `.venv` Python 3.13'e yöneltilir (bkz. "Testler"). Ayar yalnızca o PowerShell oturumunda geçerlidir. Testler için `PYSPARK_DRIVER_PYTHON` gerekmez. Sistem genelinde kalıcı `PATH` veya ortam değişkeni değişikliği önerilmez. |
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
  - `scheduler`: yalnızca Collector Service ve Spark Runner okur. Spark aralığı 300 sn, aşama zaman aşımı 900 sn, başarısız SI'nın yeniden denenmesi 900 sn, Kafka'ya yeniden bağlanma 60 sn, otomatik replay kontrolü 900 sn ve en küçük yaş 300 sn, en az boş disk 20 GiB, log saklama 14 gün
- **`docker-compose.yml`:** Kafka servisi; listener'lar, KRaft ayarları ve named volume tanımı.
- **`docker-compose.spark.yml`:** Spark servisi (ayrı compose projesi `gbfs-spark`); `gbfs_default` ağına katılım, bind mount'lar (`data/processed`, `checkpoint/`), 3 GB bellek sınırı ve `gbfs_spark-ivy` önbelleği.
- **`docker/spark/spark-defaults.conf`:** Spark container varsayılanları (`SPARK_CONF_DIR`): `local[2]`, driver belleği 1536 MB, ivy önbellek yolu, UTC oturum saat dilimi.
- **`.env`:** Gizli veya ortama özel değerler (Kafka bağlantısı, Windows/Spark yolları). Depoya eklenmez.

## Lisans ve kaynak gösterme

Verinin gösterildiği her çıktıda üç kaynağın kaynak gösterme metni yer almalıdır (sözleşme 9.2).

Ham kayıtlar ve `data/raw` klasöründeki orijinal JSON yanıtları yerel olarak tutulur ve depoya eklenmez. Üç kaynağın ham verisi de herkese açık paylaşılmaz (sözleşme 9.3, 9.4). Citi Bike ve Bicing için yeniden dağıtım izni doğrulanmamıştır.

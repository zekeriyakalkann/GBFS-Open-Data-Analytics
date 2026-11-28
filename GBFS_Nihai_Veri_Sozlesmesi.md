# GBFS 2.3 Nihai Veri Sözleşmesi

**Proje:** GBFS ile Dünya Bisiklet Paylaşım Sistemlerinin Canlı Akışı
**Sürüm:** 1.7 · **Tarih:** 28.11.2026 · **Önceki sürümler:** 1.6, 1.5, 1.4, 1.3, 1.2, 1.1 ve 1.0, değiştirilmeden [GBFS_Nihai_Veri_Sozlesmesi_v1.6.md](GBFS_Nihai_Veri_Sozlesmesi_v1.6.md), [GBFS_Nihai_Veri_Sozlesmesi_v1.5.md](GBFS_Nihai_Veri_Sozlesmesi_v1.5.md), [GBFS_Nihai_Veri_Sozlesmesi_v1.4.md](GBFS_Nihai_Veri_Sozlesmesi_v1.4.md), [GBFS_Nihai_Veri_Sozlesmesi_v1.3.md](GBFS_Nihai_Veri_Sozlesmesi_v1.3.md), [GBFS_Nihai_Veri_Sozlesmesi_v1.2.md](GBFS_Nihai_Veri_Sozlesmesi_v1.2.md), [GBFS_Nihai_Veri_Sozlesmesi_v1.1.md](GBFS_Nihai_Veri_Sozlesmesi_v1.1.md) ve [GBFS_Nihai_Veri_Sozlesmesi_v1.0.md](GBFS_Nihai_Veri_Sozlesmesi_v1.0.md) dosyalarında saklanır. v1.6 arşivi, commit `ac9066d`'deki metinle bayt bayt aynıdır.

Bu sürüm v1.6'nın yerine geçer. **Hesaplama kuralları, kalite eşikleri, ortak şema, Kafka mesaj modeli ve katmanların işleme kuralları değişmedi.** v1.7 şunları belgeler:
- Gün 9 veri kalitesi incelemelerinin bulguları (28.11.2026): docomo `capacity` davranışı, Citi Bike `last_reported = 86400` kayıtları ve Citi Bike `capacity_exceeded` kayıtları (8.2, 10.2, 15.7). Ölçülen davranış ile sağlayıcı tarafından doğrulanmamış yorum ayrı yazılmıştır.
- Raw Message Layer'daki mükerrerlerin tanımı ve doğrulaması (12.8).
- Gün 8'de eklenen sürekli çalışma bileşenleri: Collector Service, otomatik replay ve Spark Runner (11.6). Bunlar veri modelini değiştirmez.

Tarihli eski gözlem kayıtları değiştirilmedi. Bütün değişiklikler 16. bölümde listelenir.

Bu belgedeki adresler, sayılar ve tipler gerçek HTTP isteklerine dayanır. Ölçümlerin tarihi yanlarında belirtilir: 22.11.2026 (Gün 1 doğrulama raporları) veya 26.11.2026 (v1.1 kontrolü). 11. bölümdeki Kafka davranışı, `src/kafka/` ve `src/collectors/` kodundan ve 26.11.2026'daki gerçek çalışmalardan doğrulanmıştır. 12. bölüm, `src/processors/raw_messages.py` kodundan ve 26.11.2026'daki çalıştırmalardan doğrulanmıştır. 13. bölüm, `src/processors/station_information.py` kodundan ve 27.11.2026'daki çalıştırmalardan doğrulanmıştır. 14. bölüm, `src/processors/station_status.py` kodundan ve 27.11.2026'daki çalıştırmalardan doğrulanmıştır. 15. bölüm, `src/analytics/temporal_views.py` kodundan ve 28.11.2026'daki doğrulamadan (`src/analytics/verify_temporal_views.py`) doğrulanmıştır. 11.6, `src/scheduler/` kodundan ve 28.11.2026'daki pilot çalışmalardan doğrulanmıştır. Gün 9 bulguları, 28.11.2026'daki salt okunur incelemelere dayanır: ham JSON dosyaları ile işlenmiş katmanlar karşılaştırıldı, hiçbir dosya değiştirilmedi. Doğrulanamayan konular ayrıca "doğrulanmadı" diye işaretlenmiştir.

---

## 1. Proje veri kaynakları

Proje bu üç sistemi kullanır:

| | Citi Bike | docomo bike share | Bicing |
| --- | --- | --- | --- |
| Ülke / şehir (kıta) | ABD / New York (Kuzey Amerika) | Japonya / Tokyo (Asya) | İspanya / Barselona (Avrupa) |
| Proje `system_id` | `citi_bike` | `docomo_tokyo` | `bicing` |
| Beslemedeki `system_information.system_id` | `lyft_nyc` | `docomo-cycle-tokyo` | `bike_barcelona` |
| GBFS sürümü (yanıttaki `version`) | 2.3 | 2.3 | 2.3 |
| Saat dilimi | America/New_York | Asia/Tokyo | Europe/Madrid |
| Kullanılan dil | `en` | `ja` | `en` |
| `gbfs.json` içindeki diller | `en`, `fr`, `es` | yalnızca `ja` | `en`, `fr`, `ca`, `nl`, `es` |
| Lisans | Citi Bike Data Sharing Policy (açık lisans değil; kısmen doğrulandı) | CC BY 4.0 | Doğrulanmadı |
| İstasyon sayısı (anlık ölçüm, değişkendir; aşağıdaki not) | 2.519 | 1.935 veya 1.936 | 542 veya 543 |
| `station_status` ttl (26.11.2026) | 60 sn | 60 sn | 0 sn |
| Erişim | Anahtarsız, özel başlık yok | Anahtarsız, özel başlık yok | Anahtarsız, özel başlık yok |

Saat dilimleri her sistemin `system_information.timezone` değeriyle aynıdır (26.11.2026). Proje `system_id` değerleri projenin kendi anahtarlarıdır; beslemedeki `system_id` ile aynı değildir.

**İstasyon sayıları sabit bir sistem özelliği değildir.** Bir sayı, ölçüldüğü andaki `stations` dizisinin uzunluğudur. Sistem istasyon ekleyip çıkardıkça değişir. Kod ve analizler sabit bir istasyon sayısı varsaymaz (8.1). Ölçümler:

| Sistem | Ölçüm | Sayı |
| --- | --- | --- |
| Citi Bike | 26.11.2026, v1.1 kontrolü (tek seferlik istek; saati ve ham yanıtı kayıtlı değil) | 2.519 |
| Citi Bike | 26.11.2026 19:16–19:44Z, collector'ın 6 SI çekimi (`data/raw`) | 6'sında 2.519 |
| docomo | 26.11.2026, v1.1 kontrolü | 1.935 |
| docomo | 26.11.2026 19:16–19:44Z, collector'ın 6 SI çekimi | 19:16Z ve 19:32Z'de 1.935; 19:31Z ve 19:44Z'deki 4 çekimde 1.936. Sayı 28 dakika içinde üç kez değişti. |
| Bicing | 26.11.2026, v1.1 kontrolü | 542 |
| Bicing | 26.11.2026 19:16–19:44Z, collector'ın 6 SI çekimi | 6'sında 543 |

v1.1 kontrolü collector çalışmadan önce yapıldı. Hangi beslemeden ve saat kaçta ölçüldüğü kayıtlı değildir; bu yüzden 542 ile 543 arasındaki farkın ne zaman oluştuğu doğrulanamaz.

**Endpoint adresleri.** Bu adresler Gün 1 doğrulama raporundan aynen alınmıştır. Hepsi 26.11.2026'da yeniden HTTP 200 ve `version: "2.3"` döndürmüştür.

| Sistem | Besleme | Adres |
| --- | --- | --- |
| Citi Bike | gbfs.json | `https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json` |
| Citi Bike | station_information | `https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json` |
| Citi Bike | station_status | `https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json` |
| docomo | gbfs.json | `https://api-public.odpt.org/api/v4/gbfs/docomo-cycle-tokyo/gbfs.json` |
| docomo | station_information | `https://api-public.odpt.org/api/v4/gbfs/docomo-cycle-tokyo/station_information.json` |
| docomo | station_status | `https://api-public.odpt.org/api/v4/gbfs/docomo-cycle-tokyo/station_status.json` |
| Bicing | gbfs.json | `https://barcelona.publicbikesystem.net/customer/gbfs/v2/gbfs.json` |
| Bicing | station_information | `https://barcelona.publicbikesystem.net/customer/gbfs/v2/en/station_information` |
| Bicing | station_status | `https://barcelona.publicbikesystem.net/customer/gbfs/v2/en/station_status` |

**Sabit kurallar:**
- Periyodik toplama yalnızca `station_information` ve `station_status` adreslerinden yapılır. `gbfs.json` adresleri keşif ve doğrulama içindir.
- Citi Bike'ın `gbfs.json` adresi `gbfs.citibikenyc.com`, beslemeleri ise `gbfs.lyft.com` alan adındadır. İkisi de yukarıdaki gibi kullanılır. `gbfs.json` içindeki kendi `gbfs` bağlantısı (`https://gbfs.lyft.com/gbfs/2.3/bkn/gbfs.json`) kullanılmaz.
- Bicing için yalnızca GBFS 2.3 (`/v2/`) adresleri kullanılır. Varsayılan sürüm olan 3.0'ın (`/v3.0/`) adresleri kullanılmaz. Bicing adreslerinde `.json` uzantısı yoktur; adresler aynen kullanılır.
- Oslo Bysykkel ve Vélo'v proje kaynağı değildir (bkz. 10.3).

---

## 2. GBFS 2.3 ortak veri şeması

Ortak şema üç kayıt türünden oluşur:

| Kayıt türü | Kaynak | İçerik | Satır üretimi |
| --- | --- | --- | --- |
| Station Information | `station_information.json` | Seyrek değişen istasyon bilgisi (ad, konum, kapasite) | Her çekimde istasyon başına bir satır |
| Station Status | `station_status.json` | Her çekimde değişen durum (bisiklet ve dok sayısı, hizmet durumu) | Her çekimde istasyon başına bir satır. Eski satırların üzerine yazılmaz. |
| Collection Metadata | Toplayıcı | Her HTTP çekiminin adresi, zamanı ve sonucu | Her çekim için bir satır. Başarısız çekimler de yazılır. |

**Anahtar ve ilişkiler:**
- Bir istasyonun benzersiz anahtarı `(system_id, station_id)` çiftidir. `station_id` her kaynakta metindir, ama biçimi farklıdır: Citi Bike'ta UUID biçiminde (`"66dc292c-0aca-11e7-82f6-3863bb44ef7c"`), docomo'da (`"1131"`) ve Bicing'de (`"1"`) sayısal görünümlüdür. Bu yüzden `station_id` tek başına sistemler arasında benzersiz değildir.
- İstasyon kayıtları kendi çekim kaydına `collection_id` ile bağlanır.

**SI–SS eşleştirme kuralı:**
- Bir Station Status kaydı, aynı `system_id` ve `station_id` değerine sahip en güncel Station Information görüntüsüyle eşleştirilir. Bu görüntünün `collected_at` değeri, Station Status kaydının `collected_at` değerinden küçük veya ona eşit olmalıdır.
- Bir kaydın `collected_at` değeri, `collection_id` ile bağlı olduğu Collection Metadata kaydından alınır.
- Uygun SI görüntüsü bulunamazsa SS kaydı silinmez. SI alanları NULL kalır ve kayıt eşleşmemiş olarak işaretlenir. Eşleştirme çıktısında bunun için `si_matched` (BOOLEAN) alanı kullanılır. Eşleşmemiş kayıtlar veri kalite raporunda sayılır (8.1, 8.4).
- SI günde bir kez çekildiği için (7. bölüm, kural 2) gün içinde eklenen bir istasyon, bir sonraki SI çekimine kadar eşleşmemiş görünür.

**Eşleştirmede kullanılan zaman: `effective_collected_at`.** Bu karar kullanıcı tarafından onaylandı (27.11.2026). DuckDB'de, eşleştirme (ASOF LEFT JOIN) ile birlikte **uygulandı** (15. bölüm, 28.11.2026).
- Her anlık görüntü için ilk gözlem zamanıdır: `effective_collected_at = MIN(collected_at)`.
- Gruplama anahtarı `(system_id, source_last_updated)`'dir. Hesaplama, ilgili feed'in Raw Message Layer'ı (12. bölüm) üzerinden yapılır: SI için `raw_messages/station_information`, SS için `raw_messages/station_status`.
- **Hesaba katılan ham mesajlar (kullanıcı kararı, 28.11.2026):** Yalnızca `sha256_valid = true` olan ve `value_sha256` değeri seçilen snapshot'ın içeriğiyle aynı olan mesajlar. Seçilen snapshot'ın içeriği, işlenmiş satırın `collection_id`'si ile Raw Message Layer'dan alınır (13.5). Ayrıntılar: 15.3.
- SI ve SS için aynı şekilde kullanılır. Yukarıdaki kuraldaki `collected_at` karşılaştırması bu zamanla yapılır (15.4).
- **İki zaman birbirine karıştırılmaz:**
  - İşlenmiş katmandaki fiziksel `collected_at` kolonu değiştirilmez. Bu kolon, seçilen çekimin (13.5, 14.5) zamanıdır.
  - `effective_collected_at` ayrı, türetilmiş bir zaman referansıdır ve yalnızca DuckDB görünümünde hesaplanır.
- **Amaç:** Replay ile sonradan gelen, daha erken toplanmış bir kopyanın etkisini (13.10/3, 14.5) fiziksel dosyaları yeniden yazmadan gidermek.
- **Çalıştırma sırası (kullanıcı onayı, 27.11.2026):** Collector → onaylı replay → Raw Message Layer → işlenmiş katmanlar (Station Information, Station Status). Replay yalnızca açıkça onaylandığında çalıştırılır.
  - **Gün 8 notu (28.11.2026):** Sürekli çalışmada Collector Service, teslim edilemeyen kayıtları otomatik replay ile gönderir (11.6; Gün 8 tasarımı, kullanıcı onayıyla). Elle çalıştırılan replay komutu (11.3) yine açık onayla kullanılır.
  - Sürekli çalışmada bu sıra her kayıt için garanti edilemez. Otomatik replay, Spark Runner'ın bir döngüsünden sonra daha erken toplanmış bir kopya gönderebilir. Bu durumun etkisini `effective_collected_at` giderir (15.3). Fiziksel dosyalar değişmez.

**Şemadaki 12 GBFS alanı.** 12 alanın tamamı her istasyonda mevcuttu. Citi Bike ve Bicing'in SI ile SS yanıtları ve docomo'nun SS yanıtı 26.11.2026'da, docomo'nun SI yanıtı 22.11.2026'da kontrol edildi.

| GBFS alanı | Besleme | GBFS 2.3 tanımı | Ortak şemadaki karşılığı |
| --- | --- | --- | --- |
| `station_id` | SI + SS | ID, zorunlu | `station_id` |
| `name` | SI | String, zorunlu | `name` |
| `lat` | SI | Latitude, zorunlu | `lat` |
| `lon` | SI | Longitude, zorunlu | `lon` |
| `capacity` | SI | Negatif olmayan tamsayı, opsiyonel | `capacity` |
| `num_bikes_available` | SS | Negatif olmayan tamsayı, zorunlu | `num_bikes_available` |
| `num_docks_available` | SS | Negatif olmayan tamsayı, koşullu zorunlu | `num_docks_available` |
| `is_installed` | SS | Boolean, zorunlu | `is_installed` |
| `is_renting` | SS | Boolean, zorunlu | `is_renting` |
| `is_returning` | SS | Boolean, zorunlu | `is_returning` |
| `last_reported` | SS | Timestamp (POSIX sn), zorunlu | `last_reported_raw`, `last_reported`, `last_reported_age_sec`, `last_reported_quality` |
| `last_updated` | Dosyanın üst düzeyi | Timestamp (POSIX sn), zorunlu | `source_last_updated` |

Bu 12 alanın dışındaki alanlar ortak şemaya alınmaz (bkz. 6.2, kural 10).

---

## 3. Station Information

**Kaynak:** `station_information.json`

| Alan | Mantıksal tip | Zorunlu | Kaynak | Kural |
| --- | --- | --- | --- | --- |
| `system_id` | STRING | Evet | 1. bölümdeki yapılandırma | `citi_bike`, `docomo_tokyo` veya `bicing` |
| `station_id` | STRING | Evet | `stations[].station_id` | Olduğu gibi saklanır. Sayıya çevrilmez. JSON metni değilse (ör. sayı) kayıt reddedilir; metne çevrilmez (13.3). |
| `name` | STRING | Evet | `stations[].name` | UTF-8. Çeviri ve normalleştirme yapılmaz. Boş metin (`""`) eksik sayılmaz; olduğu gibi saklanır. JSON metni değilse kayıt reddedilir. |
| `lat` | DOUBLE | Evet | `stations[].lat` | WGS84. JSON tamsayısı da kabul edilir ve DOUBLE'a çevrilir. −90..90 dışındaki kayıt reddedilir. JSON sayısı değilse (ör. `"40.7"`) kayıt reddedilir. |
| `lon` | DOUBLE | Evet | `stations[].lon` | WGS84. JSON tamsayısı da kabul edilir. −180..180 dışındaki kayıt reddedilir. JSON sayısı değilse kayıt reddedilir. |
| `capacity` | INTEGER | Hayır | `stations[].capacity` | Yoksa veya JSON `null` ise NULL. `0` geldiği gibi saklanır. JSON tamsayısı değilse (`"10"`, `10.0`, `10.5`, `true`) veya INTEGER'a sığmıyorsa kayıt reddedilir; negatifse reddedilir (13.3). |
| `source_last_updated` | TIMESTAMP (UTC) | Evet | Dosyanın `last_updated` alanı | POSIX saniyeden dönüştürülür. |
| `collection_id` | STRING | Evet | Collection Metadata | Bu kaydı üreten çekim. Aynı anlık görüntü birden fazla çekimde geldiyse seçilen çekim (13.5). |
| `collected_at` | TIMESTAMP (UTC) | Evet | Collection Metadata (`collected_at` header'ı) | Seçilen çekimin zamanı, mikrosaniye. SI–SS eşleştirmesinde bundan türetilen `effective_collected_at` kullanılır (2. bölüm, 15). |
| `collected_date` | DATE | Evet | Hesaplanır | `collected_at` değerinin UTC tarihi. Parquet bölüm kolonu (13.6). |

Uygulama, doğrulama, mükerrer kayıt ve dosya kuralları: 13. bölüm.

---

## 4. Station Status

**Kaynak:** `station_status.json`

| Alan | Mantıksal tip | Zorunlu | Kaynak | Kural |
| --- | --- | --- | --- | --- |
Satırlar işlenmiş katmandaki kolon sırasıyla verilmiştir (14.2).

| Alan | Mantıksal tip | Zorunlu | Kaynak | Kural |
| --- | --- | --- | --- | --- |
| `system_id` | STRING | Evet | Yapılandırma | Station Information ile aynı değer |
| `station_id` | STRING | Evet | `stations[].station_id` | Olduğu gibi saklanır. JSON metni değilse kayıt reddedilir; metne çevrilmez (6.2, kural 7). |
| `collection_id` | STRING | Evet | Collection Metadata | Bu kaydı üreten çekim. Aynı anlık görüntü birden fazla çekimde geldiyse seçilen çekim (14.5). |
| `num_bikes_available` | INTEGER | Evet | `stations[].num_bikes_available` | JSON tamsayısı olmalı ve INTEGER'a sığmalı; metin, ondalık sayı (`3.0` dahil) ve boolean reddedilir. Negatif değer gelirse kayıt reddedilir. |
| `num_docks_available` | INTEGER | Hayır | `stations[].num_docks_available` | Spesifikasyonda koşullu zorunlu. Yoksa veya JSON `null` ise NULL. Varsa `num_bikes_available` ile aynı tip ve negatiflik kuralı uygulanır. |
| `is_installed` | BOOLEAN | Evet | `stations[].is_installed` | `true/false` ve `1/0` BOOLEAN'a çevrilir (6.2, kural 5). Başka tamsayı, metin (`"true"`, `"1"`) ve ondalık sayı (`1.0`) reddedilir. |
| `is_renting` | BOOLEAN | Evet | `stations[].is_renting` | Aynı kural |
| `is_returning` | BOOLEAN | Evet | `stations[].is_returning` | Aynı kural |
| `last_reported_raw` | BIGINT | Evet | `stations[].last_reported` | Kaynaktaki sayı, değiştirilmeden. JSON tamsayısı olmalı (metin, ondalık ve üslü sayı reddedilir). |
| `last_reported` | TIMESTAMP (UTC) | Evet | `last_reported_raw` | Her zaman dönüştürülür. NULL yapılmaz. Birim dönüşümü yapılmaz; değer TIMESTAMP aralığının dışındaysa kayıt reddedilir (6.2, kural 8). |
| `last_reported_age_sec` | BIGINT | Evet | Hesaplanır | `source_last_updated − last_reported_raw`, saniye cinsinden. `collected_at` ve sistem saati kullanılmaz (8.2). |
| `last_reported_quality` | STRING | Evet | Hesaplanır | `OK`, `STALE` veya `ANOMALOUS` (bkz. 8.2) |
| `source_last_updated` | TIMESTAMP (UTC) | Evet | Dosyanın `last_updated` alanı | POSIX saniyeden dönüştürülür. |
| `collected_at` | TIMESTAMP (UTC) | Evet | Collection Metadata (`collected_at` header'ı) | Seçilen çekimin zamanı, mikrosaniye. Zaman serisinin ekseni. SI–SS eşleştirmesinde bundan türetilen `effective_collected_at` kullanılır (2. bölüm, 15). |
| `collected_date` | DATE | Evet | Hesaplanır | `collected_at` değerinin UTC tarihi. Parquet bölüm kolonu (14.6). |

Uygulama, doğrulama, mükerrer kayıt ve dosya kuralları: 14. bölüm.

---

## 5. Collection Metadata

Her HTTP çekimi için bir kayıt yazılır. Başarısız çekimler de bu kayda dahildir.

| Alan | Mantıksal tip | Zorunlu | Kural |
| --- | --- | --- | --- |
| `collection_id` | STRING | Evet | Her çekim için benzersiz |
| `system_id` | STRING | Evet | `citi_bike`, `docomo_tokyo` veya `bicing` |
| `feed_name` | STRING | Evet | `station_information` veya `station_status` |
| `feed_url` | STRING | Evet | 1. bölümdeki adres |
| `gbfs_version` | STRING | Hayır | Yanıttaki `version` alanı. `2.3` dışında bir değer uyarı üretir. Yanıt geçerli JSON değilse NULL. |
| `language` | STRING | Hayır | Beslemenin dili: `en` (Citi Bike, Bicing) veya `ja` (docomo); 1. bölümdeki tablo. Citi Bike ve Bicing'de adresteki `/en/` koduyla aynıdır. Bilinmiyorsa NULL. |
| `collected_at` | TIMESTAMP (UTC) | Evet | Yanıtın alındığı an, toplayıcının saatiyle |
| `http_status` | INTEGER | Hayır | Örneğin 200. Bağlantı hiç kurulamadıysa NULL. |
| `source_last_updated` | TIMESTAMP (UTC) | Hayır | Yanıt geçerli JSON değilse NULL |
| `ttl` | INTEGER | Hayır | Yanıt geçerli JSON değilse NULL |
| `record_count` | INTEGER | Hayır | `stations` dizisinin uzunluğu. Başarısız çekimde NULL. |
| `error_message` | STRING | Hayır | Yalnızca başarısız çekimde dolu |

---

## 6. Veri tipleri ve dönüşüm kuralları

### 6.1 Tip eşlemesi

| Mantıksal tip | Parquet | DuckDB | Spark |
| --- | --- | --- | --- |
| STRING | BYTE_ARRAY (UTF8) | VARCHAR | StringType |
| INTEGER | INT32 | INTEGER | IntegerType |
| BIGINT | INT64 | BIGINT | LongType |
| DOUBLE | DOUBLE | DOUBLE | DoubleType |
| BOOLEAN | BOOLEAN | BOOLEAN | BooleanType |
| TIMESTAMP (UTC) | INT64, TIMESTAMP(isAdjustedToUTC=true) | TIMESTAMPTZ | TimestampType |

### 6.2 Dönüşüm kuralları

1. **Hiçbir değer tahminle doldurulmaz veya düzeltilmez.** Kayıtlar kaynak değerlerini olduğu gibi taşır. Bu belgede "ham veri" iki şeyi kapsar: `data/raw` klasöründeki orijinal JSON yanıtları (9.4) ve kaynak değerlerini olduğu gibi taşıyan kayıtlar.
2. **Zorunlu alan eksikse kayıt reddedilir.** Örneğin `station_id`, `lat` veya `num_bikes_available` alanı olmayan bir istasyon satıra dönüşmez. Reddedilen kayıt sayısı = `record_count` − yazılan satır sayısı. Bu sayı veri kalite raporunda gösterilir.
3. **Opsiyonel alan eksikse NULL yazılır.** Bu grupta `capacity`, `num_docks_available` ve Collection Metadata'daki opsiyonel alanlar var. JSON `null` değeri, alanın hiç olmamasıyla aynı sayılır ve NULL yazılır (kullanıcı kararı, 27.11.2026). Zorunlu bir alanda JSON `null` da eksik sayılır ve kayıt reddedilir (kural 2).
4. **`0` ve boş metin birer değerdir, eksiklik değildir.** `capacity = 0`, `name = ""` ve `lat = 0` NULL'a çevrilmez. Kayıt da bu yüzden reddedilmez.
5. **Boolean normalizasyonu.** Yalnızca JSON `true` ve `false` değerleri ile JSON tamsayıları `1` ve `0` kabul edilir: `true` ve `1` → `TRUE`, `false` ve `0` → `FALSE`. Bunların dışındaki her değer geçersizdir ve kayıt reddedilir; örneğin `"true"` veya `"1"` metinleri ya da `2` gibi başka tamsayılar. GBFS 2.3 Boolean tipini `true/false` olarak tanımlar. 26.11.2026 itibarıyla Citi Bike üç boolean alanda tamsayı `1/0` gönderiyor; docomo ve Bicing ise `true/false` gönderiyor.
6. **Sayısal tipler:** `lat` ve `lon` JSON'da tamsayı gelebilir; bu değerler DOUBLE'a çevrilir. 26.11.2026'da Citi Bike ve Bicing'deki bütün değerler ondalıklıydı; kural genel olarak geçerlidir. Sayaç alanları INTEGER'dır. POSIX zaman damgaları BIGINT olarak okunur.
7. **`station_id` her zaman STRING'dir.** UUID biçiminde (Citi Bike) ya da sayısal görünümlü (docomo, Bicing) olması fark etmez; sayıya çevrilmez. Kaynakta JSON metni olmayan bir `station_id` (ör. `1131` sayısı) metne de çevrilmez; kayıt reddedilir (kullanıcı kararı, 27.11.2026).
8. **`last_reported` NULL yapılmaz.** Ham değer, dönüştürülmüş zaman, yaş ve kalite bayrağı birlikte saklanır (4. ve 8. bölümler). Tek istisna, TIMESTAMP'e dönüştürülemeyen değerdir. Spark TIMESTAMP aralığının (0001-01-01..9999-12-31, yani −62135596800..253402300799 sn) dışındaki bir değer, örneğin milisaniye (≈1,8e12) veya mikrosaniye (≈1,8e15) biriminde gelen bir sayı, saniyeye çevrilmez; kayıt `last_reported_out_of_range` nedeniyle reddedilir (kullanıcı kararı, 27.11.2026). Aralık içindeki anormal değerler (negatif, 2000 öncesi, gelecek) reddedilmez; `ANOMALOUS` olarak korunur (8.2).
9. **Tutarlılık ihlali kaydı reddettirmez.** Örneğin `num_bikes_available + num_docks_available > capacity` olan satırlar korunur ve yalnızca kalite raporunda işaretlenir. Eşleştirme çıktısındaki işaret: `capacity_exceeded` (15.7).
10. **Ek alanlar ortak şemaya alınmaz.** 26.11.2026 yanıtlarında görülen ek alanlar:
    - Citi Bike SI: `short_name`, `region_id`, `rental_uris`, `is_charging`
    - Citi Bike SS: `num_bikes_disabled`, `num_docks_disabled`, `vehicle_types_available`, `num_ebikes_available`, `num_scooters_available`, `num_scooters_unavailable`
    - Bicing SI: `external_id`, `short_name`, `physical_configuration`, `altitude`, `address`, `cross_street`, `post_code`, `geofenced_capacity`, `is_charging_station`, `is_virtual_station`, `rental_methods`, `rental_uris`, `groups`, `obcn`, `nearby_distance`, `_bluetooth_id`, `_ride_code_support`
    - Bicing SS: `num_bikes_disabled`, `num_docks_disabled`, `is_charging_station`, `status`, `traffic`, `vehicle_docks_available`, `vehicle_types_available`
    - docomo SS'de 12 alan dışında alan yok.

---

## 7. Zaman damgası politikası

**Genel kural:** Bütün zamanlar UTC olarak saklanır. Yerel saat yalnızca gösterimde, 1. bölümdeki saat dilimiyle hesaplanır.

| Zaman | Anlamı | Kaynağı | Kullanım |
| --- | --- | --- | --- |
| `collected_at` | Toplayıcının yanıtı aldığı an | Toplayıcının saati (UTC) | Zaman serisinin ana ekseni; gecikme hesabı; SI–SS eşleştirmesi (2. bölüm; bundan türetilen `effective_collected_at` ile, 15) |
| `source_last_updated` | Yayıncının dosyayı ürettiği an | Dosyanın `last_updated` alanı | Aynı anlık görüntünün tekrar gelip gelmediğini anlamak |
| `last_reported` | İstasyonun operatöre son bildirimi | `stations[].last_reported` | İstasyon bazında bayatlık. Yalnızca güvenilir kaynaklarda kullanılır (docomo hariç). |

Bu üç zaman birbirinin yerine kullanılmaz.

**Kurallar:**
1. **Tekrar çekim tespiti.** Aynı `(system_id, feed_name, source_last_updated)` üçlüsü ikinci kez gelirse yeni bir anlık görüntü sayılmaz. Çekim Collection Metadata'ya yazılır, ama istasyon satırları çoğaltılmaz.
2. **Çekim aralığı.**
   - `station_status`: 60 saniye. `station_information`: 86400 saniye (24 saat). Değerler `config/settings.yaml` dosyasındadır.
   - Aralık, beslemenin `ttl` değerinden kısa olmamalıdır.
   - Sistemler arası tutarlılık için üç sistemde aynı aralık kullanılır.
   - Gözlenen `station_status` ttl değerleri (26.11.2026): Citi Bike 60 sn, docomo 60 sn, Bicing 0 sn. En büyük değer 60 sn olduğu için 60 saniyelik aralık kurala uyar. Bicing'in ttl değerinin 0 olması bu aralıkla çelişmez.
   - Her yanıtın `ttl` değeri Collection Metadata'ya yazılır.
3. **Saat sapması.** 26.11.2026 çekimlerinde `source_last_updated` değeri, yanıtın alındığı andan Citi Bike'ta ~35 sn, Bicing'de ≤ 15 sn, docomo'da ~80 sn eskiydi. Negatif fark, toplayıcı saatinin geride kaldığını gösterir. Bu yüzden toplayıcı saati NTP ile eşitlenir.
4. **docomo istisnası.** docomo'da her istasyonun `last_reported` değeri dosyanın `last_updated` değeriyle aynı (22.11 ve 26.11.2026). Bu yüzden docomo'da `last_reported` ile bayatlık analizi yapılmaz.
5. **Eski bildirimler geçerli veridir.** 24 saatten eski `last_reported` değerleri silinmez; `STALE` olarak işaretlenir.

---

## 8. Veri kalite kuralları

### 8.1 Kayıt düzeyinde kurallar

| Kural | Sonuç |
| --- | --- |
| Zorunlu alan eksik | Kayıt reddedilir; sayısı raporlanır. |
| `lat` veya `lon` geçerli aralığın dışında | Kayıt reddedilir. |
| Sayaç alanında negatif değer (`capacity` dahil) | Kayıt reddedilir. `capacity` için kullanıcı kararı, 27.11.2026. |
| Geçersiz boolean değeri | Kayıt reddedilir. |
| `last_reported` TIMESTAMP aralığının dışında (6.2, kural 8) | Kayıt reddedilir. |
| `gbfs_version` ≠ `2.3` | Uyarı üretilir. Kayıtlar yazılır, çekim raporda işaretlenir. |
| `bikes + docks > capacity` | Kayıt korunur, raporda işaretlenir. Eşleştirme çıktısında `capacity_exceeded = true` (15.7). |
| SS'de olup SI'da karşılığı olmayan istasyon (veya tersi) | Satır silinmez, raporda işaretlenir. SS kaydı için `si_matched = false` (2. bölüm, 15.6). |
| İstasyon sayısı | Her zaman `stations` dizisinden hesaplanır. Kaynağın kendi toplam alanları kullanılmaz (örnek: Bicing `_station_count`, 10.2). |

### 8.2 `last_reported` kalite bayrağı

| Değer | Koşul |
| --- | --- |
| `ANOMALOUS` | `last_reported_raw < min_valid_epoch`, ya da `last_reported_raw > source_last_updated + future_tolerance_sec` |
| `STALE` | Anormal değil, ve `last_reported_age_sec > stale_after_sec` |
| `OK` | Geri kalan her durum |

- **Referans zaman:** Yaş ve gelecek kontrolü `source_last_updated` (yayıncının saati) üzerinden hesaplanır. `last_reported` da yayıncının saatidir; böylece toplayıcı gecikmesi ve saat sapması (7. bölüm, kural 3) sınıflandırmaya karışmaz. `collected_at` ve sistem saati kullanılmaz (kullanıcı kararı, 27.11.2026).
- **Karşılaştırmalar:** Kesindir. Örneğin yaş tam 86400 sn ise `OK`, `source_last_updated + 300` ise `OK` olur.
- **Gelecek değerler:** Gelecekteki değerler sessizce kabul edilmez; `ANOMALOUS` olur ve yaşları negatiftir.
- **Eşikler:** `config/settings.yaml` → `quality` ile aynıdır. Spark container'ında PyYAML olmadığı için `station_status.py` içinde sabit olarak da tanımlıdır; `tests/test_station_status.py` iki kaynağın eşitliğini doğrular.

Eşikler ayarlanabilir parametrelerdir. Varsayılan değerler:

| Parametre | Varsayılan |
| --- | --- |
| `min_valid_epoch` | `946684800` (2000-01-01T00:00:00Z) |
| `future_tolerance_sec` | `300` |
| `stale_after_sec` | `86400` (24 saat) |

26.11.2026 gözlemleri:
- Citi Bike'ta 38 istasyonun değeri 2000 öncesine düşüyor; en küçük değer `86400`. Bu kayıtlar `ANOMALOUS` olur.
- Citi Bike'ta 14, Bicing'de 4 istasyonun değeri 24 saatten eski. Bu kayıtlar `STALE` olur.

28.11.2026 gözlemleri (Gün 9 incelemesi; Citi Bike'ın 107 SS snapshot'ı, 269.533 satır):
- **Dağılım:** `OK` 261.811, `STALE` 3.450, `ANOMALOUS` **4.272**. Her snapshot'ta 38–40 `ANOMALOUS` satır var.
- **`ANOMALOUS` satırların hepsi aynı nedenden:** 40 istasyonda `last_reported_raw = 86400` (1970-01-02T00:00:00Z), yani 2000 öncesi. Gelecek tarihli ve negatif değer yok. Ayrıntı: 10.2.
- **Sınıflandırma doğru uygulanıyor:** Kalite sınıfı ve yaş ham değerlerden bağımsız olarak yeniden hesaplandı; uyuşmayan satır 0.
- **`STALE`:** 36 istasyon; yaş 24,8 saat ile 3.240 saat arasında.
- **`OK`:** Negatif yaş (tolerans içindeki gelecek değer) yok; yaş medyanı 59 sn.

docomo'da `OK` etiketi istasyon bazında güncellik anlamına gelmez (7. bölüm, kural 4). Kalite raporu bu notu her zaman gösterir.

### 8.3 Bilinen istasyon istisnaları

Bazı kalite problemleri genel bir kuralla değil, `(system_id, station_id)` anahtarıyla tanımlanan bir istisna listesiyle yönetilir. Bu liste sözleşmenin parçasıdır ve `config/settings.yaml` dosyasındaki `known_station_exceptions` alanında tutulur.

**v1.1 itibarıyla listede kayıt yoktur.** 26.11.2026'da Citi Bike ve Bicing'de `lat = 0` ve `lon = 0` taşıyan istasyon görülmedi.

**Listeye eklenen bir istasyon için kurallar:**
- **Ham veride korunur.** Station Information ve Station Status kayıtları kaynak değerleriyle, değiştirilmeden yazılır. Orijinal JSON yanıtlarında da kalır.
- **Kaydı silinmez.** Zorunlu alanları dolu ve koordinatları geçerli aralıktaysa reddedilmez.
- **Konum tabanlı analizlere dahil edilmez** (istisna kaydında belirtilmişse). Harita gösterimi, mesafe ve en yakın istasyon hesapları, mekânsal gruplama ve yoğunluk analizleri bu kapsamdadır.
- **Konum dışı analizlerde yeri değişmez.** Durum satırları korunur ve sistem toplamlarına normal şekilde girer.
- **Veri kalite raporunda gösterilir.** Raporda istasyonun güncel `name`, `lat`, `lon` ve `capacity` değerleri yer alır. Bu değerler değişirse istisna kaydı elle gözden geçirilir.

**Genel bir (0,0) kuralı yoktur.** Herhangi bir kaynakta `lat = 0` ve `lon = 0` taşıyan bir istasyon otomatik olarak geçersiz sayılmaz ve konum analizlerinden çıkarılmaz. Böyle bir durum kalite raporunda görünür. Listeye eklenmesi ancak inceleme sonrasında ve bu sözleşmenin güncellenmesiyle olur.

### 8.4 Veri kalite raporunun içeriği

Kalite raporu, her sistem ve her çekim dönemi için şunları gösterir:

1. Başarılı ve başarısız çekim sayısı, `error_message` dağılımı ve HTTP durum kodları.
2. Reddedilen kayıt sayısı ve ret nedeni.
3. `last_reported_quality` dağılımı (`OK` / `STALE` / `ANOMALOUS`) ve docomo notu.
4. `bikes + docks > capacity` ihlalleri. docomo'da bu sayı fiziksel kapasite ihlali olarak yorumlanmaz (10.2, 15.7). Raporda kaynak semantiği uyarısıyla nasıl gösterileceği 15.10/7'de karar bekliyor.
5. SI ile SS arasındaki istasyon kümesi farkları ve `si_matched = false` olan SS kayıtlarının sayısı.
6. `gbfs_version` uyarıları.
7. Bilinen istisnalar listesi ve her istisnanın güncel değerleri (8.3).

**Durum (28.11.2026):** Kalite raporu **henüz uygulanmadı**. 4. ve 5. maddelerin satır düzeyindeki verisi `station_status_si_asof` görünümünde (`capacity_exceeded`, `si_matched`) hazırdır (15. bölüm); bunları sayan kalıcı bir rapor yoktur.

---

## 9. Lisans ve kaynak gösterme

### 9.1 Kaynak bazında lisans koşulları

Citi Bike ve Bicing için yeniden dağıtım izni doğrulanmamıştır. Bu belge onları izinliymiş gibi göstermez. Citi Bike bilgileri 22.11.2026'da okunan politika metnine dayanır.

| Konu | Citi Bike | docomo bike share | Bicing |
| --- | --- | --- | --- |
| Lisans | Citi Bike Data Sharing Policy (Lyft Bikes and Scooters, LLC lisans sözleşmesi). Açık lisans değil. | Creative Commons Attribution 4.0 (CC BY 4.0) | **Doğrulanmadı** |
| Lisansın belirtildiği yer | [citibikenyc.com/data-sharing-policy](https://citibikenyc.com/data-sharing-policy). `system_information` içinde `license_url` yok (26.11.2026). | `system_information.license_url` = `https://creativecommons.org/licenses/by/4.0/deed.ja` (26.11.2026) ve [ODPT kaydı](https://ckan.odpt.org/dataset/c_bikeshare_gbfs-d-bikeshare) | `system_information` içinde lisans alanı yok (26.11.2026). MobilityData kataloğunda da lisans alanı yok (22.11.2026). |
| Doğrulama durumu (`license.status`) | `partially_verified`: metin okundu. Ancak GBFS gerçek zamanlı beslemesinin kapsandığı açıkça yazılmıyor ("certain Citi Bike system data"). §2(e)'deki "data mining or other extraction methods" yasağının periyodik okumayı kapsayıp kapsamadığı belirsiz. | `verified`: lisans doğrulandı. ODPT geliştirici kullanım koşulları (`developer.odpt.org/terms`) ve kaynak gösterme SSS'si JavaScript ile yüklendiği için okunamadı. | `unverified`: Open Data BCN veri seti ve koşul sayfaları otomatik isteklere HTTP 403 döndü. [BSM yasal uyarı sayfasında](https://bsmsa.cat/avis-legal-i-privacitat) veri yeniden kullanımına dair metin yok. Open Data BCN lisansının `publicbikesystem.net` beslemesini kapsayıp kapsamadığı bilinmiyor. |
| Kopyalama, analiz | "Any lawful purpose" izni var. Ticari olmayan analiz, rapor ve çalışmalarda kaynak materyal olarak kullanılabilir. | Serbest | Doğrulanmadı |
| Yeniden dağıtım | Veri "stand-alone dataset" olarak yayımlanamaz, dağıtılamaz, satılamaz (§2(b)). | Serbest, koşullara uyulursa | Doğrulanmadı. İzinli kabul edilmez. |
| Ticari kullanım | Yukarıdaki istisna yalnızca ticari olmayan yayınlar için | CC BY 4.0 izin veriyor. ODPT'ye özgü ek kısıt olup olmadığı doğrulanmadı. | Doğrulanmadı |
| Kaynak gösterme | Metinde zorunluluk bulunmadı. Proje yine de 9.2 metnini kullanır. | Zorunlu: sağlayıcı adı, lisans bağlantısı ve yapılan değişikliklerin belirtilmesi | Doğrulanmadı. Proje yine de 9.2 metnini kullanır. |
| Özel kısıtlar | CITI BIKE markası ve logosu izinsiz kullanılamaz. Onay veya sponsorluk ima edilemez. Veri müşteri bilgileriyle ilişkilendirilemez. Sözleşme her an feshedilebilir; New York hukuku uygulanır. | Kaynak gösterme, lisans verenin onayı varmış izlenimi yaratmamalı (CC BY 4.0). | Bilinmiyor |

### 9.2 Kaynak gösterme metinleri

Bu üç metin, verinin gösterildiği her çıktıda yer alır: dashboard, grafik, rapor ve sunum. Metinler `config/sources.yaml` içindeki `license.attribution` alanlarıyla aynıdır.

| Kaynak | Metin |
| --- | --- |
| Citi Bike | Veri kaynağı: Citi Bike (Lyft Bikes and Scooters, LLC), GBFS 2.3 – https://citibikenyc.com/data-sharing-policy . Veri UTC'ye dönüştürülmüş ve yeniden biçimlendirilmiştir. |
| docomo | 「株式会社ドコモ・バイクシェア / 公共交通オープンデータ協議会」 (DOCOMO BIKESHARE, INC. / Association for Open Data of Public Transportation), CC BY 4.0 – https://creativecommons.org/licenses/by/4.0/ . Veri UTC'ye dönüştürülmüş ve yeniden biçimlendirilmiştir. |
| Bicing | Veri kaynağı: Bicing (Barcelona), GBFS 2.3 – https://barcelona.publicbikesystem.net/customer/gbfs/v2/gbfs.json . Veri UTC'ye dönüştürülmüş ve yeniden biçimlendirilmiştir. |

**Notlar:**
- docomo metni, ODPT katalog kaydındaki sağlayıcı adını kullanır. ODPT SSS'sindeki kesin biçim doğrulanmadı.
- Citi Bike ve Bicing metinleri lisansın şart koştuğu metinler değildir; proje tarafından seçilmiştir. Kaynak gösterilmesi, yeniden dağıtım izninin varlığı anlamına gelmez.

### 9.3 Ham verilerin kullanım ve yayımlanma koşulları

| Kullanım | Citi Bike | docomo | Bicing |
| --- | --- | --- | --- |
| Periyodik otomatik toplama | Proje kararıyla yapılır. Lisansın periyodik okumayı kapsadığı doğrulanmadı (§2(e)). | İzinli (lisansta yasak yok; ODPT koşulları doğrulanmadı) | Proje kararıyla yapılır. Lisans doğrulanmadı. |
| Yerel depolama, işleme, tarihsel analiz | Proje ortamında, yerel | İzinli | Proje ortamında, yerel. Lisans doğrulanmadı. |
| Türetilmiş çıktılar (grafik, dashboard, rapor) | Ticari olmayan analiz ve raporlarda kaynak materyal olarak kullanım metinde yer alıyor; 9.2 metniyle | İzinli; 9.2 metniyle | Ders projesi çıktılarında 9.2 metniyle gösterilir. Bunun lisansla izinli olduğu doğrulanmış sayılmaz. |
| Ham kayıtları herkese açık yayımlama | **Yayımlanmaz.** Stand-alone dataset olarak yayımlama yasak (§2(b)). | **Yayımlanmaz.** Lisans izin veriyor, ancak ODPT kullanım koşulları doğrulanmadı. | **Yayımlanmaz.** Lisans doğrulanmadı. |
| `raw_data_public` | `false` | `false` | `false` |
| Logo ve marka kullanımı | Kullanılmaz; sistem adı yalnızca metin olarak yazılır. Onay ima edilemez. | Kullanılmaz; sistem adı yalnızca metin olarak yazılır. | Kullanılmaz; sistem adı yalnızca metin olarak yazılır. |

**Varsayılan uygulama:** Ham kayıtlar proje ortamında yerel olarak tutulur. Herkese açık bir depoya konmaz. Bu kural ancak ilgili kaynağın lisansı doğrulandıktan ve bu sözleşme güncellendikten sonra değişebilir.

### 9.4 Ham veri saklama (`data/raw`)

- `data/raw` klasöründe API'den alınan orijinal JSON yanıtları saklanır. Yanıt gövdesi değiştirilmez; yalnızca HTTP aktarım sıkıştırması (gzip) açılmış olarak yazılır.
- Her ham yanıt, `collection_id` ile kendi Collection Metadata kaydına bağlanır. Aşağıdaki metadata korunur:
  - kaynak (`system_id`)
  - endpoint (`feed_name`, `feed_url`)
  - toplama zamanı (`collected_at`)
  - HTTP durum kodu (`http_status`)
- **Dosya düzeni:** Her HTTP çekimi için iki dosya:
  - `data/raw/{system_id}/{feed_name}/{YYYYMMDDTHHMMSSffffffZ}_{collection_id}.json`: yanıt gövdesi
  - aynı adın `.meta.json` uzantılısı: metadata

  Dosya adındaki zaman `collected_at` (UTC) değeridir. Var olan bir dosyanın üzerine yazılmaz.
- **Metadata dosyasının bölümleri:**
  - `collection_metadata`: 5. bölümdeki 12 alan
  - `raw_file`: `path` (`data/raw`'a göre göreli), `bytes`, `sha256`
  - `fetch`: `attempts`, `duration_ms`, `warnings`
  - `kafka_delivery`: 11.2

  İlk üç bölüm yazıldıktan sonra değiştirilmez. Sonradan yalnızca `kafka_delivery` güncellenir.
- **Yazım:** Atomiktir. Önce geçici dosyaya yazılır, `fsync` yapılır, sonra `os.replace` ile yerine taşınır. Metadata gövdeden sonra yazılır; bir çekimin kaydı ancak `.meta.json` dosyası varsa tamamdır.
- **Başarısız çekimler:** Bağlantı hatası, zaman aşımı, HTTP hata durumu, geçersiz JSON veya GBFS zarfı olmayan yanıt durumlarında gövde dosyası oluşmaz. Yalnızca metadata dosyası yazılır: `error_message` dolu, `raw_file: null`, `kafka_delivery: null` (5. bölüm).
- Ham veri dosyaları Git deposuna eklenmez (`.gitignore`: `data/raw/*`).
- Üç kaynak için de `raw_data_public: false` geçerlidir (9.3).
- Saklama süresi ve sıkıştırma: 11.5.

---

## 10. Teknik uyumluluk ve istisnalar

### 10.1 Kaynaklar arası ortak konular

| # | Konu | Kural |
| --- | --- | --- |
| 1 | `station_id` biçimleri farklı: Citi Bike UUID, docomo ve Bicing sayısal metin. docomo ile Bicing arasında çakışma olabilir. | Anahtar her zaman `(system_id, station_id)`'dir. |
| 2 | Her çekimde sürüm değişebilir. | Yanıttaki `version` her çekimde kontrol edilir; `2.3` dışında bir değer uyarı üretir. |
| 3 | İstasyon kümesi zamanla değişiyor (docomo: 22.11.2026'da 11 dakikada 1.940'tan 1.937'ye; 26.11.2026'da 1.935 ile 1.936 arasında gidip geldi; Bicing: 26.11.2026'da 542, sonra 543; 1. bölümdeki not). | Station Information 86400 sn'de bir yenilenir. Karşılığı olmayan satırlar silinmez, işaretlenir (2. bölüm, SI–SS eşleştirme kuralı). |
| 4 | Geçici ağ hataları ve yavaş yanıtlar | Çekim içinde sınırlı retry yapılır. Yalnızca zaman aşımı, bağlantı hatası, yarıda kesilen yanıt ve HTTP 429/502/503/504 için, toplam en fazla 3 deneme. Bekleme `1 × 2^(deneme−1)` sn; `Retry-After` dikkate alınır, en fazla 30 sn. Diğer HTTP durumları ve geçersiz JSON tekrar denenmez. Başarısız çekim `error_message` ile Collection Metadata'ya yazılır ve sonraki döngüde tekrar denenir. gzip kabul edilir. Bağlantı zaman aşımı 5 sn, okuma zaman aşımı 15 sn. Değerler `config/settings.yaml` → `http` bölümündedir. |
| 5 | İstasyon adları beslemede geldiği dildedir (docomo'da Japonca). | Adlar çevrilmez. |
| 6 | Proje `system_id` değerleri beslemedeki `system_id` değerlerinden farklı (1. bölüm). | Ortak şemada her zaman proje `system_id` değeri kullanılır. |

### 10.2 Kaynağa özgü istisnalar

| Kaynak | Konu | Kural |
| --- | --- | --- |
| Citi Bike | `gbfs.json` adresi `gbfs.citibikenyc.com`, SI ve SS adresleri `gbfs.lyft.com` alan adında. | İki alan adı da 1. bölümdeki gibi kullanılır. |
| Citi Bike | 22.11.2026'da bir kez TCP bağlantı sıfırlaması oldu (curl hata 35); tekrar denemede HTTP 200 döndü. | 10.1, kural 4 |
| Citi Bike | Yanıtlar büyük: SI ~0,8 MB, SS ~1,1 MB (22.11.2026). | gzip kabul edilir; okuma zaman aşımı 15 sn. |
| Citi Bike | `is_installed`, `is_renting` ve `is_returning` alanları tamsayı `1/0` olarak geliyor (26.11.2026). | BOOLEAN'a çevrilir (6.2, kural 5). |
| Citi Bike | `last_reported` 2000 öncesine düşen istasyonlar: 26.11.2026'da 38, **28.11.2026'da 40**. Ayrıntı: aşağıdaki "Citi Bike `last_reported = 86400`" notu. | `ANOMALOUS` olarak işaretlenir. NULL yapılmaz, satır silinmez veya düzeltilmez (6.2, kural 8; 8.2). |
| Citi Bike | `capacity_exceeded = true` olan 343 satır (28.11.2026). `capacity`, GBFS 2.3'teki fiziksel kapasite anlamıyla uyumlu davranıyor. Ayrıntı: aşağıdaki "Citi Bike `capacity`" notu. | Kontrol korunur ve fiziksel kapasite tutarlılığı olarak yorumlanır (15.7). |
| Citi Bike | 25 istasyonda `capacity = 0` (26.11.2026) | NULL'a çevrilmez (6.2, kural 4). |
| Citi Bike | `station_id` UUID biçiminde | STRING olarak saklanır (6.2, kural 7). |
| Citi Bike | Beslemede `en`, `fr` ve `es` dilleri var. | Yalnızca `en` adresleri kullanılır. |
| docomo | `gbfs.json` yanıtı yaklaşık 5 sn sürdü (22.11.2026). SS yanıtı 26.11.2026'da 4,4 sn sürdü. | Okuma zaman aşımı 15 sn. Yavaş yanıt hata sayılmaz. |
| docomo | `last_reported` her istasyonda `last_updated` ile aynı (22.11 ve 26.11.2026). | Bayatlık analizinde kullanılmaz (7. bölüm, kural 4). |
| docomo | Üç boolean alan bütün istasyonlarda `true` (22.11 ve 26.11.2026). Gerçek durumu yansıtıp yansıtmadıkları doğrulanamadı. | Bu alanlar saklanır. Kalite raporunda not düşülür. |
| docomo | 50 istasyonda `capacity = 0` (22.11.2026) | NULL'a çevrilmez (6.2, kural 4). |
| docomo | `capacity`, SI dosyasının üretildiği andaki `num_bikes_available + num_docks_available` toplamına eşit ölçüldü ve sık değişiyor (28.11.2026). GBFS 2.3'teki fiziksel kapasite anlamıyla uyuşmuyor; sağlayıcı semantiği doğrulanmadı. Ayrıntı: aşağıdaki "docomo `capacity`" notu. | Değer olduğu gibi saklanır; `capacity_exceeded` hesaplaması değişmez. docomo'da `capacity_exceeded = true` **fiziksel kapasite ihlali olarak yorumlanamaz** (15.7). |
| docomo | Beslemede yalnızca `ja` dili var; `en` beslemesi yok. | `language = ja`. Adresler dil kodu içermez. |
| Bicing | Varsayılan sürüm 3.0 (`/v3.0/`). 2.3 beslemesi `/v2/` yolunda. | Yalnızca 1. bölümdeki `/v2/` adresleri kullanılır. |
| Bicing | SI ve SS adreslerinde `.json` uzantısı yok. | Adresler aynen kullanılır. |
| Bicing | `ttl = 0` (26.11.2026) | Ortak çekim aralığı geçerlidir (7. bölüm, kural 2). |
| Bicing | `system_information._station_count` = 536, `stations` dizisi = 542 (26.11.2026, v1.1 kontrolü). Aynı gün 19:16–19:44Z arasındaki 6 SI çekiminde `stations` = 543; `system_information` bu çekimlerde toplanmadığı için `_station_count` yeniden ölçülmedi. | İstasyon sayısı `stations` dizisinden hesaplanır (8.1). |
| Bicing | 2 istasyonda `capacity = 0` (26.11.2026) | NULL'a çevrilmez. |
| Bicing | `_` ile başlayan standart dışı alanlar (`_bluetooth_id`, `_ride_code_support`) ve diğer ek alanlar | Ortak şemaya alınmaz (6.2, kural 10). |
| Bicing | Beslemede `en`, `fr`, `ca`, `nl` ve `es` dilleri var. | Yalnızca `en` adresleri kullanılır. |

Aşağıdaki üç not, Gün 9'daki salt okunur incelemelerin (28.11.2026) sonuçlarıdır. İnceleme verisi: docomo'nun 5 SI ve 81 SS snapshot'ı, Citi Bike'ın 4 SI ve 107 SS snapshot'ı ile bunların ham JSON dosyaları. Ham mesaj sayısı snapshot sayısından fazladır: docomo'da 7 SI ve 109 SS mesajı, Citi Bike'ta 6 SI ve 109 SS mesajı var. Aynı içerikli mükerrer mesajlar işlenmiş katmanda tek snapshot olarak tutulur (13.5, 14.5). Her notta ölçülen davranış, doğrulanmayan yorum ve geçerli kural ayrı yazılmıştır. Bu notlar hiçbir hesaplama kuralını, eşiği veya kodu değiştirmez.

**docomo `capacity`**

*Ölçülen:*
- **Aynı andaki toplamla eşitlik.** 5 SI snapshot'ının her biri, aynı turda toplanan SS ile karşılaştırıldı (SI yaşı 1 dakikadan az). `capacity = num_bikes_available + num_docks_available` eşitliği **9.675 / 9.675 satırda** (%100) tutuyor. 28.11.2026 ham SI dosyasında da 1.933 / 1.933 istasyonda tutuyor. Aynı ölçümde Citi Bike ve Bicing'de bu eşitlik satırların yalnızca küçük bir kısmında görülür (yaklaşık %11–14).
- **Değer sık değişiyor.** `capacity` 14 dakikada 97–100 istasyonda, 40 saatte 1.073 istasyonda değişti; değişim 43'e kadar çıkıyor. 26.11.2026'da da benzer davranış görülmüştü (13.9).
- **Aşım SI'nın yaşıyla artıyor.** `capacity_exceeded = true` 156.642 docomo SS satırının 28.269'unda (893 istasyon; aşım çoğunlukla 1–3, en fazla 38). Eşleşen SI'nın yaşına göre oran: 1 dakikadan az %0; 1–10 dk %5,5; 10–60 dk %15,0; 3 saat ve üzeri yaklaşık %21,6. Sapma iki yönde de oluşuyor; `capacity_exceeded` yalnızca artış yönünü gösterir.
- **Boru hattı hatası yok.** Ham JSON değerleri işlenmiş değerlerle aynı; ASOF eşleştirmesi doğru (gelecekteki SI ile eşleşme 0).
- **Ek alan yok.** docomo SI'da kapasite yorumunu değiştirebilecek `is_virtual_station`, `is_valet_station` veya `vehicle_capacity` alanları yok. SS'te `num_bikes_disabled` ve `num_docks_disabled` yok.

*Doğrulanmayan:* docomo'nun veya ODPT'nin alan tanımı okunmadı. "docomo `capacity` değerini besleme üretildiği andaki `bikes + docks` toplamı olarak hesaplıyor" ifadesi veriden çıkarılmış bir yorumdur; resmi API tanımı değildir. Ölçümler, alanın GBFS 2.3'teki "istasyondaki kurulu yuvaların tamamı" anlamıyla uyuşmadığına işaret ediyor.

*Kural:*
- `capacity` değiştirilmeden saklanır. Türetilmiş bir kapasite değeri üretilmez (6.2, kural 1).
- `capacity_exceeded` docomo için de 15.7'deki gibi hesaplanır. Kaldırılmaz ve NULL yapılmaz.
- docomo'da `capacity_exceeded = true` **fiziksel kapasite ihlali olarak yorumlanamaz.** Ölçüme göre yalnızca `bikes + docks` toplamının eşleşen SI'dan bu yana arttığını gösterir. docomo `capacity` değerini fiziksel kapasite olarak kullanan her analiz bu notu dikkate almalıdır.
- Raporlarda kaynak semantiği uyarısıyla nasıl gösterileceği açık konudur (15.10/7).

**Citi Bike `last_reported = 86400`**

*Ölçülen:*
- **Kapsam.** 40 istasyon, 4.272 satır. 38 istasyon 107 snapshot'ın hepsinde bu değeri taşıyor. Kalan 2 istasyon (`50575cba-95ac-4134-9da1-3eec8253afc4`, `66dd9213-0aca-11e7-82f6-3863bb44ef7c`) yalnızca 28.11.2026 snapshot'larında, ama o günün 103 snapshot'ının hepsinde. Bu iki istasyon 26.11.2026'da da kurulu değildi, ama o günkü ham kayıtlarda gerçek, eski bir `last_reported` değeri vardı.
- **Değer.** `last_reported_raw = 86400`, yani 1970-01-02T00:00:00Z. 2000 öncesi olduğu için `ANOMALOUS` (8.2).
- **Alan değerleri.** Bu satırların hepsinde `is_installed`, `is_renting` ve `is_returning` false; `num_bikes_available` ve `num_docks_available` 0. Ham veride `num_bikes_disabled` ve `num_docks_disabled` de 0.
- **SI.** 40 istasyonun hepsi SI'da var; 23'ünün `capacity` değeri 0.
- **Ham ile işlenmiş aynı.** Ham veride 4.348 satır var. Fark, aynı içerikli iki mükerrer çekimden geliyor; bunlar işlenmiş katmanda birer snapshot olarak tutulur (14.5).
- **Kural her kurulu olmayan istasyona uymuyor.** Kurulu olmayan 6 istasyon daha gerçek ama eski bir `last_reported` taşıyor ve `STALE` olarak görünüyor (436 satır). `OK` satırlarında `is_installed = false` yok.

*Doğrulanmayan:* Kaynağın bu değeri neden kullandığı sağlayıcı dokümanıyla doğrulanmadı. Değerin kurulu olmayan istasyonlar için kullanılan bir yer tutucu olduğu, veriden çıkarılmış bir yorumdur.

*Kural:* 8.2 değişmez. Satırlar `ANOMALOUS` olarak işaretlenir. `last_reported` NULL yapılmaz, satırlar silinmez veya düzeltilmez. İstasyonlar 8.3'teki istisna listesine eklenmedi. Kalite raporunda ayrı bir alt grup olarak gösterilmeleri açık konudur (14.10/6).

**Citi Bike `capacity`**

*Ölçülen:*
- **Kapsam.** `capacity_exceeded = true` 269.533 satırın 343'ünde (26.11.2026: 2, 28.11.2026: 341); NULL 0. Aşım büyüklüğü 1 olan satır 286, 2 olan 54, 3 olan 3. 152 istasyonda görülüyor; hiçbirinde sürekli değil.
- **Öne çıkan istasyon.** W 54 St & 6 Ave (`1791472201147965920`) 107 snapshot'ın 71'inde aşıyor. `capacity` 4 SI snapshot'ının hepsinde 63; bu snapshot'ları oluşturan 6 ham SI mesajının hepsinde de 63. 109 ham SS çekiminde `bikes + docks` 61–66; `num_docks_disabled` her çekimde 0; `num_bikes_disabled` 100 çekimde 0, 9 çekimde 1. Kalan 151 istasyon toplam 272 satır; her biri en fazla 10 snapshot'ta aşıyor.
- **Aşım anındaki durum.** İstasyon dolu değil: `num_docks_available = 0` olan aşım satırı 0. 343 satırın 330'unda e-bisiklet var. `capacity = 0` olan aşım satırı yok.
- **`capacity` sabit.** 4 SI snapshot'ı arasındaki 7.557 ardışık karşılaştırmada (3 geçiş × 2.519 istasyon) yalnızca 7 değişim var; değişim en fazla 1.
- **GBFS anlamıyla uyumlu.** Aynı turda (SI yaşı 1 dakikadan az, 12.595 satır) `bikes + docks + num_bikes_disabled + num_docks_disabled` toplamı, `capacity`'ye 8.614 satırda eşit, 3.824 satırda küçük, 157 satırda büyük. Bu, GBFS 2.3 tanımıyla (kurulu yuvaların tamamı, dolu ve boş) uyumlu.
- **SI yaşıyla zayıf ilişki.** Eşleşen SI'nın yaşına göre aşım oranı: 1 dakikadan az %0,04; 1–10 dk %0,04; 10–60 dk %0,05; 1–3 saat %0,07; 3 saat ve üzeri %0,17. Taze SI ile de aşım oluşuyor.
- **Ham ile işlenmiş aynı:** 343 / 343.

*Doğrulanmayan:* Küçük aşımların nedeni belirlenemedi. Yayımlanan `capacity` gerçek yuva sayısından düşük olabilir ya da e-bisikletler yuva dışında istasyona bağlanıyor olabilir.

*Kural:* 15.7 değişmez. Citi Bike için `capacity_exceeded` korunur ve fiziksel kapasite tutarlılığının işareti olarak yorumlanır.

### 10.3 Projeden çıkarılan kaynaklar (tarihçe)

| Kaynak | Sürüm | Çıkarılma nedeni | Sözleşmede kalan iz |
| --- | --- | --- | --- |
| Oslo Bysykkel (Norveç) | v1.1 | Proje kaynakları Citi Bike, docomo ve Bicing olarak kesinleşti (26.11.2026). | Yok. `Client-Identifier` başlığı kaldırıldı. |
| Vélo'v (Fransa, Lyon) | v1.1 | Aynı karar | `station_id = "2"` istisnası kaldırıldı; 8.3'teki istisna mekanizması genel kural olarak kalır. |

Citi Bike ve Bicing v1.0'da lisans belirsizliği nedeniyle çıkarılmıştı; v1.1'de proje kararıyla yeniden eklendi. v1.0'daki lisans çekinceleri çözülmedi ve 9. bölümde açık konu olarak duruyor.

### 10.4 Giderilen çelişkiler

v1.0'da giderilen çelişkiler [v1.0 arşivinin](GBFS_Nihai_Veri_Sozlesmesi_v1.0.md) 10.4 bölümündedir. O kararlar v1.1'in metnine işlenmiş durumdadır (`last_reported` NULL yapılmaz, boş metin eksik sayılmaz, genel (0,0) kuralı yoktur, `http_status` ve `gbfs_version` opsiyoneldir).

v1.1'de giderilenler:

| # | v1.0 durumu | v1.1 kararı |
| --- | --- | --- |
| 1 | 1. bölüm "Citi Bike ve Bicing proje kaynağı değildir" diyordu. | Kaynaklar Citi Bike, docomo ve Bicing. Oslo ve Vélo'v çıkarıldı. |
| 2 | "Üç kaynakta da `station_id` sayısal görünümlü metin" deniyordu. Citi Bike'ın kimlikleri UUID. | Açıklama düzeltildi; anahtar kuralı değişmedi. |
| 3 | "Mevcut üç kaynak da gerçek `true/false` gönderiyor" deniyordu. Citi Bike `1/0` gönderiyor. | `1/0` kuralı artık mevcut bir kaynak için kullanılıyor (6.2, kural 5). |
| 4 | "Ham JSON yanıtları saklanıyorsa" deniyordu; saklanıp saklanmayacağı açık değildi. | Orijinal JSON yanıtları `data/raw` klasöründe saklanır (9.4). |
| 5 | SI–SS eşleştirmesi için zaman kuralı yoktu. | 2. bölümdeki eşleştirme kuralı eklendi. |
| 6 | `station_information` çekim aralığı ve HTTP zaman aşımı sayısal olarak belirlenmemişti. | SI 86400 sn; bağlantı 5 sn, okuma 15 sn. |
| 7 | Proje talimatında docomo dili `en` olarak verildi; beslemede yalnızca `ja` var. | Kullanıcı onayıyla `ja` (26.11.2026). |

v1.2'de giderilenler:

| # | v1.1 durumu | v1.2 kararı |
| --- | --- | --- |
| 1 | 9.4: dosya adlandırma ve klasör düzeni "açık konu" idi. | Uygulanan düzen belgelendi (9.4). |
| 2 | 9.4: gövde dosyası yalnızca "bağlantı kurulamayan" çekimlerde oluşmuyordu. Uygulama ise hiçbir başarısız çekimin gövdesini saklamıyor. | Metin uygulamaya göre düzeltildi: hiçbir başarısız çekimin gövdesi saklanmaz (9.4). |
| 3 | 10.1 (kural 4): yalnızca "sonraki döngüde tekrar denenir" deniyordu. Uygulamada çekim içi sınırlı retry de var. | Retry kuralları ve yapılandırma anahtarları yazıldı (10.1). |
| 4 | Kafka mesaj modeli ve teslimat takibi sözleşmede yoktu. | 11. bölüm eklendi. |

---

## 11. Kafka mesaj modeli ve teslimat

Collector her başarılı çekimi önce diske yazar (9.4), ardından Kafka'ya gönderir. Teslimat sonucu aynı çekimin `.meta.json` dosyasına kaydedilir. Kafka tek broker'lı, KRaft modunda çalışır (`docker-compose.yml`). Bağlantı adresleri:
- Windows host'tan `localhost:9092`
- Docker ağından `kafka:29092`

Bağlantı bilgisi `.env` dosyasından, diğer değerler `config/settings.yaml` → `kafka` bölümünden okunur.

### 11.1 Mesaj modeli

Her başarılı çekim bir Kafka mesajıdır. Başarısız çekimler Kafka'ya gönderilmez.

| Öğe | Değer |
| --- | --- |
| Topic | `station_information` → `gbfs.station_information.raw`; `station_status` → `gbfs.station_status.raw` |
| Key | `system_id` (UTF-8): `citi_bike`, `docomo_tokyo`, `bicing`. Aynı sistemin mesajları aynı partition'a gider. |
| Value | API'nin orijinal JSON gövdesi. `data/raw` altındaki `.json` dosyasıyla bayt bayt aynıdır. |
| Timestamp | `collected_at`, milisaniye olarak (producer tarafından verilir). Topic zaman damgası türü `CreateTime`; broker'ın yazma anı mesajda bulunmaz. |
| Header'lar | UTF-8 metin: `collection_id`, `system_id`, `feed_name`, `feed_url`, `gbfs_version`, `language`, `collected_at`, `http_status`, `source_last_updated`, `ttl`, `record_count` (5. bölümdeki anlamlarıyla), `raw_file` (`raw_file.path`) ve `content_sha256` (value'nun SHA-256'sı). Değeri boş olan alan header olarak eklenmez. `error_message` gönderilmez. Zamanlar ISO 8601 UTC ve mikrosaniye biçimindedir (`2026-11-26T19:16:58.341472Z`). Sayılar ondalık metindir. |
| Sıkıştırma | Producer'da `gzip`. Broker `compression.type=producer` olduğu için mesajlar gzip ile saklanır. |
| Mesaj boyutu | Producer `message.max.bytes` = 5.242.880 bayt (5 MiB, sıkıştırmasız tek mesaj). Citi Bike SS yanıtı ~1,08 MB olduğu için librdkafka varsayılanı (1.000.000 bayt) yetmez. Broker sınırı (1.048.588 bayt) sıkıştırılmış batch'e uygulanır. |
| Producer onayı | `acks=all`, `enable.idempotence=true`, `delivery.timeout.ms=30000` |
| Partition ve replikasyon | Her topic 1 partition ve replikasyon faktörü 1 (tek broker). |
| Topic oluşturma | Producer başlarken eksik topic'leri `topic_partitions`, `topic_replication_factor` ve `retention.ms` değerleriyle oluşturur. Var olan topic'lere dokunmaz. |

**Spark ve diğer tüketiciler için:** Value JSON metindir (`CAST(value AS STRING)`). Header'lara erişmek için tüketicide header okumanın açılması gerekir; Spark'ta bu `includeHeaders` seçeneğidir.

### 11.2 `kafka_delivery` metadata bölümü

`.meta.json` dosyasının dördüncü bölümüdür. Başarısız API çekimlerinde değeri `null` olur. Başarılı çekimde dosya ilk yazılırken `status: pending`, `attempts: 0` ile oluşur. Bu, `--no-kafka` ile yapılan çalışmalarda da geçerlidir.

| Alan | Tip | Anlamı | `null` olduğu durumlar |
| --- | --- | --- | --- |
| `status` | STRING | `pending`: henüz gönderilmedi veya sonucu kesinleşmedi. `delivered`: broker teslimi onayladı (`acks=all`). `failed`: son gönderim veya bütünlük kontrolü başarısız oldu; replay ile yeniden denenebilir. | Hiçbir zaman |
| `topic` | STRING | Son gönderimde kullanılan topic | Kayıt `--no-kafka` ile yazıldı ve hiç gönderilmedi. Replay bu durumda `settings.yaml`'daki topic'i kullanır. |
| `attempts` | INTEGER | Gönderim denemesi sayısı. Kafka'ya ulaşılamadığı için yapılamayan gönderim de sayılır; bütünlük hatası sayılmaz. | Geçmiş değeri bilinmeyen backfill kaydı olabilir (uygulama `null`'ı 0 kabul eder). 26.11.2026 itibarıyla böyle kayıt yok. |
| `last_attempt_at` | TIMESTAMP (UTC) | Son gönderimin kuyruğa verildiği an (toplayıcının saati) | Hiç denenmedi veya backfill'de kesin olarak bilinmiyor |
| `delivered_at` | TIMESTAMP (UTC) | Teslim onayının producer'a ulaştığı an (toplayıcının saati; broker zamanı değil) | `status` `delivered` değil, veya backfill'de bilinmiyor |
| `partition` | INTEGER | Teslim edilen mesajın partition'ı | `status` `delivered` değil |
| `offset` | BIGINT | Teslim edilen mesajın offset'i | `status` `delivered` değil |
| `error_message` | STRING | Son hatanın kısa metni. Önekler: `kafka_unavailable`, `delivery_error`, `delivery_timeout`, `produce_error`, `integrity_error`, `kafka_result_missing`, `flush_error`. | Teslim edildi veya hiç hata olmadı |
| `backfill` | OBJECT | Yalnızca 11.4'teki işlemle durumlandırılmış kayıtlarda bulunur. Sonraki replay'lerde korunur. | Alan yok: kayıt normal akışla oluştu |

**Durum geçişleri:**

| Olay | Sonuç |
| --- | --- |
| Başarılı çekim diske yazılır | `pending`, `attempts: 0` |
| Broker teslimi onaylar | `delivered`: `attempts` +1; `last_attempt_at`, `delivered_at`, `partition` ve `offset` doldurulur; `error_message: null` |
| Teslim hatası, onay zaman aşımı veya Kafka'ya ulaşılamaması | `failed`: `attempts` +1; `last_attempt_at` ve `error_message` doldurulur; `delivered_at`, `partition` ve `offset` `null` |
| Replay'de ham dosya doğrulanamaz | `failed`, `error_message: integrity_error: …`. Mesaj gönderilmez; `attempts` değişmez. |
| Metadata güncellemesi yazılamaz | Dosya önceki hâliyle kalır ve hata loglanır. Kayıt replay ile yeniden gönderilebilir. |

### 11.3 Teslimat ve replay

1. Başarılı çekim önce diske yazılır: gövde, metadata ve `kafka_delivery: pending`.
2. Ardından Kafka'ya gönderilir. Teslim sonuçları çalışmanın sonunda toplanır ve her kaydın `kafka_delivery` bölümüne atomik olarak yazılır.
3. Kafka'ya ulaşılamazsa çekimler yine diske yazılır; kayıtlar `failed` (`kafka_unavailable`) olur. Collector'ın çıkış kodu, bütün çekimler ve gönderimler başarılıysa 0, en az biri başarısızsa 1, yapılandırma hatasında 2'dir. `--no-kafka` seçeneğiyle Kafka'ya hiç bağlanılmaz ve kayıtlar `pending` kalır.
4. **Replay** (`python -m src.kafka.replay`) açıkça çalıştırılan tek seferlik bir komuttur. Sürekli çalışmada Collector Service, aynı replay mekanizmasını otomatik olarak da çalıştırır (11.6).
   - Yalnızca `raw_file` dolu ve `kafka_delivery.status` `pending` veya `failed` olan kayıtları gönderir.
   - Son `--min-age-sec` saniye (varsayılan 60) içinde oluşmuş ya da denenmiş `pending` kayıtları atlar. Böylece collector'ın o anda gönderdiği kayıtlar ikinci kez gönderilmez.
   - `--dry-run` yalnızca listeler; Kafka'ya bağlanmaz, dosya değiştirmez. `--batch-size` (varsayılan 100) bir flush'ta gönderilecek en fazla mesaj sayısıdır.
5. Replay göndermeden önce ham dosyanın varlığını, `data/raw` içinde olduğunu, bayt sayısını ve SHA-256'sını `raw_file` ile doğrular. Uyuşmazlıkta mesaj gönderilmez.
6. Replay mesajı ilk gönderimle aynı girdilerden üretir: kayıtlı topic, key, timestamp, header'lar ve value. `collection_id` değişmez. Ham JSON dosyası değiştirilmez; yalnızca `kafka_delivery` güncellenir.
7. Replay'in çıkış kodu, gönderilecek kayıt yoksa veya hepsi teslim edildiyse 0, en az bir kayıt teslim edilemediyse veya bütünlük hatası verdiyse 1, yapılandırma hatasında 2'dir. Replay `logs/replay.log`, collector `logs/collector.log` dosyasına yazar.

**Teslim garantisi en az bir kezdir (at-least-once).** Tam olarak bir kez teslim garanti edilmez. Broker'a ulaşıp onayı alınamayan bir mesaj replay ile ikinci kez yazılabilir. `enable.idempotence` yalnızca tek bir producer oturumu içindeki tekrarları önler. **Tüketiciler mükerrer kayıtları `collection_id` header'ıyla ayıklamalıdır**; `content_sha256` ek bir kontrol olarak kullanılabilir. Raw Message Layer mükerrerleri korur; ayıklama işlenmiş katmanlarda yapılır (12.8). Replay ile gönderilen eski kayıtlar offset sırasında daha geç yer alır. Zaman sıralaması offset'e göre değil, `collected_at`'e göre yapılmalıdır.

### 11.4 Eski kayıtların durumlandırılması (backfill)

`kafka_delivery` bölümünden önce yazılmış 17 başarılı çekim kaydı, 26.11.2026'da kullanıcı onayıyla tek seferlik bir işlemle durumlandırıldı. Bu, sürekli çalışan bir mekanizma değildir.

- **Yöntem** (`backfill.method: kafka_collection_id_scan`): İki topic'teki bütün mesajlar salt okunur bir tüketiciyle tarandı ve `collection_id` header'larıyla eşleştirildi. Tek eşleşmede value ve `content_sha256` diskteki dosyayla karşılaştırıldı. Birden fazla eşleşme olsaydı kayıt değiştirilmeyecekti; böyle kayıt çıkmadı.
- **Sonuç:**
  - 6 kayıt `delivered`: Kafka'daki gerçek topic, partition ve offset; `attempts: 1`, kullanıcı kararıyla ve `collector.log` kanıtıyla.
  - 11 kayıt `pending`: 6'sı hiç denenmemiş (`attempts: 0`); 5'inin `collector.log` kayıtlarında birer `kafka_unavailable` denemesi var (`attempts: 1`).
- **Bilinmeyen değerler tahmin edilmedi.**
  - `delivered_at` hiçbir kayıtta bilinmiyor, çünkü topic zaman damgası `CreateTime`; değeri `null`.
  - Kesin olarak bilinmeyen `last_attempt_at` değerleri de `null` bırakıldı.
  - Bu alanlar `backfill.unknown_fields` listesinde yazılıdır.
  - Log'dan çıkarılan yaklaşık deneme zamanı yalnızca `backfill.last_attempt_at_estimate` alanında, dayanağıyla (`last_attempt_at_basis`) birlikte durur.
- **`backfill` nesnesi:** `method`, `performed_at` (UTC), `unknown_fields`, `evidence` (Kafka ve log kanıtı) ve uygun olduğunda `last_attempt_at_estimate` ile `last_attempt_at_basis`.
- **Değişmeyenler:** `collection_metadata`, `raw_file`, `fetch` ve ham JSON dosyaları değiştirilmedi. Kafka'ya mesaj gönderilmedi. `raw_file: null` olan bir başarısız çekim kaydı kapsam dışında bırakıldı.
- **Yedek:** Değiştirilen 17 metadata dosyasının işlem öncesi hâli proje klasörünün dışında, `GBFS_Backups\20261126_legacy_kafka_delivery\data\raw\…` altında saklanır.

**Gün 6 notu (27.11.2026 21:32Z, kullanıcı onayıyla):** Yukarıdaki 11 `pending` kayıt, replay öncesi salt okunur doğrulamadan sonra tek bir `python -m src.kafka.replay` çalıştırmasıyla gönderildi. Doğrulamada Kafka'da hiçbirinin `collection_id`'si yoktu ve ham dosyaların SHA-256'sı 11/11 eşleşti.
- **Sonuç:** 11/11 `delivered`, başarısız 0, bütünlük hatası 0. Yeni offset'ler: `gbfs.station_information.raw` 12–16 (5 mesaj), `gbfs.station_status.raw` 12–17 (6 mesaj). Sonrasında iki topic'te 35 mesaj var; her `collection_id` tam olarak bir kez geçiyor.
- **Metadata:** Yalnızca `kafka_delivery` değişti: `attempts` 1 artı, `last_attempt_at` ve `delivered_at` gerçek değerlerle doldu. `backfill` nesnesi olduğu gibi korundu.
- **Yedek:** 11 metadata dosyasının replay öncesi hâli `GBFS_Backups\20261128_pre_replay\data\raw\…` altında saklanır.
- Replay mesajları `CreateTime` olarak özgün `collected_at` değerini (26.11.2026 19:15–19:32Z) taşır. Saklama süresi bu zamandan sayılır (11.5).

### 11.5 Veri saklama

| Veri | Yer | Saklama | Sıkıştırma |
| --- | --- | --- | --- |
| Kafka mesajları | `gbfs_kafka-data` Docker volume'ü | Topic `retention.ms` = 604.800.000 (7 gün); `settings.yaml` → `kafka.topic_retention_ms`. Bu süreden eski mesajları broker siler. | gzip (11.1) |
| Ham JSON yanıtları ve metadata | `data/raw/{system_id}/{feed_name}/` (9.4) | Otomatik silme, döndürme veya arşivleme yok; dosyalar elle silinene kadar kalır. Git deposuna eklenmez. | Yok; gövde sunucudan gelen hâliyle yazılır |
| Raw Message Layer (Parquet) | `data/processed/raw_messages/{feed_name}/` (12. bölüm) | Otomatik silme yok. Checkpoint'iyle birlikte korunur (12.7). Git deposuna eklenmez. | ZSTD |
| Station Information işlenmiş katmanı (Parquet) | `data/processed/station_information/` (13. bölüm) | Otomatik silme yok. Checkpoint'iyle birlikte korunur (13.6). Git deposuna eklenmez. | ZSTD |
| Station Status işlenmiş katmanı (Parquet) | `data/processed/station_status/` (14. bölüm) | Otomatik silme yok. Checkpoint'iyle birlikte korunur (14.6). Git deposuna eklenmez. | ZSTD |
| DuckDB zamansal görünümleri | Bellekte, bağlantı başına (15. bölüm) | Veri saklamaz. Görünümler her bağlantıda Parquet katmanları üzerinde yeniden tanımlanır; `.duckdb` dosyası oluşturulmaz (`data/warehouse/` boş). | — |
| Loglar (tek seferlik komutlar) | `logs/collector.log`, `logs/replay.log` | Döndürme yok | Yok |
| Loglar (sürekli çalışma, 11.6) | `logs/collector_service-YYYYMMDD.log`, `logs/spark_runner-YYYYMMDD.log`, `logs/spark_output-YYYYMMDD.log` (UTC günü) | Bugün dahil son 14 gün (`settings.yaml` → `scheduler.log_retention_days`); daha eskiler servis tarafından silinir | Yok |
| Servis durum dosyaları | `logs/status/collector.json`, `logs/status/spark.json` | Üzerine yazılır (atomik). Yalnızca operasyonel durumdur; veri değildir ve bu sözleşmenin veri katmanlarına ait değildir. | Yok |

Kafka 7 günden sonra mesajları sildiği için kalıcı kaynak `data/raw` klasörüdür. Spark'ın Kafka'dan okuyup Raw Message Layer'a yazdığı mesajlar, Kafka'dan silindikten sonra da orada kalır. Replay yalnızca `pending` ve `failed` kayıtları gönderir. Kafka'dan saklama süresi dolduğu için silinmiş `delivered` bir kaydı yeniden göndermek için bir mekanizma yoktur. Ham verinin diskte saklanma süresi ve sıkıştırılması açık konudur.

### 11.6 Sürekli çalışma: Collector Service, otomatik replay ve Spark Runner

Gün 8'de (28.11.2026) iki sürekli çalışan servis eklendi. İkisi de **veri modelini değiştirmez.** Şunlar aynı kalır:
- ham dosya düzeni (9.4);
- metadata ve `kafka_delivery` bölümü (11.2);
- Kafka mesaj modeli (11.1);
- katmanların işleme kuralları (12–15).

Uygulama `src/scheduler/` altındadır; ayarlar `config/settings.yaml` → `scheduler` bölümündedir. Tek seferlik collector ve replay komutları değişmeden kalır.

**Collector Service** (`python -m src.scheduler.collector_service`):
- **Çekim adımları.** Tek seferlik collector'ın çekim, diske yazma ve Kafka'ya gönderme adımlarını aynen kullanır (11.3, madde 1–3). Her başarılı çekim önce diske yazılır.
- **Worker'lar.** Her (kaynak, besleme) çifti için bir worker vardır.
- **`station_status`.** 60 sn'lik sabit oranlı slotlarla çekilir. İş uzarsa kaçırılan slotlar atlanır, telafi edilmez.
- **`station_information`.** Son başarılı çekimden 24 saat sonra çekilir. Başarısız çekim `si_failure_retry_sec` (900 sn) sonra yeniden denenir. Son başarılı çekim `data/raw`'daki metadata kayıtlarından bulunur; ayrı bir durum dosyası tutulmaz.
- **Disk koruması.** Boş disk `min_free_disk_gb` (20 GiB) altındaysa yeni çekim başlamaz. Hiçbir dosya silinmez.
- **Kafka kullanılamazsa.** Çekimler diske yazılmaya devam eder ve kayıtlar `failed` olur. Yeniden bağlanma en fazla `kafka_reconnect_sec`'te (60 sn) bir denenir.
- **Tek örnek.** Aynı anda tek servis örneği çalışır (işletim sistemi kilidi, `logs/collector_service.lock`).

**Otomatik replay** (Collector Service içinde):
- **Aynı mekanizma.** 11.3'teki replay mekanizması değiştirilmeden kullanılır:
  - yalnızca `pending` ve `failed` kayıtlar gönderilir;
  - ham dosyanın baytı ve SHA-256'sı doğrulanır;
  - mesaj aynı topic, key, timestamp, header ve value ile üretilir;
  - `collection_id` değişmez.
- **Ne zaman çalışır.** Servis açılışında bir kez çalışır. Sonra yalnızca gerektiğinde (`replay_interval_sec`, 900 sn) ve Kafka yeniden erişilebilir olduğunda çalışır. Kafka kullanılamıyorsa ertelenir.
- **Collector ile çakışmaz.**
  - Son `replay_min_age_sec` (300 sn) içinde oluşmuş veya denenmiş `pending` kayıtlar atlanır.
  - Collector'ın o anda işlediği kayıtlar ayrıca bir kayıt defteriyle dışlanır.
  - Böylece ikisi aynı metadata dosyasına aynı anda yazmaz.
- **Sınırlı deneme.**
  - Bir kayıt, bir servis çalışması boyunca en fazla 5 kez otomatik gönderilir.
  - Bütünlük hatası veren kayıt tekrar denenmez.
  - Bu kayıtlar elle çalıştırılan replay'e kalır.
- **Aynı anda kullanım.** Servis çalışırken tek seferlik collector ve replay komutları aynı anda çalıştırılmaz.

**Teslim garantisi değişmez: en az bir kez (11.3).** Otomatik replay de onayı alınamamış bir mesajı ikinci kez yazabilir.
- **Örnek:** Gün 8'deki kurtarma testinde (28.11.2026) servis zorla sonlandırıldı. Bicing'in bir SS çekimi (`collection_id` `c7e74383…`) Kafka'ya ulaşmıştı, ama metadata'sı `pending` kalmıştı. Kayıt replay ile yeniden gönderildi ve Kafka'da iki kez yer aldı: `gbfs.station_status.raw` offset 84 ve 85. İki kopyada `collection_id` ve SHA-256 aynı.
- Raw Message Layer iki satırı da korur. İşlenmiş katmanda tek snapshot vardır (12.8, 14.5).

**Spark Runner** (`python -m src.scheduler.spark_runner`):
- **Aşamalar.** Mevcut dört Spark işini aynen ve bu sırayla çalıştırır:
  1. Raw Message Layer, Station Information
  2. Raw Message Layer, Station Status
  3. Station Information işlenmiş katmanı
  4. Station Status işlenmiş katmanı

  Hepsi `availableNow` ile çalışır (12.7, 13.4, 14.4). Yeni bir işleme hattı yoktur.
- **Döngüler.** `spark_interval_sec` (300 sn) aralıklı, sabit oranlıdır. Kaçırılan döngüler atlanır.
- **Hata ve zaman aşımı.** Bir aşama başarısız olursa veya `spark_step_timeout_sec` (900 sn) aşılırsa o döngüde sonraki aşamalar çalışmaz. Sonraki döngü checkpoint'lerden devam eder. Runner checkpoint, çıktı ve staging dosyalarına dokunmaz.
- **Devre kesici.** İşlenmiş katman aşamalarından biri üç ardışık döngüde başarısız olursa o aşama elle sıfırlanana kadar çalışmaz (`--reset-breaker`).
- **Tek örnek.** Aynı anda tek runner örneği çalışır (`logs/spark_runner.lock`; container içinde ayrıca `flock`).
- **Kapsam dışı.** DuckDB zamansal görünümleri ayrı bir işleme adımı değildir ve runner'ın kapsamında değildir (15.1).

**Birleşik pilot (28.11.2026, yaklaşık 73 dk):**
- 213 SS çekiminin hepsi başarılı ve Kafka'ya teslim edildi. 15 Spark döngüsünün hepsi başarılı.
- Veri kaybı, yeniden işleme veya checkpoint tutarsızlığı yok.
- Döngü süresinin medyanı 146,8 sn (aralığın %49'u). Station Status aşamasının süresi veri büyüdükçe uzuyor. Uzun vadeli büyüme ölçülmedi.
- SI çekimi, otomatik replay, devre kesici, zaman aşımı ve disk koruması bu pilotta tetiklenmedi.

---

## 12. Spark Raw Message Layer

### 12.1 Amaç

Raw Message Layer, Spark'ın Kafka'dan okuduğu her mesajın değiştirilmemiş kaydıdır. Sonraki dönüşümlerden bağımsızdır ve işlenmiş katmanın yeniden kurulabileceği kaynaktır.

- Hiçbir mesaj silinmez, ayıklanmaz veya değiştirilmez.
- `value` bayt bayt saklanır; header'lar olduğu gibi tutulur.
- Header'lardan okunabilir metadata kolonları da çıkarılır.

Uygulama: `src/processors/raw_messages.py`; Spark 4.2.0 container'ında çalışır (README: "Spark (Docker)").

### 12.2 Parquet şeması

| Kolon | Spark tipi | Parquet (fiziksel / mantıksal) | `NULL` olabilir mi | Kaynak |
| --- | --- | --- | --- | --- |
| `topic` | STRING | BYTE_ARRAY / UTF8 | Hayır | Kafka source |
| `partition` | INT | INT32 | Hayır | Kafka source |
| `offset` | BIGINT | INT64 | Hayır | Kafka source |
| `kafka_timestamp` | TIMESTAMP | INT64 / TIMESTAMP(MICROS, isAdjustedToUTC=true) | Hayır | Kafka mesaj zaman damgası (`CreateTime` = `collected_at`, ms; 11.1) |
| `key` | STRING | BYTE_ARRAY / UTF8 | Evet | Kafka key (`system_id`, UTF-8) |
| `value` | BINARY | BYTE_ARRAY | Evet (Kafka'da boş değer) | Orijinal JSON gövdesi, bayt bayt (11.1) |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>> | LIST<STRUCT> | Evet | Kafka header'ları, sırası ve içeriği değişmeden |
| `collection_id`, `system_id`, `feed_name`, `feed_url`, `gbfs_version`, `language`, `raw_file`, `content_sha256` | STRING | BYTE_ARRAY / UTF8 | Evet | Aynı adlı header (12.3) |
| `collected_at`, `source_last_updated` | TIMESTAMP | INT64 / TIMESTAMP(MICROS, isAdjustedToUTC=true) | Evet | Aynı adlı header (12.3) |
| `http_status`, `ttl`, `record_count` | INT | INT32 | Evet | Aynı adlı header (12.3) |
| `value_sha256` | STRING | BYTE_ARRAY / UTF8 | Evet (`value` boşsa) | Hesaplanır: `sha2(value, 256)`, küçük harf hex |
| `sha256_valid` | BOOLEAN | BOOLEAN | Hayır | Hesaplanır (12.4) |
| `collected_date` | DATE | Dizin adı (bölüm kolonu) | Evet (12.5) | Hesaplanır (12.5) |

`value`, `headers`, `topic`, `partition`, `offset` ve `kafka_timestamp` Kafka'nın verdiği değerlerdir; Spark bunları değiştirmez. Kafka source'un `timestampType` kolonu sabit `CreateTime` olduğu için saklanmaz.

### 12.3 Header kolonlarının çıkarılması

- Her kolon, aynı adlı **ilk** header'ın değeridir; değer UTF-8 metin olarak okunur.
- Header hiç yoksa (`NULL` veya boş dizi) bütün header kolonları `NULL` olur, ama mesaj yine yazılır.
- Zamanlar 11.1'deki ISO 8601 UTC mikrosaniye biçiminden (`2026-11-26T19:16:58.341472Z`) TIMESTAMP'e çevrilir. Sayılar INT olarak okunur.
- Biçimi bozuk bir değer `NULL` olur; Spark'ın ANSI modunda bile hata vermez (`try_to_timestamp`, `try_cast`, `try_element_at`). Bu yüzden hatalı bir header query'yi durdurmaz.
- Header kolonları değerleri değiştirmez; `headers` kolonunda orijinalleri her zaman durur.

### 12.4 SHA-256 doğrulaması

`value_sha256 = sha2(value, 256)`. `sha256_valid` şöyle belirlenir:

| Durum | `sha256_valid` |
| --- | --- |
| `content_sha256` header'ı var ve `value_sha256` ile aynı | `true` |
| `content_sha256` var, ama farklı | `false` |
| `content_sha256` yok veya `value` boş | `false` |

Uyuşmazlık mesajın saklanmasını engellemez. İşlenmiş katman `sha256_valid = false` olan mesajları kullanmaz (bütünlük ilkesi, 11.3).

### 12.5 `collected_date` ve bölümleme

`collected_date` değeri, `collected_at` header'ının UTC tarihidir. Bu header yoksa veya geçersizse `kafka_timestamp` değerinin UTC tarihi kullanılır.

Kafka source her mesaj için bir zaman damgası verdiği için iki değerin birden eksik olması pratikte beklenmez. Olursa `collected_date` `NULL` kalır. Spark bu satırı `collected_date=__HIVE_DEFAULT_PARTITION__` dizinine yazar ve geri okurken `NULL` döndürür (26.11.2026'da Spark 4.2.0 ile doğrulandı). Mesaj kaybolmaz, uydurma bir tarih de kullanılmaz.

Bölümleme yalnızca `collected_date` iledir; `system_id` bir bölüm kolonu değildir. Replay ile gelen eski kayıtlar kendi `collected_date` dizinine eklenir.

### 12.6 Dizinler, dosyalar ve sıkıştırma

| Topic | Çıktı dizini | Checkpoint |
| --- | --- | --- |
| `gbfs.station_information.raw` | `data/processed/raw_messages/station_information/` | `checkpoint/raw_messages_station_information/` |
| `gbfs.station_status.raw` | `data/processed/raw_messages/station_status/` | `checkpoint/raw_messages_station_status/` |

- **Dosya düzeni:** `…/{feed_name}/collected_date=YYYY-MM-DD/part-00000-<uuid>.c000.zstd.parquet`. Spark file sink'in kendi adlandırması kullanılır. Yanında Hadoop'un `.crc` sağlama dosyaları da oluşur.
- **`_spark_metadata/`:** Her çıktı dizinindeki bu klasör, file sink'in tamamlanmış dosya günlüğüdür. Silinmez veya değiştirilmez.
- **Sıkıştırma ve zaman tipi:** ZSTD; zaman damgaları `TIMESTAMP_MICROS`, oturum saat dilimi UTC.
- **Dosya sayısı ve boyutu:**
  - Her micro-batch `coalesce(1)` ile tarih başına tek dosya yazar. Topic'ler tek partition'lı ve bir batch'in verisi birkaç MB olduğu için paralel yazmanın faydası yok; yalnızca küçük dosya sayısını artırırdı.
  - Bir batch en fazla 300 mesaj alır (`maxOffsetsPerTrigger`).
    - Bu ayar **mesaj sayısını** sınırlar; veri boyutunu, dosya boyutunu veya bellek kullanımını doğrudan sınırlamaz ve bir bellek garantisi değildir.
    - Producer'ın tek mesaj sınırı 5 MiB (sıkıştırmasız, 11.1) olduğu için teorik üst sınır batch başına 300 × 5 MiB = 1500 MiB sıkıştırmasız value'dur. Bu değer, 1536m driver belleğine sığacağı anlamına gelmez.
    - 26.11.2026'da gözlenen en büyük mesaj 1.081.314 bayt (Citi Bike SS). Bu gözlem bir üst sınır değildir.
- **Gözlenen boyut** (26.11.2026, 12+12 mesaj): SI'da 5.501.943 bayt value tek bir 382.547 baytlık dosyaya; SS'de 6.692.946 bayt value tek bir 309.739 baytlık dosyaya sığdı.
- İki query aynı dizine yazmaz.

### 12.7 Streaming ve checkpoint

- **İki bağımsız query:** `raw_messages_station_information` ve `raw_messages_station_status`. Kafka ayarları: `kafka.bootstrap.servers=kafka:29092`, `includeHeaders=true`, `failOnDataLoss=true`, `startingOffsets=earliest`, `maxOffsetsPerTrigger=300`.
- **Tetikleme `availableNow`:** O anda Kafka'da olan yeni mesajlar işlenir (gerekirse birkaç batch'e bölünerek) ve query durur. Komut elle veya Spark Runner ile (11.6) çalıştırılır; Spark Runner bu kuralları değiştirmez.
- **`startingOffsets=earliest`:** Yalnızca checkpoint yokken geçerlidir. Sonraki çalıştırmalar checkpoint'teki offset'ten devam eder. Yeni mesaj yoksa veri yazılmaz ve dosyalar değişmez (26.11.2026'da doğrulandı: ikinci çalıştırmada 0 mesaj, 24 dosya birebir aynı).
- **Tam olarak bir kez yazım:** File sink, Spark'ın offset'lerine göre tam olarak bir kez yazar. Yarıda kalan bir batch yeniden çalıştırıldığında `_spark_metadata` günlüğüne girmemiş dosyalar kalabilir. Spark bunları okumaz.
- **Kafka offset'leri:** Spark offset commit etmez; consumer group oluşmaz. Kafka'daki mesajlar değişmez.
- **Kafka 7 gün saklıyor.** Spark daha uzun süre çalıştırılmazsa ve checkpoint'teki offset artık Kafka'da yoksa `failOnDataLoss=true` nedeniyle query hata verip durur. Veri kaybı sessizce geçmez; ne yapılacağına elle karar verilir (11.5).
- **Checkpoint ile çıktı dizini birlikte yönetilir.** Biri silinip diğeri tutulursa query tutarlı biçimde devam edemez. İkisi ya birlikte korunur ya birlikte silinir.

### 12.8 Mükerrer kayıtlar

Ham katman mükerrer kayıtları korur. Replay veya yeniden gönderim nedeniyle aynı `collection_id` farklı offset'lerde birden fazla satır olarak bulunabilir. Bu katmanda tekil anahtar `(topic, partition, offset)` üçlüsüdür. Mükerrerlerin ayıklanması işlenmiş katmanın görevidir. Station Information için 13.5'te, Station Status için 14.5'te uygulandı.

| Durum | Anlamı |
| --- | --- |
| Aynı `(topic, partition, offset)` birden fazla satırda | Hata. Tekil anahtar bozulmuştur. |
| Aynı `collection_id` ve aynı `value_sha256`, farklı offset'lerde | Hata değil. En az bir kez teslimatın (11.3) beklenen sonucudur; satırlar korunur. Örnek: `c7e74383…`, `gbfs.station_status.raw` offset 84 ve 85 (11.6). |
| Aynı `collection_id`, farklı `value_sha256` | Çelişki ve hata. Aynı çekim tek bir içerik taşır. |
| `collection_id` eksik | Hata. |

**Doğrulama (Gün 9, 28.11.2026):** `docker/spark/verify_raw_messages.py` bu tabloya göre kontrol eder: `(topic, partition, offset)` tekilliği, eksik `collection_id` ve aynı `collection_id`'nin farklı içerikle gelmesi. Aynı içerikli tekrarlar hata sayılmaz; çıktıda ayrıca listelenir. Önceki sürüm her `collection_id`'nin tekil olmasını bekliyordu; bu yüzden `c7e74383` kopyası yüzünden başarısız oluyordu. Gerçek veride sonuç 27/27; aynı içerikli tekrar 1 (`c7e74383`), çelişki 0, eksik 0.

### 12.9 Okuma

- **Spark:** `spark.read.parquet(<çıktı dizini>)` yalnızca `_spark_metadata` günlüğündeki dosyaları okur.
- **DuckDB:** `read_parquet('data/processed/raw_messages/<feed>/**/*.parquet', hive_partitioning = true)`. Tipler: `value` BLOB, zaman damgaları TIMESTAMP WITH TIME ZONE, `collected_date` DATE. Bu tarama `.crc` ve `_spark_metadata` dosyalarını almaz. Ancak günlüğe girmemiş, yarıda kalmış batch dosyalarını görebilir. Tekil anahtar `(topic, partition, offset)` ile bunlar ayırt edilebilir.

---

## 13. Station Information işlenmiş katmanı

### 13.1 Amaç ve akış

```
Raw Message Layer (station_information) ──> Spark Structured Streaming ──> data/processed/station_information/
   file source, _spark_metadata günlüğü      foreachBatch, availableNow       collected_date=…/batch-NNNNNN.zstd.parquet
```

Bu katman, Raw Message Layer'daki (12. bölüm) Station Information mesajlarını 3. bölümdeki şemaya dönüştürür. Her istasyon için tek satır yazılır. Aynı anlık görüntünün tekrarları ayıklanır (13.5).

- **Uygulama:** `src/processors/station_information.py`. Spark 4.2.0 container'ında çalışır.
- **Çalıştırma sırası:** Raw Message Layer'dan sonra. Raw Message Layer'ın son çalıştırmasında yazdığı dosyalar okunur.
- **Ham veri:** Raw Message Layer'a, `data/raw` klasörüne ve Kafka'ya yazılmaz. Orijinal içerik ham katmanda kalır.
- **Doğrulama araçları:**
  - `docker/spark/verify_station_information.py`: gerçek veri üzerinde salt okunur kontrol
  - `docker/spark/e2e_station_information.py`: `/tmp` üzerinde uçtan uca akış testi
  - `tests/test_station_information.py`: birim testleri

### 13.2 Parquet şeması

| Kolon | Spark tipi | Parquet (fiziksel / mantıksal) | `NULL` olabilir mi | Kaynak |
| --- | --- | --- | --- | --- |
| `system_id` | STRING | BYTE_ARRAY / STRING (UTF8) | Hayır | Ham katmanın `system_id` kolonu (header) |
| `station_id` | STRING | BYTE_ARRAY / STRING | Hayır | `stations[].station_id` |
| `name` | STRING | BYTE_ARRAY / STRING | Hayır | `stations[].name` |
| `lat` | DOUBLE | DOUBLE | Hayır | `stations[].lat` |
| `lon` | DOUBLE | DOUBLE | Hayır | `stations[].lon` |
| `capacity` | INT | INT32 | Evet | `stations[].capacity` |
| `source_last_updated` | TIMESTAMP | INT64 / TIMESTAMP(MICROS, isAdjustedToUTC=true) | Hayır | JSON'daki `last_updated` (POSIX sn) |
| `collection_id` | STRING | BYTE_ARRAY / STRING | Hayır | Seçilen mesajın `collection_id` kolonu (13.5) |
| `collected_at` | TIMESTAMP | INT64 / TIMESTAMP(MICROS, isAdjustedToUTC=true) | Hayır | Seçilen mesajın `collected_at` kolonu |
| `collected_date` | DATE | Dizin adı (bölüm kolonu); dosyanın içinde yok | Hayır | UTC tarih(`collected_at`) |

- **Kolon sırası** bu tablodaki gibidir.
- **Fiziksel nullability:** Spark Parquet'e bütün kolonları `optional` yazar. "Hayır" sütunu doğrulamayla garanti edilir: zorunlu kolonu boş kalan satır yazılmaz (13.3). 27.11.2026'da zorunlu kolonlarda 0 NULL ölçüldü.
- **Zaman damgaları:** ZSTD sıkıştırma, `TIMESTAMP_MICROS`, oturum saat dilimi UTC. `collected_at` mikrosaniyesiyle korunur.
- **`source_last_updated`:** Header'dan değil, JSON gövdesinden okunur (3. bölüm). 27.11.2026'da 8 snapshot'ın hepsinde header değeriyle aynıydı.

### 13.3 Doğrulama kuralları

JSON gövdesi Spark'ın VARIANT tipiyle (`try_parse_json`) okunur. VARIANT, JSON tiplerini korur:

| JSON değeri | VARIANT tipi |
| --- | --- |
| Tamsayı | `BIGINT` |
| Ondalık sayı | `DECIMAL(p,s)` |
| Üslü sayı | `DOUBLE` |
| Metin | `STRING` |
| `true` / `false` | `BOOLEAN` |
| `null` | `VOID` |

- **Tip önce kontrol edilir.** Her alanın tipi değer okunmadan önce `schema_of_variant` ile kontrol edilir. Spark'ın `try_variant_get` fonksiyonu `"40.7"` metnini sayıya çevirebildiği için tip kontrolü değer okumaya bırakılmaz.
- **Tahmin yok:** Otomatik tip tahmini ve sessiz dönüşüm yapılmaz.
- **Eksik alan:** JSON `null` ile alanın hiç olmaması aynı sayılır (6.2, kural 3; kullanıcı kararı, 27.11.2026). Opsiyonel `capacity` NULL yazılır; zorunlu alan eksik sayılır ve istasyon reddedilir.
- **Onaylanan kurallar (27.11.2026):** Negatif `capacity` reddedilir. Opsiyonel alanda eksik alan ile JSON `null` NULL olur. JSON metni olmayan `station_id` reddedilir.
- **Ek alanlar** okunmaz (6.2, kural 10).

**Mesaj düzeyi.** Kurallar bu sırayla uygulanır. Kuralı sağlamayan mesajın hiçbir istasyonu yazılmaz; mesaj, sağlamadığı ilk kuralın nedeniyle sayılır.

| Neden | Koşul |
| --- | --- |
| `sha256_invalid` | `sha256_valid` true değil (12.4) |
| `missing_system_id` / `unknown_system_id` | `system_id` yok, ya da `citi_bike`, `docomo_tokyo` veya `bicing` değil |
| `missing_collection_id` | `collection_id` yok |
| `missing_collected_at` | `collected_at` yok. Bu katmanda `kafka_timestamp`'e düşülmez. |
| `invalid_json` | `value` yok veya geçerli JSON değil. Spark'ın varsayılanıyla yinelenen nesne anahtarı da bu nedene girer. |
| `missing_last_updated` / `invalid_type_last_updated` | `last_updated` yok, ya da JSON tamsayısı değil (`"1795722164"`, `1795722164.0`, `1.79e9`) |
| `last_updated_out_of_range` | Spark TIMESTAMP aralığının (0001-01-01..9999-12-31) dışında |
| `missing_stations` / `invalid_type_stations` | `data.stations` yok, ya da dizi değil |

**İstasyon düzeyi.** Kurallar bu sırayla uygulanır. Kuralı sağlamayan istasyon yazılmaz; aynı mesajdaki diğer istasyonlar etkilenmez.

| Neden | Koşul |
| --- | --- |
| `invalid_type_station` | Dizi elemanı JSON nesnesi değil |
| `missing_station_id` / `invalid_type_station_id` | Yok, ya da JSON metni değil |
| `missing_name` / `invalid_type_name` | Yok, ya da JSON metni değil. `""` geçerlidir. |
| `missing_lat` / `invalid_type_lat` / `lat_out_of_range` | Yok, ya da JSON sayısı değil, ya da −90..90 dışında |
| `missing_lon` / `invalid_type_lon` / `lon_out_of_range` | Yok, ya da JSON sayısı değil, ya da −180..180 dışında |
| `invalid_type_capacity` | Var, ama JSON tamsayısı değil (`"10"`, `10.0`, `10.5`, `1e1`, `true`, dizi) veya INTEGER'a (2.147.483.647) sığmıyor |
| `negative_capacity` | Negatif tamsayı. 8.1'deki "sayaç alanında negatif değer" kuralı, GBFS'de "negatif olmayan tamsayı" olan `capacity`'ye de uygulanır (kullanıcı kararı, 27.11.2026). |

- **Değerler:**
  - `lat` ve `lon` DOUBLE'a çevrilir. Tamsayı, ondalık ve üslü JSON sayıları kabul edilir.
  - DOUBLE değerleri Python'un `float` ayrıştırmasıyla birebir aynıdır: 20.000 rastgele değerle ve gerçek verinin tamamıyla doğrulandı.
  - Tek fark `-0.0`: VARIANT ondalık tipi sıfırın işaretini tutmadığı için `0.0` olarak okunur.
- **Doğrulanmayanlar:**
  - `gbfs_version` ≠ `2.3` kaydı reddettirmez (8.1); bu katmanda işaretlenmez.
  - Aynı mesajda aynı `station_id`'nin iki kez geçmesi bu katmanda kontrol edilmez. 27.11.2026 verisinde görülmedi.
  - Bilinen istasyon istisnaları (8.3) ve tutarlılık kontrolleri (6.2, kural 9) kalite raporunun konusudur.

### 13.4 Streaming, checkpoint ve eski kayıtlar

- **Kaynak:** `spark.readStream.parquet(data/processed/raw_messages/station_information/)`, açık şemayla (12.2).
  - Ham katmanın `_spark_metadata` günlüğündeki dosyalar okunur. Yarıda kalmış ham batch dosyaları okunmaz.
  - Kaynak, ham dosyaları silmez veya taşımaz.
- **Batch büyüklüğü:** `maxFilesPerTrigger=1`. Her micro-batch tek bir ham dosyayı işler. Ham katmanda bir dosya en fazla 300 mesajdır (12.6). Bu ayar bir bellek garantisi değildir.
- **Eski kayıtlar sessizce elenmez:**
  - Watermark kullanılmaz. Replay ile sonradan gelen eski bir mesaj, `collected_at` değeri ne kadar eski olursa olsun işlenir.
  - Spark'ın file source'u, en yeni dosyadan `maxFileAge` (varsayılan 7 gün) daha eski görünen yeni dosyaları atlar. Bu yüzden `maxFileAge` 36500 gün yapılmıştır.
- **Tetikleme `availableNow`:** O anda ham katmanda olan yeni dosyalar işlenir ve query durur. Komut elle veya Spark Runner ile (11.6) çalıştırılır.
- **Checkpoint:** `checkpoint/station_information/`. File source'un hangi dosyaları işlediğini ve batch numaralarını tutar. State store yoktur; dedup için gereken geçmiş, işlenmiş katmandan okunur (13.5).
- **Tekrar çalıştırma:** Yeni ham dosya yoksa batch çalışmaz. Çıktı ve checkpoint dosyaları değişmez (27.11.2026'da hash ile doğrulandı: 9 dosya birebir aynı).

### 13.5 Mükerrer kayıtlar ve veri tutarsızlığı

**Anahtar:** `(system_id, source_last_updated)`. Bu, 7. bölüm kural 1'in `feed_name = station_information` için hâlidir. Aynı anlık görüntü farklı `collection_id`'lerle (ayrı çekimler) veya aynı `collection_id` ile (replay) birden fazla kez gelebilir.

**İçerik:** Mesajın `value_sha256` değeridir, yani gövde baytlarının SHA-256'sı. Aynı içerik, bayt bayt aynı JSON demektir.

| Durum | Sonuç |
| --- | --- |
| Batch'te aynı anahtar ve aynı içerik | Tek snapshot yazılır. Seçim deterministiktir: en erken `collected_at`, eşitlikte en küçük `collection_id`, sonra `(partition, offset)`. Diğerleri mükerrer olarak sayılır ve yazılmaz. |
| Anahtar daha önceki bir batch'te yazılmış, içerik aynı | Yazılmaz; mükerrer olarak sayılır. Önce yazılan kalır, sonradan gelen daha erken `collected_at`'li kopya onun yerine geçmez. |
| Aynı anahtar, farklı içerik (batch içinde ya da daha önce yazılmış içerikle) | **Veri tutarsızlığıdır.** Query `SnapshotConflictError` ile durur; o batch'ten hiçbir şey yazılmaz ve checkpoint ilerlemez. Hata mesajı ve çıktı anahtarı, içerik özetlerini ve `collection_id`'leri listeler. Tekrar çalıştırma aynı hatayı verir. |

- **Önceki batch'lerin içeriği:**
  - İşlenmiş katmandaki `(system_id, source_last_updated, collection_id)` değerlerinden okunur.
  - İçerik özeti, `collection_id` ile Raw Message Layer'daki `value_sha256`'dan alınır.
  - İşlenmiş katmana ayrı bir içerik kolonu eklenmez.
- **Farklı içerikler için karantina veya saklama mekanizması yoktur.** Bu bir açık konudur (13.10). Tutarsız mesajların ikisi de ham katmanda değiştirilmeden kalır.
- **Gözlem (27.11.2026):** Citi Bike ve docomo'da aynı `last_updated` 3'er kez geldi. Kopyalar bayt bayt aynıydı. Bicing'in `last_updated` değeri her çekimde değişti. Farklı içerikli anahtar görülmedi.

### 13.6 Dizinler, dosyalar ve idempotent yazım

| Öğe | Yol |
| --- | --- |
| Girdi | `data/processed/raw_messages/station_information/` |
| Çıktı | `data/processed/station_information/collected_date=YYYY-MM-DD/batch-NNNNNN.zstd.parquet` |
| Checkpoint | `checkpoint/station_information/` |
| Geçici (staging) | `data/processed/_staging/station_information/batch-NNNNNN/`; yalnızca bir batch yazılırken var |

- **Bölümleme:** Yalnızca `collected_date` ile yapılır; `system_id` bir bölüm kolonu değildir. Replay ile gelen eski kayıt kendi `collected_date` dizinine yazılır.
- **Dosya adı:** Her batch, tarih başına tek dosya yazar (`coalesce(1)`). Dosya adı batch numarasını taşır (`NNNNNN`, 6 hane).
- **Satır sırası:** Dosyanın içinde satırlar `system_id`, `source_last_updated` ve `stations` dizisindeki sıraya göre dizilidir.
- **Yazım adımları:**
  1. Geçerli satırlar Spark ile staging dizinine yazılır.
  2. Her dosya aynı mount içinde `os.replace` ile atomik olarak sabit adına taşınır.
  3. Staging silinir.
- **Yarıda kalan batch:** `foreachBatch` en az bir kez çalışır. Yarıda kalan bir batch aynı ham dosyalarla yeniden çalıştırılır. Önceki denemeden kalan aynı adlı dosyalar aynı içerikle değiştirilir; mükerrer dosya oluşmaz. Önceki batch'lerin içeriği okunurken bu batch'in kendi dosyaları hesaba katılmaz.
- **Ara durum:** Çıktıda `_spark_metadata` günlüğü yoktur; okuyucular dizindeki dosyaları doğrudan görür. Yarıda kalmış bir batch'in taşınmış dosyaları, batch yeniden çalışana kadar görünebilir.
- **Korumalar:**
  - Çıktıda o anki batch'ten ileri numaralı bir dosya varsa query durur. Bu durum checkpoint'in çıktıdan geride olduğunu gösterir.
  - Çıktı dolu ama checkpoint'te tamamlanmış batch yoksa iş hiç başlamaz.
  - Çıktı dizininde beklenmeyen bir dosya veya dizin varsa query durur.
  - Böylece eski dosyaların üzerine yazılmaz.
- **Checkpoint ile çıktı dizini birlikte yönetilir:** ya ikisi birlikte korunur ya ikisi birlikte silinir (12.7).

### 13.7 Geçersiz kayıtların izlenmesi

- **Geçersiz kayıtlar işlenmiş katmana yazılmaz, ama sessizce de kaybolmaz:**
  - Her batch'in özeti standart çıktıya yazılır. Özette şunlar bulunur:
    - mesaj sayısı
    - geçersiz mesajlar ve nedenleri
    - yeni snapshot'lar
    - mükerrerler ve seçilen kopya
    - her snapshot için `stations` sayısı, `record_count`, yazılan ve reddedilen istasyon sayısı ve ret nedenleri
  - 6.2 kural 2'deki fark, yani `record_count − yazılan satır`, snapshot bazında gösterilir.
  - Orijinal içerik Raw Message Layer'da kalır. `verify_station_information.py` ret nedenlerini ham katmandan, bağımsız bir Python doğrulayıcıyla yeniden hesaplar.
- **Ret kayıtları için kalıcı bir tablo yoktur.** Bu bir açık konudur (13.10). Container'da proje kökü salt okunur olduğu için özet `logs/` klasörüne yazılmaz.

### 13.8 Okuma

- **Spark:** `spark.read.parquet("data/processed/station_information")`
- **DuckDB:** `read_parquet('data/processed/station_information/**/*.parquet', hive_partitioning = true)`. Tipler: zaman damgaları TIMESTAMP WITH TIME ZONE, `capacity` INTEGER, `collected_date` DATE.

### 13.9 Gözlenen sonuçlar (27.11.2026)

İlk çalıştırma tek batch'te (batch 0) tamamlandı.

| | Citi Bike | docomo | Bicing | Toplam |
| --- | --- | --- | --- | --- |
| Ham SI mesajı | 4 | 4 | 4 | 12 |
| Geçersiz mesaj | 0 | 0 | 0 | 0 |
| Snapshot (farklı anahtar) | 2 | 2 | 4 | 8 |
| Mükerrer mesaj (aynı içerik) | 2 | 2 | 0 | 4 |
| Snapshot başına istasyon | 2.519 | 1.936 | 543 | |
| Yazılan satır | 5.038 | 3.872 | 2.172 | 11.082 |
| Reddedilen istasyon | 0 | 0 | 0 | 0 |
| `capacity = 0` satır | 50 | 96 | 8 | 154 |

- **Dosya:** `collected_date=2026-11-26/batch-000000.zstd.parquet`, 248.215 bayt, tek row group.
- **Doğrulama:** Bütün satırlar, ham JSON'dan bağımsız olarak hesaplanan beklenen satırlarla birebir aynı (`verify_station_information.py`, 21/21).
- **İstasyon sayıları anlık ölçümlerdir (1. bölümdeki not):**
  - İşlenen 4 Bicing snapshot'ının hepsinde 543 istasyon vardı (`last_updated` 26.11.2026 19:31:11Z–19:44:42Z). 1. bölümdeki 542, collector'dan önceki v1.1 kontrolünün ölçümüdür.
  - İşlenen 2 docomo snapshot'ında 1.936 istasyon vardı. Aynı saatlerdeki, henüz Kafka'ya gönderilmemiş (`pending`) 2 docomo çekiminde 1.935.
  - docomo'nun `capacity` değeri snapshot'lar arasında da sık değişiyor: 19:30:14Z ile 19:43:41Z snapshot'ları arasında 112 istasyonda farklı. `capacity = 0` olan istasyon sayısı birinci snapshot'ta 49, ikincisinde 47.

**Gün 6 notu: ikinci çalıştırma, batch 1 (27.11.2026 ~21:45Z).** Replay edilen 5 SI mesajı (11.4) Raw Message Layer'a aktarıldıktan sonra işlendi. Yukarıdaki batch 0 kaydı değişmedi.

| | Citi Bike | docomo | Bicing | Toplam |
| --- | --- | --- | --- | --- |
| Ham SI mesajı (batch 1) | 1 | 2 | 2 | 5 |
| Yeni snapshot | 1 | 2 | 2 | 5 |
| Mükerrer mesaj | 0 | 0 | 0 | 0 |
| Yazılan satır (batch 1) | 2.519 | 3.870 | 1.086 | 7.475 |
| Reddedilen istasyon | 0 | 0 | 0 | 0 |
| **Toplam snapshot (batch 0 + 1)** | 3 | 4 | 6 | **13** |
| **Toplam satır (batch 0 + 1)** | 7.557 | 7.742 | 3.258 | **18.557** |
| Toplam `capacity = 0` satır | 75 | 193 | 12 | 280 |

- **Dosya:** `collected_date=2026-11-26/batch-000001.zstd.parquet`, 229.187 bayt. Checkpoint `checkpoint/station_information/` batch 1'de.
- **Doğrulama:** `verify_station_information.py` 21/21 (17 ham mesaj, 13 anahtar, 4 mükerrer mesaj).
- **docomo:** Yeni 2 snapshot'ta (19:16:36Z, 19:31:34Z) 1.935 istasyon var. Toplam tekil `(system_id, station_id)`: Citi Bike 2.519, docomo 1.936, Bicing 543.

### 13.10 Açık konular

1. Aynı anahtar ve farklı içerik için saklama veya karantina mekanizması. Şu an query durur ve elle karar beklenir (13.5).
2. Reddedilen kayıtların kalıcı tablosu veya veri kalite raporu (8.4). Şu an standart çıktıdaki özet ve ham katmandan yeniden hesaplama ile izlenir (13.7).
3. Daha önce yazılmış bir anahtarın sonradan gelen, daha erken `collected_at`'li kopyası yazılı snapshot'ın `collection_id`'sini ve `collected_at`'ini değiştirmez (13.5). Etkisi:
   - Bu aralığa düşen SS kayıtları önceki SI snapshot'ıyla eşleşir; önceki snapshot yoksa `si_matched = false` olur. Aralık: [en erken `collected_at`, korunan `collected_at`).
   - Aralık en fazla aynı `last_updated`'i taşıyan iki çekim arasındaki süre kadardır. SI aralığı 86400 sn olduğu için bu süre 24 saat veya daha uzun olabilir.
   - 27.11.2026'daki 5 `pending` SI kaydının hiçbiri işlenmiş bir anahtarla aynı `last_updated`'i taşımaz. Replay edildiklerinde yeni snapshot olurlar; bu durum oluşmaz. **Gün 6'da doğrulandı:** replay sonrası 5'i de yeni snapshot oldu (13.9, batch 1).
   - **Karar (27.11.2026):** DuckDB'de Raw Message Layer'dan hesaplanan `effective_collected_at` kullanılır (2. bölüm). Fiziksel `collected_at` değiştirilmez. Çalıştırma sırası: Collector → onaylı replay → Raw Message Layer → işlenmiş katmanlar. **Uygulandı** (15. bölüm, 28.11.2026). 28.11.2026 verisinde bu durum hiçbir snapshot'ta görülmedi (15.9).
4. Bütün istasyonları reddedilmiş bir snapshot işlenmiş katmanda satır bırakmaz. Bu yüzden aynı anahtarla sonradan gelen farklı içerik, işleme sırasında tutarsızlık olarak yakalanamaz. `verify_station_information.py`'nin ham katman kontrolü bu durumu yakalar.
5. Station Status işlenmiş katmanı 14. bölümde uygulandı (v1.5).
6. `SnapshotConflictError` sonrasında Station Information katmanı, sorun çözülene kadar ilerlemez:
   - Sonraki ham dosyalar da işlenmez.
   - Ham katman veri biriktirmeye devam eder; veri kaybı olmaz.
   - Checkpoint'i elle değiştirerek batch atlamak desteklenmez.
   - Çakışma için otomatik bildirim ve çözüm adımlarını anlatan bir runbook yoktur. Çakışma yalnızca çıkış kodu 1 ve standart çıktıdaki hata mesajıyla görülür.
7. Kafka saklama süresi (7 gün) dolmuş mesajlar için kurtarma stratejisi yoktur (11.5, 12.7). Raw Message Layer 7 günden uzun çalıştırılmazsa `failOnDataLoss=true` nedeniyle durur. Silinmiş mesajların `data/raw`'dan yeniden üretilmesi tanımlı değildir. İki işlenmiş katmanı da etkiler.

---

## 14. Station Status işlenmiş katmanı

### 14.1 Amaç ve akış

```
Raw Message Layer (station_status) ──> Spark Structured Streaming ──> data/processed/station_status/
   file source, _spark_metadata günlüğü   foreachBatch, availableNow     collected_date=…/batch-NNNNNN.zstd.parquet
```

Bu katman, Raw Message Layer'daki Station Status mesajlarını 4. bölümdeki şemaya dönüştürür. Her istasyon için tek satır yazılır. Aynı anlık görüntünün tekrarları ayıklanır.

- **Mimari:** Station Information katmanıyla aynıdır (13. bölüm).
- **Uygulama:** `src/processors/station_status.py`. Şu bileşenler `station_information.py`'den değiştirilmeden kullanılır:
  - mesaj doğrulaması (13.3, mesaj düzeyi)
  - dedup planı ve `SnapshotConflictError` (13.5)
  - dosya taşıma, staging ve checkpoint/çıktı korumaları (13.6)
  - VARIANT tip yardımcıları (13.3)
- **Bu katmana özgü kısımlar:** istasyon doğrulaması, `last_reported` dönüşümü, kalite bayrağı ve çıktı şeması.
- **Çalıştırma sırası:** Raw Message Layer'dan sonra. Station Information katmanından bağımsızdır; iki katman birbirinin dosyalarına dokunmaz.
- **Doğrulama araçları:**
  - `docker/spark/verify_station_status.py`: gerçek veride salt okunur kontrol
  - `docker/spark/e2e_station_status.py`: `/tmp` üzerinde uçtan uca test
  - `tests/test_station_status.py`: birim testleri

### 14.2 Parquet şeması

| Kolon | Spark tipi | Parquet (fiziksel / mantıksal) | `NULL` olabilir mi |
| --- | --- | --- | --- |
| `system_id`, `station_id`, `collection_id` | STRING | BYTE_ARRAY / STRING | Hayır |
| `num_bikes_available` | INT | INT32 | Hayır |
| `num_docks_available` | INT | INT32 | Evet |
| `is_installed`, `is_renting`, `is_returning` | BOOLEAN | BOOLEAN | Hayır |
| `last_reported_raw` | BIGINT | INT64 | Hayır |
| `last_reported` | TIMESTAMP | INT64 / TIMESTAMP(MICROS, isAdjustedToUTC=true) | Hayır |
| `last_reported_age_sec` | BIGINT | INT64 | Hayır |
| `last_reported_quality` | STRING | BYTE_ARRAY / STRING | Hayır |
| `source_last_updated`, `collected_at` | TIMESTAMP | INT64 / TIMESTAMP(MICROS, isAdjustedToUTC=true) | Hayır |
| `collected_date` | DATE | Dizin adı (bölüm kolonu); dosyanın içinde yok | Hayır |

- **Kolon sırası** bu tablodaki gibidir.
- **Fiziksel nullability:** Spark bütün kolonları `optional` yazar. "Hayır" sütunu doğrulamayla garanti edilir (13.2 ile aynı). 27.11.2026'da zorunlu kolonlarda 0 NULL ölçüldü.
- **Biçim:** ZSTD sıkıştırma, `TIMESTAMP_MICROS`, oturum saat dilimi UTC.

### 14.3 Doğrulama kuralları

- **Mesaj düzeyi:** Kurallar Station Information ile aynıdır (13.3). JSON, VARIANT ile okunur ve her alanın tipi değer okunmadan önce kontrol edilir. Otomatik tip dönüşümü yoktur.
- **Eksik alan:** JSON `null` ile alanın hiç olmaması aynı sayılır (6.2, kural 3).

**İstasyon düzeyi.** Kurallar bu sırayla uygulanır. Kuralı sağlamayan istasyon yazılmaz ve sağlamadığı ilk kuralın nedeniyle sayılır. Aynı mesajdaki diğer istasyonlar etkilenmez.

| Neden | Koşul |
| --- | --- |
| `invalid_type_station` | Dizi elemanı JSON nesnesi değil |
| `missing_station_id` / `invalid_type_station_id` | Yok, ya da JSON metni değil |
| `missing_num_bikes_available` / `invalid_type_num_bikes_available` / `negative_num_bikes_available` | Yok; ya da JSON tamsayısı değil (`"3"`, `3.0`, `3.5`, `3e0`, `true`, dizi) veya INTEGER'a sığmıyor; ya da negatif |
| `invalid_type_num_docks_available` / `negative_num_docks_available` | Alan var ve aynı tip/negatiflik kuralını sağlamıyor. Yoksa veya `null` ise NULL yazılır, kayıt reddedilmez. |
| `missing_<alan>` / `invalid_type_<alan>` / `invalid_value_<alan>` | `is_installed`, `is_renting`, `is_returning` için ayrı ayrı. Eksik; ya da JSON boolean veya tamsayısı değil (`"true"`, `"false"`, `"1"`, `"0"`, `1.0`, `0.5`, `1e0`, dizi); ya da 0 ve 1 dışında bir tamsayı (`2`, `-1`) |
| `missing_last_reported` / `invalid_type_last_reported` | Yok, ya da JSON tamsayısı değil (`"1795722105"`, `1795722105.0`, `1.79e9`, `true`) veya BIGINT'e sığmıyor |
| `last_reported_out_of_range` | TIMESTAMP aralığının dışında (6.2, kural 8). Örneğin milisaniye veya mikrosaniye biriminde gelen değer. |

**Değerler.**

| Alan | Yazılan değer |
| --- | --- |
| Boolean alanlar | JSON `true`/`false` olduğu gibi; JSON tamsayısı `1` → `true`, `0` → `false` |
| Sayaçlar | INTEGER |
| `last_reported_raw` | Kaynaktaki sayı |
| `last_reported` | `timestamp_seconds(last_reported_raw)` |
| `last_reported_age_sec` | `source_last_updated − last_reported_raw` |

Kalite bayrağı 8.2'deki gibidir.

`num_bikes_available + num_docks_available > capacity` kontrolü (6.2, kural 9) SI ile eşleştirme gerektirdiği için bu katmanda yapılmaz.

### 14.4 Streaming, checkpoint ve tekrar çalıştırma

13.4 ile aynıdır, yalnızca dizinler farklıdır:
- `maxFilesPerTrigger=1`, `maxFileAge=36500d`, watermark yok, tetikleme `availableNow`, state store yok.
- Checkpoint `checkpoint/station_status/`.
- Yeni ham dosya yoksa batch çalışmaz. Çıktı ve checkpoint değişmez; 27.11.2026'da hash ile doğrulandı (9 dosya aynı).

### 14.5 Mükerrer kayıtlar ve veri tutarsızlığı

13.5 ile aynı kurallar ve aynı kod kullanılır.

- **Anahtar:** `(system_id, source_last_updated)`. `collection_id` tek başına anahtar değildir.
- **İçerik:** `value_sha256`.
- **Aynı içerik:** Tek snapshot yazılır. Seçim sırası:
  1. en erken `collected_at`
  2. eşitlikte en küçük `collection_id` (metin sırası)
  3. sonra `(partition, offset)`

  Sonuç girdi sırasından bağımsızdır. Önceki bir batch'te yazılmış anahtarın kopyası yazılmaz.
- **Farklı içerik:** `SnapshotConflictError` verilir; query durur, batch yazılmaz, checkpoint ilerlemez. Karantina yoktur.
- **Geç gelen eski kopya:** Daha önce yazılmış anahtarın sonradan gelen, daha erken `collected_at`'li kopyası yazılı satırı değiştirmez. Station Status'ta bunun anlamı şudur: o anlık görüntünün zaman eksenindeki yeri (`collected_at`) gerçek ilk görülme anından geç olur. ASOF eşleştirmesinde SS kaydı daha geç bir SI snapshot'ıyla eşleşebilir. Durum 13.10/3'teki SI durumunun simetriğidir. Karar (27.11.2026): eşleştirmede DuckDB'de hesaplanan `effective_collected_at` kullanılır (2. bölüm); fiziksel `collected_at` değiştirilmez. **Uygulandı** (15. bölüm, 28.11.2026).

### 14.6 Dizinler ve dosyalar

| Öğe | Yol |
| --- | --- |
| Girdi | `data/processed/raw_messages/station_status/` |
| Çıktı | `data/processed/station_status/collected_date=YYYY-MM-DD/batch-NNNNNN.zstd.parquet` |
| Checkpoint | `checkpoint/station_status/` |
| Geçici (staging) | `data/processed/_staging/station_status/batch-NNNNNN/` |

- **Dosya kuralları:** Bölümleme yalnızca `collected_date` ile yapılır. Tarih başına tek dosya yazılır. Idempotent yazım, yarıda kalmış batch dosyasının değiştirilmesi ve checkpoint/çıktı korumaları 13.6 ile aynıdır.
- **Satır sırası:** `system_id`, `source_last_updated` ve `stations` sırasına göredir.

### 14.7 Geçersiz kayıtların izlenmesi

13.7 ile aynıdır. Her batch'in özeti standart çıktıya yazılır. Özette her snapshot için şunlar bulunur:
- yazılan ve reddedilen istasyon sayısı, ret nedenleri
- `record_count − yazılan`
- `OK` / `STALE` / `ANOMALOUS` dağılımı

Kalıcı bir ret veya kalite tablosu yoktur (13.10/2).

### 14.8 Okuma

- **Spark:** `spark.read.parquet("data/processed/station_status")`
- **DuckDB:** `read_parquet('data/processed/station_status/**/*.parquet', hive_partitioning = true)`. Tipler: zaman damgaları TIMESTAMP WITH TIME ZONE, sayaçlar INTEGER, boolean'lar BOOLEAN, `last_reported_raw` ve `last_reported_age_sec` BIGINT.

### 14.9 Gözlenen sonuçlar (27.11.2026)

İlk çalıştırma tek batch'te (batch 0) tamamlandı.

| | Citi Bike | docomo | Bicing | Toplam |
| --- | --- | --- | --- | --- |
| Ham SS mesajı | 4 | 4 | 4 | 12 |
| Geçersiz mesaj | 0 | 0 | 0 | 0 |
| Snapshot | 2 | 2 | 4 | 8 |
| Mükerrer mesaj (aynı içerik) | 2 | 2 | 0 | 4 |
| Yazılan satır | 5.038 | 3.872 | 2.172 | 11.082 |
| Reddedilen istasyon | 0 | 0 | 0 | 0 |
| `OK` | 4.937 | 3.872 | 2.156 | 10.965 |
| `STALE` | 25 (13 + 12) | 0 | 16 (4 × 4) | 41 |
| `ANOMALOUS` | 76 (38 + 38) | 0 | 0 | 76 |
| Kaynaktaki boolean tipi | tamsayı `1/0` | `true/false` | `true/false` | |
| `is_installed = false` | 88 | 0 | 16 | |
| `is_renting = false` / `is_returning = false` | 165 / 165 | 0 / 0 | 24 / 24 | |

- **Dosya:** `collected_date=2026-11-26/batch-000000.zstd.parquet`, 111.666 bayt, tek row group.
- **Doğrulama:** Bütün satırlar ham JSON'dan bağımsız olarak hesaplanan beklenen satırlarla birebir aynı (`verify_station_status.py`, 27/27).
- **Citi Bike:**
  - `ANOMALOUS` satırların hepsinde `last_reported_raw = 86400` (1970-01-02).
  - `OK` satırlarda en büyük yaş 72.373 sn (≈20 saat).
- **Bicing:** `STALE` yaşları 13.872.136–46.003.829 sn (≈160–532 gün).
- **docomo:** Bütün satırlarda yaş 0 (7. bölüm, kural 4).
- **Çekim gecikmesi:** `collected_at − source_last_updated` farkı Citi Bike'ta 90–127 sn, docomo'da 38–74 sn, Bicing'de 10–14 sn. 7. bölüm kural 3'teki değerler aynı günün daha önceki ölçümüdür. Yaş `source_last_updated` üzerinden hesaplandığı için bu fark yaşı etkilemez.

**Gün 6 notu: ikinci çalıştırma, batch 1 (27.11.2026 ~21:46Z).** Replay edilen 6 SS mesajı (11.4) Raw Message Layer'a aktarıldıktan sonra işlendi. Yukarıdaki batch 0 kaydı değişmedi.

| | Citi Bike | docomo | Bicing | Toplam |
| --- | --- | --- | --- | --- |
| Ham SS mesajı (batch 1) | 2 | 2 | 2 | 6 |
| Yeni snapshot | 2 | 2 | 2 | 6 |
| Mükerrer mesaj | 0 | 0 | 0 | 0 |
| Yazılan satır (batch 1) | 5.038 | 3.870 | 1.086 | 9.994 |
| Reddedilen istasyon | 0 | 0 | 0 | 0 |
| `OK` / `STALE` / `ANOMALOUS` (batch 1) | 4.936 / 26 / 76 | 3.870 / 0 / 0 | 1.078 / 8 / 0 | 9.884 / 34 / 76 |
| **Toplam snapshot (batch 0 + 1)** | 4 | 4 | 6 | **14** |
| **Toplam satır (batch 0 + 1)** | 10.076 | 7.742 | 3.258 | **21.076** |
| **Toplam `OK` / `STALE` / `ANOMALOUS`** | 9.873 / 51 / 152 | 7.742 / 0 / 0 | 3.234 / 24 / 0 | **20.849 / 75 / 152** |

- **Dosya:** `collected_date=2026-11-26/batch-000001.zstd.parquet`, 104.705 bayt. Checkpoint `checkpoint/station_status/` batch 1'de.
- **Doğrulama:** `verify_station_status.py` 27/27 (18 ham mesaj, 14 anahtar, 4 mükerrer mesaj).
- **Citi Bike:** Replay edilen 2 snapshot'ta da (19:15:46Z, 19:30:47Z) aynı 38 istasyon `last_reported_raw = 86400` ile `ANOMALOUS`. Kayıtlar reddedilmedi (6.2, kural 8). 4 Citi Bike snapshot'ının hepsinde aynı 38 istasyon.

### 14.10 Açık konular

1. 13.10'daki 1, 2, 6 ve 7 numaralı konular bu katman için de geçerlidir: karantina, kalıcı ret ve kalite tablosu, çakışma sonrası duraklama (bildirim ve runbook yok), Kafka saklama süresi dolmuş mesajların kurtarılması.
2. Geç gelen eski kopyanın `collected_at` etkisi (14.5): karar verildi, `effective_collected_at` kullanılır (2. bölüm). SI–SS ASOF JOIN ile birlikte **uygulandı** (15. bölüm, 28.11.2026).
3. SI–SS ASOF JOIN, `si_matched` alanı (2. bölüm) ve `bikes + docks > capacity` işareti (6.2, kural 9) **uygulandı** (15.4, 15.6, 15.7; 28.11.2026). Bunları sayan kalıcı kalite raporu henüz yok (8.4, 13.10/2).
4. Aynı snapshot'ta aynı `station_id`'nin iki kez geçmesi kontrol edilmez. 27.11.2026 verisinde görülmedi.
5. `is_installed`, `is_renting` ve `is_returning` alanlarının birlikte analizi yapılmaz. Örneğin `is_installed = false` iken `is_renting = true` olan kayıt kontrol edilmez. Bu analiz veri kalitesi aşamasına bırakıldı. docomo'da üç alan da bütün kayıtlarda `true` (10.2).
   - **Kısmi gözlem (Citi Bike, 28.11.2026):** `is_installed = false` olan satırlar 4.272 `ANOMALOUS` (40 istasyon, `last_reported = 86400`) ve 436 `STALE` (6 istasyon). `OK` satırlarında `is_installed = false` yok (10.2). Genel çapraz kontrol hâlâ uygulanmadı.
6. **Citi Bike `last_reported = 86400`:** Kurulu olmayan istasyonların kalite raporunda ayrı bir alt grup olarak gösterilip gösterilmeyeceği karar bekliyor (10.2).
   - **Belirlenmiş olanlar (28.11.2026):** `ANOMALOUS` sınıflandırması (8.2) değişmez. Satırlar silinmez, düzeltilmez; `last_reported` NULL yapılmaz. Bu konu için yeni bir hesaplama, kolon veya ortak şema değişikliği yapılmaz.
   - **Açık olan:** Raporlama aşamasında bu kayıtların ayrı bir alt grup olarak gösterilmesi bir seçenektir. Alt grubun tanımı ve gösterimi bu madde karara bağlandığında belirlenir. Gün 9.5 ölçümünde (28.11.2026) `last_reported_raw = 86400 AND NOT is_installed` koşulu 4.272 `ANOMALOUS` satırın hepsini kapsıyordu; bu bir ölçümdür, tanım değildir.
   - Değerin kurulu olmayan istasyonlar için bir yer tutucu olduğu, sağlayıcı tarafından doğrulanmamış bir yorumdur.

---

## 15. DuckDB zamansal katmanı

### 15.1 Amaç ve kapsam

Bu katman, 2. bölümdeki SI–SS eşleştirme kuralını uygular:
- Her işlenmiş snapshot için `effective_collected_at` hesaplanır.
- Station Status satırları Station Information görüntüleriyle zamansal olarak eşleştirilir (ASOF LEFT JOIN).

Uygulama `src/analytics/temporal_views.py` dosyasındadır.

- **Yalnızca görünüm:** DuckDB görünümleri (VIEW) işlenmiş Parquet katmanlarının üzerinde tanımlanır. Tablo, kalıcı `.duckdb` dosyası veya yeni Parquet dosyası oluşturulmaz. Görünümler her bağlantıda `create_temporal_views(con)` ile yeniden tanımlanır (kullanıcı kararı, 28.11.2026).
- **Parquet dosyaları yalnızca okunur.** Raw Message Layer, işlenmiş katmanlar, Spark checkpoint'leri ve Kafka bu katmandan etkilenmez.
- **Zaman dilimi:** Bağlantıda `SET TimeZone = 'UTC'` ayarlanır. Zaman damgaları TIMESTAMP WITH TIME ZONE'dur.
- **Veri yolu:** Varsayılan olarak `config/settings.yaml` → `paths.processed` (`data/processed`). Fonksiyona başka bir yol da verilebilir.

### 15.2 Görünümler

| Görünüm | Kaynak | Satır (28.11.2026) | İçerik |
| --- | --- | --- | --- |
| `raw_messages_station_information` | `data/processed/raw_messages/station_information/**/*.parquet` | 17 | Raw Message Layer (12.9) |
| `raw_messages_station_status` | `data/processed/raw_messages/station_status/**/*.parquet` | 18 | Raw Message Layer (12.9) |
| `station_information` | `data/processed/station_information/**/*.parquet` | 18.557 | İşlenmiş katman (13.8) |
| `station_status` | `data/processed/station_status/**/*.parquet` | 21.076 | İşlenmiş katman (14.8) |
| `station_information_effective` | `station_information` + `raw_messages_station_information` | 18.557 | SI kolonları + `effective_collected_at` |
| `station_status_effective` | `station_status` + `raw_messages_station_status` | 21.076 | SS kolonları + `effective_collected_at` |
| `station_status_si_asof` | İki `*_effective` görünümü | 21.076 | SS kolonları + `effective_collected_at` + eşleşen SI görüntüsü (15.5) |

İlk dört görünüm `read_parquet(..., hive_partitioning = true)` ile okur. `.crc` ve `_spark_metadata` dosyaları taramaya girmez (12.9).

### 15.3 `effective_collected_at`

SI ve SS görünümleri aynı SQL şablonundan üretilir. Testler iki SQL'in özdeş olduğunu doğrular.

1. **Seçilen snapshot'ın içeriği:** İşlenmiş katmandaki her `(system_id, source_last_updated)` için, satırın `collection_id`'sine ait ve `sha256_valid = true` olan ham mesajın `value_sha256` değeri alınır (13.5). Replay nedeniyle aynı `collection_id` birden fazla ham satırda bulunabilir (12.8); değer tekilleştirilir.
2. **Hesaba katılan ham mesajlar (kullanıcı kararı, 28.11.2026):** Aynı `system_id` ve `source_last_updated` değerine sahip, `sha256_valid = true` olan ve `value_sha256` değeri 1. adımdaki içerikle aynı olan bütün ham mesajlar. SHA-256'sı geçersiz veya içeriği farklı kopyalar sayılmaz.
3. **Değer:** Bu mesajların `MIN(collected_at)` değeri. Snapshot'ın bütün istasyon satırları aynı değeri alır.
4. **Satırlar:** `{feed}_effective`, işlenmiş katmandaki satırları kolonlarıyla birlikte değiştirmeden taşır ve sona `effective_collected_at` kolonunu ekler. Fiziksel `collected_at` değişmez. Mükerrer ham kopyalar satır sayısını çoğaltmaz.
5. **Eşleşen ham mesaj yoksa** (işlenmiş satırın `collection_id`'si ham katmanda bulunmazsa) satır korunur ve `effective_collected_at` NULL olur. Böyle bir SS satırı eşleşmez; böyle bir SI satırı hiçbir SS satırıyla eşleşmez. İşlenmiş satırlar Raw Message Layer'dan üretildiği için bu durum normal akışta oluşmaz. 28.11.2026 verisinde yok (NULL 0).
6. **Yarıda kalmış Spark dosyaları:** DuckDB taraması, Spark günlüğüne girmemiş yarım batch dosyalarını görebilir (12.9). Bu dosyalar aynı Kafka mesajlarını taşıdığı için MIN değerini değiştirmez.

### 15.4 ASOF LEFT JOIN eşleştirmesi

```sql
FROM station_status_effective AS ss
ASOF LEFT JOIN station_information_effective AS si
  ON  ss.system_id  = si.system_id
  AND ss.station_id = si.station_id
  AND ss.effective_collected_at >= si.effective_collected_at
```

- **Eşleşme düzeyi (kullanıcı kararı, 28.11.2026):** İstasyon bazında. Her SS satırı, aynı `(system_id, station_id)` için `effective_collected_at` değeri SS satırınınkinden küçük veya ona eşit olan en büyük SI satırıyla eşleşir.
- **Eşit zaman eşleşir.** Gelecekteki bir SI görüntüsü hiçbir zaman eşleşmez.
- **Karşılaştırılan zaman toplama zamanıdır** (`effective_collected_at`, 2. bölüm). `source_last_updated` ve `last_reported` eşleştirmede kullanılmaz (7. bölüm). Bu yüzden eşleşen SI'nin `source_last_updated` değeri SS'ninkinden büyük olabilir. 28.11.2026 verisinde Bicing'in 2 SS snapshot'ı (1.086 satır) bu durumda: örneğin SS `last_updated` 19:31:06Z, eşleşen SI 19:31:11Z. Toplama sırası ise SI önce: 19:31:19.551Z ≤ 19:31:19.677Z.
- **En güncel SI snapshot'ında olmayan istasyon:** Daha eski bir SI snapshot'ındaki kaydıyla eşleşir. Kullanılan görüntü `si_source_last_updated` ve `si_collection_id` kolonlarında görünür. 28.11.2026 verisinde bu durum 0 satırda görüldü.
- **Belirsizlik yoktur:** SI'de `(system_id, station_id, effective_collected_at)` benzersizdir (15.9).

### 15.5 `station_status_si_asof` şeması

İlk 16 kolon `station_status_effective` ile aynıdır: 14.2'deki 15 kolon ve `effective_collected_at`. SS satırları değiştirilmeden, silinmeden ve çoğaltılmadan taşınır. Sonraki kolonlar:

| Kolon | DuckDB tipi | Kaynak |
| --- | --- | --- |
| `si_collection_id` | VARCHAR | Eşleşen SI satırının `collection_id`'si |
| `si_source_last_updated` | TIMESTAMP WITH TIME ZONE | Eşleşen SI snapshot'ının `source_last_updated` değeri |
| `si_effective_collected_at` | TIMESTAMP WITH TIME ZONE | Eşleşen SI satırının `effective_collected_at` değeri |
| `name` | VARCHAR | SI |
| `lat` | DOUBLE | SI |
| `lon` | DOUBLE | SI |
| `capacity` | INTEGER | SI |
| `si_matched` | BOOLEAN | 15.6 |
| `capacity_exceeded` | BOOLEAN | 15.7 |

### 15.6 `si_matched`

- `si_matched = true`: uygun bir SI satırı bulundu.
- `si_matched = false`: bulunamadı. SS satırı silinmez. Bu durumda 15.5'teki SI kolonları ve `capacity_exceeded` NULL olur (2. bölüm, 8.1).
- Tanım: `si_matched = (si.station_id IS NOT NULL)`. Değer hiçbir zaman NULL değildir.

### 15.7 `capacity_exceeded`

6.2 kural 9 ve 8.1'deki tutarlılık kontrolünün satır düzeyindeki işaretidir.

| Durum | `capacity_exceeded` |
| --- | --- |
| `si_matched = true`, `capacity` ve `num_docks_available` dolu, `num_bikes_available + num_docks_available > capacity` | `true` |
| Aynı koşullarda toplam ≤ `capacity` | `false` |
| `si_matched = false`, `capacity` NULL veya `num_docks_available` NULL | NULL (değerlendirilemez) |

- Karşılaştırma kesindir: toplam `capacity`'ye eşitse `false` olur.
- `capacity = 0` bir değerdir (6.2, kural 4) ve normal şekilde değerlendirilir.
- Toplama BIGINT ile yapılır.
- Satır reddedilmez, silinmez; değerler düzeltilmez.

**Kaynağa göre yorum (Gün 9, 28.11.2026).** Hesaplama üç kaynakta da aynıdır ve değişmedi. Değerin anlamı ise kaynağın `capacity` alanına bağlıdır (10.2):

| Kaynak | Yorum |
| --- | --- |
| Citi Bike | `capacity` GBFS 2.3'teki fiziksel kapasite anlamıyla uyumlu. `true`, fiziksel kapasite tutarlılığının ihlalidir. Kontrol korunur (343 satır; aşım 1–3). |
| docomo | `capacity`, SI üretildiği andaki `bikes + docks` toplamına eşit ölçüldü; sağlayıcı semantiği doğrulanmadı. `true` **fiziksel kapasite ihlali olarak yorumlanamaz.** Değer hesaplanmaya devam eder; NULL yapılmaz. |
| Bicing | Ayrıca incelenmedi. docomo incelemesindeki karşılaştırmada `capacity`, fiziksel bir üst sınır gibi davranıyordu. |

### 15.8 Kullanım

Proje kökünde, `.venv` etkin:

```python
import duckdb
from src.analytics.temporal_views import create_temporal_views

con = duckdb.connect()            # bellekte
create_temporal_views(con)        # data/processed (paths.processed)
con.sql("SELECT * FROM station_status_si_asof LIMIT 5")
```

| Komut | İş |
| --- | --- |
| `python -m src.analytics.temporal_views` | Görünümleri bellekte kurar ve her görünümün satır sayısını yazdırır |
| `python -m src.analytics.verify_temporal_views [--stage station_information\|station_status\|asof\|all]` | Salt okunur bağımsız doğrulama. Çıkış kodu 0 = bütün kontroller geçti |

`create_temporal_views(con, processed_dir=None, feeds=("station_information", "station_status"), include_asof=True)` imzası, tek feed'in görünümlerinin ayrı ayrı kurulmasına da izin verir.

**Bağımsız doğrulama** (`verify_temporal_views.py`) beklenen değerleri görünüm SQL'inden ayrı yazılmış sorgularla hesaplar:
- `effective_collected_at` için ilişkili bir alt sorgu kullanılır.
- ASOF eşleşmesi, ASOF kullanmadan `MAX(...)` ile yeniden hesaplanır.

Doğrulama, `station_information` ve `station_status` aşamalarında 9'ar, `asof` aşamasında 11 kontrol içerir.

### 15.9 Gözlenen sonuçlar (28.11.2026)

Girdi, 13.9 ve 14.9'daki batch 0 + batch 1 verisidir.

| Kontrol | Station Information | Station Status |
| --- | --- | --- |
| `*_effective` satır = işlenmiş katman | 18.557 = 18.557 | 21.076 = 21.076 |
| Snapshot | 13 | 14 |
| Hesaba katılan / dışlanan ham kopya | 17 / 0 | 18 / 0 |
| `effective_collected_at` < / = / > fiziksel `collected_at` | 0 / 18.557 / 0 | 0 / 21.076 / 0 |
| Bağımsız hesapla uyuşmayan snapshot | 0 | 0 |

- **`effective_collected_at` her satırda fiziksel `collected_at`'e eşittir.** Mükerrer mesajların (SI ve SS'de 4'er) hepsi, seçilen çekimden sonra toplanmış. Geç gelen erken kopya (13.10/3, 14.5) bu veride yok. Bu durumdaki davranış yalnızca sentetik testlerle doğrulandı (`tests/test_temporal_views.py`).
- **`station_status_si_asof`:**
  - 21.076 satır, SS ile birebir aynı.
  - **Eşleşen 21.076, eşleşmeyen 0** (Bicing 3.258, Citi Bike 10.076, docomo 7.742).
  - Gelecekteki SI ile eşleşme 0. Eşleşen SI'nin `system_id`, `station_id` ve değerleri birebir doğru.
  - Bağımsız MAX hesabıyla uyuşmayan 0. En güncel SI snapshot'ı dışından eşleşme 0.
  - Kullanılan SI snapshot sayısı: Bicing 6, Citi Bike 3, docomo 4.
- **SS ile eşleşen SI arasındaki süre** (`effective_collected_at` farkı): Bicing 0,13–0,14 sn, docomo 0,37–0,44 sn, Citi Bike 0,23–63,9 sn. Citi Bike'ın 63,9 saniyelik değeri, SI çekimi başarısız olan 19:32 turundan geliyor; o turun SS'si, 19:31:16Z'de toplanan SI snapshot'ıyla (`last_updated` 19:29:44Z) eşleşti.
- **`capacity_exceeded`:**
  - `true` 2: ikisi de Citi Bike; 20 + 8 > 27 (SS 19:29:46Z) ve 15 + 11 > 25 (SS 19:15:46Z).
  - `false` 21.074, NULL 0.
  - Eşleşen `capacity = 0` satırı: Bicing 12, Citi Bike 100, docomo 193. Hiçbirinde aşım yok.
- **Doğrulama:** `verify_temporal_views.py` 29/29 (9 + 9 + 11). Sentetik testler 24/24. Bütün test takımı 323 geçti, 1 atlandı (entegrasyon).
- **Yan etki yok:** Doğrulama öncesi ve sonrası `data/`, `checkpoint/` ve `logs/` altındaki 149 dosyanın SHA-256'sı aynı. Kafka offset'leri değişmedi (17 / 18). `.duckdb` dosyası oluşmadı.

### 15.10 Açık konular

1. **Boş katman:** Bir feed'in Parquet dizininde hiç dosya yoksa `read_parquet` görünümü oluşturulamaz (`IO Error: No files found`). Temiz bir kurulumda ilk işlemeden önce `create_temporal_views` hata verir. Ele alınmadı.
2. **Kalıcı veritabanı yok:** Dashboard veya başka bir tüketici görünümleri her bağlantıda yeniden kurmalıdır. Kalıcı `data/warehouse/*.duckdb` dosyası sonraki bir aşamada değerlendirilebilir.
3. **Kalite raporu:** `si_matched = false` ve `capacity_exceeded = true` sayılarını raporlayan kalıcı bir çıktı yoktur (8.4, 13.10/2).
4. **Geç gelen erken kopya** gerçek veride henüz gözlenmedi (15.9). Davranış sentetik testlerle güvence altında.
5. **İstasyon bazında eşleşme** (15.4), en güncel SI snapshot'ından çıkarılmış bir istasyonu eski kaydıyla eşleştirir. Bu satırları ayrıca işaretleyen bir kolon yoktur; `si_source_last_updated` ile tespit edilebilir.
6. **Performans:** Görünümler her sorguda Parquet dosyalarını yeniden tarar. Veri hacmi büyüdüğünde ölçülmesi gerekir. 28.11.2026'da ölçülmedi.
7. **docomo `capacity_exceeded`:** Kalite ve analitik raporlarda nasıl gösterileceği karar bekliyor (10.2, 15.7).
   - **Belirlenmiş olanlar (28.11.2026):** Hesaplama (15.7) değişmez. Değerler NULL yapılmaz ve silinmez. docomo için bu değer fiziksel kapasite ihlali olarak yorumlanmaz. Bu konu için yeni bir hesaplama, kolon veya ortak şema değişikliği yapılmaz.
   - **Açık olan:** Raporlarda kaynak semantiği uyarısıyla gösterilmesi değerlendirilecek.
   - Sağlayıcının (docomo / ODPT) alan tanımı doğrulanmadı.

---

## 16. Değişiklik geçmişi

Tablolardaki bölüm numaraları ilgili sürümdeki numaralardır.

| Sürüm | Tarih | Özet |
| --- | --- | --- |
| 1.0 | 22.11.2026 | İlk nihai sözleşme. Kaynaklar: docomo, Oslo Bysykkel, Vélo'v. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.0.md](GBFS_Nihai_Veri_Sozlesmesi_v1.0.md) |
| 1.1 | 26.11.2026 | Kaynaklar Citi Bike, docomo ve Bicing olarak değişti. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.1.md](GBFS_Nihai_Veri_Sozlesmesi_v1.1.md) |
| 1.2 | 26.11.2026 | Kafka mesaj modeli, `kafka_delivery` bölümü, teslimat, replay, backfill ve veri saklama belgelendi. Kaynaklar ve ortak şema değişmedi. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.2.md](GBFS_Nihai_Veri_Sozlesmesi_v1.2.md) |
| 1.3 | 26.11.2026 | Spark Raw Message Layer (12. bölüm) belgelendi. İşlenmiş katman henüz yok. Kaynaklar, ortak şema ve Kafka mesaj modeli değişmedi. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.3.md](GBFS_Nihai_Veri_Sozlesmesi_v1.3.md) |
| 1.4 | 27.11.2026 | Station Information işlenmiş katmanı (13. bölüm) belgelendi. 3. bölüme `collected_at`, `collected_date` ve tip kuralları eklendi. Kaynaklar, Kafka mesaj modeli ve Raw Message Layer değişmedi. Station Status işlenmiş katmanı henüz yok. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.4.md](GBFS_Nihai_Veri_Sozlesmesi_v1.4.md) |
| 1.5 | 27.11.2026 | Station Status işlenmiş katmanı (14. bölüm) belgelendi. 4. bölüme `collected_at`, `collected_date` ve tip kuralları eklendi. `last_reported` TIMESTAMP aralığı kuralı ve yaşın referans zamanı yazıldı. Kaynaklar, Kafka mesaj modeli, Raw Message Layer ve Station Information katmanı değişmedi. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.5.md](GBFS_Nihai_Veri_Sozlesmesi_v1.5.md) |
| 1.6 | 28.11.2026 | DuckDB zamansal katmanı (15. bölüm) belgelendi: `effective_collected_at` görünümleri, SI–SS ASOF LEFT JOIN, `si_matched`, `capacity_exceeded`. 2. bölümde ham mesaj seçimi kararı yazıldı. Gün 6 replay ve batch 1 sonuçları tarihli notlarla eklendi. Kaynaklar, Kafka mesaj modeli, Raw Message Layer ve iki işlenmiş katmanın kuralları değişmedi. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.6.md](GBFS_Nihai_Veri_Sozlesmesi_v1.6.md) (commit `ac9066d`'deki metinle bayt bayt aynı) |
| 1.7 | 28.11.2026 | Gün 9 veri kalitesi bulguları belgelendi: docomo `capacity` davranışı, Citi Bike `last_reported = 86400` (40 istasyon) ve Citi Bike `capacity_exceeded`. 12.8'deki mükerrer tanımı netleştirildi. Gün 8'in sürekli çalışma bileşenleri belgelendi (11.6). Hesaplama kuralları, eşikler, ortak şema, Kafka mesaj modeli ve katmanların işleme kuralları değişmedi. |

**v1.6 → v1.7 değişiklikleri:**

| Bölüm | v1.6 | v1.7 |
| --- | --- | --- |
| Başlık | Sürüm 1.6; doğrulama kaynakları 15. bölüme kadar | Sürüm 1.7. v1.6 arşiv bağlantısı. v1.7'nin kapsamı. 11.6 ve Gün 9 bulgularının doğrulama kaynağı. |
| 2 | Çalıştırma sırası: "Replay yalnızca açıkça onaylandığında çalıştırılır" | Gün 8 notu eklendi: Collector Service'teki otomatik replay. Sürekli çalışmada sıranın her kayıt için garanti edilemediği ve etkiyi `effective_collected_at`'in giderdiği yazıldı. Onaylı sıra kaydı değişmedi. |
| 8.2 | 26.11.2026 gözlemleri | 28.11.2026 gözlemleri eklendi: Citi Bike kalite dağılımı, 40 istasyon, bağımsız yeniden hesapta uyuşmazlık 0. Koşullar ve eşikler değişmedi. |
| 8.4 | Madde 4: `bikes + docks > capacity` ihlalleri | docomo notu eklendi: fiziksel kapasite ihlali olarak yorumlanmaz |
| 10.2 | Citi Bike: "38 istasyonda `last_reported` 2000 öncesi" | 28.11.2026'da 40 istasyon. Yeni satırlar: Citi Bike `capacity_exceeded`, docomo `capacity`. Tablonun altına üç kaynak notu eklendi; her notta ölçülen davranış, doğrulanmayan yorum ve kural ayrı yazıldı. |
| 11.3 | "Replay … tek seferlik bir komuttur; scheduler yoktur" | Otomatik replay'e (11.6) ve Raw Message Layer mükerrerlerine (12.8) referans eklendi. Replay kuralları değişmedi. |
| 11.5 | Loglar: `collector.log`, `replay.log` | Sürekli çalışmanın günlük logları (14 gün) ve servis durum dosyaları eklendi |
| 11.6 (yeni) | — | Collector Service, otomatik replay, Spark Runner ve birleşik pilot sonuçları. Veri modelinin değişmediği yazıldı. |
| 12.7, 13.4 | "Scheduler yoktur" | Komut elle veya Spark Runner ile çalıştırılır; tetikleme kuralları değişmedi |
| 12.8 | Tekil anahtar `(topic, partition, offset)` "çifti" | "Üçlüsü" olarak düzeltildi. Durum tablosu eklendi: aynı `collection_id` ve aynı SHA-256 hata değil; farklı SHA-256 çelişki. `verify_raw_messages.py` doğrulaması eklendi (Gün 9, 27/27). Kural değişmedi. |
| 14.10 | 5 madde | Madde 5'e Citi Bike `is_installed` gözlemi; yeni madde 6: yer tutucu `last_reported`'ın raporda ayrı gösterilmesi (karar bekliyor) |
| 15.7 | Hesaplama kuralı | Kaynağa göre yorum tablosu eklendi. Hesaplama değişmedi. |
| 15.10 | 6 madde | Yeni madde 7: docomo `capacity_exceeded`'in raporda nasıl gösterileceği (karar bekliyor) |
| 16 | v1.6 satırı | v1.7 satırı ve bu tablo eklendi. v1.6 satırına arşiv bağlantısı eklendi. Önceki tablolar değişmedi. |

Bölüm 1, 3–7, 8.1, 8.3, 9, 10.1, 10.3, 10.4, 11.1, 11.2, 11.4, 12.1–12.6, 12.9, 13.1–13.3, 13.5–13.10, 14.1–14.9 ve 15.1–15.6, 15.8, 15.9 değişmedi.

**v1.7 düzeltmeleri (28.11.2026, Gün 9.6; sürüm numarası değişmedi):** Yalnızca yanlış yazılmış iki sayı düzeltildi ve iki açık konunun belirlenmiş sınırları yazıldı. Bulguların yorumu, kod, şema ve kurallar değişmedi.

| Bölüm | Değişiklik |
| --- | --- |
| Başlık, 16 | v1.6 arşivi oluşturuldu ([GBFS_Nihai_Veri_Sozlesmesi_v1.6.md](GBFS_Nihai_Veri_Sozlesmesi_v1.6.md); commit `ac9066d`'deki metinle bayt bayt aynı); "git geçmişinde" ifadeleri arşiv bağlantısıyla değiştirildi |
| 10.2 (inceleme verisi) | docomo "82 SS snapshot'ı" → **81**; Citi Bike "6 SI snapshot'ı" → **4**. Ham mesaj sayıları (docomo 7 SI / 109 SS, Citi Bike 6 SI / 109 SS) ve aradaki farkın mükerrerlerden geldiği eklendi. |
| 10.2 (Citi Bike `capacity`) | W 54 St & 6 Ave: "6 SI snapshot'ının hepsinde 63" → 4 SI snapshot'ının ve 6 ham SI mesajının hepsinde 63. 7.557 karşılaştırmanın kaynağı (3 geçiş × 2.519 istasyon) yazıldı. |
| 8.4 (madde 4), 10.2 (docomo kuralı) | "Rapor bu notu gösterir" ifadesi kaldırıldı; gösterim 15.10/7'deki karara bağlandı |
| 14.10/6, 15.10/7 | Karar maddeleri korundu. Belirlenmiş sınırlar (sınıflandırma ve hesaplama değişmez; NULL, silme, yeni kolon yok) ve açık kalan seçenek ayrı yazıldı. 15.10/7'deki seçenekler kullanıcının belirlediği yöne göre yeniden yazıldı: değerlendirilen tek seçenek kaynak semantiği uyarısıyla gösterim. Önceki "değerlendirilemez sayılması" seçeneği listeden çıkarıldı. |

**v1.5 → v1.6 değişiklikleri:**

| Bölüm | v1.5 | v1.6 |
| --- | --- | --- |
| Başlık | Sürüm 1.5; v1.4 ve önceki arşivler; doğrulama kaynakları 14. bölüme kadar | Sürüm 1.6; v1.5 arşivi eklendi; 15. bölümün doğrulama kaynağı; "16. bölümde listelenir" |
| 2 | `effective_collected_at` "henüz uygulanmadı"; ham mesaj seçimi "eşleştirme aşamasında belirlenecek" | "Uygulandı (15. bölüm)"; ham mesaj seçimi kararı yazıldı: `sha256_valid = true` ve seçilen snapshot ile aynı `value_sha256` (kullanıcı kararı, 28.11.2026) |
| 3, 4, 7 | `collected_at` "SI–SS eşleştirmesinde kullanılır" | Eşleştirmede `collected_at`'ten türetilen `effective_collected_at` kullanıldığı yazıldı. Kolonun anlamı değişmedi. |
| 6.2 (kural 9), 8.1 | Kalite raporunda işaretlenir | `capacity_exceeded` (15.7) ve `si_matched` (15.6) referansları eklendi. Kurallar değişmedi. |
| 8.4 | Rapor içeriği | Raporun henüz uygulanmadığını belirten durum notu eklendi |
| 11.4 | 11 kayıt `pending` | Gün 6 notu: 11/11 replay ile `delivered`, yeni offset'ler, yedek yeri. Backfill kaydı değişmedi. |
| 11.5 | Parquet katmanları ve loglar | DuckDB görünümleri satırı eklendi (veri saklamaz, `.duckdb` yok) |
| 13.9, 14.9 | Batch 0 sonuçları | Gün 6 / batch 1 notları ve toplamlar eklendi. Batch 0 kayıtları değişmedi. |
| 13.10/3, 14.5, 14.10/2–3 | "Henüz uygulanmadı" | "Uygulandı (15. bölüm)". 13.10/3'e replay sonrası doğrulama, 14.10/3'e kalıcı kalite raporunun henüz olmadığı eklendi. |
| 15 (yeni) | — | 15.1 amaç ve kapsam; 15.2 görünümler; 15.3 `effective_collected_at`; 15.4 ASOF LEFT JOIN; 15.5 `station_status_si_asof` şeması; 15.6 `si_matched`; 15.7 `capacity_exceeded`; 15.8 kullanım; 15.9 gözlenen sonuçlar; 15.10 açık konular |
| 16 | Değişiklik geçmişi 15. bölümdeydi | 16. bölüm oldu; v1.6 satırı, v1.5 arşiv bağlantısı ve bu tablo eklendi. Önceki tablolar değişmedi. |

Bölüm 1, 5, 6.1, 8.2, 8.3, 9, 10, 11.1–11.3, 12 ve 13.1–13.8, 14.1–14.4, 14.6–14.8 değişmedi.

**v1.4 → v1.5 değişiklikleri:**

| Bölüm | v1.4 | v1.5 |
| --- | --- | --- |
| Başlık | Sürüm 1.4; v1.3 ve önceki arşivler | Sürüm 1.5; v1.4 arşivi eklendi; 14. bölümün doğrulama kaynağı |
| 4 | 13 alan; tip uyuşmazlığının sonucu yazılı değildi; satır sırası farklıydı | `collected_at` ve `collected_date` eklendi (15 alan); satırlar işlenmiş katmandaki kolon sırasına göre dizildi (`collection_id` 3. sırada). `station_id`, sayaç, boolean ve `last_reported` için JSON tip şartları yazıldı. `num_docks_available` için JSON `null` = NULL. `last_reported_age_sec` için `collected_at` ve sistem saati kullanılmadığı yazıldı. |
| 6.2 (kural 8) | "`last_reported` NULL yapılmaz" | TIMESTAMP aralığı dışındaki değer (ms/µs birimi) dönüştürülmez, kayıt reddedilir; aralık içindeki anormal değerler `ANOMALOUS` olarak korunur (kullanıcı kararı, 27.11.2026) |
| 8.1 | — | "`last_reported` TIMESTAMP aralığının dışında → reddedilir" satırı |
| 8.2 | Koşullar ve eşikler | Referans zamanın `source_last_updated` olduğu (kullanıcı kararı, 27.11.2026), karşılaştırmaların kesin olduğu ve eşiklerin `settings.yaml` ile kod arasındaki eşitlik kontrolü eklendi. Koşullar ve eşikler değişmedi. |
| 11.5 | SI katmanı satırı | Station Status işlenmiş katmanı satırı eklendi |
| 12.8 | "Station Status için henüz uygulanmadı" | Station Status için 14.5'te uygulandı |
| 13.10 | 4. ve 5. maddeler yanlışlıkla iki kez yazılmıştı; 5. madde "SS uygulanmadı" | Tekrarlanan maddeler kaldırıldı; 5. madde "14. bölümde uygulandı" oldu. v1.4 arşivi hatayla birlikte olduğu gibi saklanır. |
| 14 (yeni) | — | 14.1 amaç ve akış; 14.2 Parquet şeması; 14.3 doğrulama; 14.4 streaming; 14.5 mükerrerler; 14.6 dizinler; 14.7 izleme; 14.8 okuma; 14.9 gözlenen sonuçlar; 14.10 açık konular |
| 15 | Değişiklik geçmişi 14. bölümdeydi | 15. bölüm oldu; v1.5 satırı, v1.4 arşiv bağlantısı ve bu tablo eklendi. Önceki tablolar değişmedi. |

Bölüm 1–3, 5, 7, 8.3, 8.4, 9, 10, 11.1–11.4, 12.1–12.7, 12.9 ve 13.1–13.9 değişmedi.

**v1.5 kapanış düzeltmeleri (27.11.2026, Gün 5 kapanışı; sürüm numarası değişmedi):** Yalnızca onaylanmış kararlar ve açık konular belgelendi. Kod, şema ve kurallar değişmedi.

| Bölüm | Değişiklik |
| --- | --- |
| 2 | `effective_collected_at` kararı (DuckDB'de, Raw Message Layer'dan `MIN(collected_at)`, anahtar `(system_id, source_last_updated)`; fiziksel `collected_at` değişmez; henüz uygulanmadı) ve onaylı çalıştırma sırası eklendi |
| 13.10 | Madde 3'e karar yazıldı; madde 6'ya bildirim/runbook eksikliği eklendi; yeni madde 7: Kafka saklama süresi dolmuş mesajlar için kurtarma stratejisi yok |
| 14.5, 14.10 | "Karar bekliyor" ifadeleri karara göre güncellendi; 14.10'a ASOF JOIN'in ve durum alanları çapraz analizinin uygulanmadığı yazıldı |

**v1.3 → v1.4 değişiklikleri:**

| Bölüm | v1.3 | v1.4 |
| --- | --- | --- |
| Başlık | Sürüm 1.3; v1.2, v1.1 ve v1.0 arşivleri | Sürüm 1.4; v1.3 arşivi eklendi; 13. bölümün doğrulama kaynağı |
| 1 | "İstasyon sayısı (26.11.2026)": 2.519 / 1.935 / 542 | Satır "anlık ölçüm, değişkendir" oldu (1.935 veya 1.936; 542 veya 543). İstasyon sayılarının sabit olmadığını belirten not ve ölçüm tablosu eklendi (v1.1 kontrolü ve 26.11.2026 19:16–19:44Z collector çekimleri). |
| 6.2 | Kural 3: JSON `null` belirtilmemişti. Kural 7: metin olmayan `station_id` belirtilmemişti. | Kural 3: JSON `null` = eksik; opsiyonel alanda NULL, zorunlu alanda ret. Kural 7: metin olmayan `station_id` reddedilir. İkisi de kullanıcı kararı (27.11.2026). |
| 8.1 | "Sayaç alanında negatif değer" | `capacity` dahil (kullanıcı kararı, 27.11.2026) |
| 10.1 (kural 3), 10.2 (Bicing) | docomo 1.935; Bicing `stations` = 542 | docomo 1.935 ↔ 1.936; Bicing 542, sonra 543; `_station_count`'un yeniden ölçülmediği notu |
| 3 | 8 alan; tip uyuşmazlığının sonucu yazılı değildi | `collected_at` ve `collected_date` eklendi (10 alan). `station_id` ve `name` için JSON metni, `lat` ve `lon` için JSON sayısı, `capacity` için JSON tamsayısı şartı yazıldı; uymayan kayıt reddedilir. `capacity` için JSON `null` = NULL. `collection_id` mükerrerlerde seçilen çekimdir. |
| 11.5 | Kafka, `data/raw`, Raw Message Layer ve log satırları | Station Information işlenmiş katmanı satırı eklendi |
| 12.8 | "Mükerrerlerin ayıklanması … henüz uygulanmadı" | Station Information için 13.5'te uygulandı; Station Status için henüz yok |
| 13 (yeni) | — | 13.1 amaç ve akış; 13.2 Parquet şeması; 13.3 doğrulama kuralları; 13.4 streaming ve checkpoint; 13.5 mükerrerler ve tutarsızlık; 13.6 dizinler ve idempotent yazım; 13.7 geçersiz kayıtların izlenmesi; 13.8 okuma; 13.9 gözlenen sonuçlar; 13.10 açık konular |
| 14 | Değişiklik geçmişi 13. bölümdeydi | 14. bölüm oldu; v1.4 satırı, v1.3 arşiv bağlantısı ve bu tablo eklendi. Önceki tablolar değişmedi. |

Bölüm 2, 4, 5, 7, 8.2–8.4, 9, 10.3, 10.4, 11.1–11.4 ve 12.1–12.7, 12.9 değişmedi.

**v1.2 → v1.3 değişiklikleri:**

| Bölüm | v1.2 | v1.3 |
| --- | --- | --- |
| Başlık | Sürüm 1.2; v1.1 ve v1.0 arşivleri | Sürüm 1.3; v1.2, v1.1 ve v1.0 arşivleri; 12. bölümün doğrulama kaynağı |
| 11.5 | Kafka, `data/raw` ve log satırları | Raw Message Layer satırı ve Kafka saklama süresi notu eklendi |
| 12 (yeni) | — | 12.1 amaç; 12.2 Parquet şeması; 12.3 header kolonları; 12.4 SHA-256; 12.5 `collected_date` ve bölümleme; 12.6 dizinler ve sıkıştırma; 12.7 streaming ve checkpoint; 12.8 mükerrerler; 12.9 okuma |
| 13 | Değişiklik geçmişi 12. bölümdeydi | 13. bölüm oldu; v1.3 satırı ve bu tablo eklendi. Önceki tablolar değişmedi. |

Bölüm 1–10 ve 11.1–11.4 değişmedi.

**v1.1 → v1.2 değişiklikleri:**

| Bölüm | v1.1 | v1.2 |
| --- | --- | --- |
| Başlık | Sürüm 1.1; v1.0 arşiv bağlantısı | Sürüm 1.2; v1.1 ve v1.0 arşiv bağlantıları; Kafka davranışının doğrulama kaynağı |
| 9.4 | Dosya düzeni açık konu; gövdesiz çekim tanımı "bağlantı kurulamayan" | Dosya düzeni, metadata bölümleri, atomik yazım; başarısız çekimlerin hiçbirinde gövde saklanmaz; saklama 11.5'e bağlandı |
| 10.1 (kural 4) | Yalnızca sonraki döngüde tekrar | Çekim içi retry kuralları (3 deneme, üstel bekleme, `Retry-After` en fazla 30 sn) ve yapılandırma anahtarları |
| 10.4 | v1.1 çelişkileri | v1.2 çelişkileri (4 madde) eklendi |
| 11 (yeni) | — | 11.1 mesaj modeli; 11.2 `kafka_delivery`; 11.3 teslimat ve replay; 11.4 backfill; 11.5 veri saklama |
| 12 | Değişiklik geçmişi 11. bölümdeydi | 12. bölüm oldu; v1.2 satırı ve bu tablo eklendi. v1.0 → v1.1 tablosu değişmedi. |

Bölüm 1–8, 9.1–9.3, 10.2 ve 10.3 değişmedi.

**v1.0 → v1.1 değişiklikleri:**

| Bölüm | v1.0 | v1.1 |
| --- | --- | --- |
| Başlık | Sürüm 1.0, 22.11.2026 | Sürüm 1.1, 26.11.2026; v1.0 arşiv bağlantısı |
| 1 | docomo, Oslo, Vélo'v; `system_id` = `docomo-cycle-tokyo`, `oslobysykkel`, `lyon` | Citi Bike, docomo, Bicing; `system_id` = `citi_bike`, `docomo_tokyo`, `bicing`. Beslemedeki `system_id`, saat dilimleri (America/New_York, Asia/Tokyo, Europe/Madrid), diller (`en`, `ja`, `en`), ttl değerleri ve 9 endpoint güncellendi. Citi Bike alan adı ve Bicing `/v2/` kuralları eklendi. |
| 2 | `station_id` "üç kaynakta sayısal" | Biçim farkları (UUID / sayısal) yazıldı. SI–SS eşleştirme kuralı ve `si_matched` alanı eklendi. 12 alan kontrolü yeni kaynaklarla yinelendi. |
| 3, 5 | İzin verilen `system_id` ve `language` değerleri eski kaynaklara göre | Yeni değerler |
| 6.2 | Kural 1: "ham JSON saklanıyorsa"; kural 5: "üç kaynak `true/false`"; kural 6: Vélo'v örneği; kural 10: Oslo ve Vélo'v ek alanları | Kural 1: ham veri tanımı 9.4'e bağlandı; kural 5: boolean normalizasyonu ve Citi Bike `1/0` gözlemi; kural 6: genel kural; kural 7: UUID notu; kural 10: Citi Bike ve Bicing ek alanları |
| 7 | Aralık gerekçesi docomo 60 sn; Vélo'v ttl notları; saat sapması gözlemi 22.11 | SS 60 sn, SI 86400 sn; ttl: Citi Bike 60, docomo 60, Bicing 0; saat sapması gözlemi 26.11; `collected_at` SI–SS eşleştirmesinde kullanılır. |
| 8.1, 8.2, 8.4 | — | `si_matched` kuralı, Bicing `_station_count` örneği, Citi Bike ve Bicing `last_reported` gözlemleri. Eşikler değişmedi. |
| 8.3 | Vélo'v `station_id = "2"` istisnası | İstisna kaldırıldı; liste boş. İstisna mekanizması ve "genel (0,0) kuralı yok" kararı korundu. |
| 9 | Oslo ve Vélo'v lisansları; Oslo ve Vélo'v ham verisi koşullu paylaşılabilir | Citi Bike (kısmen doğrulandı) ve Bicing (doğrulanmadı) lisans durumu; yeni kaynak gösterme metinleri; üç kaynakta `raw_data_public: false`; 9.4 ham veri saklama bölümü eklendi. |
| 10.1, 10.2 | Oslo `Client-Identifier`, Oslo ve Vélo'v istisnaları | `Client-Identifier` kaldırıldı. Citi Bike ve Bicing istisnaları eklendi. docomo satırları 26.11 gözlemiyle teyit edildi ve dil satırı eklendi. HTTP zaman aşımları eklendi. |
| 10.3 | Citi Bike ve Bicing çıkarılmış kaynak | Oslo ve Vélo'v çıkarılmış kaynak; Citi Bike ve Bicing'in yeniden eklenme notu |
| 10.4 | v1.0 çelişkileri (8 madde) | v1.0 maddeleri arşive yönlendirildi; v1.1 çelişkileri (7 madde) eklendi. |
| 11 | — | Değişiklik geçmişi bölümü eklendi. |

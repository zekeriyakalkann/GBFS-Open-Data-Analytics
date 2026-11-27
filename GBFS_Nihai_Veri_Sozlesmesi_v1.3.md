# GBFS 2.3 Nihai Veri Sözleşmesi

**Proje:** GBFS ile Dünya Bisiklet Paylaşım Sistemlerinin Canlı Akışı
**Sürüm:** 1.3 · **Tarih:** 26.11.2026 · **Önceki sürümler:** 1.2, 1.1 ve 1.0, değiştirilmeden [GBFS_Nihai_Veri_Sozlesmesi_v1.2.md](GBFS_Nihai_Veri_Sozlesmesi_v1.2.md), [GBFS_Nihai_Veri_Sozlesmesi_v1.1.md](GBFS_Nihai_Veri_Sozlesmesi_v1.1.md) ve [GBFS_Nihai_Veri_Sozlesmesi_v1.0.md](GBFS_Nihai_Veri_Sozlesmesi_v1.0.md) dosyalarında saklanır.

Bu sürüm v1.2'nin yerine geçer. Kaynaklar, ortak şema ve Kafka mesaj modeli değişmedi. v1.3, uygulanmış Spark Raw Message Layer'ı belgeler (12. bölüm). Station Information ve Station Status işlenmiş katmanı (3. ve 4. bölümler) henüz uygulanmadı. Bütün değişiklikler 13. bölümde listelenir.

Bu belgedeki adresler, sayılar ve tipler gerçek HTTP isteklerine dayanır. Ölçümlerin tarihi yanlarında belirtilir: 22.11.2026 (Gün 1 doğrulama raporları) veya 26.11.2026 (v1.1 kontrolü). 11. bölümdeki Kafka davranışı, `src/kafka/` ve `src/collectors/` kodundan ve 26.11.2026'daki gerçek çalışmalardan doğrulanmıştır. 12. bölüm, `src/processors/raw_messages.py` kodundan ve 26.11.2026'daki çalıştırmalardan doğrulanmıştır. Doğrulanamayan konular ayrıca "doğrulanmadı" diye işaretlenmiştir.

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
| İstasyon sayısı (26.11.2026) | 2.519 | 1.935 | 542 |
| `station_status` ttl (26.11.2026) | 60 sn | 60 sn | 0 sn |
| Erişim | Anahtarsız, özel başlık yok | Anahtarsız, özel başlık yok | Anahtarsız, özel başlık yok |

Saat dilimleri her sistemin `system_information.timezone` değeriyle aynıdır (26.11.2026). Proje `system_id` değerleri projenin kendi anahtarlarıdır; beslemedeki `system_id` ile aynı değildir.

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
| `station_id` | STRING | Evet | `stations[].station_id` | Olduğu gibi saklanır. Sayıya çevrilmez. |
| `name` | STRING | Evet | `stations[].name` | UTF-8. Çeviri ve normalleştirme yapılmaz. Boş metin (`""`) eksik sayılmaz; olduğu gibi saklanır. |
| `lat` | DOUBLE | Evet | `stations[].lat` | WGS84. JSON tamsayısı da kabul edilir ve DOUBLE'a çevrilir. −90..90 dışındaki kayıt reddedilir. |
| `lon` | DOUBLE | Evet | `stations[].lon` | WGS84. JSON tamsayısı da kabul edilir. −180..180 dışındaki kayıt reddedilir. |
| `capacity` | INTEGER | Hayır | `stations[].capacity` | Yoksa NULL. `0` geldiği gibi saklanır. |
| `source_last_updated` | TIMESTAMP (UTC) | Evet | Dosyanın `last_updated` alanı | POSIX saniyeden dönüştürülür. |
| `collection_id` | STRING | Evet | Collection Metadata | Bu kaydı üreten çekim |

---

## 4. Station Status

**Kaynak:** `station_status.json`

| Alan | Mantıksal tip | Zorunlu | Kaynak | Kural |
| --- | --- | --- | --- | --- |
| `system_id` | STRING | Evet | Yapılandırma | Station Information ile aynı değer |
| `station_id` | STRING | Evet | `stations[].station_id` | Olduğu gibi saklanır. |
| `num_bikes_available` | INTEGER | Evet | `stations[].num_bikes_available` | Negatif değer gelirse kayıt reddedilir. |
| `num_docks_available` | INTEGER | Hayır | `stations[].num_docks_available` | Spesifikasyonda koşullu zorunlu. Yoksa NULL. |
| `is_installed` | BOOLEAN | Evet | `stations[].is_installed` | `true/false` ve `1/0` BOOLEAN'a çevrilir (6.2, kural 5). |
| `is_renting` | BOOLEAN | Evet | `stations[].is_renting` | Aynı kural |
| `is_returning` | BOOLEAN | Evet | `stations[].is_returning` | Aynı kural |
| `last_reported_raw` | BIGINT | Evet | `stations[].last_reported` | Kaynaktaki sayı, değiştirilmeden |
| `last_reported` | TIMESTAMP (UTC) | Evet | `last_reported_raw` | Her zaman dönüştürülür. NULL yapılmaz. |
| `last_reported_age_sec` | BIGINT | Evet | Hesaplanır | `source_last_updated − last_reported_raw`, saniye cinsinden |
| `last_reported_quality` | STRING | Evet | Hesaplanır | `OK`, `STALE` veya `ANOMALOUS` (bkz. 8.2) |
| `source_last_updated` | TIMESTAMP (UTC) | Evet | Dosyanın `last_updated` alanı | POSIX saniyeden dönüştürülür. |
| `collection_id` | STRING | Evet | Collection Metadata | Bu kaydı üreten çekim |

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
3. **Opsiyonel alan eksikse NULL yazılır.** Bu grupta `capacity`, `num_docks_available` ve Collection Metadata'daki opsiyonel alanlar var.
4. **`0` ve boş metin birer değerdir, eksiklik değildir.** `capacity = 0`, `name = ""` ve `lat = 0` NULL'a çevrilmez. Kayıt da bu yüzden reddedilmez.
5. **Boolean normalizasyonu.** Yalnızca JSON `true` ve `false` değerleri ile JSON tamsayıları `1` ve `0` kabul edilir: `true` ve `1` → `TRUE`, `false` ve `0` → `FALSE`. Bunların dışındaki her değer geçersizdir ve kayıt reddedilir; örneğin `"true"` veya `"1"` metinleri ya da `2` gibi başka tamsayılar. GBFS 2.3 Boolean tipini `true/false` olarak tanımlar. 26.11.2026 itibarıyla Citi Bike üç boolean alanda tamsayı `1/0` gönderiyor; docomo ve Bicing ise `true/false` gönderiyor.
6. **Sayısal tipler:** `lat` ve `lon` JSON'da tamsayı gelebilir; bu değerler DOUBLE'a çevrilir. 26.11.2026'da Citi Bike ve Bicing'deki bütün değerler ondalıklıydı; kural genel olarak geçerlidir. Sayaç alanları INTEGER'dır. POSIX zaman damgaları BIGINT olarak okunur.
7. **`station_id` her zaman STRING'dir.** UUID biçiminde (Citi Bike) ya da sayısal görünümlü (docomo, Bicing) olması fark etmez; sayıya çevrilmez.
8. **`last_reported` NULL yapılmaz.** Ham değer, dönüştürülmüş zaman, yaş ve kalite bayrağı birlikte saklanır (4. ve 8. bölümler).
9. **Tutarlılık ihlali kaydı reddettirmez.** Örneğin `num_bikes_available + num_docks_available > capacity` olan satırlar korunur ve yalnızca kalite raporunda işaretlenir.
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
| `collected_at` | Toplayıcının yanıtı aldığı an | Toplayıcının saati (UTC) | Zaman serisinin ana ekseni; gecikme hesabı; SI–SS eşleştirmesi (2. bölüm) |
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
| Sayaç alanında negatif değer | Kayıt reddedilir. |
| Geçersiz boolean değeri | Kayıt reddedilir. |
| `gbfs_version` ≠ `2.3` | Uyarı üretilir. Kayıtlar yazılır, çekim raporda işaretlenir. |
| `bikes + docks > capacity` | Kayıt korunur, raporda işaretlenir. |
| SS'de olup SI'da karşılığı olmayan istasyon (veya tersi) | Satır silinmez, raporda işaretlenir. SS kaydı için `si_matched = false` (2. bölüm). |
| İstasyon sayısı | Her zaman `stations` dizisinden hesaplanır. Kaynağın kendi toplam alanları kullanılmaz (örnek: Bicing `_station_count`, 10.2). |

### 8.2 `last_reported` kalite bayrağı

| Değer | Koşul |
| --- | --- |
| `ANOMALOUS` | `last_reported_raw < min_valid_epoch`, ya da `last_reported_raw > source_last_updated + future_tolerance_sec` |
| `STALE` | Anormal değil, ve `last_reported_age_sec > stale_after_sec` |
| `OK` | Geri kalan her durum |

Eşikler ayarlanabilir parametrelerdir. Varsayılan değerler:

| Parametre | Varsayılan |
| --- | --- |
| `min_valid_epoch` | `946684800` (2000-01-01T00:00:00Z) |
| `future_tolerance_sec` | `300` |
| `stale_after_sec` | `86400` (24 saat) |

26.11.2026 gözlemleri:
- Citi Bike'ta 38 istasyonun değeri 2000 öncesine düşüyor; en küçük değer `86400`. Bu kayıtlar `ANOMALOUS` olur.
- Citi Bike'ta 14, Bicing'de 4 istasyonun değeri 24 saatten eski. Bu kayıtlar `STALE` olur.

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
4. `bikes + docks > capacity` ihlalleri.
5. SI ile SS arasındaki istasyon kümesi farkları ve `si_matched = false` olan SS kayıtlarının sayısı.
6. `gbfs_version` uyarıları.
7. Bilinen istisnalar listesi ve her istisnanın güncel değerleri (8.3).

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
| 3 | İstasyon kümesi zamanla değişiyor (docomo: 22.11.2026'da 11 dakikada 1.940'tan 1.937'ye, 26.11.2026'da 1.935). | Station Information 86400 sn'de bir yenilenir. Karşılığı olmayan satırlar silinmez, işaretlenir (2. bölüm, SI–SS eşleştirme kuralı). |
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
| Citi Bike | 38 istasyonda `last_reported` 2000 öncesine düşüyor; en küçük değer `86400` (26.11.2026). | `ANOMALOUS` olarak işaretlenir; NULL yapılmaz (8.2). |
| Citi Bike | 25 istasyonda `capacity = 0` (26.11.2026) | NULL'a çevrilmez (6.2, kural 4). |
| Citi Bike | `station_id` UUID biçiminde | STRING olarak saklanır (6.2, kural 7). |
| Citi Bike | Beslemede `en`, `fr` ve `es` dilleri var. | Yalnızca `en` adresleri kullanılır. |
| docomo | `gbfs.json` yanıtı yaklaşık 5 sn sürdü (22.11.2026). SS yanıtı 26.11.2026'da 4,4 sn sürdü. | Okuma zaman aşımı 15 sn. Yavaş yanıt hata sayılmaz. |
| docomo | `last_reported` her istasyonda `last_updated` ile aynı (22.11 ve 26.11.2026). | Bayatlık analizinde kullanılmaz (7. bölüm, kural 4). |
| docomo | Üç boolean alan bütün istasyonlarda `true` (22.11 ve 26.11.2026). Gerçek durumu yansıtıp yansıtmadıkları doğrulanamadı. | Bu alanlar saklanır. Kalite raporunda not düşülür. |
| docomo | 50 istasyonda `capacity = 0` (22.11.2026) | NULL'a çevrilmez (6.2, kural 4). |
| docomo | Beslemede yalnızca `ja` dili var; `en` beslemesi yok. | `language = ja`. Adresler dil kodu içermez. |
| Bicing | Varsayılan sürüm 3.0 (`/v3.0/`). 2.3 beslemesi `/v2/` yolunda. | Yalnızca 1. bölümdeki `/v2/` adresleri kullanılır. |
| Bicing | SI ve SS adreslerinde `.json` uzantısı yok. | Adresler aynen kullanılır. |
| Bicing | `ttl = 0` (26.11.2026) | Ortak çekim aralığı geçerlidir (7. bölüm, kural 2). |
| Bicing | `system_information._station_count` = 536, `stations` dizisi = 542 (26.11.2026) | İstasyon sayısı `stations` dizisinden hesaplanır (8.1). |
| Bicing | 2 istasyonda `capacity = 0` (26.11.2026) | NULL'a çevrilmez. |
| Bicing | `_` ile başlayan standart dışı alanlar (`_bluetooth_id`, `_ride_code_support`) ve diğer ek alanlar | Ortak şemaya alınmaz (6.2, kural 10). |
| Bicing | Beslemede `en`, `fr`, `ca`, `nl` ve `es` dilleri var. | Yalnızca `en` adresleri kullanılır. |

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
4. **Replay** (`python -m src.kafka.replay`) açıkça çalıştırılan tek seferlik bir komuttur; scheduler yoktur.
   - Yalnızca `raw_file` dolu ve `kafka_delivery.status` `pending` veya `failed` olan kayıtları gönderir.
   - Son `--min-age-sec` saniye (varsayılan 60) içinde oluşmuş ya da denenmiş `pending` kayıtları atlar. Böylece collector'ın o anda gönderdiği kayıtlar ikinci kez gönderilmez.
   - `--dry-run` yalnızca listeler; Kafka'ya bağlanmaz, dosya değiştirmez. `--batch-size` (varsayılan 100) bir flush'ta gönderilecek en fazla mesaj sayısıdır.
5. Replay göndermeden önce ham dosyanın varlığını, `data/raw` içinde olduğunu, bayt sayısını ve SHA-256'sını `raw_file` ile doğrular. Uyuşmazlıkta mesaj gönderilmez.
6. Replay mesajı ilk gönderimle aynı girdilerden üretir: kayıtlı topic, key, timestamp, header'lar ve value. `collection_id` değişmez. Ham JSON dosyası değiştirilmez; yalnızca `kafka_delivery` güncellenir.
7. Replay'in çıkış kodu, gönderilecek kayıt yoksa veya hepsi teslim edildiyse 0, en az bir kayıt teslim edilemediyse veya bütünlük hatası verdiyse 1, yapılandırma hatasında 2'dir. Replay `logs/replay.log`, collector `logs/collector.log` dosyasına yazar.

**Teslim garantisi en az bir kezdir (at-least-once).** Tam olarak bir kez teslim garanti edilmez. Broker'a ulaşıp onayı alınamayan bir mesaj replay ile ikinci kez yazılabilir. `enable.idempotence` yalnızca tek bir producer oturumu içindeki tekrarları önler. **Tüketiciler mükerrer kayıtları `collection_id` header'ıyla ayıklamalıdır**; `content_sha256` ek bir kontrol olarak kullanılabilir. Replay ile gönderilen eski kayıtlar offset sırasında daha geç yer alır. Zaman sıralaması offset'e göre değil, `collected_at`'e göre yapılmalıdır.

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

### 11.5 Veri saklama

| Veri | Yer | Saklama | Sıkıştırma |
| --- | --- | --- | --- |
| Kafka mesajları | `gbfs_kafka-data` Docker volume'ü | Topic `retention.ms` = 604.800.000 (7 gün); `settings.yaml` → `kafka.topic_retention_ms`. Bu süreden eski mesajları broker siler. | gzip (11.1) |
| Ham JSON yanıtları ve metadata | `data/raw/{system_id}/{feed_name}/` (9.4) | Otomatik silme, döndürme veya arşivleme yok; dosyalar elle silinene kadar kalır. Git deposuna eklenmez. | Yok; gövde sunucudan gelen hâliyle yazılır |
| Raw Message Layer (Parquet) | `data/processed/raw_messages/{feed_name}/` (12. bölüm) | Otomatik silme yok. Checkpoint'iyle birlikte korunur (12.7). Git deposuna eklenmez. | ZSTD |
| Loglar | `logs/collector.log`, `logs/replay.log` | Döndürme yok | Yok |

Kafka 7 günden sonra mesajları sildiği için kalıcı kaynak `data/raw` klasörüdür. Spark'ın Kafka'dan okuyup Raw Message Layer'a yazdığı mesajlar, Kafka'dan silindikten sonra da orada kalır. Replay yalnızca `pending` ve `failed` kayıtları gönderir. Kafka'dan saklama süresi dolduğu için silinmiş `delivered` bir kaydı yeniden göndermek için bir mekanizma yoktur. Ham verinin diskte saklanma süresi ve sıkıştırılması açık konudur.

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
- **Tetikleme `availableNow`:** O anda Kafka'da olan yeni mesajlar işlenir (gerekirse birkaç batch'e bölünerek) ve query durur. Scheduler yoktur; komut elle çalıştırılır.
- **`startingOffsets=earliest`:** Yalnızca checkpoint yokken geçerlidir. Sonraki çalıştırmalar checkpoint'teki offset'ten devam eder. Yeni mesaj yoksa veri yazılmaz ve dosyalar değişmez (26.11.2026'da doğrulandı: ikinci çalıştırmada 0 mesaj, 24 dosya birebir aynı).
- **Tam olarak bir kez yazım:** File sink, Spark'ın offset'lerine göre tam olarak bir kez yazar. Yarıda kalan bir batch yeniden çalıştırıldığında `_spark_metadata` günlüğüne girmemiş dosyalar kalabilir. Spark bunları okumaz.
- **Kafka offset'leri:** Spark offset commit etmez; consumer group oluşmaz. Kafka'daki mesajlar değişmez.
- **Kafka 7 gün saklıyor.** Spark daha uzun süre çalıştırılmazsa ve checkpoint'teki offset artık Kafka'da yoksa `failOnDataLoss=true` nedeniyle query hata verip durur. Veri kaybı sessizce geçmez; ne yapılacağına elle karar verilir (11.5).
- **Checkpoint ile çıktı dizini birlikte yönetilir.** Biri silinip diğeri tutulursa query tutarlı biçimde devam edemez. İkisi ya birlikte korunur ya birlikte silinir.

### 12.8 Mükerrer kayıtlar

Ham katman mükerrer kayıtları korur. Replay veya yeniden gönderim nedeniyle aynı `collection_id` farklı offset'lerde birden fazla satır olarak bulunabilir. Bu katmanda tekil anahtar `(topic, partition, offset)` çiftidir. Mükerrerlerin ayıklanması işlenmiş katmanın görevidir ve henüz uygulanmadı.

### 12.9 Okuma

- **Spark:** `spark.read.parquet(<çıktı dizini>)` yalnızca `_spark_metadata` günlüğündeki dosyaları okur.
- **DuckDB:** `read_parquet('data/processed/raw_messages/<feed>/**/*.parquet', hive_partitioning = true)`. Tipler: `value` BLOB, zaman damgaları TIMESTAMP WITH TIME ZONE, `collected_date` DATE. Bu tarama `.crc` ve `_spark_metadata` dosyalarını almaz. Ancak günlüğe girmemiş, yarıda kalmış batch dosyalarını görebilir. Tekil anahtar `(topic, partition, offset)` ile bunlar ayırt edilebilir.

---

## 13. Değişiklik geçmişi

Tablolardaki bölüm numaraları ilgili sürümdeki numaralardır.

| Sürüm | Tarih | Özet |
| --- | --- | --- |
| 1.0 | 22.11.2026 | İlk nihai sözleşme. Kaynaklar: docomo, Oslo Bysykkel, Vélo'v. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.0.md](GBFS_Nihai_Veri_Sozlesmesi_v1.0.md) |
| 1.1 | 26.11.2026 | Kaynaklar Citi Bike, docomo ve Bicing olarak değişti. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.1.md](GBFS_Nihai_Veri_Sozlesmesi_v1.1.md) |
| 1.2 | 26.11.2026 | Kafka mesaj modeli, `kafka_delivery` bölümü, teslimat, replay, backfill ve veri saklama belgelendi. Kaynaklar ve ortak şema değişmedi. Arşiv: [GBFS_Nihai_Veri_Sozlesmesi_v1.2.md](GBFS_Nihai_Veri_Sozlesmesi_v1.2.md) |
| 1.3 | 26.11.2026 | Spark Raw Message Layer (12. bölüm) belgelendi. İşlenmiş katman henüz yok. Kaynaklar, ortak şema ve Kafka mesaj modeli değişmedi. |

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

# GBFS 2.3 Nihai Veri Sözleşmesi

**Proje:** GBFS ile Dünya Bisiklet Paylaşım Sistemlerinin Canlı Akışı
**Sürüm:** 1.0 (nihai) · **Tarih:** 22.11.2026

Bu belge Gün 1'deki dört görevin kararlarını birleştirir. Önceki veri sözleşmesinin (Görev 2) yerine geçer. Görev 3'teki `last_reported` kararı ve Görev 4'teki kaynak seçimi bu belgeye işlenmiştir. Çözülen çelişkiler 10.4'te listelenir.

Bu belgedeki bütün adresler, sayılar ve tipler 22.11.2026'da yapılan gerçek HTTP isteklerine dayanır. Doğrulanamayan konular ayrıca "doğrulanmadı" diye işaretlenmiştir.

---

## 1. Proje veri kaynakları

Proje bu üç sistemi kullanır:

| | docomo bike share | Oslo Bysykkel | Vélo'v |
| --- | --- | --- | --- |
| Ülke / şehir (kıta) | Japonya / Tokyo (Asya) | Norveç / Oslo (Avrupa) | Fransa / Lyon (Avrupa) |
| `system_id` | `docomo-cycle-tokyo` | `oslobysykkel` | `lyon` |
| GBFS sürümü (yanıttaki `version`) | 2.3 | 2.3 | 2.3 |
| Saat dilimi | Asia/Tokyo | Europe/Oslo | Europe/Paris |
| Dil (`gbfs.json` içindeki dil anahtarı) | `ja` | `nb` | `fr` |
| Lisans | CC BY 4.0 | NLOD 2.0 | Licence Ouverte 2.0 |
| İstasyon sayısı (doğrulama anında) | 1.937 | 261 | 467 |
| `station_status` ttl | 60 sn | 15 sn | 5 sn |
| Erişim | Anahtarsız | Anahtarsız. `Client-Identifier` başlığı gönderilir (bkz. 10.2). | Anahtarsız |

**Endpoint adresleri.** Bu adresler doğrulama raporlarından aynen alınmıştır ve her biri HTTP 200 döndürmüştür.

| Sistem | Besleme | Adres |
| --- | --- | --- |
| docomo | gbfs.json | `https://api-public.odpt.org/api/v4/gbfs/docomo-cycle-tokyo/gbfs.json` |
| docomo | station_information | `https://api-public.odpt.org/api/v4/gbfs/docomo-cycle-tokyo/station_information.json` |
| docomo | station_status | `https://api-public.odpt.org/api/v4/gbfs/docomo-cycle-tokyo/station_status.json` |
| Oslo | gbfs.json | `https://gbfs.urbansharing.com/oslobysykkel.no/gbfs.json` |
| Oslo | station_information | `https://gbfs.urbansharing.com/oslobysykkel.no/station_information.json` |
| Oslo | station_status | `https://gbfs.urbansharing.com/oslobysykkel.no/station_status.json` |
| Vélo'v | gbfs.json | `https://download.data.grandlyon.com/files/rdata/jcd_jcdecaux.jcdvelov/gbfs.json` |
| Vélo'v | station_information | `https://download.data.grandlyon.com/files/rdata/jcd_jcdecaux.jcdvelov/station_information.json` |
| Vélo'v | station_status | `https://download.data.grandlyon.com/files/rdata/jcd_jcdecaux.jcdvelov/station_status.json` |

**Sabit kurallar:**
- Periyodik toplama yalnızca `station_information` ve `station_status` adreslerinden yapılır. `gbfs.json` adresleri keşif ve doğrulama içindir.
- Vélo'v için JCDecaux'nun `api.cyclocity.fr` adresleri kullanılmaz. Gerekçe: lisans kaydında adıyla geçen adres Métropole de Lyon'un adresidir (bkz. 10.2).
- Citi Bike ve Bicing proje kaynağı değildir. Onlara özgü kurallar 10.3'te yalnızca tarihçe notu olarak durur.

---

## 2. GBFS 2.3 ortak veri şeması

Ortak şema üç kayıt türünden oluşur:

| Kayıt türü | Kaynak | İçerik | Satır üretimi |
| --- | --- | --- | --- |
| Station Information | `station_information.json` | Seyrek değişen istasyon bilgisi (ad, konum, kapasite) | Her çekimde istasyon başına bir satır |
| Station Status | `station_status.json` | Her çekimde değişen durum (bisiklet ve dok sayısı, hizmet durumu) | Her çekimde istasyon başına bir satır. Eski satırların üzerine yazılmaz. |
| Collection Metadata | Toplayıcı | Her HTTP çekiminin adresi, zamanı ve sonucu | Her çekim için bir satır. Başarısız çekimler de yazılır. |

**Anahtar ve ilişkiler:**
- Bir istasyonun benzersiz anahtarı `(system_id, station_id)` çiftidir. Üç kaynakta da `station_id` sayısal görünümlü bir metindir (docomo "1131", Oslo "9954", Vélo'v "1024"). Bu yüzden `station_id` tek başına sistemler arasında benzersiz değildir.
- İstasyon kayıtları kendi çekim kaydına `collection_id` ile bağlanır.

**Şemadaki 12 GBFS alanı.** Üç kaynağın 15:35 ile 16:05 UTC arasındaki yanıtlarında 12 alanın tamamı her istasyonda mevcuttu.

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
| `system_id` | STRING | Evet | 1. bölümdeki yapılandırma | `docomo-cycle-tokyo`, `oslobysykkel` veya `lyon` |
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
| `system_id` | STRING | Evet | `docomo-cycle-tokyo`, `oslobysykkel` veya `lyon` |
| `feed_name` | STRING | Evet | `station_information` veya `station_status` |
| `feed_url` | STRING | Evet | 1. bölümdeki adres |
| `gbfs_version` | STRING | Hayır | Yanıttaki `version` alanı. `2.3` dışında bir değer uyarı üretir. Yanıt geçerli JSON değilse NULL. |
| `language` | STRING | Hayır | Beslemenin dili: `ja`, `nb` veya `fr` (1. bölümdeki tablo). Bilinmiyorsa NULL. |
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

1. **Hiçbir değer tahminle doldurulmaz veya düzeltilmez.** Kayıtlar kaynak değerlerini olduğu gibi taşır. Bu belgede "ham veri" bu kayıtları anlatır; ham JSON yanıtları saklanıyorsa onları da kapsar.
2. **Zorunlu alan eksikse kayıt reddedilir.** Örneğin `station_id`, `lat` veya `num_bikes_available` alanı olmayan bir istasyon satıra dönüşmez. Reddedilen kayıt sayısı = `record_count` − yazılan satır sayısı. Bu sayı veri kalite raporunda gösterilir.
3. **Opsiyonel alan eksikse NULL yazılır.** Bu grupta `capacity`, `num_docks_available` ve Collection Metadata'daki opsiyonel alanlar var.
4. **`0` ve boş metin birer değerdir, eksiklik değildir.** `capacity = 0`, `name = ""` ve `lat = 0` NULL'a çevrilmez. Kayıt da bu yüzden reddedilmez.
5. **Boolean dönüşümü** yalnızca `true`, `false`, `1` ve `0` değerlerini kabul eder. Bunların dışındaki her değer (örneğin `"true"` metni) geçersizdir ve kayıt reddedilir. Mevcut üç kaynak da gerçek `true/false` gönderiyor. `1/0` kuralı ileride eklenebilecek kaynaklar için yerinde kalır.
6. **Sayısal tipler:** `lat` ve `lon` JSON'da tamsayı gelebilir (Vélo'v'da `0`); bu değerler DOUBLE'a çevrilir. Sayaç alanları INTEGER'dır. POSIX zaman damgaları BIGINT olarak okunur.
7. **`station_id` her zaman STRING'dir.** Üç kaynakta da sayısal görünse bile sayıya çevrilmez.
8. **`last_reported` NULL yapılmaz.** Ham değer, dönüştürülmüş zaman, yaş ve kalite bayrağı birlikte saklanır (4. ve 8. bölümler).
9. **Tutarlılık ihlali kaydı reddettirmez.** Örneğin `num_bikes_available + num_docks_available > capacity` olan satırlar korunur ve yalnızca kalite raporunda işaretlenir.
10. **Ek alanlar ortak şemaya alınmaz.** Örnekler:
    - Oslo: `num_vehicles_available`
    - Vélo'v: `address`, `rental_methods`, `vehicle_types_available`, `num_bikes_disabled`, `num_docks_disabled`

---

## 7. Zaman damgası politikası

**Genel kural:** Bütün zamanlar UTC olarak saklanır. Yerel saat yalnızca gösterimde, 1. bölümdeki saat dilimiyle hesaplanır.

| Zaman | Anlamı | Kaynağı | Kullanım |
| --- | --- | --- | --- |
| `collected_at` | Toplayıcının yanıtı aldığı an | Toplayıcının saati (UTC) | Zaman serisinin ana ekseni; gecikme hesabı |
| `source_last_updated` | Yayıncının dosyayı ürettiği an | Dosyanın `last_updated` alanı | Aynı anlık görüntünün tekrar gelip gelmediğini anlamak |
| `last_reported` | İstasyonun operatöre son bildirimi | `stations[].last_reported` | İstasyon bazında bayatlık. Yalnızca güvenilir kaynaklarda kullanılır (docomo hariç). |

Bu üç zaman birbirinin yerine kullanılmaz.

**Kurallar:**
1. **Tekrar çekim tespiti.** Aynı `(system_id, feed_name, source_last_updated)` üçlüsü ikinci kez gelirse yeni bir anlık görüntü sayılmaz. Çekim Collection Metadata'ya yazılır, ama istasyon satırları çoğaltılmaz.
2. **Çekim aralığı.**
   - Aralık, beslemenin `ttl` değerinden kısa olmamalıdır.
   - Sistemler arası tutarlılık için üç sistemde aynı aralık kullanılır.
   - `station_status` için gözlenen en büyük ttl docomo'nun 60 saniyesidir. Bu yüzden ortak aralık en az 60 saniyedir.
   - Vélo'v `gbfs.json` için ttl 3600 sn yayımlıyor. Bu değer periyodik toplamayı etkilemez, çünkü `gbfs.json` periyodik çekilmez.
   - `station_information` daha seyrek yenilenebilir. Her yanıtın `ttl` değeri Collection Metadata'ya yazılır.
3. **Saat sapması.** Doğrulama çekimlerinde `source_last_updated` değeri yanıtın alındığı andan 1 dakikadan daha az eskiydi. Negatif fark toplayıcı saatinin geride kaldığını gösterir. Bu yüzden toplayıcı saati NTP ile eşitlenir.
4. **docomo istisnası.** docomo'da her istasyonun `last_reported` değeri dosyanın `last_updated` değeriyle aynı. Bu yüzden docomo'da `last_reported` ile bayatlık analizi yapılmaz.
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
| SS'de olup SI'da karşılığı olmayan istasyon (veya tersi) | Satır silinmez, raporda işaretlenir. |
| İstasyon sayısı | Her zaman `stations` dizisinden hesaplanır. Kaynağın kendi toplam alanları kullanılmaz. |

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

docomo'da `OK` etiketi istasyon bazında güncellik anlamına gelmez (7. bölüm, kural 4). Kalite raporu bu notu her zaman gösterir.

### 8.3 Bilinen istasyon istisnaları

Bazı kalite problemleri genel bir kuralla değil, `(system_id, station_id)` anahtarıyla tanımlanan bir istisna listesiyle yönetilir. Bu liste sözleşmenin parçasıdır.

| `system_id` | `station_id` | Problem kodu | Gözlenen değerler | İlk gözlem |
| --- | --- | --- | --- | --- |
| `lyon` | `"2"` | `INVALID_LOCATION_EMPTY_NAME` | `name = ""`, `lat = 0`, `lon = 0`, `capacity = 0` | 22.11.2026 ~16:02 UTC |

**Vélo'v `station_id = "2"` için kurallar:**
- **Ham veride korunur.** Station Information ve Station Status kayıtları kaynak değerleriyle, değiştirilmeden yazılır. Ham JSON yanıtları saklanıyorsa onlarda da kalır.
- **Kaydı silinmez.** Bu istasyon reddedilmez de, çünkü bütün zorunlu alanlar dolu ve koordinatlar geçerli aralıkta.
- **Konum tabanlı analizlere dahil edilmez.** Harita gösterimi, mesafe ve en yakın istasyon hesapları, mekânsal gruplama ve yoğunluk analizleri bu kapsamdadır.
- **Konum dışı analizlerde yeri değişmez.** Durum satırları korunur ve sistem toplamlarına normal şekilde girer.
- **Veri kalite raporunda gösterilir.** Raporda istasyonun güncel `name`, `lat`, `lon` ve `capacity` değerleri yer alır. Bu değerler değişirse istisna kaydı elle gözden geçirilir.

**Genel bir (0,0) kuralı yoktur.** Herhangi bir kaynakta `lat = 0` ve `lon = 0` taşıyan başka bir istasyon otomatik olarak geçersiz sayılmaz ve konum analizlerinden çıkarılmaz. Böyle bir durum kalite raporunda görünür. Listeye eklenmesi ancak inceleme sonrasında ve bu sözleşmenin güncellenmesiyle olur.

### 8.4 Veri kalite raporunun içeriği

Kalite raporu, her sistem ve her çekim dönemi için şunları gösterir:

1. Başarılı ve başarısız çekim sayısı, `error_message` dağılımı ve HTTP durum kodları.
2. Reddedilen kayıt sayısı ve ret nedeni.
3. `last_reported_quality` dağılımı (`OK` / `STALE` / `ANOMALOUS`) ve docomo notu.
4. `bikes + docks > capacity` ihlalleri.
5. SI ile SS arasındaki istasyon kümesi farkları.
6. `gbfs_version` uyarıları.
7. Bilinen istisnalar listesi ve her istisnanın güncel değerleri (8.3).

---

## 9. Lisans ve kaynak gösterme

### 9.1 Kaynak bazında lisans koşulları

| Konu | docomo bike share | Oslo Bysykkel | Vélo'v |
| --- | --- | --- | --- |
| Lisans | Creative Commons Attribution 4.0 (CC BY 4.0) | Norsk lisens for offentlige data (NLOD) 2.0 | Licence Ouverte / Open Licence 2.0 (Etalab) |
| Lisansın belirtildiği yer | `system_information.license_url` = `https://creativecommons.org/licenses/by/4.0/deed.ja` ve ODPT kataloğundaki veri seti kaydı | Operatörün açık veri sayfası. Bu sayfa kullandığımız uç noktaları tek tek listeliyor. | data.gouv.fr veri seti kaydı (`license: lov2`, yayımlayan Métropole de Lyon). Kayıtta tam olarak kullandığımız `gbfs.json` adresi geçiyor. |
| Resmî bağlantılar | [ODPT kaydı](https://ckan.odpt.org/dataset/c_bikeshare_gbfs-d-bikeshare) · [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) | [oslobysykkel.no/apne-data/sanntid](https://oslobysykkel.no/apne-data/sanntid) · [NLOD 2.0](https://data.norge.no/nlod/en/2.0) | [data.gouv.fr kaydı](https://www.data.gouv.fr/datasets/stations-velov-de-la-metropole-de-lyon-disponibilites-temps-reel) · [Licence Ouverte 2.0](https://github.com/etalab/licence-ouverte/blob/master/LO.md) |
| Kopyalama, analiz, değiştirme | Serbest | Serbest (§2) | Serbest ("l'extraire et la transformer" dahil) |
| Yeniden dağıtım | Serbest, koşullara uyulursa | Serbest, koşullara uyulursa | Serbest, koşullara uyulursa |
| Ticari kullanım | CC BY 4.0 izin veriyor. ODPT'ye özgü ek kısıt olup olmadığı doğrulanmadı. | İzinli | İzinli |
| Kaynak gösterme | Zorunlu: sağlayıcı adı, lisans bağlantısı ve yapılan değişikliklerin belirtilmesi | Zorunlu (§5) | Zorunlu: kaynak (en azından lisans verenin adı) ve son güncelleme tarihi. Bir URL ile de karşılanabilir. |
| Özel kısıtlar | Kaynak gösterme, lisans verenin onayı varmış izlenimi yaratmamalı (CC BY 4.0). | Lisans verenin adı ve markası ürünü tanıtmak için kullanılamaz (§6). | Resmî statü veya onay ima edilemez. İçerik, kaynak ve tarih konusunda yanıltıcı olunamaz. Veri olduğu gibi verilir. |
| Doğrulanamayanlar | ODPT geliştirici kullanım koşulları (`developer.odpt.org/terms`) ve kaynak gösterme SSS'si JavaScript ile yüklendiği için okunamadı. ODPT genel olarak kullanıcı kaydı istiyor; `api-public` adresleri ise testlerde anahtarsız yanıt verdi. | — | `data.grandlyon.com` portalının kullanım koşulları ve istek sınırı politikası. Beslemedeki `terms_url` kullanıcı hizmet koşullarıdır, veri koşulu değildir ve okunmadı. |

**Vélo'v lisans sürümü notu:**
- Beslemedeki `system_information.license_url` JCDecaux'nun Licence Ouverte **1.0** PDF'sini gösteriyor: `https://developer.jcdecaux.com/files/Open-Licence-fr.pdf` (Ekim 2011).
- Sözleşme, adres düzeyinde doğrulanmış kayıt olan data.gouv.fr kaydındaki **2.0** sürümünü esas alır.
- İki sürümün izinleri ve kaynak gösterme koşulu aynıdır.

### 9.2 Kaynak gösterme metinleri

Bu üç metin, verinin gösterildiği her çıktıda yer alır: dashboard, grafik, rapor ve sunum.

| Kaynak | Metin |
| --- | --- |
| docomo | 「株式会社ドコモ・バイクシェア / 公共交通オープンデータ協議会」 (DOCOMO BIKESHARE, INC. / Association for Open Data of Public Transportation), CC BY 4.0 – https://creativecommons.org/licenses/by/4.0/ . Veri UTC'ye dönüştürülmüş ve yeniden biçimlendirilmiştir. |
| Oslo | "Contains data under the Norwegian licence for Open Government data (NLOD) distributed by Oslo Bysykkel" – https://data.norge.no/nlod/en/2.0 |
| Vélo'v | "Source : Métropole de Lyon – Stations Vélo'v, disponibilités temps réel (Licence Ouverte 2.0), dernière mise à jour : ‹source_last_updated›" – https://www.data.gouv.fr/datasets/stations-velov-de-la-metropole-de-lyon-disponibilites-temps-reel |

**Notlar:**
- docomo metni, ODPT katalog kaydındaki sağlayıcı adını kullanır. ODPT SSS'sindeki kesin biçim doğrulanmadı.
- Vélo'v metnindeki tarih, gösterilen verinin `source_last_updated` değeridir.

### 9.3 Ham verilerin kullanım ve yayımlanma koşulları

| Kullanım | docomo | Oslo | Vélo'v |
| --- | --- | --- | --- |
| Periyodik otomatik toplama | İzinli (lisansta yasak yok; ODPT koşulları doğrulanmadı) | İzinli. `Client-Identifier` başlığı gönderilir. | İzinli |
| Yerel depolama, işleme, tarihsel analiz | İzinli | İzinli | İzinli |
| Türetilmiş çıktıları yayımlama (grafik, dashboard, rapor) | İzinli; 9.2 metniyle | İzinli; 9.2 metniyle | İzinli; 9.2 metniyle |
| Ham kayıtları herkese açık yayımlama | Lisans izin veriyor. **Proje kararı: yayımlanmaz.** Gerekçe: ODPT kullanım koşulları doğrulanmadı. | İzinli, şu koşullarla: 9.2 metni, lisans bağlantısı ve yapılan dönüşümlerin notu | İzinli, şu koşullarla: 9.2 metni, son güncelleme tarihi ve lisans bağlantısı |
| Logo ve marka kullanımı | Kullanılmaz; sistem adı yalnızca metin olarak yazılır. | Kullanılmaz (NLOD §6) | Kullanılmaz; onay ima edilemez. |

**Varsayılan uygulama:** Ham kayıtlar proje ortamında yerel olarak tutulur. Herkese açık bir depoya konmaz. Oslo ve Vélo'v ham verisinin paylaşılması gerekirse yukarıdaki koşullarla yapılır.

---

## 10. Teknik uyumluluk ve istisnalar

### 10.1 Kaynaklar arası ortak konular

| # | Konu | Kural |
| --- | --- | --- |
| 1 | Üç kaynağın `station_id` değerleri de sayısal metin. Kaynaklar arasında çakışma olabilir. | Anahtar her zaman `(system_id, station_id)`'dir. |
| 2 | Her çekimde sürüm değişebilir. | Yanıttaki `version` her çekimde kontrol edilir; `2.3` dışında bir değer uyarı üretir. |
| 3 | İstasyon kümesi zamanla değişiyor (docomo'da 11 dakikada 1.940'tan 1.937'ye indi). | Station Information periyodik yenilenir. Karşılığı olmayan satırlar silinmez, işaretlenir. |
| 4 | Geçici ağ hataları | Başarısız çekim `error_message` ile Collection Metadata'ya yazılır ve sonraki döngüde tekrar denenir. gzip kabul edilir. |
| 5 | İstasyon adları yalnızca yerel dilde (Japonca, Norveççe, Fransızca) | Adlar çevrilmez. |

### 10.2 Kaynağa özgü istisnalar

| Kaynak | Konu | Kural |
| --- | --- | --- |
| docomo | `gbfs.json` yanıtı yaklaşık 5 sn sürdü. | İstek zaman aşımı bu gözleme göre belirlenir. Yavaş yanıt hata sayılmaz. |
| docomo | `last_reported` her istasyonda `last_updated` ile aynı. | Bayatlık analizinde kullanılmaz (7. bölüm, kural 4). |
| docomo | Üç boolean alan bütün istasyonlarda `true`. Gerçek durumu yansıtıp yansıtmadıkları doğrulanamadı. | Bu alanlar saklanır. Kalite raporunda not düşülür. |
| docomo | 50 istasyonda `capacity = 0` | NULL'a çevrilmez (6.2, kural 4). |
| Oslo | Operatör her istekte `Client-Identifier` başlığının gönderilmesini istiyor ("bør", yani tavsiye niteliğinde). | Her istekte gönderilir. Değer biçimi `<kurum>-<uygulama>`; kişisel bilgi içermez. |
| Oslo | 261 istasyon ve düşük değişim hızı (30 saniyede 2 istasyon değişti) | Bu bir kaynak özelliğidir, hata değildir. |
| Oslo | Ek alan `num_vehicles_available` | Ortak şemaya alınmaz. |
| Vélo'v | MobilityData kataloğu JCDecaux v3.0 adresini gösteriyor. JCDecaux'nun ayrıca bir 2.3 adresi de var (`api.cyclocity.fr/.../lyon/gbfs/v2/`). | Yalnızca 1. bölümdeki Grand Lyon adresleri kullanılır. |
| Vélo'v | `station_id = "2"`: boş ad, (0,0) koordinat | 8.3'teki istisna kuralları uygulanır. |
| Vélo'v | `lat` ve `lon` tipleri float veya integer olabiliyor. | DOUBLE'a çevrilir (6.2, kural 6). |
| Vélo'v | 3 istasyonda `capacity = 0` | NULL'a çevrilmez. |
| Vélo'v | ttl farkı: `gbfs.json` 3600 sn, SI 300 sn, SS 5 sn | Ortak çekim aralığı geçerlidir (7. bölüm, kural 2). |
| Vélo'v | Ek alanlar: `address`, `rental_methods`, `vehicle_types_available`, `num_bikes_disabled`, `num_docks_disabled` | Ortak şemaya alınmaz. |
| Vélo'v | Beslemedeki lisans 1.0, kayıttaki lisans 2.0 | Sözleşme 2.0'ı esas alır (9.1). |

### 10.3 Projeden çıkarılan kaynaklar (tarihçe)

| Kaynak | Çıkarılma nedeni | Sözleşmede kalan iz |
| --- | --- | --- |
| Citi Bike (ABD) | Lisans §2(b) ve §2(e) belirsiz; yazılı onay yok. | `1/0` boolean kuralı (6.2, kural 5) ve `ANOMALOUS` bayrağı genel kural olarak kalır. `86400` örneği bu kaynaktan gelir. |
| Bicing (İspanya) | CC BY 4.0'ın kullanılan uç noktayı kapsadığı doğrulanamadı. | Yok |

### 10.4 Giderilen çelişkiler

| # | Önceki durum | Nihai karar |
| --- | --- | --- |
| 1 | Görev 2: geçersiz `last_reported` NULL yapılır. Görev 3: NULL yapılmaz. | Görev 3 kuralı geçerlidir. Dört alanlı yapı kullanılır (4. bölüm ve 8.2). "Geçersiz değer NULL yapılır" genel kuralı kaldırıldı. |
| 2 | `language` alanının kaynağı "URL'deki dil kodu" idi. Yeni üç adresin hiçbirinde dil kodu yok, bu yüzden alan hep NULL kalırdı. | Dil, `gbfs.json` içindeki dil anahtarından alınır (`ja`, `nb`, `fr`). |
| 3 | `system_id` örnekleri `lyft_nyc` ve `bike_barcelona` idi. | `docomo-cycle-tokyo`, `oslobysykkel`, `lyon` |
| 4 | Ham veri yayımlama yasağının gerekçesi Citi Bike ve Bicing idi. | Kaynak bazında yeniden tanımlandı (9.3). |
| 5 | "Zorunlu alan eksikse kayıt reddedilir" kuralı, Vélo'v istasyon 2'nin boş adını eksik sayıp istasyonu silebilirdi. | Boş metin eksik sayılmaz (6.2, kural 4). İstasyon korunur ve istisna listesiyle yönetilir (8.3). |
| 6 | Görev 4'te genel bir "(0,0) geçersiz" kuralı önerilmişti. | Uygulanmaz. Yalnızca `(lyon, "2")` istisnası tanımlıdır (8.3). |
| 7 | `http_status` ve `gbfs_version` zorunluydu. Ancak bağlantı kurulamayan veya geçersiz JSON dönen çekimlerde bu değerler yok. | İkisi de opsiyonel oldu. Başarısız çekim kaydı yine de yazılabilir. |
| 8 | Görev 2'deki çekim aralığı Citi Bike ve docomo'nun 60 sn ttl'sine dayanıyordu. | Ortak `station_status` aralığı en az 60 sn olarak kaldı. Gerekçesi artık docomo'dur (7. bölüm, kural 2). |

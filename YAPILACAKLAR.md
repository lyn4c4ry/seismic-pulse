# Yapılacaklar

Teslim ve sunum: **30 Aralık 2026**. Son kontrol: 29 Aralık 19:30.
Kontrol edilenler: `main` (`86cfce0d`), 29 Aralık 18:04 tarihli HDFS çıktısı ve raporun elimizdeki son hali.

**Durum:** UC1 veri kaybı ve UC3 özellikleri düzeldi, 14 günlük koşular tam. En büyük eksik rapor: hâlâ eski sayıları içeriyor.

## 1. Rapor (en öncelikli)

### Eski sayılar yenilenecek

Yeni değerler `reports/` klasöründeki JSON'larda. `exp1_14d_live`:

| Ölçüm | Raporda | Yeni |
|---|---|---|
| TRIGGER_ON | 266.436 | 420.616 |
| TRIGGER_OFF | 266.204 | 420.560 |
| UC1 precision / recall | 0,240 / 0,295 | 0,244 / 0,474 |
| İstasyon sağlığı satırı | 504.230 | 798.162 |
| Toplam kesinti (sn) | 18.410.069 | 587.739 |
| Aday | 33.379 | 52.143 |
| DISCARDED oranı | 0,238 | 0,207 |
| Eşleşme oranı | 0,414 | 0,363 |
| Günlük yanlış aday | 1.064 | 1.882 |
| M ≥ 2,5 katalog recall (100 km) | 0,685 | 0,818 |
| UC4 MAE v1 / v2 | 0,906 / 0,909 | 0,920 / 0,929 |
| UC4 v1 isabet / kaçan / yanlış alarm | 29 / 78 / 183 | 30 / 77 / 190 |
| UC4 v2 isabet / kaçan / yanlış alarm | 23 / 84 / 135 | 26 / 81 / 133 |
| UC3 + UC4 tahmin satırı | 285.066 | 356.234 (33.600'ü UC3 ısınma satırı) |

UC3 beceri skoru artık yılların tamamı için var (`score_uc3_full_2018_2019.json`, yıl başına 204.400 tahmin):

| Model | 2018 | 2019 |
|---|---|---|
| v1 | 0,294 | 0,304 |
| v2 | 0,293 | 0,340 |

- [ ] Yukarıdaki sayılar ve Deney 1 tablosu
- [ ] UC3 katsayıları, kalibrasyon tablosu, Şekil 1 ve Şekil 2
- [ ] Şekil 4 ve 5 (karşılaştırma ve puanlayıcı çıktısı)
- [ ] Ridgecrest paragrafı. `35.5_-118.0` hücresi, M ≥ 1,5 sayımları:

| Slot (UTC) | n_1d / n_7d / n_30d | v1 olasılık | v2 olasılık |
|---|---|---|---|
| 4 Temmuz 12:00 (M6.4 öncesi) | 0 / 1 / 3 | 0,015 | 0,018 |
| 6 Temmuz 00:00 (M7.1 öncesi) | 654 / 1.149 / 1.151 | 1,000 | 0,944 |

### Yanlış ya da eskimiş ifadeler
- [ ] **Mimari:** UC1 artık Spark watermark'ı kullanmıyor; saat, her Kafka partition'ının kendi heartbeat'inden geliyor. Bulunan %37'lik kayıp ve çözümü "en zor veri sorunları" bölümüne iyi bir örnek olur.
- [ ] **UNMATCHED → MATCHED örneği** geçersiz: `cand_9ba92a58076face5` olayı kataloğa 4,5 dakikada girmiş. Yerine `cand_1f8d8ae87a497eab` konabilir (olay 38443703, M4,07; oluş 4 Temmuz 18:54, kataloğa giriş 6 Temmuz 12:34).
- [ ] **"Katalog kayıtları saatler sonra gelir"** yanlış: ilk kayıt medyan 6 dakikada geliyor, saatler süren son sürüm.
- [ ] **n_30d kontrolü** (4 Temmuz 00:00) düzeltilecek: `34.0_-118.0` = 95, `33.5_-117.0` = 13, `36.0_-118.0` = 20. Yanına bağımsız Hive sorgusu konmalı.
- [ ] **`rate_ratio_7d`:** 17 hücrenin uzun dönem ortalaması 0. Paydaya 0,05 alt sınırı koyduğumuz yazılmalı.
- [ ] **"0 sahipsiz run_id"** doğru değil (bölüm 2).
- [ ] **Deney 4:** kesintisiz ve yeniden başlatılan koşuda 3 adayın son durumu farklı (REVISED yerine MATCHED ya da farklı katalog sürümü). "Birebir aynı" denmemeli, fark açıklanmalı.
- [ ] **Deney 5a** eski kodla ölçüldü ve o kod parçaların %37'sini atıyordu. Yeniden koşulmazsa bu açıkça yazılmalı.

### Ödevin istediği ama raporda olmayanlar
- [ ] UC4 gecikme bütçesi: 3 sn pencere + en çok 2 sn parça + L + işleme, L = 1 sn ve 5 sn için
- [ ] Ön deneme (spike) kanıtı; şu an yalnızca tek cümle
- [ ] Deney 3'te v2'de değişen kurallar (`trigger_on` 4,0 → 5,0, `trigger_off` 1,5 → 1,8, mesafeler 150 → 120 km) ve aynı pencerede v1–v2 tablosu
- [ ] UC4 eğitiminden çıkarılan 13 olayın istasyona göre dökümü
- [ ] UC3, eğitim ve puanlayıcı için çalıştırma komutları
- [ ] Gerçek Hive ekran görüntüleri
- [ ] İki üyenin öğrenci numarası

## 2. Koşular ve veri

- [ ] **Deney 2, `exp2_d1_j5_L1s`** yeni kodla tekrar (yeni `run_id` ve checkpoint). Küçük bir denemede sonuç belirgin değişti: geç parça %13 → %33. Diğer üç ayar geçerli.
- [ ] **UC3 koşuları** yeni modelle tekrar: `exp3_m71_v2_uc3`, `exp4_m71_clean_uc3`, `exp4_m71_ft_uc3`. Eskiler 8.960 tahminin 8.924'ünde yeni modelden farklı. Koşular saniyeler sürüyor.
- [ ] **`experiment_runs`:** `uc3_full_2018_2019`, `exp1_14d_live` ve `exp1_14d_bounded` çıktıda ikişer kez var. `exp2_d1_j5_L1s_r2` ve `demo_m71_live` yok. `code_commit` hep `local-dev`.
- [ ] **`late_chunks_avro`** çıktıda yok, ödev istiyor. HDFS'te varsa export'a eklenmeli.
- [ ] **Üretici kaydı:** `replay_log.jsonl` içinde 29 Aralık 14:02'de başlayan üretimin bitiş satırı yok. `exp1_14d_live` ise eski `replay_offset_ms` değerini taşıyor. Hangi verinin kullanıldığı netleşmeli.
- [ ] **Yeni HDFS çıktısı:** Koşular bitince yeniden alınmalı. Depodaki `export_official/` hâlâ 20 Aralık'ın kayıplı çıktısı.

Zaman kalırsa:
- [ ] Deney 4'ü (kill ve yeniden başlatma) yeni kodla kümede tekrarlamak, yaklaşık 10 dk. UC1 yerel Spark testinde kayıpsız ve tekrarsız devam etti; Kafka, UC2 ve Hive ile denenmedi.
- [ ] Deney 5a'yı yeni kodla tekrarlamak: 1 ve 2 çekirdek birlikte yaklaşık 4 saat, gece koşulabilir. Bugünkü sınırlı koşu 4 çekirdekliyse o ölçüm hazır (UC1 yaklaşık 58 dk).

## 3. Kod

- [ ] **`src/delayed_label_eval.py`:** `--as-of 2019-07-06T03:30` ile alınan sonuç, o andan sonraki 33.224 adaya UNMATCHED ya da DISCARDED etiketi vermiş. O tarihten sonraki adaylar dışarıda kalmalı; UNMATCHED için olaydan sonra 24 saat geçmiş olmalı. Düzeltince UC4 etiket ve değerlendirme tabloları yeniden üretilmeli.

## 4. Demo ve teslim

- [ ] **Demo provası:** Temiz bir `run_id` ile yapılmalı, üç Hive sorgusunda da `WHERE run_id = '...'` olmalı. Katalog üreticisi `--end 2019-07-06T03:40:00Z` ile çalışmalı; 03:30'da biterse eşleşmelerin çoğu görünmez.
- [ ] **Demo metni:** Rapordaki istasyon grubu komutla aynı olmalı (`--stations dev`: CLC, TOW2, SRT, JRC2, SLA).
- [ ] **README:** Şu anki dosya dersin README'si. Projeyi kurma ve çalıştırma adımları eklenmeli.
- [ ] **Teslim zip'i:** `.venv` (343 MB), `.git` ve `__pycache__` girmemeli.

## Tamamlananlar

- [x] UC1 veri kaybı: üretilen 44.786.249 parçanın 44.783.999'u sayıldı. Kalan 2.250, kapanmayan son dakikayla uyumlu.
- [x] Deney 1: canlı ve sınırlı koşu arasında tetik, istasyon sağlığı, aday, tahmin ve UC3 profillerinde 0 fark
- [x] UC3: M ≥ 1,5 filtresi, uzun dönem haftalık ortalama ve 8.760 saat sınırı
- [x] UC3: 2018 ve 2019'un tamamında değerlendirme
- [x] 20 birim testi geçiyor

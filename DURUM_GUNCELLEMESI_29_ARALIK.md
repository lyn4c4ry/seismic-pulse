# Seismic Pulse — Durum Güncellemesi (29 Aralık 2026, 22:30)

Bu belge, `YAPILACAKLAR.md`, `RAPOR_DUZELTMELERI.md`, `RAPOR_ICIN_GEREKENLER.md` ve dersin v4 proje taslağına göre **nelerin tamamlandığını, nelerin değiştirildiğini ve teslim öncesi nelerin kaldığını** tek yerde özetler. (Diğer `.md` dosyalarına dokunulmamıştır.)

---

## 1. Neleri Değiştirdik ve Tamamladık?

### ✅ Veri Temizliği ve Yedekleme
* **Güvenlik yedeği:** Eski `export_official/` ve eski `report_figures/` dosyaları `backup_20261229_pre_cleanup/` altına yedeklendi.
* **Çiftlenmiş 20–21 Aralık dosyaları temizlendi:**
  * `live/triggers_avro` (`exp1_14d_live`): 318 eski dosya kaldırıldı → **`841.176`** satır (**`420.616`** `TRIGGER_ON` + **`420.560`** `TRIGGER_OFF`).
  * `live/station_health_avro` (`exp1_14d_live`): 322 eski dosya kaldırıldı → **`798.162`** satır (**`44.783.999`** işlenen parça, %37 kayıp tamamen giderilmiş).
  * `bounded/training_sets`: 4 eski dosya kaldırıldı → **`867.300`** satır.
  * `smoke_demo` test artıkları ve yanlışlıkla `bounded` modda koşulan UC3 kopyaları temizlendi.
* **`bounded/experiment_runs` onarıldı:** Spark'ta tip hatası veren (`INT64` vs `timestamp`) `part-experiment_runs-merged.parquet` kaldırıldı, 46 tekrarlı satır **28 tekil Spark satırına** indirildi.
  * Eski 22 koşu **`local-dev`** olarak korundu; yalnızca yeni kodla koşulan 6 yeni koşuya gerçek commit (**`5d6d4019`**) yazıldı.
  * Eksik olan `exp2_d1_j5_L1s_r2` kaydı `local-dev` olarak eklendi → artık **`0` sahipsiz `run_id`** var.
* **Temiz `export_official/` ve paylaşım zip'i:** HDFS'ten sıfırdan temiz export alındı, `export_official/` yeni verilerle değiştirildi ve arkadaşına göndermeye hazır `backup_20261229_pre_cleanup/export_clean_20261229.zip` (**167,36 MB**) oluşturuldu.
* **Birim testler:** `26/26` test geçiyor, hiçbir kaynak kod dosyası bozulmadı.

### ✅ Tamamlanan Koşular (Commit: `5d6d4019`)
1. **Deney 3 — UC3 (`exp3_m71_v2_uc3`):** Eski dosyalar ve checkpoint temizlenip `--mode live --rule-version v2 --evolved-schema` ile yeni modelle yeniden koşuldu → Hive'da **`49.280 / 49.280`** doğrulandı.
2. **Deney 2 — `jitter=5s, L=1s` (`exp2_d1_j5_L1s_v2`):** Yeni `run_id` ve checkpoint ile 1 gün (`2019-07-06`, 40 istasyon, `3.197.778` parça) koşuldu:
   * İşlenen parça: **`2.191.178`**, geç parça: **`1.006.600` (`%31,48`)**, `duplicates = 0`.
   * Tetik: **`2.637`**, tekil aday: **`25`**.
   * **`late_chunks_avro` oluşturuldu:** `/seismic/bounded/late_chunks_avro/dt=2019-07-06/part-exp2_d1_j5_L1s_v2-compact-00.parquet` (**1.006.600 satır**, 5,70 MB) — hem HDFS'te hem `export_official/` içinde mevcut.
3. **Deney 4 — Kesintisiz vs Gerçek `kill -9` + Restart (`*_v2`):**
   * `exp4_m71_clean_v2` + `exp4_m71_clean_uc3_v2` vs `exp4_m71_ft_v2` + `exp4_m71_ft_uc3_v2`.
   * Gerçek `kill -9` ve toparlanma (recovery time: kill → ilk yeni çıktı) süreleri (UTC):
     * **UC1:** `17:45:42Z` → `17:46:04Z` (**22 sn**, `batch=3`)
     * **UC2/UC4:** `17:47:06Z` → `17:47:22Z` (**16 sn**, `batch=2`)
     * **UC3:** `17:48:08Z` → `17:48:25Z` (**17 sn**, `batch=2`)
   * Hive doğrulaması (S8): `triggers` (`3.139`), `station_health` (`2.360`), `candidates` (`703` geçiş / `1.247` satır), `eew_preds` (`362`), `uc3_preds` (`49.280`) → **tüm 5 tabloda `missing_in_ft = 0`, `extra_in_ft = 0`, `dup = 0`**. (Detay: `report_figures/exp4_fault_tolerance_summary.txt`.)
4. **Düzeltilmiş `delayed_label_eval.py` (`bounded/labels` & `bounded/evaluation`):**
   * 3 aşamalı sıfırdan üretildi:
     * `exp1_14d_live` @ `2019-07-06T03:30:00Z`: yalnızca 03:30 öncesi **6.057** EEW adayı (**0 gelecek sızıntısı**), UC3 **1.260** `PENDING_LABEL` (0 değerlendirme).
     * `exp1_14d_live` @ `2020-01-15T00:00:00Z`: **52.117** EEW, **101.500** `MATURE` UC3 (`203.000` eval satırı).
     * `uc3_full_2018_2019` @ `2020-01-15T00:00:00Z`: **408.940** `MATURE` (`817.880` eval satırı; 2018 BSS v1 `+0,2944` / v2 `+0,2933`, 2019 BSS v1 `+0,3038` / v2 `+0,3399`).
5. **Technology Spike (`spike.py`) kanıtı:**
   * `LIVE rows: 11 | BOUNDED rows: 11 | EXACT MATCH: True` (`SPIKE_QUIET_TIMER count: 1`, çıktı: `report_figures/spike_output.txt`).
6. **Resmi `scorer.py` (`exp5b_m71_s1`):** Temiz export üzerinden doğrulandı (`report_figures/scorer_exp5b_m71_s1.json`).
7. **Demo Koşusu (`demo_m71_live`, 5 Dev istasyonu):** `03:15–03:25` waveform + `03:15–03:40` katalog ile temiz koşuldu (`58` trigger, `19` aday geçişi — `38457487` ve M7.1 `38457511` eşleşti — `10` EEW tahmini) ve `experiment_runs` tablosuna `5d6d4019` ile eklendi.

### ✅ Güncellenen Grafikler, Ekran Görüntüleri ve Hive Çıktıları (`report_figures/`)
* Eski 28 Aralık dosyaları (`fig3`, `fig4`, `fig5`, `ozet.txt`) kaldırıldı.
* Yeni verilerle üretildi (%100 İngilizce, rapora doğrudan eklenmeye hazır):
  * `report_figures/fig1_uc3_calibration.png` (2019 kalibrasyon)
  * `report_figures/fig2_ridgecrest_prob.png` (Ridgecrest `35.5_-118.0`: M6.4 öncesi `0,015/0,018`, M7.1 öncesi `1,000/0,944`)
  * **14 gerçek terminal ekran görüntüsü:** `ss_S1_demo_triggers.png`, `ss_S2_demo_candidates.png`, `ss_S3_demo_predictions.png`, `ss_S4_triggers_14d.png`, `ss_S5_exp1_reconcile.png`, `ss_S6_uc3_n30d.png`, `ss_S7_deney3_schema.png`, `ss_S8_exp4_verify.png`, `ss_S9a_avro_time.png`, `ss_S9b_parquet_time.png`, `ss_S10_experiment_runs.png`, `ss_UC3_49280.png`, `ss_scorer_exp5b_m71_1.png`, `ss_scorer_exp5b_m71_2.png`
  * `report_figures/hive_sonuclari/` altında **S1–S10 + UC3_check_49280** temiz metin çıktıları (`S6: 13/13, 95/95, 20/20`, `S9: Avro medyan 8,49 s vs Parquet medyan 3,82 s — 2,22× hızlı`).

---

## 2. Arkadaşına Doğrudan İletebileceğin Hazır Bilgiler
* **`exp1_14d_bounded` UC1 çekirdek sayısı:** `local[4]` (`3.546 sn` ≈ `59 dk 06 sn`, `16.723,5 msg/s`, `44.783.999` parça).
* **`spike.py` çıktısı:** `LIVE rows: 11 | BOUNDED rows: 11 | EXACT MATCH: True` (`SPIKE_QUIET_TIMER count: 1`).
* **Deney 5c (cache kapalı, 3'er koşu, 841.176 satır):** Avro `8,75 / 8,49 / 8,42 s` (medyan `8,49 s`) vs Parquet `4,04 / 3,75 / 3,82 s` (medyan `3,82 s`).
* **UC3 bağımsız Hive `n_30d` kontrolü (S6):** `33.5_-117.0 = 13`, `34.0_-118.0 = 95`, `36.0_-118.0 = 20` (pipeline = bağımsız sorgu).
* **0 sahipsiz `run_id`:** Artık gerçekten `0` sahipsiz `run_id` var.

---

## 3. Neleri Eklememiz Gerekiyor / Neler Kaldı?

### ✅ Tamamlanan Ekran Görüntüleri
- [x] **S1–S10, UC3 (49.280) ve `scorer.py` (`exp5b_m71_s1`)** için 14 adet %100 İngilizce gerçek Windows Terminal ekran görüntüsü alındı ve `report_figures/` klasörüne eklendi.

### Kalan İşler
- [ ] **Deney 5A (`local[2]` ve `local[1]`):** Diğer bilgisayarda koşuyor (~23:55–00:10 biter). Bitince gelecek 2 yeni `experiment_runs` satırı (`exp5_14d_p2_v2`, `exp5_14d_p1_v2`) mevcut `experiment_runs`'ın üzerine **yazılmadan birleştirilecek (merge/append)** ve final `export_official/` zip'i çıkarılacak.
- [ ] **Rapor son kontrolü (30 Aralık):**
  * Emir Orhan Turunç ve Orçun Alver'in öğrenci numaraları eklenecek.
  * SCEDC (`doi:10.7909/C3WD3xH1`) ve SCSN (`doi:10.7914/SN/CI`) atıfları kontrol edilecek.
  * Tüm yeni sayılar, `fig1`–`fig2`, 14 gerçek Hive/scorer ekran görüntüsü, `spike.py` çıktısı, Deney 4 recovery süreleri ve Deney 5A tablosu rapora yerleştirilecek.
- [ ] **`README.md` güncellemesi:** Teslim öncesi projenin kurulum ve çalıştırma komutları eklenecek.
- [ ] **Son temiz teslim zip'i:**
  * Teslim `.zip` içine **GİRMEYECEKLER:** `.venv/`, `.git/`, `.cache/`, `__pycache__/`, `backup_20261229_pre_cleanup/`, `src/*.bak`, ekip içi not `.md` dosyaları (`YAPILACAKLAR.md`, `RAPOR_DUZELTMELERI.md`, `RAPOR_ICIN_GEREKENLER.md`, `DURUM_GUNCELLEMESI_29_ARALIK.md`).

# Rapor ve koşu düzeltme listesi

Kaynak: birinci bağımsız denetim, 29 Aralık 2026 (kod `5d6d4019`, 29 Aralık 18:04 HDFS çıktısı).
İkinci kez ayrıca kontrol edilen maddeler **(2x)** ile işaretli; diğerleri yalnızca denetimde hesaplandı.

## Önce bunlar

1. **Şekil 3, 4 ve 5 gerçek ekran görüntüsüyle değiştirilmeli (2x).** Şu anki görseller sonuçların matplotlib ile hazırlanmış özeti. Ödev Hive ekran görüntüsü istiyor.
   - Koşular bitince Beeline'da sorgular tek tek çalıştırılıp terminalin görüntüsü alınacak (tetikler, adaylar, tahminler, `experiment_runs`, Deney 4 karşılaştırması).
   - Scorer için de aynısı yapılacak; altyazıda gerçekten çalıştırılan komut yazacak (`--verify-runs` seçeneği depoda yok).
   - 14 günlük koşunun sayıları yeni çıktıdan gelecek: Şekil 4 ve 5'te hâlâ 266.436 tetik var, yenisi 420.616.
   - Şekil 3'ün altyazısı "5 istasyon" diyor, tabloda başka istasyonlar da var. Demo hangi istasyonlarla yapıldıysa o yazılacak.
   - `report_figures/` içindeki eski `fig3`, `fig4`, `fig5` yenileriyle değiştirilecek, teslim zip'ine eskileri girmeyecek.
   - Şekil 1 yeni sayılarla yeniden çizilecek, Şekil 2 yeni veriyle kontrol edilecek. Bu ikisi grafik olduğu için matplotlib uygundur.
2. **14 günlük "live" koşu (2x):** UC1 akış halinde çalıştı; UC2, UC3 ve UC4, UC1 bittikten sonra tek batch çalıştı. Açıkça yazılmalı. Asıl akış kanıtı `exp5b_m71_s1`: gerçek hızda 459 UC2 batch'i, `exp4_m71_clean` ile aynı 180 aday (2x) ve aynı 360 UC4 tahmini.
3. **UC2 sınırı:** batch içinde sıralıyor (2x), batch'ler arasında bekletme yok. `--speed 1` güvenli, `--speed max` ile eşzamanlı çalıştırma adayları bozar. Sınırlama olarak yazılmalı.
4. **Eski sayılar:** 14 günlük koşunun bütün sayıları yeni çıktıdan alınmalı (tetik 420.616, aday 52.143, UC3 beceri v1 0,365 / v2 0,418, UC4 MAE v1 0,920).

## Eksik içerik

5. **Uçtan uca gecikme tanımı.** "3. parçanın varışı" Spark'ın parçayı işlemeye başladığı an; Kafka'daki bekleme hariç.

   | | M6.4 | M7.1 |
   |---|---|---|
   | Rapordaki medyan | 5,6 s | 3,4 s |
   | 3 s pencere dolduktan alarma medyan | 11,7 s | 11,6 s |

6. **UC4 gecikme bütçesi** (3 s pencere + en çok 2 s parça + L + işleme), L = 1 s ve L = 5 s için. L = 5 s gerçek hızda koşulmadı, "hesapla yaklaşık +4 s" denmeli.
7. **UC4 MAE 0,92 açıklaması.** Model M ≥ 2,5 ile eğitildi, canlı eşleşmelerin yaklaşık %88'i daha küçük. Sabit medyan tahmini 0,52 verirdi. M ≥ 2,5 için MAE 0,29 (v1) / 0,28 (v2); M ≥ 5 için ortalama 1,57 düşük tahmin.
8. **Kural v2'de dört değer değişti (2x):** açma 4,0→5,0; kapama 1,5→1,8; ilişkilendirme mesafesi 150→120 km; eşleştirme mesafesi 150→120 km. Karşılaştırma tablosu:

   | | v1 (`exp4_m71_clean`) | v2 (`exp3_m71_v2`) |
   |---|---|---|
   | TRIGGER_ON | 1.571 | 1.263 |
   | Aday | 180 | 149 |
   | Eşleşen (son durum) | 103 | 78 |
   | Alarm (UC4 v1 modeli) | 61 | 48 |

9. İki öğrenci numarası; UC3, eğitim, v2 ve bounded UC2 çalıştırma komutları; küçük dosya sorunu ve çözümü; puanlamanın `run_fast_scorer.py` ile yapıldığı.

## Yanlış cümleler

10. **Geç eşleşme örneği:** `cand_9ba92a58076face5` güncel koşuda yok (2x). Yerine `cand_020cad66873d9e4d`: PENDING_VALIDATION → UNMATCHED → MATCHED, olay 37266684.
11. "Per-station / per-candidate state": UC1 durumu Kafka partition'ı başına, UC2 tek global anahtar altında (2x).
12. "Built-in event-time watermarking": işler `timeMode="None"` kullanıyor. Doğrusu: global watermark geride kalan partition'ları düşürüyordu, bu yüzden partition içi kalp atışı kullanıldı.
13. "Bounded RocksDB TTL": kodda TTL yok.
14. "Exactly-once": "en az bir kez işleme + aynı dosya adına yazma = HDFS'te etkin tek sefer". Kafka'da en az bir kez; dosya birleştirme sırasında çökme garantinin dışında.
15. **Deney 4 "0 fark":** satır sayıları 746 ve 744 (2x). 180 aday kimliği aynı (2x), iki adayın son durumu ve istasyon listesi farklı. Yeni koşuya göre yeniden yazılmalı.
16. "Training-serving skew yok" yumuşatılmalı: eğitimde tetikler P varışına göre süzülüyor, canlıda süzülmüyor.
17. "0 sahipsiz run_id": `exp2_d1_j5_L1s_r2` verisi var, `experiment_runs` satırı yok.
18. Deney 2 kaybının nedeni: atılan parça 1 s'den uzun boşluk açıyor, sistem sıfırlanıp 30 s susuyor. Sayı yeni koşudan alınmalı.
19. UC4 0,2414: 2018'i görmemiş modelin hatası olduğu belirtilmeli; son model 2018'i de kullanıyor.

## Koşularda dikkat edilecekler

20. **Deney 4:** UC1 ve UC2 aynı anda, M7.1 saati, `--speed 1` (yaklaşık 1 saat), yeni run_id (`exp4_m71_ft_r2`), `--compact-on-stop` verilmeden. UC2 aday yazmaya başlayınca ikisi de `kill -9` ile öldürülür, saat not edilir, aynı run_id ve checkpoint ile yeniden başlatılır. Eski koşuda UC2'nin öldürüldüğüne dair iz yok (2x). **Düzeltme:** sonuç `exp4_m71_clean` ile değil, `exp5b_m71_s1` ile karşılaştırılır. `exp4_m71_clean` daha geniş katalog aralığı kullandığı için son durumlar zaten farklı çıkar. Katalog üreticisi de `--speed 1` ile, `exp5b_m71_s1`'deki aralıkla (2019-07-06 02:45–03:45), aynı `--wall-zero` ve yeni topic'lerle çalışmalı.
21. **Deney 2:** jitter 5, L = 1 s koşusu yeni run_id ile tekrarlanır. Sonunda `/seismic/bounded/late_chunks_avro` oluşmalı.
22. **Deney 5a:** en son, gece, tek başına, 14 günün tamamı, 2 ve 1 çekirdek.
23. **Yarıda kesilen bounded koşu aynı run_id ile tekrar başlatılmaz.** Dosya birleştirme koşu sonunda kendiliğinden çalışıyor (2x) ve o sırada kesilirse veri kaybolabilir.
24. **`delayed_label_eval.py`:** ilk komut `--append`'siz, diğer ikisi `--append` ile, her biri bir kez (2x).
25. **Demo:** `--speed 1`. `--speed max` ile eşzamanlı çalıştırmada adaylar bozuluyor.
26. **UC3 kontrolü:** `exp3_m71_v2_uc3`, `exp4_m71_clean_uc3`, `exp4_m71_ft_uc3` için koşu 49.280 tahmin bildirdi, tabloda 8.960 görünüyor. `MSCK REPAIR TABLE predictions_avro SYNC PARTITIONS;` sonrası satır sayısı ve `emitted_wall_ms` tarihi kontrol edilmeli.

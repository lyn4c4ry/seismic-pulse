# Rapor için gerekenler

29 Aralık 2026. Rapor yeniden yazıldı; aşağıdakiler gelince boş yerler doldurulacak.
Koşularda dikkat edilecekler: `RAPOR_DUZELTMELERI.md`, 20-26. maddeler.

## Koşular (bu sırayla)

- [ ] **1. UC3 koşuları:** `exp3_m71_v2_uc3`, `exp4_m71_clean_uc3` ve `exp4_m71_ft_uc3` için güncel modelle üretilmiş sonuçlar. Tabloda görünen 8.960 satır 19 Aralık'ın sonucu olabilir; `emitted_wall_ms` tarihine bakın.
- [ ] **2. Deney 4:** aşağıdaki adımlarla, `exp4_m71_ft_r2`. Yaklaşık 1 saat.
- [ ] **3. Deney 2:** jitter 5, L = 1 s, yeni run_id ile. Sonunda `/seismic/bounded/late_chunks_avro` oluşmalı.
- [ ] **4. Deney 5a:** gece, tek başına, 14 günün tamamı, 2 ve 1 çekirdek. Süreleri not edin.

Yarıda kesilen bounded koşuyu aynı run_id ile tekrar başlatmayın.

## Deney 4 adımları

Sonuç `exp4_m71_clean` ile değil, **`exp5b_m71_s1`** ile karşılaştırılacak. Bu yüzden saat aralığı, hız ve katalog aralığı onunla aynı olmalı.

1. Yeni topic'ler:
   ```
   python run_exp5b_producer.py create_topics localhost:9092 exp4r2.wf:12 exp4r2.trg:12 exp4r2.cat:1
   ```
2. Ortak başlangıç zamanı `WZ`: şu andan yaklaşık 3 dakika sonrası, epoch ms. `OFFSET = WZ - 1562381100000`.
3. UC1 ve UC2'yi birlikte başlatın (`launch_exp5b.sh` spark container'ında olmalı):
   ```
   sh launch_exp5b.sh exp4_m71_ft_r2 exp4r2.wf exp4r2.trg exp4r2.cat <OFFSET>
   ```
4. İki üreticiyi iki ayrı terminalde, aynı `WZ` ile başlatın:
   ```
   python run_exp5b_producer.py waveform exp4r2.wf --stations all --start 2019-07-06T02:45:00Z --end 2019-07-06T03:45:00Z --speed 1 --wall-zero <WZ>
   python run_exp5b_producer.py catalog exp4r2.cat --start 2019-07-06T02:45:00Z --end 2019-07-06T03:45:00Z --speed 1 --wall-zero <WZ>
   ```
5. M7.1'den sonra (başlangıçtan yaklaşık 40 dakika sonra), UC2 aday yazarken ikisini de öldürün ve **saati saniyesiyle not edin**. Üreticiler çalışmaya devam etsin.
   ```
   kill -9 $(cat /tmp/exp4_m71_ft_r2_uc1.pid) $(cat /tmp/exp4_m71_ft_r2_uc2.pid)
   ```
6. İki sürecin de kapandığını kontrol edin. Logları kopyalayın, çünkü betik eskilerini siler. Sonra 3. adımdaki komutu **aynen** tekrar çalıştırın; checkpoint'ten devam eder.

Beklenen değerler: 1.571 TRIGGER_ON, 180 aday, 360 büyüklük tahmini, alarm v1 / v2 = 61 / 51. Farklı çıkarsa düzeltmeye çalışmadan olduğu gibi bildirin.

## Bilgi

- [ ] **5.** `exp1_14d_bounded` UC1 kaç çekirdekle koştu: `local[?]`
- [ ] **6.** `spike.py` çıktısı duruyor mu? `LIVE rows ... EXACT MATCH` satırı gerekiyor.
- [ ] **7.** Deney 4 kill saati ve Deney 5a süreleri

## Ekran görüntüleri

- [ ] **8.** `rapor/hive/rapor_ekranlari.hql` içindeki sorguları Beeline'da **tek tek** çalıştırıp terminalin gerçek görüntüsünü alın (S1-S10).
- [ ] **9.** `scorer.py` çalışırken bir terminal görüntüsü (`exp5b_m71_s1`).

## En son

- [ ] **10.** Hepsi bitince yeni HDFS çıktısını (export) gönderin.

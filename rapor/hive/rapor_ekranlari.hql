-- Rapor icin ekran goruntuleri. Beeline'da TEK TEK calistirin, her sonucun terminal goruntusunu alin.
-- <DEMO> yerine demoda kullandiginiz run_id'yi, <FT> yerine yeni Deney 4 run_id'sini yazin.
MSCK REPAIR TABLE triggers_avro SYNC PARTITIONS;
MSCK REPAIR TABLE candidates_avro SYNC PARTITIONS;
MSCK REPAIR TABLE predictions_avro SYNC PARTITIONS;
MSCK REPAIR TABLE station_health_avro SYNC PARTITIONS;

-- S1  tetikler (demo)
SELECT seed_id, kind, trigger_event_ms, ROUND(peak_ratio,2) AS peak FROM triggers_avro
WHERE run_id='<DEMO>' AND kind='TRIGGER_ON' ORDER BY trigger_event_ms LIMIT 10;
-- S2  adaylar (demo)
SELECT candidate_id, state, SIZE(stations) AS n_sta, catalog_event_id, catalog_version FROM candidates_avro
WHERE run_id='<DEMO>' ORDER BY first_trigger_event_ms, n_sta LIMIT 15;
-- S3  buyukluk tahminleri (demo)
SELECT model_version, entity_id, ROUND(prediction,2) AS m_est, alerted FROM predictions_avro
WHERE run_id='<DEMO>' AND model_name='eew_magnitude' ORDER BY event_ms, model_version LIMIT 10;

-- S4  14 gunluk kosu: beklenen TRIGGER_ON 420616, TRIGGER_OFF 420560
SELECT kind, COUNT(*) AS n FROM triggers_avro WHERE run_id='exp1_14d_live' GROUP BY kind;
-- S5  Deney 1: exp1_reconcile.hql icinde 'exp5_14d_p4' yazan iki yeri 'exp1_14d_bounded' yapip calistirin (beklenen: hep 0 fark)

-- S6  UC3 kabul: uc hucrenin n_30d degeri, katalog CSV'sinden bagimsiz sayim. Beklenen 95 / 13 / 20
--     Once: docker cp data/catalog_feed.csv docker-namenode-1:/tmp/ ;
--           docker exec docker-namenode-1 hdfs dfs -mkdir -p /seismic/ref/catalog_csv
--           docker exec docker-namenode-1 hdfs dfs -put -f /tmp/catalog_feed.csv /seismic/ref/catalog_csv/
CREATE EXTERNAL TABLE IF NOT EXISTS catalog_csv (
  available_at STRING, event_id STRING, version STRING, origin_time STRING, lat STRING, lon STRING,
  depth_km STRING, magnitude STRING, mag_type STRING, is_slot_tick STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/seismic/ref/catalog_csv/' TBLPROPERTIES ('skip.header.line.count'='1');

WITH latest AS (
  SELECT event_id, origin_time, CAST(lat AS DOUBLE) AS lat, CAST(lon AS DOUBLE) AS lon, CAST(magnitude AS DOUBLE) AS mag,
         ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY CAST(version AS INT) DESC) AS rn
  FROM catalog_csv WHERE is_slot_tick='false' AND available_at <= '2019-07-04T00:00:00.000Z'),
ind AS (
  SELECT CONCAT(CAST(CAST(FLOOR(lat*2)/2 AS DECIMAL(4,1)) AS STRING),'_',CAST(CAST(FLOOR(lon*2)/2 AS DECIMAL(5,1)) AS STRING)) AS region_cell,
         COUNT(*) AS n_30d_independent
  FROM latest WHERE rn=1 AND mag>=1.5
    AND origin_time > '2019-06-04T00:00:00.000Z' AND origin_time <= '2019-07-04T00:00:00.000Z'
  GROUP BY CONCAT(CAST(CAST(FLOOR(lat*2)/2 AS DECIMAL(4,1)) AS STRING),'_',CAST(CAST(FLOOR(lon*2)/2 AS DECIMAL(5,1)) AS STRING)))
SELECT p.region_cell, p.n_30d AS n_30d_pipeline, i.n_30d_independent
FROM region_profiles_pq p JOIN ind i ON p.region_cell=i.region_cell
WHERE p.run_id='exp1_14d_live' AND p.slot_start='2019-07-04 00:00:00'
  AND p.region_cell IN ('34.0_-118.0','33.5_-117.0','36.0_-118.0');

-- S7  Deney 3: v1 ve v2 ayni sorguda (sema evrimi)
SELECT model_version, scoring_rule_version, run_id, COUNT(*) AS n, SUM(IF(alerted,1,0)) AS alerts FROM predictions_avro
WHERE model_name='eew_magnitude' AND run_id IN ('exp4_m71_clean','exp3_m71_v2') GROUP BY model_version, scoring_rule_version, run_id;

-- S8  Deney 4: exp4_verify.hql, 'exp4_m71_clean' -> 'exp5b_m71_s1' ve 'exp4_m71_ft' -> '<FT>' yapilarak

-- S9  Deney 5c: ayni sorgu, ayni satirlar. Ikisini de ucer kez calistirin, "seconds" satirini goruntuleyin
SET hive.query.results.cache.enabled=false;
SET hive.compute.query.using.stats=false;
SELECT kind, COUNT(*) AS n, ROUND(AVG(peak_ratio),4) AS avg_pr, ROUND(MAX(peak_ratio),4) AS max_pr FROM triggers_avro WHERE run_id='exp1_14d_live' GROUP BY kind;
SELECT kind, COUNT(*) AS n, ROUND(AVG(peak_ratio),4) AS avg_pr, ROUND(MAX(peak_ratio),4) AS max_pr FROM triggers_pq WHERE run_id='exp1_14d_bounded' GROUP BY kind;

-- S10 Deney 6: koku kaydi
SELECT run_id, run_kind, rule_version, replay_speed, reorder_lateness_ms, code_commit FROM experiment_runs ORDER BY run_id;

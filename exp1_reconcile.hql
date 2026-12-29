-- Bounded Parquet karsilastirma tablolari
CREATE EXTERNAL TABLE IF NOT EXISTS triggers_pq (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/triggers_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS candidates_pq (
  run_id STRING,
  candidate_id STRING,
  state STRING,
  first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>,
  catalog_event_id STRING,
  catalog_version INT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/candidates_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS station_health_pq (
  run_id STRING,
  seed_id STRING,
  minute_event_ms BIGINT,
  chunks INT,
  duplicates INT,
  chunks_too_late INT,
  gap_seconds DOUBLE,
  mean_delay_ms BIGINT)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/station_health_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS predictions_pq (
  run_id STRING,
  entity_id STRING,
  features MAP<STRING,DOUBLE>,
  prediction DOUBLE,
  baseline DOUBLE,
  alerted BOOLEAN,
  is_warmup BOOLEAN,
  event_ms BIGINT,
  third_chunk_arrival_wall_ms BIGINT,
  ready_wall_ms BIGINT,
  emitted_wall_ms BIGINT)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/predictions_avro/';

MSCK REPAIR TABLE triggers_pq;
MSCK REPAIR TABLE candidates_pq;
MSCK REPAIR TABLE station_health_pq;
MSCK REPAIR TABLE predictions_pq;

-- [1/5] TRIGGERS (UC1): exp1_14d_live vs exp5_14d_p4
SELECT '1_TRIGGERS' AS check_name,
  COUNT(l.seed_id) AS live_rows,
  COUNT(b.seed_id) AS bounded_rows,
  SUM(CASE WHEN b.seed_id IS NULL THEN 1 ELSE 0 END) AS only_in_live,
  SUM(CASE WHEN l.seed_id IS NULL THEN 1 ELSE 0 END) AS only_in_bounded,
  SUM(CASE WHEN l.seed_id IS NOT NULL AND b.seed_id IS NOT NULL
            AND (ABS(COALESCE(l.peak_ratio,0) - COALESCE(b.peak_ratio,0)) > 1e-6
                 OR COALESCE(l.trigger_id,'') <> COALESCE(b.trigger_id,''))
           THEN 1 ELSE 0 END) AS value_diffs
FROM (SELECT seed_id, kind, trigger_event_ms, trigger_id, peak_ratio
      FROM triggers_avro WHERE rule_version='v1' AND run_id='exp1_14d_live') l
FULL OUTER JOIN
     (SELECT seed_id, kind, trigger_event_ms, trigger_id, peak_ratio
      FROM triggers_pq WHERE rule_version='v1' AND run_id='exp5_14d_p4') b
  ON l.seed_id = b.seed_id AND l.kind = b.kind AND l.trigger_event_ms = b.trigger_event_ms;

-- [BONUS] STATION HEALTH (UC1): exp1_14d_live vs exp5_14d_p4 (duvar saati mean_delay_ms haric)
SELECT '1B_STATION_HEALTH' AS check_name,
  COUNT(l.seed_id) AS live_rows,
  COUNT(b.seed_id) AS bounded_rows,
  SUM(CASE WHEN b.seed_id IS NULL THEN 1 ELSE 0 END) AS only_in_live,
  SUM(CASE WHEN l.seed_id IS NULL THEN 1 ELSE 0 END) AS only_in_bounded,
  SUM(CASE WHEN l.seed_id IS NOT NULL AND b.seed_id IS NOT NULL
            AND (l.chunks <> b.chunks OR l.duplicates <> b.duplicates
                 OR l.chunks_too_late <> b.chunks_too_late
                 OR ABS(COALESCE(l.gap_seconds,0) - COALESCE(b.gap_seconds,0)) > 1e-6)
           THEN 1 ELSE 0 END) AS value_diffs
FROM (SELECT seed_id, minute_event_ms, chunks, duplicates, chunks_too_late, gap_seconds
      FROM station_health_avro WHERE run_id='exp1_14d_live') l
FULL OUTER JOIN
     (SELECT seed_id, minute_event_ms, chunks, duplicates, chunks_too_late, gap_seconds
      FROM station_health_pq WHERE run_id='exp5_14d_p4') b
  ON l.seed_id = b.seed_id AND l.minute_event_ms = b.minute_event_ms;

-- [2/5] FINAL CANDIDATE STATES (UC2): exp1_14d_live vs exp1_14d_bounded
WITH live_final AS (
  SELECT candidate_id, state, first_trigger_event_ms,
         concat_ws(',', sort_array(stations)) AS st_list,
         COALESCE(catalog_event_id,'') AS cat_id, COALESCE(catalog_version,-1) AS cat_ver
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY candidate_id
      ORDER BY CASE state
        WHEN 'MATCHED' THEN 5 WHEN 'UNMATCHED' THEN 4 WHEN 'CONFIRMED' THEN 3
        WHEN 'EXPIRED' THEN 2 ELSE 1 END DESC,
        COALESCE(catalog_version, -1) DESC, size(stations) DESC
    ) AS rn
    FROM candidates_avro WHERE rule_version='v1' AND run_id='exp1_14d_live'
  ) t WHERE rn = 1
),
bounded_final AS (
  SELECT candidate_id, state, first_trigger_event_ms,
         concat_ws(',', sort_array(stations)) AS st_list,
         COALESCE(catalog_event_id,'') AS cat_id, COALESCE(catalog_version,-1) AS cat_ver
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY candidate_id
      ORDER BY CASE state
        WHEN 'MATCHED' THEN 5 WHEN 'UNMATCHED' THEN 4 WHEN 'CONFIRMED' THEN 3
        WHEN 'EXPIRED' THEN 2 ELSE 1 END DESC,
        COALESCE(catalog_version, -1) DESC, size(stations) DESC
    ) AS rn
    FROM candidates_pq WHERE rule_version='v1' AND run_id='exp1_14d_bounded'
  ) t WHERE rn = 1
)
SELECT '2_FINAL_CANDIDATES' AS check_name,
  COUNT(l.candidate_id) AS live_cands,
  COUNT(b.candidate_id) AS bounded_cands,
  SUM(CASE WHEN b.candidate_id IS NULL THEN 1 ELSE 0 END) AS only_in_live,
  SUM(CASE WHEN l.candidate_id IS NULL THEN 1 ELSE 0 END) AS only_in_bounded,
  SUM(CASE WHEN l.candidate_id IS NOT NULL AND b.candidate_id IS NOT NULL
            AND (l.state <> b.state OR l.first_trigger_event_ms <> b.first_trigger_event_ms
                 OR l.st_list <> b.st_list OR l.cat_id <> b.cat_id OR l.cat_ver <> b.cat_ver)
           THEN 1 ELSE 0 END) AS value_diffs
FROM live_final l FULL OUTER JOIN bounded_final b ON l.candidate_id = b.candidate_id;

-- Candidate durum dagilimi (ozet)
SELECT 'LIVE' AS src, state, COUNT(*) AS rows_cnt, COUNT(DISTINCT candidate_id) AS distinct_cands
FROM candidates_avro WHERE rule_version='v1' AND run_id='exp1_14d_live' GROUP BY state
UNION ALL
SELECT 'BOUNDED' AS src, state, COUNT(*) AS rows_cnt, COUNT(DISTINCT candidate_id) AS distinct_cands
FROM candidates_pq WHERE rule_version='v1' AND run_id='exp1_14d_bounded' GROUP BY state;

-- [3/5] MATCHES (UC2): katalog eslesmeleri (catalog_event_id IS NOT NULL)
WITH lm AS (
  SELECT DISTINCT candidate_id, catalog_event_id, catalog_version
  FROM candidates_avro WHERE rule_version='v1' AND run_id='exp1_14d_live' AND catalog_event_id IS NOT NULL
),
bm AS (
  SELECT DISTINCT candidate_id, catalog_event_id, catalog_version
  FROM candidates_pq WHERE rule_version='v1' AND run_id='exp1_14d_bounded' AND catalog_event_id IS NOT NULL
)
SELECT '3_MATCHES' AS check_name,
  COUNT(l.candidate_id) AS live_matches,
  COUNT(b.candidate_id) AS bounded_matches,
  SUM(CASE WHEN b.candidate_id IS NULL THEN 1 ELSE 0 END) AS only_in_live,
  SUM(CASE WHEN l.candidate_id IS NULL THEN 1 ELSE 0 END) AS only_in_bounded,
  SUM(CASE WHEN l.candidate_id IS NOT NULL AND b.candidate_id IS NOT NULL
            AND (l.catalog_event_id <> b.catalog_event_id
                 OR COALESCE(l.catalog_version,-1) <> COALESCE(b.catalog_version,-1))
           THEN 1 ELSE 0 END) AS value_diffs
FROM lm l FULL OUTER JOIN bm b
  ON l.candidate_id = b.candidate_id AND l.catalog_event_id = b.catalog_event_id AND COALESCE(l.catalog_version,-1) = COALESCE(b.catalog_version,-1);

-- [4/5] SLOT FEATURES (UC3): region_profiles_pq (14 gunluk pencere + tum aralik)
SELECT '4_SLOT_FEATURES_14D' AS check_name,
  COUNT(l.region_cell) AS live_rows,
  COUNT(b.region_cell) AS bounded_rows,
  SUM(CASE WHEN b.region_cell IS NULL THEN 1 ELSE 0 END) AS only_in_live,
  SUM(CASE WHEN l.region_cell IS NULL THEN 1 ELSE 0 END) AS only_in_bounded,
  SUM(CASE WHEN l.region_cell IS NOT NULL AND b.region_cell IS NOT NULL
            AND (l.n_1d <> b.n_1d OR l.n_7d <> b.n_7d OR l.n_30d <> b.n_30d OR l.n_m3_30d <> b.n_m3_30d
                 OR ABS(COALESCE(l.max_mag_7d,-99) - COALESCE(b.max_mag_7d,-99)) > 1e-6
                 OR ABS(COALESCE(l.hours_since_m3,-99) - COALESCE(b.hours_since_m3,-99)) > 1e-6
                 OR ABS(COALESCE(l.rate_ratio_7d,-99) - COALESCE(b.rate_ratio_7d,-99)) > 1e-6
                 OR ABS(COALESCE(l.fault_km,-99) - COALESCE(b.fault_km,-99)) > 1e-6)
           THEN 1 ELSE 0 END) AS value_diffs
FROM (SELECT * FROM region_profiles_pq WHERE rule_version='v1' AND run_id='exp1_14d_live' AND dt BETWEEN '2019-07-04' AND '2019-07-17') l
FULL OUTER JOIN
     (SELECT * FROM region_profiles_pq WHERE rule_version='v1' AND run_id='exp1_14d_bounded' AND dt BETWEEN '2019-07-04' AND '2019-07-17') b
  ON l.region_cell = b.region_cell AND l.slot_start = b.slot_start;

-- [5/5] FORECASTS & ESTIMATES (UC3 + UC4): predictions_avro vs predictions_pq
SELECT COALESCE(l.model_name, b.model_name) AS model_name,
  COALESCE(l.model_version, b.model_version) AS model_version,
  COUNT(l.entity_id) AS live_rows,
  COUNT(b.entity_id) AS bounded_rows,
  SUM(CASE WHEN b.entity_id IS NULL THEN 1 ELSE 0 END) AS only_in_live,
  SUM(CASE WHEN l.entity_id IS NULL THEN 1 ELSE 0 END) AS only_in_bounded,
  SUM(CASE WHEN l.entity_id IS NOT NULL AND b.entity_id IS NOT NULL
            AND (ABS(COALESCE(l.prediction,0) - COALESCE(b.prediction,0)) > 1e-6
                 OR ABS(COALESCE(l.baseline,0) - COALESCE(b.baseline,0)) > 1e-6
                 OR l.alerted <> b.alerted OR l.is_warmup <> b.is_warmup)
           THEN 1 ELSE 0 END) AS value_diffs
FROM (SELECT model_name, model_version, entity_id, event_ms, prediction, baseline, alerted, is_warmup
      FROM predictions_avro WHERE run_id='exp1_14d_live' AND dt BETWEEN '2019-07-04' AND '2019-07-17') l
FULL OUTER JOIN
     (SELECT model_name, model_version, entity_id, event_ms, prediction, baseline, alerted, is_warmup
      FROM predictions_pq WHERE run_id='exp1_14d_bounded' AND dt BETWEEN '2019-07-04' AND '2019-07-17') b
  ON l.model_name = b.model_name AND l.model_version = b.model_version
 AND l.entity_id = b.entity_id AND l.event_ms = b.event_ms
GROUP BY COALESCE(l.model_name, b.model_name), COALESCE(l.model_version, b.model_version)
ORDER BY model_name, model_version;

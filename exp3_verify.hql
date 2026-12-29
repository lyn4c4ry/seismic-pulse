MSCK REPAIR TABLE triggers_avro;
MSCK REPAIR TABLE candidates_avro;
MSCK REPAIR TABLE station_health_avro;
MSCK REPAIR TABLE predictions_avro;
MSCK REPAIR TABLE region_profiles_pq;

-- 1) Avro schema evolution: default='v1' olan yeni alani tabloya bagla
ALTER TABLE predictions_avro SET TBLPROPERTIES (
  'avro.schema.url'='hdfs://namenode:8020/seismic/schemas/predictions_avro_v2.avsc'
);

DESCRIBE predictions_avro;

-- 2) Tek SELECT ile hem eski v1 (11 alan) hem yeni v2 (12 alan) Avro dosyalarini oku
SELECT model_name, run_id, model_version, scoring_rule_version,
       COUNT(*) AS rows_cnt,
       SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS alerts
FROM predictions_avro
WHERE run_id IN ('exp4_m71_clean', 'exp3_m71_v2', 'exp4_m71_clean_uc3', 'exp3_m71_v2_uc3')
GROUP BY model_name, run_id, model_version, scoring_rule_version
ORDER BY model_name, scoring_rule_version, run_id, model_version;

-- 3) Ayni tablolarda rule_version=v1 ve rule_version=v2 partition kiyaslamasi
SELECT 'triggers_avro' AS tbl, rule_version, run_id, COUNT(*) AS rows_cnt
FROM triggers_avro
WHERE run_id IN ('exp4_m71_clean', 'exp3_m71_v2')
GROUP BY rule_version, run_id
ORDER BY rule_version, run_id;

SELECT 'candidates_avro' AS tbl, rule_version, run_id,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT candidate_id) AS distinct_cands
FROM candidates_avro
WHERE run_id IN ('exp4_m71_clean', 'exp3_m71_v2')
GROUP BY rule_version, run_id
ORDER BY rule_version, run_id;

-- 4) Provenance (experiment_runs)
SELECT run_id, run_kind, rule_version, model_versions, reorder_lateness_ms
FROM experiment_runs
WHERE run_id IN ('exp4_m71_clean', 'exp3_m71_v2')
ORDER BY run_id;

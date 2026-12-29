MSCK REPAIR TABLE triggers_avro;
MSCK REPAIR TABLE candidates_avro;
MSCK REPAIR TABLE station_health_avro;
MSCK REPAIR TABLE predictions_avro;

SELECT 'triggers_avro' AS tbl, run_id,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT CONCAT_WS('|', trigger_id, kind)) AS distinct_keys,
       COUNT(*) - COUNT(DISTINCT CONCAT_WS('|', trigger_id, kind)) AS dup_rows
FROM triggers_avro
WHERE run_id IN ('exp4_m71_clean', 'exp4_m71_ft')
GROUP BY run_id ORDER BY run_id;

SELECT 'station_health_avro' AS tbl, run_id,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT CONCAT_WS('|', seed_id, CAST(minute_event_ms AS STRING))) AS distinct_keys,
       COUNT(*) - COUNT(DISTINCT CONCAT_WS('|', seed_id, CAST(minute_event_ms AS STRING))) AS dup_rows
FROM station_health_avro
WHERE run_id IN ('exp4_m71_clean', 'exp4_m71_ft')
GROUP BY run_id ORDER BY run_id;

SELECT 'candidates_avro' AS tbl, run_id,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT candidate_id) AS distinct_cands,
       COUNT(DISTINCT CONCAT_WS('|', candidate_id, state, COALESCE(catalog_event_id,''), CAST(COALESCE(catalog_version,-1) AS STRING))) AS distinct_keys,
       COUNT(*) - COUNT(DISTINCT CONCAT_WS('|', candidate_id, state, COALESCE(catalog_event_id,''), CAST(COALESCE(catalog_version,-1) AS STRING))) AS dup_rows
FROM candidates_avro
WHERE run_id IN ('exp4_m71_clean', 'exp4_m71_ft')
GROUP BY run_id ORDER BY run_id;

SELECT model_name, run_id, model_version,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT CONCAT_WS('|', entity_id, CAST(event_ms AS STRING))) AS distinct_keys,
       COUNT(*) - COUNT(DISTINCT CONCAT_WS('|', entity_id, CAST(event_ms AS STRING))) AS dup_rows,
       SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS alerts
FROM predictions_avro
WHERE (model_name = 'eew_magnitude'  AND run_id IN ('exp4_m71_clean', 'exp4_m71_ft'))
   OR (model_name = 'forecast_m3_7d' AND run_id IN ('exp4_m71_clean_uc3', 'exp4_m71_ft_uc3'))
GROUP BY model_name, run_id, model_version
ORDER BY model_name, run_id, model_version;

SELECT 'triggers_diff' AS check_name,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NULL THEN 1 ELSE 0 END) AS missing_in_ft,
       SUM(CASE WHEN c.k IS NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS extra_in_ft,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS matched
FROM (SELECT DISTINCT CONCAT_WS('|', trigger_id, kind) AS k FROM triggers_avro WHERE run_id = 'exp4_m71_clean') c
FULL OUTER JOIN
     (SELECT DISTINCT CONCAT_WS('|', trigger_id, kind) AS k FROM triggers_avro WHERE run_id = 'exp4_m71_ft') f
ON c.k = f.k;

SELECT 'station_health_diff' AS check_name,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NULL THEN 1 ELSE 0 END) AS missing_in_ft,
       SUM(CASE WHEN c.k IS NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS extra_in_ft,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS matched
FROM (SELECT DISTINCT CONCAT_WS('|', seed_id, CAST(minute_event_ms AS STRING)) AS k FROM station_health_avro WHERE run_id = 'exp4_m71_clean') c
FULL OUTER JOIN
     (SELECT DISTINCT CONCAT_WS('|', seed_id, CAST(minute_event_ms AS STRING)) AS k FROM station_health_avro WHERE run_id = 'exp4_m71_ft') f
ON c.k = f.k;

SELECT 'candidates_diff' AS check_name,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NULL THEN 1 ELSE 0 END) AS missing_in_ft,
       SUM(CASE WHEN c.k IS NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS extra_in_ft,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS matched
FROM (SELECT DISTINCT CONCAT_WS('|', candidate_id, state, COALESCE(catalog_event_id,''), CAST(COALESCE(catalog_version,-1) AS STRING)) AS k FROM candidates_avro WHERE run_id = 'exp4_m71_clean') c
FULL OUTER JOIN
     (SELECT DISTINCT CONCAT_WS('|', candidate_id, state, COALESCE(catalog_event_id,''), CAST(COALESCE(catalog_version,-1) AS STRING)) AS k FROM candidates_avro WHERE run_id = 'exp4_m71_ft') f
ON c.k = f.k;

SELECT 'eew_predictions_diff' AS check_name,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NULL THEN 1 ELSE 0 END) AS missing_in_ft,
       SUM(CASE WHEN c.k IS NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS extra_in_ft,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS matched,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NOT NULL AND c.alerted <> f.alerted THEN 1 ELSE 0 END) AS alert_mismatch
FROM (SELECT DISTINCT CONCAT_WS('|', model_version, entity_id) AS k, alerted FROM predictions_avro WHERE model_name = 'eew_magnitude' AND run_id = 'exp4_m71_clean') c
FULL OUTER JOIN
     (SELECT DISTINCT CONCAT_WS('|', model_version, entity_id) AS k, alerted FROM predictions_avro WHERE model_name = 'eew_magnitude' AND run_id = 'exp4_m71_ft') f
ON c.k = f.k;

SELECT 'forecast_predictions_diff' AS check_name,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NULL THEN 1 ELSE 0 END) AS missing_in_ft,
       SUM(CASE WHEN c.k IS NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS extra_in_ft,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NOT NULL THEN 1 ELSE 0 END) AS matched,
       SUM(CASE WHEN c.k IS NOT NULL AND f.k IS NOT NULL AND c.alerted <> f.alerted THEN 1 ELSE 0 END) AS alert_mismatch
FROM (SELECT DISTINCT CONCAT_WS('|', model_version, entity_id, CAST(event_ms AS STRING)) AS k, alerted FROM predictions_avro WHERE model_name = 'forecast_m3_7d' AND run_id = 'exp4_m71_clean_uc3') c
FULL OUTER JOIN
     (SELECT DISTINCT CONCAT_WS('|', model_version, entity_id, CAST(event_ms AS STRING)) AS k, alerted FROM predictions_avro WHERE model_name = 'forecast_m3_7d' AND run_id = 'exp4_m71_ft_uc3') f
ON c.k = f.k;

SELECT run_id, run_kind, rule_version, model_versions, reorder_lateness_ms
FROM experiment_runs
WHERE run_id LIKE 'exp4_%' ORDER BY run_id;

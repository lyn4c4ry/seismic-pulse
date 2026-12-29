SELECT run_id, track, run_kind, rule_version, model_versions, replay_speed, reorder_lateness_ms, start_time, end_time
FROM experiment_runs
ORDER BY start_time, run_id;

-- Hive cikti tablolarinda olup experiment_runs'ta eksik kalan run_id var mi?
WITH all_runs AS (
  SELECT DISTINCT run_id FROM triggers_avro
  UNION
  SELECT DISTINCT run_id FROM triggers_pq
  UNION
  SELECT DISTINCT run_id FROM candidates_avro
  UNION
  SELECT DISTINCT run_id FROM candidates_pq
  UNION
  SELECT DISTINCT run_id FROM predictions_avro
  UNION
  SELECT DISTINCT run_id FROM predictions_pq
  UNION
  SELECT DISTINCT run_id FROM region_profiles_pq
)
SELECT a.run_id AS missing_in_experiment_runs
FROM all_runs a
LEFT ANTI JOIN experiment_runs e ON a.run_id = e.run_id
ORDER BY a.run_id;
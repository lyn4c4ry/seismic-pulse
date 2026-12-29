WITH live_runs AS (
  SELECT DISTINCT run_id FROM triggers_avro
  UNION
  SELECT DISTINCT run_id FROM candidates_avro
  UNION
  SELECT DISTINCT run_id FROM predictions_avro
)
SELECT 'LIVE' AS layer, a.run_id AS missing_in_experiment_runs
FROM live_runs a
LEFT OUTER JOIN experiment_runs e ON a.run_id = e.run_id
WHERE e.run_id IS NULL
ORDER BY a.run_id;

WITH bounded_runs AS (
  SELECT DISTINCT run_id FROM triggers_pq
  UNION
  SELECT DISTINCT run_id FROM candidates_pq
  UNION
  SELECT DISTINCT run_id FROM predictions_pq
  UNION
  SELECT DISTINCT run_id FROM region_profiles_pq
)
SELECT 'BOUNDED' AS layer, a.run_id AS missing_in_experiment_runs
FROM bounded_runs a
LEFT OUTER JOIN experiment_runs e ON a.run_id = e.run_id
WHERE e.run_id IS NULL
ORDER BY a.run_id;
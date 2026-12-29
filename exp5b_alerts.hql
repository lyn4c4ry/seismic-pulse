SELECT p.run_id AS run_id, p.model_version AS model_version, p.entity_id AS entity_id,
  c.catalog_event_id AS catalog_event_id, p.prediction AS prediction,
  p.alerted AS alerted, p.emitted_wall_ms AS emitted_wall_ms,
  e.replay_offset_ms AS replay_offset_ms
FROM predictions_avro p
JOIN (
  SELECT DISTINCT run_id, candidate_id, catalog_event_id
  FROM candidates_avro
  WHERE run_id IN ('exp5b_m64_s1','exp5b_m71_s1') AND catalog_event_id IN ('38443183','38457511')
) c ON p.run_id = c.run_id AND p.entity_id = c.candidate_id
JOIN experiment_runs e ON p.run_id = e.run_id
WHERE p.run_id IN ('exp5b_m64_s1','exp5b_m71_s1') AND p.model_name = 'eew_magnitude'
ORDER BY p.run_id, p.model_version, p.emitted_wall_ms;
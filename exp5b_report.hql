MSCK REPAIR TABLE triggers_avro;
MSCK REPAIR TABLE candidates_avro;
MSCK REPAIR TABLE predictions_avro;
MSCK REPAIR TABLE station_health_avro;

SELECT 'triggers' AS tbl, run_id, COUNT(*) AS n
FROM triggers_avro WHERE run_id IN ('exp5b_m64_s1','exp5b_m71_s1') GROUP BY run_id
UNION ALL
SELECT 'candidates', run_id, COUNT(DISTINCT candidate_id)
FROM candidates_avro WHERE run_id IN ('exp5b_m64_s1','exp5b_m71_s1') GROUP BY run_id
UNION ALL
SELECT 'predictions', run_id, COUNT(*)
FROM predictions_avro WHERE run_id IN ('exp5b_m64_s1','exp5b_m71_s1') GROUP BY run_id;

SELECT t.run_id,
  COUNT(*) AS n_triggers,
  ROUND(percentile_approx(t.emitted_wall_ms - (t.trigger_event_ms + e.replay_offset_ms), 0.50), 1) AS trig_p50_ms,
  ROUND(percentile_approx(t.emitted_wall_ms - (t.trigger_event_ms + e.replay_offset_ms), 0.95), 1) AS trig_p95_ms,
  MAX(t.emitted_wall_ms - (t.trigger_event_ms + e.replay_offset_ms)) AS trig_max_ms
FROM triggers_avro t
JOIN experiment_runs e ON t.run_id = e.run_id
WHERE t.run_id IN ('exp5b_m64_s1','exp5b_m71_s1')
  AND ((t.run_id='exp5b_m64_s1' AND t.trigger_event_ms >= 1562259600000)
    OR (t.run_id='exp5b_m71_s1' AND t.trigger_event_ms >= 1562381100000))
GROUP BY t.run_id;

SELECT p.run_id, p.model_version,
  COUNT(*) AS n_preds,
  SUM(CASE WHEN p.alerted THEN 1 ELSE 0 END) AS n_alerts,
  ROUND(percentile_approx(p.emitted_wall_ms - p.ready_wall_ms, 0.50), 1) AS scoring_p50_ms,
  ROUND(percentile_approx(p.emitted_wall_ms - p.ready_wall_ms, 0.95), 1) AS scoring_p95_ms,
  ROUND(percentile_approx(p.emitted_wall_ms - p.third_chunk_arrival_wall_ms, 0.50), 1) AS e2e_p50_ms,
  ROUND(percentile_approx(p.emitted_wall_ms - p.third_chunk_arrival_wall_ms, 0.95), 1) AS e2e_p95_ms
FROM predictions_avro p
WHERE p.run_id IN ('exp5b_m64_s1','exp5b_m71_s1') AND p.model_name = 'eew_magnitude'
  AND ((p.run_id='exp5b_m64_s1' AND p.event_ms >= 1562259600000)
    OR (p.run_id='exp5b_m71_s1' AND p.event_ms >= 1562381100000))
GROUP BY p.run_id, p.model_version
ORDER BY p.run_id, p.model_version;
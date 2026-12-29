-- Tum satirlarin multiset kiyasi (state, stations, catalog_event_id, catalog_version dahil)
WITH l AS (
  SELECT candidate_id, state, first_trigger_event_ms,
         concat_ws(',', sort_array(stations)) AS st_list,
         COALESCE(catalog_event_id,'') AS cat_id, COALESCE(catalog_version,-1) AS cat_ver,
         COUNT(*) AS cnt
  FROM candidates_avro WHERE rule_version='v1' AND run_id='exp1_14d_live'
  GROUP BY candidate_id, state, first_trigger_event_ms, concat_ws(',', sort_array(stations)),
           COALESCE(catalog_event_id,''), COALESCE(catalog_version,-1)
),
b AS (
  SELECT candidate_id, state, first_trigger_event_ms,
         concat_ws(',', sort_array(stations)) AS st_list,
         COALESCE(catalog_event_id,'') AS cat_id, COALESCE(catalog_version,-1) AS cat_ver,
         COUNT(*) AS cnt
  FROM candidates_pq WHERE rule_version='v1' AND run_id='exp1_14d_bounded'
  GROUP BY candidate_id, state, first_trigger_event_ms, concat_ws(',', sort_array(stations)),
           COALESCE(catalog_event_id,''), COALESCE(catalog_version,-1)
)
SELECT 'CANDIDATES_FULL_MULTISET' AS check_name,
  COUNT(l.candidate_id) AS live_groups,
  COUNT(b.candidate_id) AS bounded_groups,
  SUM(CASE WHEN b.candidate_id IS NULL THEN 1 ELSE 0 END) AS only_in_live,
  SUM(CASE WHEN l.candidate_id IS NULL THEN 1 ELSE 0 END) AS only_in_bounded,
  SUM(CASE WHEN l.candidate_id IS NOT NULL AND b.candidate_id IS NOT NULL AND l.cnt <> b.cnt THEN 1 ELSE 0 END) AS count_diffs
FROM l FULL OUTER JOIN b
  ON l.candidate_id = b.candidate_id AND l.state = b.state
 AND l.first_trigger_event_ms = b.first_trigger_event_ms
 AND l.st_list = b.st_list AND l.cat_id = b.cat_id AND l.cat_ver = b.cat_ver;

-- Mevcut experiment_runs icerigi (Deney 6 kontrol)
SELECT run_id, track, run_kind, rule_version, model_versions, replay_speed, reorder_lateness_ms
FROM experiment_runs
ORDER BY start_time;
-- [2/5] FINAL CANDIDATE STATES (UC2): tam durum yasam dongusu onceligi ile
WITH live_final AS (
  SELECT candidate_id, state, first_trigger_event_ms,
         concat_ws(',', sort_array(stations)) AS st_list,
         COALESCE(catalog_event_id,'') AS cat_id, COALESCE(catalog_version,-1) AS cat_ver
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY candidate_id
      ORDER BY CASE state
        WHEN 'REVISED' THEN 7
        WHEN 'MATCHED' THEN 6
        WHEN 'UNMATCHED' THEN 5
        WHEN 'DISCARDED' THEN 4
        WHEN 'PENDING_VALIDATION' THEN 3
        WHEN 'CONFIRMED' THEN 2
        WHEN 'PRELIMINARY' THEN 1
        ELSE 0 END DESC,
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
        WHEN 'REVISED' THEN 7
        WHEN 'MATCHED' THEN 6
        WHEN 'UNMATCHED' THEN 5
        WHEN 'DISCARDED' THEN 4
        WHEN 'PENDING_VALIDATION' THEN 3
        WHEN 'CONFIRMED' THEN 2
        WHEN 'PRELIMINARY' THEN 1
        ELSE 0 END DESC,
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

-- [5/5] FORECASTS & ESTIMATES (UC3 + UC4): 14 gunluk kanonik pencere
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
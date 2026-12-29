-- 1) Ger?ek duplicate kontrol? (stations dahil tam sat?r anahtar?)
SELECT run_id,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT candidate_id) AS distinct_cands,
       COUNT(DISTINCT CONCAT_WS('|', candidate_id, state, CONCAT_WS(',', stations), COALESCE(catalog_event_id,''), CAST(COALESCE(catalog_version,-1) AS STRING))) AS distinct_exact_rows,
       COUNT(*) - COUNT(DISTINCT CONCAT_WS('|', candidate_id, state, CONCAT_WS(',', stations), COALESCE(catalog_event_id,''), CAST(COALESCE(catalog_version,-1) AS STRING))) AS exact_dup_rows
FROM candidates_avro
WHERE run_id IN ('exp4_m71_clean', 'exp4_m71_ft')
GROUP BY run_id ORDER BY run_id;

-- 2) Benzersiz 180 candidate_id set-diff
SELECT 'candidate_ids_diff' AS check_name,
       SUM(CASE WHEN c.candidate_id IS NOT NULL AND f.candidate_id IS NULL THEN 1 ELSE 0 END) AS missing_in_ft,
       SUM(CASE WHEN c.candidate_id IS NULL AND f.candidate_id IS NOT NULL THEN 1 ELSE 0 END) AS extra_in_ft,
       SUM(CASE WHEN c.candidate_id IS NOT NULL AND f.candidate_id IS NOT NULL THEN 1 ELSE 0 END) AS matched
FROM (SELECT DISTINCT candidate_id FROM candidates_avro WHERE run_id = 'exp4_m71_clean') c
FULL OUTER JOIN
     (SELECT DISTINCT candidate_id FROM candidates_avro WHERE run_id = 'exp4_m71_ft') f
ON c.candidate_id = f.candidate_id;

-- 3) Sadece farkl?la?an 2-5 ara sat?r?n ne oldu?unu g?r
SELECT COALESCE(c.candidate_id, f.candidate_id) AS cid,
       c.state AS clean_state, c.cat AS clean_cat, c.nst AS clean_nst,
       f.state AS ft_state,    f.cat AS ft_cat,    f.nst AS ft_nst
FROM (SELECT candidate_id, state, CONCAT_WS(':', COALESCE(catalog_event_id,''), CAST(COALESCE(catalog_version,-1) AS STRING)) AS cat, SIZE(stations) AS nst
      FROM candidates_avro WHERE run_id = 'exp4_m71_clean') c
FULL OUTER JOIN
     (SELECT candidate_id, state, CONCAT_WS(':', COALESCE(catalog_event_id,''), CAST(COALESCE(catalog_version,-1) AS STRING)) AS cat, SIZE(stations) AS nst
      FROM candidates_avro WHERE run_id = 'exp4_m71_ft') f
ON c.candidate_id = f.candidate_id AND c.state = f.state AND c.cat = f.cat AND c.nst = f.nst
WHERE c.candidate_id IS NULL OR f.candidate_id IS NULL
ORDER BY cid LIMIT 20;

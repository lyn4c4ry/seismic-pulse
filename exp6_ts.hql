SELECT 'triggers_avro' AS tbl, run_id, MIN(emitted_wall_ms) AS min_wall_ms, MAX(emitted_wall_ms) AS max_wall_ms, COUNT(*) AS n
FROM triggers_avro WHERE run_id IN ('exp1_14d_live','exp3_m71_v2','exp4_m71_clean','exp4_m71_ft')
GROUP BY run_id
UNION ALL
SELECT 'triggers_pq', run_id, MIN(emitted_wall_ms), MAX(emitted_wall_ms), COUNT(*)
FROM triggers_pq WHERE run_id IN ('exp5_14d_p1','exp5_14d_p2','exp5_14d_p4')
GROUP BY run_id
UNION ALL
SELECT 'predictions_avro', run_id, MIN(emitted_wall_ms), MAX(emitted_wall_ms), COUNT(*)
FROM predictions_avro WHERE run_id IN ('exp1_14d_live','exp3_m71_v2','exp3_m71_v2_uc3','exp4_m71_clean','exp4_m71_clean_uc3','exp4_m71_ft','exp4_m71_ft_uc3')
GROUP BY run_id
ORDER BY tbl, run_id;
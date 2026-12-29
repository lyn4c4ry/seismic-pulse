MSCK REPAIR TABLE triggers_avro SYNC PARTITIONS;
MSCK REPAIR TABLE triggers_pq SYNC PARTITIONS;
MSCK REPAIR TABLE candidates_avro SYNC PARTITIONS;
MSCK REPAIR TABLE candidates_pq SYNC PARTITIONS;
MSCK REPAIR TABLE predictions_avro SYNC PARTITIONS;
MSCK REPAIR TABLE predictions_pq SYNC PARTITIONS;
MSCK REPAIR TABLE station_health_avro SYNC PARTITIONS;
MSCK REPAIR TABLE station_health_pq SYNC PARTITIONS;
MSCK REPAIR TABLE region_profiles_pq SYNC PARTITIONS;

SELECT 'triggers_avro' AS tbl, run_id, COUNT(*) AS n FROM triggers_avro GROUP BY run_id
UNION ALL
SELECT 'triggers_pq', run_id, COUNT(*) FROM triggers_pq GROUP BY run_id
UNION ALL
SELECT 'candidates_avro', run_id, COUNT(*) FROM candidates_avro GROUP BY run_id
UNION ALL
SELECT 'candidates_pq', run_id, COUNT(*) FROM candidates_pq GROUP BY run_id
UNION ALL
SELECT 'predictions_avro', run_id, COUNT(*) FROM predictions_avro GROUP BY run_id
UNION ALL
SELECT 'predictions_pq', run_id, COUNT(*) FROM predictions_pq GROUP BY run_id
UNION ALL
SELECT 'region_profiles_pq', run_id, COUNT(*) FROM region_profiles_pq GROUP BY run_id
ORDER BY tbl, run_id;
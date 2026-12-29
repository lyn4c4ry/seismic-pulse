SELECT kind, COUNT(*) AS n, ROUND(AVG(peak_ratio), 4) AS avg_pr, ROUND(MAX(peak_ratio), 4) AS max_pr FROM bench_triggers_avro GROUP BY kind;

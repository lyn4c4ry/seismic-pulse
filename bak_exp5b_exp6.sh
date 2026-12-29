#!/bin/sh
rm -rf /tmp/exp5b_exp6_backup
mkdir -p /tmp/exp5b_exp6_backup/experiment_runs /tmp/exp5b_exp6_backup/exp5b_avro
hdfs dfs -get /seismic/bounded/experiment_runs/* /tmp/exp5b_exp6_backup/experiment_runs/ 2>/dev/null || true
for tbl in triggers_avro candidates_avro predictions_avro station_health_avro; do
  mkdir -p "/tmp/exp5b_exp6_backup/exp5b_avro/$tbl"
  for p in $(hdfs dfs -find "/seismic/live/$tbl" -name '*exp5b*' 2>/dev/null); do
    rel=$(echo "$p" | sed "s|^/seismic/live/$tbl/||")
    dir=$(dirname "$rel")
    mkdir -p "/tmp/exp5b_exp6_backup/exp5b_avro/$tbl/$dir"
    hdfs dfs -get "$p" "/tmp/exp5b_exp6_backup/exp5b_avro/$tbl/$rel" 2>/dev/null || true
  done
done
echo "Yedeklenen dosya sayisi: $(find /tmp/exp5b_exp6_backup -type f | wc -l)"
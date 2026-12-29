#!/bin/sh
rm -rf /tmp/exp5b_exp6_backup
mkdir -p /tmp/exp5b_exp6_backup/experiment_runs /tmp/exp5b_exp6_backup/exp5b_avro
hdfs dfs -get /seismic/bounded/experiment_runs/* /tmp/exp5b_exp6_backup/experiment_runs/ 2>/dev/null || true
for tbl in triggers_avro candidates_avro predictions_avro station_health_avro; do
  dirs=$(hdfs dfs -find "/seismic/live/$tbl" -name '*exp5b*' 2>/dev/null | sed 's|/[^/]*$||' | sort -u)
  for d in $dirs; do
    rel=$(echo "$d" | sed "s|^/seismic/live/$tbl/||")
    mkdir -p "/tmp/exp5b_exp6_backup/exp5b_avro/$tbl/$rel"
    hdfs dfs -get "$d/*exp5b*" "/tmp/exp5b_exp6_backup/exp5b_avro/$tbl/$rel/" 2>/dev/null || true
  done
done
echo "Yedeklenen dosya sayisi: $(find /tmp/exp5b_exp6_backup -type f | wc -l)"
du -sh /tmp/exp5b_exp6_backup
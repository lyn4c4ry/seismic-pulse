#!/bin/sh
RID="$1"
WF_TOPIC="$2"
TRG_TOPIC="$3"
CAT_TOPIC="$4"
OFFSET_MS="$5"
SPARK_SUBMIT="/opt/spark/bin/spark-submit"
PKGS="org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1"

rm -f "/tmp/${RID}_uc1.log" "/tmp/${RID}_uc2.log" "/tmp/${RID}_uc1.pid" "/tmp/${RID}_uc2.pid"

nohup "$SPARK_SUBMIT" --master local[2] --driver-memory 640m \
  --conf spark.jars.ivy=/opt/spark/ivy-cache \
  --packages "$PKGS" \
  /app/src/uc1_job.py \
  --mode live --run-id "$RID" \
  --rules-config /app/config/rules_v1.json --rule-version v1 \
  --lateness-ms 1000 --replay-offset-ms "$OFFSET_MS" \
  --bootstrap kafka:19092 --topic "$WF_TOPIC" --triggers-topic "$TRG_TOPIC" \
  --starting-offsets earliest --shuffle-partitions 4 \
  --live-timeout-sec 3760 \
  > "/tmp/${RID}_uc1.log" 2>&1 < /dev/null &
echo $! > "/tmp/${RID}_uc1.pid"

nohup "$SPARK_SUBMIT" --master local[2] --driver-memory 640m \
  --conf spark.jars.ivy=/opt/spark/ivy-cache \
  --packages "$PKGS" \
  /app/src/uc2_job.py \
  --mode live --run-id "$RID" --source-run-id "$RID" \
  --rules-config /app/config/rules_v1.json --rule-version v1 \
  --bootstrap kafka:19092 --triggers-topic "$TRG_TOPIC" --catalog-topic "$CAT_TOPIC" \
  --starting-offsets earliest \
  --live-timeout-sec 3790 \
  > "/tmp/${RID}_uc2.log" 2>&1 < /dev/null &
echo $! > "/tmp/${RID}_uc2.pid"

echo "LAUNCHED uc1_pid=$(cat /tmp/${RID}_uc1.pid) uc2_pid=$(cat /tmp/${RID}_uc2.pid)"
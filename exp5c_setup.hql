DROP TABLE IF EXISTS bench_triggers_avro;
DROP TABLE IF EXISTS bench_triggers_pq;

CREATE EXTERNAL TABLE bench_triggers_avro (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (dt STRING)
STORED AS AVRO
LOCATION '/seismic/bench/triggers_avro/';

CREATE EXTERNAL TABLE bench_triggers_pq (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bench/triggers_pq/';

MSCK REPAIR TABLE bench_triggers_avro;
MSCK REPAIR TABLE bench_triggers_pq;
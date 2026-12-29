-- Section 4.5 Shared ML Platform external tables in Hive 4 (Parquet under /seismic/).

CREATE EXTERNAL TABLE IF NOT EXISTS model_registry (
  model_version STRING,
  model_type STRING,
  feature_version STRING,
  model_json STRING,
  val_metric DOUBLE,
  trained_at_ms BIGINT)
PARTITIONED BY (model_name STRING)
STORED AS PARQUET
LOCATION '/seismic/model_registry/';

CREATE EXTERNAL TABLE IF NOT EXISTS labels (
  run_id STRING,
  entity_id STRING,
  event_ms BIGINT,
  label_status STRING,
  label_value DOUBLE,
  label_version INT,
  label_cutoff_ms BIGINT,
  catalog_event_id STRING,
  as_of_ms BIGINT,
  updated_wall_ms BIGINT)
PARTITIONED BY (model_name STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/labels/';

CREATE EXTERNAL TABLE IF NOT EXISTS evaluation (
  run_id STRING,
  model_version STRING,
  entity_id STRING,
  event_ms BIGINT,
  eval_version INT,
  label_status STRING,
  prediction DOUBLE,
  baseline DOUBLE,
  alerted BOOLEAN,
  label_value DOUBLE,
  squared_error DOUBLE,
  baseline_squared_error DOUBLE,
  abs_error DOUBLE,
  is_hit BOOLEAN,
  is_false_alarm BOOLEAN,
  as_of_ms BIGINT,
  evaluated_wall_ms BIGINT)
PARTITIONED BY (model_name STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/evaluation/';

MSCK REPAIR TABLE model_registry;
MSCK REPAIR TABLE labels;
MSCK REPAIR TABLE evaluation;

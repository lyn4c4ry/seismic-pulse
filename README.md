# Seismic Pulse — Distributed Real-Time Seismic Event Detection & Early Warning System

**High-Performance Data Processing Course Project — Track A (Apache Spark 4.0.1 Structured Streaming)**  
**Institution:** Ege University, Department of Computer Engineering  
**Authors:** Sercan Coşar (`05250000099`), Emir Orhan Turunç (`05230000393`), Orçun Alver (`05230000331`)  
**Date:** December 30, 2026

---

## Architecture Overview (Kappa Architecture)

Seismic Pulse implements a unified Kappa Architecture pipeline over the 2019 Ridgecrest earthquake sequence (`2019-07-04` to `2019-07-18`, SCEDC `s3://scedc-pds`), executing the **same streaming codebase** (`src/uc1_job.py`, `src/uc2_job.py`, `src/uc3_job.py`) in both **Live** (Avro) and **Bounded** (`Trigger.AvailableNow`, Parquet) modes:

- **Messaging:** Apache Kafka 4.1.0 (KRaft) — `seis.waveform.chunks` (12p), `seis.triggers` (12p), `seis.catalog.feed` (1p)
- **Stream Processing:** Apache Spark 4.0.1 Structured Streaming with `transformWithStateInPandas` + RocksDB state stores (`timeMode="None"` with per-partition 1 s heartbeats and configurable allowed lateness `L = 1 s / 5 s`)
- **Storage & SQL:** Apache HDFS 3.4.1 (`/seismic/live/` Avro, `/seismic/bounded/` Parquet, `/seismic/model_registry/`) + Apache Hive 4.0.1 external tables

### Repository Layout

| Path | Description |
|---|---|
| `src/` | Unified Spark jobs (`uc1_job.py`, `uc2_job.py`, `uc3_job.py`), offline MLlib training (`train_uc3.py`, `train_uc4.py`), `delayed_label_eval.py`, `log_experiment.py`, `spike.py`, and unit tests (`test_uc1_fixtures.py`, `test_uc2_core.py`, `test_uc3_fixtures.py`) |
| `config/` | Versioned detection/association rules (`rules_v1.json`, `rules_v2.json`) |
| `contract/` | Avro schemas (`contract/avro/`, including evolved `predictions_avro_v2.avsc`) and Hive DDL (`contract.hql`, `ml_platform.hql`) |
| `docker/` | 6-container Docker Compose cluster (`docker-compose.yml` + `docker-compose.spark.yml`) |
| `producers/` | Reference waveform and catalog Kafka producers |
| `seismohelpers/` | Provided Python signal-processing helpers and unit tests |
| `scorer/` | Official course evaluation scorer (`scorer/scorer.py`) |
| `rapor/hive/` | Hive Beeline verification queries (`rapor_ekranlari.hql`) |
| `report_figures/` | Report charts (`fig1`, `fig2`), verified Beeline/scorer terminal screenshots (`ss_S1`–`ss_S10`, `ss_UC3_49280`, `ss_scorer_*`), `spike_output.txt`, and `exp4_fault_tolerance_summary.txt` |

---

## Quick Start

### 1. Start the Cluster & Initialize HDFS / Hive
```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.spark.yml up -d
docker exec docker-namenode-1 hdfs dfs -mkdir -p /seismic/live /seismic/bounded /seismic/checkpoints /seismic/schemas /seismic/ref/catalog_csv
docker exec docker-namenode-1 hdfs dfs -chmod -R 777 /seismic
docker exec docker-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -f /contract/contract.hql
```

### 2. Run Unit Tests & Technology Spike
```bash
# Unit & acceptance fixture tests (26/26 passed)
python -m pytest -q src/test_uc1_fixtures.py src/test_uc2_core.py src/test_uc3_fixtures.py seismohelpers/python/tests

# Standalone technology spike (proves live == bounded parity & quiet-partition timer)
# Expected: LIVE rows: 11 | BOUNDED rows: 11 | EXACT MATCH: True (SPIKE_QUIET_TIMER count: 1)
spark-submit --master local[2] --driver-memory 1g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1 \
  /app/src/spike.py --bootstrap kafka:19092 --topic seis.waveform.spike_dev
```

### 3. Run Live Demo (5 Dev Stations, M7.1 Ridgecrest Window)
```bash
# Create Kafka topics
python3 run_exp5b_producer.py create_topics kafka:19092 seis.waveform.chunks:12 seis.catalog.feed:1 seis.triggers:12

# Replay 5 Dev stations (03:15–03:25 UTC) and catalog (03:15–03:40 UTC)
python3 producers/waveform_producer.py --bootstrap kafka:19092 --stations dev --start 2019-07-06T03:15:00Z --end 2019-07-06T03:25:00Z --speed 1
python3 producers/catalog_producer.py  --bootstrap kafka:19092 --start 2019-07-06T03:15:00Z --end 2019-07-06T03:40:00Z --speed 1

# Launch Live UC1 and UC2/UC4 jobs
spark-submit --master local[2] --driver-memory 1g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1 \
  /app/src/uc1_job.py --mode live --run-id demo_m71_live --rules-config /app/config/rules_v1.json \
  --rule-version v1 --lateness-ms 1000 --bootstrap kafka:19092 --topic seis.waveform.chunks --triggers-topic seis.triggers

spark-submit --master local[2] --driver-memory 1g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1 \
  /app/src/uc2_job.py --mode live --run-id demo_m71_live --source-run-id demo_m71_live \
  --rules-config /app/config/rules_v1.json --rule-version v1 --bootstrap kafka:19092 \
  --triggers-topic seis.triggers --catalog-topic seis.catalog.feed
```

Register partitions and query in Hive Beeline:
```sql
MSCK REPAIR TABLE triggers_avro SYNC PARTITIONS;
MSCK REPAIR TABLE candidates_avro SYNC PARTITIONS;
MSCK REPAIR TABLE predictions_avro SYNC PARTITIONS;

SELECT seed_id, kind, trigger_event_ms, ROUND(peak_ratio, 2) AS peak
FROM triggers_avro WHERE run_id='demo_m71_live' AND kind='TRIGGER_ON' ORDER BY trigger_event_ms LIMIT 10;

SELECT candidate_id, state, SIZE(stations) AS n_sta, catalog_event_id, catalog_version
FROM candidates_avro WHERE run_id='demo_m71_live' ORDER BY first_trigger_event_ms, n_sta LIMIT 15;

SELECT model_version, entity_id, ROUND(prediction, 2) AS m_est, alerted
FROM predictions_avro WHERE run_id='demo_m71_live' AND model_name='eew_magnitude' ORDER BY event_ms, model_version LIMIT 10;
```

### 4. Bounded Reprocessing, UC3, v2 Deployment, Training & Scoring
```bash
# Bounded reprocessing (Parquet)
spark-submit --master local[4] --driver-memory 2g --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1 \
  /app/src/uc1_job.py --mode bounded --run-id exp1_14d_bounded --rules-config /app/config/rules_v1.json --bootstrap kafka:19092 --topic seis.waveform.chunks --triggers-topic seis.triggers

# UC3 regional forecasting
spark-submit --master local[2] --driver-memory 1g --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1 \
  /app/src/uc3_job.py --mode live --run-id exp1_14d_live --rule-version v1 --bootstrap kafka:19092 --topic seis.catalog.feed --emit-from 2019-06-04T00:00:00Z --warmup-until 2019-07-04T00:00:00Z

# Rule v2 reprocessing with evolved Avro schema
spark-submit --master local[2] --driver-memory 1g --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1 \
  /app/src/uc1_job.py --mode live --run-id exp3_m71_v2 --rules-config /app/config/rules_v2.json --rule-version v2 --bootstrap kafka:19092 --topic seis.waveform.chunks --triggers-topic seis.triggers.v2

# Offline MLlib model training (UC3 & UC4)
spark-submit --master local[2] --driver-memory 1g /app/src/train_uc3.py --assets /app/data --registry hdfs://namenode:8020/seismic/model_registry
spark-submit --master local[2] --driver-memory 1g /app/src/train_uc4.py --assets /app/data --registry hdfs://namenode:8020/seismic/model_registry

# Official course scorer
python3 scorer/scorer.py --export export_official --assets data --run-id exp5b_m71_s1 --uc 1,2,4 \
  --start 2019-07-06T02:45:00Z --end 2019-07-06T03:45:00Z
```

---

## Verified Experimental Highlights

- **Exp 1 (Kappa Reconciliation):** `exp1_14d_live` vs. `exp1_14d_bounded` — `841,176` triggers (`420,616` `TRIGGER_ON`), `44,783,999` processed chunks (`0` too-late), `52,143` candidates, **0 discrepancies**.
- **Exp 2 (Late Data Sensitivity):** Under `jitter=5 s, L=1 s` (`exp2_d1_j5_L1s_v2`), `1,006,600` late chunks (`31.48%`) routed to `/seismic/bounded/late_chunks_avro`; increasing to `L=5 s` reduced late drops to `0`.
- **Exp 3 (v2 & Avro Schema Evolution):** `predictions_avro_v2.avsc` reads legacy `v1` and reprocessed `v2` partitions in one Hive query; UC3 `exp3_m71_v2_uc3` verified at `49,280 / 49,280`.
- **Exp 4 (Fault Tolerance):** Forced `kill -9` + RocksDB checkpoint restart on UC1 (`22 s`), UC2/UC4 (`16 s`), and UC3 (`17 s`) — **0 lost, 0 extra, 0 duplicates** across all 5 tables.
- **Exp 5a (Horizontal Scaling, 14 days / 59.3M msgs):** `1 core: 8,764.16 s (6,766.4 msg/s, 1.00×)` → `2 cores: 5,314.52 s (11,158.4 msg/s, 1.65×)` → `4 cores: 3,546.00 s (16,723.5 msg/s, 2.47×)`.
- **Exp 5c (Avro vs. Parquet, 841,176 rows, cache disabled):** Parquet median `3.82 s` vs. Avro median `8.49 s` (**2.22× faster**).
- **Exp 6 (Provenance):** `31` official runs in `experiment_runs`, **0 orphan `run_id`s**.

---

## Data Sources & Citations

- **Southern California Earthquake Data Center (SCEDC):** SCEDC High-Performance Data Processing Dataset (`s3://scedc-pds`). `doi:10.7909/C3WD3xH1`.
- **Southern California Seismic Network (SCSN):** Southern California Seismic Network Data Catalog (network `CI`). `doi:10.7914/SN/CI`.
- **California Geological Survey (CGS):** Quaternary Fault Activity Map of California.

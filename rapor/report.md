# Seismic Pulse

**Streaming earthquake detection, forecasting and early magnitude estimation on a Kappa architecture**

High-Performance Data Processing, term project report. Ege University, Department of Computer Engineering. 30 December 2026.

| Name | Student number |
|---|---|
| Sercan Coşar | 05250000099 |
| Emir Orhan Turunç | 05230000393 |
| Orçun Alver | 05230000331 |

Track A: Spark Structured Streaming 4.0.1

[TOC]

## 1. Summary

Seismic Pulse replays 14 days of waveforms from 40 stations around Ridgecrest (4–17 July 2019) and the SCEDC catalog feed through Kafka, detects shaking at each station, groups detections into earthquake candidates, confirms them against the catalog, forecasts M ≥ 3 activity for 140 cells, and estimates magnitude from the first 3 seconds of the P wave. The same Spark jobs run live (Avro output) and bounded (Parquet output).

| Question | Answer | run_id |
|---|---|---|
| Is the input complete? | 44,783,999 of 44,786,249 produced chunks are counted in station health. The other 2,250 fall in each station's last minute, which never closes | `exp1_14d_live` |
| Does a bounded replay reproduce the live run? | Yes, 0 differences in triggers, health, candidates, matches, profiles and predictions | `exp1_14d_live`, `exp1_14d_bounded` |
| UC1 against official P picks | precision 0.244, recall 0.474 | `exp1_14d_live` |
| UC2 catalog recall, M ≥ 2.5 within 100 km | 0.818, at the cost of 1,882 false candidates per day | `exp1_14d_live` |
| UC3 Brier skill over the base rate, all of 2019 | v1 +0.304, v2 +0.340 | `uc3_full_2018_2019` |
| UC4 mean absolute error, M ≥ 2.5 / all matched | v1 0.29 / 0.92 | `exp1_14d_live` |
| UC4 alert after the M7.1 origin | 17.3 s; Ridgecrest and Trona are in the blind zone | `exp5b_m71_s1` |

Three limits matter when reading these results:

1. The 14-day "live" run read a topic that was already full. UC1 worked through it in micro-batches; UC2, UC3 and UC4 started after UC1 had finished and processed their input in one batch. Evidence for incremental processing at real-time pace comes from two one-hour runs at `--speed 1` (Section 6.1).
2. The reference STA/LTA detector fires on anything louder than the recent background, so about three triggers in four have no official P pick within ±2 s.
3. The 3-second magnitude model was trained on M ≥ 2.5 and overestimates the many smaller earthquakes. It underestimates the largest ones.

## 2. System design

### 2.1 Deployment

![Figure 1](sekiller/fig1_deployment.png)

*Figure 1. Deployment. Six containers on one host; the producers run on the host.*

| Component | Version | Role |
|---|---|---|
| Kafka (KRaft) | 4.1.0 | `seis.waveform.chunks` (12 partitions), `seis.triggers` (12), `seis.catalog.feed` (1); unlimited retention, so topics can be replayed |
| Spark Structured Streaming | 4.0.1 | all stateful jobs, model training (MLlib) |
| HDFS | 3.4.1 | `/seismic/live` (Avro), `/seismic/bounded` (Parquet), checkpoints, model registry |
| Hive | 4.0.1 | external tables over the files the jobs write |

### 2.2 Jobs and state

| Job | Input | State key | Output |
|---|---|---|---|
| `uc1_job.py` | waveform chunks, heartbeats | Kafka partition, holding one engine per station | triggers, station health, late chunks; `TRIGGER_ON` and 3 s features to `seis.triggers` |
| `uc2_job.py` | triggers, 3 s features, catalog | one global key | candidates; UC4 magnitude predictions |
| `uc3_job.py` | catalog, slot ticks | one global key | region profiles, forecasts |

All three use `transformWithStateInPandas` with the RocksDB state store. UC1 state is small: filter and STA/LTA values, the reorder buffer, and any open 3 s window. UC2 runs under a single key because any two nearby stations may belong to the same earthquake. This keeps association simple, but UC2 does not scale out.

### 2.3 Event time without Spark's watermark

Our first version of UC1 used `withWatermark`. Spark keeps one global watermark for the whole query. During a `--speed max` replay some partitions run hours ahead of others, and Spark silently dropped rows from the partitions that lagged. We lost about 37% of the chunks (28,111,272 of 44,786,249 were processed) while our own late-chunk counter stayed at 0, because the rows never reached our code.

The current version sets `timeMode="None"` and groups by Kafka partition. Each partition carries its own one-second heartbeats in offset order, and these drive the reorder buffer of the stations in that partition. A slow partition now only delays itself. Quiet stations still advance, because heartbeats arrive even when chunks do not.

### 2.4 Writing to HDFS

Every micro-batch writes to a staging folder and is then renamed to `part-{run_id}-b{batch_id}-NN`. If Spark replays a batch after a failure, the same file name is overwritten, so rows are not duplicated in Hive. Kafka output is at-least-once; UC2 ignores repeated `trigger_id` values.

Streaming with a 2 s trigger creates many tiny files. After a bounded run, or a live run started with `--compact-on-stop`, `compact_run_partition_files` merges the files of that run into one file per table partition. Compaction is **not** crash-safe: a failure between deleting the old files and renaming the new one can lose data. We therefore compact only finished runs.

### 2.5 Shared ML platform

Both models are small JSON files (`model_name`, `model_version`, `type`, `feature_version`, `features`, `coefficients`) scored by one function, `ml_platform.score_model`, which returns a value for `linear` and a probability for `logistic`. The registry, training sets, predictions, labels and evaluation tables all carry `model_name`. `delayed_label_eval.py` joins predictions with labels as of a chosen time and can be run again later: a forecast stays `PENDING_LABEL` until 14 days after its slot, and is never counted as 0 before that.

UC4 training replays each historical event through the same UC1 and UC2 classes as the live jobs. One difference remains: in training, only triggers within ±1 s of an official P pick are passed to association, while the live job associates every trigger. Live candidates can therefore start from a noise trigger, which training never sees.

## 3. Track and technology spike

### 3.1 Why Track A

- The course helpers (filter, STA/LTA, Pd and τc) are in Python. With `transformWithStateInPandas` we use them unchanged in tests, training, live and bounded runs.
- A bounded run is the same query with `Trigger.AvailableNow`. No second pipeline is needed.
- MLlib and the Avro, Parquet and Kafka connectors come with the engine.

The price is micro-batch latency (Section 6.5) and a single global watermark (Section 2.3).

### 3.2 Technology spike

`src/spike.py` tests four things on 10 minutes of Dev-tier data (5 stations, 2019-07-06 03:15–03:25 UTC):

| Check | How the spike tests it |
|---|---|
| Keyed state | counts chunks per station in a RocksDB value state |
| Timer on a quiet partition | ignores all CLC chunks after 03:17 and expects the 03:18 event-time timer to fire, driven by heartbeats from the other messages |
| Live equals bounded | runs the same query with a 2 s trigger (Avro) and with `AvailableNow` (Parquet), then compares the rows |
| Hive reads the output | writes the live rows into the contract table `triggers_avro` |

Result (`report_figures/spike_output.txt`):

```text
LIVE rows: 11 | BOUNDED rows: 11 | EXACT MATCH: True
SPIKE_QUIET_TIMER count: 1
  ('CI.CLC..HHZ_1562383080000', 'CI.CLC..HHZ', 'SPIKE_QUIET_TIMER', 1562383080000, 120.0)
```

The last line is the 03:18:00 timer of station CLC, which had been silent since 03:17:00.

The spike used Spark's event-time timers with a 5 s watermark. That was enough for 10 minutes of evenly paced data. It did not reveal the data loss of Section 2.3, which appears only when partitions drift far apart. A spike on a full-speed, multi-day replay would have caught it earlier.

## 4. How to run

Requirements: Docker and Python 3.11+. Producers run on the host; Spark jobs run inside the `spark` container.

**1. Cluster, topics, tables**

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.spark.yml up -d --build
docker exec docker-namenode-1 hdfs dfs -mkdir -p /seismic/live /seismic/bounded /seismic/checkpoints
docker exec docker-namenode-1 hdfs dfs -chmod -R 777 /seismic
pip install "obspy>=1.4" fastavro pyarrow confluent-kafka pytest
python run_exp5b_producer.py create_topics localhost:9092 \
    seis.waveform.chunks:12 seis.triggers:12 seis.catalog.feed:1
docker exec docker-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -f /contract/contract.hql
docker exec docker-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -f /contract/ml_platform.hql
```

**2. Tests**

```bash
PYTHONPATH=src:seismohelpers/python python -m pytest -q src seismohelpers/python/tests
```

**3. Training** (writes `config/models/*.json`, training sets and registry)

```bash
SUBMIT="docker exec docker-spark-1 /opt/spark/bin/spark-submit --master local[4] \
  --conf spark.jars.ivy=/opt/spark/ivy-cache --packages \
org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1"
$SUBMIT /app/src/train_uc3.py
$SUBMIT /app/src/train_uc4.py
```

**4. Producers** (14 days, full tier)

```bash
python producers/catalog_producer.py  --start 2019-06-04T00:00:00Z --end 2020-01-15T00:00:00Z --speed max
python producers/waveform_producer.py --stations all \
    --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z --speed max
```

**5. Live and bounded jobs.** Replace `live` with `bounded`, and use a new `--run-id`, for the bounded run.

```bash
$SUBMIT /app/src/uc1_job.py --mode live --run-id exp1_14d_live --triggers-topic seis.triggers \
    --rules-config /app/config/rules_v1.json --lateness-ms 1000 --stop-after-idle-sec 60
$SUBMIT /app/src/uc2_job.py --mode live --run-id exp1_14d_live \
    --rules-config /app/config/rules_v1.json --stop-after-idle-sec 60
$SUBMIT /app/src/uc3_job.py --mode live --run-id exp1_14d_live --stop-after-idle-sec 60 \
    --emit-from 2019-06-04T00:00:00Z --warmup-until 2019-07-04T00:00:00Z
```

**6. v2 beside v1.** A new `run_id` gives a new checkpoint, which makes it an independent consumer starting at the earliest offset.

```bash
$SUBMIT /app/src/uc1_job.py --mode live --run-id exp3_m71_v2 --triggers-topic seis.triggers \
    --rules-config /app/config/rules_v2.json --rule-version v2
$SUBMIT /app/src/uc2_job.py --mode live --run-id exp3_m71_v2 \
    --rules-config /app/config/rules_v2.json --rule-version v2 --evolved-schema
```

**7. Hive, labels, scoring**

```bash
docker exec docker-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 \
    -e "MSCK REPAIR TABLE triggers_avro SYNC PARTITIONS;"      # repeat for each table
$SUBMIT /app/src/delayed_label_eval.py --run-id exp1_14d_live --as-of 2020-01-15T00:00:00Z
docker exec docker-namenode-1 hdfs dfs -get /seismic /tmp/export   # then docker cp to the host
python scorer/scorer.py --export export --assets data --run-id exp5b_m71_s1 --uc 1,2,4 \
    --start 2019-07-06T02:45:00Z --end 2019-07-06T03:45:00Z
```

**Live demo.** Both producers use `--speed 1` with the same `--wall-zero`, `--stations dev`, and a fresh `run_id`. We do not use `--speed max` for the demo, for the reason given in Section 8.1.

## 5. Acceptance checks

Metrics come from the course scorer (v1.0.0). For the 14-day run the unmodified scorer did not finish in 25 minutes, so `run_fast_scorer.py` applies the same rules but looks up picks and catalog events by time instead of comparing every pair. On `exp5b_m64_s1` and `exp5b_m71_s1` both versions give identical JSON.

### 5.1 UC1: station triggers

**Ordering fixtures.** All five arrival orders (in order, reversed, duplicated, jittered by 5 s, 6 s gap) give the expected triggers with L = 1 s and L = 5 s. The full test suite passes (26 of 26).

**Against official P picks** (`exp1_14d_live`, 4–17 July 2019):

| Metric | Value |
|---|---|
| `TRIGGER_ON` / `TRIGGER_OFF` | 420,616 / 420,560 |
| Official P picks | 216,563 |
| Matched one-to-one within ±2 s | 102,575 |
| Precision / recall | 0.244 / 0.474 |
| Trigger time − pick time, median / p95 | 120 ms / 1,470 ms |

Low precision is expected from this reference method. STA/LTA only compares recent energy with the background: S waves, long coda, overlapping aftershocks and local noise all raise the ratio. A trigger on a real but unpicked arrival also counts as false. UC2 exists to remove most of these.

**Station health** (`exp1_14d_live`):

| Metric | Value |
|---|---|
| Rows (station-minutes) | 798,162 |
| Chunks / duplicates / too late | 44,783,985 / 14 / 0 |
| Gap seconds | 587,738.81 |
| Gap seconds in the course `manifest.csv` | 587,738.8 |

The gap total matches the manifest, which is our main evidence that no data is lost silently. Station CLC alone accounts for 413,939 s. `mean_delay_ms` is 0 in this run because no replay offset was passed to it; at `--speed 1` its median is 5.6 s (`exp5b_m64_s1`, `exp5b_m71_s1`). A minute with no chunk at all has no health row; the whole outage is reported in the first row after data returns.

### 5.2 UC2: candidates and catalog matching

| Metric (`exp1_14d_live`) | Value |
|---|---|
| Candidates | 52,143 |
| Final `DISCARDED` | 10,773 (20.7%) |
| Final `MATCHED` / `REVISED` | 339 / 14,678 |
| Final `UNMATCHED` | 26,353 |
| Matched rate (matched ÷ not discarded) | 0.363 |
| False candidates per day | 1,882 |
| Catalog recall, M ≥ 2.5 within 100 km | 0.818 |
| Our matches that agree with the scorer's | 99.5% |
| Time to match, median / p95 | 56,109 s / 473,391 s |

*Reading time-to-match.* The scorer uses the catalog version in the candidate's final state, which is usually a later revision. The first version of a matched event is published much earlier: a median of 358 s after the first trigger. `REVISED` dominates for the same reason: most matched events are revised at least once.

**One `REVISED` example.** `cand_aedcf5fd83b127ce`, first trigger 2019-07-06 00:06:45.298 UTC, 8 stations: `MATCHED` to event 37490101 → `REVISED` to event 38456287 version 1 (published 00:13:01), a better pair → `REVISED` again when version 2 was published at 19:59:11.

**One late `UNMATCHED → MATCHED` example.** `cand_1f8d8ae87a497eab`, 25 stations, first trigger 2019-07-04 18:54:20.938 UTC. Event 38443703 (M 4.07, origin 18:54:13.990) reached the catalog only on 6 July at 12:34:14, more than 41 hours later. The candidate went `PENDING_VALIDATION → UNMATCHED → MATCHED`. In total 282 candidates followed this path because the first catalog entry was over 24 hours late.

**One busy hour, one-to-one and identical after replay.** Between 03:00 and 04:00 UTC on 6 July (the M7.1 hour) there are 196 candidates. 116 are matched, to 116 different events. States, stations, events and versions are identical in `exp1_14d_bounded`.

### 5.3 UC3: regional forecasts

**Independent check of `n_30d`** at the first live slot, 2019-07-04 00:00 UTC (`exp1_14d_live`). The second column is counted directly from `catalog_feed.csv`:

| Cell | Pipeline | Independent count |
|---|---|---|
| 34.0_-118.0 | 95 | 95 |
| 33.5_-117.0 | 13 | 13 |
| 36.0_-118.0 | 20 | 20 |

The same check as a Hive query, with the independent count taken from the raw catalog table:

![Screenshot S6](ekran/ss_S6_uc3_n30d.png)

*Screenshot S6. `n_30d` from the pipeline and from an independent query (`exp1_14d_live`).*

**Revision fixtures.** The M2.9 → M3.1 revision, the event that moves between cells, and the duplicate publication all leave the counts right (`test_uc3_fixtures.py`).

**Models.** Both are logistic regressions trained with Spark MLlib on 867,300 cell-slots from 2001–2017. Training slots end on 17 December 2017 so that every label was final before 2018.

| Version | Features | Intercept |
|---|---|---|
| v1 (reference) | `n_1d` 0.0480, `n_7d` 0.0055, `n_30d` 0.0032, `n_m3_30d` 0.0338, `max_mag_7d` 0.4973, `hours_since_m3` −0.00015, `rate_ratio_7d` −0.0165, `fault_km` 0.0004 | −3.880 |
| v2 | log(1+x) of the seven count, time, ratio and fault features: 0.1922, 0.1350, 0.3443, 0.0973, −0.1518, 0.0145, 0.0565; `max_mag_7d` 0.2005; `base_rate` 2.6214 | −4.018 |

For `rate_ratio_7d`, 17 cells have a long-term weekly average of 0, so we use 0.05 as the smallest divisor. This floor applies to 62 of the 140 cells.

**Brier scores** (mature labels only):

| Period | n per model | Base rate | v1 Brier / skill | v2 Brier / skill | run_id |
|---|---|---|---|---|---|
| 2018 | 204,400 | 0.01579 | 0.01114 / +0.294 | 0.01116 / +0.293 | `uc3_full_2018_2019` |
| 2019 | 204,400 | 0.02304 | 0.01604 / +0.304 | 0.01521 / +0.340 | `uc3_full_2018_2019` |
| 4 July–31 Dec 2019 | 101,360 | 0.02904 | 0.01845 / +0.365 | 0.01691 / +0.418 | `exp1_14d_live` |

The two versions are equal in a quiet year. v2 is better in 2019, because raw counts in the thousands push v1 to probabilities of almost exactly 1, while the logarithm keeps v2 below that.

![Figure 2](sekiller/fig2_calibration.png)

*Figure 2. Calibration in 10 bins, 4 July–31 December 2019 (`exp1_14d_live`). About 97% (v1) and 96% (v2) of the forecasts are in the first bin.*

| Bin | v1 n | v1 forecast | v1 observed | v2 n | v2 forecast | v2 observed |
|---|---|---|---|---|---|---|
| 0.0–0.1 | 98,494 | 0.012 | 0.012 | 97,663 | 0.011 | 0.011 |
| 0.1–0.2 | 1,565 | 0.134 | 0.344 | 1,456 | 0.136 | 0.118 |
| 0.2–0.3 | 417 | 0.246 | 0.662 | 724 | 0.251 | 0.492 |
| 0.3–0.4 | 210 | 0.337 | 0.662 | 527 | 0.347 | 0.620 |
| 0.4–0.5 | 41 | 0.446 | 0.659 | 304 | 0.446 | 0.579 |
| 0.5–0.6 | 40 | 0.552 | 0.400 | 125 | 0.543 | 0.656 |
| 0.6–0.7 | 50 | 0.656 | 0.640 | 130 | 0.649 | 0.800 |
| 0.7–0.8 | 46 | 0.742 | 0.587 | 140 | 0.750 | 0.821 |
| 0.8–0.9 | 36 | 0.853 | 0.944 | 160 | 0.853 | 0.931 |
| 0.9–1.0 | 461 | 0.992 | 0.896 | 131 | 0.938 | 1.000 |

Above 0.2, v2 is consistently too cautious. v1 is too cautious at 0.1–0.5 and overconfident at the top.

![Figure 3](sekiller/fig3_ridgecrest.png)

*Figure 3. Forecasts for the Ridgecrest cell 35.5_-118.0, 4–17 July 2019 (`exp1_14d_live`). Each forecast holds until the next 6-hour slot.*

**What the model saw.** Before the M6.4 (4 July 17:33 UTC), the 12:00 slot showed a quiet cell: 0, 1 and 3 events of M ≥ 1.5 in the last 1, 7 and 30 days, none of M ≥ 3. The forecasts were 0.015 (v1) and 0.018 (v2), below the cell's base rate of 0.050. The model did not anticipate the M6.4. By the 18:00 slot, 27 minutes after it, 53 events were already published, 27 of them M ≥ 3, and the forecasts rose to 0.886 and 0.606. Before the M7.1 (6 July 03:19 UTC), the 00:00 slot held 654 events in one day, 110 of M ≥ 3 and a largest magnitude of 6.4, giving 1.000 and 0.944. That high value says that aftershocks of M ≥ 3 were nearly certain. It does not say that a larger earthquake was coming.

### 5.4 UC4: early magnitude and alert latency

**Models.** Linear regressions with alert threshold 4.0.

| Version | Coefficients | Intercept | 2018 MAE |
|---|---|---|---|
| v1 (reference) | mean log10 Pd 0.5796, mean τc 0.1740, mean log distance 0.8201 | 5.008 | 0.241 |
| v2 | 0.3785, 0.1630, 0.7326, max log10 Pd 0.1495, delay from 1st to 3rd station −0.0094 | 4.804 | 0.251 |

The 2018 error comes from models fitted on 447 events of 2010–2017 and tested on 32 events of 2018. Always answering the training median (M 2.84) would give 0.342. Only one 2018 event is M ≥ 4, so 2018 says little about large earthquakes. The deployed coefficients above were refitted on 2010–2018. v2 did not improve on the reference.

**Excluded training events.** 13 of 492 events were excluded, 11 in M 2.5–3.0 and 2 in M 3.0–3.5.

| Reason | Events | Stations with usable data in those events |
|---|---|---|
| Fewer than 3 readable traces | 3 | JRC2, CLC; JRC2; none (all 10 files unreadable) |
| Fewer than 3 triggers | 1 | JRC2, MPM, CLC, CGO |
| Fewer than 3 triggers within ±1 s of a pick | 9 | CLC in 8 of the 9, WBS and TEH in 5, JRC2, SLA, CCC and MPM in 4; 3 to 14 stations per event |

**Error in the live window** (`exp1_14d_live`, 15,006 scored candidates with a catalog match):

| Catalog magnitude | n | v1 mean error | v1 MAE | v2 MAE |
|---|---|---|---|---|
| below 1.5 | 6,599 | +1.33 | 1.33 | 1.34 |
| 1.5–2.5 | 6,559 | +0.68 | 0.69 | 0.70 |
| 2.5–3.0 | 1,035 | +0.22 | 0.28 | 0.27 |
| 3.0–4.0 | 731 | −0.06 | 0.28 | 0.26 |
| 4.0–5.0 | 77 | −0.43 | 0.52 | 0.56 |
| 5.0 and above | 5 | −1.57 | 1.57 | 1.57 |
| **All** | **15,006** | | **0.920** | **0.929** |
| **M ≥ 2.5** | **1,848** | | **0.292** | **0.282** |

The overall error of 0.92 is worse than always answering the median magnitude of 1.59, which gives 0.52. The reason is the training range: the model has only seen M ≥ 2.5, but 88% of the live matches are smaller, and it calls most of them about 2.5. Inside its range it beats a constant (0.29 against 0.37).

**Alerts against M ≥ 4** (107 catalog events, `exp1_14d_live`):

| | Hits | Misses | False alarms |
|---|---|---|---|
| v1 | 30 | 77 | 190 |
| v2 | 26 | 81 | 133 |

Of the misses, 24 events have no matched candidate at all, so no model could have scored them. Of the 190 v1 false alarms, 58 are on `DISCARDED` candidates, 83 on unmatched candidates and 49 on events below M 4.

**Large earthquakes are underestimated**, as expected from a 3 s window that sees only the start of the rupture:

| Event | Candidate | v1 | v2 | Alert after origin | run_id |
|---|---|---|---|---|---|
| M6.4 (38443183) | `cand_46e9449e3dae9c29` | 4.36 | 4.43 | 20.6 s | `exp5b_m64_s1` |
| M7.1 (38457511) | `cand_cd125668fff6b9f3` | 4.83 | 4.64 | 17.3 s | `exp5b_m71_s1` |

**Latency at `--speed 1`, L = 1 s** (median / p95):

| Measure | `exp5b_m64_s1` (113) | `exp5b_m71_s1` (180) |
|---|---|---|
| Scoring: emitted − ready | 2.60 / 3.29 s | 2.41 / 3.43 s |
| End to end: emitted − third chunk arrival | 5.60 / 7.23 s | 3.44 / 7.51 s |
| Alert − end of the 3 s window at the station | 11.68 / 13.52 s | 11.60 / 13.94 s |

The last row is the honest number for a user. Our arrival time is taken when Spark starts processing the chunk, not when Kafka receives it, so the end-to-end figure leaves out about 7 s of chunking, queueing and micro-batch waiting. These two runs were made on 21 December with the earlier UC1. Its triggers in these windows are identical to those of the current version, but the latencies were not measured again.

**Latency budget**, from the third station's trigger to the alert:

| Stage | L = 1 s | L = 5 s |
|---|---|---|
| 3 s P window | 3.0 s | 3.0 s |
| Rest of the 2 s chunk | 0–2 s | 0–2 s |
| Allowed lateness L | 1.0 s | 5.0 s |
| Processing: micro-batches of UC1 and UC2, Kafka hop | about 9.6 s | about 9.6 s |
| **Median total** | **14.6 s (measured)** | **about 18.6 s (calculated)** |

We did not run L = 5 s in real time. The reorder buffer releases a chunk L seconds after its end, so we add 4 s to the measured values. Processing is the measured total minus the other rows, taking 1 s for the chunk. It is the largest part, and most of it is waiting for the next micro-batch.

**Lead time** (S wave at 3.5 km/s from the catalog hypocentre; same alert time for v1 and v2):

| City | M6.4 distance | M6.4 lead time | M7.1 distance | M7.1 lead time |
|---|---|---|---|---|
| Ridgecrest | 20.5 km | **−14.7 s** | 19.4 km | **−11.8 s** |
| Trona | 17.1 km | **−15.7 s** | 21.9 km | **−11.1 s** |
| Barstow | 100.8 km | +8.2 s | 110.9 km | +14.4 s |
| Lancaster | 128.1 km | +16.0 s | 130.8 km | +20.0 s |
| Bakersfield | 142.3 km | +20.1 s | 136.0 km | +21.5 s |
| San Bernardino | 178.9 km | +30.6 s | 187.1 km | +36.1 s |
| Los Angeles | 196.1 km | +35.4 s | 200.0 km | +39.8 s |
| Las Vegas | 219.3 km | +42.1 s | 225.9 km | +47.2 s |

Ridgecrest and Trona are in the blind zone in both earthquakes. The blind zone reaches about 72 km for the M6.4 and 61 km for the M7.1. With L = 5 s every lead time would drop by about 4 s. No listed city would change sides.

## 6. Experiments

### 6.1 Experiment 1: live and bounded reconciliation

Same topics, rules, models and empty initial state. We compare by key and ignore wall-clock fields (`*_wall_ms`, `mean_delay_ms`) and file order.

| Table | Key | `exp1_14d_live` | `exp1_14d_bounded` | Only in one run | Different values |
|---|---|---|---|---|---|
| Triggers, ON and OFF | `trigger_id`, `kind` | 841,176 | 841,176 | 0 | 0 |
| Station health | station, minute | 798,162 | 798,162 | 0 | 0 |
| Final candidate states | `candidate_id` | 52,143 | 52,143 | 0 | 0 |
| Matches | candidate, event | 15,017 | 15,017 | 0 | 0 |
| UC3 slot features | cell, slot | 126,000 | 126,000 | 0 | 0 |
| UC3 forecasts | version, cell, slot | 252,000 | 252,000 | 0 | 0 |
| UC4 estimates | version, candidate | 104,234 | 104,234 | 0 | 0 |

There are no differences to classify.

**How strong is this evidence?** It shows that a replay is deterministic. It does not test different timing much. Both runs read a topic that was already full, so Spark cut it into almost the same micro-batches (2,016 of about 2,030 UC1 output groups are identical). UC2, UC3 and UC4 processed their input in a single batch in both runs.

The two real-time runs test the timing. There the producers ran at `--speed 1` and UC1 and UC2 worked side by side on small batches.

| Comparison | Result |
|---|---|
| UC1 triggers, `exp5b_m64_s1` against the same hour of `exp1_14d_live` | 2,048 of 2,048 identical |
| UC1 triggers, `exp5b_m71_s1` against the same hour of `exp1_14d_live` | 2,775 of 2,775 identical |
| UC2 candidate ids, `exp5b_m71_s1` (459 batches) against `exp4_m71_clean` (2 batches) | 180 of 180 identical |
| UC4 estimates, same two runs | 360 of 360 identical |

The trigger rows (ON and OFF) leave out the first 5 minutes and the last minute of each hour. A run that starts at 02:45 has no earlier signal, so its long-term average needs a few minutes to agree with that of the 14-day run. Final catalog states in the last comparison differ, because the full-speed run also had later catalog revisions available.

### 6.2 Experiment 2: late data

One day (6 July 2019, 40 stations, 3,197,778 chunks).

| run_id | Jitter | L | `TRIGGER_ON` | Candidates | Matched | Too-late chunks |
|---|---|---|---|---|---|---|
| `exp2_d1_j0_L1s` | 0 | 1 s | 42,431 | 4,773 | 2,175 | 0 |
| `exp2_d1_j0_L5s_r2` | 0 | 5 s | 42,431 | 4,773 | 2,175 | 0 |
| `exp2_d1_j5_L1s_v2` | 5 s | 1 s | 2,637 | 25 | not counted | 1,006,600 (31.5%) |
| `exp2_d1_j5_L5s` | 5 s | 5 s | 42,431 | 4,773 | 2,175 | 0 |

With L = 5 s the reorder buffer absorbs all of the jitter, and the result equals the run without jitter. With L = 1 s it cannot. A dropped chunk leaves a gap of 2 s, which is longer than the 1 s reset limit, so the station's filter restarts and stays silent for a 30 s warm-up. With 31.5% of the chunks late, most stations restart again before the warm-up ends, so almost all triggers and candidates disappear. The price of L = 5 s is 4 s more alert latency (Section 5.4).

Too-late chunks go to the side output `late_chunks_avro` and are counted in station health. For `exp2_d1_j5_L1s_v2` the side output has 1,006,600 rows. Together with the 2,191,178 processed chunks this gives all 3,197,778 chunks of the day, so none was lost silently.

### 6.3 Experiment 3: reprocessing with v2

The M7.1 hour (2019-07-06 02:45–03:45 UTC) was processed again from the earliest offset under a new `run_id` and checkpoint, next to v1. The scorer ran on both.

**What changed.** The assignment asks for one changed rule. Our `rules_v2.json` changes four values together, so the effect of each one cannot be separated:

| Rule | v1 | v2 |
|---|---|---|
| Trigger on / off | 4.0 / 1.5 | 5.0 / 1.8 |
| Association distance | 150 km | 120 km |
| Matching distance | 150 km | 120 km |

| Metric | v1 (`exp4_m71_clean`) | v2 (`exp3_m71_v2`) |
|---|---|---|
| `TRIGGER_ON` | 1,571 | 1,263 |
| UC1 precision / recall | 0.228 / 0.330 | 0.260 / 0.304 |
| Candidates | 180 | 149 |
| Matched candidates | 103 | 78 |
| Catalog recall, M ≥ 2.5 within 100 km | 0.649 | 0.491 |
| False candidates per day | 1,200 | 1,152 |
| Alerts, magnitude model v1 / v2 | 61 / 51 | 48 / 40 |
| Hits / false alarms, magnitude model v1 | 17 / 44 | 13 / 35 |

The stricter rules give slightly better precision but lose a quarter of the matches, so we keep v1 as the default. For the models, v2 of the forecast is the better one (Section 5.3), and v2 of the magnitude model is not.

**Schema evolution.** `predictions_avro_v2.avsc` adds one field, `scoring_rule_version`, with default `"v1"`. The Hive table points to the new schema through `avro.schema.url`. When Hive reads an old file, Avro finds no such field in the writer's schema and fills in the default. Old and new files are read by the same query, and no file is rewritten.

**Switch and roll-back.** v1 and v2 write to different `rule_version` and `model_version` partitions. To switch, start the v2 job, let it catch up from the earliest offset, compare in Hive, then change the version that consumers filter on. To roll back, change the filter back. The v1 rows are still there.

![Screenshot S7](ekran/ss_S7_deney3_schema.png)

*Screenshot S7. Magnitude estimates of both runs in one Hive query, grouped by model version and `scoring_rule_version` (`exp4_m71_clean`, `exp3_m71_v2`).*

The forecast job was also run with the evolved schema (`exp3_m71_v2_uc3`): 49,280 forecasts, all with different keys (Screenshot S11).

### 6.4 Experiment 4: fault tolerance

The M7.1 hour (2019-07-06 02:45–03:45 UTC) was processed twice: once without interruption, and once with `kill -9` on each driver in the middle of its work. Each killed job was started again with the same `run_id` and checkpoint. Both runs read topics that were already full (`--speed max`), and the jobs were killed one after another, not at the same moment.

| Job | Batches committed before the kill | Kill (29 Dec, UTC) | First new output | Recovery time |
|---|---|---|---|---|
| UC1 | 3 of 8 | 17:45:42 | 17:46:04 | 22 s |
| UC2 and UC4 | 2 of 5 | 17:47:06 | 17:47:22 | 16 s |
| UC3 | 2 of 5 | 17:48:08 | 17:48:25 | 17 s |

The restart command was given about 2 s after each kill, so these times show how fast the job recovers, not how fast a failure is noticed.

| Compared by key | Uninterrupted `exp4_m71_clean_v2` | Lost after restart `exp4_m71_ft_v2` | Extra | Duplicated |
|---|---|---|---|---|
| Triggers, ON and OFF | 3,139 | 0 | 0 | 0 |
| Station health | 2,360 | 0 | 0 | 0 |
| Candidate state changes | 703 | 0 | 0 | 0 |
| Magnitude estimates | 362 | 0 | 0 | 0 |
| Forecasts (`exp4_m71_clean_uc3_v2`, `exp4_m71_ft_uc3_v2`) | 49,280 | 0 | 0 | 0 |

![Screenshot S8](ekran/ss_S8_exp4_verify.png)

*Screenshot S8. The trigger comparison in Hive. The other four tables use the same query form.*

The 362 estimates correspond to 181 candidates, one more than in `exp5b_m71_s1` for the same hour, although the number of triggers is the same. UC2 sorts triggers only inside a micro-batch, so different batch boundaries can change the grouping (Section 8.1). This is probably the cause here; we did not trace the extra candidate.

**Guarantee.** Processing is at-least-once, and the result in HDFS is effectively once. Spark restores offsets and state from the last committed checkpoint and repeats the unfinished batch, and that batch overwrites its own files because their names depend only on `run_id` and batch number. In Kafka the guarantee is at-least-once; UC2 removes repeated triggers by `trigger_id`. File compaction is outside this guarantee (Section 2.4).

### 6.5 Experiment 5: performance

**5a. Throughput**, UC1 bounded over 14 days, 12 partitions, 59,301,449 messages (44,786,249 chunks and 14,515,200 heartbeats):

| run_id | Cores | Time | Messages/s | Speed-up |
|---|---|---|---|---|
| `exp5_14d_p1_v2` | 1 | 8,764 s | 6,766 | 1.00 |
| `exp5_14d_p2_v2` | 2 | 5,315 s | 11,158 | 1.65 |
| `exp1_14d_bounded` | 4 | 3,546 s | 16,723 | 2.47 |

All three runs use 2 GB of driver memory, 12 shuffle partitions and at most 350,000 offsets per trigger, and all three report the same 841,176 triggers, 798,162 station-health rows and 44,783,985 chunks, with none too late. [[PENDING 7: were all three made on the same computer?]]

Doubling the cores from 1 to 2 gives 82% of the ideal speed-up, and 4 cores give 62%. Part of every batch does not run in parallel: planning, committing the checkpoint and renaming files happen once per batch, and Kafka, HDFS and Spark share the same machine.

An earlier set of measurements was discarded because that code dropped 37% of the chunks (Section 2.3).

**5b. Latency** in the two `--speed 1` windows is reported in Section 5.4.

**5c. Avro and Parquet.** The same rows, from the live and bounded 14-day runs:

| Table | Rows | Avro (deflate), `exp1_14d_live` | Parquet (snappy), `exp1_14d_bounded` |
|---|---|---|---|
| Triggers | 841,176 | 17.21 MB | 19.55 MB |
| Station health | 798,162 | 2.97 MB | 1.04 MB |
| Candidates | 386,910 | 6.24 MB | 4.72 MB |
| Predictions | 356,234 | 11.18 MB | 11.71 MB |

Parquet is not always smaller here. Station health has many repeated values and compresses well by column. Trigger rows hold a unique id and a random-looking ratio, so columns help little, and Avro uses the stronger codec. Sizes are before HDFS replication.

Query time, count and average `peak_ratio` by `kind`: with the Hive result cache off, three runs each:

| Format | Run 1 | Run 2 | Run 3 | Median |
|---|---|---|---|---|
| Avro | 8.75 s | 8.49 s | 8.42 s | 8.49 s |
| Parquet | 4.04 s | 3.75 s | 3.82 s | 3.82 s |

Parquet is 2.2 times faster because it reads only the columns the query needs, while Avro has to read every row in full. Both queries return the same values. Screenshots S9a and S9b are from a separate execution (8.23 s and 4.03 s).

![Screenshot S9a](ekran/ss_S9a_avro_time.png)

*Screenshot S9a. Avro, `exp1_14d_live`.*

![Screenshot S9b](ekran/ss_S9b_parquet_time.png)

*Screenshot S9b. Parquet, `exp1_14d_bounded`.*

### 6.6 Experiment 6: provenance

Every run writes a row to `experiment_runs` with its rules, models, offsets, speed, lateness and times. Every number in this report names its `run_id`.

| run_id | Kind | Rules | Speed | L (ms) | Used in |
|---|---|---|---|---|---|
| `exp1_14d_live` | live | v1 | max | 1000 | 5.1–5.4, 6.1, 6.5 |
| `exp1_14d_bounded` | bounded | v1 | bounded | 1000 | 6.1, 6.5 |
| `uc3_full_2018_2019` | bounded | v1 | bounded | – | 5.3 |
| `exp2_d1_j0_L1s` | bounded | v1 | max | 1000 | 6.2 |
| `exp2_d1_j0_L5s_r2`, `exp2_d1_j5_L5s` | bounded | v1 | max | 5000 | 6.2 |
| `exp3_m71_v2` | live | v2 | max | 1000 | 6.3 |
| `exp4_m71_clean` | live | v1 | max | 1000 | 6.1, 6.3 |
| `exp5b_m64_s1`, `exp5b_m71_s1` | live | v1 | 1 | 1000 | 5.4, 6.1, 6.4 |
| `exp2_d1_j5_L1s_v2` | bounded | v1 | bounded | 1000 | 6.2 |
| `exp3_m71_v2_uc3` | live | v2 | max | – | 6.3 |
| `exp4_m71_clean_v2`, `exp4_m71_ft_v2` | live | v1 | max | 1000 | 6.4 |
| `exp4_m71_clean_uc3_v2`, `exp4_m71_ft_uc3_v2` | live | v1 | max | – | 6.4 |
| `exp5_14d_p1_v2`, `exp5_14d_p2_v2` | bounded | v1 | max | 1000 | 6.5 |
| `demo_m71_live` | live | v1 | 1 | 1000 | 7 |

Two gaps remain. Older runs, including the two 14-day runs of Experiment 1, were recorded with `code_commit = local-dev`, because the container had no git checkout, so those rows do not identify the exact code. The runs repeated on the evening of 29 December carry a real commit: `86cfce0d` for the two new runs of Experiment 5a and `5d6d4019` for the others. The UC1 code is the same in both commits. The rows of Experiment 2 were added after the runs, so their start and end times are not real durations.

## 7. Hive and scorer output

The queries are in `rapor/hive/rapor_ekranlari.hql`. S1–S3 show the live demo run `demo_m71_live`: five Dev stations around the M7.1.

![Screenshot S1](ekran/ss_S1_demo_triggers.png)

*Screenshot S1. First 10 `TRIGGER_ON` rows in `triggers_avro` (`demo_m71_live`).*

![Screenshot S2](ekran/ss_S2_demo_candidates.png)

*Screenshot S2. Candidate states in `candidates_avro` (`demo_m71_live`). `cand_cd125668fff6b9f3` is matched to the M7.1 (38457511). The rows are sorted by first trigger and station count, not by the time of the state change.*

![Screenshot S3](ekran/ss_S3_demo_predictions.png)

*Screenshot S3. Magnitude estimates of both model versions in `predictions_avro` (`demo_m71_live`).*

![Screenshot S4](ekran/ss_S4_triggers_14d.png)

*Screenshot S4. Trigger counts of the 14-day run (`exp1_14d_live`).*

![Screenshot S5](ekran/ss_S5_exp1_reconcile.png)

*Screenshot S5. Live and bounded triggers compared by key (`exp1_14d_live`, `exp1_14d_bounded`).*

![Screenshot S10](ekran/ss_S10_experiment_runs.png)

*Screenshot S10. The provenance table `experiment_runs` on the evening of 29 December (28 runs).* [[PENDING 10: take S10 again after the last rows are added; `demo_m71_live` and the two runs below are missing]]

The two runs of Experiment 5a finished after this screenshot. Their rows in `experiment_runs`:

| run_id | Kind | Speed | L (ms) | Start (UTC) | End (UTC) | Commit |
|---|---|---|---|---|---|---|
| `exp5_14d_p2_v2` | bounded | max | 1000 | 2026-12-29 16:48:41 | 2026-12-29 18:17:15 | `86cfce0d` |
| `exp5_14d_p1_v2` | bounded | max | 1000 | 2026-12-29 18:17:37 | 2026-12-29 20:43:41 | `86cfce0d` |

![Screenshot S11](ekran/ss_UC3_49280.png)

*Screenshot S11. Forecast rows and distinct keys of the three one-hour UC3 runs.*

![Scorer 1](ekran/ss_scorer_exp5b_m71_1.png)

![Scorer 2](ekran/ss_scorer_exp5b_m71_2.png)

*Screenshot S12. The course scorer on the real-time M7.1 run (`exp5b_m71_s1`), in two parts.*

Scorer output for `exp1_14d_live`, shortened (full files are in `reports/`):

```json
{"run_id": "exp1_14d_live", "scorer_version": "1.0.0",
 "uc1": {"triggers": 420616, "picks": 216563, "matched": 102575, "precision": 0.2439, "recall": 0.4736,
         "trigger_minus_pick_ms": {"median": 120.0, "p95": 1470.0}},
 "station_health": {"rows": 798162, "duplicates": 14, "chunks_too_late": 0, "gap_seconds": 587738.81},
 "uc2": {"candidates": 52143, "discarded_share": 0.2066, "matched_rate": 0.3630,
         "false_candidates_per_day": 1882.36, "catalog_recall_m2_5_within_100km": 0.8177,
         "time_to_match_s": {"median": 56108.71, "p95": 473391.27}},
 "uc3": {"v1/2019": {"n": 101360, "brier": 0.01845, "brier_base_rate": 0.02904, "brier_skill": 0.3647},
         "v2/2019": {"n": 101360, "brier": 0.01691, "brier_base_rate": 0.02904, "brier_skill": 0.4177}},
 "uc4": {"v1": {"predictions": 52117, "mae_magnitude": 0.9202, "hits": 30, "misses": 77, "false_alarms": 190},
         "v2": {"predictions": 52117, "mae_magnitude": 0.9288, "hits": 26, "misses": 81, "false_alarms": 133}}}
```

UC4 latencies of this run are not meaningful (median 2,178 s), because UC2 started after UC1 had finished.

## 8. Discussion

### 8.1 Hardest data problems

**Silent loss under a global watermark.** Section 2.3 describes the bug. What made it hard was that every internal check passed: the late counter was 0, and the live and bounded runs agreed perfectly because both lost the same data. We found it only by comparing with something outside the pipeline, namely the producer's chunk count and the course manifest. Reconciliation proves that two runs agree. It does not prove that they are right.

**Triggers that reach UC2 out of order.** UC2 sorts events inside a micro-batch but does not hold them back across batches. At `--speed 1` the stations stay in step and this works. At `--speed max` the UC1 partitions drift apart. In an offline test we fed the UC2 engine the triggers of 4–5 July in the order UC1 wrote them during `exp1_14d_live`: it produced 3,871 candidates instead of 5,569, and only 1,985 had the same id. The 14-day run avoids the problem because UC2 started after UC1 had finished. The proper fix is a reorder buffer in UC2, like the one in UC1.

**A catalog that changes.** Most events are published within minutes (median 365 s after origin), but the final version comes a median of 15.6 hours after the origin, and 461 events in the window first appear more than a day late. Matching therefore has to be reversible: a revision can move an event to another candidate, and the old match has to be withdrawn.

### 8.2 Other limits

- `candidates_avro` has no sequence column. If a match is withdrawn, the table alone does not show which state came last; the order of rows in the file does. A state-change timestamp should be added.
- UC2 keeps its state in one object that grows during the run and is rewritten in every batch. This is fine for 14 days but not for years.
- UC3 features of the 14-day run start on 4 June 2019, so `hours_since_m3` cannot see earlier events and is capped at 8,760 h.
- The cluster is a single machine with one Kafka broker and one datanode. We tested process failure, not machine failure.

### 8.3 What another track would have done differently

**Kafka Streams (Track B)** processes record by record, which would remove most of the 9.6 s of processing time in our latency budget. It also takes the record with the lowest timestamp first across its input partitions, which would help with the out-of-order triggers. We would have had to use the Java helpers, build our own bounded mode, and add a separate path to HDFS.

**Flink (Track C)** also has low latency. Its watermarks are generated per partition and combined by the minimum, so a lagging partition holds time back instead of losing data; the problem of Section 2.3 would not have appeared in that form. A bounded Kafka source gives the replay mode. The cost is a more complex API and cluster, and the Python helpers would run through PyFlink.

Spark gave us one Python code base for training, live and bounded runs. We paid for it in latency and in the watermark problem.

## 9. Data sources

- Waveforms, picks, catalog and station metadata: Southern California Earthquake Data Center (SCEDC), doi:10.7909/C3WD3xH1, from the AWS Open Data bucket `s3://scedc-pds`.
- Seismic network: Southern California Seismic Network, network code CI, doi:10.7914/SN/CI.
- Faults: California Geological Survey, Fault Activity Map of California.
- The publication delays and revisions of the catalog feed are simulated by the course assets. The final values are the real catalog values.

## Appendix A. Reproducing the numbers

| Content | File |
|---|---|
| Tables of Sections 5 and 6 | `rapor/hesapla.py <export folder>` writes `veri.json` |
| Figures | `rapor/sekiller.py` |
| Scorer output | `scorer/scorer.py`, `run_fast_scorer.py`, `reports/*.json` |
| Out-of-order test (Section 8.1), timing comparison (Section 6.1) | `rapor/kontrol/` |
| Hive checks | `exp1_reconcile.hql`, `exp3_verify.hql`, `exp4_verify.hql`, `rapor/hive/rapor_ekranlari.hql` |

## Appendix B. Reconciliation query for triggers

```sql
SELECT COUNT(l.seed_id) AS live_rows, COUNT(b.seed_id) AS bounded_rows,
  SUM(CASE WHEN b.seed_id IS NULL THEN 1 ELSE 0 END) AS only_in_live,
  SUM(CASE WHEN l.seed_id IS NULL THEN 1 ELSE 0 END) AS only_in_bounded,
  SUM(CASE WHEN l.trigger_id = b.trigger_id AND ABS(l.peak_ratio - b.peak_ratio) > 1e-6 THEN 1 ELSE 0 END) AS value_diffs
FROM (SELECT * FROM triggers_avro WHERE rule_version='v1' AND run_id='exp1_14d_live') l
FULL OUTER JOIN (SELECT * FROM triggers_pq WHERE rule_version='v1' AND run_id='exp1_14d_bounded') b
  ON l.trigger_id = b.trigger_id AND l.kind = b.kind;
```

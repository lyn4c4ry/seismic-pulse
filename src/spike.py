"""Track A Technology Spike — Spark 4.0.1 Structured Streaming.

Proves on Dev-tier Kafka data:
  1. Keyed state via transformWithStateInPandas + RocksDB.
  2. Event-time timer firing on a quiet key/partition driven by heartbeats.
  3. Same stateful query running live (Avro) and bounded (AvailableNow -> Parquet)
     with identical logical output.
  4. Hive reading the Avro output through the contract table triggers_avro.
"""
import argparse
import time 
from typing import Iterator

import pandas as pd
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

OUTPUT_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType(), False),
    T.StructField("trigger_id", T.StringType(), False),
    T.StructField("seed_id", T.StringType(), False),
    T.StructField("kind", T.StringType(), False),
    T.StructField("trigger_event_ms", T.LongType(), False),
    T.StructField("peak_ratio", T.DoubleType(), False),
    T.StructField("emitted_wall_ms", T.LongType(), False),
])

STATE_SCHEMA = T.StructType([
    T.StructField("chunk_count", T.LongType(), False),
    T.StructField("last_event_ms", T.LongType(), False),
    T.StructField("next_timer_ms", T.LongType(), False),
])

# 2019-07-06T03:17:00Z — quiet-station test cutoff for CI.CLC..HHZ
QUIET_CUTOFF_MS = 1562383020000


class SpikeProcessor(StatefulProcessor):
    def __init__(self, run_id: str):
        self.run_id = run_id

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        self.st = handle.getValueState("spike_state", STATE_SCHEMA)

    def handleInputRows(self, key, rows: Iterator[pd.DataFrame], timerValues) -> Iterator[pd.DataFrame]:
        seed_id = key[0]
        if self.st.exists():
            chunk_count, last_event_ms, next_timer_ms = self.st.get()
        else:
            chunk_count, last_event_ms, next_timer_ms = 0, 0, 0

        for pdf in rows:
            for ms in pdf["start_event_ms"].tolist():
                ms = int(ms)
                # Simulate CI.CLC..HHZ going completely silent after 03:17:00Z
                # Its registered timer at 03:18:00Z must still fire via heartbeats!
                if seed_id == "CI.CLC..HHZ" and ms >= QUIET_CUTOFF_MS:
                    continue
                chunk_count += 1
                if ms > last_event_ms:
                    last_event_ms = ms
                bucket_end = (ms // 60_000 + 1) * 60_000
                if next_timer_ms == 0:
                    next_timer_ms = bucket_end
                    self.handle.registerTimer(int(next_timer_ms))
                    # For the quiet-station proof, also register a timer 1 min after cutoff
                    if seed_id == "CI.CLC..HHZ":
                        self.handle.registerTimer(int(QUIET_CUTOFF_MS + 60_000))

        self.st.update((int(chunk_count), int(last_event_ms), int(next_timer_ms)))
        if False:
            yield pd.DataFrame()

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo) -> Iterator[pd.DataFrame]:
        seed_id = key[0]
        expiry_ms = int(expiredTimerInfo.getExpiryTimeInMs())
        chunk_count, last_event_ms, next_timer_ms = self.st.get() if self.st.exists() else (0, 0, 0)
        kind = "SPIKE_QUIET_TIMER" if (seed_id == "CI.CLC..HHZ" and expiry_ms > QUIET_CUTOFF_MS) else "SPIKE_TIMER"
        yield pd.DataFrame([{
            "run_id": self.run_id,
            "trigger_id": f"{seed_id}_{expiry_ms}",
            "seed_id": seed_id,
            "kind": kind,
            "trigger_event_ms": expiry_ms,
            "peak_ratio": float(chunk_count),
            "emitted_wall_ms": int(time.time() * 1000),
        }])
        # Schedule next 1-min timer while station is still active
        if seed_id != "CI.CLC..HHZ" or expiry_ms < QUIET_CUTOFF_MS:
            nxt = expiry_ms + 60_000
            wm = int(timerValues.getCurrentWatermarkInMs())
            if nxt > wm and nxt <= last_event_ms + 60_000:
                self.handle.registerTimer(nxt)
                self.st.update((int(chunk_count), int(last_event_ms), int(nxt)))

    def close(self) -> None:
        pass


def build_pipeline(spark: SparkSession, run_id: str, rule_version: str):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:19092")
        .option("subscribe", "seis.waveform.chunks")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 2000)
        .load()
    )

    # Parse both chunks and heartbeats so ALL 12 partitions advance the global watermark
    payload_schema = T.StructType([
        T.StructField("type", T.StringType()),
        T.StructField("event_ms", T.LongType()),
        T.StructField("seed_id", T.StringType()),
        T.StructField("start_event_ms", T.LongType()),
    ])

    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), payload_schema).alias("j"))
        .select(
            F.col("j.seed_id").alias("seed_id"),
            F.coalesce(F.col("j.start_event_ms"), F.col("j.event_ms")).alias("start_event_ms"),
        )
        .filter(F.col("start_event_ms").isNotNull())
        .withColumn("event_time", F.to_timestamp(F.col("start_event_ms") / 1000.0))
        .withWatermark("event_time", "5 seconds")
        .filter(F.col("seed_id").isNotNull())
    )

    out = (
        parsed.groupBy("seed_id")
        .transformWithStateInPandas(
            statefulProcessor=SpikeProcessor(run_id=run_id),
            outputStructType=OUTPUT_SCHEMA,
            outputMode="Append",
            timeMode="EventTime",
        )
        .withColumn("rule_version", F.lit(rule_version))
        .withColumn("dt", F.date_format(F.to_timestamp(F.col("trigger_event_ms") / 1000.0), "yyyy-MM-dd"))
    )
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["live", "bounded"], required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--rule-version", default="spike")
    ap.add_argument("--live-timeout-sec", type=int, default=40)
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName(f"seismic-spike-{args.mode}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df = build_pipeline(spark, args.run_id, args.rule_version)
    ckpt = f"hdfs://namenode:8020/seismic/checkpoints/{args.run_id}"

    if args.mode == "live":
        q = (
            df.writeStream.format("avro")
            .outputMode("append")
            .partitionBy("rule_version", "dt")
            .option("path", "hdfs://namenode:8020/seismic/live/triggers_avro")
            .option("checkpointLocation", ckpt)
            .trigger(processingTime="2 seconds")
            .start()
        )
        q.awaitTermination(args.live_timeout_sec)
        q.stop()
    else:
        q = (
            df.writeStream.format("parquet")
            .outputMode("append")
            .partitionBy("rule_version", "dt")
            .option("path", "hdfs://namenode:8020/seismic/bounded/spike_triggers_pq")
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()

    # Quick summary printout for reconciliation check
    if args.mode == "bounded":
        live_df = (
            spark.read.format("avro")
            .load("hdfs://namenode:8020/seismic/live/triggers_avro/rule_version=spike")
            .filter(F.col("run_id") == "spike_live_1")
            .select("trigger_id", "seed_id", "kind", "trigger_event_ms", "peak_ratio")
            .orderBy("seed_id", "trigger_event_ms")
        )
        bnd_df = (
            spark.read.format("parquet")
            .load("hdfs://namenode:8020/seismic/bounded/spike_triggers_pq/rule_version=spike")
            .filter(F.col("run_id") == args.run_id)
            .select("trigger_id", "seed_id", "kind", "trigger_event_ms", "peak_ratio")
            .orderBy("seed_id", "trigger_event_ms")
        )
        live_rows = [tuple(r) for r in live_df.collect()]
        bnd_rows = [tuple(r) for r in bnd_df.collect()]
        print(f"LIVE rows: {len(live_rows)} | BOUNDED rows: {len(bnd_rows)} | EXACT MATCH: {live_rows == bnd_rows}")
        for r in bnd_rows[:12]:
            print(" ", r)

    spark.stop()


if __name__ == "__main__":
    main()
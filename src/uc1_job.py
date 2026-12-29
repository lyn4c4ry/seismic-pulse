"""UC1 Spark 4.0.1 Structured Streaming job (Kappa: live Avro & bounded Parquet).

Reads seis.waveform.chunks (with heartbeats), runs Uc1ChannelEngine per seed_id
via transformWithStateInPandas + RocksDB, and writes:
  - triggers_avro       (partitioned by rule_version, dt)
  - station_health_avro (partitioned by dt)
  - late_chunks_avro    (side-output for too-late chunks, partitioned by dt)
  - Kafka seis.triggers (TRIGGER_ON + 3s EEW_FEATURE messages for UC2/UC4)
"""
from __future__ import annotations

import argparse
import csv
import json
import base64
import pickle
import time
import zlib
from typing import Dict, Iterator, List, Optional

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

from io_utils import atomic_write_batch
from uc1_core import Uc1ChannelEngine

OUTPUT_SCHEMA = T.StructType([
    T.StructField("record_type", T.StringType(), False),
    T.StructField("run_id", T.StringType(), False),
    T.StructField("seed_id", T.StringType(), False),
    # Trigger fields
    T.StructField("trigger_id", T.StringType(), True),
    T.StructField("kind", T.StringType(), True),
    T.StructField("trigger_event_ms", T.LongType(), True),
    T.StructField("peak_ratio", T.DoubleType(), True),
    T.StructField("emitted_wall_ms", T.LongType(), True),
    # Station health fields
    T.StructField("minute_event_ms", T.LongType(), True),
    T.StructField("chunks", T.IntegerType(), True),
    T.StructField("duplicates", T.IntegerType(), True),
    T.StructField("chunks_too_late", T.IntegerType(), True),
    T.StructField("gap_seconds", T.DoubleType(), True),
    T.StructField("mean_delay_ms", T.LongType(), True),
    # Side-output (too-late chunks)
    T.StructField("start_event_ms", T.LongType(), True),
    T.StructField("last_processed_end_ms", T.LongType(), True),
    T.StructField("lateness_ms", T.LongType(), True),
    T.StructField("arrival_wall_ms", T.LongType(), True),
    # 3s EEW P-wave features (emitted when 3 s post-trigger window completes)
    T.StructField("pd_m", T.DoubleType(), True),
    T.StructField("tauc_s", T.DoubleType(), True),
    T.StructField("closing_chunk_arrival_wall_ms", T.LongType(), True),
    T.StructField("ready_wall_ms", T.LongType(), True),
])

STATE_CHUNK_BYTES = 16384

META_SCHEMA = T.StructType([
    T.StructField("n_chunks", T.IntegerType(), False),
    T.StructField("active_timer_ms", T.LongType(), False),
])
CHUNK_KEY_SCHEMA = T.StructType([T.StructField("idx", T.IntegerType(), False)])
CHUNK_VAL_SCHEMA = T.StructType([T.StructField("data", T.StringType(), False)])

OUT_COLS = [f.name for f in OUTPUT_SCHEMA.fields]


def load_sensitivities(stations_csv: str) -> Dict[str, float]:
    out: Dict[str, float] = {}
    with open(stations_csv, encoding="utf-8") as f:
        reader = csv.DictReader(f)
        sens_col = next(
            (c for c in (reader.fieldnames or []) if any(k in c.lower() for k in ("sens", "counts_per", "gain", "calib"))),
            None,
        )
        if not sens_col:
            raise KeyError(f"Sensitivity column not found in {stations_csv}. Columns: {reader.fieldnames}")
        for r in reader:
            out[r["seed_id"]] = float(r[sens_col])
    print(f"[UC1] Loaded {len(out)} stations using column '{sens_col}'", flush=True)
    return out


def _empty_row(record_type: str, run_id: str, seed_id: str) -> dict:
    row = {c: None for c in OUT_COLS}
    row["record_type"] = record_type
    row["run_id"] = run_id
    row["seed_id"] = seed_id
    return row


def _build_output_pdf(
    trigs: List[dict],
    health: List[dict],
    late_chunks: List[dict],
    eew_feats: List[dict],
) -> pd.DataFrame:
    rows = []
    for t in trigs:
        r = _empty_row("TRIGGER", t["run_id"], t["seed_id"])
        r["trigger_id"] = t["trigger_id"]
        r["kind"] = t["kind"]
        r["trigger_event_ms"] = t["trigger_event_ms"]
        r["peak_ratio"] = t["peak_ratio"]
        r["emitted_wall_ms"] = t["emitted_wall_ms"]
        rows.append(r)
    for h in health:
        r = _empty_row("HEALTH", h["run_id"], h["seed_id"])
        r["minute_event_ms"] = h["minute_event_ms"]
        r["chunks"] = h["chunks"]
        r["duplicates"] = h["duplicates"]
        r["chunks_too_late"] = h["chunks_too_late"]
        r["gap_seconds"] = h["gap_seconds"]
        r["mean_delay_ms"] = h["mean_delay_ms"]
        rows.append(r)
    for lc in late_chunks:
        r = _empty_row("LATE_CHUNK", lc["run_id"], lc["seed_id"])
        r["start_event_ms"] = lc["start_event_ms"]
        r["last_processed_end_ms"] = lc["last_processed_end_ms"]
        r["lateness_ms"] = lc["lateness_ms"]
        r["arrival_wall_ms"] = lc["arrival_wall_ms"]
        rows.append(r)
    for ef in eew_feats:
        r = _empty_row("EEW_FEATURE", ef["run_id"], ef["seed_id"])
        r["trigger_id"] = ef["trigger_id"]
        r["kind"] = "EEW_FEATURE"
        r["trigger_event_ms"] = ef["trigger_event_ms"]
        r["pd_m"] = ef["pd_m"]
        r["tauc_s"] = ef["tauc_s"]
        r["closing_chunk_arrival_wall_ms"] = ef["closing_chunk_arrival_wall_ms"]
        r["ready_wall_ms"] = ef["ready_wall_ms"]
        rows.append(r)

    pdf = pd.DataFrame(rows, columns=OUT_COLS)
    for col in (
        "trigger_event_ms",
        "emitted_wall_ms",
        "minute_event_ms",
        "mean_delay_ms",
        "start_event_ms",
        "last_processed_end_ms",
        "lateness_ms",
        "arrival_wall_ms",
        "closing_chunk_arrival_wall_ms",
        "ready_wall_ms",
    ):
        pdf[col] = pdf[col].astype("Int64")
    for col in ("chunks", "duplicates", "chunks_too_late"):
        pdf[col] = pdf[col].astype("Int32")
    for col in ("peak_ratio", "gap_seconds", "pd_m", "tauc_s"):
        pdf[col] = pdf[col].astype("float64")
    return pdf


class Uc1StatefulProcessor(StatefulProcessor):
    def __init__(
        self,
        run_id: str,
        sensitivities: Dict[str, float],
        lateness_ms: int,
        on_threshold: float,
        off_threshold: float,
        gap_reset_ms: int,
        eew_window_s: float,
        replay_offset_ms: Optional[int],
    ):
        self.run_id = run_id
        self.sensitivities = sensitivities
        self.lateness_ms = int(lateness_ms)
        self.on_threshold = float(on_threshold)
        self.off_threshold = float(off_threshold)
        self.gap_reset_ms = int(gap_reset_ms)
        self.eew_window_s = float(eew_window_s)
        self.replay_offset_ms = replay_offset_ms

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        self.meta = handle.getValueState("uc1_meta", META_SCHEMA)
        self.chunks = handle.getMapState("uc1_chunks", CHUNK_KEY_SCHEMA, CHUNK_VAL_SCHEMA)

    def _load(self, seed_id: str) -> tuple[Uc1ChannelEngine, int]:
        if self.meta.exists():
            n_chunks, active_timer = self.meta.get()
            b64 = "".join(str(self.chunks.getValue((i,))[0]) for i in range(int(n_chunks)))
            return pickle.loads(zlib.decompress(base64.b64decode(b64))), int(active_timer)
        sens = self.sensitivities.get(seed_id, 1.0)
        eng = Uc1ChannelEngine(
            seed_id=seed_id,
            sensitivity=sens,
            lateness_ms=self.lateness_ms,
            on_threshold=self.on_threshold,
            off_threshold=self.off_threshold,
            gap_reset_ms=self.gap_reset_ms,
            eew_window_s=self.eew_window_s,
            run_id=self.run_id,
            replay_offset_ms=self.replay_offset_ms,
        )
        return eng, -1

    def _save_and_schedule(self, eng: Uc1ChannelEngine, active_timer: int, wm_ms: int) -> None:
        nxt = eng.next_timer_ms()
        if nxt is not None and nxt <= wm_ms:
            nxt = wm_ms + 1
        if active_timer != -1 and active_timer != nxt:
            self.handle.deleteTimer(active_timer)
            active_timer = -1
        if nxt is not None and nxt != active_timer:
            self.handle.registerTimer(int(nxt))
            active_timer = int(nxt)
        raw = zlib.compress(pickle.dumps(eng, protocol=pickle.HIGHEST_PROTOCOL), level=1)
        b64 = base64.b64encode(raw).decode("ascii")
        n_new = max(1, (len(b64) + STATE_CHUNK_BYTES - 1) // STATE_CHUNK_BYTES)
        n_old = int(self.meta.get()[0]) if self.meta.exists() else 0
        for i in range(n_new):
            self.chunks.updateValue((i,), (b64[i * STATE_CHUNK_BYTES : (i + 1) * STATE_CHUNK_BYTES],))
        for i in range(n_new, n_old):
            self.chunks.removeKey((i,))
        self.meta.update((n_new, int(active_timer)))

    def handleInputRows(self, key, rows: Iterator[pd.DataFrame], timerValues) -> Iterator[pd.DataFrame]:
        seed_id = key[0]
        eng, active_timer = self._load(seed_id)
        now_ms = int(time.time() * 1000)

        incoming = []
        for pdf in rows:
            for offset, start_ms, fs, samples in zip(
                pdf["kafka_offset"].tolist(),
                pdf["start_event_ms"].tolist(),
                pdf["sampling_rate"].tolist(),
                pdf["samples"].tolist(),
            ):
                incoming.append((int(offset), int(start_ms), float(fs), samples))
        incoming.sort(key=lambda x: x[0])

        all_trigs: List[dict] = []
        all_health: List[dict] = []
        for _, start_ms, fs, samples in incoming:
            chunk = {
                "seed_id": seed_id,
                "start_event_ms": start_ms,
                "sampling_rate": fs,
                "samples": samples.tolist() if hasattr(samples, "tolist") else list(samples),
            }
            tr, hl = eng.process_chunk_arrival(chunk, arrival_wall_ms=now_ms, emitted_wall_ms=now_ms)
            all_trigs.extend(tr)
            all_health.extend(hl)

        all_late = eng.drain_late_chunks()
        all_eew = eng.drain_eew_features()

        wm_ms = int(timerValues.getCurrentWatermarkInMs())
        self._save_and_schedule(eng, active_timer, wm_ms)
        if all_trigs or all_health or all_late or all_eew:
            yield _build_output_pdf(all_trigs, all_health, all_late, all_eew)

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo) -> Iterator[pd.DataFrame]:
        seed_id = key[0]
        if not self.meta.exists():
            return
        eng, active_timer = self._load(seed_id)
        expiry_ms = int(expiredTimerInfo.getExpiryTimeInMs())
        wm_ms = int(timerValues.getCurrentWatermarkInMs())
        now_ms = int(time.time() * 1000)

        if active_timer == expiry_ms:
            active_timer = -1

        tr, hl = eng.process_heartbeat(max(expiry_ms, wm_ms), emitted_wall_ms=now_ms)
        all_late = eng.drain_late_chunks()
        all_eew = eng.drain_eew_features()

        self._save_and_schedule(eng, active_timer, wm_ms)
        if tr or hl or all_late or all_eew:
            yield _build_output_pdf(tr, hl, all_late, all_eew)

    def close(self) -> None:
        pass


def build_uc1_stream(
    spark: SparkSession,
    args,
    uc1_cfg: dict,
    sensitivities: Dict[str, float],
) -> DataFrame:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .load()
    )

    payload_schema = T.StructType([
        T.StructField("type", T.StringType()),
        T.StructField("event_ms", T.LongType()),
        T.StructField("seed_id", T.StringType()),
        T.StructField("start_event_ms", T.LongType()),
        T.StructField("sampling_rate", T.DoubleType()),
        T.StructField("samples", T.ArrayType(T.IntegerType())),
    ])

    parsed = (
        raw.select(
            F.col("offset").alias("kafka_offset"),
            F.from_json(F.col("value").cast("string"), payload_schema).alias("j"),
        )
        .select(
            F.col("kafka_offset"),
            F.col("j.seed_id").alias("seed_id"),
            F.col("j.start_event_ms").alias("start_event_ms"),
            F.coalesce(F.col("j.sampling_rate"), F.lit(100.0)).alias("sampling_rate"),
            F.col("j.samples").alias("samples"),
            F.when(
                F.col("j.start_event_ms").isNotNull(),
                F.col("j.start_event_ms")
                + F.round(
                    F.size(F.col("j.samples")) * F.lit(1000.0) / F.coalesce(F.col("j.sampling_rate"), F.lit(100.0))
                ).cast("long"),
            )
            .otherwise(F.col("j.event_ms"))
            .alias("wm_event_ms"),
        )
        .filter(F.col("wm_event_ms").isNotNull())
        .withColumn("event_time", F.to_timestamp(F.col("wm_event_ms") / 1000.0))
        .withWatermark("event_time", "30 minutes")
        .filter(F.col("seed_id").isNotNull() & F.col("samples").isNotNull())
        .select("seed_id", "kafka_offset", "start_event_ms", "sampling_rate", "samples", "event_time")
    )

    processor = Uc1StatefulProcessor(
        run_id=args.run_id,
        sensitivities=sensitivities,
        lateness_ms=uc1_cfg["allowed_lateness_ms"],
        on_threshold=uc1_cfg["trigger_on"],
        off_threshold=uc1_cfg["trigger_off"],
        gap_reset_ms=uc1_cfg["gap_reset_ms"],
        eew_window_s=uc1_cfg["eew_window_s"],
        replay_offset_ms=args.replay_offset_ms,
    )

    return parsed.groupBy("seed_id").transformWithStateInPandas(
        statefulProcessor=processor,
        outputStructType=OUTPUT_SCHEMA,
        outputMode="Append",
        timeMode="EventTime",
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["live", "bounded"], required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--rules-config", default="/app/config/rules_v1.json")
    ap.add_argument("--rule-version", default=None)
    ap.add_argument("--lateness-ms", type=int, default=None)
    ap.add_argument("--on-threshold", type=float, default=None)
    ap.add_argument("--off-threshold", type=float, default=None)
    ap.add_argument("--replay-offset-ms", type=int, default=None)
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--topic", default="seis.waveform.chunks")
    ap.add_argument("--starting-offsets", default="earliest")
    ap.add_argument("--max-offsets-per-trigger", type=int, default=20000)
    ap.add_argument("--shuffle-partitions", type=int, default=4)
    ap.add_argument("--stations-csv", default="/app/data/stations.csv")
    ap.add_argument("--live-timeout-sec", type=int, default=0, help="0 = run until stopped")
    ap.add_argument("--triggers-topic", default="", help="Optional Kafka topic for TRIGGER_ON & EEW_FEATURE")
    args = ap.parse_args()

    with open(args.rules_config, encoding="utf-8") as f:
        rules_cfg = json.load(f)
    uc1_cfg = dict(rules_cfg["uc1"])
    rule_version = args.rule_version or rules_cfg["rule_version"]
    if args.lateness_ms is not None:
        uc1_cfg["allowed_lateness_ms"] = args.lateness_ms
    if args.on_threshold is not None:
        uc1_cfg["trigger_on"] = args.on_threshold
    if args.off_threshold is not None:
        uc1_cfg["trigger_off"] = args.off_threshold

    spark = (
        SparkSession.builder.appName(f"seismic-uc1-{args.mode}-{args.run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    sensitivities = load_sensitivities(args.stations_csv)
    stream_df = build_uc1_stream(spark, args, uc1_cfg, sensitivities)

    is_live = args.mode == "live"
    fmt = "avro" if is_live else "parquet"
    root = "hdfs://namenode:8020/seismic/live" if is_live else "hdfs://namenode:8020/seismic/bounded"
    triggers_path = f"{root}/triggers_avro"
    health_path = f"{root}/station_health_avro"
    late_path = f"{root}/late_chunks_avro"
    ckpt = f"hdfs://namenode:8020/seismic/checkpoints/{args.run_id}"

    totals = {"triggers": 0, "health": 0, "late": 0, "eew": 0}

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist()
        try:
            trig_df = (
                batch_df.filter(F.col("record_type") == "TRIGGER")
                .select(
                    "run_id",
                    "trigger_id",
                    "seed_id",
                    "kind",
                    "trigger_event_ms",
                    "peak_ratio",
                    "emitted_wall_ms",
                )
                .withColumn("rule_version", F.lit(rule_version))
                .withColumn(
                    "dt",
                    F.date_format(F.to_timestamp(F.col("trigger_event_ms") / 1000.0), "yyyy-MM-dd"),
                )
            )
            n_t = atomic_write_batch(
                spark, trig_df, triggers_path, fmt, ["rule_version", "dt"], args.run_id, batch_id, "triggers"
            )

            eew_df = batch_df.filter(F.col("record_type") == "EEW_FEATURE")
            n_eew = eew_df.count() if args.triggers_topic else 0

            if args.triggers_topic and (n_t > 0 or n_eew > 0):
                kafka_trigs = (
                    trig_df.filter(F.col("kind") == "TRIGGER_ON")
                    .select(
                        F.col("trigger_event_ms").alias("_sort_ms"),
                        F.lit(0).alias("_prio"),
                        F.col("seed_id").cast("string").alias("key"),
                        F.to_json(F.struct(
                            "run_id", "trigger_id", "seed_id", "kind",
                            "trigger_event_ms", "peak_ratio", "emitted_wall_ms",
                        )).alias("value"),
                    )
                )
                kafka_eew = (
                    eew_df.select(
                        (F.col("trigger_event_ms") + F.lit(int(round(uc1_cfg["eew_window_s"] * 1000)))).alias("_sort_ms"),
                        F.lit(1).alias("_prio"),
                        F.col("seed_id").cast("string").alias("key"),
                        F.to_json(F.struct(
                            "run_id", "trigger_id", "seed_id", "kind",
                            "trigger_event_ms", "pd_m", "tauc_s",
                            "closing_chunk_arrival_wall_ms", "ready_wall_ms",
                        )).alias("value"),
                    )
                )
                (
                    kafka_trigs.unionByName(kafka_eew)
                    .coalesce(1)
                    .sortWithinPartitions("_sort_ms", "_prio", "key")
                    .select("key", "value")
                    .write.format("kafka")
                    .option("kafka.bootstrap.servers", args.bootstrap)
                    .option("topic", args.triggers_topic)
                    .save()
                )

            health_df = (
                batch_df.filter(F.col("record_type") == "HEALTH")
                .select(
                    "run_id",
                    "seed_id",
                    "minute_event_ms",
                    "chunks",
                    "duplicates",
                    "chunks_too_late",
                    "gap_seconds",
                    "mean_delay_ms",
                )
                .withColumn(
                    "dt",
                    F.date_format(F.to_timestamp(F.col("minute_event_ms") / 1000.0), "yyyy-MM-dd"),
                )
            )
            n_h = atomic_write_batch(
                spark, health_df, health_path, fmt, ["dt"], args.run_id, batch_id, "health"
            )

            late_df = (
                batch_df.filter(F.col("record_type") == "LATE_CHUNK")
                .select(
                    "run_id",
                    "seed_id",
                    "start_event_ms",
                    "last_processed_end_ms",
                    "lateness_ms",
                    "arrival_wall_ms",
                )
                .withColumn(
                    "dt",
                    F.date_format(F.to_timestamp(F.col("start_event_ms") / 1000.0), "yyyy-MM-dd"),
                )
            )
            n_l = atomic_write_batch(
                spark, late_df, late_path, fmt, ["dt"], args.run_id, batch_id, "late_chunks"
            )

            totals["triggers"] += n_t
            totals["health"] += n_h
            totals["late"] += n_l
            totals["eew"] += n_eew
            if n_t or n_h or n_l or n_eew:
                print(
                    f"[UC1 {args.run_id}] batch={batch_id} triggers={n_t} eew={n_eew} health={n_h} late={n_l}",
                    flush=True,
                )
        finally:
            batch_df.unpersist()

    writer = stream_df.writeStream.foreachBatch(write_batch).option("checkpointLocation", ckpt)
    if is_live:
        q = writer.trigger(processingTime="2 seconds").start()
        if args.live_timeout_sec > 0:
            q.awaitTermination(args.live_timeout_sec)
            q.stop()
        else:
            q.awaitTermination()
    else:
        q = writer.trigger(availableNow=True).start()
        q.awaitTermination()

    print(
        f"[UC1 {args.run_id}] DONE mode={args.mode} total_triggers={totals['triggers']} "
        f"total_eew={totals['eew']} total_health={totals['health']} total_late={totals['late']}",
        flush=True,
    )
    spark.stop()


if __name__ == "__main__":
    main()
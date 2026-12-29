"""UC2 + UC4 Spark 4.0.1 Structured Streaming job (Kappa: live Avro & bounded Parquet).

Reads seis.triggers (TRIGGER_ON + 3s EEW_FEATURE) & seis.catalog.feed,
runs Uc2AssociatorEngine via transformWithStateInPandas + RocksDB, and writes:
  - candidates_avro  (partitioned by rule_version, dt)
  - predictions_avro (partitioned by model_name, model_version, dt)
"""
from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import pickle
import time
import zlib
from datetime import datetime, timezone
from typing import Dict, Iterator, List, Tuple

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

from io_utils import atomic_write_batch, compact_run_partition_files
from ml_platform import load_model
from uc2_core import Uc2AssociatorEngine

OUTPUT_SCHEMA = T.StructType([
    T.StructField("record_type", T.StringType(), False),
    T.StructField("run_id", T.StringType(), False),
    # Candidate fields
    T.StructField("candidate_id", T.StringType(), True),
    T.StructField("state", T.StringType(), True),
    T.StructField("first_trigger_event_ms", T.LongType(), True),
    T.StructField("stations", T.ArrayType(T.StringType()), True),
    T.StructField("catalog_event_id", T.StringType(), True),
    T.StructField("catalog_version", T.IntegerType(), True),
    # UC4 prediction fields
    T.StructField("model_name", T.StringType(), True),
    T.StructField("model_version", T.StringType(), True),
    T.StructField("entity_id", T.StringType(), True),
    T.StructField("features", T.StringType(), True),
    T.StructField("prediction", T.DoubleType(), True),
    T.StructField("baseline", T.DoubleType(), True),
    T.StructField("alerted", T.BooleanType(), True),
    T.StructField("is_warmup", T.BooleanType(), True),
    T.StructField("event_ms", T.LongType(), True),
    T.StructField("third_chunk_arrival_wall_ms", T.LongType(), True),
    T.StructField("ready_wall_ms", T.LongType(), True),
    T.StructField("emitted_wall_ms", T.LongType(), True),
])

META_SCHEMA = T.StructType([T.StructField("num_chunks", T.IntegerType(), False)])
CHUNK_KEY_SCHEMA = T.StructType([T.StructField("chunk_id", T.IntegerType(), False)])
CHUNK_VAL_SCHEMA = T.StructType([T.StructField("chunk_data", T.StringType(), False)])
STATE_CHUNK_BYTES = 16_384
OUT_COLS = [f.name for f in OUTPUT_SCHEMA.fields]


def iso_ms(s: str) -> int:
    d = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


def load_stations(stations_csv: str) -> Dict[str, Tuple[float, float]]:
    out: Dict[str, Tuple[float, float]] = {}
    with open(stations_csv, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            out[r["seed_id"]] = (float(r["lat"]), float(r["lon"]))
    return out


def _empty_row(record_type: str, run_id: str) -> dict:
    row = {c: None for c in OUT_COLS}
    row["record_type"] = record_type
    row["run_id"] = run_id
    return row


class Uc2StatefulProcessor(StatefulProcessor):
    def __init__(
        self,
        run_id: str,
        stations: Dict[str, Tuple[float, float]],
        uc2_cfg: dict,
        eew_models: List[dict],
    ):
        self.run_id = run_id
        self.stations = stations
        self.uc2_cfg = dict(uc2_cfg)
        self.eew_models = list(eew_models)

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        self.meta = handle.getValueState("uc2_meta", META_SCHEMA)
        self.chunks = handle.getMapState("uc2_chunks", CHUNK_KEY_SCHEMA, CHUNK_VAL_SCHEMA)

    def _load(self) -> Uc2AssociatorEngine:
        if not self.meta.exists():
            return Uc2AssociatorEngine(
                self.stations,
                run_id=self.run_id,
                assoc_window_ms=self.uc2_cfg["assoc_window_ms"],
                assoc_close_grace_ms=self.uc2_cfg["assoc_close_grace_ms"],
                max_assoc_dist_km=self.uc2_cfg["max_assoc_dist_km"],
                preliminary_stations=self.uc2_cfg["preliminary_stations"],
                confirmed_stations=self.uc2_cfg["confirmed_stations"],
                match_max_dt_ms=self.uc2_cfg["match_max_dt_ms"],
                match_max_dist_km=self.uc2_cfg["match_max_dist_km"],
                revision_rematch_window_ms=self.uc2_cfg["revision_rematch_window_ms"],
                validation_timeout_ms=self.uc2_cfg["unmatched_timeout_ms"],
                eew_models=self.eew_models,
            )
        (n_chunks,) = self.meta.get()
        b64 = "".join(str(self.chunks.getValue((i,))[0]) for i in range(int(n_chunks)))
        eng = pickle.loads(zlib.decompress(base64.b64decode(b64)))
        eng.eew_models = self.eew_models
        return eng

    def _save(self, eng: Uc2AssociatorEngine) -> None:
        raw = zlib.compress(pickle.dumps(eng, protocol=pickle.HIGHEST_PROTOCOL), level=1)
        b64 = base64.b64encode(raw).decode("ascii")
        n_new = (len(b64) + STATE_CHUNK_BYTES - 1) // STATE_CHUNK_BYTES
        n_old = int(self.meta.get()[0]) if self.meta.exists() else 0
        for i in range(n_new):
            self.chunks.updateValue((i,), (b64[i * STATE_CHUNK_BYTES : (i + 1) * STATE_CHUNK_BYTES],))
        for i in range(n_new, n_old):
            self.chunks.removeKey((i,))
        self.meta.update((n_new,))

    def handleInputRows(self, key, rows: Iterator[pd.DataFrame], timerValues) -> Iterator[pd.DataFrame]:
        eng = self._load()

        incoming = []
        for pdf in rows:
            for rec in pdf.itertuples(index=False):
                incoming.append(rec)
        # Chronological order: TRIGGER_ON (0) -> EEW_FEATURE (1) -> catalog (2)
        prio = {"trigger": 0, "eew": 1, "catalog": 2}
        incoming.sort(key=lambda r: (int(r.sort_ms), prio.get(r.src, 9), int(r.kafka_offset)))

        cand_rows: List[dict] = []
        for rec in incoming:
            if rec.src == "trigger":
                cand_rows.extend(eng.process_trigger({
                    "trigger_id": rec.trigger_id,
                    "seed_id": rec.seed_id,
                    "kind": rec.kind,
                    "trigger_event_ms": int(rec.trigger_event_ms),
                }))
            elif rec.src == "eew":
                eng.process_eew_feature({
                    "trigger_id": rec.trigger_id,
                    "seed_id": rec.seed_id,
                    "trigger_event_ms": int(rec.trigger_event_ms),
                    "pd_m": float(rec.pd_m),
                    "tauc_s": float(rec.tauc_s),
                    "closing_chunk_arrival_wall_ms": int(rec.closing_chunk_arrival_wall_ms),
                    "ready_wall_ms": int(rec.ready_wall_ms),
                })
            else:
                cand_rows.extend(eng.process_publication({
                    "event_id": rec.event_id,
                    "version": int(rec.version),
                    "available_at_ms": int(rec.available_at_ms),
                    "origin_ms": int(rec.origin_ms),
                    "lat": float(rec.lat),
                    "lon": float(rec.lon),
                    "magnitude": float(rec.magnitude),
                }))

        pred_rows = eng.drain_eew_predictions()
        self._save(eng)

        out_rows: List[dict] = []
        for c in cand_rows:
            r = _empty_row("CANDIDATE", c["run_id"])
            r["candidate_id"] = c["candidate_id"]
            r["state"] = c["state"]
            r["first_trigger_event_ms"] = c["first_trigger_event_ms"]
            r["stations"] = c["stations"]
            r["catalog_event_id"] = c["catalog_event_id"]
            r["catalog_version"] = c["catalog_version"]
            out_rows.append(r)
        for p in pred_rows:
            r = _empty_row("PREDICTION", p["run_id"])
            r["model_name"] = p["model_name"]
            r["model_version"] = p["model_version"]
            r["entity_id"] = p["entity_id"]
            r["features"] = p["features"]
            r["prediction"] = p["prediction"]
            r["baseline"] = p["baseline"]
            r["alerted"] = p["alerted"]
            r["is_warmup"] = p["is_warmup"]
            r["event_ms"] = p["event_ms"]
            r["third_chunk_arrival_wall_ms"] = p["third_chunk_arrival_wall_ms"]
            r["ready_wall_ms"] = p["ready_wall_ms"]
            r["emitted_wall_ms"] = p["emitted_wall_ms"]
            out_rows.append(r)

        if out_rows:
            pdf_out = pd.DataFrame(out_rows, columns=OUT_COLS)
            for col in (
                "first_trigger_event_ms",
                "event_ms",
                "third_chunk_arrival_wall_ms",
                "ready_wall_ms",
                "emitted_wall_ms",
            ):
                pdf_out[col] = pdf_out[col].astype("Int64")
            pdf_out["catalog_version"] = pdf_out["catalog_version"].astype("Int32")
            for col in ("prediction", "baseline"):
                pdf_out[col] = pdf_out[col].astype("float64")
            yield pdf_out

    def close(self) -> None:
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["live", "bounded"], required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--source-run-id", default=None, help="Filter seis.triggers by this UC1 run_id (default: --run-id)")
    ap.add_argument("--rules-config", default="/app/config/rules_v1.json")
    ap.add_argument("--rule-version", default=None)
    ap.add_argument(
        "--eew-models",
        default="/app/config/models/eew_magnitude_v1.json,/app/config/models/eew_magnitude_v2.json",
        help="Comma-separated UC4 JSON model paths",
    )
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--triggers-topic", default="seis.triggers")
    ap.add_argument("--catalog-topic", default="seis.catalog.feed")
    ap.add_argument("--starting-offsets", default="earliest")
    ap.add_argument("--max-offsets-per-trigger", type=int, default=5000000)
    ap.add_argument("--stations-csv", default="/app/data/stations.csv")
    ap.add_argument("--catalog-from", default="2019-07-01T00:00:00Z")
    ap.add_argument("--trigger-interval", default="2 seconds")
    ap.add_argument("--compact-on-stop", action="store_true")
    ap.add_argument("--live-timeout-sec", type=int, default=0)
    ap.add_argument("--stop-after-idle-sec", type=int, default=0)
    ap.add_argument("--evolved-schema", action="store_true")
    args = ap.parse_args()

    with open(args.rules_config, encoding="utf-8") as f:
        rules_cfg = json.load(f)
    uc2_cfg = rules_cfg["uc2"]
    rule_version = args.rule_version or rules_cfg["rule_version"]

    eew_models: List[dict] = []
    if args.eew_models:
        for p in [x.strip() for x in args.eew_models.split(",") if x.strip()]:
            if os.path.exists(p):
                eew_models.append(load_model(p))
    print(
        f"[UC2/UC4] Loaded {len(eew_models)} UC4 models: "
        f"{[(m['model_name'], m['model_version']) for m in eew_models]}",
        flush=True,
    )

    spark = (
        SparkSession.builder.appName(f"seismic-uc2-{args.mode}-{args.run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    stations = load_stations(args.stations_csv)
    src_run = args.source_run_id or args.run_id
    cat_from_ms = iso_ms(args.catalog_from)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", f"{args.triggers_topic},{args.catalog_topic}")
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .load()
    )

    trig_schema = T.StructType([
        T.StructField("run_id", T.StringType()),
        T.StructField("trigger_id", T.StringType()),
        T.StructField("seed_id", T.StringType()),
        T.StructField("kind", T.StringType()),
        T.StructField("trigger_event_ms", T.LongType()),
        T.StructField("pd_m", T.DoubleType()),
        T.StructField("tauc_s", T.DoubleType()),
        T.StructField("closing_chunk_arrival_wall_ms", T.LongType()),
        T.StructField("ready_wall_ms", T.LongType()),
    ])
    cat_schema = T.StructType([
        T.StructField("type", T.StringType()),
        T.StructField("event_id", T.StringType()),
        T.StructField("version", T.IntegerType()),
        T.StructField("available_at_ms", T.LongType()),
        T.StructField("origin_ms", T.LongType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("magnitude", T.DoubleType()),
    ])

    trigs = (
        raw.filter(F.col("topic") == args.triggers_topic)
        .select(
            F.col("offset").alias("kafka_offset"),
            F.from_json(F.col("value").cast("string"), trig_schema).alias("j"),
        )
        .filter((F.col("j.run_id") == src_run) & (F.col("j.kind").isin("TRIGGER_ON", "EEW_FEATURE")))
        .select(
            F.lit("__global__").alias("part_key"),
            F.when(F.col("j.kind") == "TRIGGER_ON", F.lit("trigger")).otherwise(F.lit("eew")).alias("src"),
            F.col("kafka_offset"),
            F.when(F.col("j.kind") == "TRIGGER_ON", F.col("j.trigger_event_ms"))
            .otherwise(F.col("j.trigger_event_ms") + F.lit(3000))
            .alias("sort_ms"),
            F.col("j.trigger_id").alias("trigger_id"),
            F.col("j.seed_id").alias("seed_id"),
            F.col("j.kind").alias("kind"),
            F.col("j.trigger_event_ms").alias("trigger_event_ms"),
            F.col("j.pd_m").alias("pd_m"),
            F.col("j.tauc_s").alias("tauc_s"),
            F.col("j.closing_chunk_arrival_wall_ms").alias("closing_chunk_arrival_wall_ms"),
            F.col("j.ready_wall_ms").alias("ready_wall_ms"),
            F.lit(None).cast("string").alias("event_id"),
            F.lit(None).cast("int").alias("version"),
            F.lit(None).cast("long").alias("available_at_ms"),
            F.lit(None).cast("long").alias("origin_ms"),
            F.lit(None).cast("double").alias("lat"),
            F.lit(None).cast("double").alias("lon"),
            F.lit(None).cast("double").alias("magnitude"),
        )
    )

    cats = (
        raw.filter(F.col("topic") == args.catalog_topic)
        .select(
            F.col("offset").alias("kafka_offset"),
            F.from_json(F.col("value").cast("string"), cat_schema).alias("j"),
        )
        .filter((F.col("j.type") == "publication") & (F.col("j.available_at_ms") >= cat_from_ms))
        .select(
            F.lit("__global__").alias("part_key"),
            F.lit("catalog").alias("src"),
            F.col("kafka_offset"),
            F.col("j.available_at_ms").alias("sort_ms"),
            F.lit(None).cast("string").alias("trigger_id"),
            F.lit(None).cast("string").alias("seed_id"),
            F.lit(None).cast("string").alias("kind"),
            F.lit(None).cast("long").alias("trigger_event_ms"),
            F.lit(None).cast("double").alias("pd_m"),
            F.lit(None).cast("double").alias("tauc_s"),
            F.lit(None).cast("long").alias("closing_chunk_arrival_wall_ms"),
            F.lit(None).cast("long").alias("ready_wall_ms"),
            F.col("j.event_id").alias("event_id"),
            F.col("j.version").alias("version"),
            F.col("j.available_at_ms").alias("available_at_ms"),
            F.col("j.origin_ms").alias("origin_ms"),
            F.col("j.lat").alias("lat"),
            F.col("j.lon").alias("lon"),
            F.col("j.magnitude").alias("magnitude"),
        )
    )

    unified = trigs.unionByName(cats)
    processor = Uc2StatefulProcessor(
        run_id=args.run_id,
        stations=stations,
        uc2_cfg=uc2_cfg,
        eew_models=eew_models,
    )

    stream_df = unified.groupBy("part_key").transformWithStateInPandas(
        statefulProcessor=processor,
        outputStructType=OUTPUT_SCHEMA,
        outputMode="Append",
        timeMode="None",
    )

    is_live = args.mode == "live"
    fmt = "avro" if is_live else "parquet"
    root = "hdfs://namenode:8020/seismic/live" if is_live else "hdfs://namenode:8020/seismic/bounded"
    cands_path = f"{root}/candidates_avro"
    preds_path = f"{root}/predictions_avro"
    ckpt = f"hdfs://namenode:8020/seismic/checkpoints/{args.run_id}_uc2"

    totals = {"candidates": 0, "predictions": 0}

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist()
        try:
            cand_df = (
                batch_df.filter(F.col("record_type") == "CANDIDATE")
                .select(
                    "run_id",
                    "candidate_id",
                    "state",
                    "first_trigger_event_ms",
                    "stations",
                    "catalog_event_id",
                    "catalog_version",
                )
                .withColumn("rule_version", F.lit(rule_version))
                .withColumn(
                    "dt",
                    F.date_format(F.to_timestamp(F.col("first_trigger_event_ms") / 1000.0), "yyyy-MM-dd"),
                )
            )
            n_c = atomic_write_batch(
                spark, cand_df, cands_path, fmt, ["rule_version", "dt"], args.run_id, batch_id, "candidates"
            )

            pred_df = (
                batch_df.filter(F.col("record_type") == "PREDICTION")
                .select(
                    "run_id",
                    "model_name",
                    "model_version",
                    "entity_id",
                    F.from_json(
                        F.col("features"),
                        T.MapType(T.StringType(), T.DoubleType()),
                    ).alias("features"),
                    "prediction",
                    "baseline",
                    "alerted",
                    "is_warmup",
                    "event_ms",
                    "third_chunk_arrival_wall_ms",
                    "ready_wall_ms",
                    "emitted_wall_ms",
                )
                .withColumn(
                    "dt",
                    F.date_format(F.to_timestamp(F.col("event_ms") / 1000.0), "yyyy-MM-dd"),
                )
            )
            if args.evolved_schema:
                pred_df = pred_df.withColumn("scoring_rule_version", F.lit(rule_version))
            n_p = atomic_write_batch(
                spark, pred_df, preds_path, fmt, ["model_name", "model_version", "dt"], args.run_id, batch_id, "predictions"
            )

            totals["candidates"] += n_c
            totals["predictions"] += n_p
            if n_c or n_p:
                print(f"[UC2/UC4 {args.run_id}] batch={batch_id} candidates={n_c} predictions={n_p}", flush=True)
        finally:
            batch_df.unpersist()

    writer = stream_df.writeStream.foreachBatch(write_batch).option("checkpointLocation", ckpt)
    if is_live:
        q = writer.trigger(processingTime=args.trigger_interval).start()
        if args.stop_after_idle_sec > 0:
            saw_data = False
            idle_since = None
            while q.isActive:
                lp = q.lastProgress
                if lp is not None:
                    n_in = int(lp.get("numInputRows", 0))
                    if n_in > 0:
                        saw_data = True
                        idle_since = None
                    elif saw_data:
                        if idle_since is None:
                            idle_since = time.time()
                        elif time.time() - idle_since >= args.stop_after_idle_sec:
                            print(f"[UC2/UC4 {args.run_id}] Idle for {args.stop_after_idle_sec}s after data; stopping cleanly.", flush=True)
                            q.stop()
                            break
                time.sleep(3)
        elif args.live_timeout_sec > 0:
            q.awaitTermination(args.live_timeout_sec)
            q.stop()
        else:
            q.awaitTermination()
    else:
        q = writer.trigger(availableNow=True).start()
        q.awaitTermination()

    if (not is_live) or args.compact_on_stop:
        compact_run_partition_files(spark, cands_path, fmt, args.run_id, "candidates")
        compact_run_partition_files(spark, preds_path, fmt, args.run_id, "predictions")

    print(
        f"[UC2/UC4 {args.run_id}] DONE mode={args.mode} "
        f"total_candidates={totals['candidates']} total_predictions={totals['predictions']}",
        flush=True,
    )
    spark.stop()


if __name__ == "__main__":
    main()
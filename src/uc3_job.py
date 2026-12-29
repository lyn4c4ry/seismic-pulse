"""UC3 Spark 4.0.1 Structured Streaming job (Kappa: live Avro & bounded Parquet).

Reads seis.catalog.feed (1 partition), maintains revision-aware regional state
via transformWithStateInPandas + RocksDB, and writes:
  - region_profiles_pq  (Parquet, partitioned by rule_version, dt)
  - predictions_avro    (Avro/Parquet, model_name='forecast_m3_7d', model_version in {'v1','v2'}, dt)
"""
from __future__ import annotations

import argparse
import math
import pickle
import time
import zlib
import base64
from ml_platform import load_model, score_model
from datetime import datetime, timezone
from typing import Dict, Iterator, List

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

from io_utils import atomic_write_batch, compact_run_partition_files
from uc3_core import Uc3RegionalProfiler, load_regions

OUTPUT_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType(), False),
    T.StructField("region_cell", T.StringType(), False),
    T.StructField("slot_ms", T.LongType(), False),
    T.StructField("n_1d", T.IntegerType(), False),
    T.StructField("n_7d", T.IntegerType(), False),
    T.StructField("n_30d", T.IntegerType(), False),
    T.StructField("n_m3_30d", T.IntegerType(), False),
    T.StructField("max_mag_7d", T.DoubleType(), False),
    T.StructField("hours_since_m3", T.DoubleType(), False),
    T.StructField("rate_ratio_7d", T.DoubleType(), False),
    T.StructField("fault_km", T.DoubleType(), False),
    T.StructField("pred_v1", T.DoubleType(), False),
    T.StructField("pred_v2", T.DoubleType(), False),
    T.StructField("baseline", T.DoubleType(), False),
    T.StructField("is_warmup", T.BooleanType(), False),
    T.StructField("ready_wall_ms", T.LongType(), False),
    T.StructField("emitted_wall_ms", T.LongType(), False),
])

META_SCHEMA = T.StructType([
    T.StructField("num_chunks", T.IntegerType(), False),
])

CHUNK_KEY_SCHEMA = T.StructType([
    T.StructField("chunk_id", T.IntegerType(), False),
])

CHUNK_VAL_SCHEMA = T.StructType([
    T.StructField("chunk_data", T.StringType(), False),
])

STATE_CHUNK_BYTES = 16_384

OUT_COLS = [f.name for f in OUTPUT_SCHEMA.fields]


def iso_ms(s: str) -> int:
    d = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


def _enrich_features(row: dict, base_rate: float) -> dict:
    return {
        "n_1d": float(row["n_1d"]),
        "n_7d": float(row["n_7d"]),
        "n_30d": float(row["n_30d"]),
        "n_m3_30d": float(row["n_m3_30d"]),
        "max_mag_7d": float(row["max_mag_7d"]),
        "hours_since_m3": float(row["hours_since_m3"]),
        "rate_ratio_7d": float(row["rate_ratio_7d"]),
        "fault_km": float(row["fault_km"]),
        "log_n_1d": math.log1p(max(0.0, float(row["n_1d"]))),
        "log_n_7d": math.log1p(max(0.0, float(row["n_7d"]))),
        "log_n_30d": math.log1p(max(0.0, float(row["n_30d"]))),
        "log_n_m3_30d": math.log1p(max(0.0, float(row["n_m3_30d"]))),
        "log_hours_since_m3": math.log1p(max(0.0, float(row["hours_since_m3"]))),
        "log_rate_ratio_7d": math.log1p(max(0.0, float(row["rate_ratio_7d"]))),
        "log_fault_km": math.log1p(max(0.0, float(row["fault_km"]))),
        "base_rate": float(base_rate),
    }


class Uc3StatefulProcessor(StatefulProcessor):
    def __init__(
        self,
        run_id: str,
        regions: Dict[str, float],
        model_artifact: dict,
        emit_from_ms: int,
        warmup_until_ms: int,
    ):
        self.run_id = run_id
        self.regions = regions
        self.model_artifact = model_artifact
        self.emit_from_ms = int(emit_from_ms)
        self.warmup_until_ms = int(warmup_until_ms)

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        self.meta = handle.getValueState("uc3_meta", META_SCHEMA)
        self.chunks = handle.getMapState("uc3_chunks", CHUNK_KEY_SCHEMA, CHUNK_VAL_SCHEMA)

    def _load(self) -> Uc3RegionalProfiler:
        if not self.meta.exists():
            return Uc3RegionalProfiler(
                self.regions,
                run_id=self.run_id,
                cell_weekly_avg=self.model_artifact.get("cell_weekly_avg"),
            )
        (n_chunks,) = self.meta.get()
        b64 = "".join(str(self.chunks.getValue((i,))[0]) for i in range(int(n_chunks)))
        prof = pickle.loads(zlib.decompress(base64.b64decode(b64)))
        if self.model_artifact.get("cell_weekly_avg") is not None:
            prof.cell_weekly_avg = self.model_artifact["cell_weekly_avg"]
        return prof

    def _save(self, prof: Uc3RegionalProfiler) -> None:
        raw = zlib.compress(pickle.dumps(prof, protocol=pickle.HIGHEST_PROTOCOL), level=1)
        b64 = base64.b64encode(raw).decode("ascii")
        n_new = (len(b64) + STATE_CHUNK_BYTES - 1) // STATE_CHUNK_BYTES
        n_old = int(self.meta.get()[0]) if self.meta.exists() else 0
        for i in range(n_new):
            self.chunks.updateValue((i,), (b64[i * STATE_CHUNK_BYTES : (i + 1) * STATE_CHUNK_BYTES],))
        for i in range(n_new, n_old):
            self.chunks.removeKey((i,))
        self.meta.update((n_new,))

    def handleInputRows(self, key, rows: Iterator[pd.DataFrame], timerValues) -> Iterator[pd.DataFrame]:
        prof = self._load()

        incoming = []
        for pdf in rows:
            for rec in pdf.itertuples(index=False):
                incoming.append(rec)
        incoming.sort(key=lambda r: int(r.kafka_offset))

        v1 = self.model_artifact["v1"]
        v2 = self.model_artifact["v2"]
        cell_rates = self.model_artifact["cell_base_rate"]
        g_rate = self.model_artifact["global_base_rate"]

        out_rows: List[dict] = []
        for rec in incoming:
            if rec.msg_type == "publication":
                prof.process_publication({
                    "event_id": rec.event_id,
                    "version": int(rec.version),
                    "available_at_ms": int(rec.available_at_ms),
                    "origin_ms": int(rec.origin_ms),
                    "lat": float(rec.lat),
                    "lon": float(rec.lon),
                    "depth_km": float(rec.depth_km),
                    "magnitude": float(rec.magnitude),
                    "mag_type": rec.mag_type,
                })
            elif rec.msg_type == "slot_tick":
                slot_ms = int(rec.slot_ms)
                if slot_ms < self.emit_from_ms:
                    continue
                ready_ms = int(time.time() * 1000)
                profs = prof.emit_slot(slot_ms)
                is_warm = slot_ms < self.warmup_until_ms
                for p_row in profs:
                    br = float(cell_rates.get(p_row["region_cell"], g_rate))
                    fm = _enrich_features(p_row, br)
                    p_row["pred_v1"] = float(score_model(v1, fm))
                    p_row["pred_v2"] = float(score_model(v2, fm))
                    p_row["baseline"] = br
                    p_row["is_warmup"] = is_warm
                    p_row["ready_wall_ms"] = ready_ms
                    p_row["emitted_wall_ms"] = int(time.time() * 1000)
                    out_rows.append(p_row)

        self._save(prof)

        if out_rows:
            pdf_out = pd.DataFrame(out_rows, columns=OUT_COLS)
            for c in ("n_1d", "n_7d", "n_30d", "n_m3_30d"):
                pdf_out[c] = pdf_out[c].astype("int32")
            for c in ("slot_ms", "ready_wall_ms", "emitted_wall_ms"):
                pdf_out[c] = pdf_out[c].astype("int64")
            for c in ("max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km", "pred_v1", "pred_v2", "baseline"):
                pdf_out[c] = pdf_out[c].astype("float64")
            pdf_out["is_warmup"] = pdf_out["is_warmup"].astype("bool")
            yield pdf_out

    def close(self) -> None:
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["live", "bounded"], required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--rule-version", default="v1")
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--topic", default="seis.catalog.feed")
    ap.add_argument("--starting-offsets", default="earliest")
    ap.add_argument("--max-offsets-per-trigger", type=int, default=600000)
    ap.add_argument("--regions-geojson", default="/app/data/regions.geojson")
    ap.add_argument("--model-v1", default="/app/config/models/forecast_m3_7d_v1.json")
    ap.add_argument("--model-v2", default="/app/config/models/forecast_m3_7d_v2.json")
    ap.add_argument("--emit-from", default="2017-12-25T00:00:00Z")
    ap.add_argument("--warmup-until", default="2018-01-01T00:00:00Z")
    ap.add_argument("--alert-threshold", type=float, default=0.5)
    ap.add_argument("--trigger-interval", default="2 seconds")
    ap.add_argument("--compact-on-stop", action="store_true")
    ap.add_argument("--live-timeout-sec", type=int, default=0)
    ap.add_argument("--stop-after-idle-sec", type=int, default=0)
    ap.add_argument("--evolved-schema", action="store_true")
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName(f"seismic-uc3-{args.mode}-{args.run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    regions = load_regions(args.regions_geojson)
    m_v1 = load_model(args.model_v1)
    m_v2 = load_model(args.model_v2)
    model_artifact = {
        "v1": m_v1,
        "v2": m_v2,
        "cell_base_rate": m_v1["cell_base_rate"],
        "global_base_rate": m_v1["global_base_rate"],
        "cell_weekly_avg": m_v1.get("cell_weekly_avg"),
    }

    payload_schema = T.StructType([
        T.StructField("type", T.StringType()),
        T.StructField("event_id", T.StringType()),
        T.StructField("version", T.IntegerType()),
        T.StructField("available_at_ms", T.LongType()),
        T.StructField("origin_ms", T.LongType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("depth_km", T.DoubleType()),
        T.StructField("magnitude", T.DoubleType()),
        T.StructField("mag_type", T.StringType()),
        T.StructField("slot_ms", T.LongType()),
    ])

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .load()
    )

    parsed = (
        raw.select(
            F.col("offset").alias("kafka_offset"),
            F.from_json(F.col("value").cast("string"), payload_schema).alias("j"),
        )
        .filter(F.col("j.type").isin("publication", "slot_tick"))
        .select(
            F.lit("__global__").alias("part_key"),
            F.col("kafka_offset"),
            F.col("j.type").alias("msg_type"),
            F.col("j.event_id").alias("event_id"),
            F.col("j.version").alias("version"),
            F.col("j.available_at_ms").alias("available_at_ms"),
            F.col("j.origin_ms").alias("origin_ms"),
            F.col("j.lat").alias("lat"),
            F.col("j.lon").alias("lon"),
            F.col("j.depth_km").alias("depth_km"),
            F.col("j.magnitude").alias("magnitude"),
            F.col("j.mag_type").alias("mag_type"),
            F.col("j.slot_ms").alias("slot_ms"),
        )
    )

    processor = Uc3StatefulProcessor(
        run_id=args.run_id,
        regions=regions,
        model_artifact=model_artifact,
        emit_from_ms=iso_ms(args.emit_from),
        warmup_until_ms=iso_ms(args.warmup_until),
    )

    stream_df = parsed.groupBy("part_key").transformWithStateInPandas(
        statefulProcessor=processor,
        outputStructType=OUTPUT_SCHEMA,
        outputMode="Append",
        timeMode="None",
    )

    is_live = args.mode == "live"
    pred_fmt = "avro" if is_live else "parquet"
    pred_path = (
        "hdfs://namenode:8020/seismic/live/predictions_avro"
        if is_live
        else "hdfs://namenode:8020/seismic/bounded/predictions_avro"
    )
    prof_path = "hdfs://namenode:8020/seismic/bounded/region_profiles_pq"
    ckpt = f"hdfs://namenode:8020/seismic/checkpoints/{args.run_id}_uc3"

    totals = {"profiles": 0, "preds": 0}

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist()
        try:
            prof_df = (
                batch_df.select(
                    "run_id",
                    "region_cell",
                    F.to_timestamp(F.col("slot_ms") / 1000.0).alias("slot_start"),
                    "n_1d",
                    "n_7d",
                    "n_30d",
                    "n_m3_30d",
                    "max_mag_7d",
                    "hours_since_m3",
                    "rate_ratio_7d",
                    "fault_km",
                )
                .withColumn("rule_version", F.lit(args.rule_version))
                .withColumn("dt", F.date_format(F.col("slot_start"), "yyyy-MM-dd"))
            )
            n_prof = atomic_write_batch(
                spark, prof_df, prof_path, "parquet", ["rule_version", "dt"], args.run_id, batch_id, "profiles"
            )

            feat_map = F.create_map(
                F.lit("n_1d"), F.col("n_1d").cast("double"),
                F.lit("n_7d"), F.col("n_7d").cast("double"),
                F.lit("n_30d"), F.col("n_30d").cast("double"),
                F.lit("n_m3_30d"), F.col("n_m3_30d").cast("double"),
                F.lit("max_mag_7d"), F.col("max_mag_7d"),
                F.lit("hours_since_m3"), F.col("hours_since_m3"),
                F.lit("rate_ratio_7d"), F.col("rate_ratio_7d"),
                F.lit("fault_km"), F.col("fault_km"),
            )

            def project_pred(pred_col: str, mv: str) -> DataFrame:
                return batch_df.select(
                    "run_id",
                    F.col("region_cell").alias("entity_id"),
                    feat_map.alias("features"),
                    F.col(pred_col).alias("prediction"),
                    F.col("baseline"),
                    (F.col(pred_col) >= F.lit(args.alert_threshold)).alias("alerted"),
                    F.col("is_warmup"),
                    F.col("slot_ms").alias("event_ms"),
                    F.lit(None).cast("long").alias("third_chunk_arrival_wall_ms"),
                    F.col("ready_wall_ms"),
                    F.col("emitted_wall_ms"),
                    F.lit("forecast_m3_7d").alias("model_name"),
                    F.lit(mv).alias("model_version"),
                    F.date_format(F.to_timestamp(F.col("slot_ms") / 1000.0), "yyyy-MM-dd").alias("dt"),
                )

            preds_df = project_pred("pred_v1", "v1").unionByName(project_pred("pred_v2", "v2"))
            if args.evolved_schema:
                preds_df = preds_df.withColumn("scoring_rule_version", F.lit(args.rule_version))
            n_pred = atomic_write_batch(
                spark,
                preds_df,
                pred_path,
                pred_fmt,
                ["model_name", "model_version", "dt"],
                args.run_id,
                batch_id,
                "uc3_preds",
            )

            totals["profiles"] += n_prof
            totals["preds"] += n_pred
            if n_prof or n_pred:
                print(f"[UC3 {args.run_id}] batch={batch_id} profiles={n_prof} preds={n_pred}", flush=True)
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
                            print(f"[UC3 {args.run_id}] Idle for {args.stop_after_idle_sec}s after data; stopping cleanly.", flush=True)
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
        compact_run_partition_files(spark, prof_path, "parquet", args.run_id, "profiles")
        compact_run_partition_files(spark, pred_path, pred_fmt, args.run_id, "uc3_preds")

    print(
        f"[UC3 {args.run_id}] DONE mode={args.mode} total_profiles={totals['profiles']} total_preds={totals['preds']}",
        flush=True,
    )
    spark.stop()


if __name__ == "__main__":
    main()
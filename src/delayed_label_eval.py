"""Section 4.5 Shared ML Platform: delayed-label join & revision-aware evaluation.

Implements one shared mechanism across BOTH models (`forecast_m3_7d` and `eew_magnitude`):
1. Materializes shared `labels` table (/seismic/bounded/labels/, partitioned by model_name):
  - UC3 (`forecast_m3_7d`): 1.0 if final M>=3 in (t, t+7d] else 0.0 once mature at
       label_cutoff = t + 14 days; strictly `PENDING_LABEL` (label_value=NULL, NEVER 0) before that.
- UC4 (`eew_magnitude`): tracks catalog revisions (v1 PRELIMINARY -> v2/final REVISED)
       for matched candidates; `DISCARDED` / `PENDING_LABEL` handled explicitly.
2. Executes ONE shared delayed-label join (`predictions` JOIN `labels`) writing the shared
     `evaluation` table (/seismic/bounded/evaluation/, partitioned by model_name), evaluating
     each prediction when its label arrives and re-evaluating (new eval_version) whenever a
     catalog revision changes the label.

Example (single mature pass):
  spark-submit /app/src/delayed_label_eval.py --run-id exp1_14d_live --layer live

Example (two-stage revision & PENDING_LABEL proof):
  spark-submit /app/src/delayed_label_eval.py --run-id exp1_14d_live --as-of 2019-07-06T03:30:00Z
  spark-submit /app/src/delayed_label_eval.py --run-id exp1_14d_live --as-of 2020-01-15T00:00:00Z --append
"""
from __future__ import annotations

import argparse
import bisect
import csv
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from uc3_core import DAY_MS, cell_id

LABELS_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType(), False),
    T.StructField("model_name", T.StringType(), False),
    T.StructField("entity_id", T.StringType(), False),
    T.StructField("event_ms", T.LongType(), False),
    T.StructField("label_status", T.StringType(), False),
    T.StructField("label_value", T.DoubleType(), True),
    T.StructField("label_version", T.IntegerType(), False),
    T.StructField("label_cutoff_ms", T.LongType(), True),
    T.StructField("catalog_event_id", T.StringType(), True),
    T.StructField("as_of_ms", T.LongType(), False),
    T.StructField("updated_wall_ms", T.LongType(), False),
])


def iso_ms(s: str) -> int:
    d = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


def load_catalog_as_of(catalog_csv: str, as_of_ms: int) -> Tuple[Dict[str, dict], Dict[str, List[int]]]:
    """Latest catalog version per event_id with available_at <= as_of_ms, plus M>=3 origins by cell."""
    latest: Dict[str, dict] = {}
    with open(catalog_csv, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["is_slot_tick"] == "true":
                continue
            avail = iso_ms(r["available_at"])
            if avail > as_of_ms:
                break
            eid = r["event_id"]
            ver = int(r["version"])
            if eid not in latest or ver >= latest[eid]["version"]:
                latest[eid] = {
                    "event_id": eid,
                    "version": ver,
                    "available_ms": avail,
                    "origin_ms": iso_ms(r["origin_time"]),
                    "lat": float(r["lat"]),
                    "lon": float(r["lon"]),
                    "magnitude": float(r["magnitude"]),
                }

    m3_by_cell: Dict[str, List[int]] = {}
    for ev in latest.values():
        if ev["magnitude"] >= 3.0:
            c = cell_id(ev["lat"], ev["lon"])
            if c is not None:
                m3_by_cell.setdefault(c, []).append(ev["origin_ms"])
    for arr in m3_by_cell.values():
        arr.sort()
    return latest, m3_by_cell


def build_uc3_labels(
    preds_df: DataFrame,
    m3_by_cell: Dict[str, List[int]],
    run_id: str,
    as_of_ms: int,
    now_ms: int,
) -> List[tuple]:
    """Build UC3 labels: MATURE (0.0/1.0) once as_of_ms >= t + 14d, else PENDING_LABEL (NULL)."""
    keys = (
        preds_df.filter(
            (F.col("model_name") == "forecast_m3_7d")
            & (~F.col("is_warmup"))
            & (F.col("event_ms") <= F.lit(as_of_ms))
        )
        .select("entity_id", "event_ms")
        .distinct()
        .collect()
    )
    rows: List[tuple] = []
    for r in keys:
        cell = str(r["entity_id"])
        t = int(r["event_ms"])
        cutoff = t + 14 * DAY_MS
        if as_of_ms < cutoff:
            # Pitfall #2: NEVER count PENDING_LABEL as 0
            rows.append((run_id, "forecast_m3_7d", cell, t, "PENDING_LABEL", None, 0, cutoff, None, as_of_ms, now_ms))
        else:
            arr = m3_by_cell.get(cell)
            if arr:
                i0 = bisect.bisect_right(arr, t)
                i1 = bisect.bisect_right(arr, t + 7 * DAY_MS)
                y = 1.0 if i1 > i0 else 0.0
            else:
                y = 0.0
            rows.append((run_id, "forecast_m3_7d", cell, t, "MATURE", y, 1, cutoff, None, as_of_ms, now_ms))
    return rows


def build_uc4_labels(
    preds_df: DataFrame,
    cands_df: Optional[DataFrame],
    catalog: Dict[str, dict],
    run_id: str,
    as_of_ms: int,
    now_ms: int,
) -> List[tuple]:
    """Build UC4 labels from candidate->catalog matches at as_of_ms (versioned for revisions)."""
    keys = (
        preds_df.filter(
            (F.col("model_name") == "eew_magnitude")
            & (F.col("event_ms") <= F.lit(as_of_ms))
        )
        .select("entity_id", "event_ms")
        .distinct()
        .collect()
    )
    if not keys:
        return []

    cand_best: Dict[str, tuple] = {}
    if cands_df is not None:
        state_rank = {
            "PRELIMINARY": 0,
            "CONFIRMED": 1,
            "PENDING_VALIDATION": 2,
            "UNMATCHED": 3,
            "MATCHED": 4,
            "REVISED": 5,
            "DISCARDED": 6,
        }
        filtered_cands = cands_df.filter(F.col("first_trigger_event_ms") <= F.lit(as_of_ms))
        for c in filtered_cands.select("candidate_id", "state", "catalog_event_id", "catalog_version").collect():
            cid = str(c["candidate_id"])
            st = str(c["state"])
            ver = int(c["catalog_version"]) if c["catalog_version"] is not None else 0
            rk = (state_rank.get(st, -1), ver)
            if cid not in cand_best or rk > cand_best[cid][0]:
                cand_best[cid] = (rk, st, c["catalog_event_id"])

    rows: List[tuple] = []
    for r in keys:
        cid = str(r["entity_id"])
        t = int(r["event_ms"])
        if t > as_of_ms:
            continue
        info = cand_best.get(cid)
        if info is None:
            rows.append((run_id, "eew_magnitude", cid, t, "PENDING_LABEL", None, 0, None, None, as_of_ms, now_ms))
            continue
        _, st, eid = info
        if st == "DISCARDED":
            # Only finalize DISCARDED once validation window (120s) has elapsed as of as_of_ms
            if as_of_ms >= t + 120_000:
                rows.append((run_id, "eew_magnitude", cid, t, "DISCARDED", None, 0, t + 120_000, None, as_of_ms, now_ms))
            else:
                rows.append((run_id, "eew_magnitude", cid, t, "PENDING_LABEL", None, 0, t + 120_000, None, as_of_ms, now_ms))
        elif eid is not None and eid in catalog:
            ev = catalog[eid]
            ver = int(ev["version"])
            lstatus = "REVISED" if ver > 1 else "PRELIMINARY"
            rows.append((
                run_id,
                "eew_magnitude",
                cid,
                t,
                lstatus,
                float(ev["magnitude"]),
                ver,
                int(ev["available_ms"]),
                str(eid),
                as_of_ms,
                now_ms,
            ))
        elif st == "UNMATCHED" and as_of_ms >= t + DAY_MS:
            rows.append((run_id, "eew_magnitude", cid, t, "UNMATCHED", None, 0, t + DAY_MS, None, as_of_ms, now_ms))
        else:
            rows.append((run_id, "eew_magnitude", cid, t, "PENDING_LABEL", None, 0, t + DAY_MS, None, as_of_ms, now_ms))
    return rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--layer", choices=["live", "bounded"], default="live")
    ap.add_argument("--models", default="forecast_m3_7d,eew_magnitude")
    ap.add_argument("--catalog-csv", default="/app/data/catalog_feed.csv")
    ap.add_argument("--as-of", default="2020-01-15T00:00:00Z", help="Evaluation clock (ISO UTC)")
    ap.add_argument("--hdfs-base", default="hdfs://namenode:8020/seismic")
    ap.add_argument("--append", action="store_true", help="Append new eval_version rows instead of overwriting")
    args = ap.parse_args()

    as_of_ms = iso_ms(args.as_of)
    now_ms = int(time.time() * 1000)
    target_models = {m.strip() for m in args.models.split(",") if m.strip()}

    spark = (
        SparkSession.builder.appName(f"seismic-delayed-eval-{args.run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    fmt = "avro" if args.layer == "live" else "parquet"
    pred_path = f"{args.hdfs_base}/{args.layer}/predictions_avro"
    cand_path = f"{args.hdfs_base}/{args.layer}/candidates_avro"

    preds_df = (
        spark.read.format(fmt)
        .load(pred_path)
        .filter((F.col("run_id") == args.run_id) & (F.col("model_name").isin(*target_models)))
        .select("run_id", "model_name", "model_version", "entity_id", "event_ms", "prediction", "baseline", "alerted", "is_warmup")
        .cache()
    )

    cands_df = None
    if "eew_magnitude" in target_models:
        try:
            cands_df = spark.read.format(fmt).load(cand_path).filter(F.col("run_id") == args.run_id)
        except Exception:
            cands_df = None

    print(f"[DelayedEval] Loading catalog_feed.csv as of {args.as_of}...", flush=True)
    catalog, m3_by_cell = load_catalog_as_of(args.catalog_csv, as_of_ms)

    label_rows: List[tuple] = []
    if "forecast_m3_7d" in target_models:
        label_rows.extend(build_uc3_labels(preds_df, m3_by_cell, args.run_id, as_of_ms, now_ms))
    if "eew_magnitude" in target_models:
        label_rows.extend(build_uc4_labels(preds_df, cands_df, catalog, args.run_id, as_of_ms, now_ms))

    labels_df = spark.createDataFrame(label_rows, schema=LABELS_SCHEMA).cache()

    # ONE shared delayed-label join across both models (Section 4.5)
    joined = (
        preds_df.alias("p")
        .join(
            labels_df.alias("l"),
            on=["run_id", "model_name", "entity_id", "event_ms"],
            how="inner",
        )
        .filter(F.col("l.label_status") != F.lit("PENDING_LABEL"))
        .select(
            F.col("p.run_id"),
            F.col("p.model_name"),
            F.col("p.model_version"),
            F.col("p.entity_id"),
            F.col("p.event_ms"),
            F.col("l.label_version").alias("eval_version"),
            F.col("l.label_status"),
            F.col("p.prediction"),
            F.col("p.baseline"),
            F.col("p.alerted"),
            F.col("l.label_value"),
            F.when(
                (F.col("p.model_name") == "forecast_m3_7d") & F.col("l.label_value").isNotNull(),
                F.pow(F.col("p.prediction") - F.col("l.label_value"), 2),
            ).alias("squared_error"),
            F.when(
                (F.col("p.model_name") == "forecast_m3_7d")
                & F.col("l.label_value").isNotNull()
                & F.col("p.baseline").isNotNull(),
                F.pow(F.col("p.baseline") - F.col("l.label_value"), 2),
            ).alias("baseline_squared_error"),
            F.when(
                (F.col("p.model_name") == "eew_magnitude") & F.col("l.label_value").isNotNull(),
                F.abs(F.col("p.prediction") - F.col("l.label_value")),
            ).alias("abs_error"),
            F.when(
                (F.col("p.model_name") == "eew_magnitude"),
                F.coalesce(F.col("p.alerted"), F.lit(False))
                & (F.col("l.label_value") >= F.lit(4.0))
                & (F.col("l.label_status") != F.lit("DISCARDED")),
            ).alias("is_hit"),
            F.when(
                (F.col("p.model_name") == "eew_magnitude"),
                F.coalesce(F.col("p.alerted"), F.lit(False))
                & (F.col("l.label_value").isNull() | (F.col("l.label_value") < F.lit(4.0)) | (F.col("l.label_status") == F.lit("DISCARDED"))),
            ).alias("is_false_alarm"),
            F.col("l.as_of_ms"),
            F.lit(now_ms).cast("long").alias("evaluated_wall_ms"),
        )
        .cache()
    )

    write_mode = "append" if args.append else "overwrite"
    labels_out = f"{args.hdfs_base}/bounded/labels"
    eval_out = f"{args.hdfs_base}/bounded/evaluation"

    for mname in sorted(target_models):
        l_sub = labels_df.filter(F.col("model_name") == mname).drop("model_name")
        if l_sub.count() > 0:
            l_sub.coalesce(1).write.mode(write_mode).parquet(f"{labels_out}/model_name={mname}")
        e_sub = joined.filter(F.col("model_name") == mname).drop("model_name")
        if e_sub.count() > 0:
            e_sub.coalesce(1).write.mode(write_mode).parquet(f"{eval_out}/model_name={mname}")

    # Concise verification summary (strictly excluding PENDING_LABEL from score denominator)
    print(f"\n=== Delayed-Label Join Summary (run_id={args.run_id}, as_of={args.as_of}) ===", flush=True)
    for row in labels_df.groupBy("model_name", "label_status").count().orderBy("model_name", "label_status").collect():
        print(f"  [labels] {row['model_name']:16s} status={row['label_status']:14s} count={row['count']}", flush=True)

    if "forecast_m3_7d" in target_models:
        uc3_agg = (
            joined.filter((F.col("model_name") == "forecast_m3_7d") & F.col("squared_error").isNotNull())
            .withColumn("yr", F.year(F.to_timestamp(F.col("event_ms") / 1000.0)))
            .groupBy("model_version", "yr")
            .agg(
                F.count("*").alias("n_mature"),
                F.avg("squared_error").alias("brier"),
                F.avg("baseline_squared_error").alias("base_brier"),
            )
            .orderBy("model_version", "yr")
            .collect()
        )
        for r in uc3_agg:
            bss = 1.0 - r["brier"] / r["base_brier"] if r["base_brier"] else float("nan")
            print(
                f"  [UC3 eval] {r['model_version']}/{r['yr']}: n_mature={r['n_mature']} "
                f"brier={r['brier']:.5f} base={r['base_brier']:.5f} BSS={bss:+.4f}",
                flush=True,
            )

    if "eew_magnitude" in target_models:
        uc4_agg = (
            joined.filter(F.col("model_name") == "eew_magnitude")
            .groupBy("model_version", "label_status")
            .agg(
                F.count("*").alias("n"),
                F.avg("abs_error").alias("mae"),
                F.sum(F.col("is_hit").cast("int")).alias("hits"),
                F.sum(F.col("is_false_alarm").cast("int")).alias("false_alarms"),
            )
            .orderBy("model_version", "label_status")
            .collect()
        )
        for r in uc4_agg:
            mae_s = f"{r['mae']:.4f}" if r["mae"] is not None else "n/a"
            print(
                f"  [UC4 eval] {r['model_version']} status={r['label_status']:12s} n={r['n']} "
                f"mae={mae_s} hits={r['hits']} fa={r['false_alarms']}",
                flush=True,
            )

    preds_df.unpersist()
    labels_df.unpersist()
    joined.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
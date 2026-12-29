"""UC3 bounded training job (Spec v4 Section 4 & 4.5, Track A: Spark MLlib).

Replays 2000-2017 catalog_feed.csv through Uc3RegionalProfiler (strictly pre-2018):
  - Computes per-cell long-term daily M>=3 rate lambda and base-rate 1 - exp(-7*lambda)
  - Trains Spark MLlib LogisticRegression:
      v1 (reference): 8 raw spec features
      v2 (extended):  log1p-scaled features + cell base_rate
  - Saves unified JSON models (same schema as UC4) -> config/models/forecast_m3_7d_v1.json, v2.json
  - Writes HDFS training_sets & model_registry entries
"""
from __future__ import annotations

import argparse
import bisect
import csv
import json
import math
import os
import time
from datetime import datetime, timezone
from typing import Dict, List

import numpy as np
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession, types as T

from ml_platform import save_model, score_model
from uc3_core import DAY_MS, MIN_COUNT_MAG, RATE_RATIO_FLOOR, Uc3RegionalProfiler, cell_id, load_regions

TRAIN_START_MS = int(datetime(2001, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
VAL_SPLIT_MS = int(datetime(2016, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
# 14 days before CUTOFF_MS so every training slot satisfies label_cutoff = t + 14d <= 2018-01-01
TRAIN_END_MS = int(datetime(2017, 12, 17, tzinfo=timezone.utc).timestamp() * 1000)
CUTOFF_MS = int(datetime(2018, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)

V1_FEATURES = [
    "n_1d",
    "n_7d",
    "n_30d",
    "n_m3_30d",
    "max_mag_7d",
    "hours_since_m3",
    "rate_ratio_7d",
    "fault_km",
]
V2_FEATURES = [
    "log_n_1d",
    "log_n_7d",
    "log_n_30d",
    "log_n_m3_30d",
    "max_mag_7d",
    "log_hours_since_m3",
    "log_rate_ratio_7d",
    "log_fault_km",
    "base_rate",
]


def iso_ms(s: str) -> int:
    d = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


def enrich_uc3_features(
    row: dict,
    base_rate: float,
    cell_weekly_avg: Dict[str, float] | None = None,
) -> dict:
    """Shared feature map for v1 (raw) and v2 (log1p + base_rate)."""
    if cell_weekly_avg is not None:
        w_avg = float(cell_weekly_avg.get(row["region_cell"], 0.0))
        rr = float(row["n_7d"]) / max(w_avg, RATE_RATIO_FLOOR)
    else:
        rr = float(row["rate_ratio_7d"])
    return {
        "n_1d": float(row["n_1d"]),
        "n_7d": float(row["n_7d"]),
        "n_30d": float(row["n_30d"]),
        "n_m3_30d": float(row["n_m3_30d"]),
        "max_mag_7d": float(row["max_mag_7d"]),
        "hours_since_m3": float(row["hours_since_m3"]),
        "rate_ratio_7d": rr,
        "fault_km": float(row["fault_km"]),
        "log_n_1d": math.log1p(max(0.0, float(row["n_1d"]))),
        "log_n_7d": math.log1p(max(0.0, float(row["n_7d"]))),
        "log_n_30d": math.log1p(max(0.0, float(row["n_30d"]))),
        "log_n_m3_30d": math.log1p(max(0.0, float(row["n_m3_30d"]))),
        "log_hours_since_m3": math.log1p(max(0.0, float(row["hours_since_m3"]))),
        "log_rate_ratio_7d": math.log1p(max(0.0, rr)),
        "log_fault_km": math.log1p(max(0.0, float(row["fault_km"]))),
        "base_rate": float(base_rate),
    }


def build_pre_cutoff_events(
    catalog_csv: str,
    cutoff_ms: int,
) -> tuple[Dict[str, List[int]], Dict[str, List[int]]]:
    """Final M>=3 and M>=1.5 event origins per cell (strictly available_at < cutoff_ms)."""
    latest: Dict[str, tuple[int, int, float, str | None]] = {}
    with open(catalog_csv, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["is_slot_tick"] == "true":
                continue
            avail = iso_ms(r["available_at"])
            if avail >= cutoff_ms:
                break
            eid = r["event_id"]
            ver = int(r["version"])
            if eid not in latest or ver >= latest[eid][0]:
                o_ms = iso_ms(r["origin_time"])
                mag = float(r["magnitude"])
                c = cell_id(float(r["lat"]), float(r["lon"]))
                latest[eid] = (ver, o_ms, mag, c)

    m3_by_cell: Dict[str, List[int]] = {}
    m15_by_cell: Dict[str, List[int]] = {}
    for _, o_ms, mag, c in latest.values():
        if c is None or o_ms >= cutoff_ms:
            continue
        if mag >= MIN_COUNT_MAG:
            m15_by_cell.setdefault(c, []).append(o_ms)
        if mag >= 3.0:
            m3_by_cell.setdefault(c, []).append(o_ms)
    for arr in m3_by_cell.values():
        arr.sort()
    for arr in m15_by_cell.values():
        arr.sort()
    return m3_by_cell, m15_by_cell


def compute_weekly_averages(
    m15_by_cell: Dict[str, List[int]],
    regions: Dict[str, float],
    start_ms: int,
    end_ms: int,
) -> tuple[Dict[str, float], float]:
    """Long-term weekly average count of M>=1.5 events per cell in [start_ms, end_ms)."""
    n_weeks = max(1.0, (end_ms - start_ms) / float(7 * DAY_MS))
    total = 0
    avgs: Dict[str, float] = {}
    for c in regions.keys():
        arr = m15_by_cell.get(c, [])
        cnt = bisect.bisect_left(arr, end_ms) - bisect.bisect_left(arr, start_ms)
        total += cnt
        avgs[c] = cnt / n_weeks
    global_avg = total / (n_weeks * max(1, len(regions)))
    return avgs, global_avg


def compute_poisson_base_rates(
    m3_by_cell: Dict[str, List[int]],
    regions: Dict[str, dict],
    start_ms: int,
    end_ms: int,
) -> tuple[Dict[str, float], float]:
    """Spec v4 base-rate forecast: 1 - exp(-7 * lambda), lambda = daily M>=3 rate."""
    n_days = max(1.0, (end_ms - start_ms) / float(DAY_MS))
    total_m3 = 0
    rates: Dict[str, float] = {}
    for c in regions.keys():
        arr = m3_by_cell.get(c, [])
        cnt = bisect.bisect_left(arr, end_ms) - bisect.bisect_left(arr, start_ms)
        total_m3 += cnt
        lam = cnt / n_days
        rates[c] = 1.0 - math.exp(-7.0 * lam)
    global_lam = total_m3 / (n_days * max(1, len(regions)))
    global_rate = 1.0 - math.exp(-7.0 * global_lam)
    return rates, global_rate


def brier_metrics(y: np.ndarray, p: np.ndarray, b: np.ndarray) -> tuple[float, float, float]:
    bs = float(np.mean((p - y) ** 2))
    bs_base = float(np.mean((b - y) ** 2))
    bss = 1.0 - bs / bs_base if bs_base > 0 else 0.0
    return bs, bs_base, bss


def fit_mllib_logistic(df, feat_cols: List[str], model_version: str, reg_param: float) -> dict:
    va = VectorAssembler(inputCols=feat_cols, outputCol="features_vec")
    tr_vec = va.transform(df)
    lr = LogisticRegression(
        featuresCol="features_vec",
        labelCol="label",
        regParam=reg_param,
        elasticNetParam=0.0,
        standardization=True,
        maxIter=100,
    )
    fitted = lr.fit(tr_vec)
    return {
        "model_name": "forecast_m3_7d",
        "model_version": model_version,
        "type": "logistic",
        "feature_version": "v1" if model_version == "v1" else "v2",
        "features": list(feat_cols),
        "coefficients": [float(c) for c in fitted.coefficients],
        "intercept": float(fitted.intercept),
        "alert_threshold": 0.5,
        "trained_at_ms": int(time.time() * 1000),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--assets", default="/app/data")
    ap.add_argument("--out-models-dir", default="/app/config/models")
    ap.add_argument("--hdfs-base", default="hdfs://namenode:8020/seismic")
    args = ap.parse_args()

    catalog_csv = os.path.join(args.assets, "catalog_feed.csv")
    regions = load_regions(os.path.join(args.assets, "regions.geojson"))

    print("[UC3 Train] Building leak-free pre-2016 (holdout) & pre-2018 (prod) catalog stats...", flush=True)
    m3_pre2016, m15_pre2016 = build_pre_cutoff_events(catalog_csv, VAL_SPLIT_MS)
    m3_by_cell, m15_by_cell = build_pre_cutoff_events(catalog_csv, CUTOFF_MS)

    start_2000_ms = iso_ms("2000-01-01T00:00:00Z")
    holdout_rates, holdout_global = compute_poisson_base_rates(m3_pre2016, regions, start_2000_ms, VAL_SPLIT_MS)
    holdout_weekly, _ = compute_weekly_averages(m15_pre2016, regions, start_2000_ms, VAL_SPLIT_MS)

    full_rates, full_global = compute_poisson_base_rates(m3_by_cell, regions, start_2000_ms, CUTOFF_MS)
    full_weekly, full_global_weekly = compute_weekly_averages(m15_by_cell, regions, start_2000_ms, CUTOFF_MS)

    print("[UC3 Train] Replaying 2000-2017 catalog_feed.csv (mature daily samples 2001..2017-12-17)...", flush=True)
    prof = Uc3RegionalProfiler(regions, run_id="train", cell_weekly_avg=full_weekly)
    raw_rows: List[dict] = []
    labels: List[int] = []
    slot_times: List[int] = []

    with open(catalog_csv, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            t = iso_ms(r["available_at"])
            if t >= CUTOFF_MS:
                break
            if r["is_slot_tick"] == "true":
                if TRAIN_START_MS <= t <= TRAIN_END_MS and (t % DAY_MS == 0):
                    for row in prof.emit_slot(t):
                        arr = m3_by_cell.get(row["region_cell"])
                        if arr:
                            i0 = bisect.bisect_right(arr, t)
                            i1 = bisect.bisect_right(arr, t + 7 * DAY_MS)
                            y = 1 if i1 > i0 else 0
                        else:
                            y = 0
                        raw_rows.append(row)
                        labels.append(y)
                        slot_times.append(t)
            else:
                prof.process_publication({
                    "event_id": r["event_id"],
                    "version": int(r["version"]),
                    "available_at_ms": t,
                    "origin_ms": iso_ms(r["origin_time"]),
                    "lat": float(r["lat"]),
                    "lon": float(r["lon"]),
                    "depth_km": float(r["depth_km"]),
                    "magnitude": float(r["magnitude"]),
                    "mag_type": r["mag_type"],
                })

    y_all = np.asarray(labels, dtype=np.int32)
    t_all = np.asarray(slot_times, dtype=np.int64)
    print(f"[UC3 Train] Samples={len(y_all):,} | Positives={int(y_all.sum()):,} ({y_all.mean():.4f})", flush=True)

    spark = (
        SparkSession.builder.appName("seismic-uc3-train-mllib")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    all_cols = list(dict.fromkeys(V1_FEATURES + V2_FEATURES))
    schema = T.StructType(
        [T.StructField("slot_ms", T.LongType(), False), T.StructField("label", T.DoubleType(), False)]
        + [T.StructField(c, T.DoubleType(), False) for c in all_cols]
    )

    # 1. Leak-free temporal holdout check (2001-2015 -> 2016-2017 using strictly pre-2016 rates)
    tr_enriched = []
    for row, y, ts in zip(raw_rows, labels, slot_times):
        if ts < VAL_SPLIT_MS:
            br = holdout_rates.get(row["region_cell"], holdout_global)
            fm = enrich_uc3_features(row, br, cell_weekly_avg=holdout_weekly)
            tr_enriched.append((int(ts), float(y), *[fm[c] for c in all_cols]))

    tr_df = spark.createDataFrame(tr_enriched, schema=schema).cache()
    v1_val = fit_mllib_logistic(tr_df, V1_FEATURES, "v1", reg_param=0.01)
    v2_val = fit_mllib_logistic(tr_df, V2_FEATURES, "v2", reg_param=0.01)
    tr_df.unpersist()

    va_idx = np.flatnonzero(t_all >= VAL_SPLIT_MS)
    va_y = y_all[va_idx]
    va_base = np.asarray([holdout_rates.get(raw_rows[i]["region_cell"], holdout_global) for i in va_idx])
    va_p1 = np.asarray([
        score_model(
            v1_val,
            enrich_uc3_features(
                raw_rows[i],
                holdout_rates.get(raw_rows[i]["region_cell"], holdout_global),
                cell_weekly_avg=holdout_weekly,
            ),
        )
        for i in va_idx
    ])
    va_p2 = np.asarray([
        score_model(
            v2_val,
            enrich_uc3_features(
                raw_rows[i],
                holdout_rates.get(raw_rows[i]["region_cell"], holdout_global),
                cell_weekly_avg=holdout_weekly,
            ),
        )
        for i in va_idx
    ])

    bs1, bsb, bss1 = brier_metrics(va_y, va_p1, va_base)
    bs2, _, bss2 = brier_metrics(va_y, va_p2, va_base)
    print(
        f"[UC3 Holdout 2016-2017] base_brier={bsb:.5f} | "
        f"v1_brier={bs1:.5f} (BSS={bss1:+.4f}) | "
        f"v2_brier={bs2:.5f} (BSS={bss2:+.4f})",
        flush=True,
    )

    # 2. Final refit on full pre-2018 window (2001..2017-12-17, strictly pre-2018 rates)
    full_enriched = []
    for row, y, ts in zip(raw_rows, labels, slot_times):
        br = full_rates.get(row["region_cell"], full_global)
        fm = enrich_uc3_features(row, br, cell_weekly_avg=full_weekly)
        full_enriched.append((int(ts), float(y), *[fm[c] for c in all_cols]))

    full_df = spark.createDataFrame(full_enriched, schema=schema).cache()
    v1_prod = fit_mllib_logistic(full_df, V1_FEATURES, "v1", reg_param=0.01)
    v1_prod["cell_base_rate"] = full_rates
    v1_prod["global_base_rate"] = full_global
    v1_prod["cell_weekly_avg"] = full_weekly
    v1_prod["global_weekly_avg"] = full_global_weekly
    v1_prod["train_years"] = "2001-2017"

    v2_prod = fit_mllib_logistic(full_df, V2_FEATURES, "v2", reg_param=0.01)
    v2_prod["cell_base_rate"] = full_rates
    v2_prod["global_base_rate"] = full_global
    v2_prod["cell_weekly_avg"] = full_weekly
    v2_prod["global_weekly_avg"] = full_global_weekly
    v2_prod["train_years"] = "2001-2017"

    p1 = os.path.join(args.out_models_dir, "forecast_m3_7d_v1.json")
    p2 = os.path.join(args.out_models_dir, "forecast_m3_7d_v2.json")
    save_model(v1_prod, p1)
    save_model(v2_prod, p2)
    print(f"[UC3 Train] Saved unified JSON models -> {p1}, {p2}", flush=True)

    # 3. Write HDFS training_sets & model_registry
    full_df.coalesce(1).write.mode("overwrite").parquet(f"{args.hdfs_base}/bounded/training_sets/model_name=forecast_m3_7d")
    skip_keys = {"cell_base_rate", "cell_weekly_avg"}
    reg_rows = [
        ("forecast_m3_7d", "v1", "logistic", "v1", json.dumps({k: v for k, v in v1_prod.items() if k not in skip_keys}), float(bss1), v1_prod["trained_at_ms"]),
        ("forecast_m3_7d", "v2", "logistic", "v2", json.dumps({k: v for k, v in v2_prod.items() if k not in skip_keys}), float(bss2), v2_prod["trained_at_ms"]),
    ]
    reg_schema = T.StructType([
        T.StructField("model_name", T.StringType(), False),
        T.StructField("model_version", T.StringType(), False),
        T.StructField("model_type", T.StringType(), False),
        T.StructField("feature_version", T.StringType(), False),
        T.StructField("model_json", T.StringType(), False),
        T.StructField("val_metric", T.DoubleType(), False),
        T.StructField("trained_at_ms", T.LongType(), False),
    ])
    spark.createDataFrame(reg_rows, schema=reg_schema).coalesce(1).write.mode("overwrite").parquet(
        f"{args.hdfs_base}/model_registry/model_name=forecast_m3_7d"
    )
    print("[UC3 Train] Wrote training set & model_registry to HDFS.", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
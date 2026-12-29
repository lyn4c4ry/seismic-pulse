"""UC4 bounded training job (Spec v4 Section 4 & 4.5, Track A: Spark MLlib).

Replays each pre-2019 event in data/training_windows/index.csv through the exact
same Uc1ChannelEngine + Uc2AssociatorEngine code (rules_v1.json):
  - Confirms P-wave trigger timing against picks (+/- 1 s, ground truth only)
  - Extracts PRELIMINARY (3rd-station) features:
      v1 (reference): mean_log10_pd, mean_tauc, mean_log_dist
      v2 (extended):  mean_log10_pd, mean_tauc, mean_log_dist, max_log10_pd, dt_02_s
  - Reports excluded events by magnitude band and station count
  - Splits by time: train 2010-2017 -> validate 2018 (strictly pre-2019)
  - Fits Spark MLlib LinearRegression and saves unified JSON artifacts + HDFS training set.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
import time
from datetime import datetime, timezone
from collections import Counter, defaultdict
from typing import Dict, List, Optional, Tuple

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession, types as T

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if "/app/seismohelpers" in sys.path or os.path.exists("/app/seismohelpers"):
    sys.path.insert(0, "/app/seismohelpers")
else:
    sys.path.insert(0, os.path.join(ROOT, "seismohelpers", "python"))

from seismohelpers import distance_km, miniseed_to_chunks  # noqa: E402
from ml_platform import save_model, score_model  # noqa: E402
from uc1_core import Uc1ChannelEngine  # noqa: E402
from uc2_core import Uc2AssociatorEngine  # noqa: E402

V1_FEATURES = ["mean_log10_pd", "mean_tauc", "mean_log_dist"]
V2_FEATURES = ["mean_log10_pd", "mean_tauc", "mean_log_dist", "max_log10_pd", "dt_02_s"]


def load_stations(path: str) -> Dict[str, dict]:
    out = {}
    with open(path, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            out[r["seed_id"]] = {
                "lat": float(r["lat"]),
                "lon": float(r["lon"]),
                "sensitivity": float(r["sensitivity_counts_per_m_s"]),
            }
    return out

def row_year(r: dict) -> int:
    if r.get("origin_ms"):
        return datetime.fromtimestamp(int(r["origin_ms"]) / 1000.0, tz=timezone.utc).year
    parts = r.get("path", "").split("/")
    if len(parts) > 1 and parts[1].isdigit():
        return int(parts[1])
    return 0

def compute_uc4_features(tri_obs: List[dict], stations: Dict[str, dict]) -> dict:
    """Exact spec v4 UC4 features from first 3 stations in trigger order."""
    obs = tri_obs[:3]
    log_pds = [math.log10(max(1e-12, float(o["pd_m"]))) for o in obs]
    taucs = [float(o["tauc_s"]) for o in obs]

    s0 = stations[obs[0]["seed_id"]]
    log_dists = []
    for o in obs[1:3]:
        sk = stations[o["seed_id"]]
        d_km = distance_km(s0["lat"], s0["lon"], sk["lat"], sk["lon"])
        log_dists.append(math.log10(1.0 + d_km))

    dt_02_s = max(0.0, (int(obs[2]["trigger_event_ms"]) - int(obs[0]["trigger_event_ms"])) / 1000.0)
    return {
        "mean_log10_pd": sum(log_pds) / len(log_pds),
        "mean_tauc": sum(taucs) / len(taucs),
        "mean_log_dist": sum(log_dists) / len(log_dists) if log_dists else 0.0,
        "max_log10_pd": max(log_pds),
        "dt_02_s": min(20.0, dt_02_s),
    }


def mag_band(m: float) -> str:
    if m < 3.0:
        return "2.5-3.0"
    if m < 3.5:
        return "3.0-3.5"
    if m < 4.0:
        return "3.5-4.0"
    return "4.0+"


def replay_event_through_uc1_uc2(
    eid: str,
    rows: List[dict],
    data_dir: str,
    stations: Dict[str, dict],
    rules_cfg: dict,
) -> Tuple[Optional[dict], str]:
    """Run one historical event's miniSEED traces through UC1 + UC2."""
    uc1_cfg = rules_cfg["uc1"]
    uc2_cfg = rules_cfg["uc2"]
    sta_latlon = {k: (v["lat"], v["lon"]) for k, v in stations.items()}

    all_trigs: List[dict] = []
    eew_by_tid: Dict[str, dict] = {}
    pick_by_sta: Dict[str, int] = {}

    valid_traces = [r for r in rows if r["status"] == "ok" and r["seed_id"] in stations]
    if len(valid_traces) < uc2_cfg["preliminary_stations"]:
        return None, "lt3_ok_traces"

    for r in valid_traces:
        sid = r["seed_id"]
        pick_by_sta[sid] = int(r["pick_ms"])
        mseed_path = os.path.join(data_dir, r["path"])
        if not os.path.exists(mseed_path):
            continue
        eng1 = Uc1ChannelEngine(
            seed_id=sid,
            sensitivity=stations[sid]["sensitivity"],
            lateness_ms=uc1_cfg["allowed_lateness_ms"],
            on_threshold=uc1_cfg["trigger_on"],
            off_threshold=uc1_cfg["trigger_off"],
            gap_reset_ms=uc1_cfg["gap_reset_ms"],
            eew_window_s=uc1_cfg["eew_window_s"],
            run_id=f"train_uc4_{eid}",
        )
        try:
            for ch in miniseed_to_chunks(mseed_path):
                tr, _ = eng1.process_chunk_arrival(ch)
                all_trigs.extend(t for t in tr if t["kind"] == "TRIGGER_ON")
            tr_end, _ = eng1.flush_all()
            all_trigs.extend(t for t in tr_end if t["kind"] == "TRIGGER_ON")
            for ef in eng1.drain_eew_features():
                eew_by_tid[ef["trigger_id"]] = ef
        except Exception:
            continue

    if len(all_trigs) < uc2_cfg["preliminary_stations"]:
        return None, "lt3_triggers"

    # Confirm P-wave triggers within +/- 1 s of official pick (ground truth check only)
    confirmed_trigs = [
        t for t in all_trigs
        if t["seed_id"] in pick_by_sta
        and abs(int(t["trigger_event_ms"]) - pick_by_sta[t["seed_id"]]) <= 1000
    ]
    if len({t["seed_id"] for t in confirmed_trigs}) < uc2_cfg["preliminary_stations"]:
        return None, "lt3_pick_confirmed_triggers"

    confirmed_trigs.sort(key=lambda t: (int(t["trigger_event_ms"]), t["seed_id"]))

    eng2 = Uc2AssociatorEngine(
        sta_latlon,
        run_id=f"train_uc4_{eid}",
        assoc_window_ms=uc2_cfg["assoc_window_ms"],
        assoc_close_grace_ms=uc2_cfg["assoc_close_grace_ms"],
        max_assoc_dist_km=uc2_cfg["max_assoc_dist_km"],
        preliminary_stations=uc2_cfg["preliminary_stations"],
        confirmed_stations=uc2_cfg["confirmed_stations"],
        match_max_dt_ms=uc2_cfg["match_max_dt_ms"],
        match_max_dist_km=uc2_cfg["match_max_dist_km"],
        revision_rematch_window_ms=uc2_cfg["revision_rematch_window_ms"],
        validation_timeout_ms=uc2_cfg["unmatched_timeout_ms"],
    )

    trig_by_sta: Dict[str, dict] = {}
    prelim_rec: Optional[dict] = None
    for t in confirmed_trigs:
        if t["seed_id"] not in trig_by_sta:
            trig_by_sta[t["seed_id"]] = t
        evs = eng2.process_trigger(t)
        for ev in evs:
            if ev["state"] == "PRELIMINARY" and prelim_rec is None:
                prelim_rec = ev
                break
        if prelim_rec is not None:
            break

    if prelim_rec is None:
        return None, "no_preliminary_candidate"

    tri_obs = []
    for sid in prelim_rec["stations"][:3]:
        t = trig_by_sta.get(sid)
        ef = eew_by_tid.get(t["trigger_id"]) if t else None
        if ef is None:
            return None, "incomplete_3s_window"
        tri_obs.append(ef)

    feats = compute_uc4_features(tri_obs, stations)
    r0 = valid_traces[0]
    feats.update({
        "event_id": eid,
        "candidate_id": prelim_rec["candidate_id"],
        "year": row_year(r0),
        "magnitude": float(r0["magnitude"]),
        "n_ok_traces": len(valid_traces),
        "first_station": prelim_rec["stations"][0],
    })
    return feats, "ok"


def fit_mllib_linear(spark: SparkSession, train_df, feat_cols: List[str], model_version: str, reg_param: float) -> dict:
    va = VectorAssembler(inputCols=feat_cols, outputCol="features_vec")
    tr_vec = va.transform(train_df)
    lr = LinearRegression(
        featuresCol="features_vec",
        labelCol="magnitude",
        regParam=reg_param,
        elasticNetParam=0.0,
        standardization=True,
    )
    fitted = lr.fit(tr_vec)
    return {
        "model_name": "eew_magnitude",
        "model_version": model_version,
        "type": "linear",
        "feature_version": "v1" if model_version == "v1" else "v2",
        "features": list(feat_cols),
        "coefficients": [float(c) for c in fitted.coefficients],
        "intercept": float(fitted.intercept),
        "alert_threshold": 4.0,
        "trained_at_ms": int(time.time() * 1000),
    }


def eval_rows(model: dict, rows: List[dict]) -> dict:
    errs, hits, misses, fa = [], 0, 0, 0
    for r in rows:
        pred = score_model(model, r)
        y = float(r["magnitude"])
        errs.append(abs(pred - y))
        alerted = pred >= float(model["alert_threshold"])
        if y >= 4.0 and alerted:
            hits += 1
        elif y >= 4.0 and not alerted:
            misses += 1
        elif y < 4.0 and alerted:
            fa += 1
    mae = sum(errs) / len(errs) if errs else float("nan")
    return {"n": len(rows), "mae": round(mae, 4), "hits": hits, "misses": misses, "false_alarms": fa}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="/app/data")
    ap.add_argument("--rules-config", default="/app/config/rules_v1.json")
    ap.add_argument("--out-models-dir", default="/app/config/models")
    ap.add_argument("--hdfs-base", default="hdfs://namenode:8020/seismic")
    args = ap.parse_args()

    with open(args.rules_config, encoding="utf-8") as f:
        rules_cfg = json.load(f)
    stations = load_stations(os.path.join(args.data_dir, "stations.csv"))

    by_event: Dict[str, List[dict]] = defaultdict(list)
    with open(os.path.join(args.data_dir, "training_windows", "index.csv"), encoding="utf-8") as f:
        for r in csv.DictReader(f):
            yr = row_year(r)
            if yr >= 2019:
                continue  # strict pre-2019 leak guard
            by_event[r["event_id"]].append(r)

    dataset: List[dict] = []
    excl_reason = Counter()
    excl_by_mag = Counter()
    excl_by_sta = Counter()

    t_start = time.time()
    for eid, erows in sorted(by_event.items()):
        rec, reason = replay_event_through_uc1_uc2(eid, erows, args.data_dir, stations, rules_cfg)
        if rec is not None:
            dataset.append(rec)
        else:
            excl_reason[reason] += 1
            excl_by_mag[mag_band(float(erows[0]["magnitude"]))] += 1
            n_ok = sum(1 for r in erows if r["status"] == "ok")
            excl_by_sta["<3 ok" if n_ok < 3 else ("3-5 ok" if n_ok <= 5 else "6+ ok")] += 1

    print(
        f"[UC4 Train] Replayed {len(by_event)} events in {time.time() - t_start:.1f}s -> "
        f"included={len(dataset)}, excluded={len(by_event) - len(dataset)}",
        flush=True,
    )
    print(f"  Excluded by reason:   {dict(excl_reason)}", flush=True)
    print(f"  Excluded by mag band: {dict(sorted(excl_by_mag.items()))}", flush=True)
    print(f"  Excluded by stations: {dict(excl_by_sta)}", flush=True)

    train_rows = [r for r in dataset if r["year"] <= 2017]
    val_rows = [r for r in dataset if r["year"] == 2018]
    print(
        f"  Split: train (2010-2017)={len(train_rows)} (M>=4: {sum(r['magnitude']>=4.0 for r in train_rows)}), "
        f"val (2018)={len(val_rows)} (M>=4: {sum(r['magnitude']>=4.0 for r in val_rows)})",
        flush=True,
    )

    spark = (
        SparkSession.builder.appName("seismic-uc4-train-mllib")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = T.StructType([
        T.StructField("event_id", T.StringType(), False),
        T.StructField("candidate_id", T.StringType(), False),
        T.StructField("year", T.IntegerType(), False),
        T.StructField("magnitude", T.DoubleType(), False),
        T.StructField("n_ok_traces", T.IntegerType(), False),
        T.StructField("first_station", T.StringType(), False),
        T.StructField("mean_log10_pd", T.DoubleType(), False),
        T.StructField("mean_tauc", T.DoubleType(), False),
        T.StructField("mean_log_dist", T.DoubleType(), False),
        T.StructField("max_log10_pd", T.DoubleType(), False),
        T.StructField("dt_02_s", T.DoubleType(), False),
    ])
    full_df = spark.createDataFrame(dataset, schema=schema)
    tr_df = full_df.filter("year <= 2017")

    # 1. Fit & evaluate on 2010-2017 -> 2018
    v1_val = fit_mllib_linear(spark, tr_df, V1_FEATURES, "v1", reg_param=0.05)
    v2_val = fit_mllib_linear(spark, tr_df, V2_FEATURES, "v2", reg_param=0.10)
    v1_metrics = eval_rows(v1_val, val_rows)
    v2_metrics = eval_rows(v2_val, val_rows)
    print(f"\n=== 2018 Validation (trained on 2010-2017) ===", flush=True)
    print(f"  v1 (reference): {v1_metrics}  coef={v1_val['coefficients']}  intercept={v1_val['intercept']:.4f}", flush=True)
    print(f"  v2 (extended):  {v2_metrics}  coef={v2_val['coefficients']}  intercept={v2_val['intercept']:.4f}", flush=True)

    # 2. Refit production artifacts on full pre-2019 (2010-2018)
    v1_prod = fit_mllib_linear(spark, full_df, V1_FEATURES, "v1", reg_param=0.05)
    v1_prod["val_2018_mae"] = v1_metrics["mae"]
    v1_prod["train_years"] = "2010-2018"
    v2_prod = fit_mllib_linear(spark, full_df, V2_FEATURES, "v2", reg_param=0.10)
    v2_prod["val_2018_mae"] = v2_metrics["mae"]
    v2_prod["train_years"] = "2010-2018"

    p1 = os.path.join(args.out_models_dir, "eew_magnitude_v1.json")
    p2 = os.path.join(args.out_models_dir, "eew_magnitude_v2.json")
    save_model(v1_prod, p1)
    save_model(v2_prod, p2)
    print(f"\nSaved unified JSON models -> {p1}, {p2}", flush=True)

    # 3. Write training set & model_registry entries to HDFS
    full_df.coalesce(1).write.mode("overwrite").parquet(f"{args.hdfs_base}/bounded/training_sets/model_name=eew_magnitude")

    reg_rows = [
        ("eew_magnitude", "v1", "linear", "v1", json.dumps(v1_prod), float(v1_metrics["mae"]), v1_prod["trained_at_ms"]),
        ("eew_magnitude", "v2", "linear", "v2", json.dumps(v2_prod), float(v2_metrics["mae"]), v2_prod["trained_at_ms"]),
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
        f"{args.hdfs_base}/model_registry/model_name=eew_magnitude"
    )
    print("[UC4 Train] Wrote training set & model_registry to HDFS.", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
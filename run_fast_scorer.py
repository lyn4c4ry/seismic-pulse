import json, os, shutil, sys
from bisect import bisect_left, bisect_right
from datetime import datetime, timezone
import fastavro, pyarrow.parquet as pq

sys.path.insert(0, os.path.abspath("scorer"))
import scorer

targets = ["exp5b_m64_s1", "exp5b_m71_s1", "exp1_14d_live"]
other_prefixes = [
    "dev_uc3_json", "exp1_live_v1", "exp1_14d_live", "exp1_14d_bounded",
    "exp2_", "exp3_", "exp4_", "exp5_14d_", "exp5b_m64_s1", "exp5b_m71_s1"
]

def ensure_tmp():
    base_tmp = "_score_tmp"
    if all(os.path.exists(os.path.join(base_tmp, t)) for t in targets):
        return
    if os.path.exists(base_tmp):
        shutil.rmtree(base_tmp)
    def copy_file(src, rid):
        rel = os.path.relpath(src, "export_official")
        dst = os.path.join(base_tmp, rid, rel)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy2(src, dst)
    for root, _, files in os.walk("export_official"):
        for fn in files:
            if not (fn.endswith(".avro") or fn.endswith(".parquet")):
                continue
            p = os.path.join(root, fn)
            rel = os.path.relpath(p, "export_official")
            if "experiment_runs" in rel.split(os.sep):
                for t in targets:
                    copy_file(p, t)
                continue
            matched = [t for t in targets if t in rel]
            if matched:
                for t in matched:
                    copy_file(p, t)
                continue
            if any(pref in rel for pref in other_prefixes):
                continue
            rids = set()
            try:
                if fn.endswith(".parquet"):
                    rids = set(pq.read_table(p, columns=["run_id"])["run_id"].to_pylist())
                else:
                    with open(p, "rb") as fh:
                        r = next(fastavro.reader(fh), None)
                        if r and "run_id" in r:
                            rids.add(r["run_id"])
            except Exception:
                pass
            for t in targets:
                if t in rids:
                    copy_file(p, t)

def load_json_any(path):
    raw = open(path, "rb").read()
    enc = "utf-16" if raw.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
    return json.loads(raw.decode(enc))

def fast_uc1(export, assets, run, t0, t1):
    trig = [r for r in scorer.load(export, "triggers_avro", run) if r["kind"] == "TRIGGER_ON" and t0 <= r["trigger_event_ms"] < t1]
    have = {(r["seed_id"], r["date"]) for r in scorer.read_csv(os.path.join(assets, "manifest.csv")) if r["status"] != "missing"}
    picks = [r for r in scorer.read_csv(os.path.join(assets, "picks_2019-07-04_17.csv"))
             if r["phase"] == "P" and r["seed_id"].endswith("HHZ") and t0 <= int(r["pick_ms"]) < t1]
    picks = [p for p in picks if (p["seed_id"], datetime.fromtimestamp(int(p["pick_ms"]) / 1000, tz=timezone.utc).date().isoformat()) in have]
    seeds = {t["seed_id"] for t in trig}
    picks = [p for p in picks if p["seed_id"] in seeds] if seeds else picks
    out = {"triggers": len(trig), "picks": len(picks)}
    matched, delays = 0, []
    by, pby = {}, {}
    for t in trig:
        by.setdefault(t["seed_id"], []).append(t["trigger_event_ms"])
    for p in picks:
        pby.setdefault(p["seed_id"], []).append(int(p["pick_ms"]))
    for seed, ts in by.items():
        ts.sort()
        pk = sorted(pby.get(seed, []))
        pairs = []
        for t in ts:
            lo = bisect_left(pk, t - 2000)
            hi = bisect_right(pk, t + 2000)
            for p in pk[lo:hi]:
                pairs.append((abs(t - p), t, p))
        pairs.sort()
        ut, up = set(), set()
        for d, t, p in pairs:
            if t not in ut and p not in up:
                ut.add(t); up.add(p); matched += 1; delays.append(t - p)
    out.update({"matched": matched, "precision": matched / len(trig) if trig else None,
                "recall": matched / len(picks) if picks else None,
                "trigger_minus_pick_ms": {"median": scorer.pct(delays, 0.5), "p95": scorer.pct(delays, 0.95)}})
    return out

def fast_official_matches(cands, catalog, sta):
    pairs = []
    evs = sorted(catalog.values(), key=lambda e: e["origin_ms"])
    ev_times = [e["origin_ms"] for e in evs]
    for c in cands.values():
        if c["state"] == "DISCARDED" or not c["stations"]:
            continue
        s = sta.get(c["stations"][0])
        if not s:
            continue
        t = c["first_trigger_event_ms"]
        lo = bisect_left(ev_times, t - 30_000)
        hi = bisect_right(ev_times, t)
        for e in evs[lo:hi]:
            dt = t - e["origin_ms"]
            d = scorer.distance_km(s[0], s[1], e["lat"], e["lon"])
            if d <= 150:
                pairs.append((dt / 30_000 + d / 150, e["event_id"], c["candidate_id"]))
    pairs.sort()
    ue, uc, m = set(), set(), {}
    for score, e, c in pairs:
        if e not in ue and c not in uc:
            ue.add(e); uc.add(c); m[c] = e
    return m

scorer.uc1 = fast_uc1
scorer.official_matches = fast_official_matches

def score_run(export_dir, run_id, ucs, start, end):
    t0, t1 = scorer.ms(start), scorer.ms(end)
    catalog = scorer.final_catalog("data")
    sta = scorer.stations("data")
    res = {"run_id": run_id, "window": [start, end], "scorer_version": "1.0.0"}
    if 1 in ucs:
        res["uc1"] = scorer.uc1(export_dir, "data", run_id, t0, t1)
        res["station_health"] = scorer.health(export_dir, run_id)
    cands, m = {}, {}
    if ucs & {2, 4}:
        res["uc2"], cands, m = scorer.uc2(export_dir, "data", run_id, t0, t1, catalog, sta)
    if 3 in ucs:
        res["uc3"] = scorer.uc3(export_dir, "data", run_id, catalog)
    if 4 in ucs:
        res["uc4"] = scorer.uc4(export_dir, "data", run_id, t0, t1, catalog, cands, m)
    return res

ensure_tmp()

# 1. Birebir esitlik dogrulamasi + UTF-8'e cevirme
for rid, st, en in [
    ("exp5b_m64_s1", "2019-07-04T17:00:00Z", "2019-07-04T18:00:00Z"),
    ("exp5b_m71_s1", "2019-07-06T02:45:00Z", "2019-07-06T03:45:00Z"),
]:
    fast_res = json.loads(json.dumps(score_run(f"_score_tmp/{rid}", rid, {1, 2, 4}, st, en), default=str))
    orig_res = load_json_any(f"reports/score_{rid}.json")
    assert fast_res == orig_res, f"MISMATCH on {rid}!"
    with open(f"reports/score_{rid}.json", "w", encoding="utf-8") as fh:
        json.dump(fast_res, fh, indent=1)
        fh.write("\n")
    print(f"[DOGRULANDI] {rid}: orijinal scorer.py ile BIT-BIT AYNI (UTF-8 kaydedildi)")

# 2. 14 gunluk exp1_14d_live (UC 1,2,3,4)
res14 = score_run("_score_tmp/exp1_14d_live", "exp1_14d_live", {1, 2, 3, 4},
                  "2019-07-04T00:00:00Z", "2019-07-18T00:00:00Z")
with open("reports/score_exp1_14d_live.json", "w", encoding="utf-8") as fh:
    json.dump(res14, fh, indent=1, default=str)
    fh.write("\n")
print("\n=== score_exp1_14d_live.json ===")
print(json.dumps(res14, indent=1, default=str))

shutil.rmtree("_score_tmp", ignore_errors=True)
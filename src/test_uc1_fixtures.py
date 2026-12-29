"""Verify Uc1ChannelEngine against all 5 ordering fixtures (L=1s and L=5s)."""
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ROOT, "src"))

from uc1_core import Uc1ChannelEngine  # noqa: E402

with open(os.path.join(ROOT, "fixtures", "ordering_expected.json"), encoding="utf-8") as f:
    EXPECTED = json.load(f)

SENS = EXPECTED["sensitivity"]
CASES = [
    (name, lat_label, int(lat_label.split("=")[1].rstrip("s")) * 1000, exp)
    for name, by_lat in EXPECTED["cases"].items()
    for lat_label, exp in by_lat.items()
]


@pytest.mark.parametrize("case_name,lat_label,lat_ms,exp", CASES)
def test_ordering_fixture(case_name, lat_label, lat_ms, exp):
    path = os.path.join(ROOT, "fixtures", f"ordering_{case_name}.jsonl")
    eng = Uc1ChannelEngine(
        seed_id="CI.CLC..HHZ",
        sensitivity=SENS,
        lateness_ms=lat_ms,
        run_id=f"fx_{case_name}_{lat_label}",
    )
    all_trigs = []
    all_health = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            rec = json.loads(line)
            if rec.get("type") == "heartbeat":
                tr, hl = eng.process_heartbeat(rec["event_ms"])
            else:
                tr, hl = eng.process_chunk_arrival(rec)
            all_trigs.extend(tr)
            all_health.extend(hl)
    tr, hl = eng.flush_all()
    all_trigs.extend(tr)
    all_health.extend(hl)

    got_trigs = [{"kind": t["kind"], "time_ms": t["trigger_event_ms"]} for t in all_trigs]
    assert got_trigs == exp["triggers"], f"{case_name} {lat_label} triggers mismatch"
    assert eng.duplicates == exp["duplicates"], f"{case_name} {lat_label} duplicates mismatch"
    assert eng.too_late == exp["too_late"], f"{case_name} {lat_label} too_late mismatch"
    assert eng.resets == exp["resets"], f"{case_name} {lat_label} resets mismatch"
    assert sum(h["duplicates"] for h in all_health) == exp["duplicates"]
    assert sum(h["chunks_too_late"] for h in all_health) == exp["too_late"]


def test_partition_local_heartbeats_isolate_multi_day_skew():
    """Verify two stations on different partitions with a 5-day skew lose 0 chunks."""
    t0 = 1_562_198_400_000  # 2019-07-04T00:00:00Z
    five_days_ms = 5 * 86_400_000

    eng_fast = Uc1ChannelEngine("CI.FUR..HHZ", sensitivity=SENS, lateness_ms=1000, run_id="skew")
    eng_slow = Uc1ChannelEngine("CI.CLC..HHZ", sensitivity=SENS, lateness_ms=1000, run_id="skew")

    # Fast partition races 5 days ahead
    fast_hl = []
    for sec in range(0, 62, 2):
        _, h = eng_fast.process_chunk_arrival({
            "seed_id": "CI.FUR..HHZ",
            "start_event_ms": t0 + five_days_ms + sec * 1000,
            "sampling_rate": 100.0,
            "samples": [0] * 200,
        })
        fast_hl.extend(h)
    _, h = eng_fast.process_heartbeat(t0 + five_days_ms + 65_000)
    fast_hl.extend(h)

    # Slow partition is still at Day 0; its own heartbeats flush it with 0 drops and 0 too_late
    slow_hl = []
    for sec in range(0, 60, 2):
        _, h = eng_slow.process_chunk_arrival({
            "seed_id": "CI.CLC..HHZ",
            "start_event_ms": t0 + sec * 1000,
            "sampling_rate": 100.0,
            "samples": [0] * 200,
        })
        slow_hl.extend(h)
    # Station goes silent; partition-local heartbeat flushes its buffered chunks & minute bucket
    _, h = eng_slow.process_heartbeat(t0 + 65_000)
    slow_hl.extend(h)

    assert len(fast_hl) >= 1 and fast_hl[0]["chunks"] == 30
    assert len(slow_hl) == 1 and slow_hl[0]["chunks"] == 30
    assert eng_slow.too_late == 0 and slow_hl[0]["chunks_too_late"] == 0 and slow_hl[0]["gap_seconds"] == 0.0


def test_minute_boundary_1sample_chunk_no_duplicate_health_row():
    """Verify .998s 1-sample chunk (ending at :00.008) is merged into its minute without splitting health."""
    t0 = 1_562_212_620_000  # exact minute start
    eng = Uc1ChannelEngine("CI.CGO..HHZ", sensitivity=SENS, lateness_ms=1000, run_id="min_split")
    hl = []
    # Simulate 30 pairs of (199-sample @ :xx.008, 1-sample @ :xx.998) + 1s heartbeats
    for sec in range(0, 60, 2):
        _, h = eng.process_chunk_arrival({
            "seed_id": "CI.CGO..HHZ",
            "start_event_ms": t0 + sec * 1000 + 8,
            "sampling_rate": 100.0,
            "samples": [0] * 199,
        })
        hl.extend(h)
        _, h = eng.process_heartbeat(t0 + (sec + 1) * 1000)
        hl.extend(h)
        _, h = eng.process_chunk_arrival({
            "seed_id": "CI.CGO..HHZ",
            "start_event_ms": t0 + (sec + 1) * 1000 + 998,
            "sampling_rate": 100.0,
            "samples": [0],
        })
        hl.extend(h)
        _, h = eng.process_heartbeat(t0 + (sec + 2) * 1000)
        hl.extend(h)
    # Heartbeat right at minute_end + 1000 (:01.000) and then :02.000
    for hb in (t0 + 61_000, t0 + 62_000):
        _, h = eng.process_heartbeat(hb)
        hl.extend(h)
    assert len(hl) == 1 and hl[0]["minute_event_ms"] == t0 and hl[0]["chunks"] == 60
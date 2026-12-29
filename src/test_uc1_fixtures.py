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
"""Verify Uc3RegionalProfiler against all 3 catalog revision fixtures."""
import csv
import json
import os
import sys
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from uc3_core import Uc3RegionalProfiler, load_regions  # noqa: E402

REGIONS = load_regions(os.path.join(ROOT, "data", "regions.geojson"))


def iso_ms(s: str) -> int:
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def run_fixture(csv_name: str):
    prof = Uc3RegionalProfiler(REGIONS, run_id=f"fx_{csv_name}")
    slots = {}
    with open(os.path.join(ROOT, "fixtures", csv_name), encoding="utf-8") as f:
        for r in csv.DictReader(f):
            t = iso_ms(r["available_at"])
            if r["is_slot_tick"] == "true":
                rows = prof.emit_slot(t)
                slots[t] = {row["region_cell"]: row for row in rows}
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
    return prof, slots


def test_revision_m29_to_m31():
    prof, slots = run_fixture("revision_m29_to_m31.csv")
    s1 = slots[iso_ms("2019-07-08T12:00:00Z")]["35.5_-118.0"]
    s2 = slots[iso_ms("2019-07-08T18:00:00Z")]["35.5_-118.0"]
    assert s1["n_1d"] == 1 and s1["n_m3_30d"] == 0
    assert s2["n_1d"] == 1 and s2["n_m3_30d"] == 1
    assert prof.revisions == 1


def test_revision_moves_cell():
    prof, slots = run_fixture("revision_moves_cell.csv")
    s1 = slots[iso_ms("2019-07-08T12:00:00Z")]
    s2 = slots[iso_ms("2019-07-08T18:00:00Z")]
    assert s1["35.0_-118.0"]["n_1d"] == 1
    assert s1["35.5_-118.0"]["n_1d"] == 0
    assert s2["35.0_-118.0"]["n_1d"] == 0
    assert s2["35.5_-118.0"]["n_1d"] == 1
    assert prof.cell_moves == 1


def test_duplicate_publication():
    prof, slots = run_fixture("duplicate_publication.csv")
    s1 = slots[iso_ms("2019-07-08T12:00:00Z")]["35.5_-118.0"]
    assert s1["n_1d"] == 1
    assert prof.duplicates == 1
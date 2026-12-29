"""Verify Uc3RegionalProfiler against all 3 catalog revision fixtures."""
import csv
import json
import os
import sys
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from uc3_core import DEFAULT_HOURS_SINCE_M3, Uc3RegionalProfiler, load_regions  # noqa: E402

REGIONS = load_regions(os.path.join(ROOT, "data", "regions.geojson"))


def iso_ms(s: str) -> int:
    d = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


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


def test_mag15_filter_hours_cap_and_long_term_rate_ratio():
    weekly_avg = {c: 0.5 for c in REGIONS}
    weekly_avg["35.5_-118.0"] = 2.0
    prof = Uc3RegionalProfiler(REGIONS, run_id="fx_spec_rules", cell_weekly_avg=weekly_avg)

    # Historical M3.5 event 2 years before slot -> hours_since_m3 MUST be capped at 8,760
    prof.process_publication({
        "event_id": "old_m3",
        "version": 1,
        "available_at_ms": iso_ms("2017-01-01T01:00:00Z"),
        "origin_ms": iso_ms("2017-01-01T00:00:00Z"),
        "lat": 35.7,
        "lon": -117.6,
        "magnitude": 3.5,
    })
    # M1.2 event -> MUST NOT be counted in n_1d, n_7d, n_30d
    prof.process_publication({
        "event_id": "small_eq",
        "version": 1,
        "available_at_ms": iso_ms("2019-07-08T10:05:00Z"),
        "origin_ms": iso_ms("2019-07-08T10:00:00Z"),
        "lat": 35.7,
        "lon": -117.6,
        "magnitude": 1.2,
    })
    # M1.8 event -> MUST be counted once
    prof.process_publication({
        "event_id": "med_eq",
        "version": 1,
        "available_at_ms": iso_ms("2019-07-08T10:15:00Z"),
        "origin_ms": iso_ms("2019-07-08T10:10:00Z"),
        "lat": 35.7,
        "lon": -117.6,
        "magnitude": 1.8,
    })

    s1 = {r["region_cell"]: r for r in prof.emit_slot(iso_ms("2019-07-08T12:00:00Z"))}["35.5_-118.0"]
    assert s1["n_1d"] == 1 and s1["n_7d"] == 1 and s1["n_30d"] == 1
    assert s1["hours_since_m3"] == DEFAULT_HOURS_SINCE_M3
    assert abs(s1["rate_ratio_7d"] - (1.0 / 2.0)) < 1e-9

    # Revision crosses M1.5 threshold (1.2 -> 1.6) -> now n_1d == 2, rate_ratio_7d == 1.0
    prof.process_publication({
        "event_id": "small_eq",
        "version": 2,
        "available_at_ms": iso_ms("2019-07-08T15:00:00Z"),
        "origin_ms": iso_ms("2019-07-08T10:00:00Z"),
        "lat": 35.7,
        "lon": -117.6,
        "magnitude": 1.6,
    })
    s2 = {r["region_cell"]: r for r in prof.emit_slot(iso_ms("2019-07-08T18:00:00Z"))}["35.5_-118.0"]
    assert s2["n_1d"] == 2 and s2["n_7d"] == 2 and s2["n_30d"] == 2
    assert abs(s2["rate_ratio_7d"] - 1.0) < 1e-9
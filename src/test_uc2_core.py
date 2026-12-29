"""Unit tests for spec-v4 Uc2AssociatorEngine lifecycle, deterministic IDs & +/-60s rematch."""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ROOT, "src"))

from uc2_core import Uc2AssociatorEngine, make_candidate_id  # noqa: E402

STA = {
    "CI.CLC..HHZ": (35.8157, -117.5975),
    "CI.TOW2..HHZ": (35.8086, -117.7649),
    "CI.SRT..HHZ": (35.6923, -117.7505),
    "CI.JRC2..HHZ": (35.9825, -117.8089),
    "CI.SLA..HHZ": (35.8909, -117.2833),
}


def test_lifecycle_3_prelim_4_confirmed_matched_revised_and_deterministic_id():
    eng = Uc2AssociatorEngine(STA, run_id="t1")
    t0 = 1_562_383_200_000

    assert eng.process_trigger({"trigger_id": "a1", "seed_id": "CI.CLC..HHZ", "trigger_event_ms": t0}) == []
    assert eng.process_trigger({"trigger_id": "a2", "seed_id": "CI.TOW2..HHZ", "trigger_event_ms": t0 + 1500}) == []

    # 3rd station -> PRELIMINARY with deterministic hash candidate_id
    r3 = eng.process_trigger({"trigger_id": "a3", "seed_id": "CI.SRT..HHZ", "trigger_event_ms": t0 + 3000})
    assert [r["state"] for r in r3] == ["PRELIMINARY"]
    expected_id = make_candidate_id(t0, "CI.CLC..HHZ")
    assert r3[0]["candidate_id"] == expected_id

    # Duplicate trigger ignored
    assert eng.process_trigger({"trigger_id": "a3", "seed_id": "CI.SRT..HHZ", "trigger_event_ms": t0 + 3000}) == []

    # 4th station -> CONFIRMED
    r4 = eng.process_trigger({"trigger_id": "a4", "seed_id": "CI.JRC2..HHZ", "trigger_event_ms": t0 + 4000})
    assert [r["state"] for r in r4] == ["CONFIRMED"]
    assert r4[0]["candidate_id"] == expected_id
    assert r4[0]["stations"] == ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.JRC2..HHZ"]

    # Flush -> PENDING_VALIDATION
    rf = eng.flush()
    assert [r["state"] for r in rf] == ["PENDING_VALIDATION"]

    # Catalog v1 -> MATCHED
    rm = eng.process_publication({
        "event_id": "ev1", "version": 1, "available_at_ms": t0 + 300_000,
        "origin_ms": t0 - 2000, "lat": 35.77, "lon": -117.60, "magnitude": 4.5,
    })
    assert [r["state"] for r in rm] == ["MATCHED"]
    assert rm[0]["catalog_event_id"] == "ev1" and rm[0]["catalog_version"] == 1

    # Catalog v2 -> REVISED
    rr = eng.process_publication({
        "event_id": "ev1", "version": 2, "available_at_ms": t0 + 600_000,
        "origin_ms": t0 - 2000, "lat": 35.77, "lon": -117.60, "magnitude": 4.6,
    })
    assert [r["state"] for r in rr] == ["REVISED"]
    assert rr[0]["catalog_version"] == 2


def test_preliminary_3_stations_discarded_when_no_4th():
    eng = Uc2AssociatorEngine(STA, run_id="t2")
    t0 = 1_562_383_200_000
    eng.process_trigger({"trigger_id": "b1", "seed_id": "CI.CLC..HHZ", "trigger_event_ms": t0})
    eng.process_trigger({"trigger_id": "b2", "seed_id": "CI.TOW2..HHZ", "trigger_event_ms": t0 + 1000})
    r3 = eng.process_trigger({"trigger_id": "b3", "seed_id": "CI.SRT..HHZ", "trigger_event_ms": t0 + 2000})
    assert [r["state"] for r in r3] == ["PRELIMINARY"]

    # Trigger beyond 15s + 5s grace closes it as DISCARDED
    r_late = eng.process_trigger({"trigger_id": "b4", "seed_id": "CI.SLA..HHZ", "trigger_event_ms": t0 + 25_000})
    assert [r["state"] for r in r_late] == ["DISCARDED"]


def test_unmatched_after_24h_then_late_catalog_upgrade():
    eng = Uc2AssociatorEngine(STA, run_id="t3")
    t0 = 1_562_383_200_000
    for i, s in enumerate(["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.JRC2..HHZ"]):
        eng.process_trigger({"trigger_id": f"c{i}", "seed_id": s, "trigger_event_ms": t0 + i * 1000})
    eng.flush()

    # Unrelated event 25h later -> UNMATCHED
    ru = eng.process_publication({
        "event_id": "far1", "version": 1, "available_at_ms": t0 + 90_000_000,
        "origin_ms": t0 + 89_500_000, "lat": 32.5, "lon": -115.0, "magnitude": 3.0,
    })
    assert [r["state"] for r in ru] == ["UNMATCHED"]

    # Late catalog entry 30h later matching t0 -> UNMATCHED becomes MATCHED
    rl = eng.process_publication({
        "event_id": "late_ev", "version": 1, "available_at_ms": t0 + 108_000_000,
        "origin_ms": t0 - 1500, "lat": 35.80, "lon": -117.60, "magnitude": 3.2,
    })
    assert [r["state"] for r in rl] == ["MATCHED"]
    assert rl[0]["catalog_event_id"] == "late_ev"


def test_revision_rematches_within_60s_and_retracts():
    eng = Uc2AssociatorEngine(STA, run_id="t4")
    t0 = 1_562_383_200_000
    # Candidate 1 at t0, Candidate 2 at t0 + 25s
    for i, s in enumerate(["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.JRC2..HHZ"]):
        eng.process_trigger({"trigger_id": f"d1_{i}", "seed_id": s, "trigger_event_ms": t0 + i * 500})
    for i, s in enumerate(["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.JRC2..HHZ"]):
        eng.process_trigger({"trigger_id": f"d2_{i}", "seed_id": s, "trigger_event_ms": t0 + 25_000 + i * 500})
    eng.flush()

    c1_id = make_candidate_id(t0, "CI.CLC..HHZ")
    c2_id = make_candidate_id(t0 + 25_000, "CI.CLC..HHZ")

    # v1 places evX near t0 -> matches Candidate 1
    r1 = eng.process_publication({
        "event_id": "evX", "version": 1, "available_at_ms": t0 + 200_000,
        "origin_ms": t0 - 2000, "lat": 35.81, "lon": -117.60, "magnitude": 3.5,
    })
    assert len(r1) == 1 and r1[0]["candidate_id"] == c1_id and r1[0]["state"] == "MATCHED"

    # v2 shifts evX origin_ms by +25s -> retracts Candidate 1 (PENDING_VALIDATION) and matches Candidate 2
    r2 = eng.process_publication({
        "event_id": "evX", "version": 2, "available_at_ms": t0 + 500_000,
        "origin_ms": t0 + 23_000, "lat": 35.81, "lon": -117.60, "magnitude": 3.6,
    })
    by_cid = {r["candidate_id"]: r for r in r2}
    assert by_cid[c1_id]["state"] == "PENDING_VALIDATION" and by_cid[c1_id]["catalog_event_id"] is None
    assert by_cid[c2_id]["state"] == "MATCHED" and by_cid[c2_id]["catalog_event_id"] == "evX"
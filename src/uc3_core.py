"""UC3 core stateful engine: revision-aware regional seismicity profiler.

Maintains the latest version of every catalog event (handling magnitude/location
revisions, cell migrations, and duplicate publications) and emits 140-cell
profiles at each 6-hourly slot_tick.
"""
from __future__ import annotations

import json
from typing import Dict, List, Optional, Tuple

DAY_MS = 86_400_000
HOUR_MS = 3_600_000
PRUNE_AGE_MS = 45 * DAY_MS  # keep 45d in fast recent index (profiles need 30d)
DEFAULT_HOURS_SINCE_M3 = 8760.0  # 1 year cap (Spec v4 Section 4 UC3)
MIN_COUNT_MAG = 1.5  # Spec v4: n_1d, n_7d, n_30d count events of M >= 1.5
RATE_RATIO_FLOOR = 0.05  # avoids div-by-zero on historically quiet cells
EVENT_PRUNE_AGE_MS = 60 * DAY_MS

def cell_id(lat: float, lon: float) -> Optional[str]:
    """0.5-deg grid over 32-37N, 121-114W; matches regions.geojson and scorer.py."""
    if not (32.0 <= lat < 37.0 and -121.0 <= lon < -114.0):
        return None
    lat_sw = 32.0 + int((lat - 32.0) // 0.5) * 0.5
    lon_sw = -121.0 + int((lon + 121.0) // 0.5) * 0.5
    return f"{lat_sw:.1f}_{lon_sw:.1f}"


def load_regions(geojson_path: str) -> Dict[str, float]:
    """Load the 140 static region cells and their fault_km values."""
    with open(geojson_path, encoding="utf-8") as f:
        gj = json.load(f)
    out: Dict[str, float] = {}
    for feat in gj["features"]:
        props = feat["properties"]
        out[props["region_cell"]] = float(props["fault_km"])
    return out


class Uc3RegionalProfiler:
    """Stateful catalog tracker emitting 140 regional profiles per 6-hour slot."""

    def __init__(
        self,
        regions_fault_km: Dict[str, float],
        run_id: str = "dev",
        cell_weekly_avg: Optional[Dict[str, float]] = None,
    ):
        self.regions_fault_km = dict(regions_fault_km)
        self.all_cells = sorted(self.regions_fault_km.keys())
        self.run_id = run_id
        self.cell_weekly_avg: Optional[Dict[str, float]] = (
            dict(cell_weekly_avg) if cell_weekly_avg is not None else None
        )

        # event_id -> (version, origin_ms, magnitude, cell)
        self.events: Dict[str, Tuple[int, int, float, Optional[str]]] = {}
        # cell -> {event_id: (origin_ms, magnitude)} for recent window (<=45d)
        self.recent_by_cell: Dict[str, Dict[str, Tuple[int, float]]] = {c: {} for c in self.all_cells}
        # cell -> {event_id: origin_ms} for all M>=3 events (exact hours_since_m3 even under revisions)
        self.m3_by_cell: Dict[str, Dict[str, int]] = {c: {} for c in self.all_cells}

        self.duplicates: int = 0
        self.revisions: int = 0
        self.cell_moves: int = 0

    def process_publication(self, pub: dict) -> None:
        eid = str(pub["event_id"])
        ver = int(pub["version"])
        origin_ms = int(pub["origin_ms"])
        lat = float(pub["lat"])
        lon = float(pub["lon"])
        mag = float(pub["magnitude"])
        new_cell = cell_id(lat, lon)

        prev = self.events.get(eid)
        if prev is not None:
            prev_ver, _, prev_mag, prev_cell = prev
            if ver <= prev_ver:
                self.duplicates += 1
                return
            self.revisions += 1
            if prev_cell != new_cell:
                self.cell_moves += 1
            if prev_cell in self.recent_by_cell:
                self.recent_by_cell[prev_cell].pop(eid, None)
            if prev_cell in self.m3_by_cell and prev_mag >= 3.0:
                self.m3_by_cell[prev_cell].pop(eid, None)

        self.events[eid] = (ver, origin_ms, mag, new_cell)
        if new_cell in self.recent_by_cell:
            self.recent_by_cell[new_cell][eid] = (origin_ms, mag)
            if mag >= 3.0:
                self.m3_by_cell[new_cell][eid] = origin_ms

    def emit_slot(self, slot_ms: int) -> List[dict]:
        """Compute one profile row per region cell as of slot_ms."""
        slot_ms = int(slot_ms)
        t_1d = slot_ms - DAY_MS
        t_7d = slot_ms - 7 * DAY_MS
        t_30d = slot_ms - 30 * DAY_MS
        t_prune = slot_ms - PRUNE_AGE_MS

        profiles: List[dict] = []
        for c in self.all_cells:
            rec = self.recent_by_cell[c]
            n_1d = 0
            n_7d = 0
            n_30d = 0
            n_m3_30d = 0
            max_mag_7d = 0.0
            to_prune: List[str] = []

            for eid, (o_ms, mag) in rec.items():
                if o_ms < t_prune:
                    to_prune.append(eid)
                    continue
                if o_ms > slot_ms:
                    continue
                if o_ms > t_30d:
                    if mag >= MIN_COUNT_MAG:
                        n_30d += 1
                    if mag >= 3.0:
                        n_m3_30d += 1
                    if o_ms > t_7d:
                        if mag >= MIN_COUNT_MAG:
                            n_7d += 1
                        if mag > max_mag_7d:
                            max_mag_7d = mag
                        if o_ms > t_1d and mag >= MIN_COUNT_MAG:
                            n_1d += 1

            for eid in to_prune:
                rec.pop(eid, None)

            m3_times = [o_ms for o_ms in self.m3_by_cell[c].values() if o_ms <= slot_ms]
            if m3_times:
                hours_since_m3 = min(DEFAULT_HOURS_SINCE_M3, (slot_ms - max(m3_times)) / float(HOUR_MS))
            else:
                hours_since_m3 = DEFAULT_HOURS_SINCE_M3

            # Spec v4: n_7d divided by the cell's long-term weekly average (M >= 1.5)
            if self.cell_weekly_avg is not None:
                weekly_avg = float(self.cell_weekly_avg.get(c, 0.0))
                rate_ratio_7d = float(n_7d) / max(weekly_avg, RATE_RATIO_FLOOR)
            else:
                rate_ratio_7d = (n_7d / 7.0) / ((n_30d + 1.0) / 30.0)

            profiles.append({
                "run_id": self.run_id,
                "region_cell": c,
                "slot_ms": slot_ms,
                "n_1d": n_1d,
                "n_7d": n_7d,
                "n_30d": n_30d,
                "n_m3_30d": n_m3_30d,
                "max_mag_7d": float(max_mag_7d),
                "hours_since_m3": float(hours_since_m3),
                "rate_ratio_7d": float(rate_ratio_7d),
                "fault_km": float(self.regions_fault_km[c]),
            })
        # emit_slot içinde "return profiles" satırından hemen önce ekle:
        if len(self.events) > 10_000:
            ev_cutoff = slot_ms - EVENT_PRUNE_AGE_MS
            old_ids = [
                eid
                for eid, (_, o_ms, mag, _) in self.events.items()
                if o_ms < ev_cutoff and mag < 3.0
            ]
            for eid in old_ids:
                self.events.pop(eid, None)

        return profiles
"""UC2 + UC4 core stateful engine aligned with Seismic Pulse v4 specification (O(1) bucketed).

Lifecycle per candidate:
  OPEN (<3 stations, internal)
  -> PRELIMINARY (3rd station; deterministic hash candidate_id; scored by UC4 once 3s P-wave ready)
  -> CONFIRMED (4th+ station) -> PENDING_VALIDATION (assoc window closed)
  -> MATCHED (catalog v1) -> REVISED (catalog revision / +/-60s re-match)
  or DISCARDED (assoc window closed before reaching 4 stations)
  or UNMATCHED (no catalog match within 24 h; still upgradeable to MATCHED)
"""
from __future__ import annotations

import hashlib
import json
import math
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from ml_platform import score_model
from seismohelpers import distance_km

ASSOC_WINDOW_MS = 15_000
ASSOC_CLOSE_GRACE_MS = 5_000
MAX_ASSOC_DIST_KM = 150.0
PRELIMINARY_STATIONS = 3
CONFIRMED_STATIONS = 4
MATCH_MAX_DT_MS = 30_000
MATCH_MAX_DIST_KM = 150.0
REVISION_REMATCH_WINDOW_MS = 60_000
UNMATCHED_TIMEOUT_MS = 86_400_000  # 24 hours
BUCKET_MS = 60_000

MATCHABLE_STATES = ("CONFIRMED", "PENDING_VALIDATION", "UNMATCHED", "MATCHED", "REVISED")


def make_candidate_id(first_trigger_event_ms: int, first_station: str) -> str:
    """Deterministic candidate_id = hash(first_trigger_event_ms, first_station)."""
    digest = hashlib.sha256(f"{int(first_trigger_event_ms)}|{first_station}".encode("utf-8")).hexdigest()[:16]
    return f"cand_{digest}"


@dataclass
class Candidate:
    candidate_id: str
    first_trigger_event_ms: int
    stations: List[str] = field(default_factory=list)
    proto_triggers: List[Tuple[int, str, str]] = field(default_factory=list)
    first_3_trigger_ids: List[str] = field(default_factory=list)
    eew_scored: bool = False
    state: str = "OPEN"
    assoc_closed: bool = False
    catalog_event_id: Optional[str] = None
    catalog_version: Optional[int] = None

    def to_record(self, run_id: str) -> dict:
        return {
            "run_id": run_id,
            "candidate_id": self.candidate_id,
            "state": self.state,
            "first_trigger_event_ms": self.first_trigger_event_ms,
            "stations": list(self.stations),
            "catalog_event_id": self.catalog_event_id,
            "catalog_version": self.catalog_version,
        }


class Uc2AssociatorEngine:
    """Stateful network associator, catalog validator & UC4 EEW magnitude scorer."""

    def __init__(
        self,
        stations_latlon: Dict[str, Tuple[float, float]],
        run_id: str = "dev",
        assoc_window_ms: int = ASSOC_WINDOW_MS,
        assoc_close_grace_ms: int = ASSOC_CLOSE_GRACE_MS,
        max_assoc_dist_km: float = MAX_ASSOC_DIST_KM,
        preliminary_stations: int = PRELIMINARY_STATIONS,
        confirmed_stations: int = CONFIRMED_STATIONS,
        match_max_dt_ms: int = MATCH_MAX_DT_MS,
        match_max_dist_km: float = MATCH_MAX_DIST_KM,
        revision_rematch_window_ms: int = REVISION_REMATCH_WINDOW_MS,
        validation_timeout_ms: int = UNMATCHED_TIMEOUT_MS,
        eew_models: Optional[List[dict]] = None,
    ):
        self.stations_latlon = dict(stations_latlon)
        self.run_id = run_id
        self.assoc_window_ms = int(assoc_window_ms)
        self.assoc_close_grace_ms = int(assoc_close_grace_ms)
        self.max_assoc_dist_km = float(max_assoc_dist_km)
        self.preliminary_stations = int(preliminary_stations)
        self.confirmed_stations = int(confirmed_stations)
        self.match_max_dt_ms = int(match_max_dt_ms)
        self.match_max_dist_km = float(match_max_dist_km)
        self.revision_rematch_window_ms = int(revision_rematch_window_ms)
        self.validation_timeout_ms = int(validation_timeout_ms)

        self.seen_triggers: Set[str] = set()
        self.candidates: Dict[str, Candidate] = {}
        self.cands_by_bucket: Dict[int, Set[str]] = {}
        self.open_ids: List[str] = []
        self.pending_val_ids: Set[str] = set()
        self._proto_seq: int = 0

        self.catalog: Dict[str, dict] = {}
        self.catalog_by_bucket: Dict[int, Set[str]] = {}
        self.event_to_cand: Dict[str, str] = {}

        self.trig_wm: int = -1
        self.cat_wm: int = -1

        # UC4 EEW magnitude scoring state
        self.eew_models: List[dict] = list(eew_models or [])
        self.eew_features: Dict[str, dict] = {}
        self.eew_waiting_cids: Set[str] = set()
        self.eew_predictions_out: List[dict] = []

    def drain_eew_predictions(self) -> List[dict]:
        out = self.eew_predictions_out
        self.eew_predictions_out = []
        return out

    def _dist_stations(self, s1: str, s2: str) -> float:
        p1 = self.stations_latlon.get(s1)
        p2 = self.stations_latlon.get(s2)
        if not p1 or not p2:
            return 0.0
        return distance_km(p1[0], p1[1], p2[0], p2[1])

    def _try_score_eew(self, c: Candidate) -> None:
        if not self.eew_models or c.eew_scored or len(c.first_3_trigger_ids) < 3:
            return
        tri_obs = [self.eew_features.get(tid) for tid in c.first_3_trigger_ids[:3]]
        if any(o is None for o in tri_obs):
            self.eew_waiting_cids.add(c.candidate_id)
            return

        log_pds = [math.log10(max(1e-12, float(o["pd_m"]))) for o in tri_obs]
        taucs = [float(o["tauc_s"]) for o in tri_obs]
        s0 = c.stations[0]
        log_dists = [math.log10(1.0 + self._dist_stations(s0, o["seed_id"])) for o in tri_obs[1:3]]
        dt_02_s = max(0.0, (int(tri_obs[2]["trigger_event_ms"]) - int(tri_obs[0]["trigger_event_ms"])) / 1000.0)

        feats = {
            "mean_log10_pd": sum(log_pds) / len(log_pds),
            "mean_tauc": sum(taucs) / len(taucs),
            "mean_log_dist": sum(log_dists) / len(log_dists) if log_dists else 0.0,
            "max_log10_pd": max(log_pds),
            "dt_02_s": min(20.0, dt_02_s),
        }

        third_arrival = max(int(o["closing_chunk_arrival_wall_ms"]) for o in tri_obs)
        ready_wall = max(int(o["ready_wall_ms"]) for o in tri_obs)
        emitted_wall = max(ready_wall, int(time.time() * 1000))

        for m in self.eew_models:
            pred = float(score_model(m, feats))
            thresh = float(m.get("alert_threshold", 4.0))
            m_feats = {k: round(feats[k], 6) for k in m["features"]}
            self.eew_predictions_out.append({
                "run_id": self.run_id,
                "model_name": m["model_name"],
                "model_version": m["model_version"],
                "entity_id": c.candidate_id,
                "features": json.dumps(m_feats),
                "prediction": pred,
                "baseline": None,
                "alerted": bool(pred >= thresh),
                "is_warmup": False,
                "event_ms": int(c.first_trigger_event_ms),
                "third_chunk_arrival_wall_ms": third_arrival,
                "ready_wall_ms": ready_wall,
                "emitted_wall_ms": emitted_wall,
            })

        c.eew_scored = True
        self.eew_waiting_cids.discard(c.candidate_id)

    def process_eew_feature(self, ef: dict) -> None:
        tid = str(ef["trigger_id"])
        self.eew_features[tid] = {
            "trigger_id": tid,
            "seed_id": str(ef["seed_id"]),
            "trigger_event_ms": int(ef["trigger_event_ms"]),
            "pd_m": float(ef["pd_m"]),
            "tauc_s": float(ef["tauc_s"]),
            "closing_chunk_arrival_wall_ms": int(ef["closing_chunk_arrival_wall_ms"]),
            "ready_wall_ms": int(ef["ready_wall_ms"]),
        }
        for cid in list(self.eew_waiting_cids):
            c = self.candidates.get(cid)
            if c is None or c.eew_scored:
                self.eew_waiting_cids.discard(cid)
                continue
            if tid in c.first_3_trigger_ids:
                self._try_score_eew(c)

    def _match_score(self, cand: Candidate, ev: dict) -> Optional[float]:
        if not cand.stations:
            return None
        dt = cand.first_trigger_event_ms - ev["origin_ms"]
        if dt < 0 or dt > self.match_max_dt_ms:
            return None
        s0 = self.stations_latlon.get(cand.stations[0])
        if not s0:
            return None
        d = distance_km(s0[0], s0[1], ev["lat"], ev["lon"])
        if d > self.match_max_dist_km:
            return None
        return abs(dt) / float(self.match_max_dt_ms) + d / float(self.match_max_dist_km)

    def _rematch_neighborhood(
        self,
        center_min_ms: int,
        center_max_ms: int,
        focus_eid: Optional[str] = None,
        focus_cid: Optional[str] = None,
    ) -> List[dict]:
        """O(1) bucketed greedy 1-to-1 matching on candidates & events within +/-60 s."""
        win_lo = center_min_ms - self.revision_rematch_window_ms
        win_hi = center_max_ms + self.revision_rematch_window_ms
        b_lo = win_lo // BUCKET_MS
        b_hi = win_hi // BUCKET_MS

        local_cids: Set[str] = set()
        for b in range(b_lo, b_hi + 1):
            for cid in self.cands_by_bucket.get(b, ()):
                c = self.candidates[cid]
                if c.state in MATCHABLE_STATES and win_lo <= c.first_trigger_event_ms <= win_hi:
                    local_cids.add(cid)

        if focus_eid is not None:
            mcid = self.event_to_cand.get(focus_eid)
            if mcid is not None and mcid in self.candidates:
                local_cids.add(mcid)
        if focus_cid is not None and focus_cid in self.candidates:
            if self.candidates[focus_cid].state in MATCHABLE_STATES:
                local_cids.add(focus_cid)

        if not local_cids:
            return []

        local_eids: Set[str] = set()
        if focus_eid is not None and focus_eid in self.catalog:
            local_eids.add(focus_eid)
        for b in range(b_lo, b_hi + 1):
            for eid in self.catalog_by_bucket.get(b, ()):
                if win_lo <= self.catalog[eid]["origin_ms"] <= win_hi:
                    local_eids.add(eid)
        for cid in local_cids:
            eid = self.candidates[cid].catalog_event_id
            if eid is not None and eid in self.catalog:
                local_eids.add(eid)

        for eid in list(local_eids):
            mcid = self.event_to_cand.get(eid)
            if mcid is not None and mcid in self.candidates:
                local_cids.add(mcid)
        for cid in list(local_cids):
            eid = self.candidates[cid].catalog_event_id
            if eid is not None and eid in self.catalog:
                local_eids.add(eid)

        if not local_eids:
            return []

        old_match: Dict[str, Tuple[Optional[str], Optional[int]]] = {
            cid: (self.candidates[cid].catalog_event_id, self.candidates[cid].catalog_version)
            for cid in local_cids
        }
        for eid in local_eids:
            self.event_to_cand.pop(eid, None)

        pairs: List[Tuple[float, str, str]] = []
        for cid in local_cids:
            c = self.candidates[cid]
            for eid in local_eids:
                sc = self._match_score(c, self.catalog[eid])
                if sc is not None:
                    pairs.append((sc, eid, cid))
        pairs.sort(key=lambda x: (x[0], x[1], x[2]))

        used_c: Set[str] = set()
        used_e: Set[str] = set()
        new_match: Dict[str, str] = {}
        for _, eid, cid in pairs:
            if cid not in used_c and eid not in used_e:
                used_c.add(cid)
                used_e.add(eid)
                new_match[cid] = eid
                self.event_to_cand[eid] = cid

        out: List[dict] = []
        for cid in sorted(local_cids):
            c = self.candidates[cid]
            old_eid, old_ver = old_match[cid]
            new_eid = new_match.get(cid)
            if new_eid is None:
                if old_eid is not None:
                    c.catalog_event_id = None
                    c.catalog_version = None
                    if self.cat_wm >= c.first_trigger_event_ms + self.validation_timeout_ms:
                        c.state = "UNMATCHED"
                        self.pending_val_ids.discard(cid)
                    else:
                        c.state = "PENDING_VALIDATION"
                        self.pending_val_ids.add(cid)
                    out.append(c.to_record(self.run_id))
            else:
                new_ver = self.catalog[new_eid]["version"]
                self.pending_val_ids.discard(cid)
                if old_eid is None:
                    c.catalog_event_id = new_eid
                    c.catalog_version = new_ver
                    c.state = "MATCHED"
                    out.append(c.to_record(self.run_id))
                elif new_eid != old_eid or new_ver != old_ver:
                    c.catalog_event_id = new_eid
                    c.catalog_version = new_ver
                    c.state = "REVISED"
                    out.append(c.to_record(self.run_id))
        return out

    def _close_expired_associations(self, now_event_ms: int) -> List[dict]:
        out: List[dict] = []
        still_open: List[str] = []
        for cid in self.open_ids:
            c = self.candidates[cid]
            if now_event_ms - c.first_trigger_event_ms > self.assoc_window_ms + self.assoc_close_grace_ms:
                c.assoc_closed = True
                if len(c.stations) < self.preliminary_stations:
                    self.candidates.pop(cid, None)
                elif len(c.stations) < self.confirmed_stations:
                    if c.state == "PRELIMINARY":
                        c.state = "DISCARDED"
                        out.append(c.to_record(self.run_id))
                else:
                    if c.state == "CONFIRMED":
                        c.state = "PENDING_VALIDATION"
                        self.pending_val_ids.add(c.candidate_id)
                        out.append(c.to_record(self.run_id))
                        out.extend(
                            self._rematch_neighborhood(
                                c.first_trigger_event_ms,
                                c.first_trigger_event_ms,
                                focus_cid=c.candidate_id,
                            )
                        )
            else:
                still_open.append(cid)
        self.open_ids = still_open
        return out

    def process_trigger(self, trig: dict) -> List[dict]:
        if trig.get("kind", "TRIGGER_ON") != "TRIGGER_ON":
            return []
        tid = str(trig["trigger_id"])
        if tid in self.seen_triggers:
            return []
        self.seen_triggers.add(tid)

        seed_id = str(trig["seed_id"])
        t_ms = int(trig["trigger_event_ms"])
        if t_ms > self.trig_wm:
            self.trig_wm = t_ms

        out = self._close_expired_associations(self.trig_wm)

        best_cand: Optional[Candidate] = None
        best_dt: Optional[int] = None
        for cid in self.open_ids:
            c = self.candidates[cid]
            if seed_id in c.stations:
                continue
            dt = abs(t_ms - c.first_trigger_event_ms)
            if dt > self.assoc_window_ms:
                continue
            if self._dist_stations(seed_id, c.stations[0]) > self.max_assoc_dist_km:
                continue
            if best_dt is None or dt < best_dt:
                best_dt = dt
                best_cand = c

        if best_cand is None:
            self._proto_seq += 1
            tmp_id = f"_open_{self._proto_seq:08d}"
            c = Candidate(
                candidate_id=tmp_id,
                first_trigger_event_ms=t_ms,
                stations=[seed_id],
                proto_triggers=[(t_ms, seed_id, tid)],
                state="OPEN",
            )
            self.candidates[tmp_id] = c
            self.open_ids.append(tmp_id)
            return out

        if best_cand.state == "OPEN":
            best_cand.proto_triggers.append((t_ms, seed_id, tid))
            best_cand.proto_triggers.sort(key=lambda x: (x[0], x[1]))
            best_cand.first_trigger_event_ms = best_cand.proto_triggers[0][0]
            best_cand.stations = [s for _, s, _ in best_cand.proto_triggers]
            if len(best_cand.stations) >= self.preliminary_stations:
                old_key = best_cand.candidate_id
                det_id = make_candidate_id(best_cand.first_trigger_event_ms, best_cand.stations[0])
                best_cand.candidate_id = det_id
                best_cand.first_3_trigger_ids = [t_id for _, _, t_id in best_cand.proto_triggers[:3]]
                best_cand.state = "PRELIMINARY"
                self.candidates.pop(old_key, None)
                self.candidates[det_id] = best_cand
                self.cands_by_bucket.setdefault(best_cand.first_trigger_event_ms // BUCKET_MS, set()).add(det_id)
                self.open_ids = [det_id if x == old_key else x for x in self.open_ids]
                out.append(best_cand.to_record(self.run_id))
                self._try_score_eew(best_cand)
            return out

        best_cand.stations.append(seed_id)
        n_sta = len(best_cand.stations)
        if n_sta == self.confirmed_stations and best_cand.state == "PRELIMINARY":
            best_cand.state = "CONFIRMED"
            out.append(best_cand.to_record(self.run_id))
            out.extend(
                self._rematch_neighborhood(
                    best_cand.first_trigger_event_ms,
                    best_cand.first_trigger_event_ms,
                    focus_cid=best_cand.candidate_id,
                )
            )
        elif n_sta > self.confirmed_stations and best_cand.state == "CONFIRMED":
            out.append(best_cand.to_record(self.run_id))

        return out

    def process_publication(self, pub: dict) -> List[dict]:
        eid = str(pub["event_id"])
        ver = int(pub["version"])
        avail_ms = int(pub["available_at_ms"])
        if avail_ms > self.cat_wm:
            self.cat_wm = avail_ms

        out: List[dict] = []
        if self.open_ids and self.trig_wm >= 0:
            out.extend(self._close_expired_associations(max(self.trig_wm, self.cat_wm - 120_000)))

        prev = self.catalog.get(eid)
        if prev is not None and ver <= prev["version"]:
            if self.pending_val_ids:
                out.extend(self._expire_validations(self.cat_wm))
            return out

        old_origin = prev["origin_ms"] if prev is not None else int(pub["origin_ms"])
        if prev is not None:
            old_b = prev["origin_ms"] // BUCKET_MS
            if old_b in self.catalog_by_bucket:
                self.catalog_by_bucket[old_b].discard(eid)

        ev = {
            "event_id": eid,
            "version": ver,
            "origin_ms": int(pub["origin_ms"]),
            "lat": float(pub["lat"]),
            "lon": float(pub["lon"]),
            "magnitude": float(pub["magnitude"]),
        }
        self.catalog[eid] = ev
        self.catalog_by_bucket.setdefault(ev["origin_ms"] // BUCKET_MS, set()).add(eid)

        out.extend(
            self._rematch_neighborhood(
                min(old_origin, ev["origin_ms"]),
                max(old_origin, ev["origin_ms"]),
                focus_eid=eid,
            )
        )
        if self.pending_val_ids:
            out.extend(self._expire_validations(self.cat_wm))
        return out

    def _expire_validations(self, cat_now_ms: int) -> List[dict]:
        out: List[dict] = []
        expired: List[str] = []
        for cid in self.pending_val_ids:
            c = self.candidates[cid]
            if (
                c.state == "PENDING_VALIDATION"
                and c.catalog_event_id is None
                and cat_now_ms >= c.first_trigger_event_ms + self.validation_timeout_ms
            ):
                c.state = "UNMATCHED"
                expired.append(cid)
                out.append(c.to_record(self.run_id))
        for cid in expired:
            self.pending_val_ids.discard(cid)
        return out

    def flush(self) -> List[dict]:
        out = self._close_expired_associations(
            self.trig_wm + self.assoc_window_ms + self.assoc_close_grace_ms + 1
        )
        if self.pending_val_ids:
            out.extend(self._expire_validations(self.cat_wm))
        return out
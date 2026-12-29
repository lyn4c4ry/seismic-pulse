"""UC1 core per-channel stateful engine (ordering, DSP, STA/LTA, health, side-output, 3s EEW).

Used identically by:
- unit tests on fixtures/ordering_*.jsonl
- UC4 training-window bounded replay
- Spark Structured Streaming (live & bounded Kappa runs)
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import numpy as np
from scipy.signal import sosfilt

from seismohelpers import dsp

BANDPASS_SOS_NP = np.asarray(dsp.BANDPASS_SOS, dtype=np.float64)
MINUTE_MS = 60_000
SEEN_RETENTION_MS = 3_600_000  # keep 1 hour of seen start timestamps per station


@dataclass
class PendingEewWindow:
    trigger_id: str
    trigger_event_ms: int
    fs: float
    n_needed: int
    samples: List[float] = field(default_factory=list)


@dataclass
class MinuteHealth:
    minute_event_ms: int
    chunks: int = 0
    duplicates: int = 0
    chunks_too_late: int = 0
    gap_seconds: float = 0.0
    delay_sum_ms: int = 0
    delay_count: int = 0

    def to_record(self, run_id: str, seed_id: str) -> dict:
        mean_delay = int(round(self.delay_sum_ms / self.delay_count)) if self.delay_count else 0
        return {
            "run_id": run_id,
            "seed_id": seed_id,
            "minute_event_ms": self.minute_event_ms,
            "chunks": self.chunks,
            "duplicates": self.duplicates,
            "chunks_too_late": self.chunks_too_late,
            "gap_seconds": float(self.gap_seconds),
            "mean_delay_ms": mean_delay,
        }


class Uc1ChannelEngine:
    """Per-station (seed_id) stateful UC1 processor."""

    def __init__(
        self,
        seed_id: str,
        sensitivity: float,
        lateness_ms: int = 1000,
        on_threshold: float = dsp.TRIGGER_ON,
        off_threshold: float = dsp.TRIGGER_OFF,
        gap_reset_ms: int = 1000,
        eew_window_s: float = 3.0,
        run_id: str = "dev",
        replay_offset_ms: Optional[int] = None,
    ):
        self.seed_id = seed_id
        self.sensitivity = float(sensitivity)
        self.lateness_ms = int(lateness_ms)
        self.on_threshold = float(on_threshold)
        self.off_threshold = float(off_threshold)
        self.gap_reset_ms = int(gap_reset_ms)
        self.eew_window_s = float(eew_window_s)
        self.run_id = run_id
        self.replay_offset_ms = replay_offset_ms

        self.buf: Dict[int, dict] = {}
        self.seen: set[int] = set()
        self.wm: int = -1
        self.last_end: Optional[int] = None

        self.zi: np.ndarray = np.zeros((len(dsp.BANDPASS_SOS), 2), dtype=np.float64)
        self.sl: dsp.StaLtaState = dsp.stalta_init()
        self.active_peak_ratio: float = 0.0

        # Cumulative counters (handy for fixture assertions & diagnostics)
        self.duplicates: int = 0
        self.too_late: int = 0
        self.resets: int = 0

        # Minute health buckets: minute_event_ms -> MinuteHealth
        self.health: Dict[int, MinuteHealth] = {}
        self.last_emitted_minute: Optional[int] = None

        # Side-output (too-late chunks) & lightweight 3s EEW collectors
        self.late_chunks_out: List[dict] = []
        self.pending_eew: List[PendingEewWindow] = []
        self.eew_features_out: List[dict] = []

    def drain_late_chunks(self) -> List[dict]:
        out = self.late_chunks_out
        self.late_chunks_out = []
        return out

    def drain_eew_features(self) -> List[dict]:
        out = self.eew_features_out
        self.eew_features_out = []
        return out

    def _bucket(self, event_ms: int) -> MinuteHealth:
        m = (event_ms // MINUTE_MS) * MINUTE_MS
        b = self.health.get(m)
        if b is None:
            b = MinuteHealth(minute_event_ms=m)
            self.health[m] = b
        return b

    def _reset_dsp(self) -> None:
        self.zi = np.zeros((len(dsp.BANDPASS_SOS), 2), dtype=np.float64)
        self.sl = dsp.stalta_init()
        self.active_peak_ratio = 0.0
        self.pending_eew.clear()
        self.resets += 1

    def _complete_eew_window(
        self, win: PendingEewWindow, closing_arrival_wall_ms: int, ready_wall_ms: int
    ) -> None:
        vel = win.samples[: win.n_needed]
        pd_m, tauc_s = dsp.pd_tauc(vel, fs=win.fs)
        if (
            pd_m > 0.0
            and tauc_s > 0.0
            and not math.isnan(tauc_s)
            and not math.isinf(tauc_s)
        ):
            self.eew_features_out.append({
                "run_id": self.run_id,
                "trigger_id": win.trigger_id,
                "seed_id": self.seed_id,
                "trigger_event_ms": win.trigger_event_ms,
                "pd_m": float(pd_m),
                "tauc_s": float(tauc_s),
                "closing_chunk_arrival_wall_ms": int(closing_arrival_wall_ms),
                "ready_wall_ms": int(ready_wall_ms),
            })

    def _detect_triggers(
        self, ratios: List[float], first_sample_ms: int, fs: float, emitted_wall_ms: int
    ) -> Tuple[List[dict], List[Tuple[int, str, int]]]:
        events: List[dict] = []
        on_starts: List[Tuple[int, str, int]] = []
        dt = 1000.0 / fs
        st = self.sl
        on_th = self.on_threshold
        off_th = self.off_threshold
        for i, r in enumerate(ratios):
            if not st.on and r > on_th:
                st.on = True
                self.active_peak_ratio = float(r)
                t = first_sample_ms + int(round(i * dt))
                tid = f"{self.seed_id}_ON_{t}"
                events.append({
                    "run_id": self.run_id,
                    "trigger_id": tid,
                    "seed_id": self.seed_id,
                    "kind": "TRIGGER_ON",
                    "trigger_event_ms": t,
                    "peak_ratio": float(r),
                    "emitted_wall_ms": emitted_wall_ms,
                })
                on_starts.append((i, tid, t))
            elif st.on:
                if r > self.active_peak_ratio:
                    self.active_peak_ratio = float(r)
                if r < off_th:
                    st.on = False
                    t = first_sample_ms + int(round(i * dt))
                    events.append({
                        "run_id": self.run_id,
                        "trigger_id": f"{self.seed_id}_OFF_{t}",
                        "seed_id": self.seed_id,
                        "kind": "TRIGGER_OFF",
                        "trigger_event_ms": t,
                        "peak_ratio": float(self.active_peak_ratio),
                        "emitted_wall_ms": emitted_wall_ms,
                    })
                    self.active_peak_ratio = 0.0
        return events, on_starts

    def _process_chunk(self, c: dict, emitted_wall_ms: int) -> List[dict]:
        s = int(c["start_event_ms"])
        fs = float(c.get("sampling_rate", dsp.SAMPLING_RATE))
        samples = c["samples"]
        dur_ms = int(round(len(samples) * 1000.0 / fs))

        b = self._bucket(s)
        if self.last_end is not None and s > self.last_end:
            gap_ms = s - self.last_end
            b.gap_seconds += gap_ms / 1000.0
            if gap_ms > self.gap_reset_ms:
                self._reset_dsp()
            elif gap_ms > 50:
                # Any genuine gap breaks in-flight 3 s P-wave integration
                self.pending_eew.clear()

        b.chunks += 1
        arrival_wall = c.get("_arrival_wall_ms")
        closing_arrival = int(arrival_wall) if arrival_wall is not None else int(emitted_wall_ms)
        if arrival_wall is not None and self.replay_offset_ms is not None:
            delay = int(arrival_wall) - (s + dur_ms + self.replay_offset_ms)
            b.delay_sum_ms += delay
            b.delay_count += 1

        # Velocity (m/s) -> Bandpass -> STA/LTA
        v = np.asarray(samples, dtype=np.float64) / self.sensitivity
        v_list = v.tolist()

        # Advance any already-open 3 s P-wave windows
        if self.pending_eew:
            still_pending: List[PendingEewWindow] = []
            for win in self.pending_eew:
                need = win.n_needed - len(win.samples)
                win.samples.extend(v_list[:need])
                if len(win.samples) >= win.n_needed:
                    self._complete_eew_window(win, closing_arrival, emitted_wall_ms)
                else:
                    still_pending.append(win)
            self.pending_eew = still_pending

        bp_v, self.zi = sosfilt(BANDPASS_SOS_NP, v, zi=self.zi)
        ratios = dsp.recursive_stalta(bp_v.tolist(), self.sl, fs=fs)
        trigs, on_starts = self._detect_triggers(ratios, s, fs, emitted_wall_ms)

        # Open a 3 s P-wave collector for each new TRIGGER_ON
        if self.eew_window_s > 0 and on_starts:
            n_needed = max(2, int(round(self.eew_window_s * fs)))
            for idx, tid, t_ms in on_starts:
                win = PendingEewWindow(
                    trigger_id=tid,
                    trigger_event_ms=t_ms,
                    fs=fs,
                    n_needed=n_needed,
                    samples=v_list[idx : idx + n_needed],
                )
                if len(win.samples) >= win.n_needed:
                    self._complete_eew_window(win, closing_arrival, emitted_wall_ms)
                else:
                    self.pending_eew.append(win)

        self.last_end = s + dur_ms
        return trigs

    def release(self, limit_ms: float, emitted_wall_ms: int = 0) -> Tuple[List[dict], List[dict]]:
        """Release all buffered chunks whose end + lateness <= limit_ms."""
        trigs: List[dict] = []
        ready = sorted(
            k for k, c in self.buf.items()
            if k + int(round(len(c["samples"]) * 1000.0 / float(c.get("sampling_rate", dsp.SAMPLING_RATE)))) + self.lateness_ms <= limit_ms
        )
        for s in ready:
            c = self.buf.pop(s)
            trigs.extend(self._process_chunk(c, emitted_wall_ms))

        # Prune old entries from seen set to bound memory on 14-day runs
        if self.wm > SEEN_RETENTION_MS and len(self.seen) > 4000:
            cutoff = self.wm - SEEN_RETENTION_MS
            self.seen = {ts for ts in self.seen if ts >= cutoff}

        # Emit completed minute health rows once limit_ms passed minute_end + lateness_ms
        # and no buffered chunk belonging to that minute (e.g. a :59.998 chunk ending at :00.008)
        # is still waiting in self.buf.
        health_out: List[dict] = []
        min_buf_ms = min(self.buf.keys()) if self.buf else None
        closed_mins = sorted(
            m for m in self.health.keys()
            if m + MINUTE_MS + self.lateness_ms <= limit_ms
            and (min_buf_ms is None or m + MINUTE_MS <= min_buf_ms)
        )
        for m in closed_mins:
            hb = self.health.pop(m)
            health_out.append(hb.to_record(self.run_id, self.seed_id))
            self.last_emitted_minute = m

        return trigs, health_out

    def process_heartbeat(self, event_ms: int, emitted_wall_ms: int = 0) -> Tuple[List[dict], List[dict]]:
        event_ms = int(event_ms)
        if event_ms > self.wm:
            self.wm = event_ms
        if not self.buf and not self.health:
            return [], []
        return self.release(self.wm, emitted_wall_ms)

    def process_chunk_arrival(
        self, chunk: dict, arrival_wall_ms: Optional[int] = None, emitted_wall_ms: int = 0
    ) -> Tuple[List[dict], List[dict]]:
        s = int(chunk["start_event_ms"])
        if s in self.seen:
            self.duplicates += 1
            self._bucket(s).duplicates += 1
            return self.release(self.wm, emitted_wall_ms)

        self.seen.add(s)
        if self.last_end is not None and s < self.last_end:
            self.too_late += 1
            self._bucket(s).chunks_too_late += 1
            self.late_chunks_out.append({
                "run_id": self.run_id,
                "seed_id": self.seed_id,
                "start_event_ms": s,
                "last_processed_end_ms": int(self.last_end),
                "lateness_ms": int(self.last_end - s),
                "arrival_wall_ms": int(arrival_wall_ms) if arrival_wall_ms is not None else int(emitted_wall_ms),
            })
            return self.release(self.wm, emitted_wall_ms)

        fs = float(chunk.get("sampling_rate", dsp.SAMPLING_RATE))
        end_ms = s + int(round(len(chunk["samples"]) * 1000.0 / fs))
        rec = dict(chunk)
        if arrival_wall_ms is not None:
            rec["_arrival_wall_ms"] = int(arrival_wall_ms)
        self.buf[s] = rec
        if end_ms > self.wm:
            self.wm = end_ms
        return self.release(self.wm, emitted_wall_ms)

    def flush_all(self, emitted_wall_ms: int = 0) -> Tuple[List[dict], List[dict]]:
        """Drain remaining buffer & open minute buckets (end of fixture / bounded stream)."""
        return self.release(float("inf"), emitted_wall_ms)

    def next_timer_ms(self) -> Optional[int]:
        """Earliest event-time at which buffered chunks or open health buckets become releasable."""
        candidates: List[int] = []
        for s, c in self.buf.items():
            fs = float(c.get("sampling_rate", dsp.SAMPLING_RATE))
            dur = int(round(len(c["samples"]) * 1000.0 / fs))
            candidates.append(s + dur + self.lateness_ms)
        for m in self.health.keys():
            candidates.append(m + MINUTE_MS + self.lateness_ms)
        return min(candidates) if candidates else None
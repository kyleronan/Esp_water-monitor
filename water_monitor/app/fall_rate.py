"""Pump-off fall rate: how fast pressure falls in a draw's first seconds,
before a booster pump starts.

At rest a booster-pump home holds its pipes at the pump's pressure, and a draw
empties that store before the pump starts. The fall rate is set by the
fixture's own flow, so a fixed-valve appliance (humidifier, ice maker) falls at
nearly the same rate every time and the home's own labels pin a narrow band
that nothing else shares. Measured 2026-10-30: humidifier 0.68-0.75 psi/s on
the ESP captures, the next-slowest labelled fixture 1.1+; a ~0.3 L humidifier
fill often ends before the pump starts, so the meter sees a sliver of it and
the shape tiers abstain, while the fall rate is unchanged.

Read from the ESP's 50 Hz pressure capture: live at full detail, and in the
backfill from the capture binned as ``event_waveforms`` stores it. Up to 1000
samples (20 s) the stored bins ARE the samples, so both read the same number;
a longer draw's bins are too coarse for a fall that lasts ~2 s (a shower's are
~1.2 s), so only the live path rates it. No 50 Hz capture → None.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

log = logging.getLogger(__name__)

# The fit window: from 1 psi below the settled pressure down to 7 psi below it,
# for at most 25 s. It stops early when the pump starts (a rise above the
# running minimum) or the fall stalls (the draw ended before the pump started).
FALL_START_BELOW_PSI: float = 1.0
FALL_WINDOW_PSI: float = 7.0
FALL_MAX_SECONDS: float = 25.0
PUMP_START_RISE_PSI: float = 0.8
STALL_PSI_PER_S: float = 0.15
# A rate needs this much fall to mean anything. A draw starting from a pressure
# the pump has not restored falls ~1 psi before the pump starts and gets None.
# A toilet falls the whole 7 psi window in under a second (~8 psi/s), so the
# span floor sits well below that (15 samples at 50 Hz).
MIN_POINTS: int = 4
MIN_FALL_PSI: float = 2.0
MIN_SPAN_S: float = 0.3

# A fixture type gets a band only when the home's labels make it trustworthy:
# enough labels, a tight spread (p10-p90 within 20 % of the median), and at
# least 95 % of the labelled rates inside the padded band belonging to it.
BAND_MIN_LABELS: int = 12
BAND_MAX_SPREAD: float = 0.20
BAND_PAD: float = 0.08
BAND_MIN_PRECISION: float = 0.95
# A draw whose top steady level (steady_flow.py) is over 1.5x the type's p99
# had something bigger open in it: the fall is measured before anything else
# opens, so a tap opened mid-fill keeps the humidifier's rate, and the tap,
# which used more water, gets the credit. Not size: a fixture with no fixed
# fill (a bypass humidifier, a steam unit's drain cycle) runs as long as it
# runs, and the plateau, read through the pump's refill surge, was no better.
BAND_FLOW_PAD: float = 1.5
# Like the toilet veto: whatever tier names a banded type, the draw must fit
# that type's labelled draws, its fall rate within 15 % of the band.
VETO_MARGIN: float = 0.15
# The full comparison's verdict is overruled only when that fixture's own
# labelled draws (12+ with a rate) never fell within 20 % of this rate.
RANGE_PAD: float = 0.20

# Types never given a band: the catch-all and the internal leak-test tag.
_NO_BAND_TYPES = frozenset({"other", "leak_test"})

# Why a veto credits the k-NN's next answer (``next_best``) instead of
# abstaining: the draw that used more water gets it.
BIGGER_FLOW = "a bigger flow ran alongside it"


def fall_rate(samples: Sequence[Tuple[float, float]],
              idle_psi: Optional[float]) -> Optional[float]:
    """Least-squares fall rate (psi/s, positive) over the pump-off fall.

    ``samples`` are time-ordered ``(seconds, psi)``; ``idle_psi`` is the
    settled pressure before the draw. None when there is no usable fall.
    """
    if idle_psi is None or not samples:
        return None
    start = idle_psi - FALL_START_BELOW_PSI
    floor = idle_psi - FALL_WINDOW_PSI
    i0 = next((i for i, (_, v) in enumerate(samples) if v < start), None)
    if i0 is None:
        return None
    t0 = samples[i0][0]
    lo = samples[i0][1]
    ts: List[float] = []
    vs: List[float] = []
    j = 0           # ts[:j] are the points at least 1 s before the current one
    for t, v in samples[i0:]:
        if v > lo + PUMP_START_RISE_PSI or v < floor or t - t0 > FALL_MAX_SECONDS:
            break
        while j < len(ts) and t - ts[j] >= 1.0:
            j += 1
        if j and vs[j - 1] - v < STALL_PSI_PER_S:
            break
        lo = min(lo, v)
        ts.append(t)
        vs.append(v)
    if (len(ts) < MIN_POINTS or vs[0] - vs[-1] < MIN_FALL_PSI
            or ts[-1] - ts[0] < MIN_SPAN_S):
        return None
    n = len(ts)
    mx, my = sum(ts) / n, sum(vs) / n
    sxx = sum((x - mx) ** 2 for x in ts)
    if sxx <= 0:
        return None
    slope = sum((x - mx) * (y - my) for x, y in zip(ts, vs)) / sxx
    return round(-slope, 3) if slope < 0 else None


def fall_rate_from_series(values: Sequence[float], hz: float,
                          idle_psi: Optional[float]) -> Optional[float]:
    """Fall rate from a full-detail capture sampled at a fixed ``hz``."""
    if not values or not hz or hz <= 0:
        return None
    return fall_rate([(i / hz, float(v)) for i, v in enumerate(values)],
                     idle_psi)


def fall_rate_from_bins(pmin: Sequence[float], pmax: Sequence[float],
                        src_n: Optional[int], src_hz: Optional[float],
                        idle_psi: Optional[float]) -> Optional[float]:
    """Fall rate from a min/max-binned pressure capture of ``src_n`` samples
    at a fixed ``src_hz`` (the event_waveforms layout). Each bin is read at
    its midpoint in time and value."""
    if (not pmin or len(pmin) != len(pmax) or not src_n or not src_hz
            or src_hz <= 0):
        return None
    dt = src_n / src_hz / len(pmin)
    samples = [((i + 0.5) * dt, (a + b) / 2.0)
               for i, (a, b) in enumerate(zip(pmin, pmax))]
    return fall_rate(samples, idle_psi)


@dataclass(frozen=True)
class FallBand:
    """One fixture type's band, fitted from the home's labels."""
    fixture_type: str
    lo: float
    hi: float
    n: int
    max_flow_lpm: Optional[float] = None


def _q(xs: Sequence[float], p: float) -> float:
    return xs[int(round(p * (len(xs) - 1)))]


def fit_bands(labelled: Iterable[Tuple[str, Optional[float],
                                       Optional[float]]]
              ) -> Dict[str, FallBand]:
    """``(type, rate, top steady flow)`` per labelled draw → the trustworthy
    bands. The rate band reads the labels that have a rate; the flow cap
    reads every label of the type, since a long draw such as a humidifier's
    drain cycle often starts with the pump already running and has none.

    Two bands that overlap each other are both dropped: a rate in the shared
    stretch could be either, and the precision test only sees labels."""
    by_type: Dict[str, List[float]] = {}
    flows: Dict[str, List[float]] = {}
    for t, rate, top in labelled:
        if not t:
            continue
        if rate is not None and rate > 0:
            by_type.setdefault(t, []).append(float(rate))
        if top is not None:
            flows.setdefault(t, []).append(float(top))
    bands: Dict[str, FallBand] = {}
    for t, xs in by_type.items():
        if t in _NO_BAND_TYPES or len(xs) < BAND_MIN_LABELS:
            continue
        rates = sorted(xs)
        p10, p50, p90 = _q(rates, 0.10), _q(rates, 0.50), _q(rates, 0.90)
        if p50 <= 0 or (p90 - p10) / p50 > BAND_MAX_SPREAD:
            continue
        lo, hi = p10 * (1 - BAND_PAD), p90 * (1 + BAND_PAD)
        own = sum(1 for r in rates if lo <= r <= hi)
        foreign = sum(1 for t2, ys in by_type.items() if t2 != t
                      for r in ys if lo <= r <= hi)
        if own == 0 or own / (own + foreign) < BAND_MIN_PRECISION:
            continue
        tops = sorted(flows.get(t, []))
        max_flow = round(_q(tops, 0.99) * BAND_FLOW_PAD, 3) if tops else None
        bands[t] = FallBand(t, round(lo, 3), round(hi, 3), len(xs), max_flow)
    overlapping = {a for a in bands for b in bands
                   if a != b and bands[a].lo <= bands[b].hi
                   and bands[b].lo <= bands[a].hi}
    return {t: b for t, b in bands.items() if t not in overlapping}


def fit_ranges(labelled: Iterable[Tuple[str, Optional[float],
                                        Optional[float]]]
               ) -> Dict[str, Tuple[float, float]]:
    """Each type's padded min-max labelled rate, where 12+ labels have one.
    A mislabel only widens it, which makes an override rarer, never wronger."""
    by_type: Dict[str, List[float]] = {}
    for t, rate, *_ in labelled:
        if t and t not in _NO_BAND_TYPES and rate is not None and rate > 0:
            by_type.setdefault(t, []).append(float(rate))
    return {t: (round(min(xs) * (1 - RANGE_PAD), 3),
                round(max(xs) * (1 + RANGE_PAD), 3))
            for t, xs in by_type.items() if len(xs) >= BAND_MIN_LABELS}


@dataclass(frozen=True)
class FallBands:
    """A circuit's bands and the start of the supply regime they describe.
    A pump swap changes every rate, so neither the labels nor the draws
    before ``since`` take part.

    The ladder runs its full comparison first; then ``veto`` drops a banded
    type that does not fit, and ``settle`` names a draw the comparison left
    unnamed, or named a fixture whose labelled draws never fall this slowly."""
    bands: Dict[str, FallBand]
    since: Optional[str]
    ranges: Dict[str, Tuple[float, float]] = field(default_factory=dict)

    def _in_regime(self, features: dict, start_ts: Optional[str]) -> bool:
        ts = start_ts or features.get("start_ts")
        return not self.since or bool(ts and ts >= self.since)

    @staticmethod
    def _misfit(band: FallBand, features: dict) -> Optional[str]:
        top = features.get("steady_flow_top_lpm")
        if (band.max_flow_lpm is not None and top is not None
                and top > band.max_flow_lpm):
            return BIGGER_FLOW
        return None

    def hit(self, features: dict, start_ts: Optional[str] = None
            ) -> Optional[str]:
        """The one type whose band holds this draw's fall rate, or None.

        Blind to the artifact flags on purpose: the meter-floor rule asks this
        BEFORE deciding whether to zero a draw (a fill that ends before the
        pump starts registers as a sliver, yet fell at the fixture's rate)."""
        rate = features.get("pump_off_fall_psi_s")
        if not self.bands or rate is None or rate <= 0:
            return None
        if not self._in_regime(features, start_ts):
            return None
        hits = [b for b in self.bands.values() if b.lo <= rate <= b.hi]
        if len(hits) != 1 or self._misfit(hits[0], features):
            return None
        return hits[0].fixture_type

    def veto(self, features: dict, verdict: Optional[str]) -> Optional[str]:
        """Why ``verdict`` (a banded type) cannot be this draw, or None."""
        band = self.bands.get(verdict) if verdict else None
        if band is None or not self._in_regime(features, None):
            return None
        rate = features.get("pump_off_fall_psi_s")
        if rate is not None and rate > 0 and not (
                band.lo * (1 - VETO_MARGIN) <= rate
                <= band.hi * (1 + VETO_MARGIN)):
            return "fell outside its rate band"
        return self._misfit(band, features)

    def settle(self, features: dict, verdict: Optional[str]) -> Optional[str]:
        """The banded type to name instead of ``verdict``, or None to keep it.
        Only an abstain, or a fixture whose labelled rates rule this one out,
        gives way; a type with too few rated labels is never overruled."""
        band_type = self.hit(features)
        if band_type is None or band_type == verdict:
            return None
        if verdict is None:
            return band_type
        rng = self.ranges.get(verdict)
        rate = features["pump_off_fall_psi_s"]
        if rng is None or rng[0] <= rate <= rng[1]:
            return None
        return band_type


NO_BANDS = FallBands({}, None)


def next_best(conn: sqlite3.Connection, circuit: str, features: dict,
              vetoed: str) -> Tuple[Optional[str], Optional[str]]:
    """``(type, via)`` the k-NN names with ``vetoed`` ruled out, under the
    live ladder's lone-cycle guard; ``(None, None)`` when it abstains."""
    from .database import match_event_to_signature_knn
    from .event_rules import CYCLE_ONLY_FIXTURE_TYPES
    hit = match_event_to_signature_knn(conn, circuit, features, exclude=vetoed)
    if hit is None or hit["fixture_type"] in CYCLE_ONLY_FIXTURE_TYPES:
        return None, None
    return hit["fixture_type"], ("knn_invariant"
                                 if hit.get("match_source")
                                 == "invariant_features" else "knn")


def load_bands(conn: sqlite3.Connection, circuit: str) -> FallBands:
    """Fit the circuit's bands from the home's own labels (machine-propagated
    cycle and anchor labels excluded) in the current supply regime."""
    since = None
    try:
        row = conn.execute(
            "SELECT started_at FROM supply_regime WHERE ended_at IS NULL "
            "ORDER BY started_at DESC LIMIT 1").fetchone()
        since = row[0] if row else None
    except sqlite3.OperationalError:
        since = None
    sql = ("SELECT user_fixture_type, pump_off_fall_psi_s, steady_flow_top_lpm "
           "FROM events WHERE circuit = ? AND user_fixture_type IS NOT NULL "
           "AND COALESCE(user_ignored, 0) = 0 "
           "AND COALESCE(fixture_label_source, 'direct') NOT IN ('anchor', 'cycle')")
    params: list = [circuit]
    if since:
        sql += " AND start_ts >= ?"
        params.append(since)
    try:
        rows = [tuple(r) for r in conn.execute(sql, params).fetchall()]
    except sqlite3.OperationalError:          # pre-migration schema
        return NO_BANDS
    return FallBands(fit_bands(rows), since, fit_ranges(rows))


def backfill_from_waveforms(conn: sqlite3.Connection,
                            batch: int = 500) -> Tuple[int, int]:
    """Compute ``pump_off_fall_psi_s`` for every event that has a stored 50 Hz
    capture and none yet. Returns ``(examined, set)``. A row that gets a rate
    has its verdict stamp released, since the rate is a classifier input."""
    rows = conn.execute(
        "SELECT e.id, e.pre_event_pressure_psi, w.pressure_min_json, "
        "       w.pressure_max_json, w.press_src_n, w.press_src_hz "
        "FROM events e JOIN event_waveforms w ON w.event_id = e.id "
        "WHERE e.pump_off_fall_psi_s IS NULL AND w.press_src_hz IS NOT NULL "
        "  AND e.pre_event_pressure_psi IS NOT NULL").fetchall()
    examined = done = 0
    pending: List[Tuple[float, str]] = []
    for eid, idle, pmin_j, pmax_j, n, hz in rows:
        examined += 1
        try:
            rate = fall_rate_from_bins(json.loads(pmin_j), json.loads(pmax_j),
                                       n, hz, idle)
        except (ValueError, TypeError):
            rate = None
        if rate is None:
            continue
        pending.append((rate, eid))
        if len(pending) >= batch:
            done += _flush(conn, pending)
            pending = []
    done += _flush(conn, pending)
    return examined, done


def _flush(conn: sqlite3.Connection, pending: List[Tuple[float, str]]) -> int:
    if not pending:
        return 0
    conn.executemany(
        "UPDATE events SET pump_off_fall_psi_s = ?, verdict_stamp = NULL "
        "WHERE id = ?", pending)
    conn.commit()
    return len(pending)

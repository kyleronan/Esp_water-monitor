"""Steady flow: the rate a draw runs at, read only where the meter reads it.

A booster-pump home keeps water under pressure in the pipes beyond the meter.
While the pump is off a draw empties that store and the meter sees about half
the flow (fall_rate.py); when the pump restarts it refills the store through
the meter, which reads 3-6 L/min for a few seconds, often after the fixture has
shut. A short low-flow draw (a humidifier top-up) can be nothing but those two
phases, so the plateau (``flow_plateau_lpm``) reads one or the other.

A sample is trusted when the water going into or out of that store is under a
quarter of the meter's reading. Measured 2026-10-31 on 394 labelled ESP
captures: big fixtures keep their plateau (2 of 225 move over 20 %), labelled
humidifier draws read 0.82-1.32 L/min (the plateau read 0.40-2.18). Where the
pressure barely moves (city water) every sample is trusted.

None when under 2 s is trusted, or when the trusted flow sits at two levels
(two fixtures in one draw). ``top`` is kept for those: a humidifier fill with a
washer or tap opened alongside shows a top level its own draws never reach.
Read like fall_rate.py: live at full detail, and in the backfill from the
capture as ``event_waveforms`` bins it (the same samples up to 1000).
"""

from __future__ import annotations

import json
import logging
import sqlite3
from statistics import median
from typing import List, Optional, Sequence, Tuple

log = logging.getLogger(__name__)

# The pipes beyond the meter hold 11.4 mL per psi (2026-10-30, pump-on flow vs
# the pump-off fall rate), so 1 psi/s moves 0.68 L/min the meter does not see.
STORE_ML_PER_PSI: float = 11.4
TRUST_SHARE: float = 0.25
# Long enough to average out the pump's ~1 s pressure ripple at high flow.
SLOPE_WINDOW_S: float = 2.0
MIN_TRUSTED_S: float = 2.0
# Two levels: the trusted p90 over 4x the p10, with 2 s or more near each. A
# humidifier fill (~1 L/min) with a tap (4.4) alongside is over it; 1 of 24
# labelled showers (spout, then head) is too.
TWO_LEVEL_RATIO: float = 4.0
LEVEL_BAND: float = 1.3
MIN_LEVEL_S: float = 2.0


def steady_flow(flow: Sequence[float], pressure: Sequence[float], dt: float
                ) -> Tuple[Optional[float], Optional[float]]:
    """``(steady, top)`` L/min from time-aligned flow (L/min) and pressure
    (psi) samples ``dt`` seconds apart. ``top`` is the trusted p90. Both are
    None when under ``MIN_TRUSTED_S`` is trusted; ``steady`` also is when the
    trusted flow sits at two levels."""
    n = len(flow)
    if not n or len(pressure) != n or dt <= 0:
        return None, None
    last = next((i for i in range(n - 1, -1, -1) if flow[i] > 0), None)
    if last is None:
        return None, None
    # The pulse meter repeats its last rate until it times out.
    end = last
    while end > 0 and flow[end - 1] == flow[last]:
        end -= 1
    k = max(1, round(SLOPE_WINDOW_S / 2 / dt))
    lpm_per_psi_s = STORE_ML_PER_PSI * 60 / 1000
    trusted: List[float] = []
    for i in range(end):
        q = flow[i]
        if q <= 0:
            continue
        a, b = max(0, i - k), min(n - 1, i + k)
        slope = (pressure[b] - pressure[a]) / ((b - a) * dt) if b > a else 0.0
        if abs(lpm_per_psi_s * slope) <= TRUST_SHARE * q:
            trusted.append(q)
    if len(trusted) * dt < MIN_TRUSTED_S:
        return None, None
    v = sorted(trusted)
    lo, top = v[len(v) // 10], v[9 * len(v) // 10]
    if (top > TWO_LEVEL_RATIO * lo
            and sum(x <= lo * LEVEL_BAND for x in v) * dt >= MIN_LEVEL_S
            and sum(x >= top / LEVEL_BAND for x in v) * dt >= MIN_LEVEL_S):
        return None, round(top, 3)
    mid = median(v)
    return round(median([x for x in v if x >= mid]), 3), round(top, 3)


def steady_flow_from_bins(fmin: Sequence[float], fmax: Sequence[float],
                          pmin: Sequence[float], pmax: Sequence[float],
                          src_n: Optional[int], src_hz: Optional[float]
                          ) -> Tuple[Optional[float], Optional[float]]:
    """``steady_flow`` from a min/max-binned capture of ``src_n`` samples at
    ``src_hz`` (the event_waveforms layout), each bin read at its midpoint."""
    if (not fmin or not len(fmin) == len(fmax) == len(pmin) == len(pmax)
            or not src_n or not src_hz or src_hz <= 0):
        return None, None
    return steady_flow([(a + b) / 2.0 for a, b in zip(fmin, fmax)],
                       [(a + b) / 2.0 for a, b in zip(pmin, pmax)],
                       src_n / src_hz / len(fmin))


def backfill_from_waveforms(conn: sqlite3.Connection,
                            batch: int = 500) -> Tuple[int, int]:
    """Read the steady flow off every stored 50 Hz capture not yet read.
    Returns ``(examined, set)``. A draw with no trusted stretch keeps NULLs.
    The top level is a classifier input, so a row that gets one has its
    verdict stamp released."""
    rows = conn.execute(
        "SELECT e.id, w.flow_min_json, w.flow_max_json, w.pressure_min_json, "
        "       w.pressure_max_json, w.flow_src_n, w.flow_src_hz "
        "FROM events e JOIN event_waveforms w ON w.event_id = e.id "
        "WHERE e.steady_flow_top_lpm IS NULL AND w.flow_src_hz IS NOT NULL "
        "  AND w.press_src_hz IS NOT NULL").fetchall()
    examined = done = 0
    pending: List[Tuple[Optional[float], float, str]] = []
    for eid, fmin_j, fmax_j, pmin_j, pmax_j, n, hz in rows:
        examined += 1
        try:
            steady, top = steady_flow_from_bins(
                json.loads(fmin_j), json.loads(fmax_j), json.loads(pmin_j),
                json.loads(pmax_j), n, hz)
        except (ValueError, TypeError):
            continue
        if top is None:
            continue
        pending.append((steady, top, eid))
        if len(pending) >= batch:
            done += _flush(conn, pending)
            pending = []
    done += _flush(conn, pending)
    return examined, done


def _flush(conn: sqlite3.Connection,
           pending: List[Tuple[Optional[float], float, str]]) -> int:
    if not pending:
        return 0
    conn.executemany(
        "UPDATE events SET steady_flow_lpm = ?, steady_flow_top_lpm = ?, "
        "verdict_stamp = NULL WHERE id = ?", pending)
    conn.commit()
    return len(pending)

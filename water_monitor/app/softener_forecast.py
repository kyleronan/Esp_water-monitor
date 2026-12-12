"""When will the water softener next regenerate?

A metered (demand-initiated) softener regenerates after a fixed volume of
water has gone through it, then waits for its scheduled start time. So the
forecast is arithmetic on water this add-on already measures:

  * REGENS — the softener sessions the add-on names (``water_softener``),
    grouped by time into one regen each, with that regen's own volume.
  * CYCLE SIZE — the water used on the softener circuit between the end of one
    regen and the start of the next, averaged over the cycles between the last
    7 regens with the newest counting most (1.0, 0.9, 0.8 ... going back). Two
    regens give a rough first figure (one cycle); every new regen re-learns it,
    so a change to the softener's setting is picked up over a few regens. It is learned in the add-on's own volume accounting,
    so it needs no rated capacity. An operator override wins.
  * USED SINCE — the same water since the latest regen.
  * NEXT — when the remaining volume runs out at the last week's pace, rolled
    forward to the softener's next scheduled start (on the softener's own
    clock, which may ignore daylight saving).

A regen the add-on failed to name makes the gap across it twice as big, so
cycles far above the typical one are dropped before the median is taken.
"""
from __future__ import annotations

import logging
import sqlite3
import statistics
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from .event_rules import parse_hhmm_to_minutes, softener_clock_tz

log = logging.getLogger(__name__)

L_PER_GAL = 3.785411784

# Softener events further apart than this are different regens (a session is
# at most 3.5 h, see event_rules._SOFTENER_MAX_SPAN_MIN).
_SESSION_GAP = timedelta(hours=4)
# A real regen is ~220 L of backwash plus ~45 L of brine; a smaller group of
# "softener" events is a mislabel, not a regen.
MIN_REGEN_LITRES = 100.0
# History scanned for regens; cycles are 11-19 days apart.
_LOOKBACK_DAYS = 150
# The cycle size comes from the last REGENS_FOR_CYCLE regens (6 cycles); two
# regens (one cycle) are enough for a rough first figure. The newest cycle
# weighs 1.0 and each older one RECENCY_STEP less.
REGENS_FOR_CYCLE = 7
MIN_REGENS = 2
RECENCY_STEP = 0.1
# A gap this far above / below the typical cycle is a missed regen / a partial
# one and is left out of the median.
_CYCLE_KEEP = (0.6, 1.5)
USE_WINDOW_DAYS = 7
_MIN_DAILY_USE_L = 1.0

_SOFTENER = "COALESCE(user_fixture_type, matched_fixture_type, '') = 'water_softener'"
_LITRES = "COALESCE(volume_litres_effective, volume_litres, 0)"

PREFIX = "sensor.water_monitor_softener_"


@dataclass
class Regen:
    start: datetime
    end: datetime
    start_raw: str
    end_raw: str
    litres: float


@dataclass
class Forecast:
    last_regen: Regen
    litres_since: float
    cycle_litres: Optional[float]          # None = nothing learned and no override
    cycle_source: str                      # 'override' | 'learned' | 'none'
    cycles_used: int
    daily_litres: float
    next_regen: Optional[datetime]
    remaining_litres: Optional[float]


def _dt(v) -> Optional[datetime]:
    try:
        d = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d


def find_regens(conn: sqlite3.Connection, circuit: str,
                now: datetime) -> List[Regen]:
    """The regens on ``circuit`` over the lookback, oldest first."""
    since = (now - timedelta(days=_LOOKBACK_DAYS)).isoformat()
    rows = conn.execute(
        f"SELECT start_ts, end_ts, {_LITRES} AS litres FROM events "
        f"WHERE circuit = ? AND start_ts >= ? AND start_ts <= ? AND {_SOFTENER} "
        "ORDER BY start_ts ASC", (circuit, since, now.isoformat())).fetchall()
    groups: List[List[Tuple[datetime, datetime, str, str, float]]] = []
    for r in rows:
        s = _dt(r["start_ts"])
        if s is None:
            continue
        e = _dt(r["end_ts"]) or s
        item = (s, e, r["start_ts"], r["end_ts"] or r["start_ts"],
                float(r["litres"] or 0.0))
        if groups and s - max(g[1] for g in groups[-1]) <= _SESSION_GAP:
            groups[-1].append(item)
        else:
            groups.append([item])
    out: List[Regen] = []
    for g in groups:
        litres = sum(i[4] for i in g)
        if litres < MIN_REGEN_LITRES:
            continue
        first = min(g, key=lambda i: i[0])
        last = max(g, key=lambda i: i[1])
        out.append(Regen(first[0], last[1], first[2], last[3], litres))
    return out


def _litres_between(conn: sqlite3.Connection, circuit: str, after_raw: str,
                    before_raw: Optional[str]) -> float:
    """Softener-circuit water that is not the softener itself, between two
    stored timestamps (compared as stored, so the formats always agree)."""
    sql = (f"SELECT COALESCE(SUM({_LITRES}), 0) FROM events "
           f"WHERE circuit = ? AND start_ts > ? AND NOT ({_SOFTENER})")
    params: list = [circuit, after_raw]
    if before_raw is not None:
        sql += " AND start_ts < ?"
        params.append(before_raw)
    return float(conn.execute(sql, params).fetchone()[0] or 0.0)


def _typical(values: List[float]) -> Optional[Tuple[float, int]]:
    """Recency-weighted average of the cycles (oldest first), after dropping
    any far from their median."""
    if not values:
        return None
    m = statistics.median(values)
    weighted = [(v, 1.0 - RECENCY_STEP * age)
                for age, v in enumerate(reversed(values))]
    keep = [(v, w) for v, w in weighted
            if _CYCLE_KEEP[0] * m <= v <= _CYCLE_KEEP[1] * m] or weighted
    return (sum(v * w for v, w in keep) / sum(w for _, w in keep), len(keep))


def _next_start(after: datetime, start_min: int, clock) -> datetime:
    """The first scheduled regen start strictly after ``after``."""
    local = after.astimezone(clock)
    cand = datetime(local.year, local.month, local.day, start_min // 60,
                    start_min % 60, tzinfo=clock)
    if cand.astimezone(timezone.utc) <= after:
        nxt = local.date() + timedelta(days=1)
        cand = datetime(nxt.year, nxt.month, nxt.day, start_min // 60,
                        start_min % 60, tzinfo=clock)
    return cand.astimezone(timezone.utc)


def compute_forecast(conn: sqlite3.Connection, prof, now: datetime,
                     home_tz) -> Optional[Forecast]:
    """The forecast, or None when softener tracking is off or no regen has been
    seen yet. ``prof`` is the home_profile row."""
    if prof is None or not prof["has_water_softener"]:
        return None
    circuit = prof["softener_circuit"] or "main"
    regens = find_regens(conn, circuit, now)
    if not regens:
        return None
    last = regens[-1]

    recent = regens[-REGENS_FOR_CYCLE:]
    gaps = [_litres_between(conn, circuit, a.end_raw, b.start_raw)
            for a, b in zip(recent, recent[1:])]
    typical = _typical(gaps) if len(recent) >= MIN_REGENS else None
    try:
        override_gal = prof["softener_gallons_per_regen"]
    except (KeyError, IndexError):
        override_gal = None
    if override_gal:
        cycle, source, used = float(override_gal) * L_PER_GAL, "override", 0
    elif typical:
        cycle, source, used = typical[0], "learned", typical[1]
    else:
        cycle, source, used = None, "none", 0

    since = _litres_between(conn, circuit, last.end_raw, now.isoformat())
    week_ago = (now - timedelta(days=USE_WINDOW_DAYS)).isoformat()
    week = _litres_between(conn, circuit, week_ago, now.isoformat())
    daily = week / USE_WINDOW_DAYS

    remaining = None if cycle is None else max(cycle - since, 0.0)
    nxt = None
    start_min = parse_hhmm_to_minutes(prof["softener_regen_start"])
    if remaining is not None and start_min is not None:
        clock = softener_clock_tz(prof, home_tz) or timezone.utc
        if remaining <= 0:
            crossing = now
        elif daily >= _MIN_DAILY_USE_L:
            crossing = now + timedelta(days=remaining / daily)
        else:
            crossing = None
        if crossing is not None:
            nxt = _next_start(crossing, start_min, clock)
    return Forecast(last, since, cycle, source, used, daily, nxt, remaining)


def _gal(litres: Optional[float]) -> Any:
    return "unknown" if litres is None else round(litres / L_PER_GAL)


def _ts(d: Optional[datetime]) -> str:
    return "unknown" if d is None else d.astimezone(timezone.utc).isoformat()


def to_ha_states(fc: Optional[Forecast]) -> Dict[str, Tuple[Any, dict]]:
    """{entity_id: (state, attributes)} for the five sensors. A None forecast
    publishes 'unknown' rather than leaving stale values up."""
    gal = {"unit_of_measurement": "gal", "device_class": "water",
           "icon": "mdi:water-percent"}
    when = {"device_class": "timestamp", "icon": "mdi:calendar-clock"}
    if fc is None:
        return {
            PREFIX + "gallons_until_regen": (
                "unknown", {**gal, "friendly_name": "Softener gallons until regen"}),
            PREFIX + "gallons_since_regen": (
                "unknown", {**gal, "friendly_name": "Softener gallons since regen"}),
            PREFIX + "gallons_per_cycle": (
                "unknown", {**gal, "friendly_name": "Softener gallons per cycle"}),
            PREFIX + "next_regen": (
                "unknown", {**when, "friendly_name": "Softener next regen"}),
            PREFIX + "last_regen": (
                "unknown", {**when, "friendly_name": "Softener last regen"}),
        }
    why = {"cycle_source": fc.cycle_source, "cycles_used": fc.cycles_used,
           "rough_estimate": fc.cycle_source == "learned" and fc.cycles_used < 2,
           "daily_gallons": round(fc.daily_litres / L_PER_GAL, 1)}
    return {
        PREFIX + "gallons_until_regen": (_gal(fc.remaining_litres), {
            **gal, **why, "friendly_name": "Softener gallons until regen",
            "next_regen": _ts(fc.next_regen)}),
        PREFIX + "gallons_since_regen": (_gal(fc.litres_since), {
            **gal, "friendly_name": "Softener gallons since regen"}),
        PREFIX + "gallons_per_cycle": (_gal(fc.cycle_litres), {
            **gal, "cycle_source": fc.cycle_source,
            "cycles_used": fc.cycles_used,
            "friendly_name": "Softener gallons per cycle"}),
        PREFIX + "next_regen": (_ts(fc.next_regen), {
            **when, "friendly_name": "Softener next regen"}),
        PREFIX + "last_regen": (_ts(fc.last_regen.start), {
            **when, "friendly_name": "Softener last regen",
            "regen_gallons": round(fc.last_regen.litres / L_PER_GAL),
            "ended": _ts(fc.last_regen.end)}),
    }

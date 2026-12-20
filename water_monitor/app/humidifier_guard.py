"""
The home's humidifier and the Micro Leak Test.

Hold: the add-on never switches the humidifier itself. It turns on
``binary_sensor.water_monitor_leak_test_hold`` PAUSE_SETTLE_S before the valve
closes and off once the post-restore watch is over, and an HA automation (the
bundled blueprint, or the home's own) pauses the humidifier for that span — so
its fill can neither interrupt the test nor land in the reopen slug (a slug
over the demand bar turns a real leak into "water in use").

Gaps (no hold, a running sensor set): a scheduled test waits for a gap in
the humidifier's cycle that its own history says is long enough, and stops
("Not run — humidifier started") if it starts anyway; the next gap is tried.

Sensor: whether it ran while the valve was closed is recorded on the try's
row. It explains an abort and earns a failed scheduled test its remaining
tries; it never changes a result, a verdict or an alert.
"""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

log = logging.getLogger(__name__)

HOLD_ENTITY = "binary_sensor.water_monitor_leak_test_hold"
_HOLD_ATTRS = {"friendly_name": "Water Monitor leak test hold",
               "device_class": "running", "icon": "mdi:water-off"}
# The blueprint lives in the repo; HA imports it from GitHub.
BLUEPRINT_URL = ("https://github.com/kyleronan/Esp_water-monitor/blob/main/"
                 "blueprints/automation/water_monitor/"
                 "pause_humidifier_during_leak_tests.yaml")
RUNNING_DOMAINS = ("humidifier", "binary_sensor", "sensor")
DEFAULT_RUNNING_W: float = 10.0
# A fill already under way when the hold starts has to stop before the
# add-on's own "water in use" check; the flow rate holds 10 s after flow ends.
PAUSE_SETTLE_S: float = 20.0
# Gaps. An off blip under GAP_MERGE_S is part of the run around it; gaps are
# learned from GAP_HISTORY_DAYS of HA history, near the hour of the test when
# there are enough of them. A scheduled test looks for a gap for GAP_WAIT.
GAP_MERGE_S: float = 60.0
GAP_HISTORY_DAYS: int = 14
GAP_MIN_SAMPLES: int = 10
GAP_WAIT = timedelta(minutes=60)
HUMIDIFIER_STARTED = "Not run — humidifier started"
HUMIDIFIER_RUNNING = "Not run — humidifier was running"
NO_GAP = "Not run — humidifier gave no long enough gap"

# The longest try is ~36 min (settle + 30 min test + slack + 2 min reopen
# watch); past this the hold ends even mid-test.
MAX_HOLD = timedelta(minutes=45)

_UNKNOWN = ("unavailable", "unknown", "", None)


@dataclass
class HumidifierConfig:
    circuit: Optional[str]
    pause: bool
    running_entity: Optional[str]
    running_w: float


def _col(prof, key, default=None):
    try:
        return prof[key] if key in prof.keys() else default
    except (KeyError, IndexError, AttributeError):
        return default


def config_from_profile(prof) -> Optional[HumidifierConfig]:
    """The humidifier settings, or None when none are set."""
    if prof is None:
        return None
    pause = bool(_col(prof, "humidifier_pause_for_tests") or 0)
    running = (_col(prof, "humidifier_running_entity") or "").strip() or None
    if not pause and not running:
        return None
    return HumidifierConfig(
        circuit=_col(prof, "humidifier_circuit") or None,
        pause=pause,
        running_entity=running,
        running_w=float(_col(prof, "humidifier_running_w") or DEFAULT_RUNNING_W))


def applies_to(cfg: HumidifierConfig, circuit: str, first_circuit: str) -> bool:
    """True when ``circuit`` is the humidifier's (unset = the first circuit)."""
    return (cfg.circuit or first_circuit) == circuit


def running_from_state(state: Optional[dict], running_w: float = DEFAULT_RUNNING_W
                       ) -> Optional[bool]:
    """Is it running, from an HA state object? None = no usable reading.
    A humidifier.* that is merely on is enabled, not running: only its
    ``action`` says that, and one without it gives no reading."""
    if not state:
        return None
    s = state.get("state")
    if s in _UNKNOWN:
        return None
    domain = (state.get("entity_id") or "").split(".", 1)[0]
    if domain == "humidifier":
        if s == "off":
            return False
        action = (state.get("attributes") or {}).get("action")
        return None if action in _UNKNOWN else action == "humidifying"
    if domain == "sensor":
        try:
            return float(s) > running_w
        except (TypeError, ValueError):
            return None
    return s == "on"


@dataclass
class HumidifierTry:
    """What one leak-test try did to, and saw of, the humidifier."""
    cfg: HumidifierConfig
    control: Optional[str] = None      # held | unavailable (HA did not take it)
    abort_on_run: bool = False         # gap mode: stop the test if it starts
    running_now: Optional[bool] = None
    ran: Optional[bool] = None
    running_s: float = 0.0
    _last: Optional[datetime] = None

    def record(self, running: Optional[bool], at: datetime) -> None:
        """One reading while the valve is closed."""
        self.running_now = running
        if running is not None:
            self.ran = bool(self.ran) or running
            if running and self._last is not None:
                self.running_s += (at - self._last).total_seconds()
        self._last = at


def stamp_try(db: sqlite3.Connection, circuit: str, run_at: str,
              t: HumidifierTry) -> None:
    """Put the try's humidifier record on the row(s) it wrote."""
    db.execute(
        "UPDATE leak_test_history SET humidifier_control = ?, "
        "  humidifier_ran = ?, humidifier_running_s = ? "
        "WHERE circuit = ? AND run_at = ?",
        (t.control, None if t.ran is None else int(t.ran),
         round(t.running_s, 1) if t.ran is not None else None, circuit, run_at))
    db.commit()


# ── the hold sensor ──────────────────────────────────────────────────────────

class HumidifierGuard:
    """Publishes the hold sensor. A posted state is not a real entity: HA drops
    it on restart, so the minute loop posts it again (an unchanged state fires
    no trigger)."""

    def __init__(self, ha):
        self._ha = ha
        self._held: Optional[tuple] = None          # (circuit, since)
        # State and post change together, so a late minute-loop post can't
        # overwrite a try's newer one.
        self._lock = asyncio.Lock()

    async def _post(self, on: bool) -> bool:
        try:
            return bool(await self._ha.set_state(
                HOLD_ENTITY, "on" if on else "off", dict(_HOLD_ATTRS)))
        except Exception as e:                              # noqa: BLE001
            log.warning("leak test hold %s not posted: %s", on, e)
            return False

    async def hold(self, circuit: str) -> str:
        """Start the hold for a try. Returns the try's control status."""
        async with self._lock:
            self._held = (circuit, datetime.now(timezone.utc))
            ok = await self._post(True)
        log.info("[%s] leak test hold %s", circuit, "on" if ok else "NOT posted")
        return "held" if ok else "unavailable"

    async def release(self) -> None:
        async with self._lock:
            self._held = None
            await self._post(False)

    async def tick(self, running_circuits, enabled: bool) -> None:
        """Minute loop: end a hold whose try is over or past MAX_HOLD, and
        post the current state again while the hold is in use."""
        if self._held is not None:
            circuit, since = self._held
            if (circuit not in running_circuits
                    or datetime.now(timezone.utc) - since > MAX_HOLD):
                await self.release()
                return
        async with self._lock:
            if enabled or self._held is not None:
                await self._post(self._held is not None)


async def restore_left_off(ha, marker: str) -> bool:
    """dev71 switched the humidifier itself and marked the one it had off. An
    update mid-test can leave that marker behind: turn it back on. True = done,
    drop the marker; False = try again next minute."""
    try:
        entity = json.loads(marker)["entity"]
    except (TypeError, ValueError, KeyError):
        return True
    state = (await ha.get_state(entity) or {}).get("state")
    if state in _UNKNOWN:
        return False
    if state == "off":
        log.info("humidifier %s was left off by an earlier version — "
                 "turning it on", entity)
        await ha.turn_on(entity)
        return False                        # the next minute confirms it
    return True


async def read_running(ha, cfg: HumidifierConfig) -> Optional[bool]:
    """One running reading, None when there is no usable one."""
    if not cfg.running_entity:
        return None
    try:
        return running_from_state(await ha.get_state(cfg.running_entity),
                                  cfg.running_w)
    except Exception:                                       # noqa: BLE001
        return None


# ── gaps ─────────────────────────────────────────────────────────────────────

def gaps_from_history(entity: str, entries: list, running_w: float
                      ) -> tuple:
    """(gaps, last_run_end) from an HA history list: each complete off-gap
    between two runs as (start, seconds), and when the last run ended."""
    flags = [running_from_state({**e, "entity_id": entity}, running_w)
             for e in entries]

    def join(segs):                             # [running, start, end]
        out: list = []
        for r, t0, t1 in segs:
            if out and out[-1][0] is r:
                out[-1][2] = t1
            else:
                out.append([r, t0, t1])
        return out

    # Join equal readings first: a power sensor reports many short idle values
    # in one gap, and only the whole off stretch says whether it is a blip.
    segs = join((r, e["last_changed"], nxt["last_changed"])
                for r, e, nxt in zip(flags, entries, entries[1:]))
    for prev, m, nxt in zip(segs, segs[1:], segs[2:]):
        if (m[0] is False and prev[0] is True and nxt[0] is True
                and (m[2] - m[1]).total_seconds() < GAP_MERGE_S):
            m[0] = True                         # an off blip inside a run
    segs = join(segs)
    gaps = [(m[1], (m[2] - m[1]).total_seconds())
            for prev, m, nxt in zip(segs, segs[1:], segs[2:])
            if m[0] is False and prev[0] is True and nxt[0] is True]
    ends = [e["last_changed"] for e, prev, r in zip(entries[1:], flags, flags[1:])
            if prev is True and r is False]
    return gaps, (ends[-1] if ends else None)


@dataclass
class GapModel:
    """How long the humidifier's off-gaps last, in seconds."""
    gaps: list

    def survive(self, t: float) -> float:
        return sum(1 for g in self.gaps if g >= t) / len(self.gaps)

    def start_now(self, off_for_s: float, need_s: float) -> bool:
        """Start now only if the gap under way is at least as likely to last
        the test as a gap that has just begun. Off longer than any gap seen =
        it is idle, not between fills. When no gap seen fits the test, only an
        idle humidifier will do."""
        if off_for_s < GAP_MERGE_S:
            off_for_s = 0.0                 # just begun
        left = self.survive(off_for_s)
        if left == 0:
            return True
        fits = self.survive(need_s)
        return fits > 0 and self.survive(off_for_s + need_s) / left >= fits


def model_from_gaps(gaps: list, hour: int, tz) -> Optional[GapModel]:
    """Gaps that began within an hour of ``hour`` (local), or all of them when
    those are too few. None = too little history."""
    near = [d for t0, d in gaps
            if min(abs(t0.astimezone(tz).hour - hour),
                   24 - abs(t0.astimezone(tz).hour - hour)) <= 1]
    pick = near if len(near) >= GAP_MIN_SAMPLES else [d for _, d in gaps]
    return GapModel(pick) if len(pick) >= GAP_MIN_SAMPLES else None


async def learn_gaps(ha, cfg: HumidifierConfig, now: datetime, tz) -> tuple:
    """(GapModel or None, last_run_end or None) from the running sensor's HA
    history. Never raises."""
    try:
        entries = await ha.get_history(
            cfg.running_entity, now - timedelta(days=GAP_HISTORY_DAYS), now,
            # A humidifier.* says it is running in an attribute, not its state.
            with_attributes=cfg.running_entity.startswith("humidifier."))
        gaps, last_end = gaps_from_history(cfg.running_entity, entries or [],
                                           cfg.running_w)
        return model_from_gaps(gaps, now.astimezone(tz).hour, tz), last_end
    except Exception as e:                                  # noqa: BLE001
        log.warning("humidifier history unreadable (%s) — no gap model", e)
        return None, None


def entity_choices(states: list, exclude: set) -> dict:
    """Entities for the Settings picker of what can say it is running
    (on/off sensors, power sensors in W, humidifiers reporting action)."""
    running = []
    for s in states:
        eid = s.get("entity_id") or ""
        if eid in exclude or eid == HOLD_ENTITY:
            continue
        domain = eid.split(".", 1)[0]
        attrs = s.get("attributes") or {}
        item = {"entity_id": eid, "name": attrs.get("friendly_name") or eid}
        if (domain == "binary_sensor"
                or (domain == "humidifier" and "action" in attrs)
                or (domain == "sensor" and attrs.get("unit_of_measurement") == "W")):
            running.append(item)
    # Anything named like a humidifier first, then by the name the list shows.
    key = lambda e: ("humid" not in (e["entity_id"] + e["name"]).lower(),  # noqa: E731
                     e["name"].lower(), e["entity_id"])
    return {"running": sorted(running, key=key)}


def explain(t: Any) -> Optional[str]:
    """One line for a stored try, or None. ``t["ui"]`` is its verdict
    (classify_leak_test), which this only ever explains."""
    control = t.get("humidifier_control")
    ran = t.get("humidifier_ran")
    category = (t.get("ui") or {}).get("category")
    result = t.get("result") or ""
    if result == HUMIDIFIER_STARTED:
        return ("The humidifier started while the valve was closed, so the test "
                "was stopped. A scheduled test tries again in the next gap, up "
                "to three times in the hour.")
    if result == HUMIDIFIER_RUNNING:
        return ("The humidifier was running, so the valve was not closed. Run "
                "the test once it stops.")
    if result == NO_GAP:
        return ("The humidifier never paused long enough for a test within the "
                "hour; the test runs again at its next scheduled time.")
    if ran and category == "other":
        return ("The humidifier was running during this try, so its fill is "
                "the likely water use.")
    if ran and category in ("fail", "ignored"):
        return ("The humidifier was running during this try. Its fill can look "
                "like a leak, so a scheduled test tries again; a real leak "
                "fails every try.")
    if ran:
        return "The humidifier was running during this try."
    if control == "held":
        return "Home Assistant was asked to pause the humidifier for this test."
    if control == "unavailable":
        return ("Home Assistant could not be asked to pause the humidifier for "
                "this test.")
    return None

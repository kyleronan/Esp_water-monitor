"""
The home's humidifier and the Micro Leak Test.

Control: a humidifier the add-on can switch is turned off for each try and
turned back on only after the post-restore watch, so its fill can neither
interrupt the test nor land in the reopen slug (a slug over the demand bar
turns a real leak into "water in use"). A marker is written BEFORE it is
turned off and cleared once it is confirmed back on; boot and the scheduler's
minute loop turn back on any humidifier a marker says was left off.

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

CONTROL_DOMAINS = ("humidifier", "switch")
RUNNING_DOMAINS = ("humidifier", "binary_sensor", "sensor")
DEFAULT_RUNNING_W: float = 10.0
# A fill already under way when it is turned off has to stop before the
# add-on's own "water in use" check; the flow rate holds 10 s after flow ends.
PAUSE_SETTLE_S: float = 20.0
RESTORE_VERIFY_S: float = 5.0
RESTORE_ATTEMPTS: int = 3
# The longest try is ~36 min (settle + 30 min test + slack + 2 min reopen
# watch); past this it is turned back on even mid-test.
MAX_OFF = timedelta(minutes=45)

_UNKNOWN = ("unavailable", "unknown", "", None)


@dataclass
class HumidifierConfig:
    entity: Optional[str]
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
    entity = (_col(prof, "humidifier_entity") or "").strip() or None
    running = (_col(prof, "humidifier_running_entity") or "").strip() or None
    if not entity and not running:
        return None
    return HumidifierConfig(
        entity=entity,
        circuit=_col(prof, "humidifier_circuit") or None,
        pause=bool(_col(prof, "humidifier_pause_for_tests") or 0) and bool(entity),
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
    control: Optional[str] = None      # paused | was_off | failed | unavailable
    ran: Optional[bool] = None
    running_s: float = 0.0
    _last: Optional[datetime] = None

    def record(self, running: Optional[bool], at: datetime) -> None:
        """One reading while the valve is closed."""
        if running is not None:
            self.ran = bool(self.ran) or running
            if running and self._last is not None:
                self.running_s += (at - self._last).total_seconds()
        self._last = at


# ── the marker (home_profile.humidifier_hold_json) ───────────────────────────

def read_hold(db: sqlite3.Connection) -> Optional[dict]:
    try:
        row = db.execute("SELECT humidifier_hold_json FROM home_profile "
                         "WHERE id = 1").fetchone()
    except sqlite3.Error:
        return None
    if row is None or not row[0]:
        return None
    try:
        hold = json.loads(row[0])
        return hold if isinstance(hold, dict) and hold.get("entity") else None
    except (TypeError, ValueError):
        return None


def write_hold(db: sqlite3.Connection, hold: Optional[dict]) -> None:
    db.execute("UPDATE home_profile SET humidifier_hold_json = ? WHERE id = 1",
               (json.dumps(hold) if hold else None,))
    db.commit()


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


# ── control ──────────────────────────────────────────────────────────────────

class HumidifierGuard:
    """Turns the humidifier off for a try and always back on afterwards."""

    def __init__(self, ha, db: sqlite3.Connection, run_db, alert_manager=None):
        self._ha = ha
        self._db = db
        self._run_db = run_db
        self._am = alert_manager
        self._warned_since: Optional[str] = None

    async def _state(self, entity: str) -> Optional[str]:
        try:
            st = await self._ha.get_state(entity)
        except Exception as e:                              # noqa: BLE001
            log.warning("humidifier state %s unreadable: %s", entity, e)
            return None
        s = (st or {}).get("state")
        return None if s in _UNKNOWN else str(s)

    async def pause(self, cfg: HumidifierConfig, circuit: str) -> str:
        """Turn it off if it is on. Returns the try's control status."""
        prior = await self._state(cfg.entity)
        if prior is None:
            return "unavailable"
        if prior == "off":
            return "was_off"
        # The marker goes first: a restart between the two must still find it.
        await self._run_db(write_hold, self._db, {
            "entity": cfg.entity, "prior": prior, "circuit": circuit,
            "since": datetime.now(timezone.utc).isoformat()})
        ok = False
        try:
            ok = await self._ha.turn_off(cfg.entity)
        except Exception as e:                              # noqa: BLE001
            log.warning("humidifier turn_off %s failed: %s", cfg.entity, e)
        if not ok:
            ok = await self._state(cfg.entity) == "off"
        log.info("[%s] humidifier %s %s for the leak test", circuit, cfg.entity,
                 "turned off" if ok else "could NOT be turned off")
        return "paused" if ok else "failed"

    async def restore(self) -> bool:
        """Turn back on whatever the marker says was left off. True = nothing
        left to do; False = still off (the marker stays for the next go)."""
        hold = await self._run_db(read_hold, self._db)
        if not hold:
            return True
        entity = hold["entity"]
        for attempt in range(RESTORE_ATTEMPTS):
            now = await self._state(entity)
            if now is None:
                break                       # HA or the device is away: retry later
            if now != "off":
                await self._run_db(write_hold, self._db, None)
                log.info("humidifier %s is back on", entity)
                return True
            try:
                await self._ha.turn_on(entity)
            except Exception as e:                          # noqa: BLE001
                log.warning("humidifier turn_on %s failed: %s", entity, e)
            await asyncio.sleep(RESTORE_VERIFY_S)
        log.warning("humidifier %s is still off — will retry", entity)
        return False

    async def recover(self, running_circuits) -> None:
        """Minute loop and boot: turn back on a humidifier left off by a try
        that is no longer running, or by any try past MAX_OFF."""
        hold = await self._run_db(read_hold, self._db)
        if not hold:
            return
        try:
            since = datetime.fromisoformat(hold.get("since"))
        except (TypeError, ValueError):
            since = None
        overdue = since is None or datetime.now(timezone.utc) - since > MAX_OFF
        if hold.get("circuit") in running_circuits and not overdue:
            return
        if await self.restore() or not overdue:
            return
        if self._am is not None and self._warned_since != hold.get("since"):
            self._warned_since = hold.get("since")
            try:
                await self._am.fire(
                    hold.get("circuit") or "main", "leak_test",
                    title="Water Monitor — Humidifier still off",
                    message=(f"The add-on turned off {hold['entity']} for a leak "
                             "test and could not turn it back on. It keeps "
                             "trying; check the humidifier."),
                    notification_id="water_humidifier_still_off",
                    critical=True)
            except Exception as e:                          # noqa: BLE001
                log.warning("humidifier still-off notice failed: %s", e)


async def read_running(ha, cfg: HumidifierConfig) -> Optional[bool]:
    """One running reading, None when there is no usable one."""
    if not cfg.running_entity:
        return None
    try:
        return running_from_state(await ha.get_state(cfg.running_entity),
                                  cfg.running_w)
    except Exception:                                       # noqa: BLE001
        return None


def entity_choices(states: list, exclude: set) -> dict:
    """Entities for the Settings pickers: what can be switched, and what can
    say it is running (power sensors in W, humidifiers reporting action)."""
    control, running = [], []
    for s in states:
        eid = s.get("entity_id") or ""
        if eid in exclude:
            continue
        domain = eid.split(".", 1)[0]
        attrs = s.get("attributes") or {}
        item = {"entity_id": eid, "name": attrs.get("friendly_name") or eid}
        if domain in CONTROL_DOMAINS:
            control.append(item)
        if (domain == "binary_sensor"
                or (domain == "humidifier" and "action" in attrs)
                or (domain == "sensor" and attrs.get("unit_of_measurement") == "W")):
            running.append(item)
    key = lambda e: e["entity_id"]                          # noqa: E731
    return {"control": sorted(control, key=key), "running": sorted(running, key=key)}


def explain(t: Any) -> Optional[str]:
    """One line for a stored try, or None. ``t["ui"]`` is its verdict
    (classify_leak_test), which this only ever explains."""
    control = t.get("humidifier_control")
    ran = t.get("humidifier_ran")
    category = (t.get("ui") or {}).get("category")
    if ran and category == "other":
        return ("The humidifier was running during this try, so its fill is "
                "the likely water use.")
    if ran and category in ("fail", "ignored"):
        return ("The humidifier was running during this try. Its fill can look "
                "like a leak, so a scheduled test tries again; a real leak "
                "fails every try.")
    if ran:
        return "The humidifier was running during this try."
    if control == "paused":
        return "The humidifier was turned off for this test."
    if control == "failed":
        return "The humidifier could not be turned off for this test."
    return None

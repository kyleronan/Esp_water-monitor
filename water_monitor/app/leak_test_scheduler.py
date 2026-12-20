"""
Leak test scheduler.

Decides WHEN to run: learns the quietest hour of the day from historical usage
and schedules tests there. "Usually quiet" is not "quiet right now", so
_execute_test also refuses to start while water is actually moving — a test
started mid-draw measures the draw, not the plumbing, and reports it as a leak.

run_now(triggered_by="manual") is the web-UI path; _check_schedule calls
run_now(triggered_by="scheduled") at the learned quiet hour.
"""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional
from datetime import tzinfo

from .config import AddonConfig, pump_gates_active
from .database import (
    get_home_profile,
    get_leak_test_history,
    get_leak_test_schedule,
    get_valve_type,
    insert_leak_test_history,
    is_circuit_winterized,
    run_db,
    update_home_profile,
    upsert_leak_test_schedule)
from .ha_client import HaClient
from .humidifier_guard import (GAP_WAIT, HUMIDIFIER_RUNNING,
                               HUMIDIFIER_STARTED, NO_GAP,
                               HumidifierGuard, HumidifierTry, applies_to,
                               config_from_profile, learn_gaps, read_running,
                               restore_left_off, stamp_try, PAUSE_SETTLE_S)
from .leak_test_refill import (_parse_ts,
                               POST_RESTORE_WATCH_S,
                               POST_RESTORE_DEMAND_L,
                               reconcile_leak_test_refills)

log = logging.getLogger(__name__)

# Result strings published by the ESP firmware that indicate the test is done
TERMINAL_RESULTS = {
    "Passed — no leak detected",
    "Failed — leak detected",
    "Aborted — external pressure influence",
    "Stopped manually",
    "Not run — valve was closed (open valve first)",
    "Not run — fault active (reset fault first)",
    "Aborted — demand detected (sudden pressure drop)",
    "Not run — water softener regenerating (deferred)",
    "Aborted — valve failed to close",  # firmware 3.13.1: closed end stop never reached
    # firmware 3.13.2 — demand detected before the valve sealed, or a test
    # refused because water was already running.
    "Not run — water in use",
    "Aborted — water used while closing",
    # The ESP rebooted mid-test: on_boot reopens the valve and stamps code
    # 13, so the row terminates here instead of waiting out the poll window
    # and recording a misleading "Timed out".
    "Aborted — device restarted mid-test",
}

# The add-on's own dispatch failure: the firmware never saw the request, so
# this is a "Not run", not a "Timed out". The `Not run` prefix is what
# routers/history.py:classify_leak_test keys on for the neutral "Not run"
# pill and the hist-row-skip styling.
LEAK_TEST_START_FAILED = "Not run — failed to start (device unreachable)"

# Results that mean "a fixture was running, so this tells us nothing about a
# leak" — the row is presented as an abort, not a failure. The firmware
# reaches these three different ways: refusing to start (11), catching meter
# pulses before the valve sealed (12), and classifying the decay by fall rate
# once sealed (9). The add-on adds a fourth via the reopen slug.
DEMAND_RESULTS = {
    "Not run — water in use",
    "Aborted — water used while closing",
    "Aborted — demand detected (sudden pressure drop)",
}

# How far out to push a test that was deferred because water was running.
RETRY_AFTER_DEMAND_MIN: int = 30

# A scheduled test a draw interrupted runs again this many minutes after it
# ended, up to MAX_TRIES in all. One try finds a clear line on about half the
# nights while the humidifier runs; three find one on 19 of 20.
RETRY_INTERRUPTED_MIN: int = 15
MAX_TRIES: int = 3
# Tries further apart than this belong to different scheduled runs.
_TRIES_EXPIRE = timedelta(hours=12)

# After an add-on restart: a retry this overdue, or one for a test this old, is
# dropped (it would close the valve in the morning), and an unfinished test's
# result is awaited at least this long while HA comes back.
RESTART_GRACE = timedelta(hours=1)
RESUME_WAIT_S: float = 600.0
# Two scheduled nights are never planned closer than this.
MIN_RUN_GAP = timedelta(hours=18)

# ``draw_verdict`` of a Failed test whose line held flat and then fell at once:
# a valve opened. 'demand' = litres came back on reopen. Both mean water use.
DRAW_HELD_THEN_DROP = "held_then_drop"
DRAW_VERDICTS = ("demand", DRAW_HELD_THEN_DROP)

# A toilet that refills on its own (worn flapper) stops every try the way a
# draw does, with almost nothing back through the meter. After this many
# scheduled runs in a row like that, the night's notice says so.
PHANTOM_NIGHTS: int = 2
PHANTOM_MESSAGE = (
    "Leak tests were stopped by a sudden pressure drop on every try, {n} runs "
    "in a row, with almost no water through the meter afterwards. A toilet "
    "that refills without being flushed (a worn flapper) looks like this: "
    "check the toilets.")

# Post-restore watch (the reopen-slug backstop). Once the valve reopens,
# anything drawn during the test has to come back through the meter. The window
# and the demand bar are imported from leak_test_refill, which owns them: the
# refill reconcile needs the SAME numbers to re-derive the window for tests that
# ran while the add-on was down. Re-exported here under their original names.

# Compliance of the isolated section, mL per PSI — converts a decay rate into a
# leak rate. Used only until a circuit calibrates its own from a reopen refill.
# 9.5 measured on Main (257 mL lost for 27 PSI).
DEFAULT_COMPLIANCE_ML_PSI: float = 9.5

# Water-softener regeneration blackout. A regen draws on the softener's circuit
# (Main) and would read as a leak, so a leak test is kept out of
# [regen_start − lead, regen_start + window] (local). The observed regen runs
# ~2.5 h; 210 min leaves margin. Deliberately static, NOT coupled to the live
# softener detector — a generous fixed window is safer than per-run precision.
_SOFTENER_REGEN_LEAD_MIN: int = 20
_SOFTENER_REGEN_WINDOW_MIN: int = 210
# Minutes a try keeps the valve shut, when the configured duration is unknown.
_DEFAULT_SPAN_MIN: float = 35.0


def _blackout_end(window, start_min: float, span_min: float) -> Optional[int]:
    """Minutes after midnight when the blackout a try starting at
    ``start_min`` would run into ends (past 1440 = tomorrow, negative never),
    or None when the try stays clear. Covers a window either side of midnight.
    """
    lo, hi = window
    for d in (-1440, 0, 1440):
        if start_min < hi + d and start_min + span_min > lo + d:
            return hi + d
    return None


class SoftenerBlackoutUnknown(RuntimeError):
    """The regen window could not be determined.

    Distinct from "there is no softener", which is a plain ``None`` and means
    every hour is fair game. This means we do not KNOW, and the two must never
    collapse into each other: a regen draws ~200 L on the main circuit, so a
    test run inside one reads as a catastrophic leak. Skipping a test costs a
    night of cadence; running one blind costs a false verdict.
    """


def _active_test(schedule) -> Optional[tuple]:
    """(run_at, triggered_by) of the test a schedule row says is under way."""
    try:
        active = json.loads(_row_get(schedule, "active_test_json") or "null") or {}
    except ValueError:
        return None
    run_at = _parse_ts(active.get("run_at"))
    return (run_at, active.get("triggered_by") or "manual") if run_at else None


def _row_get(row, key, default=None):
    """Safe key access for a sqlite3.Row (raises IndexError on a missing column)
    OR a plain dict (hand-built schedules in tests / a missing key)."""
    try:
        return row[key]
    except (KeyError, IndexError, TypeError):
        return default


def learn_quiet_hour(db, circuit: str, ha_tz,
                     blackout_min=None) -> "Optional[int]":
    """Quietest local hour from the last 60 days of hourly_volume.

    Shared with the pump-regime detector's nightly analysis window — do not
    duplicate. hourly_volume only stores rows when water actually flowed, so
    hours absent from the table are genuinely silent. Lowest (active_count,
    avg_lph, hour) wins; a 0–5 AM hour is preferred when its active count is
    within +1 of the global minimum. ``blackout_min`` = optional (lo, hi)
    local-minutes window (softener regen) never to pick from. None when the
    circuit has no rows yet.
    """
    rows = db.execute("""
        SELECT hour_ts, volume_litres
        FROM hourly_volume
        WHERE circuit = ?
          AND hour_ts >= datetime('now', '-60 days')
    """, (circuit,)).fetchall()

    if not rows:
        return None

    counts = {hr: 0 for hr in range(24)}
    sums = {hr: 0.0 for hr in range(24)}
    for row in rows:
        try:
            local_hour = _parse_utc_ts(row["hour_ts"]).astimezone(ha_tz).hour
            counts[local_hour] += 1
            sums[local_hour] += float(row["volume_litres"] or 0.0)
        except (ValueError, AttributeError, TypeError):
            continue

    def score(hr: int) -> tuple:
        n = counts[hr]
        avg = sums[hr] / n if n else 0.0
        return (n, avg, hr)

    def _blacked(hr: int) -> bool:
        return (blackout_min is not None
                and _blackout_end(blackout_min, hr * 60, 60) is not None)

    allowed = [hr for hr in range(24) if not _blacked(hr)]
    global_min_hr = min(allowed or list(range(24)), key=score)
    global_min_cnt = counts[global_min_hr]

    candidates = [hr for hr in range(0, 6)
                  if not _blacked(hr) and counts[hr] <= global_min_cnt + 1]
    best_hr = min(candidates, key=score) if candidates else global_min_hr

    avg = sums[best_hr] / counts[best_hr] if counts[best_hr] else 0.0
    log.info("[%s] learned best test hour: %02d:00 local "
             "(count %d, avg %.3f L/h)",
             circuit, best_hr, counts[best_hr], avg)
    return best_hr


class LeakTestScheduler:
    """Manages scheduled and on-demand leak tests for all circuits."""

    def __init__(self, cfg: AddonConfig, db: sqlite3.Connection,
                 ha: HaClient, alert_manager=None,
                 ha_tz: Optional[tzinfo] = None):
        self._cfg = cfg
        self._db  = db
        self._ha  = ha
        self._alert_manager = alert_manager
        self._ha_tz = ha_tz or timezone.utc
        self._stop = asyncio.Event()
        self._running_tests: Dict[str, bool] = {}
        # circuit -> (first try's start, tries so far, a leak was seen).
        self._tries: Dict[str, tuple] = {}
        self._tasks: Dict[str, Optional[asyncio.Task]] = {}
        # Circuits whose test has its result and is only finishing up.
        self._finishing: set[str] = set()
        # Strong refs for fire-and-forget guarded-run tasks so the GC can't
        # drop them mid-flight. _check_schedule spawns one per due test; the
        # task removes itself from the set when done.
        self._pending_scheduled: set[asyncio.Task] = set()
        self._humidifier = HumidifierGuard(ha)

    def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        """Background loop — check for due scheduled tests every 60s."""
        await self._hold_upkeep()           # a restart mid-test ends its hold now
        for circuit_cfg in self._cfg.circuits:
            t = asyncio.create_task(self._resume_test(circuit_cfg))
            self._pending_scheduled.add(t)
            t.add_done_callback(self._pending_scheduled.discard)
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=60)
                return
            except asyncio.TimeoutError:
                pass

            await self._hold_upkeep()

            for circuit_cfg in self._cfg.circuits:
                try:
                    await self._check_schedule(circuit_cfg.circuit)
                except Exception as e:
                    log.error("[%s] leak test scheduler error: %s",
                              circuit_cfg.circuit, e)

    async def _hold_upkeep(self) -> None:
        """End a hold whose try is over (or a restart left behind) and post it
        again after an HA restart."""
        try:
            prof = await run_db(get_home_profile, self._db)
            marker = prof["humidifier_hold_json"] if prof is not None else None
            if marker and await restore_left_off(self._ha, marker):
                await run_db(update_home_profile, self._db,
                             humidifier_hold_json=None)
            cfg = config_from_profile(prof)
            await self._humidifier.tick(
                {c for c, on in self._running_tests.items() if on},
                enabled=bool(cfg and cfg.pause))
        except Exception as e:
            log.warning("leak test hold upkeep failed: %s", e)

    async def _gap_config(self, circuit: str):
        """The humidifier settings when this circuit's scheduled tests wait for
        its gaps (no hold, a running sensor), else None."""
        try:
            cfg = config_from_profile(await run_db(get_home_profile, self._db))
        except sqlite3.Error as e:
            log.warning("[%s] humidifier settings unreadable — testing without "
                        "a gap: %s", circuit, e)
            return None
        if (cfg is None or cfg.pause or not cfg.running_entity
                or not applies_to(cfg, circuit, self._cfg.circuits[0].circuit)):
            return None
        return cfg

    async def _test_span_s(self, circuit_cfg: Any) -> float:
        """Seconds a try needs the water still: firmware settle, the test, and
        the reopen watch."""
        try:
            minutes = float(await self._ha.get_state_value(
                circuit_cfg.leak_test_duration_entity, "30") or 30)
        except (TypeError, ValueError):
            minutes = 30.0
        return 60 + minutes * 60 + POST_RESTORE_WATCH_S + 15

    async def _span_min(self, circuit: str) -> float:
        try:
            return await self._test_span_s(self._cfg.get_circuit(circuit)) / 60
        except Exception:
            return _DEFAULT_SPAN_MIN

    async def _await_humidifier_gap(self, circuit_cfg: Any,
                                    window_end: datetime) -> Optional[str]:
        """Wait for a humidifier gap long enough for a try. None = start now
        (also when there is no gap mode or no reading); a result string = no
        gap before ``window_end``."""
        circuit = circuit_cfg.circuit
        cfg = await self._gap_config(circuit)
        if cfg is None:
            return None
        need_s = await self._test_span_s(circuit_cfg)
        model, last_end = await learn_gaps(
            self._ha, cfg, datetime.now(timezone.utc), self._ha_tz)
        was_running: Optional[bool] = None
        while True:
            now = datetime.now(timezone.utc)
            running = await read_running(self._ha, cfg)
            if running is None:
                return None                 # no reading: test as before
            if was_running and not running:
                last_end = now
            off_for = (now - last_end).total_seconds() if last_end else 1e9
            # Just stopped: its fill still shows on the flow rate for a moment.
            if not running and off_for >= PAUSE_SETTLE_S:
                if model is None:
                    return None             # no history to judge by
                if model.start_now(off_for, need_s):
                    log.info("[%s] humidifier off %.0f s — starting in its gap",
                             circuit, off_for)
                    return None
            if now >= window_end:
                return NO_GAP
            was_running = running
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=10)
                return "stopping"
            except asyncio.TimeoutError:
                pass

    # --- Public API ---

    async def run_now(self, circuit: str,
                      triggered_by: str = "manual") -> Dict[str, Any]:
        """Run a leak test immediately.

        learn_best_hour has already chosen the right time, so there is no
        quiet-period wait here.
        """
        circuit_cfg = self._cfg.get_circuit(circuit)
        if not circuit_cfg:
            raise ValueError(f"Unknown circuit: {circuit}")

        async def go():
            schedule = await run_db(get_leak_test_schedule, self._db, circuit)
            return await self._execute_test(
                circuit_cfg,
                notify_pass=schedule["notify_on_pass"] if schedule else True,
                notify_fail=schedule["notify_on_fail"] if schedule else True,
                triggered_by=triggered_by)
        return await self._run_tracked(circuit, go)

    async def _run_tracked(self, circuit: str, go) -> Dict[str, Any]:
        """Run ``go()`` as this circuit's one test. The check and the flag have
        no await between them, so two requests can't both start."""
        if self._running_tests.get(circuit):
            raise ValueError(f"Leak test already running on {circuit}")
        self._running_tests[circuit] = True
        try:
            task = self._tasks[circuit] = asyncio.create_task(go())
            return await task
        except asyncio.CancelledError:
            return {"result": "cancelled"}
        finally:
            self._running_tests[circuit] = False
            self._tasks.pop(circuit, None)
            self._finishing.discard(circuit)

    # --- Across an add-on restart ---
    # The firmware finishes a test, reopens the valve and keeps the result
    # whether or not the add-on is there. The schedule row remembers the test
    # under way (active_test_json, until its alert is out) and the run still
    # owed (retry_json).

    async def _remember(self, circuit: str, **cols) -> None:
        """Store restart state. Never stops a test."""
        try:
            await run_db(upsert_leak_test_schedule, self._db, circuit, **cols)
        except sqlite3.Error as e:
            log.warning("[%s] leak-test restart state not stored: %s", circuit, e)

    def _retry_json(self, circuit: str,
                    at: Optional[datetime] = None) -> Optional[str]:
        first, tries, leak_seen = self._tries.get(circuit, (None, 0, False))
        if at is None and not tries:
            return None
        return json.dumps({"at": at.isoformat() if at else None,
                           "first": first.isoformat() if first else None,
                           "tries": tries, "leak": leak_seen})

    async def _run_again_at(self, circuit: str, at: datetime) -> None:
        """Move the next run to ``at``, and keep it there across a restart."""
        await run_db(upsert_leak_test_schedule, self._db, circuit,
                     next_run_at=at.isoformat(),
                     retry_json=self._retry_json(circuit, at))

    async def restore_next_run(self, circuit: str, schedule: Any) -> None:
        """Boot or a schedule save: keep a run that is still owed, otherwise
        recompute the next one — never a second one on top of a test that
        already ran."""
        try:
            state = json.loads(_row_get(schedule, "retry_json") or "null") or {}
        except ValueError:
            state = {}
        first, at = _parse_ts(state.get("first")), _parse_ts(state.get("at"))
        if first is not None and state.get("tries"):
            self._tries[circuit] = (first, int(state["tries"]),
                                    bool(state.get("leak")))
        if at is not None and datetime.now(timezone.utc) - at <= RESTART_GRACE:
            log.info("[%s] keeping the leak-test run due %s", circuit,
                     at.isoformat())
            await run_db(upsert_leak_test_schedule, self._db, circuit,
                         next_run_at=at.isoformat())
            return
        await self._update_next_run(
            circuit, schedule,
            last_run=await run_db(self._last_scheduled_sync, circuit, schedule))

    def _last_scheduled_sync(self, circuit: str, schedule: Any
                             ) -> Optional[datetime]:
        """When this circuit's last scheduled test began, one a restart
        interrupted (no row yet) included."""
        row = self._db.execute(
            "SELECT MAX(run_at) FROM leak_test_history "
            "WHERE circuit = ? AND triggered_by = 'scheduled'",
            (circuit,)).fetchone()
        active = _active_test(schedule)
        seen = [_parse_ts(row[0]) if row else None,
                active[0] if active and active[1] == "scheduled" else None]
        return max((t for t in seen if t is not None), default=None)

    async def _resume_test(self, circuit_cfg: Any) -> None:
        """Boot: finish the test a restart interrupted, if there is one."""
        circuit = circuit_cfg.circuit
        try:
            schedule = await run_db(get_leak_test_schedule, self._db, circuit)
            active = _active_test(schedule)
            if active is None:
                return
            run_at, triggered_by = active
            log.info("[%s] add-on restarted during the leak test of %s — "
                     "reading its result", circuit, run_at.isoformat())
            result = await self._run_tracked(
                circuit, lambda: self._execute_resumed(
                    circuit_cfg, schedule, run_at, triggered_by))
            if (result.get("humidifier_abort") and triggered_by == "scheduled"
                    and datetime.now(timezone.utc) - run_at <= RESTART_GRACE):
                await self._plan_retry(circuit, run_at, demand=True, leak=False)
        except Exception as e:
            log.error("[%s] could not resume the leak test: %s", circuit, e,
                      exc_info=True)

    async def _execute_resumed(self, circuit_cfg: Any, schedule: Any,
                               run_at: datetime, triggered_by: str
                               ) -> Dict[str, Any]:
        circuit = circuit_cfg.circuit
        notify = (schedule["notify_on_pass"], schedule["notify_on_fail"])
        row = await run_db(self._test_row_sync, circuit, run_at)
        if row is not None:
            # Interrupted after the result was stored: only what follows from
            # it is owed (nothing follows from a try that was called off).
            if row["result"] in (HUMIDIFIER_STARTED, LEAK_TEST_START_FAILED):
                await self._remember(circuit, active_test_json=None)
                return {"result": row["result"], "skipped": True}
            effective, _ = await self._conclude_test(
                circuit_cfg, run_at, *notify, triggered_by, row["result"],
                row["draw_verdict"], bool(_row_get(row, "humidifier_ran")),
                row["duration_minutes"], row["pressure_drop_psi"])
            return {"result": row["result"], "effective_result": effective}

        # The firmware keeps the last result, so one that has not changed since
        # before this test began belongs to an older one.
        state = await self._ha.get_state(circuit_cfg.leak_test_result_sensor) or {}
        ended = None
        if state.get("state") in TERMINAL_RESULTS:
            changed = _parse_ts(state.get("last_changed"))
            if changed is not None and changed < run_at:
                await self._store_result(circuit, run_at, triggered_by,
                                         LEAK_TEST_START_FAILED,
                                         None, None, None, None)
                await self._remember(circuit, active_test_json=None)
                return {"result": LEAK_TEST_START_FAILED, "skipped": True}
            # last_changed moves when HA itself restarts: only one inside the
            # test's own span says when it ended.
            span = timedelta(seconds=await self._test_span_s(circuit_cfg))
            ended = (changed if changed is not None
                     and changed - run_at <= span else None,)
        hum = await self._humidifier_start(circuit) if ended is None else None
        try:
            return await self._execute_sealed(
                circuit_cfg, run_at, *notify, triggered_by, hum,
                resumed=True, ended=ended)
        finally:
            await self._humidifier_finish(circuit, run_at, hum)

    def _test_row_sync(self, circuit: str, run_at: datetime):
        return self._db.execute(
            "SELECT * FROM leak_test_history WHERE circuit = ? AND run_at = ? "
            "ORDER BY id DESC LIMIT 1", (circuit, run_at.isoformat())).fetchone()

    def learn_best_hour(self, circuit: str) -> Optional[int]:
        """Quietest local hour for this circuit (shared helper — see
        ``learn_quiet_hour``; the pump-regime detector uses the same
        inference, so the logic lives once at module level)."""
        try:
            blackout = self._softener_blackout_min(circuit)
        except SoftenerBlackoutUnknown:
            # Fail closed: returning None makes the caller keep the run_hour it
            # already has. Moving the schedule on an unknown blackout is how a
            # test ends up planned inside the regen window.
            log.warning("[%s] keeping the existing leak-test hour — the "
                        "softener blackout could not be determined", circuit)
            return None
        return learn_quiet_hour(self._db, circuit, self._ha_tz, blackout)

    def _softener_blackout_min(self, circuit: str, at=None):
        """Return ``(lo, hi)`` local minutes-since-midnight of the softener regen
        blackout for ``circuit`` on ``at``'s day (default today), or None when no
        softener is configured here.
        Hard-gated: ``has_water_softener`` AND this is the softener's circuit.
        Window = ``[regen_start − lead, regen_start + window]``, which can run
        past either midnight; callers test a try with ``_blackout_end``."""
        try:
            from .event_rules import get_home_timezone, softener_regen_local_minutes
            prof = get_home_profile(self._db)
            if not (prof is not None and prof["has_water_softener"]
                    and (prof["softener_circuit"] or "main") == circuit):
                return None
            start = softener_regen_local_minutes(
                prof, get_home_timezone() or self._ha_tz, at)
            if start is None:
                return None
            return (start - _SOFTENER_REGEN_LEAD_MIN,
                    start + _SOFTENER_REGEN_WINDOW_MIN)
        except Exception as e:
            # Deliberately NOT `return None`. None means "no softener here" and
            # opens every hour; this path knows nothing, so it says so and lets
            # each caller choose its own safe response.
            log.warning("[%s] softener blackout lookup failed: %s", circuit, e)
            raise SoftenerBlackoutUnknown(str(e)) from e

    def _push_past_softener_blackout(self, candidate, circuit: str,
                                     span_min: float = _DEFAULT_SPAN_MIN):
        """If a try starting at ``candidate`` (local, tz-aware) and lasting
        ``span_min`` would meet the softener regen blackout, move it to just
        after the window; no-op otherwise. This keeps the scheduler from ever
        PLANNING a test inside the regen."""
        try:
            window = self._softener_blackout_min(circuit, candidate)
        except SoftenerBlackoutUnknown:
            # Nothing to push past without a window. Leave the candidate: the
            # preflight below refuses to run a test it cannot clear, so this
            # degrades to a deferred test rather than a blind one.
            log.warning("[%s] leak-test time left unadjusted — softener "
                        "blackout unknown", circuit)
            return candidate
        if window is None:
            return candidate
        end = _blackout_end(window, candidate.hour * 60 + candidate.minute,
                            span_min)
        if end is None:
            return candidate
        midnight = candidate.replace(hour=0, minute=0, second=0, microsecond=0)
        return midnight + timedelta(minutes=end)

    def is_running(self, circuit: str) -> bool:
        return self._running_tests.get(circuit, False)

    def cancel(self, circuit: str) -> bool:
        """Stop watching a test the abort route has just stopped. False when
        there is nothing to stop: no test, or one that already has its result —
        that one runs on, so its alert and retry are not lost. is_running()
        clears once the task has really ended.
        """
        task = self._tasks.get(circuit)
        if task is None or task.done() or circuit in self._finishing:
            return False
        if not task.cancelling():
            task.cancel()
        log.info("[%s] leak test cancelled via abort", circuit)
        return True

    def get_history(self, circuit: str, limit: int = 20) -> list:
        return get_leak_test_history(self._db, circuit, limit)

    # --- Internal ---

    def _schedule_and_valve_sync(self, circuit: str) -> dict:
        """The schedule row plus the valve-type gate, one DB hop.

        3-port valves silently skip scheduled checks; reading both together
        keeps that decision consistent with the row it is made against.
        """
        return {"schedule": get_leak_test_schedule(self._db, circuit),
                "valve_type": get_valve_type(self._db, circuit,
                                             default="2_port"),
                # A drained circuit holds no pressure, so a leak test on it
                # measures nothing and would report a failure every night all
                # winter.
                "winterized": is_circuit_winterized(self._db, circuit)}

    async def _check_schedule(self, circuit: str) -> None:
        """Check if a scheduled test is due and run it if so."""
        _sv = await run_db(self._schedule_and_valve_sync, circuit)
        schedule, _valve_type = _sv["schedule"], _sv["valve_type"]
        if _sv["winterized"]:
            return          # drained for the season
        if not schedule or not schedule["enabled"]:
            return

        # 3-port valves: silently skip scheduled checks. No skip row per cycle
        # (it would spam History); the user-facing explanation lives in Settings
        # + Device-page annotations. The schedule row is preserved so switching
        # back to 2_port resumes without reconfiguration. Manual triggers via
        # run_now() DO record a skip row — see _execute_test().
        if _valve_type == "3_port":
            return

        next_run_str = schedule["next_run_at"]
        if not next_run_str:
            await self._update_next_run(circuit, schedule)
            return

        next_run = datetime.fromisoformat(next_run_str.replace("Z", "+00:00"))
        if next_run.tzinfo is None:
            next_run = next_run.replace(tzinfo=timezone.utc)

        now = datetime.now(timezone.utc)
        if now >= next_run:
            log.info("[%s] scheduled leak test due — running", circuit)
            # Advance next_run_at BEFORE dispatch: the test may move it closer
            # (a deferral or a retry), and an advance landing later would erase
            # that. after_trigger=True prevents auto-learn from scheduling
            # another run today if it picked a later hour.
            await self._update_next_run(circuit, schedule, after_trigger=True)
            # Owed until it starts: it may first wait for a humidifier gap.
            await self._remember(circuit, retry_json=self._retry_json(circuit, now))

            async def _run_guarded():
                try:
                    # Gap mode: each try waits for a humidifier gap, and one the
                    # humidifier interrupted tries the next gap, within the hour.
                    window_end = datetime.now(timezone.utc) + GAP_WAIT
                    cfg = self._cfg.get_circuit(circuit)
                    for _ in range(MAX_TRIES):
                        skip = await self._await_humidifier_gap(cfg, window_end)
                        if skip == "stopping":
                            return
                        if skip:
                            await self._store_result(
                                circuit, datetime.now(timezone.utc),
                                "scheduled", skip, None, None, None, None)
                            await self._remember(
                                circuit, retry_json=self._retry_json(circuit))
                            return
                        await self._remember(
                            circuit, retry_json=self._retry_json(circuit))
                        result = await self.run_now(circuit,
                                                    triggered_by="scheduled")
                        if not (isinstance(result, dict)
                                and result.get("humidifier_abort")):
                            return
                        # The valve is still reopening and the line refilling.
                        try:
                            await asyncio.wait_for(self._stop.wait(),
                                                   timeout=POST_RESTORE_WATCH_S)
                            return
                        except asyncio.TimeoutError:
                            pass
                except ValueError as e:
                    log.warning("[%s] scheduled leak test skipped: %s", circuit, e)
                except Exception as e:
                    log.error("[%s] scheduled leak test error: %s",
                              circuit, e, exc_info=True)

            # Keep a strong reference so the GC can't drop the task before
            # run_now completes — bare asyncio.create_task() is a known
            # antipattern.
            t = asyncio.create_task(_run_guarded())
            self._pending_scheduled.add(t)
            t.add_done_callback(self._pending_scheduled.discard)

    async def _plan_retry(self, circuit: str, run_at: datetime,
                          demand: bool, leak: bool,
                          humidifier: bool = False,
                          delay_min: int = RETRY_INTERRUPTED_MIN
                          ) -> Optional[datetime]:
        """Move the next run closer when this scheduled test settled nothing.

        ``demand`` = a draw interrupted it: try again, up to MAX_TRIES. ``leak``
        = it failed without a draw's shape: already alerted, and tested once
        more to confirm. ``humidifier`` = it failed while the humidifier ran:
        already alerted, and gets every remaining try. Returns the retry time
        (UTC), or None.
        """
        first, tries, leak_seen = self._tries.get(circuit, (run_at, 0, False))
        if run_at - first > _TRIES_EXPIRE:
            first, tries, leak_seen = run_at, 0, False
        tries += 1
        if tries >= MAX_TRIES or not (demand or humidifier
                                      or (leak and not leak_seen)):
            self._tries.pop(circuit, None)
            await self._remember(circuit, retry_json=None)
            return None
        candidate = (datetime.now(timezone.utc) + timedelta(minutes=delay_min))
        span = await self._span_min(circuit)
        retry_at = (await run_db(self._push_past_softener_blackout,
                                 candidate.astimezone(self._ha_tz), circuit,
                                 span)
                    ).astimezone(timezone.utc)
        self._tries[circuit] = (first, tries, leak_seen or leak)
        await self._run_again_at(circuit, retry_at)
        log.info("[%s] leak test try %d of %d settled nothing — next try %s",
                 circuit, tries, MAX_TRIES, retry_at.isoformat())
        return retry_at

    async def _update_next_run(self, circuit: str, schedule: Any,
                               *, after_trigger: bool = False,
                               last_run: Optional[datetime] = None) -> None:
        """Compute and store the next run timestamp.

        With auto_learn_hour enabled (default) the best quiet hour is re-learned
        from usage history first; disabled, the configured run_hour is used
        as-is.
        """
        # Pull the flag from the schedule (defaults to True for backward compat)
        # SQLite Row supports .get-equivalent via try/except; dicts have .get()
        try:
            auto_learn = schedule["auto_learn_hour"]
            if auto_learn is None:
                auto_learn = True
            else:
                auto_learn = bool(auto_learn)
        except (KeyError, IndexError):
            auto_learn = True

        if auto_learn:
            # learn_best_hour queries up to 60 days of hourly_volume and does
            # Python-side aggregation — offload to the single DB thread so the
            # scheduler's async loop stays responsive while it runs.
            best_hour = await run_db(self.learn_best_hour, circuit)
            if best_hour is not None:
                current_hour = _row_get(schedule, "run_hour")
                if best_hour != current_hour:
                    log.info("[%s] auto-learn updating run_hour %s→%02d from usage history",
                             circuit, current_hour, best_hour)
                    await run_db(upsert_leak_test_schedule, self._db,
                                 circuit, run_hour=best_hour)
                    schedule = dict(schedule)
                    schedule["run_hour"] = best_hour

        # _compute_next_run reaches the DB through _push_past_softener_blackout,
        # so it takes the DB hop too.
        next_run = await run_db(self._compute_next_run, schedule,
                                after_trigger=after_trigger, last_run=last_run,
                                span_min=await self._span_min(circuit))
        if next_run:
            await run_db(upsert_leak_test_schedule, self._db, circuit,
                         next_run_at=next_run.isoformat())

    def _execute_preflight_sync(self, circuit: str) -> dict:
        """The two DB-backed pre-checks for a leak test: valve type (3-port
        drains, so the micro test cannot apply) and the softener regeneration
        blackout window."""
        try:
            blackout, unknown = self._softener_blackout_min(circuit), False
        except SoftenerBlackoutUnknown:
            blackout, unknown = None, True
        return {"valve_type": get_valve_type(self._db, circuit,
                                             default="2_port"),
                "blackout": blackout,
                "blackout_unknown": unknown}

    async def _execute_test(
        self,
        circuit_cfg: Any,
        notify_pass: bool,
        notify_fail: bool,
        triggered_by: str,
    ) -> Dict[str, Any]:
        """Execute a leak test on one circuit.

        "Usually quiet" is not "quiet right now" — a test started mid-draw reads
        the draw as a leak (seen in production). Pre-checks are valve / fault /
        valve-type / softener-blackout / live-flow, then start.
        """
        circuit = circuit_cfg.circuit
        run_at  = datetime.now(timezone.utc)

        # --- Pre-check: valve open ---
        valve_state = await self._ha.get_state_value(
            circuit_cfg.valve_entity, "unknown")
        if valve_state != "open":
            log.info("[%s] leak test skipped — valve not open", circuit)
            result = "Not run — valve was closed (open valve first)"
            await self._store_result(circuit, run_at, triggered_by, result,
                                     None, None, None, None)
            return {"result": result, "skipped": True}

        # --- Pre-check: no active fault ---
        fault = await self._ha.get_state_value(circuit_cfg.fault_sensor, "off")
        if fault == "on":
            log.info("[%s] leak test skipped — fault active", circuit)
            result = "Not run — fault active (reset fault first)"
            await self._store_result(circuit, run_at, triggered_by, result,
                                     None, None, None, None)
            return {"result": result, "skipped": True}

        # --- Pre-check: valve type compatibility (3-port has a drain port
        # that always reads as a leak, so the micro leak test does not apply).
        # The Device-page button is disabled for 3-port circuits, but the route
        # stays reachable on purpose so automations / direct POSTs produce a
        # visible skip row here. ---
        # Valve type + softener blackout are the two DB-backed pre-checks — one
        # hop, taken before any of the awaits below.
        _pre = await run_db(self._execute_preflight_sync, circuit)
        if _pre["valve_type"] == "3_port":
            log.info("[%s] leak test skipped — valve_type='3_port' "
                     "(drain-capable; micro leak test not applicable)",
                     circuit)
            result = ("Not run — 3-port valve (drain-capable; "
                      "micro leak test not applicable)")
            await self._store_result(circuit, run_at, triggered_by, result,
                                     None, None, None, None)
            return {"result": result, "skipped": True}

        # --- Pre-check: water-softener regeneration window ---
        # A regen draws on this (Main) circuit and would read as a leak. Defer
        # WITHOUT closing the valve, record a history row, and reschedule just
        # past the window so the test still runs and the cadence is preserved.
        if _pre.get("blackout_unknown"):
            # We could not read the softener profile, so we cannot tell whether
            # this moment is inside a regen. A regen draws ~200 L on this
            # circuit and would be recorded as a leak, so the only safe answer
            # is not to test. The next scheduled run tries again.
            log.warning("[%s] leak test skipped — the softener regeneration "
                        "window could not be determined; refusing to test "
                        "blind", circuit)
            result = ("Not run — could not check the water-softener "
                      "schedule (will retry next run)")
            await self._store_result(circuit, run_at, triggered_by, result,
                                     None, None, None, None)
            return {"result": result, "skipped": True}

        _blackout = _pre["blackout"]
        if _blackout is not None:
            _now_local = run_at.astimezone(self._ha_tz)
            # The whole try must stay clear, not just its first minute.
            _end = _blackout_end(_blackout,
                                 _now_local.hour * 60 + _now_local.minute,
                                 await self._span_min(circuit))
            if _end is not None:
                log.info("[%s] leak test deferred — water softener regenerating",
                         circuit)
                result = "Not run — water softener regenerating (deferred)"
                await self._store_result(circuit, run_at, triggered_by, result,
                                         None, None, None, None)
                # Only the schedule's own run moves; "Run now" just says why.
                if triggered_by == "scheduled":
                    try:
                        _midnight = _now_local.replace(hour=0, minute=0,
                                                       second=0, microsecond=0)
                        await self._run_again_at(
                            circuit, (_midnight + timedelta(minutes=_end)
                                      ).astimezone(timezone.utc))
                    except Exception as _ex:
                        log.warning("[%s] could not reschedule deferred test: "
                                    "%s", circuit, _ex)
                return {"result": result, "skipped": True}

        # --- Humidifier: held for this try, released once it is over ---
        hum = await self._humidifier_start(circuit)
        try:
            # Gap mode: never close the valve on a fill already under way (a
            # scheduled test has waited for its gap; "Run now" has not).
            if (hum is not None and hum.abort_on_run
                    and await read_running(self._ha, hum.cfg)):
                log.info("[%s] leak test skipped — humidifier running", circuit)
                await self._store_result(circuit, run_at, triggered_by,
                                         HUMIDIFIER_RUNNING,
                                         None, None, None, None)
                return {"result": HUMIDIFIER_RUNNING, "skipped": True,
                        "humidifier_abort": True}
            return await self._execute_sealed(
                circuit_cfg, run_at, notify_pass, notify_fail, triggered_by,
                hum)
        finally:
            await self._humidifier_finish(circuit, run_at, hum)

    async def _humidifier_start(self, circuit: str) -> Optional[HumidifierTry]:
        """This try's humidifier record, after starting the hold when set
        to. None = no humidifier on this circuit. Never stops the test."""
        try:
            cfg = config_from_profile(
                await run_db(get_home_profile, self._db))
            if cfg is None or not applies_to(
                    cfg, circuit, self._cfg.circuits[0].circuit):
                return None
            hum = HumidifierTry(cfg, abort_on_run=not cfg.pause)
            if cfg.pause:
                hum.control = await self._humidifier.hold(circuit)
                if hum.control == "held":
                    try:            # let a fill it cut off stop registering
                        await asyncio.wait_for(self._stop.wait(),
                                               timeout=PAUSE_SETTLE_S)
                    except asyncio.TimeoutError:
                        pass
            return hum
        except Exception as e:
            log.warning("[%s] leak test hold failed (non-fatal): %s",
                        circuit, e)
            return None

    async def _humidifier_finish(self, circuit: str, run_at: datetime,
                                 hum: Optional[HumidifierTry]) -> None:
        """Record the try and end the hold. Runs however the try ended; a
        hold left on is ended by the minute loop."""
        if hum is None:
            return
        try:
            await run_db(stamp_try, self._db, circuit, run_at.isoformat(), hum)
        except Exception as e:
            log.warning("[%s] could not store humidifier record: %s",
                        circuit, e)
        if hum.control is not None:
            try:
                await self._humidifier.release()
            except Exception as e:
                log.warning("[%s] leak test hold release failed (minute loop "
                            "retries): %s", circuit, e)

    async def _begin_test(self, circuit_cfg: Any, run_at: datetime,
                          triggered_by: str) -> tuple:
        """Last check, then start the firmware test. Returns (the "Not run"
        result or None when started, the pressure before closing)."""
        circuit = circuit_cfg.circuit

        # --- Pre-check: water already running ---
        # The firmware refuses too (result 11), but checking here avoids
        # driving the valve at all and lets us reschedule instead of burning
        # the slot. A scheduled run tries again later, as one of its MAX_TRIES.
        if await self._flow_is_live(circuit_cfg):
            log.info("[%s] leak test deferred — water is in use", circuit)
            result = "Not run — water in use"
            await self._store_result(circuit, run_at, triggered_by, result,
                                     None, None, None, None)
            if triggered_by == "scheduled":
                try:
                    await self._plan_retry(circuit, run_at, demand=True,
                                           leak=False,
                                           delay_min=RETRY_AFTER_DEMAND_MIN)
                except Exception as _ex:
                    log.warning("[%s] could not reschedule deferred test: %s",
                                circuit, _ex)
            return result, None

        # --- Pre-close pressure: context only ---
        # The verdict is judged against the firmware's post-settle baseline,
        # read after the run; using this reading as the baseline would fold the
        # close transient and settle-phase loss into every recorded drop.
        # Fast sensor FIRST: the averaged entity is snapped to 0.5 psi by the
        # firmware (round→×2→round→×0.5) and leaks into stored baselines via the
        # fallbacks below — 76% of stored baselines sit on 0.5-psi multiples
        # while the sensor resolves 0.01.
        pre_close_psi = await self._read_float(circuit_cfg.pressure_fast_sensor)
        if pre_close_psi is None:
            pre_close_psi = await self._read_float(
                circuit_cfg.pressure_avg_sensor)

        # --- Start the firmware leak test ---
        # Remembered first: a restart right after the start must still find it.
        await self._remember(circuit, active_test_json=json.dumps(
            {"run_at": run_at.isoformat(), "triggered_by": triggered_by}))
        log.info("[%s] starting leak test (triggered_by=%s)", circuit, triggered_by)
        # turn_on() returns False when the HA service call did not succeed (no
        # HTTP session, non-200, transport error). That bool must not be
        # discarded: a test that was never dispatched would otherwise enter the
        # poll loop, sit out the full 60 s + duration + 2 min window and land in
        # leak_test_history as "Timed out — no terminal result received", i.e.
        # an unrun test recorded as an inconclusive run.
        started = await self._ha.turn_on(circuit_cfg.leak_test_switch)
        if not started:
            log.error("[%s] leak test could not be started — HA service call "
                      "for %s failed", circuit, circuit_cfg.leak_test_switch)
            result = LEAK_TEST_START_FAILED
            await self._store_result(circuit, run_at, triggered_by, result,
                                     None, None, None, None)
            await self._remember(circuit, active_test_json=None)
            return result, None
        return None, pre_close_psi

    async def _execute_sealed(
        self, circuit_cfg: Any, run_at: datetime, notify_pass: bool,
        notify_fail: bool, triggered_by: str, hum: Optional[HumidifierTry],
        *, resumed: bool = False, ended: Optional[tuple] = None,
    ) -> Dict[str, Any]:
        """_execute_test from the live-flow check on: the span the hold
        covers, through the post-restore watch.

        ``resumed`` = the add-on restarted during this test: it is already
        started and part of its trace is missing. ``ended`` = it also finished
        while the add-on was away: (when, or None if unknown,).
        """
        circuit = circuit_cfg.circuit
        pre_close_psi = None
        if not resumed:
            skip, pre_close_psi = await self._begin_test(
                circuit_cfg, run_at, triggered_by)
            if skip:
                return {"result": skip, "skipped": True}

        # Wait for result — firmware takes 60s settle + configured duration +
        # 2min buffer. duration_minutes is NOT a DB column; it lives on the ESP
        # firmware entity, so it is fetched from HA and never from
        # leak_test_schedules.
        try:
            dur_str = await self._ha.get_state_value(
                circuit_cfg.leak_test_duration_entity, "30")
            cfg_duration = int(float(dur_str)) if dur_str else 30
        except (ValueError, TypeError):
            cfg_duration = 30
        max_wait_seconds = 60 + (cfg_duration * 60) + 120
        start_wait   = datetime.now(timezone.utc)
        if resumed:
            max_wait_seconds = max(
                RESUME_WAIT_S,
                max_wait_seconds - (start_wait - run_at).total_seconds())
        seen_running = False
        final_result = "In progress"
        result_str   = "unknown"   # initialised before loop so timeout log is safe
        monitor_started_at: Optional[datetime] = None

        # A test stopped part-way still happened, so it MUST write a row —
        # otherwise an aborted test vanishes from history entirely. The abort
        # button cancels the task, so CancelledError — a BaseException — has to
        # be caught explicitly, and re-raised so the cancellation still takes
        # effect.
        async def _interrupted_row(reason: str):
            await self._store_result(
                circuit, run_at, triggered_by, reason,
                round((datetime.now(timezone.utc) - run_at
                       ).total_seconds() / 60, 1),
                None, None, None)
            await self._remember(circuit, active_test_json=None)

        # Fast-pressure samples accumulated during the monitor window — the
        # sustained-drop figure is a MEDIAN over the tail of these, not a single
        # instantaneous read (the audit found tests whose stored multi-psi
        # "drop" was a transient dip the raw trace had fully recovered from by
        # test end).
        monitor_samples: list = []          # (utc_datetime, psi)
        # Latency diagnostic: the firmware freezes its baseline the moment it
        # flips to "In progress"; the addon only SEES that flip on its next
        # poll, so the freeze happened somewhere between the previous poll and
        # the sighting. Record that bound. Diagnostic only, never a gate — the
        # magnitude uses the firmware's own frozen baseline, so latency cannot
        # bias it.
        prev_poll_ts: Optional[datetime] = None
        sighting_latency_s: Optional[float] = None
        # The other circuit's valve state at monitor start. An open other valve
        # keeps the shared supply pump-held (VFD constant pressure), and ripple
        # through an imperfect seal is a known false-signal source — the
        # addon-side annotation goes indeterminate.
        other_valve_state: str = "none"

        try:
            while (datetime.now(timezone.utc) - start_wait).total_seconds() < max_wait_seconds:
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=10)
                    # Add-on shutting down (restart / update) mid-test: the
                    # firmware finishes it and the next start reads the result.
                    return {"result": "cancelled"}
                except asyncio.TimeoutError:
                    pass

                result_str = await self._ha.get_state_value(
                    circuit_cfg.leak_test_result_sensor, "unknown")
                if hum is not None and result_str not in TERMINAL_RESULTS:
                    # Valve closing or closed: the window a fill would show in.
                    hum.record(await read_running(self._ha, hum.cfg),
                               datetime.now(timezone.utc))
                    if hum.abort_on_run and hum.running_now:
                        # Its fill would read as a leak: stop (the valve
                        # reopens) and let the next gap try. If HA does not take
                        # the stop the test is still running, so keep reading
                        # it: its real result must not be lost.
                        log.info("[%s] humidifier started mid-test — stopping",
                                 circuit)
                        if await self._ha.turn_off(circuit_cfg.leak_test_switch):
                            await _interrupted_row(HUMIDIFIER_STARTED)
                            return {"result": HUMIDIFIER_STARTED,
                                    "skipped": True, "humidifier_abort": True}
                        log.warning("[%s] the test could not be stopped — "
                                    "still reading it", circuit)

                # First sighting of "In progress" = the firmware has sealed the
                # valve, settled, frozen its baseline and started measuring
                # (firmware:4092). Everything before this is travel and settle,
                # and counting it as monitored time is what made the stored
                # drop rate meaningless.
                if monitor_started_at is None and result_str == "In progress":
                    monitor_started_at = datetime.now(timezone.utc)
                    if prev_poll_ts is not None:
                        sighting_latency_s = round(
                            (monitor_started_at - prev_poll_ts
                             ).total_seconds(), 1)
                    other_valve_state = await self._other_valve_state(circuit)
                prev_poll_ts = datetime.now(timezone.utc)

                if monitor_started_at is not None:
                    psi = await self._read_float(circuit_cfg.pressure_fast_sensor)
                    if psi is not None:
                        monitor_samples.append(
                            (datetime.now(timezone.utc), psi))

                if result_str in TERMINAL_RESULTS:
                    final_result = result_str
                    break
                if result_str not in ("unknown", "unavailable", "", None):
                    seen_running = True
            else:
                log.warning(
                    "[%s] leak test timed out after %.0f s — firmware result '%s' not in "
                    "TERMINAL_RESULTS. Check firmware version or update TERMINAL_RESULTS.",
                    circuit,
                    (datetime.now(timezone.utc) - start_wait).total_seconds(),
                    result_str,
                )
                final_result = "Timed out — no terminal result received"
        except asyncio.CancelledError:
            if self._stop.is_set():
                raise                       # shutting down, as above
            # Abort button — cancel() cancels this task directly. A test that
            # ended since the last poll keeps its real result. (Before "In
            # progress" was seen, the sensor may still show an older test's.)
            final_result = (
                await self._ha.get_state_value(
                    circuit_cfg.leak_test_result_sensor, "unknown")
                if monitor_started_at is not None else "unknown")
            if (final_result not in TERMINAL_RESULTS
                    or final_result == "Stopped manually"):
                await _interrupted_row("Stopped manually")
                raise
            asyncio.current_task().uncancel()

        # The result is in: an Abort from here on has nothing left to stop.
        self._finishing.add(circuit)
        if resumed:
            # The trace and the monitored time miss the part while the add-on
            # was away, so nothing is worked out from them.
            monitor_started_at, monitor_samples = None, []
            if (ended is None and not seen_running
                    and final_result in TERMINAL_RESULTS):
                ended = (None,)             # HA was late back: already over
        ended_at = datetime.now(timezone.utc) if ended is None else ended[0]

        # --- What the test measured ---
        # Read AFTER the terminal result: both firmware globals latch until the
        # next test, so this has no race with the sensors' 5 s publish cadence.
        # Falls back to the pre-close reading on pre-3.13.2 firmware, which is
        # wrong in the old way rather than newly wrong.
        baseline_psi = await self._read_float(
            circuit_cfg.leak_test_baseline_sensor)
        if baseline_psi is None:
            baseline_psi = pre_close_psi
        baseline_read_ts = datetime.now(timezone.utc)      # provenance
        closed_psi = await self._read_float(circuit_cfg.leak_test_closed_sensor)
        if closed_psi is None:
            closed_psi = pre_close_psi
        threshold_psi = await self._read_float(
            circuit_cfg.leak_threshold_entity)

        # Final pressure from the FAST sensor: the averaged one lags badly on a
        # steep fall — it has recorded 58.0 and 38.5 where the fast trace was at
        # ~28 and ~33.
        final_psi = await self._read_float(circuit_cfg.pressure_fast_sensor)
        if final_psi is None:
            final_psi = await self._read_float(circuit_cfg.pressure_avg_sensor)
        if ended is not None:
            final_psi = None                # the valve has long reopened
        final_read_ts = datetime.now(timezone.utc)

        pressure_drop = (
            round(baseline_psi - final_psi, 2)
            if baseline_psi is not None and final_psi is not None
            else None
        )

        # Sustained drop = baseline minus the MEDIAN of the tail of the
        # monitor-window fast samples (a held drop vs a transient dip the trace
        # recovered from). Stored beside — never instead of — the firmware
        # verdict; pressure_drop keeps its single-read meaning for comparability
        # with old rows. _monitor_stats adds shape / min-sample / noise-floor
        # checks and the 'ok'/'indeterminate' status gating every addon-side
        # consumer; the firmware verdict is untouched throughout.
        stats = _monitor_stats(baseline_psi, monitor_samples,
                               other_valve_state)
        sustained_drop_psi = stats["sustained_drop_psi"]
        final_window_s = stats["final_window_s"]
        if stats["tail_ts"] is not None:
            final_read_ts = stats["tail_ts"]
        settle_loss = (
            round(closed_psi - baseline_psi, 2)
            if closed_psi is not None and baseline_psi is not None
            else None
        )
        duration_minutes = (
            round((ended_at - run_at).total_seconds() / 60, 1)
            if ended_at is not None else None)
        monitor_minutes = (
            round((datetime.now(timezone.utc) - monitor_started_at
                   ).total_seconds() / 60, 2)
            if monitor_started_at is not None else None
        )
        # The estimate divides the SUSTAINED drop when one was measured (a dip
        # that recovered is not water leaving at a steady rate). INDETERMINATE
        # => NO estimate: falling through to pressure_drop here would divert
        # the estimate to the raw two-point figure, a lower-quality number than
        # the one just rejected. The pressure_drop fallback below is only for
        # rows that never had monitor samples (pre-3.13.2 firmware, aborts).
        if stats["status"] == "indeterminate":
            est_leak = None
        else:
            est_leak = await run_db(self._estimate_leak_ml_min,
                                    circuit,
                sustained_drop_psi if sustained_drop_psi is not None else pressure_drop,
                settle_loss, monitor_minutes, duration_minutes)

        # --- Persist result ---
        await self._store_result(
            circuit, run_at, triggered_by, final_result,
            duration_minutes, baseline_psi, final_psi, pressure_drop,
            closed_psi=closed_psi, settle_loss_psi=settle_loss,
            monitor_minutes=monitor_minutes, threshold_psi=threshold_psi,
            est_leak_ml_min=est_leak,
            baseline_read_ts=baseline_read_ts.isoformat(),
            final_read_ts=(final_read_ts.isoformat()
                           if final_psi is not None else None),
            final_window_s=final_window_s,
            sustained_drop_psi=sustained_drop_psi,
            monitor_started_at=(monitor_started_at.isoformat()
                                if monitor_started_at is not None else None),
            # Addon-side measurement-quality columns.
            sustainedness_psi=stats["sustainedness_psi"],
            head_window_s=stats["head_window_s"],
            monitor_sample_count=stats["monitor_sample_count"],
            sighting_latency_s=sighting_latency_s,
            addon_measure_status=stats["status"],
            addon_measure_reason=stats["reason"],
            other_valve_state=other_valve_state,
            measured_noise_psi=stats["measured_noise_psi"],
            monitor_samples_json=_samples_json(monitor_samples),
        )

        # --- Cross-circuit verdict (vfd pump mode only). While this circuit's
        # valve was closed, did the UNTESTED circuit's pressure show pump
        # recharge cycling? If yes, the leak feeding the pump is on the other
        # line / upstream of this valve / inside the pump's own check valve.
        # STRICT invariant: a failure here must never affect the leak test's own
        # result — everything is best-effort and writes only annotation columns.
        try:
            if ended_at is not None:
                await self._pump_cross_check(circuit, run_at, ended_at)
        except Exception as e:
            log.warning("[%s] pump cross-check failed (non-fatal): %s",
                        circuit, e)

        # --- Reopen-slug backstop: did a fixture actually run? ---
        # Last rung of the demand ladder, and the only one that needs no
        # firmware support. Runs after the row exists and BEFORE the
        # notification, so a toilet flush never fires "leak detected".
        failed = final_result.startswith("Failed")
        held = failed and held_then_dropped(
            baseline_psi, threshold_psi, monitor_samples)
        draw_verdict = DRAW_HELD_THEN_DROP if held else None
        if ended is None:                   # else the reopen is long past
            try:
                draw_verdict = await self._post_restore_draw_check(
                    circuit_cfg, held=held)
            except Exception as e:
                log.warning("[%s] post-restore draw check failed (non-fatal): %s",
                            circuit, e)
            if self._stop.is_set():
                return {"result": "cancelled"}   # the next start alerts

        effective_result, retry_at = await self._conclude_test(
            circuit_cfg, run_at, notify_pass, notify_fail, triggered_by,
            final_result, draw_verdict, bool(hum is not None and hum.ran),
            duration_minutes, pressure_drop)

        log.info("[%s] leak test complete — %s (monitored %.2f min, %.2f PSI "
                 "drop, %.2f PSI lost settling, est %s mL/min)",
                 circuit, effective_result,
                 monitor_minutes or 0, pressure_drop or 0, settle_loss or 0,
                 f"{est_leak:.1f}" if est_leak is not None else "n/a")

        return {
            "result":           final_result,
            "effective_result": effective_result,
            "duration_minutes": duration_minutes,
            "monitor_minutes":  monitor_minutes,
            "baseline_psi":     baseline_psi,
            "closed_psi":       closed_psi,
            "settle_loss_psi":  settle_loss,
            "final_psi":        final_psi,
            "pressure_drop_psi": pressure_drop,
            "est_leak_ml_min":  est_leak,
            "draw_verdict":     draw_verdict,
            "retry_at":         retry_at.isoformat() if retry_at else None,
            "passed":           final_result == "Passed — no leak detected",
            "humidifier_ran":   hum.ran if hum is not None else None,
        }

    async def _conclude_test(
        self, circuit_cfg: Any, run_at: datetime, notify_pass: bool,
        notify_fail: bool, triggered_by: str, final_result: str,
        draw_verdict: Optional[str], hum_ran: bool,
        duration_minutes: Optional[float], pressure_drop: Optional[float],
    ) -> tuple:
        """What a stored result leads to: refill tags, a retry, the alert.
        Returns (effective result, retry time or None). ``hum_ran`` only ever
        explains: it never changes the result, the verdict or an alert."""
        circuit = circuit_cfg.circuit
        name    = circuit_cfg.label
        failed  = final_result.startswith("Failed")

        # --- Tag the refill the reopen just produced ---
        # Runs AFTER the draw check so draw_verdict is stored: a 'demand' test
        # (a fixture was running) claims nothing. The watch above already waited
        # out the window, so the detector has closed the refill event by now;
        # anything it still misses is picked up by the periodic reconcile.
        try:
            res = await run_db(reconcile_leak_test_refills, self._db,
                               circuit, lookback_days=1)
            if res.get("tagged"):
                log.info("[%s] tagged %d leak-test refill event(s)",
                         circuit, res["tagged"])
        except Exception as e:
            log.warning("[%s] refill tagging failed (non-fatal): %s", circuit, e)

        # The draw verdict only explains a failure: water used after a pass or
        # a stop is no reason to test again.
        demand = (final_result in DEMAND_RESULTS
                  or (failed and draw_verdict in DRAW_VERDICTS))
        effective_result = (
            "Aborted — water in use during test" if demand and failed
            else final_result
        )

        retry_at = None
        if (triggered_by == "scheduled"
                and datetime.now(timezone.utc) - run_at <= RESTART_GRACE):
            try:
                retry_at = await self._plan_retry(
                    circuit, run_at, demand=demand, leak=failed and not demand,
                    humidifier=hum_ran and failed and not demand)
            except Exception as e:
                log.warning("[%s] could not schedule a leak-test retry: %s",
                            circuit, e)

        await run_db(upsert_leak_test_schedule, self._db, circuit,
                     last_run_at=run_at.isoformat(),
                                  last_result=effective_result)

        # --- HA notification via AlertManager ---
        passed = final_result == "Passed — no leak detected"
        am = self._alert_manager
        if am and passed and notify_pass:
            await am.alert_leak_test_passed(
                circuit, duration_minutes, name)
        elif am and not passed and notify_fail and "Passed" not in final_result:
            if demand:
                # Never "leak detected" — a fixture was running, so the test
                # measured demand, not the plumbing. Silent while a retry is
                # coming: that one will report.
                if retry_at is None:
                    phantom = False
                    if triggered_by == "scheduled":
                        try:
                            phantom = await run_db(self._phantom_runs_sync,
                                                   circuit, run_at)
                        except Exception as e:
                            log.warning("[%s] phantom-flush check failed: %s",
                                        circuit, e)
                    await am.fire(
                        circuit, "leak_test",
                        title=f"Water Monitor — Leak test ({name})",
                        message=(PHANTOM_MESSAGE.format(n=PHANTOM_NIGHTS)
                                 if phantom else
                                 f"{effective_result}. Water was being used, so the "
                                 "test could not measure the line. It will run "
                                 "again on schedule."),
                        notification_id=f"water_leak_test_result_{circuit}",
                    )
            elif "Failed" in final_result or "leak" in final_result.lower():
                await am.alert_leak_test_failed(
                    circuit, pressure_drop, name,
                    note=(("The humidifier was running during this test, so "
                           "its fill may be the cause. "
                           + ("It will be tested again shortly."
                              if retry_at is not None else ""))
                          if hum_ran else ""))
            else:
                # Other non-pass results (aborted, skipped)
                await am.fire(
                    circuit, "leak_test",
                    title=f"Water Monitor — Leak test ({name})",
                    message=f"Result: {final_result}.",
                    notification_id=f"water_leak_test_result_{circuit}",
                )

        await self._remember(circuit, active_test_json=None)
        return effective_result, retry_at

    def _phantom_runs_sync(self, circuit: str, run_at: datetime) -> bool:
        """True when each of the last PHANTOM_NIGHTS scheduled runs (tries
        less than _TRIES_EXPIRE apart) was stopped on every try that closed
        the valve by a sudden drop with < 1 L back through the meter, and the
        humidifier ran in none of them."""
        rows = self._db.execute(
            "SELECT run_at, result, draw_verdict, humidifier_ran "
            "FROM leak_test_history WHERE circuit = ? "
            "AND triggered_by = 'scheduled' AND run_at <= ? AND run_at >= ? "
            "ORDER BY run_at DESC",
            (circuit, run_at.isoformat(),
             (run_at - timedelta(days=60)).isoformat())).fetchall()
        runs, last = [], None
        for r in rows:
            at = _parse_ts(r["run_at"])
            if at is None:
                continue
            if last is None or last - at > _TRIES_EXPIRE:
                if len(runs) == PHANTOM_NIGHTS:
                    break
                runs.append([])
            runs[-1].append(r)
            last = at

        def stopped(r) -> bool:
            if _row_get(r, "humidifier_ran"):
                return False
            if r["result"].startswith("Failed"):
                return r["draw_verdict"] == DRAW_HELD_THEN_DROP
            return (r["result"] == "Aborted — demand detected (sudden pressure "
                                   "drop)" and r["draw_verdict"] == "clean")

        def phantom(run) -> bool:
            closed = [r for r in run if not (r["result"] or "Not run"
                                             ).startswith("Not run")]
            return bool(closed) and all(stopped(r) for r in closed)

        return len(runs) == PHANTOM_NIGHTS and all(phantom(r) for r in runs)

    async def _read_float(self, entity_id: str) -> Optional[float]:
        """Read one HA entity as a float. None for an unset role, a missing
        entity, or a non-numeric state ('unavailable', 'unknown')."""
        if not entity_id:
            return None
        try:
            raw = await self._ha.get_state_value(entity_id, None)
            return float(raw)
        except (ValueError, TypeError):
            return None

    async def _flow_is_live(self, circuit_cfg: Any) -> bool:
        """True if water is moving on this circuit right now.

        Deliberately reads the flow RATE rather than a pulse timestamp, which
        the firmware uses: the add-on only sees HA state, and the pulse_meter
        rate holding nonzero for its 10 s timeout after flow stops is
        acceptable here (a 10 s over-hold defers a test, it never lets a bad
        one run). Compared against the circuit's own meter floor so a
        registration-floor dribble can't block every test forever."""
        rate = await self._read_float(getattr(circuit_cfg, "flow_sensor", ""))
        if rate is None:
            return False        # no reading is not evidence of flow
        try:
            floor = float(circuit_cfg.min_flow_lpm)
        except (AttributeError, TypeError, ValueError):
            floor = 0.15
        return rate >= floor

    def _compliance_ml_psi(self, circuit: str) -> Optional[float]:
        """Per-circuit mL-per-PSI of the section this valve isolates."""
        try:
            row = self._db.execute(
                "SELECT compliance_ml_psi FROM sensitivity_config "
                "WHERE circuit = ?", (circuit,)).fetchone()
        except sqlite3.Error:
            return DEFAULT_COMPLIANCE_ML_PSI
        val = row["compliance_ml_psi"] if row is not None else None
        if val is None:
            return DEFAULT_COMPLIANCE_ML_PSI
        try:
            val = float(val)
        except (TypeError, ValueError):
            return DEFAULT_COMPLIANCE_ML_PSI
        return val if val > 0 else DEFAULT_COMPLIANCE_ML_PSI

    def _estimate_leak_ml_min(
        self, circuit: str,
        pressure_drop: Optional[float],
        settle_loss: Optional[float],
        monitor_minutes: Optional[float],
        duration_minutes: Optional[float],
    ) -> Optional[float]:
        """Leak rate in mL/min from the pressure the line actually lost.

        Counts the settle-phase loss as well as the monitored drop — water that
        escaped before the baseline was frozen is still water — and divides by
        the whole isolated span. Returns None when there is nothing to divide
        by or no drop was recorded.
        """
        if pressure_drop is None or pressure_drop <= 0:
            return None
        span = duration_minutes if monitor_minutes is None else monitor_minutes
        if settle_loss and settle_loss > 0 and duration_minutes:
            # Settle loss happened over the pre-monitoring part of the span.
            total_psi = pressure_drop + settle_loss
            span = duration_minutes
        else:
            total_psi = pressure_drop
        if not span or span <= 0:
            return None
        compliance = self._compliance_ml_psi(circuit)
        if not compliance:
            return None
        return round(total_psi / span * compliance, 2)

    async def _post_restore_draw_check(
        self, circuit_cfg: Any, held: bool = False) -> Optional[str]:
        """Reopen-slug backstop — was a fixture running during the test?

        With the valve shut the meter is blind by construction, so the only
        remaining witness is what comes back through it once the valve reopens.
        A micro leak refills millilitres; a toilet that was flushed during the
        test finishes its fill and pulls litres. ``held`` = the pressure trace
        already showed a draw, for the small ones this check cannot see.
        Annotates the row and returns the verdict; never raises into the
        caller's result.
        """
        circuit = circuit_cfg.circuit
        vol_entity = getattr(circuit_cfg, "volume_sensor", "")
        verdict, slug = "unavailable", None
        if vol_entity:
            start_total = await self._read_float(vol_entity)
            try:
                await asyncio.wait_for(self._stop.wait(),
                                       timeout=POST_RESTORE_WATCH_S)
                if held:         # shutting down — the trace still stands
                    await run_db(self._store_draw_verdict_sync, circuit, None,
                                 DRAW_HELD_THEN_DROP)
                    return DRAW_HELD_THEN_DROP
                return None      # nothing measured — leave the row alone
            except asyncio.TimeoutError:
                pass
            end_total = await self._read_float(vol_entity)
            if start_total is not None and end_total is not None:
                delta = end_total - start_total
                if delta >= 0:   # negative = ESP reboot reset the total
                    slug = round(delta, 3)
                    verdict = ("demand" if delta >= POST_RESTORE_DEMAND_L
                               else "clean")
        if held and verdict != "demand":
            verdict = DRAW_HELD_THEN_DROP
        try:
            # DB hop after the HA volume reads. NO re-check: this stamps the
            # verdict onto the row for the test that just ran, and the values
            # come from meter totals already captured above; an interleaved
            # write cannot make that verdict wrong.
            await run_db(self._store_draw_verdict_sync, circuit, slug, verdict)
        except sqlite3.Error as e:
            log.warning("[%s] could not store draw verdict: %s", circuit, e)
        log.info("[%s] post-restore draw check: %s (%s L back through the meter)",
                 circuit, verdict, slug)
        return verdict

    async def _other_valve_state(self, tested_circuit: str) -> str:
        """The OTHER circuit's valve state at monitor start:
        'open' | 'closed' | 'unknown' | 'none' (single-circuit home).
        Recorded on the verdict row; 'open' marks the addon-side measurement
        indeterminate (pump-held supply + seal ripple = false-signal source).
        Best-effort: a fetch failure reads as 'unknown', never an error."""
        other = next((c for c in self._cfg.circuits
                      if c.circuit != tested_circuit), None)
        if other is None:
            return "none"
        entity = getattr(other, "valve_entity", None)
        if not entity:
            return "none"
        try:
            s = str(await self._ha.get_state_value(entity, "") or "").lower()
        except Exception:
            return "unknown"
        if s in ("open", "opening", "on"):
            return "open"
        if s in ("closed", "closing", "off"):
            return "closed"
        return "unknown"

    async def _pump_cross_check(self, tested_circuit: str,
                                start_dt, end_dt) -> None:
        """Annotate the just-stored leak-test row with the UNTESTED circuit's
        pump verdict. Runs only under confirmed vfd pump mode; fetches the
        sibling circuit's pressure AND flow for the test window (any registered
        flow there demotes to 'not_applicable' — an icemaker fill would fake
        cycling). Writes 'unavailable' on fetch failure so a blank column is
        distinguishable from "never ran"."""
        if not await run_db(pump_gates_active, self._db, tested_circuit):
            return
        other = next((c for c in self._cfg.circuits
                      if c.circuit != tested_circuit), None)
        if other is None:
            return
        # The observer circuit's sensors sit DOWNSTREAM of its own valve —
        # they only see the shared supply (and therefore the pump) while that
        # valve is open. If it's closed too (safety fault, manual shutoff),
        # both circuits are isolated and a flat trace would read as a false
        # "pump quiet / no leak anywhere" — demote to not_applicable instead.
        other_valve = getattr(other, "valve_entity", None)
        if other_valve:
            try:
                vstate = await self._ha.get_state_value(other_valve, "")
                if str(vstate).lower() in ("closed", "closing"):
                    await run_db(self._store_pump_na_sync, tested_circuit)
                    log.info("[%s] pump cross-check skipped — observer "
                             "circuit %s valve is closed (both sides "
                             "isolated)", tested_circuit, other.circuit)
                    return
            except Exception:
                pass    # unknown valve state → proceed; fetch guards remain
        pressure_entity = (getattr(other, "pressure_history_sensor", None)
                           or getattr(other, "pressure_avg_sensor", None))
        flow_entity = getattr(other, "flow_sensor", None)
        verdict, cycles, period = "unavailable", None, None
        if pressure_entity and flow_entity:
            try:
                hist = await self._ha.get_history_batch(
                    [pressure_entity, flow_entity], start_dt, end_dt)
                from .pump_regime_detector import _ffill_1hz
                from .pump_regime_math import classify_cross_circuit
                n = max(int((end_dt - start_dt).total_seconds()), 60)
                pres = _ffill_1hz(hist.get(pressure_entity) or [], start_dt, n)
                flow = _ffill_1hz(hist.get(flow_entity) or [], start_dt, n,
                                  default=0.0)
                if (hist.get(pressure_entity) or []):
                    # This home's learned recharge period is the yardstick for
                    # "was the window long enough to call quiet". Without it a
                    # zero-rise window is judged against the 60 s floor, which
                    # let a 5-minute test on a ~170 s pump claim "Pump quiet"
                    # it hadn't watched long enough to earn.
                    learned_period = await run_db(
                        self._learned_pump_period_sync)
                    verdict, cycles, period = classify_cross_circuit(
                        pres, flow, expected_period_s=learned_period)
            except Exception as e:
                log.warning("[%s] pump cross-check fetch failed: %s",
                            tested_circuit, e)
        # DB hop after the HA history fetch. NO re-check: the verdict describes
        # the observer circuit's behaviour during the test that just ran,
        # stamped onto that test's row.
        await run_db(self._store_pump_verdict_sync, tested_circuit, cycles,
                     period, verdict)
        log.info("[%s] pump cross-check: %s (%s cycles on %s)",
                 tested_circuit, verdict, cycles, other.circuit)

    def _store_draw_verdict_sync(self, circuit, slug, verdict) -> None:
        """Stamp the post-restore draw verdict onto the latest row."""
        self._db.execute(
            "UPDATE leak_test_history SET post_restore_volume_l = ?, "
            "  draw_verdict = ? "
            "WHERE id = (SELECT MAX(id) FROM leak_test_history "
            "            WHERE circuit = ?)",
            (slug, verdict, circuit))
        self._db.commit()

    def _store_pump_na_sync(self, tested_circuit: str) -> None:
        """Mark the pump cross-check not-applicable on the latest row."""
        self._db.execute(
            "UPDATE leak_test_history SET pump_verdict = "
            "'not_applicable' WHERE id = (SELECT MAX(id) FROM "
            "leak_test_history WHERE circuit = ?)",
            (tested_circuit,))
        self._db.commit()

    def _learned_pump_period_sync(self):
        """The learned pump detect period, if any."""
        try:
            row = self._db.execute(
                "SELECT pump_detect_period_s FROM home_profile "
                "WHERE id = 1").fetchone()
            if row is not None and row["pump_detect_period_s"]:
                return float(row["pump_detect_period_s"])
        except sqlite3.Error:
            pass
        return None

    def _store_pump_verdict_sync(self, tested_circuit, cycles, period,
                                 verdict) -> None:
        """Stamp the pump cross-check verdict onto the latest row."""
        self._db.execute(
            "UPDATE leak_test_history SET other_circuit_cycles = ?, "
            "  other_circuit_period_s = ?, pump_verdict = ? "
            "WHERE id = (SELECT MAX(id) FROM leak_test_history "
            "            WHERE circuit = ?)",
            (cycles, period, verdict, tested_circuit))
        self._db.commit()

    def _compute_next_run(
        self, schedule: Any, now: Optional[datetime] = None,
        *, after_trigger: bool = False, last_run: Optional[datetime] = None,
        span_min: float = _DEFAULT_SPAN_MIN,
    ) -> Optional[datetime]:
        """Next scheduled run, in UTC.

        The candidate is built in local (HA) time so ``run_hour=2`` means 2 AM
        local, not 2 AM UTC; ``now`` defaults to ``datetime.now(self._ha_tz)``
        and must be tz-aware. ``after_trigger`` (set by ``_check_schedule``
        right after dispatch) and ``last_run`` (the last scheduled test, at
        boot) keep auto-learn moving ``run_hour`` later today from scheduling a
        second test the same day: the run is at least MIN_RUN_GAP after it.
        """
        if now is None:
            now = datetime.now(self._ha_tz)
        elif now.tzinfo is None:
            raise ValueError("now must be timezone-aware")

        now_local  = now.astimezone(self._ha_tz)
        ran        = now if after_trigger else last_run
        after      = (now_local if ran is None else
                      max(now_local, ran.astimezone(self._ha_tz) + MIN_RUN_GAP))
        freq       = schedule["frequency"]
        run_hour   = schedule["run_hour"]       # 0 is midnight, not unset
        if run_hour is None:
            run_hour = 2
        run_minute = schedule["run_minute"] or 0

        if freq == "daily":
            today = now_local.replace(hour=run_hour, minute=run_minute,
                                      second=0, microsecond=0)

            # Compared AFTER the blackout push: a recompute between run_hour
            # and the pushed time must keep today's test, not skip the day.
            def _pushed(days: int):
                return self._push_past_softener_blackout(
                    today + timedelta(days=days), _row_get(schedule, "circuit"),
                    span_min)

            days = 0
            candidate = _pushed(days)
            while candidate <= after and days < 3:
                days += 1
                candidate = _pushed(days)
            return candidate.astimezone(timezone.utc)

        target_dow = schedule["day_of_week"] or 0   # 0=Monday
        days_ahead = (target_dow - now_local.weekday()) % 7
        # If today is the target weekday, only push to next week if today's
        # run_hour has already passed — otherwise today at run_hour is the
        # correct next run (mirroring the daily branch's same-day handling).
        candidate = (now_local + timedelta(days=days_ahead)).replace(
            hour=run_hour, minute=run_minute, second=0, microsecond=0)
        if days_ahead == 0 and candidate <= after:
            days_ahead = 7
            candidate = (now_local + timedelta(days=days_ahead)).replace(
                hour=run_hour, minute=run_minute, second=0, microsecond=0)
        if freq == "fortnightly" and days_ahead != 0:
            # Fortnightly = same weekday two weeks out, unless we already
            # picked "today" (no extra week needed in that case).
            candidate += timedelta(days=7)

        if freq == "monthly":
            week_of_month = schedule["week_of_month"] or 1
            candidate = _nth_weekday_of_month(
                now_local.year, now_local.month, target_dow, week_of_month,
                run_hour, run_minute, self._ha_tz)
            if candidate.astimezone(timezone.utc) <= after.astimezone(timezone.utc):
                if now_local.month == 12:
                    candidate = _nth_weekday_of_month(
                        now_local.year + 1, 1, target_dow, week_of_month,
                        run_hour, run_minute, self._ha_tz)
                else:
                    candidate = _nth_weekday_of_month(
                        now_local.year, now_local.month + 1, target_dow,
                        week_of_month, run_hour, run_minute, self._ha_tz)

        candidate = self._push_past_softener_blackout(
            candidate, _row_get(schedule, "circuit"), span_min)
        return candidate.astimezone(timezone.utc)

    async def _store_result(
        self, circuit: str, run_at: datetime, triggered_by: str,
        result: str, duration: Optional[float],
        baseline_psi: Optional[float], final_psi: Optional[float],
        pressure_drop: Optional[float],
        *,
        closed_psi: Optional[float] = None,
        settle_loss_psi: Optional[float] = None,
        monitor_minutes: Optional[float] = None,
        threshold_psi: Optional[float] = None,
        est_leak_ml_min: Optional[float] = None,
        baseline_read_ts: Optional[str] = None,
        final_read_ts: Optional[str] = None,
        final_window_s: Optional[float] = None,
        sustained_drop_psi: Optional[float] = None,
        monitor_started_at: Optional[str] = None,
        sustainedness_psi: Optional[float] = None,
        head_window_s: Optional[float] = None,
        monitor_sample_count: Optional[int] = None,
        sighting_latency_s: Optional[float] = None,
        addon_measure_status: Optional[str] = None,
        addon_measure_reason: Optional[str] = None,
        other_valve_state: Optional[str] = None,
        measured_noise_psi: Optional[float] = None,
        monitor_samples_json: Optional[str] = None,
    ) -> None:
        await run_db(
            insert_leak_test_history,
            self._db,
            circuit=circuit,
            run_at=run_at.isoformat(),
            triggered_by=triggered_by,
            result=result,
            duration_minutes=duration,
            baseline_psi=baseline_psi,
            final_psi=final_psi,
            pressure_drop_psi=pressure_drop,
            closed_psi=closed_psi,
            settle_loss_psi=settle_loss_psi,
            monitor_minutes=monitor_minutes,
            threshold_psi=threshold_psi,
            est_leak_ml_min=est_leak_ml_min,
            # Measurement provenance + sustained-drop figure.
            baseline_read_ts=baseline_read_ts,
            final_read_ts=final_read_ts,
            final_window_s=final_window_s,
            sustained_drop_psi=sustained_drop_psi,
            monitor_started_at=monitor_started_at,
            # Measurement-quality columns.
            sustainedness_psi=sustainedness_psi,
            head_window_s=head_window_s,
            monitor_sample_count=monitor_sample_count,
            sighting_latency_s=sighting_latency_s,
            addon_measure_status=addon_measure_status,
            addon_measure_reason=addon_measure_reason,
            other_valve_state=other_valve_state,
            measured_noise_psi=measured_noise_psi,
            monitor_samples_json=monitor_samples_json,
        )


def _sustained_drop(baseline_psi, samples):
    """(sustained_drop_psi, final_window_s, tail_ts) from the monitor-window
    fast-pressure samples: baseline − median of the last up-to-3 samples
    (~20–30 s at the 10 s poll cadence). The median makes a single dipped read
    harmless; the tail placement makes a dip the line RECOVERED from read near
    zero — the case a single-read drop misreports as a multi-psi leak.
    (None, None, None) when there is no baseline or no samples (aborts,
    pre-3.13.2 firmware).
    """
    tail = list(samples)[-3:]
    if not tail or baseline_psi is None:
        return None, None, None
    # Delegated to _median so there is ONE even-n convention in this module —
    # do not open-code ``vals[len(vals) // 2]`` here (upper middle on a 2-sample
    # tail).
    median_psi = _median([p for _, p in tail])
    window_s = round((tail[-1][0] - tail[0][0]).total_seconds(), 1)
    return round(baseline_psi - median_psi, 2), window_s, tail[-1][0]


# held_then_dropped: the line held this long, then fell within this long (three
# 10 s polls). _HOLD_PSI is also capped at a sixth of the leak threshold, so a
# leak draining at a steady rate can never satisfy both at any threshold.
_HOLD_PSI = 0.5
_HOLD_MIN_S = 30.0
_DROP_MAX_S = 35.0


def held_then_dropped(baseline_psi, threshold_psi, samples) -> bool:
    """True when a FAILED test's line held flat and then fell past the threshold
    at once: a valve opened somewhere. A leak drains the sealed section from the
    first sample, so it has no hold. A line already falling when the test began
    returns False — that trace cannot be told from a leak.

    Do NOT add meter flow as evidence. The meter reads nothing while the valve
    is shut; the flow seen around a failure is the reopen refill, ~3 s after the
    threshold trips on every failure, and a real leak refills the same way.
    """
    if baseline_psi is None or not samples:
        return False
    hold_psi = min(_HOLD_PSI, float(threshold_psi or 3.0) / 6.0)
    top = float(baseline_psi)
    held_until = None
    for t, p in samples:
        top = max(top, p)
        if top - p > hold_psi:
            break
        held_until = t
    if held_until is None:
        return False
    return ((held_until - samples[0][0]).total_seconds() >= _HOLD_MIN_S
            and (samples[-1][0] - held_until).total_seconds() <= _DROP_MAX_S)


# Minimum samples per phase — a one-sample "median" is an instantaneous read
# wearing a robust-statistic label.
_MIN_PHASE_SAMPLES = 3
# Never-below bound for the measured noise floor. The firmware baseline is a
# single publish of a 1.375 s-smoothed 0.01-psi stream: quantization is a
# non-issue, but pressure structure slower than ~1.4 s (pump/solenoid ripple)
# survives the smoothing, and the measured floor is sized to that.
_NOISE_FLOOR_MIN_PSI = 0.15


def _median(vals):
    """Median with the STANDARD even-n convention (mean of the two middles).

    The upper middle ``s[len(s) // 2]`` biases the MAD, and so the noise floor,
    HIGH on the two even-n call sites below (the detrended residuals and their
    absolute deviations, both length n of the whole monitor window), so a
    genuine held decay reads as 'within_noise'.

    Do NOT merge with ``fixture_health._median``: the bodies are identical
    except on EMPTY input, where this returns ``None`` and that returns
    ``0.0`` — a 0.0 median silently becomes a real data point; None forces the
    caller to decide. The two ``_mad`` helpers are separately unmergeable:
    only one of them applies MAD_SCALE.
    """
    s = sorted(vals)
    if not s:
        return None
    mid = len(s) // 2
    return s[mid] if len(s) % 2 else (s[mid - 1] + s[mid]) / 2.0


def _samples_json(samples) -> Optional[str]:
    """Raw (iso_ts, psi) monitor samples for retention."""
    if not samples:
        return None
    return json.dumps([[t.isoformat(), p] for t, p in samples])


def _monitor_stats(baseline_psi, samples, other_valve_state="none"):
    """Addon-side measurement statistics over the monitor window.

    Magnitude (same definition as _sustained_drop): the FIRMWARE frozen
    baseline − tail median. An addon-side baseline would start after decay has
    already begun on a real leak and understate the drop.
    Shape: ``sustainedness_psi`` = head median − tail median; ~0 flat, positive
    = kept falling (held, leak-like), negative = RECOVERED (transient dip).
    Shape only, never magnitude.
    Status: 'ok' | 'indeterminate' (+reason) gates every addon-side consumer
    (leak-rate estimate, transient-dip note). None = no samples at all
    (pre-3.13.2 firmware, aborts) — the only case the legacy pressure_drop
    fallback may cover, never a withheld figure.
    Noise floor: robust σ (1.4826 × MAD) of residuals from a least-squares line
    over the whole window (detrending removes the leak slope; what remains is
    noise + ripple). |drop| ≤ max(3σ, 0.15) → 'within_noise'.
    SCOPE LIMIT: all of this governs ONLY the addon-side annotation and the
    transient-dip note; the firmware's threshold_psi and the firmware test
    itself are never adjusted by any of it."""
    out = {"sustained_drop_psi": None, "final_window_s": None, "tail_ts": None,
           "sustainedness_psi": None, "head_window_s": None,
           "monitor_sample_count": len(samples) if samples else 0,
           "measured_noise_psi": None, "status": None, "reason": None}
    if not samples or baseline_psi is None:
        return out          # legacy path: no addon measurement ever existed
    pts = list(samples)
    n = len(pts)
    # B2 — per-phase minimum; head and tail must be distinct sample sets.
    if n < 2 * _MIN_PHASE_SAMPLES:
        out["status"] = "indeterminate"
        out["reason"] = "insufficient_samples"
        return out          # figure withheld entirely (NULL)
    tail = pts[-_MIN_PHASE_SAMPLES:]
    head = pts[:_MIN_PHASE_SAMPLES]
    tail_median = _median([p for _, p in tail])
    head_median = _median([p for _, p in head])
    out["sustained_drop_psi"] = round(baseline_psi - tail_median, 2)
    out["final_window_s"] = round(
        (tail[-1][0] - tail[0][0]).total_seconds(), 1)
    out["tail_ts"] = tail[-1][0]
    out["sustainedness_psi"] = round(head_median - tail_median, 2)
    out["head_window_s"] = round(
        (head[-1][0] - head[0][0]).total_seconds(), 1)
    # B4 — measured noise floor: robust σ of detrended residuals.
    t0 = pts[0][0]
    xs = [(t - t0).total_seconds() for t, _ in pts]
    ys = [p for _, p in pts]
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    denom = sum((x - mean_x) ** 2 for x in xs)
    slope = (sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / denom
             if denom > 0 else 0.0)
    resid = [y - (mean_y + slope * (x - mean_x)) for x, y in zip(xs, ys)]
    med_r = _median(resid)
    mad = _median([abs(r - med_r) for r in resid])
    sigma = 1.4826 * mad
    noise_floor = max(_NOISE_FLOOR_MIN_PSI, 3.0 * sigma)
    out["measured_noise_psi"] = round(noise_floor, 3)
    # B3 — state guarantee: an open other valve keeps the shared supply
    # pump-held (VFD constant pressure); ripple through an imperfect seal is
    # a known false-signal source.
    if str(other_valve_state).lower() in ("open", "opening", "on"):
        out["status"] = "indeterminate"
        out["reason"] = "other_valve_open"
        return out
    if abs(out["sustained_drop_psi"]) <= noise_floor:
        out["status"] = "indeterminate"
        out["reason"] = "within_noise"
        return out
    out["status"] = "ok"
    return out


def _parse_utc_ts(ts_str: str) -> datetime:
    """Parse an hour_ts string (UTC, possibly naive or Z-suffixed) to UTC datetime."""
    s = ts_str.replace("Z", "+00:00")
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _nth_weekday_of_month(
    year: int, month: int, weekday: int, n: int, hour: int, minute: int,
    tz: tzinfo = timezone.utc,
) -> datetime:
    """Return the nth occurrence of weekday in the given month, in timezone ``tz``."""
    first = datetime(year, month, 1, hour, minute, tzinfo=tz)
    days_ahead = (weekday - first.weekday()) % 7
    first_occurrence = first + timedelta(days=days_ahead)

    if n == -1:
        while (first_occurrence + timedelta(weeks=1)).month == month:
            first_occurrence += timedelta(weeks=1)
        return first_occurrence

    return first_occurrence + timedelta(weeks=n - 1)

"""Database schema version guard — squashed baseline 20260801.

Startup order: database.py init_db() → _create_schema() creates all tables,
then run_migrations() verifies/stamps the version.

A fresh database gets every baseline column (signature_source included) from
step 1 and is stamped at the baseline version here. An old pre-squash database
fails fast at startup: delete the DB and restart.
"""
from __future__ import annotations

import json
import logging
import math
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
from .anomaly_baseline import (fit_usage_baselines, invalidate_baseline_cache,
                               rejudge_flagged_events)
from .database import local_day_of, rezero_rows_with_zeroing_flag

log = logging.getLogger(__name__)

_BASELINE_VERSION: int = 20260801
# What each version did is the _MIGRATIONS table at the bottom of this file:
# each entry pairs the number with the function that implements it, and that
# function's docstring says why.
#
# VERSION-NUMBER CONVENTION: YYYYMM + a 2-digit per-month sequence (20260801 =
# August 2026 #01; September rolls to 20260901). The historical 202605xx run
# drifted into a plain sequence with the month stuck at 05. Everything stays
# strictly increasing, so stamped DBs walk forward unchanged. Never reuse or
# reorder a shipped number: 20260819 shipped in September under August's prefix
# and STAYS that way — renumbering it would make the live databases it stamped
# fail the _UPGRADEABLE_VERSIONS check below and be told to delete themselves.
# THE NEXT MIGRATION IS 20260916.
_CURRENT_VERSION: int = 20260915

# Roles removed when the firmware switched waveform delivery from 5 chunked
# text sensors to a single HA event (firmware 3.8.0). Old DBs may still carry
# circuit_entity_map rows for these — the migration deletes them so the
# discovery wizard doesn't display stale entries.
_RETIRED_WF_ROLES: tuple = (
    "wf_start_flow_sensor",
    "wf_start_pressure_sensor",
    "wf_full_flow_sensor",
    "wf_full_pressure_sensor",
    "wf_metadata_sensor",
)


_ACTIVE_FLOW_NEW_COLUMNS: tuple = (
    ("flow_integral_litres", "REAL"),
    ("active_flow_duration_seconds", "REAL"),
    ("true_avg_flow_lpm", "REAL"),
    ("flow_on_ratio", "REAL"),
    ("active_flow_segment_count", "INTEGER"),
    ("flow_cv_on_segments", "REAL"),
    ("integration_quality", "TEXT"),
    ("volume_litres_original", "REAL"),
    ("volume_recomputed_at", "TIMESTAMP"),
)


_CYCLE_PULSE_NEW_COLUMNS: tuple = (
    ("cycle_pulse_count", "INTEGER"),
)


_LABEL_SOURCE_NEW_COLUMNS: tuple = (
    ("fixture_label_source", "TEXT"),
)


def _get_version(conn: sqlite3.Connection) -> int:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS _schema_version (
            version INTEGER NOT NULL DEFAULT 0
        )""")
    row = conn.execute("SELECT version FROM _schema_version").fetchone()
    if not row:
        conn.execute("INSERT INTO _schema_version VALUES (0)")
        conn.commit()
        return 0
    return row[0]


def _set_version(conn: sqlite3.Connection, version: int) -> None:
    conn.execute("UPDATE _schema_version SET version = ?", (version,))
    conn.commit()


# Column lookups — one PRAGMA per table per schema change, not one per question.
# An ordinary boot asks `_has_column` 106 times across 15 tables; each question
# ran its own `PRAGMA table_info` (122 rows for `events`, 160 µs a call) while
# `PRAGMA schema_version` costs 1.5 µs. Measured: ordinary boot 106 PRAGMAs ->
# 14, full walk from the baseline 259 -> 40, the boot guard 11.1 ms -> 1.65 ms.
#
# ⛔ MIGRATIONS ADD COLUMNS AS THEY RUN. A cache answering a stale "column is
# missing" makes a later step re-run an ALTER that already happened, or run a
# backfill guarded on the column being new — schema corruption mid-chain, where
# a wrong answer costs the user their database. Two INDEPENDENT guards, either
# sufficient on its own:
#
#   1. `PRAGMA schema_version` is SQLite's schema cookie: it increments on every
#      schema change (ALTER ADD/DROP COLUMN, CREATE/DROP TABLE or INDEX, RENAME)
#      and never on plain DML (verified on the 3.39 this ships with). The
#      snapshot carries the cookie it was read at and is dropped whole when the
#      cookie moves, so a change made by ANY code path invalidates it — there is
#      no invalidate hook for a writer to forget.
#   2. A snapshot may only ever answer TRUE. "Column is missing" always re-reads
#      the PRAGMA first, so the stale-False failure is unreachable even on a
#      SQLite build that did not bump the cookie. Missing-column answers cost
#      what they always did; present-column answers become a dict lookup.
#
# The snapshot holds ONE connection at a time, by strong reference, compared
# with `is`. Keying on `id(conn)` would be a correctness bug: sqlite3.Connection
# supports neither weak references nor attributes, ids are recycled once a
# connection is freed, and cookie values are small integers that collide
# readily across the many databases one test run builds.
_SNAPSHOT_LOCK = threading.Lock()
_COLUMN_SNAPSHOT: dict = {"conn": None, "cookie": None, "tables": {}}


def _schema_cookie(conn: sqlite3.Connection) -> Optional[int]:
    """SQLite's schema cookie, or None when it cannot be read (→ no caching)."""
    try:
        row = conn.execute("PRAGMA schema_version").fetchone()
    except sqlite3.Error:                   # pragma: no cover - defensive
        return None
    return int(row[0]) if row else None


def _table_columns(conn: sqlite3.Connection, table: str,
                   _force: bool = False) -> frozenset:
    """Column names of ``table`` — from the snapshot when it is still valid."""
    cookie = _schema_cookie(conn)
    with _SNAPSHOT_LOCK:
        snap = _COLUMN_SNAPSHOT
        if snap["conn"] is not conn or snap["cookie"] != cookie:
            snap["conn"], snap["cookie"], snap["tables"] = conn, cookie, {}
        cols = None if _force else snap["tables"].get(table)
        if cols is None:
            cols = frozenset(
                row[1] for row in conn.execute(f"PRAGMA table_info({table})"))
            if cookie is not None:
                snap["tables"][table] = cols
    return cols


def _has_column(conn: sqlite3.Connection, table: str, column: str) -> bool:
    if column in _table_columns(conn, table):
        return True
    # Guard 2: never answer "missing" out of the snapshot.
    return column in _table_columns(conn, table, _force=True)


def _has_table(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table,),
    ).fetchone() is not None


def _add_columns(conn: sqlite3.Connection, table: str, columns,
                 *, if_table_exists: bool = False) -> list:
    """ADD COLUMN every ``(name, decl)`` pair ``table`` is missing.

    Returns the columns actually added, so a backfill that must run only for a
    NEWLY added column can keep that coupling explicit.

    ``if_table_exists=True`` is deliberately NOT the default: a step that raises
    on a missing table must keep raising, because the chain stamps the schema
    version only after every step RETURNS. A silent skip would let the DB stamp
    itself current with the column absent, and the next boot's guard answers
    that with "Delete the database file and restart the add-on."
    """
    if if_table_exists and not _has_table(conn, table):
        return []
    added = []
    for col, decl in columns:
        if _has_column(conn, table, col):
            continue
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")
        log.info("Added %s.%s (%s)", table, col, decl)
        added.append(col)
    return added


# The waveform-claim index — re-added after every chain run (see the helper).
_WF_CLAIM_INDEX_COLUMNS: tuple = ("circuit", "waveform_boot_id",
                                  "waveform_event_id")
_WF_CLAIM_INDEX_DDL = (
    "CREATE INDEX IF NOT EXISTS idx_events_wf_claim "
    "ON events (circuit, waveform_boot_id, waveform_event_id)"
)


def _ensure_wf_claim_index(conn: sqlite3.Connection) -> None:
    """Create ``idx_events_wf_claim`` when the columns it covers exist.

    ⛔ THIS INDEX MUST NOT MOVE INTO THE SCHEMA DDL SCRIPT. ``_create_schema`` /
    ``schema.sql`` also runs against UPGRADE databases, BEFORE any migration,
    and the index covers ``events.waveform_boot_id``, which only arrives with
    migration 20260573 — against a pre-20260573 database SQLite raises and the
    add-on cannot boot (see the NOTE beside the events indexes in schema.sql).
    The same applies to ``idx_events_verdict_pin`` (20260818) and to the two
    indexes 20260902 adds.

    So the index can only come from a migration — and a database stamped AFTER
    20260573 is built by the current schema script (which omits it) and never
    walks back through the step that created it, so without a re-add at the end
    of every chain run (``_run_migrations_impl`` does it, version-independently)
    it would end the walk without the index and every claim lookup would
    table-scan ``events`` on add-on hardware. ``test_migration_file_cleanups.py``
    asserts the index after a fresh install and after forward walks.

    Plain, NOT unique: the live path writes events through a wide upsert, and a
    constraint violation there would abort event storage entirely. The
    check-first SELECT in ``_wf_already_claimed`` is the enforcement.

    Schema-drift check: this index is present in a migration-built database and
    deliberately ABSENT from the schema DDL, so a drift test must allowlist
    ``idx_events_wf_claim`` (likewise ``idx_events_verdict_pin``,
    ``idx_events_circuit_cluster`` and ``idx_events_fixture``).

    Guarded on every indexed column: other migration tests run this chain
    against stub ``events`` tables carrying only their own step's columns, and
    an index over a missing column aborts the whole run. Idempotent
    (``IF NOT EXISTS``), safe to call from any migration body.
    """
    if not _has_table(conn, "events"):
        return
    if not all(_has_column(conn, "events", c)
               for c in _WF_CLAIM_INDEX_COLUMNS):
        return
    conn.execute(_WF_CLAIM_INDEX_DDL)
    conn.commit()


_VERDICT_PIN_COLUMNS: tuple = (
    ("verdict_pin", "TEXT"),
    ("verdict_pin_veff", "REAL"),
    ("verdict_pin_set_at", "TEXT"),
)


def _ensure_verdict_pin_columns(conn: sqlite3.Connection) -> None:
    """Add the verdict-pin columns (+ their index) when absent. Idempotent.

    Called from the TOP of BOTH 20260817 and 20260818, and that is load-bearing:
    20260817 replays ``cleanup_all_overlaps`` over all history, and that
    resolver WRITES the pin although the columns nominally arrive one migration
    later — creating them here closes the window.

    ⛔ SWAPPING 20260817 and 20260818 so the columns land first is a
    BOOT-BREAKER. ``_run_migrations_impl`` runs ``[fn for v, fn in _MIGRATIONS
    if v > version]`` and then stamps ``_CURRENT_VERSION`` unconditionally. A
    database stamped exactly 20260817 is a REAL shipped state; after a swap it
    would run only the re-sweep, never receive these three ALTERs, still be
    stamped current, and fail every later boot on the current-version guard
    with "Delete the database file." Shipped migration numbers do not move.

    Guarded for stub ``events`` tables (older migration tests build one with
    only their own step's columns); the index is created only once ``circuit``
    exists.
    """
    if not _has_table(conn, "events"):
        return
    _add_columns(conn, "events", _VERDICT_PIN_COLUMNS)
    if _has_column(conn, "events", "circuit"):
        conn.execute("CREATE INDEX IF NOT EXISTS idx_events_verdict_pin "
                     "ON events (circuit, verdict_pin)")
    conn.commit()


# Best-effort backfill failures — loud, and on the record. The one-shot DATA
# repairs (20260802/03/04) must never keep the add-on from booting, but the
# chain stamps _CURRENT_VERSION afterwards and the `_missing_*` verifiers only
# check SCHEMA, so a DB reporting itself current can be one where a repair
# never ran and never will. Such failures are logged at ERROR with the
# migration id and recorded here, so "did the repair run?" is answerable.
# Created on demand (nothing reads it on the happy path, so _create_schema
# deliberately does not mirror it) and never itself allowed to break boot.
_MIGRATION_FAILURES_DDL = (
    "CREATE TABLE IF NOT EXISTS migration_failures ("
    " version INTEGER NOT NULL,"
    " step TEXT NOT NULL,"
    " error TEXT NOT NULL,"
    " first_failed_at TEXT NOT NULL,"
    " last_failed_at TEXT NOT NULL,"
    " failures INTEGER NOT NULL DEFAULT 1,"
    " PRIMARY KEY (version, step))"
)


def _record_migration_failure(
    conn: sqlite3.Connection,
    version: int,
    step: str,
    exc: BaseException,
) -> None:
    """Log a skipped best-effort migration step at ERROR and record it.

    Never raises: it is called from an except handler on the boot path, and a
    failure to record a failure must not escalate into a failure to boot.
    """
    log.error(
        "Migration %d: %s FAILED and was SKIPPED — the data repair it performs "
        "has NOT run and nothing re-runs it automatically (the schema version "
        "is still stamped current). Recorded in migration_failures. %s: %s",
        version, step, type(exc).__name__, exc, exc_info=True,
    )
    try:
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        conn.execute(_MIGRATION_FAILURES_DDL)
        conn.execute(
            "INSERT INTO migration_failures "
            " (version, step, error, first_failed_at, last_failed_at, failures) "
            "VALUES (?, ?, ?, ?, ?, 1) "
            "ON CONFLICT(version, step) DO UPDATE SET "
            " error = excluded.error, last_failed_at = excluded.last_failed_at, "
            " failures = migration_failures.failures + 1",
            (int(version), str(step), f"{type(exc).__name__}: {exc}"[:500],
             now, now),
        )
        conn.commit()
    except Exception as rec_exc:  # pragma: no cover - defensive
        log.error("Migration %d: could not record the failure above: %s",
                  version, rec_exc)


# Required columns in the events table that only exist in the baseline schema.
# Checking multiple columns is more robust — an old DB might have some
# backfilled but not others.
_BASELINE_EVENT_COLUMNS: frozenset = frozenset({
    "signature_source",        # new in squash (never present in pre-squash DBs)
    "esp_waveform_used",       # added in migration 031
    "pressure_signature_json", # added in migration 029
    "waveform_overlap_score",  # added in migration 031
})

# Columns added by the 20260526 degraded-supply migration. Used to verify the
# migration has actually run on a DB claiming version 20260526 (catches the
# case where _schema_version was stamped without the migration applying).
_DEGRADED_EVENT_COLUMNS: frozenset = frozenset({
    "degraded_supply",
    "volume_litres_effective",
    "hourly_volume_applied_bucket",
})


#: Columns a database stamped at _CURRENT_VERSION must carry, and the name the
#: boot error reports for each — ONE list, because per-migration verifiers that
#: each restated their own column list drifted apart. A third element overrides
#: the reported name (some report a bare column, most "table.column").
#: Table-CONDITIONAL requirements are not here: "required only when the table
#: exists" is a different rule, and those verifiers live below.
_REQUIRED_COLUMNS: tuple = (
    ('circuit_profile'    , 'pulses_per_litre'               ),
    ('circuit_profile'    , 'valve_type'                     , 'valve_type'),
    ('events'             , 'active_flow_duration_seconds'   , 'active_flow_duration_seconds'),
    ('events'             , 'active_flow_segment_count'      , 'active_flow_segment_count'),
    ('events'             , 'cycle_group_id'                 ),
    ('events'             , 'cycle_pulse_count'              , 'cycle_pulse_count'),
    ('events'             , 'degraded_supply'                , 'degraded_supply'),
    ('events'             , 'embedded_fixtures_json'         ),
    ('events'             , 'esp_waveform_used'              , 'esp_waveform_used'),
    ('events'             , 'fixture_label_source'           , 'fixture_label_source'),
    ('events'             , 'flow_cv_on_segments'            , 'flow_cv_on_segments'),
    ('events'             , 'flow_integral_litres'           , 'flow_integral_litres'),
    ('events'             , 'flow_on_ratio'                  , 'flow_on_ratio'),
    ('events'             , 'flow_pressure_corr'             ),
    ('events'             , 'hourly_volume_applied_bucket'   , 'hourly_volume_applied_bucket'),
    ('events'             , 'integration_quality'            , 'integration_quality'),
    ('events'             , 'is_cross_talk'                  ),
    ('events'             , 'is_low_flow_dribble'            , 'is_low_flow_dribble'),
    ('events'             , 'is_pressure_restoration_phantom', 'is_pressure_restoration_phantom'),
    ('events'             , 'leak_test_id'                   ),
    ('events'             , 'matched_fixture_type'           , 'matched_fixture_type'),
    ('events'             , 'matched_via'                    ),
    ('events'             , 'offset_signature_json'          ),
    ('events'             , 'onset_signature_json'           ),
    ('events'             , 'pressure_signature_json'        , 'pressure_signature_json'),
    ('events'             , 'pump_off_fall_psi_s'            ),
    ('events'             , 'signature_source'               , 'signature_source'),
    ('events'             , 'steady_flow_lpm'                ),
    ('events'             , 'steady_flow_top_lpm'            ),
    ('events'             , 'true_avg_flow_lpm'              , 'true_avg_flow_lpm'),
    ('events'             , 'user_classified'                , 'user_classified'),
    ('events'             , 'user_ignored'                   , 'user_ignored'),
    ('events'             , 'volume_litres_effective'        , 'volume_litres_effective'),
    ('events'             , 'volume_litres_original'         , 'volume_litres_original'),
    ('events'             , 'volume_recomputed_at'           , 'volume_recomputed_at'),
    ('events'             , 'volume_recorder_litres'         ),
    ('events'             , 'waveform_overlap_score'         , 'waveform_overlap_score'),
    ('fixture_clusters'   , 'suggestion_source'              , 'suggestion_source'),
    ('fixtures'           , 'cluster_backfill_needed'        , 'cluster_backfill_needed'),
    ('home_profile'       , 'auto_split_enabled'             ),
    ('home_profile'       , 'epa_flush_cap_enabled'          ),
    ('home_profile'       , 'fixture_presence'               ),
    ('home_profile'       , 'has_water_softener'             ),
    ('home_profile'       , 'hide_cross_talk_events'         ),
    ('home_profile'       , 'pump_alert_armed_at'            ),
    ('home_profile'       , 'pump_detect_period_s'           ),
    ('home_profile'       , 'pump_mode_ack'                  ),
    ('home_profile'       , 'pump_mode_detected'             ),
    ('home_profile'       , 'pump_mode_detected_at'          ),
    ('home_profile'       , 'pump_profile'                   ),
    ('home_profile'       , 'rise_corr_backfill_done'        ),
    ('home_profile'       , 'softener_circuit'               ),
    ('home_profile'       , 'softener_clock_utc_offset_min'  ),
    ('home_profile'       , 'softener_regen_start'           ),
    ('home_profile'       , 'supply_type_set_at'             ),
    ('leak_test_history'  , 'closed_psi'                     ),
    ('leak_test_history'  , 'draw_verdict'                   ),
    ('leak_test_history'  , 'est_leak_ml_min'                ),
    ('leak_test_history'  , 'monitor_minutes'                ),
    ('leak_test_history'  , 'other_circuit_cycles'           ),
    ('leak_test_history'  , 'other_circuit_period_s'         ),
    ('leak_test_history'  , 'post_restore_volume_l'          ),
    ('leak_test_history'  , 'pump_verdict'                   ),
    ('leak_test_history'  , 'settle_loss_psi'                ),
    ('leak_test_history'  , 'threshold_psi'                  ),
    ('leak_test_history'  , 'user_dismissed'                 ),
    ('pump_regime_nightly', 'min_psi'                        ),
    ('sensitivity_config' , 'anomaly_response'               ),
    ('sensitivity_config' , 'baseline_anomaly_n'             ),
    ('sensitivity_config' , 'compliance_ml_psi'              ),
    ('sensitivity_config' , 'low_pressure_alert_psi'         ),
    ('sensitivity_config' , 'pump_low_pressure_alert_psi'    ),
    ('sensitivity_config' , 'pump_mode'                      ),
    ('sensitivity_config' , 'recorder_reconcile_auto'        ),
)


# Kept as named functions rather than folded into _REQUIRED_COLUMNS: the
# first two are also called from the fresh-DB and baseline branches below,
# and the third is asserted by name in tests/test_softener_config.py.
def _missing_degraded_columns(conn: sqlite3.Connection) -> set[str]:
    return {
        col for col in _DEGRADED_EVENT_COLUMNS
        if not _has_column(conn, "events", col)
    }

def _missing_dev24_columns(conn: sqlite3.Connection) -> set[str]:
    """Return the 20260542 columns that are absent (home_profile + events).

    Spans TWO tables — without the events check a DB missing only
    ``events.cycle_group_id`` would pass and the rollup would fail at runtime.
    """
    missing: set[str] = set()
    for col in ("has_water_softener", "softener_regen_start", "softener_circuit"):
        if not _has_column(conn, "home_profile", col):
            missing.add(f"home_profile.{col}")
    if not _has_column(conn, "events", "cycle_group_id"):
        missing.add("events.cycle_group_id")
    return missing

def _missing_baseline_columns(conn: sqlite3.Connection) -> set[str]:
    """Return the set of required baseline columns absent from the events table."""
    return {
        col for col in _BASELINE_EVENT_COLUMNS
        if not _has_column(conn, "events", col)
    }


def _missing_required_columns(conn: sqlite3.Connection) -> set[str]:
    """Every _REQUIRED_COLUMNS entry the database does not have."""
    return {
        (row[2] if len(row) > 2 else f"{row[0]}.{row[1]}")
        for row in _REQUIRED_COLUMNS
        if not _has_column(conn, row[0], row[1])
    }

# Columns added by the 20260527 valve-type migration. Verified the same way
# as the degraded-supply columns — catches a DB whose _schema_version was
# stamped without the migration body running.
_VALVE_TYPE_COLUMNS: frozenset = frozenset({"valve_type"})


# Columns added by the 20260528 orphan-repair migration. Same verification
# pattern as above — catches a DB whose _schema_version was stamped without
# the migration body running.
_ORPHAN_REPAIR_COLUMNS: frozenset = frozenset({"cluster_backfill_needed"})


# Columns added by the 20260529 suggestion-source migration (Sprint B).
_SUGGESTION_SOURCE_COLUMNS: frozenset = frozenset({"suggestion_source"})


# Columns added by the 20260530 signature-matcher migration (Sprint C).
_SIGNATURE_MATCHER_COLUMNS: frozenset = frozenset({"matched_fixture_type"})


# Column added by the 20260532 phantom-guard migration (Sprint E) on events.
_PHANTOM_COLUMNS: frozenset = frozenset({"is_pressure_restoration_phantom"})


# Table added by the 20260533 category-publish migration (Sprint F).
# A "missing column" here is actually a missing TABLE check — the verifier
# treats the table's absence as a single missing-column-equivalent entry.
# Columns added by the 20260534 manual-classification migration (Sprint H).
_MANUAL_CLASSIFICATION_COLUMNS: frozenset = frozenset({"user_ignored", "user_classified"})


# Column added by the 20260535 low-flow-dribble migration on events.
_LOW_FLOW_DRIBBLE_COLUMNS: frozenset = frozenset({"is_low_flow_dribble"})


# Columns added by the 20260536 active-flow migration on events.
_ACTIVE_FLOW_COLUMNS: frozenset = frozenset(c for c, _ in _ACTIVE_FLOW_NEW_COLUMNS)


# Columns added by the 20260537 cycle-pulse migration on events.
_CYCLE_PULSE_COLUMNS: frozenset = frozenset(c for c, _ in _CYCLE_PULSE_NEW_COLUMNS)


# Columns added by the 20260538 label-provenance migration on events.
_LABEL_SOURCE_COLUMNS: frozenset = frozenset(c for c, _ in _LABEL_SOURCE_NEW_COLUMNS)


def _missing_training_capture_table(conn: sqlite3.Connection) -> set[str]:
    """Return any of the 20260539 training-capture tables that are absent."""
    needed = {"training_capture", "training_capture_candidates"}
    present = {
        r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name IN ('training_capture','training_capture_candidates')"
        ).fetchall()
    }
    return needed - present


def _missing_rbac_tables(conn: sqlite3.Connection) -> set[str]:
    """Return any of the 20260547 RBAC tables that are absent."""
    needed = {"operator_users", "admin_ids_cache", "seen_users"}
    present = {
        r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name IN ('operator_users','admin_ids_cache','seen_users')"
        ).fetchall()
    }
    return needed - present


def _missing_cross_talk_audit_table(conn: sqlite3.Connection) -> set[str]:
    """Return the 20260550 cross_talk_audit table if absent."""
    present = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='cross_talk_audit'"
    ).fetchone()
    return set() if present else {"cross_talk_audit"}


# 20260558 — pump-aware detection Phase 1 columns.
_PUMP_MODE_HOME_COLUMNS: tuple = (
    ("pump_mode_detected",    "INTEGER NOT NULL DEFAULT 0"),
    ("pump_mode_detected_at", "TEXT"),
    ("pump_detect_period_s",  "REAL"),
    ("pump_mode_ack",         "TEXT"),
    ("pump_profile",          "TEXT"),
    ("supply_type_set_at",    "TEXT"),
    ("pump_alert_armed_at",   "TEXT"),
)
_PUMP_MODE_SENS_COLUMNS: tuple = (
    ("pump_mode",              "TEXT NOT NULL DEFAULT 'auto'"),
    ("low_pressure_alert_psi", "REAL NOT NULL DEFAULT 25.0"),
)


# 20260559 — Phase 5b cross-circuit leak-test verdict columns.
_LEAK_TEST_PUMP_COLUMNS: tuple = (
    ("other_circuit_cycles",   "INTEGER"),
    ("other_circuit_period_s", "REAL"),
    ("pump_verdict",           "TEXT"),
)


# 20260563 — leak test measures the right interval, and reports a rate.
# baseline_psi was read BEFORE the valve closed, so every stored row carried
# the close transient plus the whole settle-phase loss (measured: a row read
# 1.0 PSI where the monitored decay was 0.28, another 21.5 where it was ~3).
# Firmware 3.13.2 publishes the values the test actually judged against; these
# columns store them, plus the derived leak rate and the demand verdict.
_LEAK_TEST_MEASUREMENT_COLUMNS: tuple = (
    ("closed_psi",            "REAL"),     # pressure the instant the valve sealed
    ("settle_loss_psi",       "REAL"),     # closed_psi - baseline_psi
    ("monitor_minutes",       "REAL"),     # monitored window only
    ("threshold_psi",         "REAL"),     # leak_pressure_threshold at test time
    ("est_leak_ml_min",       "REAL"),     # decay rate x per-circuit compliance
    ("post_restore_volume_l", "REAL"),     # reopen slug
    ("draw_verdict",          "TEXT"),     # demand | held_then_drop | clean | unavailable
)


def _missing_overlap_audit_table(conn: sqlite3.Connection) -> set[str]:
    if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND "
            "name='overlap_audit'").fetchone():
        return {"overlap_audit (table)"}
    return set()


def _missing_supply_regime_tables(conn: sqlite3.Connection) -> set[str]:
    missing: set[str] = set()
    for tbl in ("supply_pressure_daily", "supply_regime"):
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                            "AND name=?", (tbl,)).fetchone():
            missing.add(tbl)
    return missing


def _missing_pump_era_columns(conn: sqlite3.Connection) -> set[str]:
    """Verifier for the 20260566 shape. Table-guarded like its migration."""
    if (_has_table(conn, "home_profile")
            and not _has_column(conn, "home_profile", "pump_era_start")):
        return {"home_profile.pump_era_start"}
    return set()


def _missing_leak_watch_columns(conn: sqlite3.Connection) -> set[str]:
    """Verifier for the 20260567 shape. Table-guarded like its migration."""
    if (_has_table(conn, "home_profile")
            and not _has_column(conn, "home_profile", "leak_watch_ack")):
        return {"home_profile.leak_watch_ack"}
    return set()


def _missing_cluster_mode_columns(conn: sqlite3.Connection) -> set[str]:
    """Verifier for the 20260568 shape. Table-guarded like its migration."""
    if (_has_table(conn, "training_state")
            and not _has_column(conn, "training_state",
                                "cluster_features_mode")):
        return {"training_state.cluster_features_mode"}
    return set()


def _missing_local_day_columns(conn: sqlite3.Connection) -> set[str]:
    missing = set()
    if (_has_table(conn, "volume_snapshots")
            and not _has_column(conn, "volume_snapshots", "last_reading")):
        missing.add("volume_snapshots.last_reading")
    if (_has_table(conn, "home_profile")
            and not _has_column(conn, "home_profile", "daily_summary_tz")):
        missing.add("home_profile.daily_summary_tz")
    return missing


# 20260801 — audit-fix columns (all DDL for the release in one step).
_202608_EVENT_COLUMNS = (
    ("time_features_tz", "TEXT"),
    ("registration_est_litres", "REAL"),
)
_202608_WAVEFORM_COLUMNS = (
    ("flow_src_n", "INTEGER"),
    ("press_src_n", "INTEGER"),
    ("flow_src_hz", "REAL"),
    ("press_src_hz", "REAL"),
)
_202608_LEAK_TEST_COLUMNS = (
    ("baseline_read_ts", "TEXT"),
    ("final_read_ts", "TEXT"),
    ("final_window_s", "REAL"),
    ("sustained_drop_psi", "REAL"),
    ("monitor_started_at", "TEXT"),
)


# 20260802 — true_avg > peak consistency backfill.
def _apply_peak_consistency_backfill(conn: sqlite3.Connection) -> None:
    """Forward migration to version 20260802 — raise ``peak_flow_lpm`` to
    ``ceil(true_avg*1000)/1000`` wherever ``true_avg_flow_lpm`` exceeds it
    (physically impossible; 825 audited rows, all software-sourced — avg/peak
    come from ``flow_readings`` while true_avg comes from the timestamped
    ``flow_samples``). Repair convention: ceil, never round down; never lower
    true_avg. Data-only, idempotent, best-effort — a failure must never block
    boot (the live write path clamps at extract time, so the population cannot
    regrow)."""
    try:
        rows = conn.execute(
            "SELECT id, true_avg_flow_lpm FROM events "
            "WHERE true_avg_flow_lpm IS NOT NULL AND peak_flow_lpm IS NOT NULL "
            "AND true_avg_flow_lpm > peak_flow_lpm").fetchall()
        for r in rows:
            # Index access — the migration conn's row factory is not guaranteed.
            new_peak = math.ceil(float(r[1]) * 1000.0) / 1000.0
            conn.execute("UPDATE events SET peak_flow_lpm = ? WHERE id = ?",
                         (new_peak, r[0]))
        conn.commit()
        log.info("Migration 20260802: peak-consistency backfill raised "
                 "%d row(s)", len(rows))
    except Exception as e:
        # NOTE: nothing re-runs this one. The live write path stops the
        # population regrowing, but rows already carrying true_avg > peak stay
        # impossible until someone acts on this record.
        _record_migration_failure(
            conn, 20260802, "peak-consistency (true_avg > peak) backfill", e)


# 20260803 — stale hydraulic_resistance backfill.
def _apply_resistance_backfill(conn: sqlite3.Connection) -> None:
    """Forward migration to version 20260803 — recompute the stored
    ``hydraulic_resistance`` on ESP-enriched rows from the CURRENT ΔP, using
    the definition ``extract_features`` and ``_finalize_derived_verdicts`` pin
    (ΔP / avg_flow_lpm, gated on avg >= 0.15 AND has_pressure_transient AND
    ΔP > 0). 1,324 audited rows carried a ratio computed before the ESP
    metadata overwrote pressure_delta_psi.

    Ordering vs the +240 s shared-capture sweep is safe by construction: rows
    the sweep has not yet de-enriched still carry the ESP ΔP, so ΔP/avg is
    CONSISTENT for them, and the sweep then NULLs both ΔP and resistance on
    its losers. Data-only, idempotent, best-effort."""
    try:
        cur = conn.execute(
            "UPDATE events SET hydraulic_resistance = "
            "ROUND(pressure_delta_psi / avg_flow_lpm, 3) "
            "WHERE esp_waveform_used = 1 AND avg_flow_lpm >= 0.15 "
            "AND COALESCE(has_pressure_transient, 0) != 0 "
            "AND pressure_delta_psi > 0")
        conn.commit()
        log.info("Migration 20260803: resistance backfill updated %d row(s)",
                 cur.rowcount)
    except Exception as e:
        # Nothing re-runs this one either: the stale ΔP-derived resistance
        # stays on those rows and keeps feeding the classifier.
        _record_migration_failure(
            conn, 20260803, "hydraulic-resistance recompute backfill", e)


# 20260804 — retro-fix the repair sweep's contaminated signatures.
def _apply_misattached_signature_null(conn: sqlite3.Connection) -> None:
    """Forward migration to version 20260804 — NULL the signatures of rows the
    repair sweep marked ``misattached`` but left carrying esp-labelled
    signature bytes (31 audited rows).

    When an ESP capture is claimed the flow/pressure/edge signatures are
    regenerated FROM the capture arrays (feature_extractor
    ``_enrich_from_waveform``), so a mis-attached row's signature is a FOREIGN
    draw's shape; no HA-derived signature was ever persisted for these rows,
    and the sweep already deleted their envelopes. ``signature_source`` is set
    NULL — NOT 'software', which would launder contaminated shape data under a
    trusted label. Data-only, idempotent."""
    try:
        cur = conn.execute(
            "UPDATE events SET flow_signature_json = NULL, "
            "pressure_signature_json = NULL, onset_signature_json = NULL, "
            "offset_signature_json = NULL, signature_source = NULL "
            "WHERE wf_repair_verdict = 'misattached' "
            "AND signature_source LIKE 'esp%'")
        conn.commit()
        log.info("Migration 20260804: nulled contaminated signatures on "
                 "%d misattached row(s)", cur.rowcount)
    except Exception as e:
        # Nothing re-runs this one: on failure, mis-attached rows keep a
        # FOREIGN draw's signature bytes under an 'esp' provenance label.
        _record_migration_failure(
            conn, 20260804, "mis-attached signature retro-fix", e)


# 20260805 — training quarantine for the over-firing dishwasher-cycle tier.
def _apply_training_quarantine(conn: sqlite3.Connection) -> None:
    """Forward migration to version 20260805 — annotate-don't-modify quarantine
    of machine dishwasher-cycle labels from every training/exemplar pool.

    The dishwasher_cycle tier measured 9/19 precision on pre-outage user reviews
    and 1/10 post-reseed (faucet bursts chained into fake fill sequences), and
    the contaminated labels had widened the fitted DW band 3.75 → 8.32 LPM
    across three calibration fits — a self-reinforcing loop. Unreviewed events
    carrying a machine dishwasher label (matched_via='dishwasher_cycle', or a
    cycle-stamped user_fixture_type) are excluded from training pools via
    ``training_quarantine_reason``; labels, verdicts and volumes are untouched,
    so History and review/relabel are unchanged, and a later review lifts the
    quarantine by supplying real ground truth.

    The start_ts bounds are the UTC edges of Denver-local windows: pre-outage
    [07-01, 07-22) and post-reseed [08-13, open). The 07-22..08-13 outage
    window is deliberately left to 20260806. Idempotent (only NULL-reason rows
    are stamped)."""
    _add_columns(conn, "events", (("training_quarantine_reason", "TEXT"),
                                  ("training_quarantined_at",  "TEXT")))
    # The backfill reads columns older migrations add (a DB walking forward
    # from a mid-ladder version gains them earlier in the same run, but a
    # test-stripped schema may lack them) — without any of them no row can
    # carry a machine dishwasher-cycle label, so there is nothing to flag.
    if all(_has_column(conn, "events", c) for c in
           ("matched_via", "fixture_label_source", "user_reviewed",
            "user_fixture_type")):
        now = datetime.now(timezone.utc).isoformat()
        cur = conn.execute(
            "UPDATE events SET training_quarantine_reason = 'dev40_precision_quarantine', "
            "       training_quarantined_at = ? "
            "WHERE training_quarantine_reason IS NULL "
            "  AND COALESCE(user_reviewed, 0) = 0 "
            "  AND (matched_via = 'dishwasher_cycle' "
            "       OR (fixture_label_source = 'cycle' "
            "           AND user_fixture_type = 'dishwasher')) "
            "  AND ((start_ts >= '2026-07-01T06:00' AND start_ts < '2026-07-22T06:00') "
            "       OR start_ts >= '2026-08-13T06:00')",
            (now,))
        log.info("Migration 20260805: training-quarantined %d unreviewed "
                 "dishwasher-cycle row(s)", cur.rowcount)
    else:
        log.info("Migration 20260805: label/provenance columns absent — "
                 "quarantine backfill skipped (nothing to flag)")
    conn.commit()


# 20260806 — quarantine sweep: ALL remaining unreviewed machine dishwasher
# labels, no time bounds.
def _apply_training_quarantine_sweep(conn: sqlite3.Connection) -> None:
    """Forward migration to version 20260806 — sweep the remaining unreviewed
    machine dishwasher-cycle labels into the training quarantine, with NO
    start_ts bounds.

    20260805's exemption of the 07-22..08-13 mid-window protected nothing:
    re-attribution touches cluster ids, never labels, so those rows kept
    feeding every training pool (the post-quarantine refit still fit DW_MAX_PK
    ≈ 8.59 from them), and ~48 more unreviewed machine-DW rows predate 07-01.
    So no window arithmetic: every unreviewed machine dishwasher label still
    unflagged is quarantined.

    The distinct reason string ('dev40_precision_quarantine_sweep') is
    per-migration provenance only: readers test IS NULL, and the relabel lift
    (``database.patch_event``) clears the column unconditionally, so flagged
    rows lift identically regardless of reason. Idempotent (only NULL-reason
    rows are stamped); labels, verdicts and volumes untouched."""
    _add_columns(conn, "events", (("training_quarantine_reason", "TEXT"),
                                  ("training_quarantined_at",  "TEXT")))
    if all(_has_column(conn, "events", c) for c in
           ("matched_via", "fixture_label_source", "user_reviewed",
            "user_fixture_type")):
        now = datetime.now(timezone.utc).isoformat()
        cur = conn.execute(
            "UPDATE events SET "
            "       training_quarantine_reason = 'dev40_precision_quarantine_sweep', "
            "       training_quarantined_at = ? "
            "WHERE training_quarantine_reason IS NULL "
            "  AND COALESCE(user_reviewed, 0) = 0 "
            "  AND (matched_via = 'dishwasher_cycle' "
            "       OR (fixture_label_source = 'cycle' "
            "           AND user_fixture_type = 'dishwasher'))",
            (now,))
        log.info("Migration 20260806: swept %d remaining unreviewed "
                 "dishwasher-cycle row(s) into the training quarantine",
                 cur.rowcount)
    else:
        log.info("Migration 20260806: label/provenance columns absent — "
                 "quarantine sweep skipped (nothing to flag)")
    conn.commit()


# 20260807 — conformance-review DDL (all in one step).
_DEV41_EVENT_COLUMNS = (
    ("other_valve_open_set_at", "TEXT"),
    ("other_valve_open_source", "TEXT"),
    ("registration_curve_version", "INTEGER"),
)
_DEV41_LEAK_TEST_COLUMNS = (
    ("sustainedness_psi", "REAL"),
    ("head_window_s", "REAL"),
    ("monitor_sample_count", "INTEGER"),
    ("sighting_latency_s", "REAL"),
    ("addon_measure_status", "TEXT"),
    ("addon_measure_reason", "TEXT"),
    ("other_valve_state", "TEXT"),
    ("measured_noise_psi", "REAL"),
    ("monitor_samples_json", "TEXT"),
)
# v1 registration curve — seeded from the audit's pressure-witness inversion
# (the same ratios flow_integral carries as the _REGISTRATION_RATIO constants,
# now data with provenance). Relative to the meter's own >=8 L/min band;
# 'unvalidated' until a low-flow anchor lands.
_DEV41_CURVE_V1 = (
    (8.0, None, 0.999),
    (4.0, 8.0, 0.941),
    (2.5, 4.0, 0.904),
    (1.5, 2.5, 0.732),
    (1.0, 1.5, 0.59),
)


def _apply_dev41_conformance_ddl(conn: sqlite3.Connection) -> None:
    """Forward migration to version 20260807 — conformance-review DDL.

    ``events.other_valve_open_set_at/_source`` (tri-state provenance),
    ``events.registration_curve_version`` (estimate provenance), the
    ``leak_test_history`` addon-side measurement-quality columns
    (sustainedness, sample counts, sighting latency, indeterminate
    status+reason, noise floor, raw samples), ``overlap_audit.stale_at``, and
    three tables: ``utility_register_readings`` (manual register pairs),
    ``meter_anchor_points`` (bucket/timed-fill anchors) and
    ``registration_curve`` (versioned correction curve, v1 seeded
    'unvalidated' from the audit inversion). Additive, idempotent,
    tables-absent-safe."""
    _add_columns(conn, "events", _DEV41_EVENT_COLUMNS, if_table_exists=True)
    _add_columns(conn, "leak_test_history", _DEV41_LEAK_TEST_COLUMNS,
                 if_table_exists=True)
    _add_columns(conn, "overlap_audit", (("stale_at", "TEXT"),),
                 if_table_exists=True)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS utility_register_readings ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "reading_value REAL NOT NULL, reading_ts TEXT NOT NULL, "
        "meter_serial TEXT, source TEXT, entered_by TEXT, notes TEXT, "
        "created_at TEXT)")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS meter_anchor_points ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, circuit TEXT, "
        "flow_rate_lpm REAL, measured_volume_l REAL, "
        "reference_volume_l REAL, test_date TEXT, method TEXT, notes TEXT, "
        "created_at TEXT)")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS registration_curve ("
        "curve_version INTEGER NOT NULL, band_lo_lpm REAL NOT NULL, "
        "band_hi_lpm REAL, ratio REAL NOT NULL, status TEXT NOT NULL, "
        "source TEXT, created_at TEXT, "
        "PRIMARY KEY (curve_version, band_lo_lpm))")
    # Seed curve v1 (idempotent via the PK).
    now = datetime.now(timezone.utc).isoformat()
    for lo, hi, ratio in _DEV41_CURVE_V1:
        conn.execute(
            "INSERT OR IGNORE INTO registration_curve "
            "(curve_version, band_lo_lpm, band_hi_lpm, ratio, status, "
            " source, created_at) VALUES (1, ?, ?, ?, 'unvalidated', "
            " 'audit_2026-08_pressure_witness_inversion', ?)",
            (lo, hi, ratio, now))
    conn.commit()
    log.info("Migration 20260807: dev41 conformance-review DDL ready")


# 20260808 — reseed completion marker.
def _apply_reseed_marker_column(conn: sqlite3.Connection) -> None:
    """Forward migration to version 20260808 —
    ``training_state.reseed_in_progress``: ISO timestamp stamped when a
    cluster re-seed clears assignments, cleared only on success. A crash
    mid-replay leaves it set (a reseed crash once stranded a part-cleared
    model with no persistent trace); boot and the post-rebuild health pass
    warn loudly until a rerun succeeds. Additive, idempotent."""
    _add_columns(conn, "training_state", (("reseed_in_progress", "TEXT"),),
                 if_table_exists=True)
    conn.commit()
    log.info("Migration 20260808: reseed-in-progress marker column ready")


# 20260809 — training-exclusion flag, per-channel signature spans, and the
# winterized-circuit flag.
def _apply_dev46_columns(conn: sqlite3.Connection) -> None:
    """Forward migration to version 20260809 — three additive flags.

    ``events.training_excluded_by_user`` — "keep my label, but don't train on
    this event" (four confirmed cases where a user label is TRUE while the
    features describe a composite draw; the only alternative was to lie about
    the label). Deliberately DISTINCT from training_quarantine_reason and NOT
    lifted by review — review is what SETS it.

    ``events.flow_sig_span_s`` / ``pressure_sig_span_s`` — the real captured
    span of each signature channel, for an honest per-channel time axis in the
    event modal. Forward-only: legacy rows stay NULL and keep the proportional
    overlay, because their spans are unknowable.

    ``circuit_profile.winterized`` — the circuit is deliberately drained, so
    ~0 psi is EXPECTED rather than a catastrophic pressure event; consumers
    pause detection, regime sampling, baselines and leak-test scheduling for
    the circuit while set. All additive and idempotent."""
    _add_columns(conn, "events",
                 (("training_excluded_by_user", "INTEGER DEFAULT 0"),
                  ("flow_sig_span_s",           "REAL"),
                  ("pressure_sig_span_s",       "REAL")),
                 if_table_exists=True)
    _add_columns(conn, "circuit_profile",
                 (("winterized", "INTEGER DEFAULT 0"),), if_table_exists=True)
    conn.commit()
    log.info("Migration 20260809: training-exclusion flag, signature spans "
             "and winterized flag ready")


# 20260810 — per-event verdict validity stamp.
# Must match the trigger's UPDATE OF list below — the guard checks these exist
# before creating it, and a mismatch would create a trigger that never fires.
_VERDICT_STAMP_WATCHED = (
    "cycle_pulse_count", "excluded_from_training", "volume_litres",
    "volume_litres_effective", "duration_seconds", "peak_flow_lpm",
    "active_flow_segment_count", "has_pressure_transient",
    "flow_signature_json", "pressure_signature_json",
    "is_pressure_restoration_phantom", "is_cross_talk",
    "is_low_flow_dribble", "user_ignored", "training_excluded_by_user",
)


def _apply_verdict_stamp(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260810 — make the boot reclassify skippable.

    ``events.verdict_stamp`` records WHICH inputs produced the row's stored
    verdict, so the boot pass scans only events whose stamp differs from the
    current one. Without it the pass recomputed ~5,400 verdicts per boot to
    find ~5,400 unchanged — measured 151.7 s, growing 45-60 events/day with the
    unlabelled backlog and no ceiling. NULL means "never stamped" and is always
    a candidate, so no backfill: the first pass after upgrade stamps every row.

    ``training_state.last_full_reclassify_at`` is the max-age backstop: if an
    input is ever left out of the stamp, staleness would be invisible; forcing
    a full pass when the last one is old bounds that to days rather than
    forever. Both additive and idempotent."""
    _add_columns(conn, "events", (("verdict_stamp", "TEXT"),),
                 if_table_exists=True)
    _add_columns(conn, "training_state",
                 (("last_full_reclassify_at", "TIMESTAMP"),),
                 if_table_exists=True)
    # The pass's candidate query filters circuit + user_fixture_type +
    # verdict_stamp; without this it degrades to a full scan of every event
    # on every boot, which is the cost this migration exists to remove.
    if (_has_table(conn, "events")
            and all(_has_column(conn, "events", c) for c in
                    ("circuit", "user_fixture_type", "verdict_stamp"))):
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_events_verdict_stamp "
            "ON events (circuit, user_fixture_type, verdict_stamp)")
    conn.commit()
    # Recreated (not IF NOT EXISTS alone) so that changing the watched-column
    # list in a later release replaces the old trigger instead of silently
    # keeping a stale one.
    # Every watched column must exist or the CREATE fails. A partial schema
    # (only synthetic test DBs in practice) simply gets no trigger — and the
    # runtime refuses to skip when the trigger is absent, so the optimisation
    # cannot engage without the mechanism that keeps it honest.
    if _has_table(conn, "events") and all(
            _has_column(conn, "events", c) for c in _VERDICT_STAMP_WATCHED):
        conn.execute("DROP TRIGGER IF EXISTS trg_events_verdict_stamp_invalidate")
        conn.executescript("""
-- dev46 (46k) — verdict-stamp invalidation, enforced at the TABLE.
--
-- The stamp says "this row's stored verdict was derived from these inputs".
-- A global stamp cannot see a per-row edit, so any write that changes an
-- input the classifier reads must release that row. Doing it here rather
-- than at each call site is deliberate: those writes live in at least nine
-- places across feature_extractor and database, and a missed one produces a
-- SILENTLY stale verdict — the exact failure this stamp exists to prevent.
-- A trigger cannot be forgotten by a future writer.
--
-- Watched columns are classifier INPUTS only. matched_fixture_type,
-- matched_via, cycle_group_id, match_rejection_reason and verdict_stamp are
-- deliberately absent: they are the pass's OUTPUTS, and watching them would
-- have the pass erase the stamp it had just written.
CREATE TRIGGER IF NOT EXISTS trg_events_verdict_stamp_invalidate
AFTER UPDATE OF
    cycle_pulse_count, excluded_from_training, volume_litres,
    volume_litres_effective, duration_seconds, peak_flow_lpm,
    active_flow_segment_count, has_pressure_transient,
    flow_signature_json, pressure_signature_json,
    is_pressure_restoration_phantom, is_cross_talk, is_low_flow_dribble,
    user_ignored, training_excluded_by_user
ON events
FOR EACH ROW WHEN NEW.verdict_stamp IS NOT NULL
BEGIN
    UPDATE events SET verdict_stamp = NULL WHERE id = NEW.id;
END;
""")
    conn.commit()
    log.info("Migration 20260810: per-event verdict stamp ready")


def _missing_202608_columns(conn: sqlite3.Connection) -> set[str]:
    """Verifier for the 20260801 DDL (current-version guard set)."""
    missing = set()
    if _has_table(conn, "events"):
        for col, _ in _202608_EVENT_COLUMNS:
            if not _has_column(conn, "events", col):
                missing.add(f"events.{col}")
    if _has_table(conn, "event_waveforms"):
        for col, _ in _202608_WAVEFORM_COLUMNS:
            if not _has_column(conn, "event_waveforms", col):
                missing.add(f"event_waveforms.{col}")
    if _has_table(conn, "leak_test_history"):
        for col, _ in _202608_LEAK_TEST_COLUMNS:
            if not _has_column(conn, "leak_test_history", col):
                missing.add(f"leak_test_history.{col}")
    if (_has_table(conn, "overlap_audit")
            and not _has_column(conn, "overlap_audit", "stale_reason")):
        missing.add("overlap_audit.stale_reason")
    if not _has_table(conn, "daily_summary_dirty"):
        missing.add("daily_summary_dirty")
    return missing


def _missing_regime_calibration_columns(conn: sqlite3.Connection) -> set[str]:
    """Verifier for the 20260565 shape (current-version guard set).

    Table-guarded because the migration is: _apply_regime_calibration returns
    early when rule_calibration is absent, so demanding the column on a DB that
    has no such table would fail a boot the migration itself was happy with.
    """
    if (_has_table(conn, "rule_calibration")
            and not _has_column(conn, "rule_calibration", "regime_id")):
        return {"rule_calibration.regime_id"}
    return set()


# 20260573 — waveform claim ledger + mis-attachment repair audit.
_WF_CLAIM_COLUMNS: tuple = (
    # Completes the firmware-capture identity. The ESP event counter restarts
    # at every reboot, so event_id alone cannot identify a capture; boot_id is
    # a per-boot random_uint32() from the firmware. Together they are the claim
    # key enforcing one-capture-one-event (see _wf_already_claimed).
    ("waveform_boot_id", "INTEGER"),
    # Audit trail for the one-shot repair sweep (wf_repair_backfill), following
    # the volume_litres_original / volume_recomputed_at precedent: the corrupted
    # values are preserved, never silently overwritten.
    ("peak_flow_lpm_pre_repair", "REAL"),
    ("pressure_delta_psi_pre_repair", "REAL"),
    ("propagation_delay_ms_pre_repair", "REAL"),
    ("wf_repair_at", "TEXT"),
    # 'misattached' (capture provably belonged to another draw) or 'floor_only'
    # (cross-sensor disagreement; peak floored, provenance kept). The verdict
    # distribution is the empirical check on the mis-attachment diagnosis.
    ("wf_repair_verdict", "TEXT"),
)


def _missing_wf_claim_columns(conn: sqlite3.Connection) -> set[str]:
    if not _has_table(conn, "events"):
        return set()
    return {
        f"events.{col}" for col, _ddl in _WF_CLAIM_COLUMNS
        if not _has_column(conn, "events", col)
    }


def _log_schema_state(conn: sqlite3.Connection) -> None:
    """Emit a single INFO line summarising the current schema.

    Walks `sqlite_master` for user tables and reports each table's column count
    alongside the stamped schema version, so a divergent DB (a partially
    restored backup, a hand-edited database) is loud in the logs without a
    hard-fail boot abort. Greppable but compact:
        Schema v=20260527  tables: events(56), fixtures(11), ...

    Best-effort: any SQL error is swallowed so a deeply broken DB can still
    start into the diagnose-and-restore path. The verification in
    ``_run_migrations_impl`` is the real guard.
    """
    try:
        version = _get_version(conn)
        rows = conn.execute(
            "SELECT name FROM sqlite_master "
            "WHERE type = 'table' "
            "  AND name NOT LIKE 'sqlite_%' "
            "  AND name NOT LIKE '_schema_version' "
            "ORDER BY name"
        ).fetchall()
        parts = []
        for r in rows:
            tbl = r[0]
            try:
                cols = conn.execute(
                    f"PRAGMA table_info({tbl})"
                ).fetchall()
                parts.append(f"{tbl}({len(cols)})")
            except sqlite3.OperationalError:
                # Table dropped between SELECT and PRAGMA — rare.
                parts.append(f"{tbl}(?)")
        log.info(
            "Schema v=%d  tables: %s",
            version, ", ".join(parts) or "(none)",
        )
    except Exception as exc:
        # Schema diagnostic must never fail the boot. Log the error
        # itself at INFO so a developer running locally can spot it.
        log.info("Schema diagnostic failed (non-fatal): %s", exc)


# 20260811 — fixture health baselines, stats and alerts.
def _apply_fixture_health(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260811 — three tables for fixture health.

    Classification stays adaptive (a leaking toilet is still a toilet, and the
    model may absorb its new shape); health is measured downstream against a
    reference that does NOT adapt. These tables hold that reference and its
    evidence.

    ``fixture_baseline`` — one frozen row per (circuit, fixture_type), pinned
    over an explicit window. ``locked`` defaults to 1 and only an explicit
    unlock with a reason code clears it: a baseline that drifted with the data
    would let a degrading flapper redefine normal, the exact failure this
    exists to catch.

    ``fixture_health_stat`` — append-only nightly observations, the evidence a
    health card is built from; rewriting it would make an alarm unexplainable
    afterwards. UNIQUE on (circuit, fixture_type, as_of_day) so a re-run of the
    nightly job updates that day rather than duplicating it.

    ``fixture_health_alert`` — open/resolved alerts. The retrain reads the open
    set for holdout hygiene; it is NOT the detector. All additive, idempotent."""
    conn.execute(
        """CREATE TABLE IF NOT EXISTS fixture_baseline (
               circuit         TEXT NOT NULL,
               fixture_type    TEXT NOT NULL,
               baseline_hash   TEXT,
               pinned_at       TEXT,
               window_start    TEXT,
               window_end      TEXT,
               n_events        INTEGER,
               stats_json      TEXT,
               locked          INTEGER NOT NULL DEFAULT 1,
               unlocked_reason TEXT,
               unlocked_at     TEXT,
               PRIMARY KEY (circuit, fixture_type)
           )""")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS fixture_health_stat (
               id           INTEGER PRIMARY KEY AUTOINCREMENT,
               circuit      TEXT NOT NULL,
               fixture_type TEXT NOT NULL,
               as_of_day    TEXT NOT NULL,
               stats_json   TEXT,
               UNIQUE (circuit, fixture_type, as_of_day)
           )""")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS fixture_health_alert (
               id           INTEGER PRIMARY KEY AUTOINCREMENT,
               circuit      TEXT NOT NULL,
               fixture_type TEXT NOT NULL,
               signal       TEXT NOT NULL,
               opened_at    TEXT NOT NULL,
               resolved_at  TEXT,
               resolution   TEXT,
               detail_json  TEXT
           )""")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_fixture_health_alert_open "
        "ON fixture_health_alert (circuit, fixture_type, resolved_at)")
    # (idx_fixture_health_stat_day was created here; removed with migration
    #  20260902, which also DROPs it — it duplicated the table's own
    #  UNIQUE (circuit, fixture_type, as_of_day) index column for column.
    #  Removing it from database.py alone would have been a silent no-op.)
    conn.commit()
    log.info("Migration 20260811: fixture health baselines ready")


# 20260812 — flow_plateau_lpm, the rate a draw runs at once running.
def _apply_flow_plateau(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260812 — one column, backfilled from waveforms.

    The plateau is the median of the flowing samples: it describes the valve
    and the supply pressure rather than the length of the draw (the average is
    diluted by ramp and off-time, the peak is one sample). Backfilled because
    the model can only learn from it where it exists, and the history is where
    the labels are. Only events with a stored waveform get a value; the rest
    stay NULL, which the model reads as missing rather than zero. On the
    reference home that is ~60% coverage, and the feature bought +2.3 accuracy
    points (excluding 'other') on exactly that subset.

    Idempotent: the backfill fills only rows still NULL, so a re-run cannot
    overwrite a value the live path has since computed."""
    import json

    from .feature_extractor import flow_plateau_lpm

    _add_columns(conn, "events", (("flow_plateau_lpm", "REAL"),))

    # A database old enough to be migrating from far back may not have reached
    # the waveform table yet — the forward-walk test migrates from every prior
    # version, and joining a table that does not exist there is fatal. Nothing
    # to backfill from is a normal state, not an error: the live path fills the
    # column going forward either way.
    if not _has_table(conn, "event_waveforms"):
        conn.commit()
        log.info("Migration 20260812: flow_plateau_lpm ready (no waveform "
                 "table yet — nothing to backfill)")
        return

    rows = conn.execute(
        "SELECT e.id, w.flow_max_json FROM events e "
        "  JOIN event_waveforms w ON w.event_id = e.id "
        " WHERE e.flow_plateau_lpm IS NULL AND w.flow_max_json IS NOT NULL"
    ).fetchall()
    filled = 0
    for row in rows:
        try:
            series = json.loads(row[1] or "[]")
        except (TypeError, ValueError):
            continue
        plateau = flow_plateau_lpm(series)
        if plateau is None:
            continue
        conn.execute("UPDATE events SET flow_plateau_lpm = ? WHERE id = ?",
                     (plateau, row[0]))
        filled += 1
    conn.commit()
    log.info("Migration 20260812: flow_plateau_lpm ready (%d of %d waveform "
             "row(s) backfilled)", filled, len(rows))

# 20260813 — mark days whose daily_summary drifted from `events`.
def _apply_daily_summary_drift_markers(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260813 — MARK drifted days, recompute nothing.

    ``mark_daily_summary_dirty`` had one caller while ~20 paths route volume
    through ``apply_effective_volume``, so every reprocess, recompute, merge
    and overlap resolution left the cached day behind. The mark now lives in
    that chokepoint, which stops NEW drift; this repairs what was already
    recorded. Measured on the reference home: 17 of 92 days disagreed with
    `events` by more than 0.5 L, 468.5 L in total, worst single day -93.2 L.

    NOT a historical volume recompute (the standing invariant): ``daily_summary``
    is a DERIVED CACHE over the event ledger. This writes nothing but
    ``daily_summary_dirty`` markers; ``drain_daily_summary_dirty`` (no-lookback
    contract) re-derives each day later from events this migration does not
    touch, so no ``volume_litres`` / ``volume_litres_effective`` changes here or
    afterwards. Marking also keeps the migration fast and interruptible: an
    undrained marker is retried on the next pruner pass.

    Idempotent: INSERT OR IGNORE on the (circuit, day) primary key. Days are
    bucketed with ``local_day_of`` so the comparison matches how the summary
    was written; a day since corrected fails the >0.5 L test and is not marked.
    """
    if not (_has_table(conn, "daily_summary")
            and _has_table(conn, "daily_summary_dirty")):
        conn.commit()
        log.info("Migration 20260813: no daily_summary yet — nothing to mark")
        return


    # Bucket events by local day, the same way compute_daily_summary does.
    totals: dict = {}
    for r in conn.execute(
            "SELECT circuit, start_ts, "
            "       COALESCE(volume_litres_effective, volume_litres, 0) AS v "
            "FROM events WHERE start_ts IS NOT NULL"):
        day = local_day_of(r["start_ts"])
        if not day:
            continue
        key = (r["circuit"], day)
        totals[key] = totals.get(key, 0.0) + float(r["v"] or 0.0)

    marked = 0
    drift_litres = 0.0
    for row in conn.execute(
            "SELECT circuit, day, COALESCE(total_volume_litres, 0) AS t "
            "FROM daily_summary").fetchall():
        key = (row["circuit"], row["day"])
        delta = totals.get(key, 0.0) - float(row["t"] or 0.0)
        if abs(delta) > 0.5:
            conn.execute(
                "INSERT OR IGNORE INTO daily_summary_dirty (circuit, day) "
                "VALUES (?, ?)", (row["circuit"], row["day"]))
            marked += 1
            drift_litres += abs(delta)
    conn.commit()
    log.info("Migration 20260813: marked %d drifted day(s) for recompute "
             "(%.1f L total disagreement); the pruner's summary pass drains "
             "them", marked, drift_litres)


# 20260814 — auto-split memo + stale marks for the two audit tables whose
# event_id had no foreign key.
def _apply_auto_split_memo(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260814 — additive, idempotent, no backfill.

    Reprocess is a CONTINUOUS background action (the over-merge job scans the
    whole HA recorder window, not 24 h), which turns two latent problems into
    ongoing ones:

    * ``events.split_evaluated_at`` / ``split_evaluation_outcome`` — the job's
      checked-set lived only in memory, so every restart re-evaluated the whole
      backlog at one HA history fetch per event. NULL means "never evaluated",
      so no backfill, and every existing event is considered exactly once.
    * ``anomaly_shutoff_log`` / ``cross_talk_audit`` ``stale_reason`` +
      ``stale_at`` — both carry an ``event_id`` with no FK and no cleanup, so
      each reprocess left them pointing at a deleted id. Marked, never deleted,
      as ``overlap_audit`` is: these rows are provenance (a shutoff that fired,
      a cross-talk verdict that was applied).
    """
    _add_columns(conn, "events", (("split_evaluated_at",       "TEXT"),
                                  ("split_evaluation_outcome", "TEXT")),
                 if_table_exists=True)
    for tbl in ("anomaly_shutoff_log", "cross_talk_audit"):
        _add_columns(conn, tbl, (("stale_reason", "TEXT"),
                                 ("stale_at",     "TEXT")),
                     if_table_exists=True)
    conn.commit()
    log.info("Migration 20260814: auto-split memo columns + audit stale marks ready")


# 20260815 — the model referee's benchmark + decision ledger.
_REFEREE_TABLES_DDL: tuple = (
    ("referee_benchmark",
     "CREATE TABLE IF NOT EXISTS referee_benchmark ("
     "circuit TEXT NOT NULL, event_id TEXT NOT NULL, "
     "source_hash TEXT NOT NULL, imported_at TEXT NOT NULL, "
     "PRIMARY KEY (circuit, event_id))"),
    ("referee_benchmark_meta",
     "CREATE TABLE IF NOT EXISTS referee_benchmark_meta ("
     "circuit TEXT PRIMARY KEY, source_hash TEXT NOT NULL, "
     "requested_n INTEGER NOT NULL, imported_at TEXT NOT NULL)"),
    ("retrain_ledger",
     "CREATE TABLE IF NOT EXISTS retrain_ledger ("
     "id INTEGER PRIMARY KEY, circuit TEXT NOT NULL, decided_at TEXT NOT NULL, "
     "trigger TEXT NOT NULL, status TEXT NOT NULL, swap INTEGER NOT NULL, "
     "challenger_hash TEXT, champion_hash TEXT, reason TEXT, "
     "benchmark_hash TEXT, benchmark_n INTEGER, detail_json TEXT)"),
)


def _apply_referee_tables(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260815 — three new tables, no backfill, idempotent.

    The referee's primary leg is a pinned frozen benchmark (the secondary is a
    recent labelled holdout); with nothing wiring a benchmark in it rejected
    the identical challenger night after night. The benchmark therefore lives
    IN the database: ``referee_benchmark`` plus one ``referee_benchmark_meta``
    row per circuit holding the import's hash and requested count, imported
    through Dev Tools so the ids never enter the repo. ``retrain_ledger``
    exists because the jobs table prunes at two days, which made "a run of
    rejections" invisible. Empty tables are the correct fresh-install state:
    the benchmark leg abstains, and an abstaining referee keeps the incumbent.
    """
    for _name, ddl in _REFEREE_TABLES_DDL:
        conn.execute(ddl)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_retrain_ledger_circuit_decided "
        "ON retrain_ledger (circuit, decided_at)")
    conn.commit()
    log.info("Migration 20260815: referee benchmark + retrain ledger tables ready")


def _missing_referee_tables(conn: sqlite3.Connection) -> set[str]:
    """Verifier for the 20260815 DDL (current-version guard set)."""
    return {name for name, _ in _REFEREE_TABLES_DDL if not _has_table(conn, name)}


# 20260816 — the add-on pins its own benchmark (provenance + pending slot).
_REFEREE_META_COLUMNS: tuple = (
    ("source", "TEXT NOT NULL DEFAULT 'import'"),
    ("pinned_from_n", "INTEGER"),
    ("repin_dismissed_at", "TEXT"),
    ("repin_dismissed_keys", "TEXT"),
    ("pending_hash", "TEXT"),
    ("pending_pinned_at", "TEXT"),
    ("pending_pinned_from_n", "INTEGER"),
    ("pending_trigger", "TEXT"),
    ("pending_reason", "TEXT"),
)


def _apply_referee_meta_columns(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260816 — additive, idempotent, no backfill.

    The add-on pins its own benchmark and, deliberately, re-pins it:

    * ``referee_benchmark`` gains ``role`` ('active' | 'pending') and its
      primary key becomes (circuit, event_id, role). A re-pin is written as
      pending and only takes over at the next promotion, so the benchmark leg
      is never dark; an event may sit in both sets across a handover. SQLite
      cannot alter a primary key, so this is a table rebuild that copies every
      existing row as 'active'.
    * ``referee_benchmark_meta`` gains provenance (``source``,
      ``pinned_from_n``), the pending slot, and the Water Use prompt's
      dismissal record. Existing import rows read as source='import' with an
      unknown ``pinned_from_n``, so the growth trigger cannot fire for them —
      correct, since nothing knows what label count they were drawn from.
    """
    # a 20260814 DB runs 20260815 first, so the tables exist; be defensive anyway
    for _name, ddl in _REFEREE_TABLES_DDL:
        conn.execute(ddl)
    _add_columns(conn, "referee_benchmark_meta", _REFEREE_META_COLUMNS)
    if not _has_column(conn, "referee_benchmark", "role"):
        conn.execute("BEGIN")
        conn.execute(
            "CREATE TABLE referee_benchmark__dev53 ("
            "circuit TEXT NOT NULL, event_id TEXT NOT NULL, "
            "source_hash TEXT NOT NULL, imported_at TEXT NOT NULL, "
            "role TEXT NOT NULL DEFAULT 'active', "
            "PRIMARY KEY (circuit, event_id, role))")
        conn.execute(
            "INSERT INTO referee_benchmark__dev53 "
            "(circuit, event_id, source_hash, imported_at, role) "
            "SELECT circuit, event_id, source_hash, imported_at, 'active' "
            "FROM referee_benchmark")
        conn.execute("DROP TABLE referee_benchmark")
        conn.execute("ALTER TABLE referee_benchmark__dev53 RENAME TO referee_benchmark")
    conn.commit()
    log.info("Migration 20260816: referee benchmark provenance + pending slot ready")


def _missing_referee_meta_columns(conn: sqlite3.Connection) -> set[str]:
    """Verifier for the 20260816 shape (current-version guard set)."""
    missing: set[str] = set()
    if _has_table(conn, "referee_benchmark_meta"):
        missing |= {f"referee_benchmark_meta.{c}" for c, _ in _REFEREE_META_COLUMNS
                    if not _has_column(conn, "referee_benchmark_meta", c)}
    if _has_table(conn, "referee_benchmark") and not _has_column(
            conn, "referee_benchmark", "role"):
        missing.add("referee_benchmark.role")
    return missing


def _apply_overlap_resweep(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260817 — re-run the same-circuit overlap sweep
    over all history.

    The importer kept writing a long reconstructed parent on top of the live
    children inside it: each child is individually >= 3x shorter than the
    parent, so ``find_overlapping_event``'s "longer wins over short unlabeled
    stub" heal waved every one of them through one at a time. The write guard
    now refuses those; this clears what already accumulated. Measured on a copy
    of the live DB: 323 overlap groups, 249 unresolved, of which 179 carry no
    user label and hold ~265 L of double-counted water — replaying the
    resolver's own policy de-duplicates 165 of them.

    Idempotent by contract: an already-zeroed wrapper is a no-op and audit rows
    are INSERT OR IGNORE. User-labelled wrappers get an audit row only and keep
    every litre. Guarded for stub DBs. No schema change of its OWN — but it
    calls ``_ensure_verdict_pin_columns`` first, because the resolver it replays
    writes the 20260818 pin columns (see that helper: the columns are hoisted,
    the migration numbers are NOT swapped).
    """
    _ensure_verdict_pin_columns(conn)
    has_events = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='events'"
    ).fetchone()
    has_audit = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND "
        "name='overlap_audit'").fetchone()
    if not (has_events and has_audit):
        conn.commit()
        return
    from .overlap_guard import cleanup_all_overlaps
    totals = cleanup_all_overlaps(conn, source="cleanup_migration_dev55")
    log.info("Migration 20260817: overlap re-sweep done (%d group(s), "
             "%d wrapper(s) de-duplicated, %.1f L recovered, %d user-labelled "
             "flagged only)", totals["groups"], totals["wrappers_zeroed"],
             totals["litres_recovered"], totals["flag_only"])


def _apply_verdict_pin(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260818 — the PINNED VERDICT.

    Three columns on ``events`` (``verdict_pin``, ``verdict_pin_veff``,
    ``verdict_pin_set_at``) plus an index on (circuit, verdict_pin). Backfill is
    TAG ONLY: every row already carrying ``match_rejection_reason =
    'overlap_duplicate'`` gets the pin with ``verdict_pin_veff`` = its CURRENT
    effective volume — no litre is rewritten (a partial-remainder wrapper keeps
    its remainder). The phantom bit is cleared on those rows: wrappers are not
    phantoms — their water is real, merely counted by another row — and the bit
    put them in the phantom repair's path and under the phantom pill; History
    surfaces key on the reason instead. Idempotent: guarded ALTERs, an UPDATE
    whose WHERE is empty on a second run.

    The DDL lives in ``_ensure_verdict_pin_columns``, which 20260817 also calls;
    only the TAG backfill below is unique to this step.
    """
    _ensure_verdict_pin_columns(conn)
    if not _has_table(conn, "events"):
        conn.commit()
        return
    if not all(_has_column(conn, "events", c) for c in
               ("match_rejection_reason", "volume_litres_effective",
                "is_pressure_restoration_phantom")):
        conn.commit()
        log.info("Migration 20260818: pinned verdict columns ready (stub schema — "
                 "no backfill)")
        return
    from datetime import datetime as _dt, timezone as _tz
    now = _dt.now(_tz.utc).isoformat()
    cur = conn.execute(
        "UPDATE events SET verdict_pin = 'overlap_duplicate', "
        "  verdict_pin_veff = COALESCE(volume_litres_effective, 0), "
        "  verdict_pin_set_at = ?, is_pressure_restoration_phantom = 0 "
        "WHERE match_rejection_reason = 'overlap_duplicate' "
        "  AND verdict_pin IS NULL", (now,))
    # The 20260817 re-sweep once ran before the resolver's direction rule
    # existed and raised ten wrappers another verdict had zeroed; the guard's
    # UPDATE never touches is_cross_talk / is_low_flow_dribble, so two rows were
    # left saying "cross-talk" with 0.71 / 0.57 L still counted, and no sweep
    # re-derives cross-talk. Generic rule: a zeroing flag the operator did not
    # set means zero. The other eight rows' original verdicts are unrecoverable
    # (the phantom bit was overwritten); they stay as the guard's own remainder
    # — over-count-and-flag beats guessing.
    try:
        repaired = rezero_rows_with_zeroing_flag(conn)
    except sqlite3.Error as e:
        repaired = 0
        log.info("Migration 20260818: flag/volume consistency pass skipped: %s", e)
    conn.commit()
    log.info("Migration 20260818: pinned verdict columns ready (%d overlap "
             "wrapper(s) tagged, no volume rewritten; %d row(s) whose zeroing flag "
             "disagreed with their volume re-zeroed)", cur.rowcount or 0, repaired)


def _missing_verdict_pin_columns(conn: sqlite3.Connection) -> set[str]:
    """Verifier for the 20260818 shape (current-version guard set)."""
    if not _has_table(conn, "events"):
        return set()
    return {f"events.{c}" for c, _ in _VERDICT_PIN_COLUMNS
            if not _has_column(conn, "events", c)}


def _apply_wf_src_hz_correction(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260819 — correct the stored ESP capture rate.

    ``event_waveforms.flow_src_hz`` / ``press_src_hz`` record the fixed sample
    rate of an ESP-sourced series so a renderer can build an honest time axis.
    They were written as 200.0, the pressure ADC READ rate, not the capture
    rate: the firmware's waveform_capture interval is 20 ms (~50 Hz). The
    add-on's matching constant is a function-local ``_SAMPLE_MS = 20`` in
    ``event_waveform.py``; it is NOT importable from ``event_detector`` and
    never was module-level. Every ESP-sourced waveform therefore rendered on a
    4x-compressed time axis (a 30 s capture drawn as 7.5 s). Only the stored
    metadata is rewritten; the sample arrays were always correct.

    Idempotent and value-scoped: only rows still holding exactly 200.0 change,
    so a genuinely different stored rate would survive. No schema change, so
    _create_schema needs no mirroring. Guarded for stub DBs.
    """
    if not _has_table(conn, "event_waveforms"):
        conn.commit()
        return
    cur = conn.execute(
        "UPDATE event_waveforms SET "
        "  flow_src_hz  = CASE WHEN flow_src_hz  = 200.0 THEN 50.0 ELSE flow_src_hz  END, "
        "  press_src_hz = CASE WHEN press_src_hz = 200.0 THEN 50.0 ELSE press_src_hz END "
        "WHERE flow_src_hz = 200.0 OR press_src_hz = 200.0"
    )
    conn.commit()
    log.info("Migration 20260819: corrected ESP capture rate 200 Hz -> 50 Hz "
             "on %d waveform row(s)", cur.rowcount or 0)



def _apply_drop_mqtt_schema(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260901 — remove the MQTT publisher's schema.

    MQTT is off the roadmap and never worked on this install (``config.yaml``
    declared no ``services:`` block, so the Supervisor answered 403 and the
    publisher stopped at ``status=not_configured``), so nothing here ever held
    live data:

    * ``home_profile.mqtt_publish_enabled`` / ``publish_fixtures_to_ha`` —
      zero readers.
    * ``fixture_ha_entity_map`` — never held a row.
    * ``category_publish`` — backed the per-category "publish to HA" checkbox,
      which controlled only MQTT output.

    ``fixtures.publish_to_ha`` is deliberately LEFT ALONE: it is written by the
    live confirm path (``upsert_fixture_from_cluster``) and read back at the
    fixture rollup, so removing it changes that flow, not MQTT.

    Idempotent: DROP ... IF EXISTS, each column checked first. Column drops are
    wrapped because ``ALTER TABLE ... DROP COLUMN`` needs SQLite 3.35+; older
    builds keep the columns, harmlessly (nothing reads them). A dropped table
    must ALSO leave QUICK_RESTORE_TABLES (routers/backup.py) and
    RESTORABLE_TABLES (restore_utils.py): the restore path runs ``DELETE FROM
    {tbl}`` for every quick-restore name with no existence check, so a
    dropped-but-still-listed table makes Quick Restore fail outright.
    """
    for table in ("category_publish", "fixture_ha_entity_map"):
        try:
            conn.execute(f"DROP TABLE IF EXISTS {table}")
        except sqlite3.Error as e:            # noqa: PERF203 — one per table
            log.warning("Migration 20260901: could not drop %s: %s", table, e)

    dropped = []
    for col in ("mqtt_publish_enabled", "publish_fixtures_to_ha"):
        if not _has_column(conn, "home_profile", col):
            continue
        try:
            conn.execute(f"ALTER TABLE home_profile DROP COLUMN {col}")
            dropped.append(col)
        except sqlite3.Error as e:
            # SQLite < 3.35 has no DROP COLUMN. Leaving the column costs
            # nothing: it has no reader, and _create_schema no longer emits it
            # so fresh installs never gain one.
            log.warning("Migration 20260901: leaving home_profile.%s in place "
                        "(%s)", col, e)

    conn.commit()
    log.info("Migration 20260901: MQTT schema removed "
             "(tables dropped, %d home_profile column(s) dropped: %s)",
             len(dropped), ", ".join(dropped) or "none")


# Objects removed by 20260902. Kept as module constants so the migration and
# its test name the same things.
_V20260902_DROP_TABLES: tuple = ("csrf_tokens", "cluster_sequences")
_V20260902_DROP_INDEXES: tuple = (
    "idx_hourly_volume_circuit_ts",     # == PRIMARY KEY (circuit, hour_ts)
    "idx_daily_summary_circuit_day",    # == PRIMARY KEY (circuit, day)
    "idx_clusters_circuit",             # prefix of PK (circuit, id)
    "idx_type_signatures_circuit",      # prefix of PK (circuit, fixture_type)
    "idx_jobs_id",                      # jobs.id is a rowid alias
    "idx_fixture_health_stat_day",      # == UNIQUE (circuit, fixture_type, as_of_day)
)


def _apply_dead_schema_and_event_indexes(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260902 — drop dead schema, fix events' indexes.

    (1) DEAD OBJECTS — no reader and no writer anywhere in the repo.
    ``csrf_tokens``: CSRF is stateless double-submit off ``csrf_server_secret``
    and nothing ever issued or checked a row; its remaining mention in
    ``EXPORT_EXCLUDED_TABLES`` (routers/backup.py) DELETEs inside a
    ``try/except sqlite3.Error: continue``, so unlike the quick-restore
    allowlist it tolerates a dropped name. ``cluster_sequences``: a placeholder
    that never gained a writer. ``events.flow_onset_delay_seconds``: never in
    the feature dict the live upsert builds its column list from, so dropping
    it cannot break ingestion, and no query selects it.

    NOT dropped, though proposed: ``zone_flow_history`` — never populated, but
    it IS in ``RESTORABLE_TABLES`` (restore_utils.py) and
    ``HISTORY_ARCHIVE_TABLES`` (routers/backup.py), and data_pruner prunes it by
    ``recorded_at``. ``events.propagation_delay_seconds`` — no reader in the
    add-on, but ``tools/audit/scripts/p4_fields.py`` SELECTs it by name against
    a copy of the live database.

    (2) REDUNDANT INDEXES (``_V20260902_DROP_INDEXES``): six non-UNIQUE indexes
    whose key is already indexed, column for column, by the table's PRIMARY KEY
    / UNIQUE constraint (or, for ``jobs``, the rowid its INTEGER PRIMARY KEY
    aliases). No ``ON CONFLICT`` target can depend on them (a target must be
    UNIQUE), and each cost a write on tables the live path writes constantly.
    Two were ALSO created inside earlier migrations (20260530, 20260811); those
    CREATE lines are gone, because a forward walk re-creating them two steps
    earlier would have made this drop a silent no-op. NOT dropped:
    ``idx_cross_talk_audit_event`` — ``cross_talk_audit`` has no other index on
    ``event_id``, and the reprocess delete loop in database.py runs ``UPDATE
    cross_talk_audit SET stale_reason = … WHERE event_id = ?`` once per deleted
    event; without it that is a table scan per row.

    (3) THE TWO MISSING EVENTS INDEXES. ``idx_events_circuit_cluster (circuit,
    cluster_id)`` — ``cluster_id`` is the join key of the whole clustering layer
    and had no index; nearly every filter site pairs it with ``circuit``, and
    cluster ids are only unique per circuit, so the composite is the right key
    rather than a bare one. ``idx_events_fixture (fixture_id)`` — ``fixture_id``
    is a declared FK to ``fixtures(id)`` with no ON DELETE action, so SQLite
    checks the child rows on every fixture delete or merge — unindexed, a full
    scan of ``events``; the FK check keys on ``fixture_id`` alone, so this index
    is deliberately NOT circuit-led. Both live here rather than in
    ``_create_schema`` for the reason ``_ensure_wf_claim_index`` gives (that DDL
    runs against upgrade databases before any ALTER); fresh installs still get
    them because the version==0 path runs the whole chain.

    Idempotent throughout: ``DROP … IF EXISTS``, ``CREATE INDEX IF NOT EXISTS``,
    and the column drop is checked with ``_has_column`` and wrapped (``ALTER
    TABLE … DROP COLUMN`` needs SQLite 3.35+; older builds keep the column,
    harmless now that ``_create_schema`` no longer emits it). No data is
    migrated — every object removed is empty or write-never-read.
    """
    for table in _V20260902_DROP_TABLES:
        try:
            conn.execute(f"DROP TABLE IF EXISTS {table}")
        except sqlite3.Error as e:            # noqa: PERF203 — one per table
            log.warning("Migration 20260902: could not drop table %s: %s",
                        table, e)

    for idx in _V20260902_DROP_INDEXES:
        try:
            conn.execute(f"DROP INDEX IF EXISTS {idx}")
        except sqlite3.Error as e:            # noqa: PERF203 — one per index
            log.warning("Migration 20260902: could not drop index %s: %s",
                        idx, e)

    dropped_col = False
    if _has_column(conn, "events", "flow_onset_delay_seconds"):
        try:
            conn.execute(
                "ALTER TABLE events DROP COLUMN flow_onset_delay_seconds")
            dropped_col = True
        except sqlite3.Error as e:
            log.warning("Migration 20260902: leaving "
                        "events.flow_onset_delay_seconds in place (%s)", e)

    if _has_table(conn, "events"):
        if all(_has_column(conn, "events", c) for c in ("circuit", "cluster_id")):
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_events_circuit_cluster "
                "ON events (circuit, cluster_id)")
        if _has_column(conn, "events", "fixture_id"):
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_events_fixture "
                "ON events (fixture_id)")

    conn.commit()
    log.info("Migration 20260902: dropped %d dead table(s) + %d redundant "
             "index(es)%s; events cluster_id/fixture_id now indexed",
             len(_V20260902_DROP_TABLES), len(_V20260902_DROP_INDEXES),
             " + events.flow_onset_delay_seconds" if dropped_col else "")


def _apply_per_type_anomaly_rescore(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260903 — re-judge every currently-flagged event
    under the per-fixture volume rule (dev57).

    The scorer used to flag ANY event whose volume beat the circuit's pooled
    p95, so every shower on record was "unusual". Re-scores only rows that
    are flagged today against the CURRENT frozen baseline (it can un-flag,
    never flags), skipping a circuit with nothing frozen — with no reference,
    un-flagging would just erase the flags. Data-only, idempotent, best-effort.
    """
    if not _has_table(conn, "sensitivity_config") or not _has_table(conn, "usage_baseline"):
        conn.commit()
        return
    cleared = kept = 0
    for (circuit,) in conn.execute(
            "SELECT DISTINCT circuit FROM events WHERE flagged = 1").fetchall():
        c, k = rejudge_flagged_events(conn, circuit, commit=False)
        cleared += c
        kept += k
    conn.commit()
    log.info("Migration 20260903: re-judged flagged events per fixture type — "
             "%d no longer unusual, %d still flagged", cleared, kept)


def _apply_tail_ceiling_and_novelty(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260904 — give every frozen baseline the dev58
    references and re-judge the flags.

    The frozen params gain, per type, ``vol_p99`` (the size ceiling is now the
    fixture's p99 × the level's margin, not a p95 band that flagged the top 5%
    of normal use), ``hour_bins`` / ``user_hour_bins`` (the hour channel) and
    ``user_ok_hi`` (what the user has reviewed as normal), plus the ``_novelty``
    block. The stored types and their ``vol``/``dur``/``peak``/``n``/``era``
    keys are left exactly as frozen. Then every currently-flagged event is
    re-judged (clears only): flags from before go-live, flags a fixture's
    tail now covers, flags the user already cleared. Two passes, because the
    old-rule flags are held out of the hour histogram until re-judged.
    Skips a circuit with nothing frozen; best-effort per circuit; idempotent.
    """
    if not _has_table(conn, "sensitivity_config") or not _has_table(conn, "usage_baseline"):
        conn.commit()
        return
    try:
        from .supply_regime import pump_era_start
        era = pump_era_start(conn)
    except Exception as e:                          # noqa: BLE001
        log.warning("Migration 20260904: pump-era anchor unavailable (%s) — all-time fit", e)
        era = None
    for (circuit,) in conn.execute("SELECT circuit FROM usage_baseline").fetchall():
        try:
            for _pass in (1, 2):
                row = conn.execute("SELECT params FROM usage_baseline WHERE circuit = ?",
                                   (circuit,)).fetchone()
                params = json.loads(row["params"]) if row and row["params"] else {}
                if not isinstance(params, dict):
                    params = {}
                fitted, _overall = fit_usage_baselines(conn, circuit, era_start=era)
                for t, env in params.items():
                    if t.startswith("_") or not isinstance(env, dict):
                        continue
                    new_env = fitted.get(t)
                    if not isinstance(new_env, dict):
                        continue
                    for key in ("vol_p99", "hour_bins", "user_hour_bins", "user_ok_hi"):
                        if key in new_env:
                            env[key] = new_env[key]
                        else:
                            env.pop(key, None)
                if "_novelty" in fitted:
                    params["_novelty"] = fitted["_novelty"]
                else:
                    params.pop("_novelty", None)
                conn.execute("UPDATE usage_baseline SET params = ? WHERE circuit = ?",
                             (json.dumps(params), circuit))
                conn.commit()
                invalidate_baseline_cache(circuit)
                cleared, kept = rejudge_flagged_events(conn, circuit)
                log.info("Migration 20260904: [%s] pass %d — %d flag(s) cleared, %d kept",
                         circuit, _pass, cleared, kept)
        except Exception as e:                      # noqa: BLE001 — best-effort per circuit
            log.warning("Migration 20260904: [%s] skipped: %s", circuit, e)
            conn.rollback()
    conn.commit()


def _apply_fixture_presence_column(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260905 — the fixture checklist's answers.

    ``home_profile.fixture_presence`` holds which fixtures this home has (see
    the column comment in schema.sql). NULL keeps every default, so nothing a
    home classified before this changes on upgrade; the column is a verdict
    input, so the first pass after boot re-derives against it like any other
    stamp change. Additive and idempotent."""
    _add_columns(conn, "home_profile", (("fixture_presence", "TEXT"),),
                 if_table_exists=True)
    conn.commit()
    log.info("Migration 20260905: fixture checklist column ready")


def _apply_review_card_table(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260906 — the weekly review card's stored picks.

    The card was re-picked on every page read, so each answer was backfilled
    from the backlog and it never went away. Additive and idempotent; the first
    card is picked once the boot reclassify finishes."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS review_card (
            circuit        TEXT PRIMARY KEY,
            generated_at   TEXT NOT NULL,
            event_ids_json TEXT NOT NULL,
            pool_n         INTEGER NOT NULL DEFAULT 0
        )""")
    conn.commit()
    log.info("Migration 20260906: review card table ready")


def _apply_sparkline_tier_cuts_table(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260907 — per-circuit sparkline size tiers.

    Additive and idempotent; derived state the daily refit fills
    (sparkline_tiers.py), so History draws with the type's default until then."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS sparkline_tier_cuts (
            circuit          TEXT PRIMARY KEY,
            cuts_json        TEXT NOT NULL,
            sample_n         INTEGER NOT NULL DEFAULT 0,
            fit_weight       REAL NOT NULL DEFAULT 0,
            window_start     TEXT,
            checked_at       TEXT NOT NULL,
            cuts_updated_at  TEXT NOT NULL
        )""")
    conn.commit()
    log.info("Migration 20260907: sparkline tier cuts table ready")


def _apply_fall_rate(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260908 — the pump-off fall rate.

    Adds ``events.pump_off_fall_psi_s``, then reads it off every stored 50 Hz
    capture that has none yet
    (fall_rate.backfill_from_waveforms — the same binning the live path reads,
    so the numbers agree). Captures are purged after 60 days, so older draws
    stay NULL. Additive and idempotent."""
    _add_columns(conn, "events", (("pump_off_fall_psi_s", "REAL"),),
                 if_table_exists=True)
    conn.commit()
    if (_has_table(conn, "events") and _has_table(conn, "event_waveforms")
            and _has_column(conn, "event_waveforms", "press_src_hz")):
        from .fall_rate import backfill_from_waveforms
        examined, done = backfill_from_waveforms(conn)
        log.info("Migration 20260908: fall rate read off %d of %d stored "
                 "capture(s)", done, examined)
    log.info("Migration 20260908: fall rate ready")


def _apply_steady_flow(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260909 — the steady flow read where the meter
    reads it (steady_flow.py).

    Adds ``events.steady_flow_lpm`` and ``steady_flow_top_lpm``, then reads
    them off every stored 50 Hz capture, as 20260908 does the fall rate.
    Additive and idempotent."""
    _add_columns(conn, "events", (("steady_flow_lpm", "REAL"),
                                  ("steady_flow_top_lpm", "REAL")),
                 if_table_exists=True)
    conn.commit()
    if (_has_table(conn, "events") and _has_table(conn, "event_waveforms")
            and _has_column(conn, "event_waveforms", "press_src_hz")):
        from .steady_flow import backfill_from_waveforms
        examined, done = backfill_from_waveforms(conn)
        log.info("Migration 20260909: steady flow read off %d of %d stored "
                 "capture(s)", done, examined)
    log.info("Migration 20260909: steady flow ready")


def _apply_softener_clock_offset(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260910 — whether the softener's timer follows
    daylight saving (see the column comment in schema.sql). NULL keeps today's
    behaviour. Additive and idempotent."""
    _add_columns(conn, "home_profile",
                 (("softener_clock_utc_offset_min", "INTEGER"),),
                 if_table_exists=True)
    conn.commit()
    log.info("Migration 20260910: softener clock column ready")


def _apply_softener_cycle_override(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260911 — an optional gallons-per-regen figure that
    replaces the softener forecast's learned cycle size (see schema.sql).
    NULL keeps the learned value. Additive and idempotent."""
    _add_columns(conn, "home_profile",
                 (("softener_gallons_per_regen", "REAL"),),
                 if_table_exists=True)
    conn.commit()
    log.info("Migration 20260911: softener cycle override column ready")


def _apply_held_then_drop_verdicts(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260912 — re-read stored leak-test failures whose
    pressure held flat and then fell at once as water use, the verdict new
    tests get (leak_test_scheduler.held_then_dropped). Only ``draw_verdict``
    changes; the firmware's result stays. Idempotent."""
    if not (_has_table(conn, "leak_test_history")
            and _has_column(conn, "leak_test_history", "monitor_samples_json")
            and _has_column(conn, "leak_test_history", "draw_verdict")):
        return
    from .leak_test_scheduler import DRAW_HELD_THEN_DROP, held_then_dropped
    marked = 0
    for rid, base, thr, raw in conn.execute(
            "SELECT id, baseline_psi, threshold_psi, monitor_samples_json "
            "FROM leak_test_history WHERE result LIKE 'Failed%' "
            "  AND monitor_samples_json IS NOT NULL "
            "  AND COALESCE(draw_verdict, '') <> 'demand'").fetchall():
        try:
            samples = [(datetime.fromisoformat(t), float(p))
                       for t, p in json.loads(raw)]
        except (TypeError, ValueError):
            continue
        if held_then_dropped(base, thr, samples):
            conn.execute("UPDATE leak_test_history SET draw_verdict = ? "
                         "WHERE id = ?", (DRAW_HELD_THEN_DROP, rid))
            marked += 1
    conn.commit()
    log.info("Migration 20260912: %d leak-test failure(s) re-read as water use",
             marked)


def _apply_humidifier_columns(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260913 — humidifier settings on home_profile and
    the per-try humidifier record on leak_test_history (see schema.sql).
    Additive and idempotent."""
    _add_columns(conn, "home_profile",
                 (("humidifier_entity", "TEXT"),
                  ("humidifier_circuit", "TEXT"),
                  ("humidifier_pause_for_tests", "INTEGER NOT NULL DEFAULT 0"),
                  ("humidifier_running_entity", "TEXT"),
                  ("humidifier_running_w", "REAL"),
                  ("humidifier_hold_json", "TEXT")),
                 if_table_exists=True)
    _add_columns(conn, "leak_test_history",
                 (("humidifier_control", "TEXT"),
                  ("humidifier_ran", "INTEGER"),
                  ("humidifier_running_s", "REAL")),
                 if_table_exists=True)
    conn.commit()
    log.info("Migration 20260913: humidifier columns ready")


def _apply_humidifier_hold_opt_in(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260914 — dev71's "pause" meant the add-on
    switched humidifier_entity itself; since dev72 the same flag posts a hold
    only an automation acts on. A dev71 home has none yet, so it goes back to
    waiting for gaps until hold is chosen. humidifier_hold_json stays: the
    scheduler turns a humidifier dev71 left off back on."""
    if not _has_table(conn, "home_profile"):
        return
    n = conn.execute(
        "UPDATE home_profile SET humidifier_pause_for_tests = 0, "
        "  humidifier_entity = NULL "
        "WHERE humidifier_entity IS NOT NULL").rowcount
    conn.commit()
    log.info("Migration 20260914: %d dev71 humidifier setting(s) reset", n)


def _apply_leak_test_restart_state(conn: sqlite3.Connection) -> None:
    """Forward migration to 20260915 — the leak test under way and the run
    still owed, kept across an add-on restart (see schema.sql)."""
    _add_columns(conn, "leak_test_schedule",
                 (("active_test_json", "TEXT"), ("retry_json", "TEXT")),
                 if_table_exists=True)
    conn.commit()


# Ordered forward-migration chain, (introduced_in_version, apply_fn): a DB
# stamped at V already HAS every step with introduced <= V and needs exactly
# the steps with introduced > V, in this order. Every apply fn is idempotent,
# so dispatch is one loop; adding a migration is ONE line here plus bumping
# _CURRENT_VERSION — never a per-version branch (the old ladder, where one
# missed branch stamped a DB current while silently missing a table).
_MIGRATIONS: tuple = (
    (20260802, _apply_peak_consistency_backfill),
    (20260803, _apply_resistance_backfill),
    (20260804, _apply_misattached_signature_null),
    (20260805, _apply_training_quarantine),
    (20260806, _apply_training_quarantine_sweep),
    (20260807, _apply_dev41_conformance_ddl),
    (20260808, _apply_reseed_marker_column),
    (20260809, _apply_dev46_columns),
    (20260810, _apply_verdict_stamp),
    (20260811, _apply_fixture_health),
    (20260812, _apply_flow_plateau),
    (20260813, _apply_daily_summary_drift_markers),
    (20260814, _apply_auto_split_memo),
    (20260815, _apply_referee_tables),
    (20260816, _apply_referee_meta_columns),
    (20260817, _apply_overlap_resweep),
    (20260818, _apply_verdict_pin),
    (20260819, _apply_wf_src_hz_correction),
    (20260901, _apply_drop_mqtt_schema),
    (20260902, _apply_dead_schema_and_event_indexes),
    (20260903, _apply_per_type_anomaly_rescore),
    (20260904, _apply_tail_ceiling_and_novelty),
    (20260905, _apply_fixture_presence_column),
    (20260906, _apply_review_card_table),
    (20260907, _apply_sparkline_tier_cuts_table),
    (20260908, _apply_fall_rate),
    (20260909, _apply_steady_flow),
    (20260910, _apply_softener_clock_offset),
    (20260911, _apply_softener_cycle_override),
    (20260912, _apply_held_then_drop_verdicts),
    (20260913, _apply_humidifier_columns),
    (20260914, _apply_humidifier_hold_opt_in),
    (20260915, _apply_leak_test_restart_state),
)

# Versions a DB may legitimately be stamped with and still be upgradeable.
_UPGRADEABLE_VERSIONS: frozenset = frozenset(
    {_BASELINE_VERSION} | {v for v, _ in _MIGRATIONS})


def _run_migration_step(conn: sqlite3.Connection, version: int, fn) -> None:
    """Run one migration body and NAME IT in the log, before and after.

    A body that logs nothing would otherwise leave no trace it ran, and the
    chain deliberately re-runs every step it predates on the next boot (nothing
    is stamped until the end), so a boot that died mid-chain must be auditable
    from the log. The BEFORE line is the load-bearing one: it is the last thing
    in the log when a step hangs or is killed. The AFTER line separates
    "crashed INSIDE this step" from "finished it and crashed on the next".
    """
    log.info("Migration %d: running %s", version, fn.__name__)
    _t0 = time.monotonic()
    try:
        fn(conn)
    except BaseException:
        log.error(
            "Migration %d: %s RAISED after %.0f ms — the chain stops here and "
            "the schema version is NOT stamped, so the next boot re-runs from "
            "this step.",
            version, fn.__name__, (time.monotonic() - _t0) * 1000.0,
        )
        raise
    log.info("Migration %d: %s applied in %.0f ms",
             version, fn.__name__, (time.monotonic() - _t0) * 1000.0)


def run_migrations(
    conn: sqlite3.Connection,
    db_path: Optional[Path] = None,
) -> None:
    """Enforce the schema version. Called once at startup, after init_db() has
    already created the tables.

    Version 0 is ambiguous — a fresh DB, or an old pre-squash DB with no
    _schema_version — and is resolved by checking for ALL baseline columns:
    all present → fresh DB → stamp; any absent → pre-squash → fail fast.

    The schema-state diagnostic line is always emitted (``finally``), even when
    migration aborts with a RuntimeError, so the supervisor log shows exactly
    what the on-disk DB had at the moment things went wrong.
    """
    try:
        _run_migrations_impl(conn, db_path)
    finally:
        _log_schema_state(conn)


def _run_migrations_impl(
    conn: sqlite3.Connection,
    db_path: Optional[Path] = None,
) -> None:
    """Actual migration dispatch. Kept separate so run_migrations can
    log the schema state unconditionally via try/finally."""
    version = _get_version(conn)
    _db_hint = f" DB file: {db_path}" if db_path else ""

    if version == _CURRENT_VERSION:
        missing = (
            _missing_required_columns(conn)
            | _missing_training_capture_table(conn)
            | _missing_rbac_tables(conn)
            | _missing_cross_talk_audit_table(conn)
            | _missing_overlap_audit_table(conn)
            # 20260564-68 — table-conditional verifiers. A DB stamped CURRENT
            # with any of these bodies un-run must fail HERE, not at the first
            # query against the missing column.
            | _missing_supply_regime_tables(conn)
            | _missing_regime_calibration_columns(conn)
            | _missing_pump_era_columns(conn)
            | _missing_leak_watch_columns(conn)
            | _missing_cluster_mode_columns(conn)
            | _missing_local_day_columns(conn)
            | _missing_wf_claim_columns(conn)
            | _missing_202608_columns(conn)
            | _missing_referee_tables(conn)
            | _missing_referee_meta_columns(conn)
            | _missing_verdict_pin_columns(conn)
        )
        if missing:
            raise RuntimeError(
                "Database claims current schema version but is missing required "
                f"columns: {', '.join(sorted(missing))}. "
                f"Delete the database file and restart the add-on.{_db_hint}"
            )
        log.debug("Database at schema version %d", _CURRENT_VERSION)
        return

    if version == 0:
        # Distinguish fresh DB from pre-squash DB via baseline columns.
        missing = _missing_baseline_columns(conn)
        if missing:
            raise RuntimeError(
                "Existing pre-squash database detected. Missing baseline columns: "
                f"{', '.join(sorted(missing))}. "
                f"Delete the database file and restart the add-on.{_db_hint}"
            )
        # Fresh DB created by current _create_schema() — has all current
        # columns including the degraded-supply additions. Stamp at current.
        # Defensively verify the degraded columns are present too.
        missing_deg = _missing_degraded_columns(conn)
        if missing_deg:
            raise RuntimeError(
                "Fresh DB missing expected degraded-supply columns: "
                f"{', '.join(sorted(missing_deg))}. "
                f"Schema definition is out of sync.{_db_hint}"
            )
        # Run the chain anyway: it is a near-no-op on an empty database (every
        # column already came from schema.sql and every backfill scans zero
        # rows), but a few steps still create indexes schema.sql cannot declare
        # because it also runs against upgrade databases.
        for _v, _fn in _MIGRATIONS:
            _run_migration_step(conn, _v, _fn)
        _ensure_wf_claim_index(conn)
        _set_version(conn, _CURRENT_VERSION)
        log.info("New database — schema version %d applied", _CURRENT_VERSION)
        return

    if version > _CURRENT_VERSION:
        # A DOWNGRADE, not a corrupt DB: this database was written by a NEWER
        # add-on version. There is no backward chain, so we stop — but we must
        # never tell the user to delete a database that is perfectly intact and
        # simply ahead of us. Re-installing the newer version reads it fine.
        raise RuntimeError(
            f"Database schema version {version} is NEWER than this add-on "
            f"understands ({_CURRENT_VERSION}). The database was written by a "
            f"newer version of the add-on and CANNOT be downgraded. Your data "
            f"is intact — do NOT delete the database. Re-install the newer "
            f"add-on version to use it, or restore a backup taken at schema "
            f"version {_CURRENT_VERSION} or older.{_db_hint}"
        )

    if version not in _UPGRADEABLE_VERSIONS:
        if version < _BASELINE_VERSION:
            # Below the baseline. The steps that would carry this database
            # forward shipped in an earlier release and are no longer in the
            # chain, so THIS build cannot upgrade it — but the data is intact
            # and an interim release still can. Never tell the operator to
            # delete a database that a previous version can still migrate.
            raise RuntimeError(
                f"Database schema version {version} is older than this add-on "
                f"can upgrade (baseline {_BASELINE_VERSION}). Your data is "
                f"intact — do NOT delete the database. Install add-on version "
                f"0.3.1-dev59 or earlier first, let it boot once so it "
                f"migrates the database up to at least {_BASELINE_VERSION}, "
                f"then upgrade to this version again.{_db_hint}"
            )
        # Between the baseline and current, but not a version this add-on ever
        # shipped (a dev build, or a hand-edited stamp). Unknown provenance, so
        # we refuse to guess which steps already ran — but the data is not
        # known-bad, so this is not a delete-the-database situation either.
        raise RuntimeError(
            f"Database schema version {version} is not a version this add-on "
            f"ever shipped (expected {_CURRENT_VERSION}, or one of the known "
            f"upgrade steps). The database was most likely written by a "
            f"development build. Your data is intact — do NOT delete the "
            f"database; restore a backup stamped at a released schema version, "
            f"or re-install the build that wrote it.{_db_hint}"
        )

    if version == _BASELINE_VERSION:
        # Baseline sanity check before the chain runs (the chain itself starts
        # with the drop-retired-waveform-roles step this version predates).
        missing = _missing_baseline_columns(conn)
        if missing:
            raise RuntimeError(
                "Database claims baseline schema version but is missing required "
                f"columns: {', '.join(sorted(missing))}. "
                f"Delete the database file and restart the add-on.{_db_hint}"
            )

    # Ordered chain: apply exactly the steps this version predates (see
    # _MIGRATIONS — every fn is idempotent, so a re-run after a mid-chain
    # crash is safe).
    steps = [(v, fn) for v, fn in _MIGRATIONS if v > version]
    log.info("Database upgrade %d → %d: %d forward step(s) to run — %s",
             version, _CURRENT_VERSION, len(steps),
             ", ".join(str(v) for v, _fn in steps))
    for _v, _fn in steps:
        _run_migration_step(conn, _v, _fn)
    # Version-independent, so it can never be forgotten on a new tail migration.
    # A DB stamped after 20260573 never walks back through the step that creates
    # this index, and schema.sql deliberately omits it (see the helper). Fourteen
    # migrations used to re-add it belt-and-braces; once here does the same job.
    _ensure_wf_claim_index(conn)
    _set_version(conn, _CURRENT_VERSION)
    log.info("Database upgraded %d → %d (%d forward step(s))",
             version, _CURRENT_VERSION, len(steps))

"""Settings router."""
from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse, JSONResponse
from ._helpers import (
    _orch,
    _tmpl,
    coerce_float,
    coerce_int,
    dev_tools_disabled,
    ingress_redirect,
    startup_gate,
    unknown_circuit)

from ..auth import require_admin
from ..circuit_compat import resolve_circuit
from ..fixtures import ALERT_SEVERITY, ZONE_ONLY_ALERT_TYPES
from ..humidifier_guard import BLUEPRINT_URL, HOLD_ENTITY
from ..config import (
    compute_suggested_calibration_days,
    DATA_DIR,
    DEV_TOOLS,
    invalidate_pump_mode_cache,
    pump_mode_effective_cached,
    PUMP_SUPPLY_TYPES,
    SENSITIVITY_PRESETS,
    SUPPLY_TYPES)
from ..database import (
    cancel_exclusion_window,
    create_exclusion_window,
    extend_exclusion_window,
    finish_job,
    get_active_exclusion_window,
    get_alert_configs,
    get_data_retention,
    get_home_profile,
    get_incomplete_reseed,
    get_leak_test_schedule,
    get_pump_regime_nights,
    get_reconcile_state,
    get_sensitivity_config,
    get_valve_type,
    get_write_lock,
    is_circuit_winterized,
    local_day_of as _local_day_of,
    run_db,
    set_alert_enabled,
    set_circuit_type,
    set_circuit_winterized,
    set_valve_type,
    start_job,
    update_data_retention,
    update_home_profile,
    upsert_circuit_label,
    upsert_sensitivity_config,
    upsert_training_state)

log = logging.getLogger(__name__)

# Admin-only router: settings expose device config, secrets/targets, calibration,
# and destructive maintenance. Enforced here (covers GET pages the method-based
# mutation gate can't catch) and again by the central gate for the POSTs.
router = APIRouter(prefix="/settings", dependencies=[Depends(require_admin)])


def _fmt_local_ts(iso, tz) -> "str | None":
    """ISO-UTC timestamp → 'YYYY-MM-DD HH:MM' in the home timezone (or UTC if none).
    Returns None for blank/unparseable input."""
    if not iso:
        return None
    from datetime import datetime, timezone
    try:
        dt = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    if tz is not None:
        try:
            dt = dt.astimezone(tz)
        except Exception:
            pass
    return dt.strftime("%Y-%m-%d %H:%M")


def _localize_validation(dv: dict, tz) -> dict:
    """Shallow-copy a detector-validation report with local-time strings added so the
    Settings panel can list the flagged events: ``validated_at_local`` plus a
    ``time_local`` on each leak-safety suspect and gap-sentinel event. Never mutates
    the cached/stored report dict."""
    out = dict(dv)
    out["validated_at_local"] = _fmt_local_ts(dv.get("validated_at"), tz)

    def _stamp(items):
        return [{**it, "time_local": _fmt_local_ts(it.get("start_ts"), tz)}
                for it in (items or [])]

    out["suspect_zeroings"] = _stamp(dv.get("suspect_zeroings"))
    unf = dv.get("unflagged_no_flow") or {}
    out["unflagged_no_flow"] = {**unf, "events": _stamp(unf.get("events"))}
    return out


def _anomaly_shutoff_ready(sdict: dict) -> bool:
    """Display helper (Phase 2.3): is auto-shutoff currently ARMED, or held back
    (degraded to notify) until the baseline earns trust? Mirrors the feature_extractor
    guardrails — fit from enough events AND seasoned long enough. Display-only; the
    real gate lives in _process."""
    from datetime import datetime, timezone
    from ..anomaly_baseline import MIN_N_FOR_SHUTOFF, MIN_LIVE_DAYS_FOR_SHUTOFF
    n = sdict.get("baseline_anomaly_n")
    if n is None or n < MIN_N_FOR_SHUTOFF:
        return False
    ts = sdict.get("baseline_computed_at")
    if not ts:
        return False
    try:
        frozen = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return False
    if frozen.tzinfo is None:
        frozen = frozen.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - frozen).days >= MIN_LIVE_DAYS_FOR_SHUTOFF


@router.get("", response_class=HTMLResponse)
@router.get("/", response_class=HTMLResponse)
async def settings_page(request: Request):
    gated = startup_gate(request, "settings", "Settings", "/settings")
    if gated is not None:
        return gated
    orch = _orch(request)
    from ..device_discovery import get_device_config



    # Fetch configurable device entities (number + select) from HA
    device_cfg = await run_db(get_device_config, orch.db)
    # ``or ""`` not ``get(..., "")``: device_config row 1 exists as soon as
    # discovery writes anything, and esp_device_prefix is a NULLABLE column, so
    # dict.get returns an explicit None (the default only fires for a MISSING
    # key). That None reaches str.startswith in circuit_of / _enrich_entity and
    # 500s the whole Settings page.
    prefix = (device_cfg.get("esp_device_prefix") or "") if device_cfg else ""
    import asyncio
    pickers_task = asyncio.ensure_future(_ha_pickers(orch))
    try:
        device_entities = await orch.ha.get_device_configurable_entities(prefix)
    except Exception:
        device_entities = []
    pickers = await pickers_task

    # Legacy entity_id suffixes per stable circuit ID.
    # Firmware entity_ids still end with _main / _irrigation / _irr even after
    # the Python stable IDs were renamed to circuit_1 / circuit_2.
    _LEGACY_SUFFIXES: dict = {
        "circuit_1": ("main",),
        "circuit_2": ("irrigation", "irr"),
    }

    # Group by circuit using the prefix — strip prefix then check suffix.
    # Checks canonical suffixes (_circuit_1, _circuit1) and legacy aliases
    # (_main, _irrigation, _irr) so firmware entities are grouped correctly.
    def circuit_of(entity_id: str) -> str:
        local = entity_id.split(".", 1)[1] if "." in entity_id else entity_id
        stem = local[len(prefix):] if local.startswith(prefix) else local
        for c in orch._cfg.circuits:
            canonical = (f"_{c.circuit}", f"_{c.circuit.replace('_', '')}")
            legacy = tuple(f"_{s}" for s in _LEGACY_SUFFIXES.get(c.circuit, ()))
            if any(stem.endswith(sfx) for sfx in canonical + legacy):
                return c.circuit
        return "general"

    # Load unit context once so descriptions and state values are shown in
    # the user's chosen units (e.g. gal/min instead of L/min).
    from ..units import load_unit_context
    _uc              = await run_db(load_unit_context, orch.db)
    _flow_label      = _uc["flow_unit"]       # e.g. "gal/min"
    _flow_factor     = _uc["flow_factor"]     # multiply L/min → display
    _flow_dec        = _uc["flow_decimals"]   # display precision for that unit
    _pressure_label  = _uc["pressure_unit"]   # e.g. "bar"
    _pressure_factor = _uc["pressure_factor"] # multiply PSI → display
    _pressure_dec    = _uc["pressure_decimals"]

    # Never a fixed ``round(..., 3)``: every other flow/pressure display uses
    # ``uc['flow_decimals']`` / ``uc['pressure_decimals']`` (units.fmt_flow, the
    # orchestrator tile, app.js, history.html); 3 is too fine for L/min, gal/min,
    # PSI, kPa and too coarse for m³/min. A *step* rounded to display precision
    # can land on 0.0 — an invalid HTML step the browser replaces with 1, which
    # rejects every fractional entry — so steps floor at one unit in the last
    # displayed place. The POST handler re-snaps to ``native_step`` before HA,
    # so display rounding never changes the stored value.
    def _disp(value, factor: float, decimals: int, *, is_step: bool = False):
        out = round(float(value) * factor, decimals)
        if is_step and out <= 0:
            return round(10.0 ** -decimals, decimals)
        return out

    # Entity patterns that carry flow or pressure values (internal L/min / PSI).
    _FLOW_PATTERNS     = {"burst pipe flow threshold", "burst threshold",
                          "trickle flow max threshold", "trickle flow min threshold"}
    _PRESSURE_PATTERNS = {"leak test pressure threshold", "pressure drop threshold"}

    # Short labels and descriptions for known ESP entity name patterns.
    # Keys are matched against the entity stem (entity_id with prefix and
    # circuit suffix stripped, underscores replaced with spaces, lowercased).
    ENTITY_META = {
        "burst pipe flow threshold":   ("Burst Pipe Threshold",    "Flow rate that triggers an emergency shutoff. Raise if getting false alarms, lower for faster detection."),
        "leak test duration":          ("Leak Test Duration",       "How long the micro leak test monitors pressure after the valve closes. Longer = more sensitive."),
        "leak test pressure threshold":("Leak Test Sensitivity",    "Minimum pressure drop during the test that counts as a detected leak (PSI)."),
        "pressure drop threshold":     ("Pressure Drop Threshold",  "Rapid pressure drop (PSI in 5s) that triggers a burst-pipe safety fault."),
        "trickle flow alert duration": ("Trickle Alert Duration",   "How many minutes of continuous low flow before a trickle alert fires."),
        "trickle flow max threshold":  ("Trickle Max Flow",         "Upper flow limit for trickle detection (L/min). Flow above this is not considered a trickle."),
        "trickle flow min threshold":  ("Trickle Min Flow",         "Lower flow limit for trickle detection (L/min). Flow below this is ignored as sensor noise."),
        "alert high flow":             ("High Flow Alert",          "Enable or disable the high-flow alert independently of the safety shutoff."),
        "alert trickle":               ("Trickle Alert",            "Enable or disable trickle flow alerts."),
        "alert pressure drop":         ("Pressure Drop Alert",      "Enable or disable pressure-drop alerts."),
        "burst threshold":             ("Burst Pipe Threshold",     "Flow rate that triggers an emergency shutoff."),
    }

    def _enrich_entity(e: dict, prefix: str, circuit: str) -> dict:
        """Add short label, unit-converted description and state value."""
        eid   = e["entity_id"]
        local = eid.split(".", 1)[1] if "." in eid else eid
        stem  = local[len(prefix):] if local.startswith(prefix) else local
        # Strip circuit suffix — check canonical names and legacy firmware aliases
        _strip_candidates = (
            (f"_{circuit}", f"_{circuit.replace('_', '')}")
            + tuple(f"_{s}" for s in _LEGACY_SUFFIXES.get(circuit, ()))
        )
        for suffix in _strip_candidates:
            if stem.endswith(suffix):
                stem = stem[: -len(suffix)]
                break
        stem_readable = stem.replace("_", " ").strip().lower()

        for pattern, (label, desc) in ENTITY_META.items():
            if pattern in stem_readable:
                e = dict(e)
                e["short_label"] = f"{label} — {circuit.replace('_', ' ').title()}"
                # Replace hardcoded unit strings in descriptions
                e["description"] = (desc
                    .replace("(L/min)", f"({_flow_label})")
                    .replace("L/min",   _flow_label)
                    .replace("(PSI)",   f"({_pressure_label})")
                    .replace("PSI",     _pressure_label))
                # Pre-convert numeric state to display units; also convert
                # min/max/step so the HTML input constraints match display units.
                # native_step is preserved so the POST handler can round to it.
                if pattern in _FLOW_PATTERNS:
                    e["unit_type"]   = "flow"
                    e["unit"]        = _flow_label
                    e["native_step"] = e.get("step")
                    try:
                        e["state"] = _disp(e["state"], _flow_factor, _flow_dec)
                    except (TypeError, ValueError):
                        pass
                    for attr in ("min", "max", "step"):
                        if e.get(attr) is not None:
                            try:
                                e[attr] = _disp(e[attr], _flow_factor, _flow_dec,
                                                is_step=(attr == "step"))
                            except (TypeError, ValueError):
                                pass
                elif pattern in _PRESSURE_PATTERNS:
                    e["unit_type"]   = "pressure"
                    e["unit"]        = _pressure_label
                    e["native_step"] = e.get("step")
                    try:
                        e["state"] = _disp(e["state"], _pressure_factor,
                                           _pressure_dec)
                    except (TypeError, ValueError):
                        pass
                    for attr in ("min", "max", "step"):
                        if e.get(attr) is not None:
                            try:
                                e[attr] = _disp(e[attr], _pressure_factor,
                                                _pressure_dec,
                                                is_step=(attr == "step"))
                            except (TypeError, ValueError):
                                pass
                else:
                    e["unit_type"]   = None
                    e["native_step"] = e.get("step")
                return e

        # Fallback: clean up the raw friendly name
        name = e.get("friendly_name", stem_readable)
        # Strip device name prefix from friendly name (e.g. "ESP Water Shut off 3.4 ")
        if prefix:
            friendly_prefix = prefix.replace("_", " ").strip().title()
            name = name.replace(friendly_prefix, "").strip()
        # Strip circuit suffix (e.g. " - Main", " Main")
        for suffix in (f" - {circuit.title()}", f" {circuit.title()}",
                       f"- {circuit.title()}"):
            if name.endswith(suffix):
                name = name[: -len(suffix)].strip()
        e = dict(e)
        e["short_label"] = f"{name.title()} — {circuit.replace('_', ' ').title()}"
        e["description"] = ""
        e["unit_type"]   = None
        e["native_step"] = e.get("step")
        return e

    # Only render number.* entities — select.* support requires explicit mutable
    # select roles and a separate hardened endpoint; exclude them here so the
    # template never calls the number-only device-entity/update with a select.
    number_entities = [
        e for e in device_entities
        if (e.get("entity_id") or "").split(".")[0] == "number"
    ]

    entities_by_circuit: dict = {"general": []}
    for c in orch._cfg.circuits:
        entities_by_circuit[c.circuit] = []
    for e in number_entities:
        circ = circuit_of(e["entity_id"])
        enriched = _enrich_entity(e, prefix, circ)
        entities_by_circuit.setdefault(circ, []).append(enriched)

    from ..event_rules import get_home_timezone
    from ..rule_calibration import get_rule_calibration_meta
    from ..artifact_calibration import get_artifact_calibration_meta
    from ..detector_validation import load_validation_report
    from ..anomaly_baseline import MIN_N_FOR_SHUTOFF, MIN_LIVE_DAYS_FOR_SHUTOFF
    _home_tz = get_home_timezone()
    from ..supply_regime import get_current_regime_id
    from ..sparkline_tiers import load_status as load_tier_status

    def _per_circuit_db():
        """Every per-circuit DB read (~10 queries per circuit) in ONE hop, off
        the event loop."""
        out = {}
        for cc in orch._cfg.circuits:
            cid = cc.circuit
            out[cid] = {
                "sens": get_sensitivity_config(orch.db, cid),
                "alerts": [dict(a) for a in get_alert_configs(orch.db, cid)],
                "training": (orch.training_manager.get_training_info(cid)
                             if orch.training_manager else None),
                "cal_meta": get_rule_calibration_meta(
                    orch.db, cid, regime_id=get_current_regime_id(orch.db)),
                "art_meta": get_artifact_calibration_meta(orch.db, cid),
                "dv": load_validation_report(orch.db, cid),
                "valve_type": get_valve_type(orch.db, cid),
                "winterized": is_circuit_winterized(orch.db, cid),
                "incomplete_reseed": get_incomplete_reseed(orch.db, cid),
                "reconcile": get_reconcile_state(orch.db, cid),
                "exclusion": get_active_exclusion_window(orch.db, cid),
                "tier_status": load_tier_status(orch.db, cid),
                "schedule": get_leak_test_schedule(orch.db, cid),
            }
        return out

    _pc = await run_db(_per_circuit_db)

    circuits = []
    for circuit_cfg in orch._cfg.circuits:
        c = circuit_cfg.circuit
        _row = _pc[c]
        sens = _row["sens"]
        sdict = dict(sens) if sens else {}
        # Grouped by severity on the page; zone-only alerts hide on fixture lines.
        alerts = [{**a,
                   "severity": ALERT_SEVERITY.get(a.get("alert_type"), "system"),
                   "hidden": (a.get("alert_type") in ZONE_ONLY_ALERT_TYPES
                              and circuit_cfg.circuit_type != "zone")}
                  for a in _row["alerts"]]
        training = _row["training"] or {
            "state": "idle", "events_collected": 0,
            "minimum_events": 0, "days_remaining": 0,
            "percent_complete": 0,
        }
        cal_meta = _row["cal_meta"]
        art_meta = _row["art_meta"]
        dv = _row["dv"]
        circuits.append({
            "circuit": c,
            "display_name": circuit_cfg.label,
            "circuit_type": circuit_cfg.circuit_type,
            "valve_type": _row["valve_type"],
            "winterized": _row["winterized"],
            "incomplete_reseed": _row["incomplete_reseed"],
            "reconcile": _row["reconcile"],
            # Runtime per-circuit flow meter (read-only). The firmware "Flow Meter PPL"
            # number entity is the source of truth; the add-on caches it and derives the
            # low-flow floor (60 ÷ ppl). Read from the LIVE config so the display reflects
            # the latest value (the subscription updates it before this page renders).
            "pulses_per_litre": round(
                getattr(circuit_cfg, "pulses_per_litre", 396.0) or 396.0),
            "min_flow_lpm": round(getattr(circuit_cfg, "min_flow_lpm", 0.15), 2),
            "flow_meter_ppl_entity": getattr(circuit_cfg, "flow_meter_ppl_entity", ""),
            "sensitivity": sdict,
            # Phase 2.3 anomaly response level + whether auto-shutoff is currently
            # armed or held back (degraded to notify until the baseline earns trust).
            "anomaly_response": sdict.get("anomaly_response") or "notify",
            "anomaly_shutoff_ready": _anomaly_shutoff_ready(sdict),
            "anomaly_shutoff_min_n": MIN_N_FOR_SHUTOFF,
            "anomaly_shutoff_min_days": MIN_LIVE_DAYS_FOR_SHUTOFF,
            # Phase 3 §2 — recorder volume reconciliation. Auto-correct is the default
            # (NULL ⇒ on); the toggle only renders when a cumulative volume sensor exists.
            "has_volume_sensor": bool(getattr(circuit_cfg, "volume_sensor", "")),
            "recorder_reconcile_auto": (
                0 if sdict.get("recorder_reconcile_auto") == 0 else 1),
            "alerts": alerts,
            "training": training,
            # When the last learning period completed (UTC→local). After activation
            # this is the go-live time; while 'labelling' it's when learning ended.
            "last_completed": _fmt_local_ts(
                (training or {}).get("completed_at"), _home_tz),
            # When the per-home rule reference was last frozen (activation/retrain).
            "calibration": {
                "locked_at": _fmt_local_ts(cal_meta["locked_at"], _home_tz),
                "source": cal_meta["source"],
                "fit_count": cal_meta["fit_count"],
            } if cal_meta else None,
            # Phase 2.4 artifact-detector calibration lock status (Dev Tools).
            "artifact_calibration": {
                "locked_at": _fmt_local_ts(art_meta["locked_at"], _home_tz),
                "source": art_meta["source"],
                "count": art_meta["count"],
                "detectors": art_meta["detectors"],
            } if art_meta else None,
            # P6 detector self-validation against HA history (Dev Tools, diagnostic).
            "detector_validation": _localize_validation(dv, _home_tz) if dv else None,
            "device_entities": entities_by_circuit.get(c, []),
            "active_exclusion": _row["exclusion"],
            "schedule": dict(_row["schedule"]) if _row["schedule"] else {},
            # Sparkline size tiers fitted to this circuit (Dev Tools, read-only).
            "tier_status": ({**_row["tier_status"],
                             "checked_at": _fmt_local_ts(
                                 _row["tier_status"]["checked_at"], _home_tz),
                             "window_start": _fmt_local_ts(
                                 _row["tier_status"]["window_start"], _home_tz)}
                            if _row["tier_status"] else None),
        })

    from ..fixtures import (CIRCUIT_TYPES, CIRCUIT_TYPE_LABELS, CIRCUIT_TYPE_HELP,
                            VALVE_TYPES, VALVE_TYPE_LABELS, VALVE_TYPE_HELP)
    # Phase 6b: derived pump-failure floor hint (one-tap apply). Shown only
    # for pump homes with nightly data; never auto-applied.
    def _tail_db():
        """The page's remaining reads in one DB-thread callable."""
        pump_floor = {"hint": None, "current": None}
        try:
            if pump_mode_effective_cached(orch.db, "circuit_1")["active"]:
                from ..pump_regime_detector import pump_floor_hint
                pump_floor["hint"] = pump_floor_hint(orch.db)
                row = orch.db.execute(
                    "SELECT pump_low_pressure_alert_psi FROM sensitivity_config "
                    "WHERE pump_low_pressure_alert_psi IS NOT NULL LIMIT 1"
                ).fetchone()
                pump_floor["current"] = row[0] if row else None
        except Exception as e:
            # Best-effort: this card can be missing, the page cannot 500.
            # Logged rather than passed — a bare pass hid real breakage.
            log.warning("settings: %s unavailable (%s)", "pump-floor hint", e)
        # Supply-pressure regime summary for the Recalibration card
        # (best-effort).
        supply_regime_ctx = {"exists": False}
        try:
            from ..supply_regime import (get_current_regime,
                                         regime_labels_needed)
            _cur = get_current_regime(orch.db)
            if _cur is not None:
                _primary = (orch._cfg.circuits[0].circuit
                            if orch._cfg.circuits else None)
                supply_regime_ctx = {
                    "exists": True,
                    "center_psi": round(_cur["center_psi"]),
                    # unit 2.32 — started_at is a UTC instant (local midnight);
                    # [:10] happens to agree west of UTC and is a day early
                    # east of it. Convert properly instead of relying on that.
                    "since": _local_day_of(_cur["started_at"]),
                    "labels_needed": (regime_labels_needed(orch.db, _primary,
                                                           _cur)
                                      if _primary else ""),
                }
        except Exception as e:
            # Best-effort: this card can be missing, the page cannot 500.
            # Logged rather than passed — a bare pass hid real breakage.
            log.warning("settings: %s unavailable (%s)", "supply-regime summary", e)
        # Per-circuit reference-set status for the Dev Tools card, including
        # any open health alerts the confirm dialog must name.
        benchmark_status = {}
        try:
            from ..learning_loop import (benchmark_ids_for_circuit,
                                         count_human_pool_labels,
                                         open_health_alerts_for)
            from ..referee_benchmark import PIN_MIN_HUMAN_LABELS
            for _c in orch._cfg.circuits:
                _ref = benchmark_ids_for_circuit(orch.db, _c.circuit)
                benchmark_status[_c.circuit] = {
                    "hash": _ref["source_hash"], "n": len(_ref["ids"]),
                    "source": _ref["source"],
                    # unit 2.32 — ``pinned_at`` is datetime.now(UTC).isoformat();
                    # slicing [:10] showed the UTC date as if it were the
                    # calendar date, so anything pinned 18:00-23:59 Denver
                    # displayed as TOMORROW. local_day_bounds_utc's sibling
                    # local_day_of is the DST-correct converter.
                    "pinned_at": _local_day_of(_ref["pinned_at"]),
                    "pending": _ref["pending"],
                    "human_labels": count_human_pool_labels(orch.db, _c.circuit),
                    "threshold": PIN_MIN_HUMAN_LABELS,
                    "open_alerts": sorted({a["fixture_type"] for a in
                                           open_health_alerts_for(orch.db, _c.circuit)}),
                }
        except Exception as e:
            # Best-effort: this card can be missing, the page cannot 500.
            # Logged rather than passed — a bare pass hid real breakage.
            log.warning("settings: %s unavailable (%s)", "benchmark status", e)
        # Duplicated spans per circuit for the Dev Tools card.
        overlap_repair = {}
        try:
            from ..overlap_guard import summarize_overlap_groups
            from ..reprocess import _SPLIT_LOOKBACK_H
            for _c in orch._cfg.circuits:
                _og = sorted((g for g in summarize_overlap_groups(
                                  orch.db, _c.circuit, retention_hours=_SPLIT_LOOKBACK_H)
                              if g["state"] != "resolved"),
                             key=lambda g: g["span_start"], reverse=True)
                overlap_repair[_c.circuit] = {
                    "groups": _og,
                    "litres": round(sum(g["excess_l"] for g in _og), 1),
                    "rebuildable": sum(1 for g in _og if g["within_retention"]),
                }
        except Exception as e:
            # Best-effort: this card can be missing, the page cannot 500.
            # Logged rather than passed — a bare pass hid real breakage.
            log.warning("settings: %s unavailable (%s)", "overlap repair", e)
        return (pump_floor, supply_regime_ctx,
                dict(get_home_profile(orch.db) or {}),
                get_data_retention(orch.db), benchmark_status, overlap_repair)

    (pump_floor, supply_regime_ctx, _profile, _retention,
     benchmark_status, overlap_repair) = await run_db(_tail_db)

    return _tmpl(request).TemplateResponse("settings.html", {
        "request": request,
        "dev_tools": DEV_TOOLS,
        "benchmark_status": benchmark_status,
        "overlap_repair": overlap_repair,
        "fixture_checklist": _fixture_checklist_rows(_profile, circuits),
        "pickers": pickers,
        "hum_hold_entity": HOLD_ENTITY,
        "hum_blueprint_url": BLUEPRINT_URL,
        "notify_saved": _split_csv(_profile.get("mobile_notify_targets") or ""),
        "presence_saved": _split_csv(_profile.get("ha_presence_entities") or ""),
        # Blank fields mean "automatic for the entity kind"; show only custom values.
        "presence_custom": (
            (_profile.get("ha_away_state") or "not_home",
             _profile.get("ha_home_state") or "home")
            != _auto_presence_states(_split_csv(_profile.get("ha_presence_entities") or ""))),
        "pump_floor": pump_floor,
        "supply_regime": supply_regime_ctx,
        "profile": _profile,
        "circuits": circuits,
        "general_entities": entities_by_circuit.get("general", []),
        "presets": SENSITIVITY_PRESETS,
        "retention": _retention,
        "circuit_types": CIRCUIT_TYPES,
        "circuit_type_labels": CIRCUIT_TYPE_LABELS,
        "circuit_type_help": CIRCUIT_TYPE_HELP,
        "valve_types": VALVE_TYPES,
        "valve_type_labels": VALVE_TYPE_LABELS,
        "valve_type_help": VALVE_TYPE_HELP,
        "zone_only_alert_types": ZONE_ONLY_ALERT_TYPES,
        "page": "settings",
    })


def _fixture_checklist_rows(profile: dict, circuits: list) -> list:
    """The Fixtures & Softener checklist, from the profile row already read for
    the page. Irrigation is listed only when a zone circuit exists; the water
    softener row mirrors ``has_water_softener`` and cannot be ticked here until
    its regeneration time is set (the softener card owns that)."""
    from ..event_rules import parse_hhmm_to_minutes
    from ..fixtures import (CHECKLIST_FIXTURE_TYPES, FIXTURE_TYPE_LABELS,
                            OPTIONAL_FIXTURE_TYPES, resolve_fixture_presence)
    presence = resolve_fixture_presence(profile.get("fixture_presence"),
                                        profile.get("has_water_softener"))
    has_zone = any(c.get("circuit_type") == "zone" for c in circuits)
    rows = []
    for t in CHECKLIST_FIXTURE_TYPES:
        if t == "irrigation_zone" and not has_zone:
            continue
        reason = None
        if (t == "water_softener" and not presence[t]
                and parse_hhmm_to_minutes(profile.get("softener_regen_start")
                                          or "") is None):
            reason = "set its regeneration time above first"
        rows.append({"type": t, "label": FIXTURE_TYPE_LABELS[t],
                     "present": presence[t],
                     "optional": t in OPTIONAL_FIXTURE_TYPES,
                     "disabled_reason": reason})
    return rows


# ── Home profile ───────────────────────────────────────────────────────────
@router.post("/profile/update")
async def profile_update(request: Request):
    form = await request.form()
    orch = _orch(request)

    # Bounds match the setup wizard's home-details form (see setup.py).
    # Out-of-range values fall back to the listed default instead of
    # poisoning the DB; build_year is Optional[int] so a blank field
    # stays None.
    build_year_raw = form.get("build_year", "").strip()
    if build_year_raw:
        build_year = coerce_int(build_year_raw, lo=1800, hi=2100, default=0) or None
    else:
        build_year = None


    # Supply type: invalid submissions fall back to the EXISTING stored value,
    # never to 'mains' — a failed validation must not silently downgrade a
    # 'well' home (which would shift calibration-day suggestions as a side
    # effect). Provenance (supply_type_set_at) is stamped ONLY when the value
    # actually changes: settings forms re-post every field on save, and an
    # unchanged pre-feature answer must not launder into post-feature consent
    # for the pump-alert arming rule.
    prev = await run_db(get_home_profile, orch.db)
    prev_supply = ((prev["supply_type"] if prev else None) or "mains")
    supply_type = form.get("supply_type", prev_supply)
    if supply_type not in SUPPLY_TYPES:
        supply_type = prev_supply

    pump_fields: dict = {}
    if supply_type != prev_supply:
        from datetime import datetime as _dt, timezone as _tzinfo
        pump_fields["supply_type_set_at"] = _dt.now(_tzinfo.utc).isoformat()
        if prev_supply in PUMP_SUPPLY_TYPES and supply_type not in PUMP_SUPPLY_TYPES:
            # Leaving the pump world: a confirmed banner must not keep pump
            # mode welded on via the auto path, and a later re-answer must not
            # instantly re-arm the pump alert from a stale stamp.
            pump_fields["pump_mode_ack"] = None
            pump_fields["pump_alert_armed_at"] = None

    await run_db(
        update_home_profile,
        orch.db,
        bathrooms_full=coerce_int(form.get("bathrooms_full"), lo=0, hi=20, default=1),
        bathrooms_half=coerce_int(form.get("bathrooms_half"), lo=0, hi=20, default=0),
        sqft=coerce_int(form.get("sqft"),                     lo=0, hi=100000, default=0),
        floors=coerce_int(form.get("floors"),                 lo=1, hi=10, default=1),
        occupants=coerce_int(form.get("occupants"),           lo=1, hi=30, default=2),
        build_year=build_year,
        supply_type=supply_type,
        # Unchecked checkboxes are absent from the form body — absence = off.
        epa_flush_cap_enabled=1 if form.get("epa_flush_cap_enabled") else 0,
        setup_complete=1,
        **pump_fields,
    )
    if supply_type != prev_supply:
        invalidate_pump_mode_cache()
        if getattr(orch, "event_detector", None):
            try:
                await orch.event_detector.update_thresholds()
            except Exception as e:
                log.warning("supply change: detector threshold reload failed "
                            "(non-fatal): %s", e)
    return ingress_redirect(request, "/settings#profile")


# ── Pump-failure alert floor — one-tap hint apply ──────────────────────────
@router.post("/pump-floor/apply")
async def pump_floor_apply(request: Request):
    """Apply the derived pump-failure floor (quiet-window cut-in − 5 PSI) to
    every circuit. Writing a value also satisfies the arming rule's
    'explicit user-set floor' clause. Never applied automatically."""
    orch = _orch(request)
    from ..pump_regime_detector import pump_floor_hint
    hint = await run_db(pump_floor_hint, orch.db)
    if hint is None:
        return ingress_redirect(request, "/settings#profile")
    # Every circuit's write in one DB-thread callable.
    await run_db(lambda: [
        upsert_sensitivity_config(orch.db, c.circuit,
                                  pump_low_pressure_alert_psi=hint)
        for c in orch._cfg.circuits])
    if getattr(orch, "event_detector", None):
        try:
            await orch.event_detector.update_thresholds()
        except Exception as e:
            log.warning("pump-floor apply: threshold reload failed "
                        "(non-fatal): %s", e)
    log.info("pump-failure alert floor applied from hint: %.1f PSI", hint)
    return ingress_redirect(request, "/settings#profile")


# ── Pump-regime detection banner (pump plan Phase 3) ───────────────────────
@router.post("/pump-banner/confirm")
async def pump_banner_confirm(request: Request):
    """User confirmed the detected booster pump. This is the ONLY auto-path
    into pump mode (banner+confirm): sets supply_type='city_pump', stamps
    answer provenance (a banner-Yes is an explicit post-feature answer — the
    alert arming rule may trust it), and records the ack."""
    orch = _orch(request)
    from datetime import datetime as _dt, timezone as _tzinfo
    await run_db(
        update_home_profile,
        orch.db,
        supply_type="city_pump",
        supply_type_set_at=_dt.now(_tzinfo.utc).isoformat(),
        pump_mode_ack="confirmed",
    )
    invalidate_pump_mode_cache()
    # Flip the live detector's oscillation gate immediately too.
    if getattr(orch, "event_detector", None):
        try:
            await orch.event_detector.update_thresholds()
        except Exception as e:
            log.warning("pump banner: detector threshold reload failed "
                        "(non-fatal): %s", e)
    log.info("pump banner: user CONFIRMED booster pump — supply_type set to "
             "city_pump, pump mode active")
    return ingress_redirect(request, "/settings#profile")


@router.post("/pump-banner/dismiss")
async def pump_banner_dismiss(request: Request):
    """User dismissed the detection banner. Nothing activates; the dismissal
    night rides inside the ack value ('dismissed:<date>') so the recurring
    re-banner (>=30 evaluated nights of continued detection) has an anchor
    without a schema change."""
    orch = _orch(request)
    from datetime import datetime as _dt, timezone as _tzinfo
    today = _dt.now(_tzinfo.utc).date().isoformat()
    await run_db(update_home_profile, orch.db, pump_mode_ack=f"dismissed:{today}")
    log.info("pump banner: dismissed (re-banner only if detection persists "
             "30+ evaluated nights)")
    return ingress_redirect(request, "/settings#profile")


@router.post("/leak-banner/dismiss")
async def leak_banner_dismiss(request: Request):
    """User acknowledged the leak-watch reading. Stamps the night being shown
    so THAT reading (and older ones) stay hidden; a later night carrying a
    fresh estimate re-shows the tile. Per-reading, not per-feature — one click
    must never be able to silence a leak that is still being measured.

    Nothing about detection, alerting or the nightly estimate changes: the HA
    alert path (evaluate_leak_alert) is untouched by this.
    """
    orch = _orch(request)
    nights = await run_db(get_pump_regime_nights, orch.db, limit=14)
    latest = next((n for n in nights if n.get("est_leak_lpd")), None)
    if latest is None:
        return ingress_redirect(request, "/")
    await run_db(update_home_profile, orch.db,
                 leak_watch_ack=f"dismissed:{latest['night_date']}")
    log.info("leak-watch banner: dismissed through night %s (a newer estimate "
             "re-shows it)", latest["night_date"])
    return ingress_redirect(request, "/")


# ── Supply-pressure regime banner ──────────────────────────────────────────
@router.post("/supply-banner/confirm")
async def supply_banner_confirm(request: Request):
    """User confirmed the detected supply-pressure regime: stamp the ack and
    kick off the per-regime rule recalibration job (fit on the new regime's
    events + reclassify since the shift)."""
    orch = _orch(request)
    from datetime import datetime as _dt, timezone as _tzinfo
    from ..supply_regime import get_current_regime

    def _confirm():
        # Read the current regime and stamp it in ONE callable — the id must
        # not be read in one hop and written in another.
        cur = get_current_regime(orch.db)
        if cur is None:
            return None
        orch.db.execute(
            "UPDATE supply_regime SET confirmed_at = ? WHERE id = ?",
            (_dt.now(_tzinfo.utc).isoformat(), cur["id"]))
        orch.db.commit()
        return cur

    current = await run_db(_confirm)
    if current is None:
        return ingress_redirect(request, "/")
    log.info("supply banner: regime %s CONFIRMED — starting regime "
             "recalibration", current["id"])
    from .training import start_regime_recalibration
    await start_regime_recalibration(orch)
    return ingress_redirect(request, "/")


@router.post("/supply-banner/dismiss")
async def supply_banner_dismiss(request: Request):
    """User dismissed the supply-shift banner. Nothing recalibrates; the
    regime row keeps the dismissal so the banner stays hidden."""
    orch = _orch(request)
    from datetime import datetime as _dt, timezone as _tzinfo
    from ..supply_regime import get_current_regime

    def _dismiss():
        # Read + stamp + commit in one callable.
        cur = get_current_regime(orch.db)
        if cur is None:
            return None
        orch.db.execute(
            "UPDATE supply_regime SET dismissed_at = ? WHERE id = ?",
            (_dt.now(_tzinfo.utc).isoformat(), cur["id"]))
        orch.db.commit()
        return cur

    current = await run_db(_dismiss)
    if current is not None:
        log.info("supply banner: regime %s dismissed", current["id"])
    return ingress_redirect(request, "/")


@router.post("/recalibrate-regime/{circuit}")
async def recalibrate_regime(circuit: str, request: Request):
    """Re-fit THIS circuit's rule bands on the CURRENT supply regime's events
    + reclassify since the shift. Admin action from the circuit's Settings
    calibration card; the dashboard supply banner's Confirm runs the same job
    for every circuit."""
    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    if orch._cfg.get_circuit(circuit) is None:
        return unknown_circuit(circuit)
    from .training import start_regime_recalibration
    started = await start_regime_recalibration(orch, circuits=[circuit])
    if not started:
        return JSONResponse(
            {"error": "No supply regime recorded yet — the tracker needs a "
                      "few days of pressure history first."}, status_code=400)
    return ingress_redirect(request, "/settings#sett-advanced")


@router.post("/reseed-clusters/{circuit}")
async def reseed_clusters(circuit: str, request: Request):
    """Rebuild the circuit's cluster space from pump-era events in the
    pressure-blind feature space. The recovery path for the cluster death spiral
    (live matching stops → the startup replay pool drains → 'no_centers'
    forever), which rebuild_from_db cannot recover. Windowed to the pinned
    pump-era anchor. Best run with a few weeks of post-repair events — the pool
    size is reported so a thin pool is visible, not silent."""
    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    if orch.training_manager is None:
        return JSONResponse({"error": "training manager not running"},
                            status_code=503)
    from ..supply_regime import pump_era_start
    anchor = await run_db(pump_era_start, orch.db)
    if not anchor:
        return JSONResponse(
            {"error": "No pump era recorded for this home — the re-seed "
                      "exists to recover from a supply change; without one, "
                      "the normal cluster path is already correct."},
            status_code=400)
    result = await orch.training_manager.reseed_clusters_for_regime(
        circuit, anchor)
    if "error" in result:
        return JSONResponse(result, status_code=503)
    log.info("[%s] cluster re-seed via Settings: %s", circuit, result)
    return ingress_redirect(request, "/settings#sett-advanced")


# ── Sensitivity ────────────────────────────────────────────────────────────
@router.post("/sensitivity/{circuit}/update")
async def sensitivity_update(circuit: str, request: Request):
    circuit = resolve_circuit(circuit)
    form = await request.form()
    orch = _orch(request)

    mode = form.get("mode", "simple")
    level = form.get("simple_level", "medium")
    preset = SENSITIVITY_PRESETS.get(level, SENSITIVITY_PRESETS["medium"])

    if mode == "simple":
        await run_db(
            upsert_sensitivity_config,
            orch.db, circuit,
            mode=mode,
            simple_level=level,
            **preset,
        )
    else:
        # Advanced — read individual fields
        await run_db(
            upsert_sensitivity_config,
            orch.db, circuit,
            mode=mode,
            simple_level="custom",
            # Bounds are the ones the FORM ITSELF declares (min/max on each
            # <input> in settings.html). They must be re-checked here: the HTML
            # attributes are client-side only, a crafted POST bypasses every one
            # of them, and these values authorise an automatic valve close. A
            # bare float()/int() also raises on non-numeric input, turning a typo
            # into a 500 rather than a rejected field. Out-of-range falls back to
            # the preset, matching coerce_int's contract.
            pressure_drop_event_psi=coerce_float(
                form.get("pressure_drop_event_psi"), lo=0.5, hi=10.0,
                default=preset["pressure_drop_event_psi"]),
            min_event_duration_seconds=coerce_float(
                form.get("min_event_duration_seconds"), lo=1.0, hi=30.0,
                default=preset["min_event_duration_seconds"]),
            flow_tolerance_pct=coerce_float(
                form.get("flow_tolerance_pct"), lo=5.0, hi=80.0,
                default=preset["flow_tolerance_pct"]),
            # The three below have NO <input> in settings.html — they are
            # reachable only by a hand-crafted POST. Bounds are derived from the
            # low/medium/high presets with headroom, and are documented here
            # because there is no form to read them off.
            duration_tolerance_pct=coerce_float(          # presets 15 / 30 / 50
                form.get("duration_tolerance_pct"), lo=1.0, hi=100.0,
                default=preset["duration_tolerance_pct"]),
            schedule_window_minutes=coerce_float(         # presets 5 / 15 / 30
                form.get("schedule_window_minutes"), lo=1.0, hi=240.0,
                default=preset["schedule_window_minutes"]),
            sustained_alert_minutes=coerce_float(
                form.get("sustained_alert_minutes"), lo=1.0, hi=60.0,
                default=preset["sustained_alert_minutes"]),
            # lo=0 deliberately: whether a stored 0 means "never auto-close" or
            # "fall back to the default" is an open decision (the `or 2` in
            # feature_extractor makes 0 behave as 2 today). This unit only
            # guarantees the form cannot 500 or store nonsense; it does not
            # settle that meaning.
        )

    # Refresh event detector thresholds
    if orch.event_detector:
        await orch.event_detector.update_thresholds()

    return ingress_redirect(request, f"/settings#circuit-{circuit}")


# ── Anomaly response (Phase 2.3) ───────────────────────────────────────────
_ANOMALY_RESPONSE_LEVELS = {"off", "notify", "notify_shutoff_severe", "shutoff_any"}


@router.post("/anomaly/{circuit}/update")
async def anomaly_update(circuit: str, request: Request):
    circuit = resolve_circuit(circuit)
    form = await request.form()
    orch = _orch(request)

    level = form.get("anomaly_response", "notify")
    if level not in _ANOMALY_RESPONSE_LEVELS:
        level = "notify"
    await run_db(upsert_sensitivity_config, orch.db, circuit, anomaly_response=level)
    return ingress_redirect(request, f"/settings#circuit-{circuit}")


@router.post("/reconcile/{circuit}/update")
async def reconcile_update(circuit: str, request: Request):
    """Phase 3 §2 — per-circuit recorder reconciliation mode. Checkbox present ⇒
    auto-correct; absent ⇒ flag-only (record divergences, don't change volumes)."""
    circuit = resolve_circuit(circuit)
    form = await request.form()
    orch = _orch(request)

    auto = 1 if form.get("recorder_reconcile_auto") == "on" else 0
    await run_db(upsert_sensitivity_config, orch.db, circuit, recorder_reconcile_auto=auto)
    return ingress_redirect(request, f"/settings#circuit-{circuit}")


# ── Recalibration ──────────────────────────────────────────────────────────
@router.post("/recalibrate/{circuit}")
async def recalibrate(circuit: str, request: Request):
    circuit = resolve_circuit(circuit)
    form = await request.form()
    orch = _orch(request)

    fixtures_changed = form.get("fixtures_changed") == "yes"
    occupants_changed = form.get("occupants_changed") == "yes"
    # 1..365 days — anything outside that range almost certainly a typo
    # or stale form; default-back rather than persist an absurd window.
    calibration_days = coerce_int(
        form.get("calibration_days"), lo=1, hi=365, default=14,
    )

    if not orch.training_manager:
        return JSONResponse(
            {"error": "System still starting up — try again in a moment"},
            status_code=503,
        )

    kind = "full" if fixtures_changed else "partial"
    if fixtures_changed:
        # Full recalibration — wipe events and restart from scratch
        await orch.training_manager.trigger_full_recalibration(
            circuit, calibration_days)
    else:
        # Partial — keep fixture signatures, reset behavioural patterns
        await orch.training_manager.trigger_partial_recalibration(circuit)
        if occupants_changed:
            # Household composition changed — reset to idle so
            # start_calibration can proceed, then begin a new run
            await run_db(upsert_training_state, orch.db,
                         circuit, state="idle", events_collected=0)
            await orch.training_manager.start_calibration(
                circuit, calibration_days)

    # §2.4 — confirm the (fast) recalibration trigger; the slow re-lock at the next
    # activation is tracked separately by _fit_and_lock.
    job = await run_db(start_job, orch.db, "recalibration", circuit, "Recalibration…")
    await run_db(finish_job, orch.db, job, "done",
                 f"{circuit}: {kind} recalibration started — new learning period")
    return ingress_redirect(request, f"/settings#circuit-{circuit}")


@router.post("/retrain/{circuit}")
@router.post("/dev/retrain/{circuit}")
async def dev_retrain(circuit: str, request: Request):
    """Instant rule-calibration re-fit + re-lock against the CURRENT labels
    (no new learning period), reusing the shared activation fit+freeze path
    (so the sanity gate still applies). Plain form POST → back to the
    circuit's Learning tab; the reloaded page shows the updated 'Locked …'
    status. The per-type fit/fallback is surfaced via the HA 'calibration
    locked' notification + log (kept off the JS path so a stale app.js can't
    break the button)."""
    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    if orch.training_manager:
        await orch.training_manager.retrain(circuit)
    return ingress_redirect(request, f"/settings#circuit-{circuit}/learning")


@router.post("/retrain-model/{circuit}")
@router.post("/dev/retrain-model/{circuit}")
async def dev_retrain_model(circuit: str, request: Request):
    """Run the learned-model retrain now instead of at the
    weekly pass (10:00 UTC, once per ISO week). Deliberately the same call the
    scheduler makes — same pool, referee and scoped invalidation — so the
    button cannot drift from the job; it forces a DECISION, not a swap: if the
    challenger is no better, the referee keeps the incumbent and the job
    message says so. Leaves the weekly schedule alone. Plain form POST →
    redirect (off the JS path, like ``dev_retrain``); outcome via the jobs table."""
    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    back = f"/settings#circuit-{circuit}/learning"
    if orch.learning is None:
        return ingress_redirect(request, back)
    try:
        # retrain_circuit owns the job record now, so the weekly pass surfaces
        # its verdict the same way this button does. Nothing to write here.
        await orch.learning.retrain_circuit(circuit, "on-demand (Settings)")
    except Exception:                                       # noqa: BLE001
        # Already recorded as a failed job; a broken retrain must not cost the
        # page — the kNN ladder keeps serving either way.
        log.exception("[%s] on-demand retrain failed", circuit)
    return ingress_redirect(request, back)


@router.post("/rollback-model/{circuit}")
@router.post("/dev/rollback-model/{circuit}")
async def dev_rollback_model(circuit: str, request: Request):
    """Put the PREVIOUS learned model back into service.

    The counterpart of "Re-fit now": if a swap turns out badly, this restores
    the retained artifact, re-derives the verdicts the restored model would
    answer differently, and records the action in the decision ledger. Plain
    form POST → redirect, outcome as a toast via the jobs table."""
    from .. import tinymodel as tm
    from ..learning_loop import rollback_serving_model

    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    job = await run_db(start_job, orch.db, "tinymodel_rollback", circuit,
                       "Restoring the previous learned model…")
    try:
        async with get_write_lock():
            res = await run_db(rollback_serving_model, orch.db, circuit,
                               str(DATA_DIR))
        tm.invalidate_cache(circuit)
        if res.get("status") == "rolled_back":
            msg = (f"{circuit}: previous model restored ({res.get('model_hash')}); "
                   f"{res.get('invalidated', 0)} verdict(s) queued for re-check")
        else:
            msg = f"{circuit}: nothing to roll back — no previous model is retained"
        await run_db(finish_job, orch.db, job, "done", msg)
    except Exception as e:                                  # noqa: BLE001
        log.exception("[%s] model rollback failed", circuit)
        await run_db(finish_job, orch.db, job, "error",
                     f"{circuit}: rollback failed — {e}")
    return ingress_redirect(request, f"/settings#circuit-{circuit}/learning")


@router.post("/dev/pin-referee-benchmark/{circuit}")
async def dev_pin_referee_benchmark(circuit: str, request: Request):
    """DEV/testing only — pin (or re-pin) the referee's reference set from the
    circuit's own labels, the way the weekly pass does it automatically once a
    home has enough labels. Over an active set the result is PENDING
    until the next change-over. Exempt from the health-alert gate — the
    confirm dialog names any open alert so the operator decides with eyes
    open. Outcome as a toast via the jobs table; gated behind ``dev_tools``."""
    if not DEV_TOOLS:
        return dev_tools_disabled()
    from ..learning_loop import benchmark_ids_for_circuit, pin_benchmark_for_circuit

    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    job = await run_db(start_job, orch.db, "referee_benchmark_pin", circuit,
                       "Pinning the model's reference set…")
    try:
        async with get_write_lock():
            ref = await run_db(benchmark_ids_for_circuit, orch.db, circuit)
            trigger = "re-pin" if ref["ids"] else "pin"
            res = await run_db(pin_benchmark_for_circuit, orch.db, circuit,
                               trigger=trigger, source="auto",
                               reason="operator pressed the Dev Tools button")
        if res.get("status") == "pinned":
            msg = (f"{circuit}: reference set pinned — {res.get('requested_n')} events "
                   f"over {res.get('n_days')} days (hash {res.get('source_hash')})")
        elif res.get("status") == "pending":
            msg = (f"{circuit}: new reference set is waiting for the next change-over — "
                   f"{res.get('requested_n')} events (hash {res.get('source_hash')}); "
                   f"the current set keeps judging until then")
        else:
            msg = f"{circuit}: not pinned — {res.get('reason')}"
        await run_db(finish_job, orch.db, job, "done", msg)
    except Exception as e:                                  # noqa: BLE001
        log.exception("[%s] benchmark pin failed", circuit)
        await run_db(finish_job, orch.db, job, "error",
                     f"{circuit}: benchmark pin failed — {e}")
    return ingress_redirect(request, "/settings#sett-dev")


_OVERLAP_REBUILD_MAX_PER_PRESS = 10
_OVERLAP_REBUILD_BACKOFF_S: tuple = (1.0, 2.0, 4.0)


@router.post("/rebuild-overlaps/{circuit}")
@router.post("/dev/rebuild-overlaps/{circuit}")
async def dev_rebuild_overlaps(circuit: str, request: Request):
    """Rebuild duplicated spans from Home Assistant history (Water Use card).

    For every overlap group still counting water twice and still inside the
    recorder window, run the reprocess (probe-first: history must account for the
    water, and rows you labelled / classified / ignored are never deleted — they
    refuse the rebuild instead). Capped per press; a busy database is retried
    with the same backoff the label PATCH uses before the press stops. Older
    groups are reported, not touched. Toast via the jobs table."""
    import asyncio
    from datetime import datetime as _dt
    from ..overlap_guard import summarize_overlap_groups
    from ..reprocess import _SPLIT_LOOKBACK_H, reprocess_window

    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    job = await run_db(start_job, orch.db, "overlap_rebuild", circuit,
                       "Rebuilding duplicated spans…")
    try:
        groups = await run_db(summarize_overlap_groups, orch.db, circuit,
                              retention_hours=_SPLIT_LOOKBACK_H)
        pending = [g for g in groups if g["state"] != "resolved"]
        todo = sorted((g for g in pending if g["within_retention"]),
                      key=lambda g: g["span_start"], reverse=True)
        older = sum(1 for g in pending if not g["within_retention"])
        attempted = rebuilt = 0
        refused: dict = {}
        stopped_busy = False
        for g in todo[:_OVERLAP_REBUILD_MAX_PER_PRESS]:
            attempted += 1
            res = {}
            for i, delay in enumerate((0.0,) + _OVERLAP_REBUILD_BACKOFF_S):
                if delay:
                    await asyncio.sleep(delay)
                res = await reprocess_window(
                    orch, circuit, _dt.fromisoformat(g["span_start"]),
                    _dt.fromisoformat(g["span_end"])) or {}
                if not res.get("busy"):
                    break
            if res.get("busy"):
                stopped_busy = True
                break
            if res.get("refused"):
                refused[res["refused"]] = refused.get(res["refused"], 0) + 1
            else:
                rebuilt += 1
        parts = [f"{circuit}: rebuilt {rebuilt} of {attempted} duplicated span(s)"]
        if refused:
            parts.append("refused " + ", ".join(f"{k} ×{v}" for k, v in sorted(refused.items())))
        if len(todo) > attempted and not stopped_busy:
            parts.append(f"{len(todo) - attempted} more next press")
        if older:
            parts.append(f"{older} older than history, listed only")
        if stopped_busy:
            parts.append("stopped — database busy, try again shortly")
        await run_db(finish_job, orch.db, job, "done", "; ".join(parts))
    except Exception as e:                                  # noqa: BLE001
        log.exception("[%s] duplicated-span rebuild failed", circuit)
        await run_db(finish_job, orch.db, job, "error",
                     f"{circuit}: rebuild failed — {e}")
    return ingress_redirect(request, "/fixtures")


@router.post("/dev/import-referee-benchmark/{circuit}")
async def dev_import_referee_benchmark(circuit: str, request: Request):
    """DEV/testing only — load the referee's frozen benchmark for a circuit.

    The pinned benchmark JSON (``event_ids`` + ``benchmark_hash``, written by
    the eval harness) records when this household used water, so it lives
    outside the repo. Delete-then-insert for the circuit under the retrain's
    write lock; returns ``{circuit, source_hash, requested_n, inserted_n}``.
    Accepts pasted text, an uploaded file (multipart with ``_csrf``, like the
    Re-fit button) or a JSON body. Gated behind ``dev_tools``."""
    if not DEV_TOOLS:
        return dev_tools_disabled()
    import json as _json
    from ..learning_loop import import_referee_benchmark

    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    payload = None
    if "application/json" in request.headers.get("content-type", ""):
        try:
            payload = await request.json()
        except Exception:
            return JSONResponse({"error": "Body is not valid JSON"}, status_code=400)
    else:
        form = await request.form()
        upload = form.get("benchmark_file")
        raw = ""
        if upload is not None and getattr(upload, "filename", ""):
            raw = (await upload.read()).decode("utf-8", errors="replace")
        else:
            raw = str(form.get("benchmark_json") or "")
        if raw.strip():
            try:
                payload = _json.loads(raw)
            except ValueError:
                return JSONResponse({"error": "That is not valid JSON"},
                                    status_code=400)
    if not payload:
        return JSONResponse(
            {"error": "Paste the benchmark JSON or choose the file"},
            status_code=400)
    try:
        async with get_write_lock():
            result = await run_db(import_referee_benchmark, orch.db, circuit,
                                  payload)
    except ValueError as e:
        return JSONResponse({"error": str(e)}, status_code=400)
    except Exception as e:                                  # noqa: BLE001
        log.error("[%s] referee benchmark import failed: %s", circuit, e,
                  exc_info=True)
        return JSONResponse({"error": "Import failed — see addon log."},
                            status_code=500)
    return JSONResponse(result)


@router.post("/dev/validate-detectors/{circuit}")
async def dev_validate_detectors(circuit: str, request: Request):
    """DEV/testing only — run the detector self-validation (P6) against HA history on
    demand, WITHOUT re-freezing. Reconciles detected events vs the raw flow the addon
    re-scrapes from HA to confirm the phantom / cross-talk / dribble settings behave.
    Diagnostic only — writes no thresholds. Returns the report JSON. Gated behind
    ``dev_tools``."""
    if not DEV_TOOLS:
        return dev_tools_disabled()
    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    if orch.training_manager:
        # Persists a single latest-per-circuit report; the reloaded page renders it
        # (plain form POST → redirect, like dev_retrain — kept off the JS path).
        await orch.training_manager.validate_detectors(circuit)
    return ingress_redirect(request, "/settings#sett-dev")


@router.post("/fixture-checklist")
@router.post("/dev/fixture-checklist")
async def dev_fixture_checklist(request: Request):
    """Save which fixtures this home has (Settings → Fixtures & Softener). A type the home
    unticks is never named by the auto tiers and leaves the label pickers
    until ticked again; the user's own labels are never touched.

    An unticked box does not submit, so the form also sends ``listed`` for
    every row it showed. When an answer changed, one job per circuit is
    created HERE (so the reloaded page's first poll sees it running and the
    outcome toasts) and the work runs in the background: the stamp already
    differs, so a full pass re-derives every unlabelled event, then the cluster
    suggestions are redone the way the Water Use recompute does it."""
    from ..database import (recompute_all_user_label_suggestions,
                            resuggest_all_clusters, run_isolated_write,
                            set_fixture_presence)
    from ..reclassify import reclassify_all_events_from_signatures
    from ..task_registry import spawn
    from ..config import DB_PATH
    orch = _orch(request)
    form = await request.form()
    listed = form.getlist("listed")
    present = form.getlist("present")
    res = await run_db(set_fixture_presence, orch.db, listed, present)
    if res.get("note"):
        log.info("fixture checklist: %s", res["note"])
    if not res.get("changed"):
        return ingress_redirect(request, "/settings#fixtures")
    log.info("fixture checklist changed (%s) — re-deriving verdicts",
             ", ".join(sorted(res["changed"])))
    circuits = [c.circuit for c in orch._cfg.circuits]
    jobs = {}
    for c in circuits:
        jobs[c] = await run_db(start_job, orch.db, "fixture_checklist", c,
                               "Applying the fixture checklist…")

    settled: set = set()
    _late = ("could not re-check past events now — the hourly pass will "
             "finish applying the checklist")

    def _work(conn):
        for c in circuits:
            try:
                r = reclassify_all_events_from_signatures(conn, c)
                resuggest_all_clusters(conn, c)
                recompute_all_user_label_suggestions(conn, c)
                finish_job(conn, jobs[c], "done",
                           f"{c}: fixture checklist applied — "
                           f"{r.get('events_changed', 0)} verdict(s) changed")
            except Exception:                                   # noqa: BLE001
                log.exception("[%s] fixture checklist apply failed", c)
                finish_job(conn, jobs[c], "error", f"{c}: {_late}")
            settled.add(c)

    async def _run():
        try:
            await run_isolated_write(DB_PATH, _work)
        except Exception as e:                                  # noqa: BLE001
            # The private connection itself failed (typically "database is
            # locked" under a boot pass): no job may be left running forever.
            log.warning("fixture checklist apply failed: %s", e)
            for c in circuits:
                if c not in settled:
                    await run_db(finish_job, orch.db, jobs[c], "error",
                                 f"{c}: {_late}")

    spawn(_run(), name="fixture_checklist")
    return ingress_redirect(request, "/settings#fixtures")


@router.post("/reimport-range/{circuit}")
@router.post("/dev/reimport-range/{circuit}")
async def dev_reimport_range(circuit: str, request: Request):
    """Delete this circuit's purely-machine-derived events in a
    LOCAL date range and rebuild them from HA flow history. The bulk counterpart to
    the per-event Reprocess on the History modal (both share ``reprocess_window``);
    fixes a garbled/unclosed event that absorbed a whole day. User-labelled /
    classified / ignored events are preserved."""
    from datetime import datetime, timezone
    from ..reprocess import reprocess_window
    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    try:
        payload = await request.json()
    except Exception:
        payload = {}
    # The date inputs are LOCAL calendar days — span them in the home tz, then to
    # UTC so the window matches the user's day (and the stored UTC timestamps).
    tz = getattr(orch, "_ha_tz", timezone.utc) or timezone.utc
    try:
        from_dt = (datetime.fromisoformat((payload.get("range_start") or "") + "T00:00:00")
                   .replace(tzinfo=tz).astimezone(timezone.utc))
        to_dt = (datetime.fromisoformat((payload.get("range_end") or "") + "T23:59:59")
                 .replace(tzinfo=tz).astimezone(timezone.utc))
    except (TypeError, ValueError):
        return JSONResponse({"error": "Invalid date range"}, status_code=400)
    if to_dt < from_dt:
        return JSONResponse({"error": "End date is before start date"},
                            status_code=400)
    try:
        result = await reprocess_window(orch, circuit, from_dt, to_dt)
    except Exception as e:
        log.error("[%s] dev_reimport_range failed: %s", circuit, e, exc_info=True)
        return JSONResponse({"error": "Reprocess failed — see addon log."},
                            status_code=500)
    if result.get("busy"):
        return JSONResponse(
            {"error": "Another volume operation is running — try again shortly."},
            status_code=409)
    # Probe-first: the rebuild was refused before anything was deleted.
    # Shares the History modal's wording so both UIs explain a refusal identically.
    refused = result.get("refused")
    if refused:
        from .history import _REPROCESS_REFUSAL_TEXT
        return JSONResponse({"error": _REPROCESS_REFUSAL_TEXT.get(
            refused, "This range can't be rebuilt from Home Assistant history right "
                     "now. Nothing was changed.")}, status_code=409)
    return JSONResponse({"ok": True, **result})


@router.get("/recalibrate/{circuit}/suggest")
async def suggest_days(circuit: str, request: Request):
    """Return suggested calibration days based on home profile."""
    circuit = resolve_circuit(circuit)
    orch = _orch(request)

    profile = await run_db(get_home_profile, orch.db) or {}
    days, tier = compute_suggested_calibration_days(
        profile.get("bathrooms_full") or 1,
        profile.get("bathrooms_half") or 0,
        profile.get("floors") or 1,
        profile.get("occupants") or 2,
        profile.get("supply_type") or "mains",
    )
    return JSONResponse({"suggested_days": days, "tier": tier})


# ── Alert enable/disable ───────────────────────────────────────────────────
@router.post("/alert/{circuit}/{alert_id}/toggle")
async def alert_toggle(circuit: str, alert_id: str, request: Request):
    circuit = resolve_circuit(circuit)
    orch = _orch(request)
    if orch._cfg.get_circuit(circuit) is None:
        return unknown_circuit(circuit)
    # Alert ids are "<type>_<circuit>"; the row written must be this circuit's.
    if not alert_id.endswith("_" + circuit):
        return JSONResponse({"status": "error",
                             "message": f"{alert_id} does not belong to {circuit}"},
                            status_code=400)
    form = await request.form()
    enabled = form.get("enabled") == "true"
    await run_db(set_alert_enabled, orch.db, alert_id, enabled)
    return JSONResponse({"status": "updated", "enabled": enabled})


# Roles whose discovered entity_ids may be written via /settings/device-entity/update.
# Only ESPHome number.* entities — select.* support requires a separate endpoint.
# Keep in sync with _THRESHOLD_ROLES in device.py.
_SETTINGS_MUTABLE_ROLES: frozenset[str] = frozenset({
    "burst_threshold",
    "pressure_drop_threshold",
    "leak_pressure_threshold",
    "trickle_min_flow",
    "trickle_max_flow",
    "trickle_duration",
    "leak_test_duration_number",   # preferred name (firmware v3.6+)
    "leak_test_duration_sensor",   # compat alias — remove after one release
})


# ── Device entity updates (number entities on the ESP) ─────────────────────
@router.post("/device-entity/update")
async def device_entity_update(request: Request):
    """Update a number entity value on the ESP via HA.

    Only ESPHome number.* entities that belong to an explicitly mutable
    role are accepted.  input_number, select, and input_select are rejected.
    """
    form = await request.form()
    orch = _orch(request)
    entity_id = form.get("entity_id", "").strip()
    value = form.get("value", "").strip()
    domain = entity_id.split(".", 1)[0] if entity_id else ""

    if not entity_id or not value:
        return JSONResponse(
            {"status": "error", "message": "entity_id and value required"},
            status_code=400,
        )

    if domain != "number":
        # 400 not 403 — domain mismatch is input validation, not auth.
        return JSONResponse(
            {"status": "error",
             "message": "Only ESPHome number.* entities are accepted"},
            status_code=400,
        )

    # Build the allowlist from discovered entities in mutable roles only.
    from ..device_discovery import load_circuit_entities
    allowed: set[str] = set()
    for c in orch._cfg.circuits:
        ents = await run_db(load_circuit_entities, orch.db, c.circuit)
        allowed.update(v for k, v in ents.items() if k in _SETTINGS_MUTABLE_ROLES and v)

    if entity_id not in allowed:
        # 400 not 403 — entity_id failed enum validation against the
        # discovered allowlist. The request is well-formed; the value
        # is just not in the accepted set.
        return JSONResponse(
            {"status": "error", "message": "Entity not in allowed set for this device"},
            status_code=400,
        )

    native_step = form.get("native_step", "").strip()
    try:
        numeric = float(value)
        # Convert from display units back to internal units (L/min / PSI)
        # before sending to HA/ESP.
        _FLOW_KEYWORDS     = ("flow_threshold", "burst_threshold")
        _PRESSURE_KEYWORDS = ("pressure_threshold", "pressure_drop")
        if any(k in entity_id for k in _FLOW_KEYWORDS):
            from ..units import load_unit_context as _luc
            numeric = numeric / (await run_db(_luc, orch.db))["flow_factor"]
        elif any(k in entity_id for k in _PRESSURE_KEYWORDS):
            from ..units import load_unit_context as _luc
            numeric = numeric / (await run_db(_luc, orch.db))["pressure_factor"]
        # Round to the entity's native step to satisfy HA validation
        if native_step:
            try:
                ns = float(native_step)
                if ns > 0:
                    numeric = round(round(numeric / ns) * ns, 6)
            except ValueError:
                numeric = round(numeric, 4)
        else:
            numeric = round(numeric, 4)
        ok = await orch.ha.set_number(entity_id, numeric)
    except ValueError:
        return JSONResponse(
            {"status": "error", "message": f"Invalid number: {value}"},
            status_code=400,
        )

    # 502 on failure — an HA round-trip that failed is the documented 502 case
    # (_helpers.py), and the device router's fault-reset / trickle-reset /
    # button routes already answer that way. A 200 here told the settings page
    # the ESP had accepted a threshold it never received.
    return JSONResponse(
        {
            "status": "ok" if ok else "error",
            "entity_id": entity_id,
            "value": value,
            "message": "Updated." if ok
                       else f"Failed to update {entity_id}. Check the addon log.",
        },
        status_code=200 if ok else 502,
    )


# ── Data retention ─────────────────────────────────────────────────────────

@router.post("/retention/update")
async def retention_update(request: Request):
    orch = _orch(request)
    form = await request.form()

    # `coerce_int` with BOUNDS, not a bare int(): these are the numbers the
    # nightly pruner deletes by. data_pruner computes
    # `events_cutoff = now - events_retain_years * 365 days`, so a crafted POST
    # of 0 or a negative puts the cutoff at or after "now" and the next prune
    # deletes EVERY event row. The browser cannot send that — both are
    # `<input type="range" min="1" max="10">` — but the form's declared bounds
    # are client-side only. day_of_week is a 7-option <select>, so [0, 6].
    await run_db(
        update_data_retention,
        orch.db,
        events_retain_years=coerce_int(
            form.get("events_retain_years"), lo=1, hi=10, default=1),
        hourly_volume_retain_years=coerce_int(
            form.get("hourly_volume_retain_years"), lo=1, hi=10, default=2),
        enabled=1 if form.get("enabled") == "1" else 0,
    )
    return ingress_redirect(request, "/settings#retention")


@router.post("/auto-backup/update")
async def auto_backup_update(request: Request):
    """The weekly auto-backup card on the Backup page (its own form, so saving
    it can't touch the pruning settings and vice versa)."""
    orch = _orch(request)
    form = await request.form()
    await run_db(
        update_data_retention,
        orch.db,
        auto_backup_enabled=1 if form.get("auto_backup_enabled") == "1" else 0,
        auto_backup_path=(form.get("auto_backup_path")
                          or "/share/water_monitor_backups").strip(),
        auto_backup_day_of_week=coerce_int(
            form.get("auto_backup_day_of_week"), lo=0, hi=6, default=0),
    )
    return ingress_redirect(request, "/backup#auto-backup")


@router.post("/retention/prune-now")
async def retention_prune_now(request: Request):
    orch = _orch(request)
    if not orch.data_pruner:
        return JSONResponse({"ok": False, "error": "Pruner not available"}, status_code=503)
    # prune_now() runs synchronous SQLite DELETEs that can block for several
    # seconds on large tables. Run it on the single DB thread so the asyncio
    # event loop stays responsive.
    deleted = await run_db(orch.data_pruner.prune_now)
    return JSONResponse({"ok": True, "deleted": deleted})


@router.post("/reprocess/degraded-supply")
async def reprocess_degraded_supply(request: Request):
    """Re-apply current degraded-supply thresholds to every event with
    stored diagnostics. Used after the guard's gates are tuned so past
    verdicts (and the daily-volume totals derived from them) match the
    new policy without waiting for new traffic."""
    from ..feature_extractor import reprocess_degraded_supply_verdicts

    orch = _orch(request)
    summary = await run_db(reprocess_degraded_supply_verdicts, orch.db)
    log.info(
        "Degraded-supply reprocess: evaluated=%d flipped_to_degraded=%d "
        "flipped_to_clean=%d skipped_legacy=%d",
        summary["evaluated"], summary["flipped_to_degraded"],
        summary["flipped_to_clean"], summary["skipped_legacy"],
    )
    return JSONResponse({"ok": True, **summary})


# ── Re-run setup wizard ────────────────────────────────────────────────────
# Flips home_profile.setup_complete back to 0 so the setup wizard's
# state-mutating endpoints (guarded by _block_if_setup_complete()) accept
# POSTs again. The wizard's final step (/setup/home) sets it back to 1 on
# completion, re-locking the mutators. The route lives in the CSRF-covered
# settings router (only /setup/* is CSRF-exempted in main.py), so a stray
# cross-origin POST cannot trigger this.

@router.post("/setup/unlock")
async def setup_unlock(request: Request):
    from ..device_discovery import unmark_setup_complete
    orch = _orch(request)
    # Both flags: the wizard lock (_block_if_setup_complete → orch.setup_complete)
    # reads device_config.setup_complete; home_profile mirrors it for the UI.
    await run_db(update_home_profile, orch.db, setup_complete=0)
    await run_db(unmark_setup_complete, orch.db)
    log.warning("Setup wizard unlocked via Settings → Re-run Setup — /setup/* mutators are open until the wizard completes again")
    return ingress_redirect(request, "/setup")


# ── Away mode ──────────────────────────────────────────────────────────────

@router.post("/away-mode/toggle")
async def away_mode_toggle(request: Request):
    orch = _orch(request)
    form = await request.form()
    enabled = form.get("enabled") == "1"
    # Await the call so the database write completes before we redirect
    # back to /settings — otherwise the rendered page can show stale state.
    await orch.set_away_mode(enabled)
    return ingress_redirect(request, "/settings#away")


# ── Mobile notify targets ──────────────────────────────────────────────────

# Away/home values by entity kind, used when every picked entity is one kind.
_PRESENCE_STATES = {"person": ("not_home", "home"),
                    "device_tracker": ("not_home", "home"),
                    "input_boolean": ("on", "off"),
                    "alarm_control_panel": ("armed_away", "disarmed")}


async def _ha_pickers(orch) -> dict:
    """Notify services + presence entities from HA for the pickers.
    Best-effort and time-boxed: an empty list falls back to typing."""
    import asyncio
    out = {"notify": [], "presence": [],
           "humidifier": {"running": []}}
    if not getattr(orch, "ha", None):
        return out
    try:
        notify, states = await asyncio.wait_for(asyncio.gather(
            orch.ha.get_notify_services(), orch.ha.get_all_states()), timeout=4)
    except Exception as e:                                  # noqa: BLE001
        log.info("settings pickers unavailable (%s) — showing text fields", e)
        return out
    out["notify"] = [n for n in notify if n not in ("notify", "persistent_notification")]
    out["presence"] = sorted(
        ({"entity_id": s["entity_id"],
          "name": (s.get("attributes") or {}).get("friendly_name") or s["entity_id"]}
         for s in states
         if s.get("entity_id", "").split(".")[0] in ("person", "alarm_control_panel")),
        key=lambda e: e["entity_id"])
    from ..humidifier_guard import entity_choices
    out["humidifier"] = entity_choices(states, _own_entities(orch))
    return out


def _own_entities(orch) -> set:
    """The add-on's own device entities (valves, leak-test switches), which
    must never be offered as the humidifier's running sensor."""
    own = set()
    for c in getattr(getattr(orch, "_cfg", None), "circuits", None) or []:
        own.update(v for v in vars(c).values()
                   if isinstance(v, str) and "." in v)
    return own


def _split_csv(v: str) -> list:
    return [p.strip() for p in (v or "").split(",") if p.strip()]


def _auto_presence_states(entities: list) -> tuple:
    """Away/home values implied by the picked entities' kind."""
    kinds = {e.split(".")[0] for e in entities}
    if len(kinds) == 1:
        return _PRESENCE_STATES.get(kinds.pop(), ("not_home", "home"))
    return ("not_home", "home")


@router.post("/mobile-notify/update")
async def mobile_notify_update(request: Request):
    orch = _orch(request)
    form = await request.form()
    # Ticked phones + anything typed, de-duplicated in order.
    picked = form.getlist("notify_target") + _split_csv(form.get("mobile_notify_targets", ""))
    targets = ", ".join(dict.fromkeys(picked))
    # Write + commit in ONE DB-thread callable.

    def _save():
        orch.db.execute(
            "UPDATE home_profile SET mobile_notify_targets = ?, "
            "updated_at = datetime('now') WHERE id = 1",
            (targets,))
        orch.db.commit()

    await run_db(_save)
    return ingress_redirect(request, "/settings#notifications")


# ── HA Presence tracking ────────────────────────────────────────────────────

@router.post("/presence/update")
async def presence_update(request: Request):
    orch = _orch(request)
    form = await request.form()
    picked = form.getlist("presence_entity") + _split_csv(form.get("ha_presence_entities", ""))
    picked = list(dict.fromkeys(picked))
    entities = ", ".join(picked)
    away_state = form.get("ha_away_state", "").strip()
    home_state = form.get("ha_home_state", "").strip()
    # Blank values follow the entity kind when every pick is the same kind.
    default_away, default_home = _auto_presence_states(picked)
    away_state = away_state or default_away
    home_state = home_state or default_home
    # Write + commit in ONE DB-thread callable.

    def _save():
        orch.db.execute("""
            UPDATE home_profile
            SET ha_presence_entities = ?,
                ha_away_state        = ?,
                ha_home_state        = ?,
                updated_at = datetime('now')
            WHERE id = 1
        """, (entities, away_state, home_state))
        orch.db.commit()

    await run_db(_save)
    await orch.reload_presence_watcher()
    return ingress_redirect(request, "/settings#away")

# ── Display units ─────────────────────────────────────────────────────────────

@router.post("/units/update")
async def units_update(request: Request):
    from ..units import FLOW_OPTIONS, PRESSURE_OPTIONS
    orch = _orch(request)
    form = await request.form()
    flow_key     = form.get("flow_unit", "L/min")
    pressure_key = form.get("pressure_unit", "psi")
    # Validate against known keys
    if flow_key not in FLOW_OPTIONS:
        flow_key = "L/min"
    if pressure_key not in PRESSURE_OPTIONS:
        pressure_key = "psi"
    # Write + commit in ONE DB-thread callable.

    def _save():
        orch.db.execute(
            "UPDATE home_profile SET flow_unit=?, pressure_unit=? WHERE id=1",
            (flow_key, pressure_key),
        )
        orch.db.commit()

    await run_db(_save)
    from ..units import invalidate_unit_cache
    invalidate_unit_cache()
    return ingress_redirect(request, "/settings#units")


@router.post("/history-events/update")
async def history_events_update(request: Request):
    """Settings → History & Events — the two event-behavior toggles.

    Separate from /units/update on purpose: sharing that form's UPDATE means a
    toggles-only save clobbers the unit selection. Writes ONLY the toggle
    columns.
    """
    orch = _orch(request)
    form = await request.form()
    # One unified "Hide not-real-use events" toggle hides every volume-zeroing
    # verdict (phantom / cross-talk / dribble). Display-only — never affects
    # totals (their volume is zeroed at detection regardless of this flag). The
    # single checkbox drives BOTH legacy columns in lockstep so any reader stays
    # consistent and a legacy split state is normalised on save.
    hide_not_real = 1 if form.get("hide_pressure_artifact_events") == "1" else 0
    # Guarded auto-split (read fresh by the periodic maturity pass).
    auto_split = 1 if form.get("auto_split_enabled") == "1" else 0
    # Write + commit in ONE DB-thread callable.

    def _save():
        orch.db.execute(
            "UPDATE home_profile SET hide_pressure_artifact_events=?, "
            "hide_cross_talk_events=?, auto_split_enabled=? WHERE id=1",
            (hide_not_real, hide_not_real, auto_split),
        )
        orch.db.commit()

    await run_db(_save)
    return ingress_redirect(request, "/settings#history-events")


@router.post("/water-softener/update")
async def water_softener_update(request: Request):
    """Persist the opt-in water-softener config. The regen start time is
    REQUIRED when enabled (the session detector + leak-test blackout key on it),
    so an enabled-but-invalid submission is rejected rather than stored blank.
    The live path reads this profile FRESH per event, so the toggle takes effect
    on the next event with no restart."""
    from ..event_rules import (get_home_timezone, parse_hhmm_to_minutes,
                               softener_offset_to_store)
    orch = _orch(request)
    form = await request.form()
    enabled = form.get("has_water_softener") == "1"
    start = (form.get("softener_regen_start") or "").strip()
    circuit = (form.get("softener_circuit") or "").strip() or None
    follows_dst = form.get("softener_clock_follows_dst") == "1"
    if enabled and parse_hhmm_to_minutes(start) is None:
        return ingress_redirect(
            request, "/settings?msg=softener_time_required#fixtures")
    prev = await run_db(get_home_profile, orch.db)
    # Gallons per regen: blank = learn it; a bad figure keeps the saved one.
    raw_gal = (form.get("softener_gallons_per_regen") or "").strip()
    try:
        gal = float(raw_gal) if raw_gal else None
        if gal is not None and not 0 < gal <= 20000:
            raise ValueError(raw_gal)
    except ValueError:
        gal = prev["softener_gallons_per_regen"] if prev is not None else None
    await run_db(
        update_home_profile,
        orch.db,
        has_water_softener=1 if enabled else 0,
        softener_regen_start=start if enabled else None,
        softener_circuit=circuit if enabled else None,
        softener_clock_utc_offset_min=(
            softener_offset_to_store(prev, start, follows_dst, get_home_timezone())
            if enabled else None),
        softener_gallons_per_regen=gal if enabled else None,
    )
    return ingress_redirect(request, "/settings#fixtures")


@router.post("/humidifier/update")
async def humidifier_update(request: Request):
    """Whether leak tests post the hold sensor, and what says the humidifier
    is running. An entity of the wrong kind, or one of the add-on's own, is
    not stored."""
    from ..humidifier_guard import RUNNING_DOMAINS
    orch = _orch(request)
    form = await request.form()
    own = _own_entities(orch) | {HOLD_ENTITY}

    def _pick(key, domains):
        v = (form.get(key) or "").strip()
        return v if v and v.split(".", 1)[0] in domains and v not in own else None

    running = _pick("humidifier_running_entity", RUNNING_DOMAINS)
    try:
        watts = float(form.get("humidifier_running_w") or "")
        watts = watts if 0 < watts <= 5000 else None
    except ValueError:
        watts = None
    await run_db(
        update_home_profile, orch.db,
        humidifier_pause_for_tests=1 if form.get(
            "humidifier_pause_for_tests") == "1" else 0,
        humidifier_running_entity=running,
        humidifier_running_w=watts,
        humidifier_circuit=(form.get("humidifier_circuit") or "").strip() or None,
    )
    return ingress_redirect(request, "/settings#fixtures")


# ── Circuit display name rename ────────────────────────────────────────────

@router.post("/circuit/{circuit}/rename")
async def circuit_rename(circuit: str, request: Request):
    """Update the human-readable display name for a circuit."""
    circuit = resolve_circuit(circuit)
    form = await request.form()
    orch = _orch(request)

    # Validate circuit exists
    circuit_cfg = orch._cfg.get_circuit(circuit)
    if not circuit_cfg:
        return unknown_circuit(circuit)

    from ..circuit_compat import validate_display_name
    try:
        display_name = validate_display_name(form.get("display_name", ""))
    except ValueError as exc:
        return JSONResponse({"status": "error", "message": str(exc)}, status_code=400)

    await run_db(upsert_circuit_label, orch.db, circuit, display_name)
    await orch.reload_circuit_labels_async()

    return JSONResponse({"status": "renamed", "circuit": circuit, "display_name": display_name})


@router.post("/circuit/{circuit}/type")
async def circuit_type_update(circuit: str, request: Request):
    """Update the circuit_type for a circuit.

    Zone alert rows are seeded automatically when switching to 'zone'.
    They are never deleted when switching back to 'fixture' — the UI
    simply hides them via the zone_only_alert_types template filter.
    """
    circuit = resolve_circuit(circuit)
    orch = _orch(request)

    if not orch._cfg.get_circuit(circuit):
        return unknown_circuit(circuit)

    form = await request.form()
    from ..fixtures import (
        normalize_circuit_type, CIRCUIT_TYPES, zone_user_selectable_types,
    )

    raw_type = form.get("circuit_type", "").strip()
    circuit_type = normalize_circuit_type(raw_type)
    if circuit_type not in CIRCUIT_TYPES:
        return JSONResponse(
            {"status": "error",
             "message": f"Invalid circuit_type {raw_type!r}. Must be one of: {', '.join(sorted(CIRCUIT_TYPES))}"},
            status_code=400,
        )

    # Refuse the flip to 'zone' while confirmed fixtures of a non-zone type
    # (toilet, shower, …) are attached — otherwise a "zone" circuit carries
    # toilet fixtures. Only user-confirmed `fixtures.fixture_type` counts, not
    # clustering suggestions. Zone → fixture is always allowed (see docstring).
    if circuit_type == "zone":
        allowed_zone_types = set(zone_user_selectable_types())
        rows = await run_db(
            lambda: orch.db.execute(
                """SELECT f.id, f.fixture_type,
                          COALESCE(f.display_name, f.name) AS name
                   FROM fixture_clusters fc
                   JOIN fixtures f ON fc.fixture_id = f.id
                  WHERE fc.circuit = ?
                    AND f.fixture_type IS NOT NULL
                    AND f.fixture_type != ''""",
                (circuit,),
            ).fetchall())
        conflicts = [
            dict(r) for r in rows
            if r["fixture_type"] not in allowed_zone_types
        ]
        if conflicts:
            # Summarise per type so the message stays short when many
            # fixtures share a non-zone type (e.g. 4 toilets).
            from collections import Counter
            type_counts = Counter(c["fixture_type"] for c in conflicts)
            summary = ", ".join(
                f"{count}× {t}" if count > 1 else t
                for t, count in sorted(type_counts.items())
            )
            log.info(
                "[%s] zone-flip refused — %d non-zone fixture(s): %s",
                circuit, len(conflicts), summary,
            )
            return JSONResponse(
                {"status": "error",
                 "message": (
                     f"Cannot switch to zone — this circuit has "
                     f"{len(conflicts)} confirmed fixture(s) with "
                     f"non-zone types ({summary}). Reassign or delete "
                     f"them under Fixtures first."
                 ),
                 "conflicts": conflicts},
                status_code=409,  # 409 Conflict — request well-formed but state forbids
            )

    try:
        await run_db(set_circuit_type, orch.db, circuit, circuit_type)
    except Exception as exc:
        log.error("[%s] set_circuit_type failed: %s", circuit, exc)
        return JSONResponse({"status": "error", "message": str(exc)}, status_code=500)

    await orch.reload_circuit_profiles_async()
    log.info("[%s] circuit_type changed to %r", circuit, circuit_type)

    return JSONResponse({
        "status": "updated",
        "circuit": circuit,
        "circuit_type": circuit_type,
    })


@router.post("/circuit/{circuit}/winterized")
async def circuit_winterized_update(circuit: str, request: Request):
    """Mark a circuit drained for the season, or back in service.

    While set, the event detector, supply-regime sampling, the pump-regime
    nightly and leak tests all skip the circuit: its meter and transducer sit
    downstream of the shutoff and drain with it, so ~0 psi is EXPECTED, not a
    catastrophic pressure event. Clearing re-arms everything immediately and
    opens a short grace window so the refill itself does not alarm; setting
    has no grace by design — the operator sets it BEFORE draining, so there
    is nothing yet to suppress.
    """
    circuit = resolve_circuit(circuit)
    orch = _orch(request)

    if not orch._cfg.get_circuit(circuit):
        return unknown_circuit(circuit)

    form = await request.form()
    raw = str(form.get("winterized", "")).strip().lower()
    if raw not in ("0", "1", "true", "false", "on", "off"):
        return JSONResponse(
            {"status": "error",
             "message": f"Invalid winterized value {raw!r}"},
            status_code=400,
        )
    wanted = raw in ("1", "true", "on")

    current = await run_db(is_circuit_winterized, orch.db, circuit)
    if current == wanted:
        return JSONResponse({"status": "no_change", "circuit": circuit,
                             "winterized": wanted})

    await run_db(set_circuit_winterized, orch.db, circuit, wanted)
    # Re-arm / stand down the live detector without waiting for a restart.
    try:
        if orch.event_detector is not None:
            await orch.event_detector.update_thresholds()
        if not wanted:
            orch.note_winterize_cleared(circuit)
    except Exception as exc:      # noqa: BLE001 — the flag is already saved
        log.warning("[%s] winterized applied, live refresh failed: %s",
                    circuit, exc)

    log.info("[%s] winterized -> %s", circuit, wanted)
    return JSONResponse({"status": "updated", "circuit": circuit,
                         "winterized": wanted})


@router.post("/circuit/{circuit}/valve-type")
async def circuit_valve_type_update(circuit: str, request: Request):
    """Update the valve_type for a circuit (invalid input → 400).

    '3_port' disables the micro leak test for the circuit (see
    leak_test_scheduler._execute_test and _check_schedule); the schedule row
    is preserved so switching back to '2_port' resumes it unchanged. CSRF is
    middleware-driven on this router (see main.py), as for circuit_type.
    """
    circuit = resolve_circuit(circuit)
    orch = _orch(request)

    if not orch._cfg.get_circuit(circuit):
        return unknown_circuit(circuit)

    form = await request.form()
    from ..fixtures import parse_valve_type

    raw_vt = form.get("valve_type", "").strip()
    parsed = parse_valve_type(raw_vt)
    if parsed is None:
        return JSONResponse(
            {"status": "error",
             "message": f"Invalid valve_type {raw_vt!r}. Must be '2_port' or '3_port'."},
            status_code=400,
        )

    # No-change short-circuit — keeps the log clean on idempotent posts.
    current = await run_db(get_valve_type, orch.db, circuit)
    if current == parsed:
        return JSONResponse({
            "status": "no_change",
            "circuit": circuit,
            "valve_type": parsed,
        })

    try:
        await run_db(set_valve_type, orch.db, circuit, parsed)
    except Exception as exc:
        log.error("[%s] set_valve_type failed: %s", circuit, exc)
        return JSONResponse({"status": "error", "message": str(exc)}, status_code=500)

    log.info("[%s] valve_type changed to %r", circuit, parsed)
    return JSONResponse({
        "status": "updated",
        "circuit": circuit,
        "valve_type": parsed,
    })


# ── Plumbing-event exclusion windows ───────────────────────────────────────

@router.post("/plumbing-work")
async def plumbing_work(request: Request):
    """The Dashboard's "Plumbing work" mode: start / extend / end an exclusion
    window on every circuit at once (action = start | extend | end)."""
    orch = _orch(request)
    form = await request.form()
    action = form.get("action", "start")
    circuits = [c.circuit for c in orch._cfg.circuits]

    def _apply():
        for c in circuits:
            if action == "end":
                cancel_exclusion_window(orch.db, c)
            elif action == "extend":
                extend_exclusion_window(orch.db, c, 15)
            elif get_active_exclusion_window(orch.db, c) is None:
                create_exclusion_window(orch.db, c, 15, "plumbing work")
    await run_db(_apply)
    log.info("plumbing work mode: %s (%s)", action, ", ".join(circuits))
    return ingress_redirect(request, "/")


@router.post("/circuit/{circuit}/exclusion_window")
async def start_exclusion_window(request: Request, circuit: str):
    """Open an exclusion window so events during a plumbing flush are not
    used for fixture training.  Duration: 5–60 min (clamped server-side)."""
    circuit = resolve_circuit(circuit)
    form    = await request.form()
    # 5..60 minutes — same clamp the old code applied, now expressed
    # as one helper call so out-of-range AND malformed inputs both
    # fall back to the 15 minute default.
    minutes = coerce_int(form.get("minutes"), lo=5, hi=60, default=15)
    reason  = (form.get("reason") or "plumbing").strip() or "plumbing"
    await run_db(create_exclusion_window, _orch(request).db, circuit, minutes, reason)
    log.info("[%s] exclusion window started — %d min (%s)", circuit, minutes, reason)
    return ingress_redirect(request, "/")


@router.post("/circuit/{circuit}/exclusion_window/cancel")
async def cancel_exclusion_window_endpoint(request: Request, circuit: str):
    """End the active exclusion window immediately."""
    circuit = resolve_circuit(circuit)
    await run_db(cancel_exclusion_window, _orch(request).db, circuit)
    log.info("[%s] exclusion window cancelled", circuit)
    return ingress_redirect(request, "/")


@router.post("/circuit/{circuit}/exclusion_window/extend")
async def extend_exclusion_window_endpoint(request: Request, circuit: str):
    """Add 15 minutes to the active exclusion window (capped at 60 min from start)."""
    circuit = resolve_circuit(circuit)
    await run_db(extend_exclusion_window, _orch(request).db, circuit, extra_minutes=15)
    log.info("[%s] exclusion window extended +15 min", circuit)
    return ingress_redirect(request, "/")


@router.get("/units/detect")
async def units_detect(request: Request):
    """Query HA unit system and return the suggested unit keys."""
    from ..units import defaults_from_ha
    orch = _orch(request)
    try:
        ha_units = await orch.ha.get_ha_unit_system()
        ha_vol   = ha_units.get("volume", "L")
        flow_key, pressure_key = defaults_from_ha(ha_vol)
        return JSONResponse({"ok": True,
                             "flow_unit": flow_key,
                             "pressure_unit": pressure_key,
                             "ha_volume": ha_vol})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)

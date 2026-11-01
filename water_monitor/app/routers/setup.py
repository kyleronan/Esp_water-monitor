"""
Setup wizard router.

Handles the first-run configuration flow:
  Step 0  — Start: new setup or restore from backup
  Step 1  — Find the ESP device by name (step 2: pick from suggestions)
  Step 3  — Check the discovered entities (fix any unmatched)
  Step 3b — Name and classify circuits
  Step 5  — Your home: display units, home details, fixtures; finishes setup
            and starts calibration
  Step 6  — Done
"""
from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse
from ._helpers import _orch, _tmpl, coerce_int, ingress_redirect
from ..auth import require_admin_or_bootstrap

from ..device_discovery import (
    find_matching_devices,
    match_entities_to_roles,
    _resolve_labels_from_diagnostics,
    save_discovery,
    mark_setup_complete,
    get_device_config,
    parse_firmware_version,
    unbound_ppl_circuits,
    DiscoveredDevice,
    MIN_FIRMWARE_VERSION,
    PPL_ROLE,
)
from ..config import compute_suggested_calibration_days, SUPPLY_TYPES
from ..database import (
    dedup_events,
    get_circuit_type,
    get_home_profile,
    get_valve_type,
    get_write_lock,
    normalize_events_utc,
    run_db,
    set_fixture_presence,
    set_circuit_type,
    set_valve_type,
    transaction,
    update_home_profile,
    update_import_state,
    upsert_circuit_label)

log = logging.getLogger(__name__)
# Admin-only router — with a fresh-install bootstrap carve-out: while setup is
# incomplete AND no admin is known at all (admin cache empty, config/auth/list
# not yet fetched or unreadable by the token, no bootstrap_admin_user_id), the
# wizard stays reachable so the first run can't 403 the genuine HA admin. The
# carve-out closes as soon as any admin is known or setup completes; a
# bootstrap_admin_user_id option remains the ultimate fallback for later.
router = APIRouter(prefix="/setup",
                   dependencies=[Depends(require_admin_or_bootstrap)])


def _block_if_setup_complete(request: Request):
    """Return a rendered setup-locked error page when setup is already complete.

    The setup wizard is intentionally CSRF-exempt (main.py) because no
    session token exists on first run. That carve-out is safe ONLY while
    setup_complete=0; once setup is done these endpoints must refuse to
    mutate so a stray POST to /setup/restore (which calls DELETE FROM …
    before re-inserting) can't wipe the live DB. Call this at the top of
    every state-mutating /setup/* handler and return its value if not None.

    Returns the setup landing page (step 0) with `setup_locked=True` so the
    template can show an error banner pointing the user at Settings →
    Re-run Setup. A silent redirect would leave the user stranded on the
    dashboard with no idea why their POST disappeared.
    """
    orch = _orch(request)
    if orch and getattr(orch, "setup_complete", False):
        log.warning(
            "setup_complete=1 — refusing mutation on %s (path=%s)",
            request.method, request.url.path,
        )
        device_cfg = get_device_config(orch.db) if orch.db else {}
        initial_name = (
            device_cfg.get("esp_device_name") or orch._cfg.esp_device_name or ""
        )
        # 409 Conflict — request well-formed, but current state forbids
        # it (initial setup already complete; rerun goes through
        # Settings → Re-run Setup).
        return _tmpl(request).TemplateResponse("setup.html", {
            "request": request,
            "step": 0,
            "initial_name": initial_name,
            "setup_locked": True,
            "page": "setup",
        }, status_code=409)
    return None


# ------------------------------------------------------------------
# Step 1 — landing page (search box)
# ------------------------------------------------------------------
@router.get("", response_class=HTMLResponse)   # matches /setup
@router.get("/", response_class=HTMLResponse)  # matches /setup/
async def setup_home(request: Request):
    orch = _orch(request)
    device_cfg = await run_db(get_device_config, orch.db)
    initial_name = (
        device_cfg.get("esp_device_name") or orch._cfg.esp_device_name or ""
    )
    # Show the new/restore choice screen first (step 0)
    return _tmpl(request).TemplateResponse("setup.html", {
        "request": request,
        "step": 0,
        "initial_name": initial_name,
        "restore_error": request.query_params.get("restore_error"),
        "restore_ok": request.query_params.get("restore_ok"),
        "page": "setup",
    })


# ------------------------------------------------------------------
# Step 0a — user chose "New setup" → go to device search
# ------------------------------------------------------------------
@router.get("/new", response_class=HTMLResponse)
async def setup_new(request: Request):
    orch = _orch(request)
    device_cfg = await run_db(get_device_config, orch.db)
    initial_name = (
        device_cfg.get("esp_device_name") or orch._cfg.esp_device_name or ""
    )
    return _tmpl(request).TemplateResponse("setup.html", {
        "request": request,
        "step": 1,
        "initial_name": initial_name,
        "page": "setup",
    })


# ------------------------------------------------------------------
# Step 0b — restore from backup file then continue to device search
# ------------------------------------------------------------------
@router.post("/restore")
async def setup_restore(request: Request):
    blocked = _block_if_setup_complete(request)
    if blocked is not None:
        return blocked
    import json as _json
    from urllib.parse import quote_plus as _qp
    from ..routers.backup import (
        QUICK_RESTORE_TABLES, QUICK_RESTORE_RECENT, MAX_BACKUP_BYTES,
    )
    from ..restore_utils import safe_insert_rows, restore_circuit_labels

    orch = _orch(request)
    form = await request.form()
    file = form.get("file")
    import_settings = form.get("import_settings", "")
    import_history  = form.get("import_history",  "")

    if not file or not hasattr(file, "read"):
        return ingress_redirect(request,
            "/setup?restore_error=No+file+uploaded")

    try:
        # Enforce a 50 MB hard limit to prevent OOM on malformed uploads.
        raw = await file.read(MAX_BACKUP_BYTES + 1)
        if len(raw) > MAX_BACKUP_BYTES:
            return ingress_redirect(request,
                "/setup?restore_error=File+too+large+(max+50+MB)")
        payload = _json.loads(raw)
    except Exception as e:
        return ingress_redirect(request,
            f"/setup?restore_error={_qp(str(e))}")

    tables = payload.get("tables", {})
    if not tables:
        return ingress_redirect(request,
            "/setup?restore_error=No+table+data+found+in+backup")

    groups_to_restore = []
    if import_settings == "1":
        groups_to_restore += QUICK_RESTORE_TABLES
    if import_history == "1":
        groups_to_restore += QUICK_RESTORE_RECENT

    if not groups_to_restore:
        return ingress_redirect(request,
            "/setup?restore_error=No+import+options+selected")

    errors = []
    total  = 0
    db     = orch.db

    def _restore_sync() -> int:
        """The ENTIRE restore — PRAGMA toggles, the bulk transaction, the
        events normalize/dedup pass and the circuit-label restore — in ONE
        DB-thread callable, exactly as ``backup.py``'s ``_restore_sync`` does.

        It must NOT run on the event-loop thread against the shared
        ``orch.db``. ``with db:`` is a connection-global commit, not a scope,
        so any commit from the DB worker landing mid-block makes the
        already-executed DELETEs durable — and ``yield_write_lock`` fires one
        every 300 reclassify rows, ``save_admin_ids_cache`` every 600 s.
        Observed: ``device_config``, ``circuit_entity_map`` and
        ``home_profile`` permanently gone while the handler logged
        "transaction rolled back". On the single DB thread the rollback
        guarantee holds, because no foreign statement can interleave.
        """
        inserted = 0
        # PRAGMA foreign_keys must be set outside the transaction — SQLite
        # silently ignores it when a transaction is already open (which is also
        # why the re-enable below must not be inside the `with`).
        # Disabled for the bulk restore so cross-table FK ordering
        # (e.g. events → fixtures) does not block the DELETE pass.
        db.execute("PRAGMA foreign_keys = OFF")
        try:
            with db:
                for tbl in groups_to_restore:
                    # Always clear the table first so the DB reflects the exact
                    # state of the backup — stale rows from a prior restore
                    # cannot bleed through when the backup has an empty array
                    # or the table is absent from the backup entirely.
                    db.execute(f"DELETE FROM {tbl}")
                    rows = tables.get(tbl)
                    if not rows:
                        continue
                    inserted += safe_insert_rows(db, tbl, rows)

                # Normalize and deduplicate events after import so the DB is
                # consistent even if the backup contained pre-dedup duplicates
                # or mixed-timezone timestamps. commit=False keeps everything
                # inside the outer transaction so a failure here rolls the
                # whole restore back instead of leaving a half-imported DB.
                if import_history == "1" and tables.get("events"):
                    normalize_events_utc(db, commit=False)
                    removed = dedup_events(db, commit=False)
                    if removed:
                        log.warning(
                            "Setup restore: removed %d duplicate event(s) "
                            "from backup", removed,
                        )

                # Restore circuit display labels atomically with the table data.
                restore_circuit_labels(db, payload, commit=False)
        finally:
            db.execute("PRAGMA foreign_keys = ON")
        return inserted

    # The write lock makes this restore exclusive against the other admin
    # writes (recompute, reclassify, the backup router's own restore) — the
    # read-only export takes it, so the paths that DESTROY data must too.
    try:
        async with get_write_lock():
            total = await run_db(_restore_sync)
    except Exception as e:
        log.error("Setup restore failed — transaction rolled back: %s", e)
        errors.append("(transaction rolled back)")
        return ingress_redirect(request,
            f"/setup?restore_error={_qp(str(e))}")

    try:
        await orch.reload_circuit_entities_async()
    except Exception as e:
        log.warning("Restore: reload_circuit_entities: %s", e)

    # The restore replaces whole tables, so it can rewrite
    # device_config.setup_complete without going through
    # device_discovery's mark/unmark (which bump the epoch every cached copy
    # watches). Re-read it explicitly, on the DB worker.
    try:
        await orch.refresh_setup_complete_cache()
    except Exception as e:
        log.warning("Restore: setup-complete refresh failed (non-fatal): %s", e)

    # Re-run unit auto-detection after restore: the backup may carry
    # flow_unit='L/min' (the schema default), overwriting the value startup
    # auto-detected. Explicit non-default units in the backup are preserved by
    # the skip condition in _init_display_units; defaults trigger detection.
    try:
        await orch._init_display_units()
        from ..units import invalidate_unit_cache
        invalidate_unit_cache()
    except Exception as e:
        log.warning("Restore: unit re-detection failed (non-fatal): %s", e)

    if errors:
        return ingress_redirect(request,
            f"/setup?restore_error={_qp('Some tables failed: ' + ', '.join(errors))}")

    log.info("Backup restored — %d rows across %d tables", total,
             len(groups_to_restore))

    # Pull the saved device name so step 1 pre-fills it
    device_cfg   = await run_db(get_device_config, orch.db)
    initial_name = (
        device_cfg.get("esp_device_name") or orch._cfg.esp_device_name or ""
    )

    return _tmpl(request).TemplateResponse("setup.html", {
        "request":      request,
        "step":         1,
        "initial_name": initial_name,
        "restore_ok":   f"Backup restored ({total} rows). "
                        "Now verify your device connection below.",
        "page":         "setup",
    })


# ------------------------------------------------------------------
# Step 1 POST — search for device
# ------------------------------------------------------------------
@router.post("/search")
async def setup_search(
    request: Request,
    device_name: str = Form(...),
):
    blocked = _block_if_setup_complete(request)
    if blocked is not None:
        return blocked
    orch = _orch(request)

    # Persist the searched name

    def _save_name():
        # Write + commit in one DB-thread callable.
        orch.db.execute("""
            UPDATE device_config SET esp_device_name = ?,
                   updated_at = datetime('now')
            WHERE id = 1
        """, (device_name.strip(),))
        orch.db.commit()

    await run_db(_save_name)

    try:
        devices = await orch.ha.get_devices()
    except Exception as e:
        log.error("Failed to fetch device registry: %s", e)
        return _tmpl(request).TemplateResponse("setup.html", {
            "request": request,
            "step": 1,
            "initial_name": device_name,
            "error": f"Could not reach Home Assistant: {e}",
            "page": "setup",
        })

    exact, suggestions = find_matching_devices(devices, device_name)

    if exact:
        # Auto-proceed to entity discovery for the exact match
        return ingress_redirect(request, f"/setup/discover/{exact.id}")

    if not suggestions:
        return _tmpl(request).TemplateResponse("setup.html", {
            "request": request,
            "step": 1,
            "initial_name": device_name,
            "error": "No devices found. Check the device name and try again.",
            "page": "setup",
        })

    # Show suggestions
    return _tmpl(request).TemplateResponse("setup.html", {
        "request": request,
        "step": 2,
        "initial_name": device_name,
        "suggestions": [_device_to_dict(d) for d in suggestions],
        "page": "setup",
    })


# ------------------------------------------------------------------
# Step 2 — user picks a device from suggestions
# ------------------------------------------------------------------
@router.post("/select")
async def setup_select(
    request: Request,
    device_id: str = Form(...),
):
    blocked = _block_if_setup_complete(request)
    if blocked is not None:
        return blocked
    return ingress_redirect(request, f"/setup/discover/{device_id}")


# ------------------------------------------------------------------
# Step 3 — discover entities for the selected device
# ------------------------------------------------------------------
@router.get("/discover/{device_id}", response_class=HTMLResponse)
async def setup_discover(device_id: str, request: Request, error: str = ""):
    # This GET writes (save_discovery below), so it is locked like the POSTs.
    blocked = _block_if_setup_complete(request)
    if blocked is not None:
        return blocked
    orch = _orch(request)
    circuits = [c.circuit for c in orch._cfg.circuits]

    try:
        devices = await orch.ha.get_devices()
        entities = await orch.ha.get_entity_registry()
    except Exception as e:
        log.error("Registry fetch failed: %s", e)
        return ingress_redirect(request, "/setup?error=registry_failed")

    # Find the selected device
    device_raw = next((d for d in devices if d.get("id") == device_id), None)
    if not device_raw:
        return ingress_redirect(request, "/setup")

    from ..device_discovery import _to_device
    device = _to_device(device_raw)

    # Resolve display labels from v3.6+ diagnostic sensors before regex matching
    # so non-default circuit names (e.g. "Zone A") are recognised in tier 1.
    diag_labels = await _resolve_labels_from_diagnostics(orch.ha, entities)
    if diag_labels:
        # N label upserts in one DB-thread callable.
        await run_db(lambda: [upsert_circuit_label(orch.db, cid, lbl)
                              for cid, lbl in diag_labels.items()])
        await orch.reload_circuit_labels_async()

    circuit_matches, prefix = match_entities_to_roles(
        device_id, entities, circuits, labels=diag_labels)

    # Get all device entities for fallback dropdowns
    device_entity_list = [
        e for e in entities if e.get("device_id") == device_id
    ]

    # Temporarily save so the user can override individual entities
    from ..device_discovery import DiscoveryResult
    result = DiscoveryResult(
        device=device,
        circuit_matches=circuit_matches,
        esp_device_prefix=prefix,
    )
    await run_db(save_discovery, orch.db, result)
    # save_discovery clears device_config.setup_complete. It
    # bumps the epoch itself, so the cache is already unknown; re-prime on the
    # DB worker so the re-read does not land on the event loop.
    await orch.refresh_setup_complete_cache()

    # Convert matches to serialisable form
    circuit_data = {}
    for circuit, matches in circuit_matches.items():
        circuit_data[circuit] = [
            {
                "role": m.role,
                "entity_id": m.entity_id,
                "original_name": m.original_name,
                "matched": m.matched,
                "confidence": m.confidence,
                "optional": m.optional,
                "label": _role_label(m.role),
            }
            for m in matches
        ]

    min_fw = ".".join(str(x) for x in MIN_FIRMWARE_VERSION)

    return _tmpl(request).TemplateResponse("setup.html", {
        "request": request,
        "step": 3,
        "device": _device_to_dict(device),
        "circuit_data": circuit_data,
        "device_entities": [
            {
                "entity_id": e.get("entity_id", ""),
                "name": e.get("original_name") or e.get("name") or e.get("entity_id", ""),
                "domain": (e.get("entity_id") or "").split(".")[0],
            }
            for e in device_entity_list
        ],
        "all_matched": result.all_matched,
        "unmatched_roles": result.unmatched_roles,
        "prefix": prefix,
        "min_fw": min_fw,
        # A VERIFIED sub-floor firmware blocks step 3. An
        # unparseable version does not (see MIN_FIRMWARE_VERSION for why); it
        # renders the "unknown" badge instead. Mirrored server-side in
        # setup_confirm — the disabled button is a courtesy, not the gate.
        "firmware_blocks": device.firmware_blocks_setup,
        "firmware_status": device.firmware_status,
        "error": error,
        "page": "setup",
    })


# ------------------------------------------------------------------
# Step 3 POST — save entity overrides and advance to home details
# ------------------------------------------------------------------
@router.post("/confirm/{device_id}")
async def setup_confirm(device_id: str, request: Request):
    blocked = _block_if_setup_complete(request)
    if blocked is not None:
        return blocked
    orch = _orch(request)
    form = await request.form()

    # Update any manually-overridden entity IDs.
    # Validate circuit and role against the known ROLE_PATTERNS allowlist so
    # arbitrary form fields cannot inject unrecognised column names or circuits.
    from ..device_discovery import ROLE_PATTERNS
    _valid_circuits = set(ROLE_PATTERNS.keys())
    # Union of all role names across every circuit type
    _valid_roles = {r for roles in ROLE_PATTERNS.values() for r in roles}

    def _save_map():
        # Every INSERT plus the commit in ONE DB-thread callable — the
        # mapping is one transaction and must not be split across queue
        # boundaries.
        for key, value in form.items():
            # Form fields are named: circuit__role  e.g. main__flow_sensor
            if "__" in key and value:
                parts = key.split("__", 1)
                if len(parts) == 2:
                    circuit, role = parts
                    if circuit not in _valid_circuits or role not in _valid_roles:
                        log.warning(
                            "setup_confirm: ignoring unknown circuit/role pair "
                            "%r/%r", circuit, role)
                        continue
                    orch.db.execute("""
                        INSERT INTO circuit_entity_map
                               (circuit, role, entity_id, confirmed)
                        VALUES (?, ?, ?, 1)
                        ON CONFLICT (circuit, role)
                        DO UPDATE SET entity_id = excluded.entity_id,
                                      confirmed = 1
                    """, (circuit, role, value.strip()))
        orch.db.commit()

    await run_db(_save_map)

    # ── 2.3 unit 0.9 — the two server-side refusals ────────────────────────
    # setup.html marks unmatched required roles `required` and hides Continue
    # when the firmware is verifiably too old, but both live in the browser.
    # These re-check the same two things against what actually got written, so
    # a hand-crafted POST cannot produce a running add-on with a wrong ppl.
    from urllib.parse import quote_plus as _qp

    def _post_confirm_checks():
        cfg = get_device_config(orch.db) or {}
        circuits = [c.circuit for c in orch._cfg.circuits]
        return (cfg.get("fw_version"),
                unbound_ppl_circuits(orch.db, circuits))

    fw_version, unbound = await run_db(_post_confirm_checks)

    parts = parse_firmware_version(fw_version)
    if parts is not None and parts < MIN_FIRMWARE_VERSION:
        min_fw = ".".join(str(x) for x in MIN_FIRMWARE_VERSION)
        log.error(
            "setup_confirm: refusing to continue — firmware %r is below the "
            "minimum supported version %s.", fw_version, min_fw)
        return ingress_redirect(request, "/setup/discover/%s?error=%s" % (
            device_id,
            _qp("Firmware v%s is below the minimum supported version (v%s). "
                "Flash newer firmware before finishing setup."
                % (fw_version, min_fw))))

    if unbound:
        # THE 5.5x BUG. An unbound ppl entity means the circuit falls back to
        # circuit_profile.pulses_per_litre, column default 396.0 — on this
        # install's 72-ppl oval-gear main meter that is every volume 5.5x high,
        # with no error anywhere. Refuse the configuration instead.
        log.error(
            "setup_confirm: refusing to continue — no flow-meter PPL entity "
            "assigned for %s. Running without it would compute every volume "
            "from an unverified default pulses-per-litre.", ", ".join(unbound))
        return ingress_redirect(request, "/setup/discover/%s?error=%s" % (
            device_id,
            _qp("No flow meter pulses-per-litre entity is assigned for %s. "
                "Pick the device's \"Flow Meter PPL\" number entity for each "
                "circuit — without it every volume is computed from an "
                "unverified default." % ", ".join(unbound))))

    log.info("Entity mapping confirmed for device %s — proceeding to circuit names", device_id)
    return ingress_redirect(request, "/setup/circuit-names")


# ------------------------------------------------------------------
# Step 3b — circuit display names
# ------------------------------------------------------------------

def _step3b_template_context(orch, **extra):
    """Build the per-circuit context dict for setup step 3b.

    Pulls current values from circuit_profile so the form pre-fills
    correctly on re-render (initial load AND validation-error re-render).
    Runs on the DB worker (run_db).
    """
    from ..fixtures import (CIRCUIT_TYPES, CIRCUIT_TYPE_LABELS,
                            CIRCUIT_TYPE_HELP,
                            VALVE_TYPES, VALVE_TYPE_LABELS, VALVE_TYPE_HELP)
    circuits = [
        {
            "circuit":      c.circuit,
            "display_name": c.label,
            "circuit_type": get_circuit_type(orch.db, c.circuit, default=c.circuit_type),
            "valve_type":   get_valve_type(orch.db, c.circuit),
        }
        for c in orch._cfg.circuits
    ]
    ctx = {
        "step":                "3b",
        "circuits":            circuits,
        "circuit_types":       CIRCUIT_TYPES,
        "circuit_type_labels": CIRCUIT_TYPE_LABELS,
        "circuit_type_help":   CIRCUIT_TYPE_HELP,
        "valve_types":         VALVE_TYPES,
        "valve_type_labels":   VALVE_TYPE_LABELS,
        "valve_type_help":     VALVE_TYPE_HELP,
        # Back goes to the bound device's entity check.
        "device_id":           (get_device_config(orch.db) or {}).get("ha_device_id"),
        "page":                "setup",
    }
    ctx.update(extra)
    return ctx


@router.get("/circuit-names", response_class=HTMLResponse)
async def setup_circuit_names(request: Request):
    """Step 3b — let the user name and classify their circuits."""
    orch = _orch(request)
    ctx = await run_db(_step3b_template_context, orch)
    ctx["request"] = request
    return _tmpl(request).TemplateResponse("setup.html", ctx)


@router.post("/circuit-names")
async def setup_circuit_names_save(request: Request):
    """Save circuit display name, type, and valve type per circuit.

    Validates ALL inputs first and bails before any write if any input is
    invalid, so a validation error persists nothing. The writes then run in
    ONE transaction, so a runtime DB error mid-chain rolls back every prior
    write.
    """
    blocked = _block_if_setup_complete(request)
    if blocked is not None:
        return blocked
    from ..circuit_compat import validate_display_name
    from ..fixtures import (normalize_circuit_type, CIRCUIT_TYPES,
                            parse_valve_type)
    orch = _orch(request)
    form = await request.form()

    errors = []
    pending = []  # one entry per circuit, populated with validated values only

    # ── (1) Collect & validate ALL per-circuit fields first ──
    for c in orch._cfg.circuits:
        raw_label = form.get(f"label_{c.circuit}", "").strip()
        raw_type  = form.get(f"type_{c.circuit}", "").strip()
        raw_vt    = form.get(f"valve_type_{c.circuit}", "").strip()

        entry = {"circuit": c.circuit}

        if raw_label:
            try:
                entry["display_name"] = validate_display_name(raw_label)
            except ValueError as exc:
                errors.append(f"{c.circuit}: {exc}")

        if raw_type:
            normalised = normalize_circuit_type(raw_type)
            if normalised not in CIRCUIT_TYPES:
                errors.append(f"{c.circuit}: invalid circuit type {raw_type!r}")
            else:
                entry["circuit_type"] = normalised

        if raw_vt:
            # STRICT parser — None on garbage. Use this instead of the
            # forgiving normalize_valve_type so bad input surfaces an
            # error rather than silently defaulting to 2_port.
            parsed_vt = parse_valve_type(raw_vt)
            if parsed_vt is None:
                errors.append(f"{c.circuit}: invalid valve type {raw_vt!r}")
            else:
                entry["valve_type"] = parsed_vt

        pending.append(entry)

    # ── (2) Bail BEFORE any write if validation failed ──
    if errors:
        ctx = await run_db(_step3b_template_context, orch, errors=errors)
        ctx["request"] = request
        return _tmpl(request).TemplateResponse("setup.html", ctx)

    # ── (3) Write everything in ONE transaction ──
    # All three setters accept commit=False, so the commit boundary is here.
    # A runtime DB error mid-chain rolls back every prior write, so a circuit
    # cannot end up with the new display_name but the old circuit_type.

    def _save_names():
        # The whole transaction lives in ONE callable.
        with transaction(orch.db):
            for entry in pending:
                if "display_name" in entry:
                    upsert_circuit_label(
                        orch.db, entry["circuit"], entry["display_name"],
                        commit=False,
                    )
                if "circuit_type" in entry:
                    set_circuit_type(
                        orch.db, entry["circuit"], entry["circuit_type"],
                        commit=False,
                    )
                if "valve_type" in entry:
                    set_valve_type(
                        orch.db, entry["circuit"], entry["valve_type"],
                        commit=False,
                    )

    try:
        await run_db(_save_names)
    except Exception as exc:
        log.error("Setup step 3b save failed (rolled back): %s",
                  exc, exc_info=True)
        errors.append(
            "Could not save changes — all fields were rolled back. "
            f"Details: {exc}"
        )

    if errors:
        ctx = await run_db(_step3b_template_context, orch, errors=errors)
        ctx["request"] = request
        return _tmpl(request).TemplateResponse("setup.html", ctx)

    await orch.reload_circuit_labels_async()
    await orch.reload_circuit_profiles_async()
    log.info("Setup: circuit names, types, and valve types saved")
    return ingress_redirect(request, "/setup/home")


# ------------------------------------------------------------------
# Step 5 — Your home (display units + home details + fixtures)
# ------------------------------------------------------------------

# The units step was folded into "Your home"; old links land there.
@router.get("/units", response_class=HTMLResponse)
async def setup_units(request: Request):
    return ingress_redirect(request, "/setup/home")


@router.post("/units")
async def setup_units_save(request: Request):
    return ingress_redirect(request, "/setup/home")


def _home_step_sync(orch) -> Dict[str, Any]:
    """DB reads for the Your home step, in one DB-worker hop."""
    from ..database import get_training_state
    profile = dict(get_home_profile(orch.db) or {})
    circuits = []
    for c in orch._cfg.circuits:
        ts = get_training_state(orch.db, c.circuit)
        circuits.append({
            "circuit":      c.circuit,
            "display_name": c.label,
            "circuit_type": get_circuit_type(orch.db, c.circuit,
                                             default=c.circuit_type),
            "state":        ts["state"] if ts else "idle",
        })
    return {"profile": profile, "circuits": circuits}


async def _ha_unit_defaults(orch):
    """(flow_key, pressure_key) HA's unit system maps to, or None when HA
    did not answer with a volume unit."""
    from ..units import defaults_from_ha
    try:
        ha_units = await orch.ha.get_ha_unit_system() if orch.ha else {}
    except Exception as e:                                      # noqa: BLE001
        log.debug("HA unit system unavailable: %s", e)
        ha_units = {}
    vol = (ha_units or {}).get("volume")
    return defaults_from_ha(vol) if vol else None


async def _home_step_context(request: Request, orch, *,
                             overrides: Optional[Dict[str, Any]] = None,
                             error: str = "") -> Dict[str, Any]:
    """Template context for the Your home step. ``overrides`` re-fills the
    form with what was submitted when the POST is re-rendered."""
    from ..fixtures import (CHECKLIST_FIXTURE_TYPES, FIXTURE_TYPE_LABELS,
                            OPTIONAL_FIXTURE_TYPES, resolve_fixture_presence)
    from ..units import FLOW_OPTIONS, PRESSURE_OPTIONS
    data = await run_db(_home_step_sync, orch)
    profile = data["profile"]
    profile.update(overrides or {})
    flow_key = profile.get("flow_unit") or "L/min"
    pressure_key = profile.get("pressure_unit") or "psi"
    ha_defaults = await _ha_unit_defaults(orch)

    # Fixture checklist rows. The softener row is the "I have a water
    # softener" box below; irrigation only when a circuit is a zone.
    presence = resolve_fixture_presence(profile.get("fixture_presence"),
                                        profile.get("has_water_softener"))
    has_zone = any(c["circuit_type"] == "zone" for c in data["circuits"])
    fixtures = [
        {"type": t, "label": FIXTURE_TYPE_LABELS[t], "present": presence[t],
         "optional": t in OPTIONAL_FIXTURE_TYPES}
        for t in CHECKLIST_FIXTURE_TYPES
        if t != "water_softener" and (t != "irrigation_zone" or has_zone)
    ]

    # Same defaults the form inputs fall back to.
    cal_days, _ = compute_suggested_calibration_days(
        bathrooms_full=coerce_int(profile.get("bathrooms_full") or 1,
                                  lo=0, hi=20, default=1),
        bathrooms_half=coerce_int(profile.get("bathrooms_half") or 0,
                                  lo=0, hi=20, default=0),
        floors=coerce_int(profile.get("floors") or 1, lo=1, hi=10, default=1),
        occupants=coerce_int(profile.get("occupants") or 2,
                             lo=1, hi=30, default=2),
        supply_type=profile.get("supply_type") or "mains",
    )
    return {
        "request":          request,
        "step":             5,
        "profile":          profile,
        "circuits":         data["circuits"],
        "kept_circuits":    [c["display_name"] for c in data["circuits"]
                             if c["state"] == "live"],
        "fixtures":         fixtures,
        "cal_days":         cal_days,
        "flow_key":         flow_key,
        "pressure_key":     pressure_key,
        "flow_options":     list(FLOW_OPTIONS.keys()),
        "pressure_options": list(PRESSURE_OPTIONS.keys()),
        "flow_option_labels":     {k: v["label"] for k, v in FLOW_OPTIONS.items()},
        "pressure_option_labels": {k: v["label"] for k, v in PRESSURE_OPTIONS.items()},
        # Only claim auto-detection when HA answered and the units match it.
        "ha_detected":      ha_defaults == (flow_key, pressure_key),
        "error":            error,
        "page":             "setup",
    }


@router.get("/home", response_class=HTMLResponse)
async def setup_home_details(request: Request):
    orch = _orch(request)
    return _tmpl(request).TemplateResponse(
        "setup.html", await _home_step_context(request, orch))


@router.post("/home")
async def setup_home_details_save(request: Request):
    blocked = _block_if_setup_complete(request)
    if blocked is not None:
        return blocked
    orch = _orch(request)
    form = await request.form()

    # Display units — an unknown or missing value keeps the stored one.
    from ..units import FLOW_OPTIONS, PRESSURE_OPTIONS, invalidate_unit_cache
    unit_updates = {}
    if form.get("flow_unit") in FLOW_OPTIONS:
        unit_updates["flow_unit"] = form.get("flow_unit")
    if form.get("pressure_unit") in PRESSURE_OPTIONS:
        unit_updates["pressure_unit"] = form.get("pressure_unit")

    # Fixture checklist: `listed` names every row shown, `present` the ticked.
    listed = form.getlist("listed")
    present = form.getlist("present")

    # Bounded coercion — out-of-range submissions (negative bathrooms,
    # occupants=0, sqft=-1, build_year=99999) fall back to the listed
    # default rather than being persisted as garbage. Bounds chosen as
    # "absurd-to-reach" limits; downstream heuristics clamp tighter.
    bathrooms_full             = coerce_int(form.get("bathrooms_full"), lo=0, hi=20, default=1)
    bathrooms_half             = coerce_int(form.get("bathrooms_half"), lo=0, hi=20, default=0)
    floors                     = coerce_int(form.get("floors"),         lo=1, hi=10, default=1)
    occupants                  = coerce_int(form.get("occupants"),      lo=1, hi=30, default=2)
    supply_type                = form.get("supply_type", "mains")
    if supply_type not in SUPPLY_TYPES:
        supply_type = "mains"   # wizard has no prior value to preserve
    # build_year stays as Optional[int]: a missing/blank field is None
    # (no override), but a present-but-garbage value falls back to None
    # rather than persisting nonsense like 99999.
    build_year_raw             = form.get("build_year", "").strip()
    if build_year_raw:
        build_year = coerce_int(build_year_raw, lo=1800, hi=2100, default=0) or None
    else:
        build_year = None
    sqft                       = coerce_int(form.get("sqft"),           lo=0, hi=100000, default=0)
    historical_import_enabled  = form.get("historical_import_enabled") == "1"

    # Water softener (opt-in). The regen start time is REQUIRED when
    # enabled — the session detector and the leak-test blackout both key on it,
    # so re-prompt rather than silently persist has_water_softener=1 with no time.
    from ..event_rules import (get_home_timezone, parse_hhmm_to_minutes,
                               softener_offset_to_store)
    has_softener = form.get("has_water_softener") == "1"
    softener_start = (form.get("softener_regen_start") or "").strip()
    softener_circuit = (form.get("softener_circuit") or "").strip() or None
    softener_follows_dst = form.get("softener_clock_follows_dst") == "1"
    if has_softener and parse_hhmm_to_minutes(softener_start) is None:
        import json as _json
        # Re-fill the form with what was submitted, not the stored profile.
        overrides = {k: form.get(k) for k in (
            "bathrooms_full", "bathrooms_half", "floors", "occupants",
            "supply_type", "sqft", "build_year")}
        overrides.update(unit_updates)
        overrides.update(has_water_softener=1,
                         softener_regen_start=softener_start,
                         softener_circuit=softener_circuit)
        if listed:
            overrides["fixture_presence"] = _json.dumps(
                {t: t in present for t in listed})
        return _tmpl(request).TemplateResponse(
            "setup.html", await _home_step_context(
                request, orch, overrides=overrides,
                error="Enter the water softener's regeneration start time "
                      "(HH:MM, 24-hour)."))

    from datetime import datetime as _dt, timezone as _tzinfo
    softener_offset = (softener_offset_to_store(
        await run_db(get_home_profile, orch.db), softener_start,
        softener_follows_dst, get_home_timezone()) if has_softener else None)
    _profile_fields = dict(
        bathrooms_full=bathrooms_full,
        bathrooms_half=bathrooms_half,
        sqft=sqft,
        floors=floors,
        occupants=occupants,
        build_year=build_year,
        supply_type=supply_type,
        # Wizard completion is an explicit post-feature answer — always stamp
        # provenance (the pump-alert arming rule trusts only stamped answers).
        supply_type_set_at=_dt.now(_tzinfo.utc).isoformat(),
        has_water_softener=1 if has_softener else 0,
        softener_regen_start=softener_start if has_softener else None,
        softener_circuit=softener_circuit if has_softener else None,
        softener_clock_utc_offset_min=softener_offset,
        setup_complete=1,
    )

    def _save_home():
        update_home_profile(orch.db, **unit_updates, **_profile_fields)
        if listed:
            # Same JSON answers Settings stores; the softener row is
            # has_water_softener above, so it is not mirrored here.
            set_fixture_presence(orch.db, listed, present,
                                 mirror_softener=False)

    await run_db(_save_home)
    invalidate_unit_cache()

    # Mark setup complete and reload entity IDs into live circuit configs
    await run_db(mark_setup_complete, orch.db)
    # mark_setup_complete() already invalidated every cached copy
    # of the flag (the device_discovery epoch moved). Re-prime it here so the
    # one read that costs happens on the DB worker rather than on the event
    # loop inside whichever request reads the property next.
    await orch.refresh_setup_complete_cache()
    await orch.reload_circuit_entities_async()

    # If the user opted out of historical import, stamp import_state to NOW
    # for every circuit.  _backfill() and _catch_up() both clamp to this
    # checkpoint, so no events before the setup moment will ever be imported.
    if not historical_import_enabled:
        from datetime import datetime, timezone as _tz
        now_ts = datetime.now(_tz.utc).isoformat()
        # All circuits' checkpoints in one DB-thread callable.
        await run_db(lambda: [
            update_import_state(orch.db, cc.circuit, now_ts, 0)
            for cc in orch._cfg.circuits])
        log.info("Historical import disabled — import_state stamped to %s for all circuits", now_ts)

    # Activate event detection now that entity IDs are known.
    # At startup, event_detector.setup() is skipped when setup is not yet
    # complete.  Calling it here ensures the first real day of monitoring
    # is not lost — without this, subscriptions stay at 0 until restart.
    if orch.event_detector:
        try:
            await orch.event_detector.setup()
            log.info("Event detection activated after setup wizard completion")
        except Exception as e:
            log.warning("Event detector setup failed (non-fatal): %s", e)
        # Subscribe-then-prime — seed valve states so other_valve_open
        # can record a confirmed 0 before any valve transitions.
        try:
            await orch.event_detector.prime_valve_states()
        except Exception as e:
            log.warning("Valve-state prime failed (non-fatal): %s", e)

    # The HA WebSocket was already connected before setup completed (monitoring 0
    # entities).  subscribe_entity() adds to the dict but cannot update the live
    # WebSocket subscription.  Reconnect so HA starts sending state changes for
    # the newly registered circuit entities.
    if orch.ha:
        try:
            orch.ha.request_reconnect()
            log.info("HA WebSocket reconnect requested — circuit entity subscriptions now active")
        except Exception as e:
            log.warning("HA WebSocket reconnect request failed (non-fatal): %s", e)

    # Fetch midnight volume baselines from HA history so the dashboard
    # shows accurate daily/weekly totals from the first page load.
    try:
        await orch._init_volume_baselines()
    except Exception as e:
        log.warning("Volume baseline init after setup failed (non-fatal): %s", e)

    # Sync presence watcher state so away mode is correct immediately
    # (without this it waits for the next state_changed event from HA).
    if orch._presence_watcher:
        try:
            await orch._presence_watcher.sync_initial_state()
        except Exception as e:
            log.warning("Presence watcher sync after setup failed (non-fatal): %s", e)

    # Compute calibration duration from the home profile and auto-start
    # training for every circuit.  The user sees the result on step 6.
    cal_days, cal_reason = compute_suggested_calibration_days(
        bathrooms_full=bathrooms_full,
        bathrooms_half=bathrooms_half,
        floors=floors,
        occupants=occupants,
        supply_type=supply_type,
    )

    started = 0
    if orch.training_manager:
        from ..database import get_training_state
        for circuit_cfg in orch._cfg.circuits:
            c = circuit_cfg.circuit
            ts = await run_db(get_training_state, orch.db, c)
            if ts and ts["state"] == "live":
                # A re-run on the same device keeps what it has learned.
                log.info("[%s] already live — learning kept, no new "
                         "calibration", c)
                continue
            try:
                if await orch.training_manager.start_calibration(
                        c, calibration_days=cal_days):
                    started += 1
                    log.info("[%s] calibration started — %d days (%s)",
                             c, cal_days, cal_reason)
                else:
                    log.warning("[%s] calibration not started", c)
            except Exception as e:
                log.warning("[%s] could not start calibration: %s", c, e)

    log.info("Setup complete — calibration started on %d circuit(s) (%d days)",
             started, cal_days)
    return ingress_redirect(
        request,
        f"/setup/complete?cal_days={cal_days}&cal_reason={cal_reason}"
    )


# ------------------------------------------------------------------
# Step 6 — complete
# ------------------------------------------------------------------
@router.get("/complete", response_class=HTMLResponse)
async def setup_complete(request: Request):
    orch = _orch(request)
    cfg = await run_db(get_device_config, orch.db)

    # Pick up calibration info passed as query params from the /home POST,
    # or read from DB if the user refreshes the page.
    cal_days   = request.query_params.get("cal_days")
    cal_reason = request.query_params.get("cal_reason", "")

    training_info = {}
    for circuit_cfg in orch._cfg.circuits:
        if orch.training_manager:
            info = await run_db(orch.training_manager.get_training_info,
                                circuit_cfg.circuit)
            training_info[circuit_cfg.circuit] = info
            # A live circuit kept its learning; its old period is not news.
            if (not cal_days and info.get("state") != "live"
                    and info.get("calibration_days")):
                cal_days = info["calibration_days"]

    circuits = [
        {
            "circuit":       c.circuit,
            "display_name":  c.label,
            "configured":    c.is_fully_configured,
            "training":      training_info.get(c.circuit, {}),
            # Calibration refuses to restart a live circuit (re-run on the
            # same device), so it keeps what it learned.
            "learning_kept": training_info.get(c.circuit, {}).get("state") == "live",
        }
        for c in orch._cfg.circuits
    ]
    return _tmpl(request).TemplateResponse("setup.html", {
        "request":       request,
        "step":          6,
        "device_name":   cfg.get("ha_device_name") if cfg else "your device",
        "circuits":      circuits,
        "any_learning":  any(not c["learning_kept"] for c in circuits),
        "cal_days":   (int(cal_days) if str(cal_days).isdigit() else 14) if cal_days else 14,
        "cal_reason": cal_reason,
        "page":       "setup",
    })


# ------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------
def _device_to_dict(d: DiscoveredDevice) -> Dict[str, Any]:
    return {
        "id": d.id,
        "name": d.display_name,
        "model": d.model or "",
        "manufacturer": d.manufacturer or "",
        "is_esphome": d.is_esphome,
        "sw_version": d.sw_version or "",
        # firmware_ok is STRICT ("verified at or above the floor"), so an
        # unknown version is False here — the template distinguishes the two
        # via firmware_status rather than calling both "too old".
        "firmware_ok": d.firmware_ok,
        "firmware_status": d.firmware_status,
        "firmware_blocks_setup": d.firmware_blocks_setup,
    }


def _role_label(role: str) -> str:
    labels = {
        "flow_sensor":             "Flow Rate Sensor",
        "pressure_fast_sensor":    "Pressure (Fast)",
        "pressure_avg_sensor":     "Pressure (Averaged)",
        "flow_onset_sensor":       "Flow Pulse Onset",
        "valve_entity":            "Water Valve",
        "fault_sensor":            "Safety Fault",
        "fault_reason_sensor":     "Fault Reason",
        "trickle_sensor":          "Trickle Flow Alert",
        "leak_test_sensor":        "Leak Test Active",
        "leak_test_switch":          "Leak Test Switch",
        "leak_test_result_sensor":   "Leak Test Result",
        "leak_test_duration_sensor": "Leak Test Duration",
        "volume_sensor":           "Volume Total",
        # Without an entry here the default title-caser renders "Flow Meter
        # Ppl". This is a REQUIRED row the operator has to recognise and
        # pick an entity for, so use the firmware's own entity name verbatim
        # ("Flow Meter PPL - ${circuit_N_name}") — that is the string they are
        # looking at in the dropdown.
        PPL_ROLE:                  "Flow Meter PPL",
    }
    return labels.get(role, role.replace("_", " ").title())


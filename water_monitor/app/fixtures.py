"""
Fixture taxonomy and heuristic suggestion rules.

This module is the single source of truth for the fixture types the addon
recognises, and the rules used to suggest a type for a freshly-clustered
event group based on its centroid features.

The taxonomy is intentionally extensible: adding a new fixture type means
appending to FIXTURE_TYPES and (optionally) adding a heuristic rule.
No database migration is required — the events.fixture_id and
fixtures.fixture_type columns are TEXT, so any string in FIXTURE_TYPES
is valid.

Heuristic rules use centroid features ONLY (the average flow rate, average
duration, average pressure delta, etc. of all events in a cluster).
Per-event features and time-of-day patterns are intentionally not used
here — those are the cluster engine's job.

Rules return (type_string, confidence_float_0_to_1) or None.
The first rule that returns a non-None result wins.
"""
from __future__ import annotations

import re
from typing import Dict, List, Optional, Tuple

# ── Taxonomy ──────────────────────────────────────────────────────────────
# Order matters for UI dropdowns (grouped sensibly), but the algorithm
# treats them as a flat set.

FIXTURE_TYPES: List[str] = [
    # User-selectable (household fixture circuit)
    "toilet",
    "shower_tub",
    "tap",
    "washing_machine",
    "dishwasher",
    "water_softener",
    # Opt-in (OPTIONAL_FIXTURE_TYPES, below): off until the home switches them
    # on in the fixture checklist, and named only from the home's own labels.
    "ice_maker",
    "humidifier",
    "hose_bib",
    # Zone-circuit only
    "irrigation_zone",
    # Catch-all / internal
    "other",
    "leak_test",
]

# Mapping from the old 23-entry taxonomy to the current one. Applied by
# database._canonical_fixture_type at every read/write that must agree on a
# slug, and importable by tests as a regression guard. The three opt-in types
# map to themselves again (they were folded into 'other' while the turbine
# sensor could not tell them apart); the fridge's other draws and the outdoor
# tap fold into the opt-in type they physically are.
LEGACY_TYPE_REMAP: Dict[str, str] = {
    # Unchanged
    "toilet":                "toilet",
    "washing_machine":       "washing_machine",
    "dishwasher":            "dishwasher",
    "irrigation_zone":       "irrigation_zone",
    "other":                 "other",
    "leak_test":             "leak_test",
    # Merged
    "shower":                "shower_tub",
    "bath":                  "shower_tub",
    "bidet":                 "toilet",
    "bathroom_tap":          "tap",
    "kitchen_tap":           "tap",
    "utility_tap":           "tap",
    # Opt-in types (and their aliases)
    "ice_maker":             "ice_maker",
    "refrigerator_water":    "ice_maker",
    "humidifier":            "humidifier",
    "hose_bib":              "hose_bib",
    "outdoor_tap":           "hose_bib",
    # water_softener is a first-class type — preserve it through
    # _canonical_fixture_type so user labels + session matches store correctly.
    "water_softener":        "water_softener",
    # Folded into other
    "ro_drinking_faucet":    "other",
    "ro_system_whole_house": "other",
    "evaporative_cooler":    "other",
    "boiler_makeup":         "other",
    "pool_fill":             "other",
}

# Friendly display labels (UI shows these instead of the raw key)
FIXTURE_TYPE_LABELS: Dict[str, str] = {
    "toilet":           "Toilet",
    "shower_tub":       "Shower / Tub",
    "tap":              "Tap",
    "washing_machine":  "Washing Machine",
    "dishwasher":       "Dishwasher",
    "water_softener":   "Water Softener",
    "ice_maker":        "Ice Maker / Fridge Water",
    "humidifier":       "Humidifier",
    "hose_bib":         "Garden Hose / Hose Bib",
    "irrigation_zone":  "Irrigation Zone",
    "other":            "Other",
    "leak_test":        "Leak Test (auto)",
}

# Types that are NOT user-selectable in the UI (auto-managed only).
# The leak test scheduler tags its synthetic events with this type so
# they never show up as a real fixture for clustering or HA publishing.
INTERNAL_FIXTURE_TYPES: List[str] = ["leak_test"]

def user_selectable_types() -> List[str]:
    """Fixture types the user can pick from in the UI."""
    return [t for t in FIXTURE_TYPES if t not in INTERNAL_FIXTURE_TYPES]


# ── Fixture checklist (which fixtures this home has) ──────────────────────
# Settings → Dev Tools lists these; a type the home unticks is never named by
# the auto tiers (the verdict is withheld, which reads as Other) and leaves the
# label pickers until ticked again. 'other' is the catch-all and 'leak_test'
# internal, so neither can be switched off.
CHECKLIST_FIXTURE_TYPES: List[str] = [
    t for t in FIXTURE_TYPES if t not in ("other", "leak_test")]

# Off until the home switches them on. No rule or cycle detector names these —
# only the label-driven tiers (fingerprint, k-NN, learned model) can, from the
# labels the home gives — so a home that never ticks one never sees it.
OPTIONAL_FIXTURE_TYPES: frozenset = frozenset({"ice_maker", "humidifier", "hose_bib"})


def resolve_fixture_presence(stored: Optional[str],
                             has_water_softener) -> Dict[str, bool]:
    """type → present, for every CHECKLIST type.

    ``stored`` is ``home_profile.fixture_presence``: a JSON object of the
    answers actually given (``{"dishwasher": false, "ice_maker": true}``); a
    missing answer is the default — core types on, OPTIONAL_FIXTURE_TYPES off.
    Anything unparseable, any unknown key and any non-boolean value is ignored.
    ``water_softener`` is never read from the JSON: it follows
    ``home_profile.has_water_softener``, the switch the softener card owns.
    """
    presence = {t: t not in OPTIONAL_FIXTURE_TYPES for t in CHECKLIST_FIXTURE_TYPES}
    answers: Dict = {}
    if stored:
        try:
            import json
            parsed = json.loads(stored)
            if isinstance(parsed, dict):
                answers = parsed
        except (ValueError, TypeError):
            answers = {}
    for t, v in answers.items():
        if t in presence and t != "water_softener" and (
                isinstance(v, bool) or v in (0, 1)):
            presence[t] = bool(v)
    presence["water_softener"] = bool(has_water_softener)
    return presence


def absent_fixture_types(presence: Dict[str, bool]) -> frozenset:
    """The checklist types the home says it does not have."""
    return frozenset(t for t, p in presence.items() if not p)


# ── Circuit type taxonomy ─────────────────────────────────────────────────

CIRCUIT_TYPES: List[str] = ["fixture", "zone"]

CIRCUIT_TYPE_LABELS: Dict[str, str] = {
    "fixture": "Fixture / main shutoff",
    "zone":    "Irrigation / zone valve",
}

CIRCUIT_TYPE_HELP: Dict[str, str] = {
    "fixture": "Learns normal household fixture signatures such as toilets, showers, taps, appliances, and hose bibs.",
    "zone":    "Learns irrigation-zone flow patterns and enables zone-specific alert types.",
}

# Zone-only alert types — used by settings UI to hide irrelevant alerts on fixture circuits.
ZONE_ONLY_ALERT_TYPES: frozenset = frozenset({
    "pre_solenoid_leak",
    "solenoid_weeping",
    "zone_flow_deviation_high",
    "zone_flow_deviation_low",
    "zone_duration_overrun",
})

# How the settings page groups alert toggles. Unlisted types read as "system".
ALERT_SEVERITY: Dict[str, str] = {
    "pressure_drop": "critical", "high_flow": "critical", "leak_test": "critical",
    "trickle": "warning", "pump_leak": "warning", "flow_anomaly": "warning",
    "pre_solenoid_leak": "warning", "solenoid_weeping": "warning",
    "zone_flow_deviation_high": "warning", "zone_flow_deviation_low": "warning",
    "zone_duration_overrun": "warning",
    "pump_low_pressure": "system", "low_pressure_supply": "system",
    "schedule_deviation": "system",
}

# Fixture types appropriate for a zone (irrigation) circuit. A hose off the
# irrigation line is the one opt-in type that belongs here; pool_fill folds
# into "other".
_ZONE_FIXTURE_TYPES: List[str] = ["irrigation_zone", "hose_bib", "other"]


def normalize_circuit_type(value: Optional[str]) -> str:
    """Map legacy "irrigation" → "zone"; unknown/None → "fixture"."""
    if value == "irrigation":
        return "zone"
    if value in CIRCUIT_TYPES:
        return value
    return "fixture"


# ── Valve type taxonomy ───────────────────────────────────────────────────
#
# 2-port: standard inline ball valve (the default; micro leak test works).
# 3-port: drain-capable valve (third port supports drain/winterization
#         plumbing). The micro leak test is incompatible because the drain
#         port always vents, so any test would read as a constant leak.
#
# Wording deliberately avoids implying the addon performs auto-drain — only
# that the hardware supports it.

VALVE_TYPES: List[str] = ["2_port", "3_port"]
DEFAULT_VALVE_TYPE: str = "2_port"

VALVE_TYPE_LABELS: Dict[str, str] = {
    "2_port": "2-port (standard)",
    "3_port": "3-port (drain-capable)",
}

VALVE_TYPE_HELP: Dict[str, str] = {
    "2_port": "Standard inline ball valve. Micro leak test enabled.",
    "3_port": ("Third port supports drain/winterization plumbing. "
               "Micro leak test is disabled because a drain port would "
               "always read as a constant leak."),
}


def normalize_valve_type(value: Optional[str]) -> str:
    """FORGIVING fallback for reads / display.

    Returns one of VALVE_TYPES; coerces blanks, unknowns, and legacy values
    to DEFAULT_VALVE_TYPE so callers can always render something without
    crashing.

    Accepts "3-port", "3_port", "3 port", "3 -PORT" etc. via the regex.
    Use parse_valve_type() instead for POST/API writes that must reject
    garbage rather than silently default.
    """
    if not value:
        return DEFAULT_VALVE_TYPE
    v = re.sub(r"[\s-]+", "_", str(value).strip().lower())
    return v if v in VALVE_TYPES else DEFAULT_VALVE_TYPE


def parse_valve_type(value: Optional[str]) -> Optional[str]:
    """STRICT parser for form / API writes.

    Returns one of VALVE_TYPES on valid input, or None on anything invalid
    (including blanks, None, and unknown tokens).

    POST handlers MUST use this rather than normalize_valve_type — otherwise
    garbage like 'banana' would silently become '2_port' and any
    validation error path would be unreachable.
    """
    if value is None:
        return None
    v = re.sub(r"[\s-]+", "_", str(value).strip().lower())
    return v if v in VALVE_TYPES else None


def zone_user_selectable_types() -> List[str]:
    """Fixture types appropriate for a zone (irrigation) circuit."""
    return [t for t in _ZONE_FIXTURE_TYPES if t not in INTERNAL_FIXTURE_TYPES]


def fixture_user_selectable_types() -> List[str]:
    """Fixture types appropriate for a household fixture circuit."""
    _zone_only = {"irrigation_zone"}
    return [t for t in FIXTURE_TYPES if t not in INTERNAL_FIXTURE_TYPES and t not in _zone_only]


def normalize_fixture_type_for_circuit(
    name: Optional[str],
    circuit_kind: str,
) -> str:
    """Coerce any string into a canonical category for the given circuit.

    Used by the per-category rollup (Fixtures page) so that stored type
    strings — legacy values, user typos, display labels, or wrong-circuit-kind
    types — always collapse to a valid category for the circuit being
    rendered.

    circuit_kind: ``"fixture"`` (the default) or ``"zone"``. Anything else is
    treated as ``"fixture"``. Unknown / blank / legacy / wrong-kind inputs all
    collapse to ``"other"``. NEVER returns ``"leak_test"`` (internal-only).

    Normalization stages, in order:
      1. None / non-string / empty after strip → ``"other"``.
      2. Strip whitespace, lowercase, collapse hyphens/spaces to ``_``.
      3. Strip a trailing ``/`` and split on ``/`` — take the first segment
         (catches display labels like ``"Shower / Tub"`` → ``"shower"``).
      4. Look up in LEGACY_TYPE_REMAP (the alias map).
      5. If the result is in the allowed-set for this circuit kind, return
         it; otherwise return ``"other"``.
    """
    if not isinstance(name, str):
        return "other"
    s = name.strip().lower()
    if not s:
        return "other"
    # Take the first '/'-separated segment FIRST so display labels like
    # "Shower / Tub" canonicalize via 'shower' (and not 'shower_/_tub' after
    # whitespace-to-underscore folding). Strip both the leading/trailing '/'
    # and surrounding whitespace before the next stage.
    s = s.strip("/").split("/", 1)[0].strip()
    # Collapse hyphens / internal whitespace to underscores; strip stray
    # leading/trailing underscores.
    s = re.sub(r"[\s\-]+", "_", s).strip("_")
    if not s:
        return "other"
    # Apply the legacy alias map (shower→shower_tub, bathroom_tap→tap,
    # outdoor_tap→hose_bib, pool_fill→other, etc.).
    canonical = LEGACY_TYPE_REMAP.get(s, s)
    allowed = (set(zone_user_selectable_types())
               if circuit_kind == "zone"
               else set(fixture_user_selectable_types()))
    return canonical if canonical in allowed else "other"


# ── Variance profiles for type-aware cluster matching ────────────────────
# Each fixture type has fundamentally different variance characteristics:
#
#   - Deterministic fixtures (toilet, ice_maker, refrigerator_water): tank
#     volume + duration are set by physics. Tight Gaussians; high variance
#     is itself a fault signal. Use small match thresholds.
#   - User-driven fixtures (shower, bath, taps, hose_bib): duration and
#     volume are behavioural choices. Anchor on flow rate / pressure delta
#     and let duration / volume "float" so we don't create spurious sub-
#     clusters when the user takes a longer shower.
#   - Programme-driven fixtures (washing_machine, dishwasher, water_softener):
#     multimodal — quick cycle vs. cottons cycle look like two fixtures but
#     are one appliance. The `multimodal` flag here is scaffolding for the
#     deferred multi-cluster fixture grouping.
#
# Schema:
#   anchor_weights:  feature_name -> weight (>1 amplifies importance)
#   float_features:  feature names whose differences should be ignored
#                    (assigned weight 0 in cluster_engine._build_match_weights)
#   expected_cv:     feature_name -> coefficient-of-variation expected at
#                    healthy operation. Scaffolding for the future drift
#                    monitor (cluster_metrics.py); unread today.
#   multimodal:      placeholder for the multi-cluster grouping.
#
# Live FEATURE_KEYS (cluster_engine.py) today:
#   avg_flow_lpm, peak_flow_lpm, duration_seconds, volume_litres,
#   pressure_delta_psi, has_pressure_transient, flow_variability,
#   hour_sin, hour_cos
#
# Some entries below reference forward-looking features (resistance_curve_shape,
# hydraulic_resistance, duration_log, day_of_week, is_weekend) that are not
# yet in FEATURE_KEYS. They are harmless today (the weighted-distance loop
# iterates over FEATURE_KEYS only) and will become active when those features
# are added by feature_extractor.

FIXTURE_VARIANCE_PROFILES: Dict[str, Dict] = {
    # ── Deterministic ────────────────────────────────────────────────────
    "toilet": {
        # Type-level weights: volume/duration/flow sit at 1.5 each so two
        # cisterns with slightly different flush sizes both match the type
        # centroid. The pressure-transient anchors are the sharpest cross-type
        # discriminators, so they stay high.
        "anchor_weights": {
            "volume_litres":              1.5,
            "duration_seconds":           1.5,
            "avg_flow_lpm":               1.5,
            "has_pressure_transient":     2.0,
            "resistance_curve_shape":     2.0,   # forward-looking
            "recovery_overshoot_psi":     1.5,   # water hammer on cistern snap-shut
            "pressure_oscillation_count": 1.5,
            "pressure_onset_ms":          1.0,
        },
        "float_features": {"hour_sin", "hour_cos", "day_of_week", "is_weekend"},
        "expected_cv": {"volume_litres": 0.20, "duration_seconds": 0.25},
        "multimodal": False,
    },

    # ── User-driven ──────────────────────────────────────────────────────
    "shower_tub": {
        # Duration and volume are behavioural choices (whether the user
        # showers or fills a tub); anchor on flow rate and pressure delta,
        # which are hydraulically stable per installation.
        "anchor_weights": {
            "avg_flow_lpm":           3.0,
            "pressure_delta_psi":     2.0,
            "flow_variability":       1.5,
            "hydraulic_resistance":   2.0,   # forward-looking
            "recovery_overshoot_psi": 1.0,
            "pressure_onset_ms":      1.0,
        },
        "float_features": {"duration_seconds", "volume_litres", "duration_log"},
        "expected_cv": {"duration_seconds": 0.45, "volume_litres": 0.45},
        "multimodal": False,
    },
    "tap": {
        # Short, low-volume events; duration and volume vary with use.
        "anchor_weights": {
            "avg_flow_lpm":           2.5,
            "pressure_delta_psi":     1.5,
            "recovery_overshoot_psi": 1.0,
            "pressure_onset_ms":      1.0,
        },
        "float_features": {"duration_seconds", "volume_litres", "duration_log"},
        "expected_cv": {"duration_seconds": 0.60, "volume_litres": 0.60},
        "multimodal": False,
    },

    # ── Programme-driven (multimodal) ────────────────────────────────────
    "washing_machine": {
        "anchor_weights": {
            "avg_flow_lpm":           2.0,
            "pressure_delta_psi":     1.5,
            "flow_variability":       1.5,
            "resistance_curve_shape": 2.0,   # forward-looking
            "pressure_onset_ms":      1.5,   # solenoid valve = fast onset
            "recovery_overshoot_psi": 1.0,
        },
        "float_features": {"duration_seconds", "volume_litres", "duration_log"},
        "expected_cv": {"duration_seconds": 0.50, "volume_litres": 0.50},
        "multimodal": True,
    },
    "dishwasher": {
        "anchor_weights": {
            "avg_flow_lpm":           2.0,
            "flow_variability":       1.5,
            "resistance_curve_shape": 2.0,   # forward-looking
            "pressure_onset_ms":      1.5,   # solenoid valve = fast onset
            "recovery_overshoot_psi": 1.0,
        },
        "float_features": {"duration_seconds", "volume_litres", "duration_log"},
        "expected_cv": {"duration_seconds": 0.40, "volume_litres": 0.40},
        "multimodal": True,
    },

    # ── Zone / outdoor ───────────────────────────────────────────────────
    "irrigation_zone": {
        "anchor_weights": {
            "avg_flow_lpm":           2.5,
            "pressure_delta_psi":     1.5,
            "pressure_onset_ms":      1.5,   # solenoid valve = fast onset
            "recovery_overshoot_psi": 1.0,
        },
        "float_features": {"duration_seconds", "volume_litres"},
        "expected_cv": {"duration_seconds": 0.25, "volume_litres": 0.25},
        "multimodal": False,
    },

    "water_softener": {
        # Detected by the SESSION detector (event_rules.detect_softener_
        # sessions), never the k-NN — this profile only keeps the dict in
        # lockstep with FIXTURE_TYPES. Uniform (like 'other'): the k-NN has no
        # water_softener centroid to match against, so the values are inert.
        "anchor_weights": {},
        "float_features": set(),
        "expected_cv": {},
        "multimodal": False,
    },

    # ── Opt-in (label-driven only) ───────────────────────────────────────
    "ice_maker": {
        # A fixed-volume fill: the fridge's valve meters the same few hundred
        # millilitres each time, so volume and duration are the identity.
        "anchor_weights": {
            "volume_litres":    2.0,
            "duration_seconds": 2.0,
            "avg_flow_lpm":     1.5,
        },
        "float_features": {"hour_sin", "hour_cos", "day_of_week", "is_weekend"},
        "expected_cv": {"volume_litres": 0.20, "duration_seconds": 0.25},
        "multimodal": False,
    },
    "humidifier": {
        # A float-valve top-up: small, repeatable, at a rate set by the valve.
        "anchor_weights": {
            "volume_litres":    2.0,
            "duration_seconds": 2.0,
            "avg_flow_lpm":     1.5,
        },
        "float_features": {"hour_sin", "hour_cos", "day_of_week", "is_weekend"},
        "expected_cv": {"volume_litres": 0.30, "duration_seconds": 0.30},
        "multimodal": False,
    },
    "hose_bib": {
        # User-driven like a tap: how long the hose runs is a choice; the rate
        # and pressure drop of an outdoor spigot are what repeat.
        "anchor_weights": {
            "avg_flow_lpm":       2.5,
            "pressure_delta_psi": 1.5,
        },
        "float_features": {"duration_seconds", "volume_litres", "duration_log"},
        "expected_cv": {"duration_seconds": 0.60, "volume_litres": 0.60},
        "multimodal": False,
    },

    # ── Special ──────────────────────────────────────────────────────────
    "leak_test": {
        # Internal type used by the leak-test scheduler. Events tagged with
        # this type never reach the cluster engine (filtered by
        # INTERNAL_FIXTURE_TYPES upstream), but a profile is included so
        # FIXTURE_VARIANCE_PROFILES stays in lockstep with FIXTURE_TYPES.
        "anchor_weights": {
            "volume_litres":    3.0,
            "duration_seconds": 3.0,
            "avg_flow_lpm":     2.0,
        },
        "float_features": set(),
        "expected_cv": {"volume_litres": 0.10, "duration_seconds": 0.10},
        "multimodal": False,
    },
    "other": {
        # Uniform fallback — empty anchor_weights and float_features means
        # _build_match_weights returns the default 1.0 for every feature.
        "anchor_weights": {},
        "float_features": set(),
        "expected_cv": {},
        "multimodal": False,
    },
}


# Per-fixture-type match thresholds (scaled-feature space). Type-level rather
# than per-fixture so two fixtures of the same type (e.g. two different
# cisterns) both match a single type centroid instead of splitting into
# separate clusters. "other" is looser — it is a catch-all, not a named type.
FIXTURE_MATCH_THRESHOLDS: Dict[str, float] = {
    "toilet":           3.0,
    "shower_tub":       4.5,   # looser of old shower(4.0) + bath(4.5)
    "tap":              3.5,   # same as old bathroom_tap / kitchen_tap
    "washing_machine":  4.5,
    "dishwasher":       4.5,
    "water_softener":   1.5,   # session-detected; neutral (inert for k-NN)
    "ice_maker":        3.0,   # deterministic fills, like toilet
    "humidifier":       3.0,
    "hose_bib":         4.0,   # user-driven, like tap/shower
    "irrigation_zone":  3.5,
    "leak_test":        0.8,
    "other":            1.5,
}


def get_variance_profile(fixture_type: Optional[str]) -> Dict:
    """Return the variance profile for a fixture type, or `other` as fallback.

    Accepts None (returned for unconfirmed clusters) and unknown types,
    treating both as `other` (uniform weights).
    """
    if fixture_type is None:
        return FIXTURE_VARIANCE_PROFILES["other"]
    return FIXTURE_VARIANCE_PROFILES.get(fixture_type,
                                         FIXTURE_VARIANCE_PROFILES["other"])


def get_match_threshold(fixture_type: Optional[str]) -> float:
    """Return the per-type match threshold, or the `other` default as fallback.

    Matches the same fallback semantics as get_variance_profile.
    """
    if fixture_type is None:
        return FIXTURE_MATCH_THRESHOLDS["other"]
    return FIXTURE_MATCH_THRESHOLDS.get(fixture_type,
                                       FIXTURE_MATCH_THRESHOLDS["other"])


# ── Heuristic suggestion rules ────────────────────────────────────────────
# Each rule is a callable: rule(centroid: dict, circuit_type: str) -> Optional[Tuple[str, float]]
# Centroid keys are the feature names used by feature_extractor:
#   avg_flow_lpm, peak_flow_lpm, duration_seconds, volume_litres,
#   pressure_delta_psi, has_pressure_transient (0 or 1 average),
#   flow_variability, hour_sin, hour_cos,
#   cycle_pulse_count (mean # of similar-volume neighbours within ±45 min — the
#     temporal "appliance cycle" signal; see database.recompute_cycle_pulse_counts), ...
#
# Confidence scoring guideline:
#   0.90+ — extremely characteristic, multiple distinguishing features match
#   0.75  — strong match, one or two features could overlap with another type
#   0.60  — plausible match, weak signal
#  <0.50  — don't return; let downstream code label as 'other' or leave NULL

# Helpers ----------------------------------------------------------------

def _between(value: Optional[float], lo: float, hi: float) -> bool:
    """True if value is in [lo, hi]. Returns False for None."""
    return value is not None and lo <= value <= hi


def _safe(centroid: Dict, key: str, default: float = 0.0) -> float:
    """Read a centroid key, returning default for missing or None values."""
    v = centroid.get(key)
    return default if v is None else float(v)


# Individual rules -------------------------------------------------------

def _rule_toilet(centroid: Dict, circuit_type: str) -> Optional[Tuple[str, float]]:
    """Toilet flushes: 3-10 L volume, 20-120 s fill, sharp pressure transient.

    The bands span dual-flush and slow-fill cisterns across houses (real fills
    run to ~98 s and down to ~2.8 L) while keeping the has_xt transient
    signature that separates a toilet from a tap.
    """
    if circuit_type == "zone":
        return None
    vol      = _safe(centroid, "volume_litres")
    dur      = _safe(centroid, "duration_seconds")
    has_xt   = _safe(centroid, "has_pressure_transient")
    flow     = _safe(centroid, "avg_flow_lpm")
    if _between(vol, 3, 10) and _between(dur, 20, 120) and has_xt > 0.5:
        if _between(flow, 3, 15):
            return ("toilet", 0.90)
    return None


def _rule_shower_tub(centroid: Dict, circuit_type: str) -> Optional[Tuple[str, float]]:
    """Shower or bath fill: 15-300 L, 3-60 min, moderate flow.

    Merges shower + bath. The 60 min ceiling covers real showers past 50 min;
    the 4 L/min floor covers low-flow heads.
    """
    if circuit_type == "zone":
        return None
    vol  = _safe(centroid, "volume_litres")
    dur  = _safe(centroid, "duration_seconds")
    flow = _safe(centroid, "avg_flow_lpm")
    if _between(vol, 15, 300) and _between(dur, 180, 3600) and _between(flow, 4, 22):
        return ("shower_tub", 0.80)
    return None


def _rule_tap(centroid: Dict, circuit_type: str) -> Optional[Tuple[str, float]]:
    """Tap use: 0.3-6 L, 4-75 s — bathroom/kitchen/utility taps.

    Deliberately kept NARROW: tap is the broadest, lowest-confidence rule and
    the last in the chain, so it must not become a catch-all that pulls
    miscellaneous small events out of 'other'.
    """
    if circuit_type == "zone":
        return None
    vol = _safe(centroid, "volume_litres")
    dur = _safe(centroid, "duration_seconds")
    if _between(vol, 0.3, 6) and _between(dur, 4, 75):
        return ("tap", 0.65)
    return None


# Centroid-only appliance fallbacks (legacy clusters) require the SAME multi-pulse
# evidence as the temporal rules below: a cluster whose mean is one isolated draw must
# not be typed as a multi-draw appliance. STRUCTURAL — suggest_fixture_type takes no
# calib, so this gate is unconditional (never frozen per-home).
_FALLBACK_MIN_CYCLE_PULSES: float = 3.0


def _rule_dishwasher(centroid: Dict, circuit_type: str) -> Optional[Tuple[str, float]]:
    """Dishwasher fill: 8-15 L per fill, 60-180 s, repeats every ~20 min during cycle."""
    if circuit_type == "zone":
        return None
    if _safe(centroid, "cycle_pulse_count") < _FALLBACK_MIN_CYCLE_PULSES:
        return None                  # isolated draw — not a dishwasher cycle
    vol = _safe(centroid, "volume_litres")
    dur = _safe(centroid, "duration_seconds")
    flow = _safe(centroid, "avg_flow_lpm")
    if _between(vol, 8, 15) and _between(dur, 60, 180) and _between(flow, 4, 8):
        return ("dishwasher", 0.75)
    return None


def _rule_washing_machine(centroid: Dict, circuit_type: str) -> Optional[Tuple[str, float]]:
    """Washing machine fill: 30-80 L total per cycle, 60-300 s per fill phase."""
    if circuit_type == "zone":
        return None
    if _safe(centroid, "cycle_pulse_count") < _FALLBACK_MIN_CYCLE_PULSES:
        return None                  # isolated draw — not a washing-machine cycle
    vol = _safe(centroid, "volume_litres")
    dur = _safe(centroid, "duration_seconds")
    flow = _safe(centroid, "avg_flow_lpm")
    if _between(vol, 15, 80) and _between(dur, 60, 300) and _between(flow, 8, 18):
        return ("washing_machine", 0.75)
    return None


def _rule_irrigation_zone(centroid: Dict, circuit_type: str) -> Optional[Tuple[str, float]]:
    """Irrigation: only on zone circuit. Long duration, sustained high flow."""
    if circuit_type != "zone":
        return None
    dur  = _safe(centroid, "duration_seconds")
    flow = _safe(centroid, "avg_flow_lpm")
    # Irrigation zones run ~4-60 minutes at sustained flow
    if dur >= 240 and flow >= 5:
        return ("irrigation_zone", 0.85)
    # Short zone events fall through to 'other' (hose_bib is opt-in and named
    # only from the home's labels, never by a rule)
    return None


# Temporal appliance rules -----------------------------------------------
# Dishwasher / washing-machine FILL PULSES look like small taps in a single
# event; the discriminator is that they REPEAT (a cycle of similar-volume
# pulses). ``cycle_pulse_count`` is the centroid-mean count of similar-volume
# neighbours within ±45 min (database.recompute_cycle_pulse_counts). Both rules
# gate on has_pressure_transient < 0.5, so a toilet's sharp transient can never
# satisfy them, and they run BEFORE the broadened toilet/tap bands in the chain.

def _rule_dishwasher_temporal(centroid: Dict, circuit_type: str) -> Optional[Tuple[str, float]]:
    """Dishwasher fill pulse: repeated low-flow small pulses (a cycle)."""
    if circuit_type == "zone":
        return None
    if (_safe(centroid, "cycle_pulse_count") >= 3
            and _safe(centroid, "has_pressure_transient") < 0.5
            and _between(_safe(centroid, "avg_flow_lpm"), 1, 5)
            and _between(_safe(centroid, "volume_litres"), 0.5, 6)
            and _between(_safe(centroid, "duration_seconds"), 20, 220)):
        return ("dishwasher", 0.80)
    return None


def _rule_washing_machine_temporal(centroid: Dict, circuit_type: str) -> Optional[Tuple[str, float]]:
    """Washing-machine fill pulse: repeated higher-flow pulses (a cycle)."""
    if circuit_type == "zone":
        return None
    if (_safe(centroid, "cycle_pulse_count") >= 3
            and _safe(centroid, "has_pressure_transient") < 0.5
            and _between(_safe(centroid, "avg_flow_lpm"), 5, 16)
            and _between(_safe(centroid, "volume_litres"), 3, 40)
            and _between(_safe(centroid, "duration_seconds"), 40, 400)):
        return ("washing_machine", 0.80)
    return None


# Rule chain -------------------------------------------------------------
# Order matters: more-specific rules first.
# shower_tub must come before tap: a bath-fill volume would also satisfy
# the broader tap volume range if tap were checked first.

_RULES = [
    _rule_irrigation_zone,
    _rule_dishwasher_temporal,       # temporal appliance cycles first — they
    _rule_washing_machine_temporal,  # gate on has_xt<0.5 so toilets are safe
    _rule_shower_tub,                # high volume, before tap
    _rule_washing_machine,           # centroid-only fallback (legacy clusters)
    _rule_dishwasher,                # centroid-only fallback (legacy clusters)
    _rule_toilet,                    # characteristic; after high-vol/appliance
    _rule_tap,                       # broadest, narrow band, last
]


def suggest_fixture_type(
    centroid: Dict,
    circuit_type: str = "fixture",
) -> Tuple[Optional[str], float]:
    """
    Apply heuristic rules to a cluster centroid.

    Returns (type_string, confidence) or (None, 0.0) if no rule matches.
    The first matching rule wins — order in _RULES matters.
    """
    circuit_type = normalize_circuit_type(circuit_type)
    for rule in _RULES:
        result = rule(centroid, circuit_type)
        if result is not None:
            fixture_type, confidence = result
            return fixture_type, confidence
    return None, 0.0

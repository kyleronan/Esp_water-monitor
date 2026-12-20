# Changelog

## [0.3.1] — Unreleased

Fixture labeling that survives a change in water supply, full booster-pump
support, and a long run of accuracy work driven by audits of the add-on's
stored events against raw Home Assistant history. (Shipped incrementally as
dev1–dev73 — dev7/dev8 and dev68 landed without a version bump; per-build detail is in
git history.)

### New Features

- **Humidifier and leak tests** — Settings → Fixtures & Softener → Humidifier
  offers two ways (dev72; the add-on no longer switches the humidifier itself):
  *Wait for a gap in its cycle* — scheduled tests learn from the running
  sensor's HA history how long it stays off, start in a gap long enough for the
  test, and stop ("Not run — humidifier started") if it starts anyway, trying
  the next gap within the hour. *Hold signal for an automation* — each test turns
  on `binary_sensor.water_monitor_leak_test_hold` from 20 s before the valve
  closes until 2 minutes after it reopens (45 minutes at most); the bundled
  blueprint (or your own automation) pauses the humidifier and starts it again
  afterwards, also after a restart. Leak Test History (Valve & Tests) explains
  each test with it. A failed test stays failed and still alerts. If dev71's
  pause was on, choose *Hold signal* again once the automation is set up
  (migrations 20260913-14). The running-sensor list has a search box.
- **New History page** — one date range (Today, 7 days, 30 days, 6 months,
  1 year, All or Custom, with ‹ › to step) drives the totals, the chart and the
  list together. Tap a bar or a day to open it, with Back to the range. Events
  open in a side panel beside the list (full screen on phones): pick the
  fixture from one-tap buttons, Confirm guess, Save & next (j / k to move), no
  page reload. Each device reopens History on the range it last picked. Leak
  Test History moves to Valve & Tests, and Reprocess range to Settings › Data
  Retention.
- **Softener gallons until regen** — the monitor learns how much water your
  softener treats between regenerations and publishes five sensors to Home
  Assistant (`sensor.water_monitor_softener_gallons_until_regen`, `_gallons_since_regen`,
  `_gallons_per_cycle`, `_next_regen`, `_last_regen`). Settings → Water Softener
  takes an optional gallons-per-regen figure to use instead (migration 20260911).
- **Simpler Settings** — no more ⚙ Show Advanced switch. Settings are grouped
  as Your home / Water circuits / Device / Preferences / System, and each
  circuit has Basics, Alerts & Shut-off, Learning and Hardware tabs; rarely
  used cards fold closed and show their current value. The fixture checklist,
  re-train / re-fit, duplicated-span rebuild (Water Use) and Reprocess range
  (History) no longer need the `dev_tools` option. The leak-test schedule moves
  to Settings, automatic backup to the Backup page, and phones and people are
  picked from Home Assistant instead of typed.
- **Home / Away / Plumbing work on the Dashboard** — Plumbing work keeps 15
  minutes of flushing out of fixture training on every circuit.
- **Shorter setup wizard** — units are on the Your home step, Back goes to the
  previous step, the progress bar matches the screens, the fixture checklist
  and learning-period length are shown before you finish.
- **Softener timers that ignore daylight saving** — Settings → Water Softener
  asks whether the softener's clock changes for daylight saving. If it doesn't,
  the regeneration window moves an hour on the house clock with the season, so
  regenerations are still named after the clocks change.
- **A humidifier fill too small for the meter still counts** — at rest the
  booster pump holds the pipes pressurised, and a draw empties them before the
  pump starts, so the pressure falls at a rate set by that fixture's own flow.
  A fixed appliance such as a humidifier falls at almost the same rate every
  time. Once you have labelled a dozen of its draws, that rate is checked after
  the usual comparison: a draw it could not name, or named as a fixture that
  never falls that slowly, is named after it — including small fills that end
  before the pump starts, which used to be set aside as too slow for the meter.
  Like the toilet check, a humidifier verdict is dropped when the draw does not
  fit your labelled fills. When a tap or another bigger draw ran alongside a
  fill, the bigger one gets the credit; a long fill at the humidifier's own
  flow stays a humidifier. The flow check reads only the stretches where the
  pump is not refilling the pipes, so a short fill is no longer mistaken for
  a bigger flow, and a draw with two fixtures in it has no steady flow rather
  than a made-up one. Each event's technical details on
  History show its pump-off fall. It needs the ESP's waveform capture, which the
  add-on keeps for 60 days, so older draws have none.
- **The review card asks about ten events a week, then goes away** — picked
  from the past seven days, only ones the app is under 80% sure of. Answering
  or ignoring one takes it off; nothing replaces it until next week's set.
- **Your labels on too-slow-to-meter draws count for their look-alikes** — a
  draw below what the meter can measure is set aside as not real use. Label two
  of them as a fixture (an ice maker's fill, say) and draws that closely match
  are kept as real use and named after them; remove the labels and they go back.
- **A newly learned model re-checks the last four weeks** — including its
  predecessors' confident calls, so a fixture you started labelling recently
  reaches events an earlier model named before it knew that fixture.
- **History's sparkline height is the draw's flow** — five sizes, each holding
  about a fifth of the circuit's real events, fitted daily to your own home
  (from 50 events, fully its own at 250); a garden hose reads full height.
  Settings → Dev Tools shows each circuit's cut points.
- **Tell it which fixtures you have** — a checklist under Settings → Dev Tools.
  Untick a fixture your home does not have and the add-on stops naming it:
  events it would have called that read as *Other*, and it leaves the label
  lists, until you tick it again; your own labels are never changed, so
  ticking it back restores what it knew. Three fixtures the old sensor could
  not tell apart are back as optional entries — ice maker / fridge water,
  humidifier, garden hose — off to begin with; tick one and you can label it
  yourself, and the learned matching picks it up from your labels.
- **It can tell a washing machine filling from a toilet flushing** — a washer
  fills in stages, and the middle stage moves about as much water, about as
  fast, as a flush. Judged on its own it is a flush; judged alongside the draws
  around it, it plainly is not. The add-on now takes that company into account
  before calling something a toilet, and hands the doubtful ones to the part
  that learns your home. A flush on its own is unaffected — on the reference
  home this changed none of the confirmed toilets.
- **It measures how fast a fixture runs, not just how much it used** — a short
  top-off that spends half its time not flowing averages far below the rate it
  actually runs at, and a single momentary spike is not that rate either. The
  add-on now records the rate a draw settles at, which depends on the fixture's
  valve and your water pressure rather than on how long it happened to run.
  Recognition improves most where two fixtures use similar amounts of water at
  similar average rates. Draws recorded before this update are measured from
  their stored waveform where one exists.

- **It learns your home instead of being tuned to one** — the add-on now fits
  its own classifier from the labels you give it, rather than relying on
  thresholds hand-tuned against a single house. Tested against four simulated
  homes with differently-shaped fixtures, the fitted model held its accuracy
  where the fixed thresholds lost 13–18 points. Until a home has enough labels
  the previous matching still runs, so nothing changes on day one.
- **It notices what else was running** — a 1.5 L draw is a dishwasher fill or a
  tap run depending entirely on whether three more like it arrive over the next
  hour. The add-on now reads that rhythm. It needs no labels and no setup, and
  it helps most where fixtures are unusual — which is exactly where fixed
  thresholds do worst.
- **It tells you when a fixture starts using more water than it used to** — a
  toilet flapper that stops sealing keeps producing perfectly ordinary,
  correctly-labelled flushes; they simply get bigger, and a leak of that size
  can hide for months. Each fixture is now measured against how it behaved when
  it was first seen, and that reference is never quietly updated — which is the
  only way slow change is visible at all. If you repair the fixture, one button
  starts the measurement again.
- **A short weekly list instead of a standing chore** — events the add-on could
  not identify confidently are collected on Water Use, capped at a dozen, and
  chosen so your answers teach it the most. Ignoring them is free; they keep
  their best guess either way.


- **Winterized circuits** — mark a circuit as drained for the season and the
  add-on stops recording use, running leak tests, and learning pressure for
  it, instead of reading the empty line as a catastrophic pressure loss. Turn
  it on *before* draining; turning it off resumes with a short quiet period.
- **Help page** — what each button does and when to use it, organised by task.
  Covers the two easy-to-get-wrong orderings: set the winterized toggle before
  draining, and rebuild fixture grouping *before* re-fitting rules.
- **Keep a label, stop learning from the event** — a checkbox in event details
  separates "this label is right" from "learn from this shape", for correct
  labels over messy events (a dishwasher fill with a tap running across it).
  Previously the only way to exclude one was to mislabel it.
- **Nightly meter reconciliation** — every night the add-on compares the water
  it recorded against the flow meter's own running total for the same day and
  reports the gap. It is the only check measured against something the add-on
  did not produce, so it can catch events that were never recorded at all. It
  reports and never rewrites; gap direction is part of the finding.
- **Download a study snapshot** — a copy of the data stamped with the version
  it came from, for offline analysis. Cannot stall the app or run during a
  rebuild.
- **Leak-test line refills are tagged, not counted** — a scheduled test's
  valve reopen refills the pipes through the meter, which logged as an
  ordinary small draw. Events in a test's reopen window are now tagged
  "🔧 Leak test — line refill", removed from totals and from fixture learning,
  with their own Note filter. Unlike other not-real-use verdicts these stay
  **visible** — a refill that grows is worth noticing. Capped at 1.0 L per
  test, and a test that already detected water in use attributes nothing.
- **Overnight pump watch replaces "Too short to judge"** — ruling on pump
  behaviour needs ~3 recharge cycles, far longer than a deliberately short
  test window, so quiet-pump homes saw that message forever. Rows the
  in-window check can't rule on now answer from the nightly 3-hour pressure
  watch: "Quiet overnight" or "⚠ Pump busy overnight". In-window verdicts
  still win when the test itself could rule.
- **256-point signatures** — stored flow/pressure shape signatures widen
  64 → 256 points so long events stop collapsing into rectangles (at 64 pts a
  45-min shower got one point per ~42 s). Cluster weights rescaled so total
  shape weight is unchanged; migration 20260556 regenerates stored signatures
  from each event's hi-res waveform where finer.
- **Edge signatures in the k-NN matcher** — events store fixed-*time*
  onset/offset shape vectors (32 cells × 1 s each end;
  `events.onset/offset_signature_json`), which align valve ramps and fill
  tapers across differing durations. A new first matcher tier
  (`match_source='active_flow_edges'`) uses them when query and neighbours
  both carry them. Toilet recall 0.783→0.870, shower 0.878→0.927, tap
  0.429→0.486. Migration 20260557 backfills history.
- **Embedded-fixture (composite) detection** — sustained events are scanned
  for draws superimposed on their baseline (a mid-shower flush) and annotated
  "Contains: toilet ×2 (~9 L)". Annotate-only: parent volume and label never
  change. The classifier can also emit `other`, and the k-NN uses time-of-day
  (`app/composite_detector.py`; migration 20260548).
- **Dishwasher-cycle detector** — a chain of ≥3 small gentle fills within
  30 min is recognized as a dishwasher run, fixing concurrent
  washer+dishwasher overlaps that left fills unlabelled.
- **Fingerprint label propagator** — a match tier between rules and the k-NN:
  an event whose un-normalized stored waveform closely matches a user-labeled
  event inherits that label (self-calibrating threshold, user-labels-only
  library so no drift; `app/fingerprint_matcher.py`; migration 20260552).
  Applies only to events ≥2 L effective — it was validated on coarse-meter
  data whose sub-2 L draws never became events, and every sub-2 L stamp was
  later overturned.
- **Toilet physics veto** — a toilet label from any tier is dropped to "Other"
  when the event can't be a single cistern refill: volume floor, era-based
  flush cap from `home_profile.build_year` (EPA 1994 / 1982 / pre-1982 tiers,
  Settings toggle), peak-flow floor, segment count (migration 20260555).
- **Rising-pressure phantom detector** — short flow bursts driven by a
  city-pressure rise were counted as real water. A per-event flow↔pressure
  correlation separates them (real demand pulls pressure down; a rise phantom
  tracks the ramp); fires only under 1 L / 120 s so it stays below the
  leak-detection suspect bar. Includes a one-time backfill (migration
  20260554).
- **Anomalies surface** — flagged events were previously invisible. Now a
  History `?filter=anomaly` view, reason badges (high use / estimated / large
  draw), an "Unusual event" modal section with Mark reviewed, and a dashboard
  card that never ages out. **Two-option review** records intent: ✓ Normal use
  (feeds future baseline refits) vs ❓ Don't recognize it (held out of every
  refit, so an unidentified draw can't widen "normal"); a later relabel
  supersedes the verdict (migration 20260553).
- **History filter bar** — date, duration, avg flow, ΔP and volume min/max
  sliders plus fixture and note dropdowns, all pushed into SQL so the recency
  limit counts matching rows and old matches never vanish. The Shape column
  was removed and the sparkline moved into the Volume cell.
- **Self-healing event hygiene, on by default** — the background pass that
  re-imports garbled events also shrinks inflated single events, reaches the
  `sparse_envelope` events it was built for, and is atomic: a failed
  re-import restores the deleted events verbatim, so a failure can never lose
  water. Anomaly-flagged events are never touched (migration 20260549).
- **Irrigation zone-switch cross-talk cleanup** — zone-valve water hammer was
  logging tiny phantom main-circuit events. A pressure-swing-ratio
  discriminator (irrigation ÷ main ≥ 1.3) in the importer flags and zeroes
  them under a frozen ≤1.5 L cap, so a larger draw is never zeroed. Audited
  in `cross_talk_audit` and revertible (migration 20260550).
- **Volume guardrails** — a degraded event's envelope estimate is capped at
  max(1.5 × flow-integral, 2 L) (an audit found 2.86× inflation), and a
  would-be phantom carrying ≥10 L is kept and flagged for review rather than
  silently zeroed. Migration 20260551 restores already-zeroed large draws
  through the volume ledger.

- **Each fixture is judged against its own normal** — an event was called
  unusual when it beat the circuit's 95th-percentile draw, which on a home where
  most events are toilet flushes puts that line near 17 litres and flags nearly
  every shower. An event that is labelled or matched as a fixture is now
  compared with what *that* fixture normally uses: a toilet that starts taking
  more per flush, or a washer that fills a gallon heavier, is flagged even
  though both are small next to a shower, and an ordinary shower is not. A draw
  that fits no fixture, or a fixture with fewer than 30 examples on file, still
  falls back to the whole-home rule, and a runaway that happens to look like a
  shower (a hose left on, a fill that never stops) is still severe once it
  passes three times the shower's normal ceiling. History shows these as
  "⚠ Unusual for this fixture", and existing flags are re-judged once on upgrade
  (migration 20260903; 256 → 79 on the developer's system) — dev57.
- **"Unusual" now means unusual, and reviewing it teaches the app** — the
  per-fixture line was a 95th-percentile band, which by construction flagged the
  top 5% of *normal* use (2 a day here) and, being two-sided, called a 0.1 gal
  draw "high use". The line is now the fixture's p99 × a margin the sensitivity
  level sets (Low 2× / Medium 1.5× / High 1.25×); marking an event **Normal use**
  raises that fixture's line to it and makes its hour known; nothing is judged
  while the home is training or re-learning; a fixture at an hour it has never
  run ("⚠ Unusual time for this fixture") and a draw unlike anything the home
  has labelled or matched ("⚠ Unusual — new pattern": a power washer typed as a
  shower no longer slips through) are new channels that never authorise a
  shut-off and stop asking once you answer. The two "Anomaly score" fields are
  gone (nothing read them any more). Migration 20260904 re-judges the flags
  (121 → 9 on the developer's system) — dev58.

### Booster-pump and supply-change support

A booster-pump install on 2026-07-19 turned a static ~43 PSI supply into a
53–65 PSI recharge sawtooth, invalidating the static-supply assumptions behind
the pressure detectors and moving every fixture's measured shape. This arc
makes the add-on survive that.

- **Pump-aware supply profile** — the setup/settings supply question gains
  "City water with a booster pump" (`city_pump`), with the well home's +7
  calibration days. New resolver `config.pump_mode_effective` (per-circuit
  override → supply answer → banner-confirmed detection). Answer provenance is
  stamped only on real changes; moving off a pump supply disarms pump state
  (migration 20260558).
- **Nightly pump-regime detection + confirmation banner** — a background
  worker analyzes each circuit's quiet-hour window with a study-validated
  cycling detector (`app/pump_regime_math.py`; 13/13 pre-install nights
  negative, 2/2 positive) and records per-night verdicts. Detection never
  silently changes behavior: a dashboard banner asks "Booster pump detected —
  is that right?" and only confirming activates pump mode.
- **Pump-recharge storm absorber** — on confirmed pump homes a `pump_recharge`
  artifact class claims the brief recharge slugs ("🔄 Pump top-up — not real
  use") and replaces the two detectors whose static-supply premises are false
  under a sawtooth, so a real draw coinciding with a recharge upswing can no
  longer be wrongly zeroed. Offline replay: 85–88% event-count reduction with
  zero labeled-real events lost.
- **Pump-mode live-detector gates** — in confirmed pump mode the detector stops
  opening *pressure*-initiated events while the supply is mid-sawtooth,
  killing the blip-opened wrapper events that swallowed real draws and
  double-counted their water. Flow starts are untouched and remain the primary
  trigger; firmware trickle detection is independent, so nothing here can mask
  a leak.
- **Pump-assisted leak detection** — the pump becomes a leak sensor. On
  detected nights the regime worker estimates leak rate from recharge cycles,
  shows a "💧 Leak watch — ~X gal/day" tile, and fires a notify-only
  `pump_leak` alert when the estimate holds ≥20 L/day for 3 consecutive nights
  or the cycle period shrinks >30% week-over-week. After each valve-closed
  leak test, a cross-check reports whether the *untested* circuit kept
  recharge-cycling — "the leak is on the other line, upstream of the valve, or
  in the pump's own check valve" (migration 20260559). A cross-check failure
  can never affect the test's own result.
- **Low-pressure alerts** — sustained low pressure while an irrigation zone
  runs warns that sprinkler heads may not pop up fully (with fill grace after
  zone start and after any ≥30% flow step). On armed pump homes, 5 minutes
  below the pump floor fires "pump may have lost power/faulted" — unless heavy
  flow is running, which branches to "pump can't keep up with demand". The
  floor gets a measured one-tap suggestion in Settings (migration 20260560).
- **Supply-pressure-aware classification** — recognition had quietly degraded
  (unmatched share of ≥2 L events rose 16%→35%) because both k-NN exemplars
  and frozen rule bands were fitted on old-pressure physics. Four pieces:
  `pre_event_pressure_psi` becomes a k-NN feature (scale 1.5 by LOO sweep,
  median-imputed so unknown pressure is distance-neutral, never a phantom
  "0 PSI" outlier); a supply-regime tracker samples idle-line pressure into
  daily medians and detects sustained shifts (migration 20260564); rule
  calibration is fitted once **per regime** (migration 20260565); and a
  dashboard banner plus Settings action run a one-tap re-fit and reclassify.
  Nothing adapts silently, and firmware leak/trickle safety is untouched.
- **Pressure-invariant matching rung** — a final ladder rung classifies on
  fixture *shape alone*, with every pressure-derived feature excluded. This is
  the durable answer to the failure that motivated the milestone: the pump
  moved toilet ΔP from 4.4 to 11.3 PSI at an unchanged 4.9 L flush, and 800+
  events went unnamed for twelve days. Trained on pre-pump labels and tested
  on post-pump events, it scores 0.750 accuracy / 0.856 coverage / 0.96 toilet
  recall against 0.250 / 0.423 / 0.15 for the pressure-drop tier. It runs
  **last**, so a home with a stable supply sees identical verdicts. Matches
  are recorded as `knn_invariant`; it abstains rather than guessing and cannot
  emit `other`.
- **Fixture grouping can be rebuilt after a supply change** — clustering died
  outright after the install (weekly assignment 75% → 0%, silently, because
  the startup replay reads only events that already carry an assignment). A
  new "Rebuild fixture grouping for current pressure" action re-seeds clusters
  from pump-era events, and an empty replay pool now logs a loud warning
  naming the fix. The rebuilt space excludes every pressure-derived feature —
  under a constant-pressure pump those describe the pump, not the fixture (the
  pressure-vs-flow² correlation fell 0.72 → 0.06 across the install). Measured
  0% → 100% of trainable pump-era events grouped. The feature mode is
  persisted (migration 20260568); pre-pump groupings are kept as history.
- **Anomaly baselines follow a supply change too** — regime recalibration was
  re-fitting classification rules but leaving usage baselines fitted on
  pre-pump usage, so a pre-pump toilet envelope flagged every normal post-pump
  flush. Recalibration now also re-freezes usage baselines and re-scores
  anomalies, fitting on the pinned pump-era anchor with per-type fallback to
  the all-time fit when the era is too thin — and the overall percentiles fall
  back below 30 era events, deliberately the same minimum the shut-off gate
  requires. Every freeze snapshots the previous state (migration 20260569,
  10 deep per circuit) so a bad refit is revertable.
- **Label re-import + calibration guardrails** — the History Archive import
  gains a **labels-only** mode that merges just the archive's user-labelled
  events, with features intact (blanking pressure columns looks conservative
  and is the opposite — a NULL becomes a fabricated "0 PSI drop"). Labelled
  pool 238 → 616. Two guardrails ship with it: a fit may now *tighten* a
  threshold freely but may only *loosen* it within a bounded factor of the
  shipped default (a percentile fit over fragment-polluted pools had produced
  a 2.13 L "big shower" floor against a 30 L default), and the do-no-harm gate
  now requires the frozen default to win by ≥2 events **and** 5% of the test
  set before a fit is dropped, instead of discarding fits on a coin-flip
  one-event difference.
- **Same-circuit overlap guard** — one circuit can only have one event at a
  time, so overlapping same-circuit events mean the same water was recorded
  twice. A guard at the event-write chokepoint zeroes a reconciling wrapper
  through the volume ledger with a "⧉ Duplicate — not extra water" verdict;
  user-labeled wrappers and ambiguous partial overlaps are kept and
  audit-flagged only, because over-counting beats silently dropping real
  water. Migration 20260561 sweeps history once (~3.7 kL recovered here);
  decisions land in `overlap_audit`.
- **Leak test rework (firmware 3.13.2 + add-on)** — driven by a controlled
  drip experiment. Firmware: a failed test no longer raises a safety fault
  (the water stays on — a fail is informational; the trickle detector still
  owns auto-shutoff); tests refuse to start while water is flowing and abort
  if the meter registers pulses before the valve seals; the settle now runs
  *after* the closed end stop instead of a flat 60 s that also covered travel;
  and the decay at threshold crossing is classified by fall **rate** (≥2 PSI/s
  → "demand detected"; measured: flapper 0.04 PSI/s, a real 214 mL/min leak
  0.37, a toilet flush 5–12). Add-on (migration 20260563): rows record the
  firmware's post-settle baseline instead of a pre-close read that folded the
  close transient into every drop; new settle-loss / monitored-window /
  threshold columns; an estimated leak rate from decay × per-circuit
  compliance rendered as gal/day; and a 120 s post-reopen watch that relabels
  a failure amber "Aborted — water in use" when the refill slug is ≥1 L.
  **Dismissible failures**: a reviewed, benign failure can be marked "Ignore"
  — amber rather than red, reversible, never altering the record (migration
  20260562).
- **Large backups no longer depend on browser uploads** — HA's ingress proxy
  rejects big uploads before the add-on sees them, failing exactly when a
  backup matters most. The add-on now maps `/share` and exchanges large files
  there in both directions, with strict filename validation. The upload path
  also fails clearly now instead of showing a cryptic "not valid JSON".
  Requires one add-on restart after updating for the mapping to appear.
- **Older examples carry less weight** — pattern matching prefers examples
  from the same supply era as the event being identified, judged by when the
  events happened rather than by today's date, so an answer doesn't drift.

### Performance and reliability

- **The add-on now runs on Debian** — the learned classifier needs
  scikit-learn, and on the previous Alpine base that library could not be made
  to work: it publishes no build for Alpine's C library in any version, and
  Alpine's own packaged copy is built against a numeric library too old for the
  clustering engine to use, so installing one broke the other. On Debian every
  piece installs as a tested, version-pinned build. Nothing about the add-on's
  behaviour changes; the image is somewhat larger and the first rebuild takes
  longer. On 32-bit systems (armv7/armhf/i386) no such build exists for either
  library, so those keep the previous matching, exactly as before.
- **Database work is single-threaded** — the add-on shares one SQLite
  connection while database work was spread across a thread pool; two threads
  touching it at once corrupt each other mid-statement, which killed a
  fixture-grouping rebuild and broke the History page. All of it now goes
  through one worker, long startup work runs in slices so pages stay
  responsive, and a build-time check keeps it that way.
- **Usable seconds after a restart** — a restart used to lock the interface
  for ~3 minutes behind a spinner with no explanation (the notice that should
  have appeared could never fire, and the landing page wasn't covered by it).
  Both fixed; pages now return in ~20 seconds with the slow pass finishing in
  the background. Only Download Study Snapshot still waits, and says so.
- **Label re-derivation is incremental** — every restart re-derived labels for
  all ~5,400 unlabelled events and changed almost none. Each event now records
  which inputs produced its label, so a restart re-checks only what could have
  moved. Saving a label used to trigger a full pass too, which made the whole
  thing pointless in practice; a label now re-checks only the events it could
  plausibly affect. Measured: 80 s → under 1 s, and a restart after labelling
  85 s → 72 s. A new build or rules re-fit still forces a full re-check, but
  it drains in background slices, newest first (157 s of startup churn → 14 s).
- **History no longer starves when hidden artifacts dominate** — the "hide
  not-real-use" toggle was applied *after* the 100-row recency limit, so a
  burst of artifact events crowded real ones out of the page (~18 visible).
  The exclusion now lives in the SQL WHERE.
- **One recalibration at a time** — recalibration can wait minutes on other
  database work, and every click during the wait used to queue another full
  run. Extra clicks are now declined.
- **An interrupted rebuild says so** — a fixture-grouping rebuild cut short by
  a restart leaves the grouping half-finished; Settings now shows that, with
  its start time, next to the button that fixes it.

### Accuracy and data integrity

- **Full raw-sensor audit fixes** — the 2026-08-14 audit replayed all 6,124
  stored events against 91.6 M raw recorder readings; the fixes land app-side.
  The largest: 619 events shared a single ESP waveform capture with another
  event, invisible to the earlier repair because a shared capture usually
  overwrites both peaks with the same plausible value. A startup sweep now
  finds groups by array identity, keeps the claim on the event whose duration
  best matches the capture span, and de-enriches the rest — foreign peak/ΔP/
  delay cleared, contaminated signatures NULLed rather than relabelled, since
  "software" would launder a wrong shape under a trusted label (migration
  20260804). Alongside: time-of-day features computed in the home timezone
  instead of UTC (day-of-week was wrong on 30% of events; migration 20260801),
  `hydraulic_resistance` recomputed when ESP enrichment overwrites ΔP
  (20260803), `true_avg > peak` clamped at write time (20260802),
  `other_valve_open` able to record a confirmed "no", leak tests storing a
  sustained-drop figure from the full-resolution sensor, honest per-channel
  seconds axes on the waveform chart, an annotate-only
  `registration_est_litres` estimate for low-flow meter under-registration
  that touches no total, and daily summaries healing via a nightly dirty-day
  marker with no lookback limit (event counts were stale on 19% of days).
- **Measurement provenance moved into data** — a conformance review closed the
  remaining audit gaps. Cycle-detector outputs no longer feed rule fits at all
  (they are gated by the very bands being fit, so their labels could walk a
  band wider). Leak-test measurement gained a quality gate — minimum samples
  per phase, a measured noise floor, a sustainedness figure separating a held
  drop from a recovered dip by shape, and retained raw samples; when the
  measurement is indeterminate the leak-rate estimate is not computed at all
  rather than silently falling back to the raw two-point drop. The
  meter-registration correction curve moved out of code into a versioned
  `registration_curve` table, explicitly marked **unvalidated**, with every
  estimate stamped with the curve version that produced it and new
  `meter_anchor_points` / `utility_register_readings` tables holding the
  physical reference data it must eventually be anchored against (migration
  20260807; band table in `docs/audit_2026-08_registration_curve.md`).
- **Volume-accounting repairs** — driven by a full audit against raw history.
  The measurement chain is healthy (±1% per event); the errors were all
  downstream. A user-labelled 685 L draw counted as zero is restored — the
  History modal pre-checked its classification boxes from *automatic* flags
  and posted them back as manual verdicts on any save, so opening an event
  could silently promote an auto flag into a permanent one. The boxes now
  submit only when toggled, and a real fixture label reverses any zeroing
  verdict. The pulsing-supply estimator's 1.5× ceiling was itself the
  inflation (worst case: 2.01 L measured, 335.88 L reported) and is now 1.0×,
  with the two paths that bypassed it routed through. Overlap de-duplication
  stops dropping real water — a wrapper now keeps whatever its children don't
  account for (704.7 L of irrigation had been zeroed). Classification failures
  are recorded as `no_tier_matched` instead of leaving 933 events unmatched
  with no reason at all, which had made a 12-day cluster outage invisible.
- **The booster pump's ~1 Hz control ripple is no longer read as failing
  supply** — it satisfied every pulsing-supply gate while the meter stayed
  accurate, taking degraded events from 0 to 27–68/week. Exempted only inside
  the pump era, anchored to a pinned `pump_era_start` (migration 20260566)
  rather than live pump state, because pre-pump genuine pulsing occupies the
  same period band.
- **Bad dishwasher labels no longer teach the system** — the automatic
  "dishwasher cycle" label was wrong more often than right (9 of 19 correct
  before the August outage, 1 of 10 after the last re-seed), and because those
  labels are also training data the fitted dishwasher flow band had stretched
  3.75 → 8.32 L/min over three re-fits. Affected events are marked "don't
  learn from this" (migration 20260805) and skipped by every learning path;
  nothing about the events themselves changes, and reviewing one restores it
  immediately since a user label is ground truth. A later sweep extended the
  quarantine to all remaining unreviewed machine labels with no time bounds
  (migration 20260806).
- **The fake-dishwasher grouping rule is turned off** — the loose rule that
  invented dishwasher cycles out of chained faucet bursts now requires each
  candidate fill to look like a fill (flow variability ≤1.6, ≥40% of the draw
  at steady state). Validated against three months of reviews: keeps 8 of 9
  genuine pre-outage cycles and rejects the burst chains. This closes the last
  channel still minting bad labels into the learning pools daily.
- **Slow steady draws stop reading as toilets** — the flush rule accepted any
  peak above 5 L/min, but a real flush valve dumps at full line rate: all 90
  reviewed genuine flushes peak at ≥7.1 L/min while the mislabeled square
  draws sit at 5–7.5. The peak floor is now 7.5 L/min (keeps 89 of 90 genuine
  flushes; precision 0.81 → 0.87) and stays calibratable. This also explains
  why do-no-harm kept refusing the fitted toilet band three re-fits running —
  the band was being fit partly on those mislabeled draws.
- **Honest waveform timing** — flow and pressure are sampled at different
  rates and the event chart was stretching both to the same width. New events
  record each channel's real span so a pressure dip lines up with the flow
  that caused it, and the hi-res upgrade now runs whenever the capture can
  draw an honest axis (~93% of events) instead of being blocked by an
  always-true point-count check left over from 32-point signatures.
- **Daily totals could drift away from the events behind them** — the daily
  figure is a cached number, and only one of the twenty-odd paths that change
  a day's water ever told it to refresh. A reprocess, a recompute, a duplicate
  cleanup or an overlap resolution left that day's total frozen at its old
  value, permanently, because a finished day is never recalculated on its own.
  Measured here: 17 of 92 days disagreed with their own events, 468.5 L in
  total, the worst day off by 93 L. Every volume change now flags its day for
  recalculation, removing a duplicate event now takes its litres back out of
  the running totals instead of leaving them behind, and migration 20260813
  flags the days that already drifted so each is recalculated once. Your
  stored events are not altered — only the cached daily figure is rebuilt from
  them.

### Security

- **Text you did not write could run as code on your own pages** — a fixture
  name, a History link someone sent you, and the add-on's own web address were
  each dropped into a page's scripts without being made safe first, so a value
  containing the right characters could end the script early and run whatever
  came after it. Home Assistant displays the add-on inside its own page, which
  means such code ran with your Home Assistant session rather than in a
  sandbox. One shared fix closes all three.
- **A file left in the shared folder could take over the add-on, with no Home
  Assistant account at all** — the Backup page listed `/share` archives by
  assembling raw HTML around each filename, so a crafted name ran the moment
  the list was drawn. Any other add-on able to write that folder could plant
  one. The list is now built as plain text that cannot execute.

### Bug Fixes

- **Leak test results survive a restart, an Abort and a double click** — a test
  the add-on restarted or updated during keeps its real result and alert instead
  of reading "Stopped manually"; a retry still owed that night is kept, and no
  second test is planned for the same day; Abort after a test has ended no
  longer drops its alert; **Run now** twice starts one test (migration 20260915).
- **Fewer stray leak tests** — water used after a pass or a stop no longer
  brings the test back 15 minutes later; "water in use" deferrals count toward
  the night's three tries; **Run now** never moves the schedule; a test is kept
  clear of the softener regeneration for its whole length, also across
  midnight; saving the schedule plans the next run, so switching it on no
  longer starts a test within a minute; a test that never closed the valve no
  longer hides the next small draw as its refill. When every try is stopped by
  a sudden pressure drop with almost no water through the meter two runs in a
  row, the notice suggests a toilet refilling on its own (worn flapper).
- **A draw during a leak test is no longer reported as a leak** — when pressure
  holds steady and then drops all at once, a fixture opened. The test shows as
  "Aborted — water in use" and a scheduled one tries again 15 minutes later, up
  to three tries a night. A drop that starts right away still alerts, and is
  tested once more to confirm. Past tests are re-read too (migration 20260912).
- **Leak tests run at the hour they picked** — midnight was read as "not set",
  which moved the test to 5 am; and a "water in use" retry could be overwritten
  by the next day's test.
- **Separate draws no longer merge after a late pressure dip** — the dip could
  be stored as zero or less, which kept the event open. On 9 December that
  turned half a softener regeneration into a 75-minute shower.
- **A toilet flush during a softener regeneration no longer splits it** — the
  flush stays a toilet and the regeneration is still named (1 November went
  unnamed; 1 October lost its last 20 minutes).
- A weekly re-train that reproduces the same model no longer re-checks every
  stored verdict.
- **Re-running setup no longer wipes your fixtures** — re-confirming the same
  ESP device keeps fixture groups and learning (a different device still
  starts over), and the device-check page can no longer be opened once setup
  is locked; just loading it used to delete every fixture.
- The debug log notes a held-back pressure start once per episode, not about
  ten times a second for up to a minute after every draw.
- **Labelling no longer stalls the background re-check** — each label sent
  thousands of older draws back into the queue, so a new version's fixes never
  reached them while you labelled. A label now re-checks only its 200 most
  similar draws, and half of every hourly batch goes to the oldest waiting
  draws — dev64.

- **Starting the add-on re-checks the draws from the hours it was off** — that
  catch-up was being undone straight after it ran, so those draws kept the
  verdicts they had before their later context arrived — dev63.

- **A new learned model re-checks the events it might now answer
  differently** — that list was being discarded when the model changed over
  (weekly or Re-fit now), so older verdicts stayed as they were — dev62.

- **A humidifier's or ice maker's small, regular top-ups are no longer read as
  a dishwasher run** — fills slower than 1 L/min no longer count towards a
  dishwasher cycle; a real dishwasher fill runs at about 2 L/min or more — dev62.

- **Catching up on history no longer adds a draw the live recording already
  has** — the two record one draw with different start and end times (the live
  one often starts when the pressure drops, before any water flows), so the
  duplicate check, which compared times, let a second copy through a few times
  a week. It now checks where the water actually flowed, and waits a few
  minutes after a draw ends before looking. Any copy that still gets in is
  removed by an hourly cleanup, so Water Use no longer asks you to rebuild
  them; your labelled events are never touched — dev61.

- **The same water is no longer recorded twice on one circuit** — a dishwasher
  run could be stored both as the individual fills the add-on saw live and as a
  single long event covering all of them, so a day's total counted that water
  twice. The check that refuses a duplicate looked at one stored event at a
  time, and each individual fill is short enough next to the long one to look
  like a harmless fragment, so every one of them was waved through and the long
  event was written on top of the lot. It now weighs them together: once the
  events already on file account for half of the span being added, the add-on
  recognises the water as already recorded and declines to add it again.
  Nothing already stored is deleted, and an event you labelled always wins. The
  separate check that decides whose litres count when an overlap does slip
  through now also gets a second look at a run as later fills arrive, instead
  of settling the question on the first one and never revisiting it. That check
  can only ever move water it discounted itself: if a fill is later rebuilt from
  history the long event takes those litres back, but a run some other check had
  already set aside as not-real water is left exactly as it was. Upgrading
  cleans up what had already accumulated: on the developer's own system 165
  double-counted runs, about 260 litres, were reconciled, while runs holding
  labels set by hand were left untouched — dev55.

- **A rebuilt run keeps the water the live recording missed** — when the add-on
  catches up on Home Assistant history and finds a long draw it has already
  recorded as separate fills, it no longer refuses the whole thing: it splits the
  reconstruction around what is already on file and adds only the part nobody
  recorded, as its own event. A fill that stands alone between two recorded ones
  comes back as a draw; a few seconds of pressure sag around a recorded fill does
  not. If the recorded events already account for the water, nothing is added
  — dev56.

- **A "counted elsewhere" verdict now sticks** — when two recordings of the same
  draw overlapped, the add-on correctly zeroed the duplicate, but a later re-store
  of the same event, un-ticking a classification box or recomputing volumes
  could quietly hand the water back, so the same litres were counted twice again
  (49 events, about 300 litres on the developer's system). That verdict is now
  pinned to the event and survives all of those; it is released only when the
  other recording disappears, at which point the water returns to the event that
  is left. Labelling such an event says what it was — it does not count its water
  twice. These events no longer show as "not real use": History says
  "Duplicate — not extra water", or "Partly duplicate" with the litres that do
  count — dev56.

- **You can see, and fix, water that is still counted twice** — Water Use says
  when overlapping events on a circuit both still count their water and how
  many litres that is; developer tools list those spans and offer **Rebuild
  duplicated spans**, which rebuilds up to ten of them from Home Assistant
  history in one press, never removing anything you labelled. A rebuilt day's
  total now refreshes right away instead of after the nightly pass — dev56.

- **Labelling an event re-judges it, and "Normal use" is reachable** — giving a
  flagged event a fixture label left it "Reviewed — was unusual" with no way to
  say the use was normal: the verdict buttons were hidden unless the event was
  still unusual, and Save re-sent the label even when it had not changed, which
  wiped a verdict you had just set. The label now re-scores the event (and any
  fills grouped with it) against that fixture's band, the verdict buttons show
  whenever you can edit the event, and Save sends the label only when you
  changed it — dev57.

- **Alert switches and Re-fit act on one circuit** — an alert switch on the
  Settings page could be pointed at the other circuit's alert, and "Re-fit rules
  for current pressure" re-fitted both circuits when pressed on one. Both now
  act only on the circuit they sit under — dev57.

- **Washing-machine cycles are found again after the first 4,000 events** — the
  cycle detectors scanned only a home's oldest 4,000 events whenever they ran
  over the whole circuit (at start-up, in the hourly catch-up and after a
  re-fit), so past that point no load was ever named automatically, and the
  catch-up quietly withdrew the names the live detector had just given. On the
  developer's system no washer had been named since late July. The scan now
  covers the whole circuit — dev57.

- **"Counted twice" says what is actually counted twice** — the Water Use and
  Dev Tools cards summed every event in an overlapping group beyond its
  largest, so a duplicate the app had already zeroed, sitting over three
  fills that never overlap each other, was reported as two of them counted
  twice (162 spans and 731 L on the developer's system; the real figure is 47
  and 404 L, and Irrigation's "8 L" was nothing at all). Only events that still
  count their water *and* overlap each other in time are added up now — dev57.

- **Water Use "last seen" is in your local time** — it showed the UTC clock, so
  an evening event read as tomorrow's date. It now goes through the converter
  History already had, which moved into the shared script so any page can use
  it — dev57.

- **The learned-model note says when the model is not in service** — after
  artifact signing arrived, a model written before it was refused (as
  designed) but the Water Use note still read "a new fit took over … model …"
  for a week. It now says the model is skipped, that the k-NN and fingerprint
  tiers are answering, and that **Re-fit now** under Dev Tools writes a signed
  one — dev57.

- **Re-fit says which bands kept their defaults** — a fixture type read "fit"
  when any one of its bands fit, so a dishwasher whose flow ceiling fell back
  to the shipped default (the fitted value was over the guardrail) looked
  fully fitted for a month while its cycles went unnamed. The re-fit message,
  the calibration notification and the log line now name each band that kept
  its default, and each type the do-no-harm check dropped — dev57.

- **The learned model can improve again** — every weekly re-fit had been
  rejected in favour of the model already running, for weeks, with an identical
  result each time. The check that decides between them was unfair in three
  ways: the reference set of pre-labelled events it was designed to use had
  never actually been connected, the running model was being scored on days it
  had trained on while the new fit was scored on days it had not, and a new fit
  that answered more cautiously was counted as *worse* rather than merely
  quieter. All three are corrected, the reference events are kept out of
  training for both models (a model scored on questions it has memorised wins
  every time — the release gate proved that on the first run), the reference
  set is loaded once from the developer tools, and when the check has nothing
  to measure it keeps the running model instead of promoting an untested one.
  The model already running was fitted before that rule existed, so its first
  comparisons rest on the recent leg alone until the first change-over. Each decision is
  recorded permanently, the weekly re-fit no longer re-runs after every
  restart, and machine-propagated appliance labels are treated as the hints
  they are rather than as your answers — dev51.

- **You can see what the learned model has been deciding** — the Water Use
  page now says when the model was last checked, whether a new fit took over
  or the running one was kept, and how long since anything changed. If four
  weekly checks in a row keep the old model it says so plainly, because a
  model that has quietly stopped improving looks exactly like a healthy one
  from the outside. Developer tools gain **Restore previous model**, an undo
  for a change-over that turned out badly — dev51.

- **Saving a label no longer fails while the add-on is tidying up in the
  background** — the hourly re-check used to hold the database long enough
  that a label saved at the wrong moment came back "NOT saved, try again in a
  minute", precisely while you were doing the one thing that teaches it. It now
  releases the database every few seconds, and a save that does collide waits
  and retries on its own before ever telling you. The same re-check now works
  through old un-decided events oldest-first instead of forever chasing the
  newest, so history that had been waiting since July finally gets its turn,
  and it waits for a busy moment to pass rather than skipping the hour
  — dev51.

- **Every event kept out of training now says why** — about two hundred events
  had been excluded with no reason recorded (an ignore, a degraded reading, a
  suppressed phantom), which is the one thing the quarantine bookkeeping exists
  to prevent. The reason is now written at the moment of exclusion, and
  existing silent exclusions are labelled from their own flags at the next
  start — dev51.

- **The add-on now builds the learned model's reference set itself** — the
  fixed set of your own labelled events that every re-fit is judged against
  used to be created on a developer's machine and loaded by hand, so a second
  home could never have one and its re-fits could never be trusted to replace
  the running model. Once a circuit has about two hundred of your own labels
  the weekly pass pins a set on its own — a quarter of the labelled days,
  capped at 150 events, always sized so the re-fit still has enough left to
  learn from — and keeps those events out of training from then on. It is
  never replaced quietly: when the water supply changes, when too many of the
  pinned events have since been excluded, or when you have labelled twice as
  much as when it was pinned, Water Use asks first, with **Re-pin benchmark
  now** and **Not now**, and a fresh set only takes over at the next
  change-over so the comparison you have is never interrupted. While a
  fixture-health alert is open the add-on holds off suggesting a re-pin, since a
  set drawn then would bake the alert in. Developer tools gain **Pin benchmark
  now** / **Re-pin benchmark**; loading a file stays as the override — dev53.

- **"Stopped improving" now means stuck, not merely unbeaten** — the Water
  Use warning used to fire after any four weekly checks that kept the running
  model, which is also what a good model fairly beating four different
  candidates looks like. It now fires only when the candidate never changed (no
  new labels) or the reference set could not be scored for most of the run;
  four fair contests render as a plain line instead. If the reference set ever
  holds back more labels than a re-fit can spare, the page says so and offers
  a smaller re-pin rather than pausing silently — dev53.

- **Reprocess can now un-duplicate a run the app recorded twice** — a dishwasher
  fill train stored as one three-minute "Other" event with its individual fills
  also stored inside it was impossible to rebuild: the safety check added up the
  water of every event in the span, so the duplicates made it look as if history
  could only account for two thirds of the water, and the rebuild was refused
  *because* the span was duplicated. Events that overlap in time are the same
  seconds of the same meter, so the check now counts each such group once; a
  genuine gap in history is refused exactly as before. Fills the app's own cycle
  detector had tagged also no longer count as events you labelled — they are
  rebuilt with the rest and re-tagged on the next pass, and only labels you set
  yourself hold a rebuild back — dev54.

- **Several separate uses recorded as one long event, and rebuilding it changed
  nothing** — on a home with a booster pump the line pressure never fully
  recovers between draws, so the add-on saw one unbroken three-hour event where
  a shower, a flush and a few taps had actually happened minutes apart. Pressing
  **Reprocess event** rebuilt the very same event, because the rule that stitches
  pulsed flow together had no limit on how long a quiet stretch it would stitch
  across. It now refuses to bridge more than five minutes of genuine idle, so
  those uses come apart into what they really were. Short pauses inside one
  appliance run are untouched, and no water moves — only the empty time between
  draws is dropped. A gap is only treated as idle when the flow history actually
  shows the flow stopping; a sensor that goes quiet mid-draw looks identical, and
  splitting there would have cut a real draw in half.
- **Reprocess could delete an event and rebuild nothing** — asking to rebuild an
  event older than Home Assistant keeps detailed history for deleted it first and
  then found nothing to rebuild from, so the event and its water simply
  disappeared, reported as a success. It now checks what history exists *before*
  deleting anything, and says why it stopped — history too old, gaps in it, or
  only enough to account for part of the event's water. Nothing is removed unless
  the rebuild can reproduce it. This needs no guesswork about your recorder
  settings; it looks at the actual window each time.
- **Reprocess now explains when your own labels block a rebuild** — reprocessing
  a span whose reconstructed draws all sit on top of events you labelled used to
  delete the event, find nothing it was allowed to insert, restore it, and report
  "see addon log". The check now runs before the delete and says plainly that
  labelled events are kept. It also refuses when the rebuilt draw is larger than
  the label that blocks it, so a partial rebuild can no longer drop the
  difference, and clearing the label lets the hourly auto-split look at the span
  again — dev52.
- **The Reprocess button did nothing on events you had labelled** — your labels
  are deliberately never overwritten by a rebuild, so on a labelled event the
  button had nothing to do, yet still reported "Deleted 0, re-importing 0" and
  reloaded, which read as success. It now explains that the label is what is
  protecting the event, and the button is hidden on those events as originally
  intended.
- **Buttons appeared that should have been hidden** — a styling rule quietly
  overrode the "hide this" instruction throughout event details, so **Reset to
  automatic** and **↩ Undo cycle labels** showed on every event, and the two
  unusual-event answer buttons stayed on screen next to **✓ Reviewed** after you
  had already answered.
- **Merged events were only ever cleaned up for a day after they happened** — the
  hourly tidy-up looked back 24 hours, so anything it missed was missed for good,
  and clearing a label never brought the event back into its reach. It now covers
  the whole period Home Assistant can still rebuild from, newest first, and
  remembers what it has already decided so a restart does not redo the work.

- **A failed restore reported "rolled back" and deleted your settings anyway**
  — the setup wizard's restore ran outside the database thread, so an ordinary
  background save landing at the wrong moment made its deletions permanent
  while the wizard still reported that nothing had changed. Reproduced with
  the device connection, circuit mapping and home profile all gone. The
  restore now runs as one unit on the database thread and holds the write
  lock, so a failure really does leave the database untouched — and it can no
  longer run at the same time as a recalculation.
- **Every page could come up dead for a moment after a restart** — until the
  security token existed, the code that hands it to the page produced invalid
  JavaScript, and one bad line stops the entire script. Buttons and tabs did
  nothing until you reloaded.

- **Automatic fixture grouping died silently after a restart** — live cluster
  matching stopped cold while the database showed 30 healthy clusters and no
  error anywhere. The boot replay re-attached in-memory centers to stored
  clusters by *centroid proximity*, so any center whose best centroid drifted
  outside the bound stayed unmapped, and the frozen matcher then returned
  "success with no cluster" — events stored NULL with no rejection reason,
  indistinguishable from never having been evaluated. The id map is now
  grounded in the replayed rows' own stored assignments (majority vote per
  center), an unmapped center rejects explicitly with `unmapped_center`, and
  an empty map after replay logs a loud pointer at the Settings re-seed.
- **Rebuilds could corrupt the books** — a recalibration deleted provisional
  fixture groups while thousands of events still pointed at them (the climbing
  "orphaned events" warning), and a rebuild could crash mid-run when a page
  load touched the database. Now: deleting groups always unlinks their events
  in the same transaction; the rebuild runs in small chunks that share the
  database; events arriving mid-rebuild are matched against the finished
  model; and a rebuild that dies leaves a persistent "rerun required" marker
  that warns at every boot (migration 20260808).
- **Stale group links can be cleared, and the cleanup now sticks** — 1,776
  events stranded on deleted fixture groups had no reachable repair (the boot
  warning pointed at a banner that only appears for a different problem). The
  Water Use page now shows an amber banner with a one-click **Clear stale
  group links**. The first version of that repair rebuilt the in-memory
  matcher *without resetting it first*, so the poisoned group-id map survived
  underneath and the next matching pass re-created 1,736 of the links ninety
  seconds later; the repair now resets before replaying.
- **Pump top-ups no longer masquerade as tiny mystery draws** — with the pump
  holding the line, a small bypass leak bled pressure until the pump pushed a
  brief top-up slug, recorded as ~10 unclassifiable micro-events a day and
  ~1 L/day of fixture usage. The recharge detector gained a third signature: a
  pressure-triggered start whose drop is just the pump's restart deadband,
  reached at leak-decay speed with no demand-shaped correlation to veto it
  (migration 20260572 re-verdicts stored history once). The garbled waveforms
  behind them are fixed at source — the live detector seeded the flow curve
  with the pre-onset ramp but not the pressure curve, so every consumer that
  aligns them index-by-index read a time-shifted pressure trace.
- **The leak-watch banner reported leaks that had stopped** — the tile showed
  the most recent night *carrying an estimate* out of the last fourteen, with
  no test of how old it was, so it stated in the present tense that ~110 L/day
  "is leaking" for six days after the cause was serviced. The estimate must
  now come from one of the last three evaluated nights, and the banner gained
  a **Dismiss** button that acknowledges a reading rather than the feature — a
  later night with a fresh estimate re-shows it, so one click can never
  silence a leak still being measured. Separately, the banner now requires
  **two nights of evidence**: a softener regen once shrank the analyzer's
  quiet window and its pump cycling read as leak top-ups, announcing
  "~294 gal/day"; both historical false banners fail the two-night test and
  the real July incident passes it. Nightly estimates are also suppressed when
  the *other* circuit drew water inside the analysis window.
- **One "day", everywhere** — the same water was reported as four different
  daily totals. The History chart bucketed by UTC, so a "day" ran 6 PM to 6 PM
  local; the 24-hour chart is a rolling window and labelled its bars in UTC
  too. Daily rollups now cut at local midnight — the same instant the TODAY
  tile and HA's utility meter use — and the rolling chart reads in local time
  and says "rolling" in its subtitle. History is rebucketed once automatically
  on first start after the update; changing the HA timezone re-runs it.
- **A meter hiccup no longer erases the day** — the TODAY tile computes "meter
  now minus meter at midnight", so a lifetime counter that stepped *backwards*
  (a reboot losing its last flash write, a reflash, a stale republished value)
  was treated as a new starting point and discarded everything already used
  that day — a real 108 gal day showed 20.2. The day's volume is now carried
  across the reset the way HA's utility meter carries it, and the reset is
  logged rather than passing silently.
- **A wedged database writer now names itself** — one connection was observed
  holding a write transaction for 27+ minutes: every History save returned a
  raw 500 and nothing correlated the isolated warnings into "one wedged writer
  is blocking everything". Locked-write failures now feed a shared detector
  that escalates once per episode with restart guidance, and marking an event
  during an episode answers "database is busy — your change was NOT saved"
  instead of a traceback.
- **Regime recalibration outwaits a busy database** — pressing "Re-fit rules
  for current pressure" while a reclassify held the write lock failed after
  one 5-second timeout, and invisibly, since the job row that would surface
  the failure is created inside the locked work. It now retries every 20 s for
  up to 10 minutes; only lock errors retry.
- **Startup no longer crash-loops when a recalibration runs during it** — a
  heavy admin write during startup could hold the write lock past the 5 s busy
  timeout, crashing the supervised training task, which restarted every 5 s
  and collided again for as long as the admin job ran. Startup now waits the
  lock out; the defaults it writes are idempotent.
- **Imported events no longer carry the old install's cluster links** — cluster
  ids are local autoincrements, not portable, but the history import copied
  them verbatim: 272 rows pointed at clusters that don't exist here and 11
  collided with existing ids and silently joined the wrong clusters. Imports
  now strip cluster linkage (features are measurements and still travel
  intact; linkage is a local cache the post-merge backfill re-derives), which
  doubles as the repair for already-imported rows.
- **An ignored leak test no longer counts as a failure in the History summary**
  — the tile counted every non-"Passed" result as a red failure while the rows
  below showed amber "Failed — ignored" / "Stopped" / "Aborted" badges. Tile
  and badges now read one shared classifier, so they can't drift apart again.
- **Vetoed toilet matches say which physics test rejected them** — the log
  printed volume and flush cap, so an event turned down by the 2.8 L
  manufactured-flush floor logged as "vol=2.5 L, cap=30.5 L" and read like a
  passing event. It now names the condition that fired, with per-event lines
  at DEBUG behind an INFO summary per reclassify.
- **Unusual-events Review list was truncated** — the `?filter=anomaly` and
  `?filter=degraded` views filtered in Python after fetching the newest 100
  events, hiding older flagged ones (card said 95, list showed 2). Both now
  filter in SQL, and reviewed anomalies get a neutral "✓ Reviewed" pill
  instead of shouting "⚠ Unusual" forever.
- **Label-save lock contention** — rapid labelling stacked full background
  reclassifies and returned 500 (`database is locked`). Reclassifies are now
  debounced and yield the write lock between batches.
- **Locked-baseline relabel gate** — a relabel no longer fires a full-history
  reclassify once the baseline is locked (`is_baseline_locked`); it still
  applies instantly and propagates to cycle-mates.
- **Importer no longer fabricates long events from noise** — a long
  pressure-dip envelope containing only trivial, individually-viable flow
  blips is no longer stitched into one bogus multi-minute event. The gate only
  removes empty spans between self-sufficient fragments, so it can never
  orphan flow or mask a leak.
- **Re-run Setup unlock didn't unlock** — the unlock endpoint cleared one
  setup-complete flag but the wizard guard read the other; it now clears both.
  Also fixed a FK crash (`fixtures` deleted before `events.fixture_id` was
  nulled) when re-running discovery on a DB with labelled events.

### Investigated, not shipped

- **Refill-curve shape analysis for toilet look-alikes** — run against 151
  genuine flushes and 38 reviewed non-toilets. The expected signature (flow
  tailing off as the float rises) is not in the data; flushes show slightly
  *more* tail than the look-alikes. The best measure found would catch 6 of 38
  look-alikes while wrongly vetoing ~1 in 20 real flushes on the most-used
  fixture in the house. The peak floor above stays the only validated defence.
- **Tuning the 2-cluster collapse** — a 30-configuration offline sweep found
  no setting that escapes it. The fix is a feature-space redesign, queued
  deliberately rather than another hopeful re-seed.

## [firmware 3.14.1] — Unreleased

- **A saturated irrigation sensor no longer interferes with a main leak test.**
  Both circuits' saturation aborts had been pasted into the main test, so a
  saturated or floating irrigation transducer opened the irrigation valve and
  stalled a *main* leak test, while the irrigation test never checked its own
  sensor. Each test now aborts only on its own sensor and touches only its own
  valve. (In the repo after the v3.14.0 tag; needs a 3.14.1 tag for package
  installs to pick it up.)

## [firmware 3.14.0] — 2026-09-07

A safety release. Every item is a case where the firmware could leave the water
in a state it never reported, or stop protecting without saying so.

- **A leak test can no longer walk away from a closed valve.** Two abort paths
  — "valve failed to close" and an invalid baseline — set their flags and
  returned without reopening, so the main stayed shut while the UI read "Not run
  — valve was closed". The invalid-baseline case is the worse one: it is only
  reached *after* the closed end stop is confirmed, and a baseline under 1 PSI is
  what a large leak downstream of the valve looks like.
- **A reboot during a test reopens the valve.** The test closed it, then the
  reboot erased every global that would have restored it — only the result code
  survives NVS. Boot now restores from that, and reports the new result
  "Aborted — device restarted mid-test" instead of sitting at "Preparing"
  forever.
- **The auto-close retry is bounded to 3 attempts.** A fault re-armed the close
  on every pressure publish, so a jammed valve was driven 90 s on, half a second
  off, indefinitely — and there is no current or stall detection on this board
  to stop it. After three failed closes the coil is left alone and the fault says
  so. Resetting the fault hands the budget back.
- **A dead pressure sensor no longer looks like an empty pipe.** The calibration
  already put a disconnected transducer outside the physical range (−9.4 PSI);
  the clamp folded that onto a clean 0.00 PSI, which for a leak monitor is the
  "nothing is happening" reading. New "Pressure Sensor Fault" entities detect it
  before the clamp, with a 4 s hold so a glitch cannot masquerade as a broken
  wire. What the pressure sensors publish is unchanged.
- **A saturated line aborts the leak test.** Pressure clamps at 104 PSI, so
  thermal expansion past the ceiling read as a perfectly flat line — exactly the
  condition the "pressure rose" abort exists to catch.
- **Burst detection no longer trips on a single sample.** The throttled flow
  check faulted on one reading, while the per-pulse check beside it had always
  required two hits and a 1.5× margin.
- **A failed end-stop switch is now visible.** Two of the three burst detectors
  are gated on the open end stop, so if it failed they quietly stopped detecting.
  New "Valve Position Unknown" entities report neither stop reading with no
  travel in progress.
- **The panel LEDs stop lying.** They had no release handlers, so the green OPEN
  lamp stayed lit through the entire close travel and indefinitely if the motor
  stalled — wrong precisely when it mattered.
- **Over-range flow readings are counted** rather than silently discarded as
  zero. The rate is unchanged for now; the counters exist to establish whether
  those readings are real before changing what a burst detector sees.
- **Removed: the "Valve Travel Timeout" controls.** They were writable and
  NVS-backed and governed nothing — 3.13.1 replaced the travel lambdas with a
  fixed 90 s timeout. Their maximum (30 s) was below real travel (~38–62 s), so
  wiring them back would reintroduce the phantom motor faults of 2026-07-26.
- **The bench diagnostic firmware has its own device name.** It shared
  `esp-water-shut-off`, so flashing it took over the deployed device's Home
  Assistant identity — and having no API block, it left every entity
  unavailable while the add-on lost its feed.

After flashing, delete the two now-unavailable **Valve Travel Timeout** entities
from Home Assistant.

## [firmware 3.13.2] — 2026-08-02

Leak-test rework, driven by a controlled bench study. The add-on-side half of
this work — the demand ladder, the bench constants, and the no-fault-on-fail
rule — is described under **0.3.1 → Leak test rework (firmware 3.13.2 +
add-on)** above; the firmware's contribution is the post-settle baseline the
add-on now reads instead of a pre-close reading that folded in the closing
transient.

## [firmware 3.13.1] — 2026-07-26

**The most safety-relevant firmware release in this tree.** It was shipped as a
field fix on the day a week-long fault was found, and until now it had no
changelog entry at all — while 3.14.0 above refers back to it. Recorded here
retrospectively, from the firmware's own annotations.

Background: the rebuilt valve board does not behave like the original. The
original used true bistable latching relays that transferred on a 15 ms pulse.
The rebuilt board's gear motors move **only while a coil is held**, and cut
their own power at end of travel. The firmware was still pulsing. The result
was a main-water valve that reported state changes it had not made — and a
close path that had been silently failing since 2026-07-18.

- **Hold-to-drive replaces pulse-to-latch.** Coil pulses (15 ms, 100 ms and 1 s
  were all field-tested) do **not** move this valve; a held coil does. Each
  open/close sequence now holds its coil until the target end stop fires, with a
  90 s timeout, then releases. The motor self-stops at end of travel, so the
  extra held time is harmless. Both coils of one valve are never energised
  together — every sequence drops the opposing coil and waits 20 ms first.
- **The in-flight guard globals are gone — they were the silent-failure
  mechanism.** Added 2026-05-23 to stop level-triggered fault handlers
  re-calling `valve.close` on every sensor tick, the hand-managed latch could
  only be cleared by an end-stop *edge*. So any close where the valve never
  physically moved latched the guard **forever**, and every later command was
  swallowed without a log until a reboot. That is what produced a week of
  silently-ignored closes. Their two jobs now use ESPHome primitives that cannot
  wedge: `mode: single` scripts for duplicate suppression, and
  `!is_running()` checks for tick gating — so a failed close now simply retries
  once per travel window, bounded and logged, instead of disabling the valve.
- **`restore_mode: ALWAYS_OFF` on all four relay coil switches — load-bearing.**
  ESPHome's default is `RESTORE_DEFAULT_OFF`, which persists the last switch
  state to flash and restores it at boot. A coil caught ON at the wrong instant
  (reboot, OTA, or an automation cancelled mid-pulse) was persisted, and every
  subsequent boot drove that coil HIGH continuously. A dual-coil relay cannot
  transfer while its opposing coil is energised, so every later command became a
  silent no-op — no click, no movement, surviving reboots, and invisible in Home
  Assistant because the switches were internal. `ALWAYS_OFF` guarantees all four
  coils start LOW.
- **Coil switches are now diagnostic entities** (they were internal), so a
  stuck-ON coil is visible in the web UI and in Home Assistant rather than
  invisible.
- **End-stop pull fix.** The end stops are **active-high** — they reach the GPIO
  through an onboard 10 K series / 20 K pulldown divider (R16 / R15). The
  firmware had been enabling the ESP32-S3's **internal pullup**, which fought the
  onboard pulldown into a ~1.3–1.4 V divider: squarely inside the S3's undefined
  logic band, making every end-stop read a coin flip — and end-stop reads are
  what tell the firmware, and Home Assistant, whether the main is actually shut.
  These inputs now use **no internal pull**.
- **Irrigation coil pins corrected** — GPIO21 is OPEN and GPIO14 is CLOSE. They
  had been swapped relative to the physical board wiring, so irrigation
  open/close commands drove the opposite direction.
- **Valve actions became thin dispatchers.** The full sequence moved into
  `mode: single` scripts, so a double-press can no longer cancel a pending coil
  release or the fault check. The pre-3.13.1 inline actions were restartable —
  a re-trigger mid-pulse cancelled the pending `switch.turn_off` and left the
  coil GPIO latched HIGH, which `RESTORE_DEFAULT_OFF` then persisted.
- **The leak test verifies the closed end stop before measuring**, and reports a
  new result — **"Aborted — valve failed to close"** — instead of a false pass or
  fail. This is how the fault stayed hidden: a valve that never shut produced
  *passing* leak tests, so the one instrument that should have caught it was
  reporting all-clear. **Leak-test results recorded between 2026-07-18 and
  2026-07-26 should be treated as invalid.**
- **Travel timeouts fixed at 90 s in the drive lambdas**, superseding the
  writable "Valve Travel Timeout" controls, whose 30 s maximum sat below real
  travel (~38–62 s). The now-vestigial controls were removed in 3.14.0.
- **New: `firmware/esp-valve-relay-diag.yaml`** — a bench diagnostic firmware
  with coil HOLD switches, drive-to-end-stop tests and per-edge end-stop
  logging, written to characterise this failure. (It shared the production
  device name until 3.14.0 gave it its own — do not flash it at a deployed
  device before then.)
- Add-on side: `leak_test_scheduler` recognises the new abort result as
  terminal.

Not all of this was firmware. The four firmware bugs sat on top of **three
solder faults** — cold joints on ULN2003 pins 3B/4B and a solder bridge to
ground under C6 — repaired on the bench the same day.

## [firmware 3.13.0] — 2026-07-04

Both circuits migrate from `pulse_counter` (windowed counting, quantized to
1.67 L/min steps on the new K≈72 oval-gear main meter) to `pulse_meter`
(edge-period timing): smooth traces and a 0.083 L/min low-flow floor.

- **Volume from pulse totals**, not rate integration (integration would
  overcount each event tail); NVS-backed accumulator, one-time meter reset on
  first 3.13 boot (HA long-term statistics survive).
- **Onset and pressure-drop gates re-keyed to last-pulse age** — onset latency
  improves ~41 ms → ~16–32 ms; the water-hammer false-positive window stays
  ~1 s instead of widening to the 10 s pulse timeout.
- **Valve-seal checks moved to a pulse-age-based 1 s interval block.**
- **Fixed pre-existing timer bugs** — trickle and seal accumulators counted
  publish ticks as seconds (a "90 min" dial fired at ~22.5 min; the fast seal
  check was inert). All wall-clock now; trickle default lowered 90 → 30 min to
  match the effective behavior users saw.
- Instant burst gains a 2-consecutive-sample guard; 100 µs PULSE-mode
  internal filter (bounce immunity under period timing).

## [0.3.0] — 2026-06-27

Role-based access. The panel is no longer all-or-nothing:

- **Three tiers** — **admin** (every HA administrator, auto-detected): full
  control; **operator** (granted on the new Settings → Access page): read-only
  plus main-valve open/close for emergencies; **viewer** (any other HA user):
  read-only Dashboard, History, Water Use, Device status.
- Roles derive from the Supervisor's `X-Remote-User-Id` ingress header
  (trustworthy because the add-on is ingress-only). Default-deny; enforcement
  is server-side at a single middleware chokepoint.
- Admin list cached last-known-good and refreshed every 10 min, so an HA
  hiccup can't downgrade a real admin; optional `bootstrap_admin_user_id`
  add-on option is the lockout escape hatch. Migration 20260547.

## [0.2.2] — 2026-06-21

### New Features

- **Flow calibration helper** — Settings → Flow Meter → "Calibrate…" derives
  the meter's true pulses/litre from a bucket or municipal-meter reference
  run, with method-aware sample gating and an editable suggested value
  (`routers/calibration.py`, `calibration_math.py`).
- **Runtime per-circuit flow-meter PPL** — pulses-per-litre is now an
  NVS-backed HA number entity per circuit (replaces compile-time
  `flow_k_factor`), so any meter works without a reflash. The add-on reads it
  as the single source of truth and derives each circuit's low-flow floor;
  changing it triggers a non-destructive re-baseline. Migration 20260546.
- **Degraded-supply guard** — events captured during pulsing municipal supply
  (chaotic paddlewheel readings) are detected via pressure-band
  autocorrelation, flagged `degraded_supply`, given an envelope-smoothed
  effective volume, and excluded from clustering. Surfaced in History, the
  dashboard, and a rate-limited notification.
- **Per-circuit valve type (2-port / 3-port)** — 3-port (drain-capable)
  circuits automatically skip the micro leak test, with the reason shown in
  the UI. Migration 20260527.

### Security

- **Per-session CSRF tokens** — replaced the shared per-process token with
  stateless HMAC double-submit; setup-wizard POSTs are no longer exempt.
- **Firmware credentials restored** — API encryption, OTA, fallback-AP and
  web-server auth re-enabled from `secrets.yaml`; a new release-check script
  fails the release if any are missing.

### Bug Fixes

- Degraded-supply autocorrelation normalisation corrected to a proper
  overlap-weighted Pearson correlation.
- Migration 20260526's `hourly_volume` rebuild made exception-safe via a
  temp-table swap with rollback.
- Catch-up importer no longer orphans events longer than the check interval —
  the checkpoint holds at a still-active flow start until the event closes.
- No-flow pressure phantoms that settled below the recovery line no longer
  block a circuit for hours (`_maybe_close_settled_noflow` closes them after
  60 s of settled, zero-flow state).

### Performance

- Nightly prune, waveform purge, and leak-test hour learning moved off the
  asyncio event loop via `run_in_executor`.

## [0.2.1] — 2026-05-24

Refinement of the 0.2.x fixture-identification line.

### New Features

- **ESP-side waveform capture** — firmware 3.7.0+ captures per-event flow and
  pressure waveforms on-device and streams them to the add-on; the feature
  extractor uses them when quality allows, falling back per-group to software
  values (migration 031).
- **Event detail modal** on History — relabel, ignore/restore, technical
  details, embedded waveform chart.
- **Auto dark mode** — follows `prefers-color-scheme` across all pages and
  charts; dark palette derived from the OKLCH light tokens.
- **Merge clusters UI** on the Fixtures page; **Basic/Advanced split** in
  Settings; **Re-run setup wizard** (Settings → Advanced) with backup prompt;
  toast notifications; accessible valve confirm modal; History summary strip;
  irrigation enable/disable toggle; historical-import option in setup.

### Changes

- Firmware v3.7+: waveform capture, 4 Hz flow publishes, valve-close
  re-trigger storm fixed.
- Clustering: 32-point pressure signature added (60 dims); weights retuned.
- Event detection: settled resting pressure drives the baseline;
  pressure-recovery END for pulsed events; default
  `pressure_drop_event_psi` 2.0 → 1.2 (migration 027).
- Propagation-delay scan reworked timestamp-based; leak-test scheduling uses
  local timezone; flow-stop lag reduced (2 s window, EMA removed).

### Bug Fixes

- Persistence: `insert_event` upserts, restore is atomic,
  `UNIQUE (circuit, start_ts)` enforced; importer no longer truncates active
  events; migration 028 collapses legacy duplicates.
- Pressure-surge and overnight-oscillation phantoms rejected.
- CSRF extended to PATCH/PUT/DELETE; `/setup` mutations locked post-setup.
- Volume baselines consistently UTC (fixes wrong totals on non-UTC servers);
  circuit-ID normalisation survives Supervisor restarts (migrations 023/024);
  assorted UI/XSS/race fixes.

### Hardware & Docs

- PCB v1.2a with KiCad project, Gerbers, BOM; complete hardware build guide
  with bring-up checklist and photo gallery; stylesheet cache-busting.

## [0.2.0] — 2026-05-10

- **Dashboard "Past 7 days" volume** replaces the calendar-week total
  (rolling window, no Monday drop to zero); volume-baseline key format
  unified to naive UTC.
- Add-on icon/logo and web UI favicon added.
- **Hardening pass across the add-on** (two audits): transactional writes in
  discovery/backup/restore, SQL-injection column allowlists, input-validation
  guards on settings/setup forms, UTC baseline fixes, fail-fast on migration
  errors, connection-leak and thread-safety fixes, weekly-volume SQL date fix.
- **Firmware 3.6.0**: false motor-fault on concurrent open/close fixed;
  pressure history buffer corrected to a true 5 s at 2 Hz; log and comment
  cleanups.

## [0.2.0-rc2] — 2026-05-08

- **Event-table deduplication (migration 021)** — three stacked bugs (random
  UUID4 ids, an `event_exists_near()` string-comparison bug that re-imported
  every event each cycle, and a one-shot dedup migration defeated by
  restores) produced 8–9 duplicate rows per event. Migration 021 normalizes
  timestamps to UTC ISO 8601, recomputes UUID5 ids, dedups, and adds
  `UNIQUE (circuit, start_ts)`; restore paths re-normalize and re-dedup.
- **Codebase audit fixes (BUG-01…BUG-20, SUSP-XX)** — a sweep covering silent
  event loss on full queues, false away-mode at startup, unatomic restores,
  SQLite thread-safety, WebSocket timeout guards, zero-threshold handling,
  dead anomaly-alert code, stale-summary comparisons, SQL-injection
  allowlists, and input-validation guards.

## [0.2.0-rc1] — 2026-05-08

Phase 2.1 — fixture identification:

- **Online clustering engine** (`cluster_engine.py`): per-circuit
  `river.DBSTREAM` + `StandardScaler`; 9-feature event vectors with sin/cos
  time-of-day; sequence context fields; confidence progression
  (preliminary / learning / confirmed).
- **Three-stage training lifecycle** — calibration now ends in a `labelling`
  review window; the user confirms clusters then explicitly activates, with a
  7-day auto-activation safety net. Clean-start guarantee clears orphan
  clusters; recalibration is possible directly from labelling.
- **Type-aware matching** — per-fixture-type variance profiles and thresholds
  for 23 types; type-gated events record `match_rejection_reason` so
  `backfill_unmatched` can retry them.
- **Fixtures page** — clusters grouped by circuit with confidence pills,
  confirm/name flow, re-run clustering.
- Deterministic `uuid5(circuit/start_ts)` event ids (migration 015 dedups);
  indexes for Phase 2 query paths (migration 016).
- Full visual refresh across all 7 pages (OKLCH tokens, consistent
  components, Settings sidebar).

## [0.1.2] — 2026-05-03

### Removed

- **Water Budget & Cost** — HA's `utility_meter` integration does it better;
  migration 012 drops the columns.

### New Features

- **Display unit conversion** — configurable flow/volume (L/min, gal/min,
  ft³/min, m³/min) and pressure (PSI, bar, kPa) units across the whole UI and
  notifications, with HA auto-detection, a setup-wizard confirmation step,
  and a re-detect button.
- **Historical event import** — startup backfill (up to 10 days) plus a
  30-minute periodic catch-up from HA recorder history, with duplicate
  prevention.
- **Cross-circuit valve state** — `other_valve_open` captured per event
  (irrigation bleed-through signal for Phase 2).
- Firmware 3.4: `pressure_main`/`pressure_irrigation` promoted from
  diagnostic so HA records them at 2 Hz.

### Bug Fixes

- A long tail of unit-conversion misses (charts, device page, leak tests,
  notifications, formatting) all now respect the user's chosen units.
- Core: UTC/local baseline mismatches, non-DST-safe pruner scheduling,
  restore-path SQL-injection and OOM guards, importer end-timestamp fix,
  away-mode timer accounting, and several template/JS crashes.
- Post-release: `orch_ref` UnboundLocalError, restores of pre-012 backups,
  and units reverting after a backup restore.

### Performance

- Long-event downsampling after 120 s (a 2-hour irrigation run drops from
  ~290 k to ~35 k samples).

## [0.1.1] — 2026-05-03

### New Features

- Dashboard: live valve-state polling, safety-fault confirm dialog, away-mode
  banner.
- Leak test: countdown with settle phase, learned quiet-hour scheduling,
  immediate manual trigger and abort.
- History: daily usage chart with anomaly overlay, range buttons, custom date
  filter.
- Settings: away/vacation mode, HA presence linking, mobile push, retention
  sliders, automatic weekly backups.
- Three-tier backup (Quick Restore JSON / History Archive / Full ZIP) with
  setup-wizard restore.
- AlertManager wiring, CSRF on state-changing POSTs, firmware fault-reason
  text sensors.

### Bug Fixes

- 13 fixes across valve state display, leak-test lifecycle, setup-wizard
  ingress redirects, unit-suffix doubling, and startup errors.

## [0.1.0] — Initial release

- ESP32-S3 water monitor integration for Home Assistant: dual-circuit
  (main + irrigation) motorised ball valves, real-time pressure and flow via
  ESPHome entities.
- Setup wizard with automatic device/entity discovery; valve control; micro
  leak test scheduling; safety fault detection and reset.
- Training/calibration state machine; dashboard, settings (sensitivity
  presets, alerts), and history pages.

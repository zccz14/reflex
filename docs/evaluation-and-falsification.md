# Evaluation, Comparison, and Falsification Protocol

> **Epistemic status (`reflex/v0`):** Unvalidated hypothesis. Reflex ships a streaming runtime (`reflex serve` / `reflex step`), an optional offline replay diagnostic (`reflex replay`), and an exploratory post-hoc audit command (`reflex audit`). **No longitudinal production dataset yet demonstrates that Reflex produces positive net ROI—or outperforms existing approaches—on real agent workloads.** Furthermore, several measurement gaps in `v0` (documented in §5) must be closed before `reflex audit` output can be treated as causal evidence.

---

## 1. Symmetric Comparison of Existing Evaluation Challenges

Evaluating runtime agent steering is difficult across *all* paradigms—including Reflex itself—because local intervention wins and end-to-end session costs often live on separate ledgers.

### 1.1 Outbound Stream Rules (e.g., `omp` TTSR)

`oh-my-pi` (`omp`) implements Time-Traveling Stream Rules (TTSR): regex and `ast-grep` rules over single-turn outbound streams (`text`, `thinking`, `toolcall` arguments), plus optional post-output LLM judging (`question` rules) and cross-turn repeat suppression (`once` / `after-gap` / `always`). Its manager defaults allow mid-stream abort and draft discard (`interruptMode: always`, `contextMode: discard`), while its bundled language style rules declare `interruptMode: never` (non-interrupting `developer`-message reminders).

Why TTSR's net ROI remains hard to establish without a controlled experiment:
- **No built-in counterfactual control group**: Sessions persist `ttsr_injection` records, but do not run randomized holdouts comparing injected vs. withheld trajectories on the same tasks.
- **Architectural risks on the abort/discard path**: Historical `can1357/oh-my-pi` issues illustrate the kinds of failure modes stream-rewriting architectures must guard against—such as false-positive interruption cascades on broad topic regexes ([Issue #17700](https://github.com/can1357/oh-my-pi/issues/17700)), confabulation when an offending draft is discarded before retry ([Issue #7182](https://github.com/can1357/oh-my-pi/issues/7182)), message-history rewrite risks affecting queued follow-ups and append-only cache prefixes ([Issue #20052](https://github.com/can1357/oh-my-pi/issues/20052), subsequently fixed upstream), and historical streaming latency or cross-session suppression bugs ([Issue #14248](https://github.com/can1357/oh-my-pi/issues/14248), [Issue #20851](https://github.com/can1357/oh-my-pi/issues/20851), subsequently resolved upstream). These historical incidents are **not** claimed as permanent upstream defects; rather, they show how unmeasured costs (aborted tokens, cache invalidation, extra retries, silent non-firing) can easily obscure net value unless measured end-to-end.

### 1.2 Online Async LLM Advisors (e.g., `omp` Advisor)

Online advisors attach a secondary LLM (with optional read-only tools) to review transcript deltas—configurable across per-turn, every-`N`-turns, `agent-end`, or pre-gated (`judgeGate`) cadences. Their evaluation challenge is similar: inference RTT can produce stale findings on fast tool loops ([Issue #4850](https://github.com/can1357/oh-my-pi/issues/4850)), and comparing secondary-model spend against prevented mistakes requires task-level randomized controls on identical budgets.

### 1.3 Reflex's Own Unproven Assumptions

Reflex avoids mid-stream abort/discard and hot-path LLM inference by emitting strictly append-only hints from an external Rust state machine. **That does not make Reflex automatically better or immune to its own failure modes:**
- Append-only hints still add input tokens to subsequent turns and do **not** guarantee upstream provider KV-cache hits.
- Non-interrupting hints may be ignored under strong attention inertia or suffer delayed relapse in long contexts.
- Reflex's own `v0` runtime has silent non-firing and accounting gaps (see §5) analogous to the silent failures observed in other systems.
- Without head-to-head controlled experiments on identical tasks, models, and budgets, **no superiority claim over `omp` TTSR, `omp` Advisor, `agent-strace`, or stateful hooks is justified.**

---

## 2. Falsifiable Hypotheses (H1–H4)

We state Reflex's thesis as four falsifiable hypotheses. **Only H2 decides whether Reflex is worth adopting as a product.** H1, H3, and H4 are diagnostic mechanisms that explain *why* H2 succeeds or fails; they **cannot overrule** a negative or null H2 verdict.

| ID | Role | Hypothesis | Primary Estimand | Falsification / Rejection Condition |
| :--- | :--- | :--- | :--- | :--- |
| **H2 (Product Verdict)** | **Primary** | Adopting Reflex yields positive net economic value over a **true No-Reflex baseline** without degrading task success. | **Single pre-registered primary endpoint**: full-cost delta per randomized root task—including provider-billed USD (main + subthreads + retries), sidecar compute/I/O overhead, harness integration and rule-maintenance amortization, offline conditioning LLM spend, and human false-positive triage cost—subject to a pre-registered **task-success non-inferiority margin** (e.g., `-2.0pp`). Wall-clock duration, token count, and human rescue rate are secondary diagnostics—no post-hoc winner picking across metrics. | Upper bound of the 95% confidence interval for net economic benefit falls below the pre-registered minimum economically meaningful effect (MDE), **or** task success breaches the non-inferiority / harm bound. |
| **H1 (Mechanism)** | Diagnostic | On first eligible opportunities, injecting a fresh hint reduces recurrence of the *same* underlying fault compared to silent control. | First-opportunity micro-randomized difference in independent, blinded recovery vs. same-fault recurrence over a pre-registered post-opportunity observation window (never using the rule's own trigger as the outcome judge). | Fixed-weight stratified lift fails to clear a Day-0 pre-registered numeric lift threshold (e.g., `< +5.0pp`) or harm exceeds a Day-0 numeric ceiling (if no Day-0 numeric thresholds are pre-registered, treat H1 strictly as exploratory). |
| **H3 (Timing & Relapse)** | Diagnostic | Early intervention (before long failed trajectories accumulate) achieves higher sustained recovery and lower delayed relapse than late intervention. | Separate rates of (a) immediate recovery within `K_short` subsequent valid decisions, (b) delayed relapse within `K_long` decisions, and (c) final task success—tested via **randomized intervention timing** rather than purely post-hoc context-length bucketing. | Early-vs-late delta fails a Day-0 pre-registered numeric threshold or early delayed-relapse rate exceeds a Day-0 numeric ceiling (if un-registered, treat H3 strictly as exploratory; note that relapse motivates testing alternative interventions without automatically proving compaction/rollback is necessary). |
| **H4 (Rule-Production Yield)** | Diagnostic | Offline LLM reflection over historical tapes generates rules with acceptable full-funnel yield and real-world failure coverage. | Full-funnel accounting from **all generated candidates** (including rejected, revised, zero-trigger, underpowered, and pruned rules, with trial budgets grouped by rule family) plus independent human-annotated coverage over *unintervened* production failures on a frozen forward-validation split. | Full-funnel survival yield falls below a Day-0 pre-registered numeric floor or unintervened failure coverage falls below a Day-0 numeric floor (if un-registered, treat H4 strictly as exploratory). *(Note: the offline LLM rule generator is an architectural design target, not yet shipped in this repository.)* |

---

## 3. Statistical & Experimental Design Requirements

To prevent self-deception, p-hacking, and Simpson's Paradox, any formal evaluation must satisfy all five statistical constraints:

1. **Randomization unit matches analysis unit (ITT for H2)**:
   - For H2, randomize at the **root task** level (all retries, resumptions, and child threads inherit the root task's arm). Analyze strictly by **Intention-to-Treat (ITT)**—retaining zero-trigger, dropped, timed-out, and errored tasks.
   - To separate **marginal hint value** from **net adoption ROI**, choose and freeze one allocation design at Day 0: either a **two-arm 1:1** design (`No-Reflex Baseline` vs. `Treatment`, accounting for all sidecar, integration, offline conditioning, maintenance, and false-positive triage costs in Treatment) or a **three-arm 1:1:1** design (`No-Reflex Baseline` vs. `Shadow Control with non-injecting sidecar` vs. `Treatment`, explicitly attributing sidecar, integration, offline conditioning, maintenance, and false-positive triage costs when comparing `Treatment` against `No-Reflex`).
   - Do **not** estimate single-rule causal effects (H1) from post-treatment triggered subsets of H2 (upstream rule firings alter which sessions remain eligible for downstream rules). Measure H1 via dedicated first-eligible-opportunity micro-randomization.
2. **Pre-exposure assignment ledger**:
   - Assignment must happen *before* the first possible intervention and be written to an immutable assignment ledger (`experiment_id`, `root_task_id`, `assignment_unit`, `arm`, `allocation_version`, `pack_hash`, `assigned_at`). Analysis joins outcomes to this ledger—never trusting self-reported feedback labels alone.
3. **Realistic power & small-sample-safe inference**:
   - Normal-approximation `z`-tests at tiny counts are invalid (e.g., `0/30` vs. `3/30` yields `z = 1.777`, yet one-sided Fisher's exact test is `p ≈ 0.119`).
   - Detecting a realistic 5pp absolute reduction (e.g., `20% -> 15%`) at two-sided `α = 0.05` and `80%` power requires **~905 independent units per arm** before adjusting for clustering or attrition.
   - Pre-register MDE, baseline rate, power, two-sided `α`, cluster-robust confidence intervals (or exact tests for binary endpoints), testing families, and formal alpha-spending / sequential-testing boundaries (weekly frozen snapshots alone do **not** control optional stopping).
4. **No unweighted pooling or sign clipping**:
   - Pooling exposures across heterogeneous rules without fixed weights invites **Simpson's Paradox** (every individual rule can worsen by `-10pp` while the pooled average displays `+25pp`). Always report fixed-weight stratified estimates and **signed** (unclipped) net effects—never `max(0)` clipping.
5. **Decoupled, blinded outcome classification**:
   - Outcome judges must be decoupled from the rule's trigger condition and applied identically to both arms. Separately encode: `recovered`, `same_fault_relapsed`, `abandoned/crashed`, `truncated`, `human_rescued`, and `inconclusive`. Never default `inconclusive` or truncated sessions to "non-repeat / recovered."

---

## 4. Minimum Executable 30–60 Day Longitudinal Protocol

The following checklist is an **entry gate**, not optional guidance. Formal RCT claims require completing every phase in order:

### Phase 0 (Day 0): Pre-Registration
- [ ] Freeze `experiment_id`, git commit SHA, `ReflexPack` (`pack_hash`), rule evaluation order, injection role/channel, and turn-boundary placement.
- [ ] Freeze task eligibility criteria, exclusion rules, existing project manuals/hooks, and model/harness configurations.
- [ ] Freeze arm design (`1:1` two-arm or `1:1:1` three-arm), primary endpoint (H2 net full cost per root task, explicitly including provider USD, sidecar compute/I/O, integration/maintenance amortization, offline LLM conditioning, and false-positive triage), MDE, task-success non-inferiority margin, harm stop bounds, numeric thresholds and observation windows for any confirmatory diagnostic (H1/H3/H4; otherwise label them exploratory), sample budget, and hard end date.

### Phase 1 (Days 1–3): A/A Calibration
- [ ] For **two-arm 1:1** (`No-Reflex` vs. `Treatment`), run both arms with hint injection disabled (baseline mode) to verify 1:1 allocation balance, complete telemetry capture, and exact reconciliation against provider billing, non-provider cost ledgers, and task outcomes.
- [ ] For **three-arm 1:1:1** (`No-Reflex` vs. `Shadow` vs. `Treatment`), run `No-Reflex` on arm A and the non-injecting sidecar on arms B & C to verify 1:1:1 balance, sidecar overhead measurement, deterministic trigger parity between B & C, and exact billing/outcome reconciliation across all three arms.
- [ ] Run synthetic end-to-end probes to confirm the live injection channel actually delivers hints into the model context when enabled.
- [ ] **Do not start the RCT** until A/A calibration passes with zero unexplained discrepancy.

### Phase 2 (Days 4–53): Continuous Enrollment & Reconciliation
- [ ] Continuously enroll *every* eligible root task (no cherry-picking tasks expected to trigger rules).
- [ ] Stratify root-task randomization (`1:1` for two-arm or `1:1:1` for three-arm) by `(harness, repo, model, time block)`; retries, resumptions, and child threads inherit the root arm.
- [ ] Reconcile every enrolled root task and trigger opportunity along its exact arm path (never merging withheld/dropped events into `consumed`, and retaining every path through final ITT `outcome`):
  ```text
  Treatment (triggered):   assigned -> eligible -> generated -> polled -> injected -> consumed_by_model -> outcome
                                                                       -> dropped_stale                  -> outcome
  Shadow (triggered):      assigned -> eligible -> generated -> polled -> withheld                       -> outcome
  Zero-trigger (T / S):    assigned -> no_trigger                                                        -> outcome
  No-Reflex Baseline:      assigned -> baseline_run                                                      -> outcome
  ```
- [ ] Log every queue drop, outbox eviction, parser error, and cross-arm contamination event. Store raw sensitive logs locally; publish anonymized aggregate ledgers including all pruned/failed rules.
- [ ] Pre-define completion criteria per task before execution and judge outcomes blinded to arm assignment (covering failures, blocks, abandonments, timeouts, rework, and human rescues). Reconcile full cost from provider invoices (including child threads and retries) **plus** sidecar compute/I/O, integration/maintenance amortization, offline conditioning spend, and human false-positive triage cost.
- [ ] Weekly checks inspect **only** data integrity and pre-registered harm stop bounds—never tune rules, windows, eligibility, or primary metrics mid-experiment. Any pack/code change opens a new cohort.

### Phase 3 (Days 54–60): Follow-Up & Final Decision Hierarchy
- [ ] Complete a uniform 7-day follow-up window for open tasks, freeze the dataset, and run pre-registered ITT analysis with cluster-robust confidence intervals.
- [ ] Apply the decision hierarchy strictly in order (**no escape hatches**):

| Priority | Condition | Mandatory Decision |
| :--- | :--- | :--- |
| **1** | Safety or task-success rate crosses the pre-registered harm bound | **Immediate Stop** |
| **2** | Lower CI bound of H2 net economic benefit exceeds MDE **and** task success satisfies non-inferiority | **Expand Deployment** |
| **3** | Upper CI bound of H2 net economic benefit remains below MDE | **Retire / Kill Current Approach** |
| **4** | Any other outcome (underpowered / CI spans MDE) | **Inconclusive — do not expand by default.** At most **one** independently pre-registered replication run with a hard deadline; no open-ended `COLLECTING` or repeated post-hoc re-interpretation. |

---

## 5. Measurement Hardening Status & Remaining Gaps in `reflex/v0`

In keeping with strict falsifiability, `reflex/v0` distinguishes between **hardening fixes landed in this codebase** and **remaining gaps that still prevent standalone causal proof of H2 today**:

### 5.1 Hardened in Current `reflex/v0`
1. **Audit integrity, small-sample inference, and aggregation (`src/audit.rs`, `src/cli.rs`)**:
   - Splits multi-session tapes on `SessionStart` boundaries, verifies `session_start.meta["pack_hash"]` *before* deduplication (so mismatched-pack tapes never poison valid session keys), deduplicates sessions by `session_id` or event-stream SHA-256, and skips unknown `reflex_id`, blank `hint_id`, and duplicate `(reflex_id, hint_id)` `Delivered`/`ShadowWithheld` exposures *before* stepping hidden state.
   - Replaces small-sample normal `z`-only gating with an exact one-sided Fisher's exact test (`fisher_p_value`, with `1e-12` numerical boundary tolerance), raises `DEFAULT_MIN_SAMPLES` to `30` (clamping `min_samples` to `>= 1` and rejecting `--min-samples 0` in CLI), uses exact integer cross-multiplication for lift/backfire thresholds, requires both valid Treatment and valid Shadow samples before issuing `KeepProven` or `PruneHarmful` (zero-Shadow backfire stays `Collecting`), and rejects false positives such as `0/30` vs. `3/30` (`p ≈ 0.119`).
   - Adds equal-weight `stratified_repeat_reduction` alongside pooled `repeat_rate_reduction` to expose Simpson's Paradox, and keeps `estimated_prevented_repeats` signed (no `.max(0.0)` clipping).
   - Separates `truncated` exposures (`observed_post_events == 0`, excluded from repeat-rate denominators), `delayed_relapse` (clean in short window, relapsed later in session), short-window vs. full-session repeat rates, and pre-human-rescue `break_out`; attributes `triggered_on_error` in order `hint_id -> latest_emitted_by_rule -> None` from emitted hints (defaulting unknown attribution to `None` so single post-errors are not mislabeled as backfire); and uses recursive freshness evaluation across `All` / `Any` / `Not(Not(_))` so stale stateful counters or window lexical scores do not misclassify clean follow-ups as `re_matched`.
2. **Replay promotion gate loopholes (`src/replay.rs`)**:
   - Validates strict monotonicity of original tape sequence numbers (rejecting out-of-order or duplicate `seq` with `NonMonotonicSeq`), ignores historical embedded `HintFeedback` during candidate replay, rejects empty corpora (`clean == 0 && pitfall == 0`) and zero-pitfall corpora when `min_hit_rate > 0.0`, requires strictly positive lead (`based_on_seq < correction_seq`), and preserves original `based_on_seq` mapping without synthetic-feedback drift.
3. **Runtime silent-drop, window validation, and session isolation (`src/protocol.rs`, `src/pack.rs`, `src/state.rs`, `src/engine.rs`)**:
   - Adds deterministic root-session holdout bucketing (`should_shadow_withhold_session`) alongside per-rule `should_shadow_withhold`.
   - Rejects `RepeatedErrorSignature.window_events` and `TargetChurn.window_events` exceeding `MAX_WINDOW_EVENTS` (64) at pack compile time.
   - Clears matching `in_flight_by_rule` entries and increments `evicted_hints` when the 16-slot outbox evicts an unpolled hint; isolates sessions via `session_epoch`, `session_events` (used by `MinSteps`), `current_session_hints` (ignoring stale cross-session ACKs), and `AsyncReflexWorker` epoch-tagged outbox filtering (preventing session A hints from leaking after session B's `SessionStart`); tracks `dropped_events` on queue saturation; and fixes `AsyncReflexWorker::drop` shutdown with an atomic stop flag + channel drop so saturated queues never deadlock `join()`.

### 5.2 Remaining Gaps (Still Disqualifying Standalone H2 Proof Today)
1. **No built-in pre-exposure assignment ledger (`src/protocol.rs`, `src/engine.rs`, `src/cli.rs`)**:
   - `should_shadow_withhold` and `should_shadow_withhold_session` are library helpers; `reflex serve` performs no randomization, maintains no immutable pre-exposure assignment ledger, and does not perform prompt injection. `reflex audit` still relies on externally supplied `delivered`/`shadow_withheld` feedback rather than joining against an independent assignment ledger.
2. **Async trigger attribution & outcome-judge coupling (`src/audit.rs`, `src/replay.rs`)**:
   - Because `HintFeedback` events do not carry `based_on_seq` or an independent trigger record, `reflex audit` reconstructs `triggered_on_error` via `hint_id -> latest_emitted_by_rule -> None` while re-stepping the pack over the tape; when external harnesses rewrite `hint_id` or emit feedback asynchronously across out-of-band schedules that diverge from synchronous stepping, attribution falls back to `latest_emitted_by_rule` or `None` (conservative backfire handling).
   - While recursive freshness filtering removes stale-counter carryover and separates truncated/delayed-relapse/human-rescue states, `reflex audit` still evaluates recurrence using the rule's own compiled condition rather than an independent blinded task/fault judge. **All `v0` `reflex audit` verdicts remain exploratory diagnostics, not confirmatory RCT proof.**
   - `reflex replay` still verifies historical *detection* under synchronous polling rather than async backlog/staleness or counterfactual post-intervention trajectories, and is not enforced by `reflex serve`.
3. **Adapter & label noise (`src/adapter.rs`)**:
   - Unstructured JSON errors without an explicit exit code (e.g., `{"error":"time out"}`) can parse as `exit_code = 0`, while benign output containing strings like `SyntaxError:` can parse as `exit_code = 1`.
   - Non-numeric timestamps and tool durations can default to `0`, malformed lines are silently skipped, and counting `user_message` events conflates ordinary user follow-ups with genuine human error rescues.
4. **End-to-end H2 billing telemetry & offline LLM generator (H4) missing**:
   - `reflex/v0` tapes do not yet record provider-billed tokens, cache hit rates, USD spend, wall-clock duration, or blinded task-completion labels required for H2, and the offline LLM rule generator (H4) is not yet implemented in this repository.

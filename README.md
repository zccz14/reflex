# Reflex

> A streaming linter for AI agent thread history — zero-LLM, non-blocking submission, incremental hidden-state hints across any agent harness.

<p align="center">
  <a href="https://sutra.ntnl.io/#/s/zccz14/reflex">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://sutra.ntnl.io/card/zccz14/reflex.svg?theme=dark" />
      <source media="(prefers-color-scheme: light)" srcset="https://sutra.ntnl.io/card/zccz14/reflex.svg?theme=light" />
      <img alt="zccz14/reflex — Sutra Pavilion Card" src="https://sutra.ntnl.io/card/zccz14/reflex.svg" width="800" />
    </picture>
  </a>
</p>

**Reflex** is a harness-agnostic **thread-history linter** and streaming runtime (`reflex/v0`) designed to separate **offline conditioning** from **online deterministic reaction**.

Traditional linters check static source code; outbound stream rules check what a model emits in a single turn; post-hoc analyzers inspect finished logs; online advisors run a second LLM during execution. Reflex instead lints **live cross-turn execution trajectories**—including tool calls, tool outputs, exit codes, and multi-step state—in flight:

- **Offline (cold path — architectural design + replay/audit tooling)**: Historical session **tapes** (standardized JSONL event logs) are analyzed offline to author or compile declarative **Reflex Packs**, checked via an optional offline replay diagnostic (`reflex replay`). *(Note: the automated offline LLM rule generator is a design target, not yet shipped in this repository.)*
- **Online (hot path)**: A lightweight Rust engine runs asynchronously outside the ReAct loop with **zero hot-path LLM calls**, an **asynchronous non-blocking submission/polling interface**, and an incremental sliding-window hidden state (`h_t`), emitting either silence or one short, freshness-checked append-only hint when a configured pitfall pattern matches.
- **Post-deployment (counterfactual evaluation)**: Reflex supports externally randomized holdouts (`shadow_withheld`) and ships an exploratory audit CLI (`reflex audit`) as a starting point toward rigorous longitudinal RCT evaluation.

> **Epistemic status (`reflex/v0`):** Reflex's core thesis—that offline-compiled, append-only thread-history hints yield positive net end-to-end ROI across real agent workloads—is currently an **unvalidated hypothesis**, not a proven result. Current `v0` replay and audit commands are **exploratory diagnostics** with known statistical and integrity gaps. See [`docs/evaluation-and-falsification.md`](docs/evaluation-and-falsification.md) for the symmetric comparison, falsification criteria, 30–60 day longitudinal RCT protocol, and known `v0` limitations.

---

## How Reflex Differs from Existing Approaches

The table below compares **architectural trade-offs**, not proven benchmark superiority. Without head-to-head controlled experiments on identical tasks, models, and budgets, no approach below should be assumed superior in net ROI.

| Approach | What it checks | Execution & latency | Rule origin | Evaluation & holdout support |
| :--- | :--- | :--- | :--- | :--- |
| **Code / Repo Linters** (ESLint, Clippy, arch rules) | Static source code and repository artifacts | Synchronous on files/commits; zero LLM | Hand-written static rules | Build/CI pass rate; blind to non-code runtime behavior trajectories |
| **Outbound Stream Rules** (e.g., `omp` TTSR) | Single-turn outbound model streams (`text`, `thinking`, `toolcall` args, edit/write AST) + cross-turn repeat suppression; does not inspect `tool_result` failure trajectories | In-process inside one harness SDK; synchronous regex/AST (optional post-turn judge); supports mid-stream abort/discard or non-interrupting reminders (built-in style rules use `interruptMode: never`) | Built-in style rules, manual `.omp/rules`, or single-session `/omfg` generation | No built-in counterfactual control group or end-to-end cost attribution |
| **Session Analyzers / Watchers** (e.g., `agent-strace`) | Session transcripts and live traces (tool loops, retries, budget/context thresholds) | Offline `lint` / CI, live `watch`, and policy backtest | Built-in detectors + configurable rule thresholds | Diagnostic & backtest telemetry; no built-in session-level RCT ledger |
| **Pull-based Skills / RAG / Static Manuals** | Docs queried by the agent or preloaded into system prompt | Retrieval tool call or permanent upfront prompt overhead | Manually authored docs / memory | Rarely evaluated via holdouts; pull may fail when an agent enters tunnel vision and does not issue a query |
| **Online Async LLM Advisors** (e.g., `omp` Advisor) | Transcript deltas reviewed by a second LLM agent with optional read-only tools | Configurable cadence (per-turn, every `N` turns, `agent-end`, or `judgeGate`); adds secondary-model cost and inference RTT | Live LLM judgment + manual `WATCHDOG.md` | Heuristic noise filters; no built-in counterfactual control group |
| **Static Harness Hooks / Guardrails** | Tool calls pre/post execution (allow/deny/rewrite; can hold state if custom-built) | Synchronous per-call; tied to one harness hook API | Hand-written per-harness scripts | Pass/block logs; harness-specific |
| **Reflex (`v0` prototype)** | **Live cross-turn thread history** (`tool_call` + `tool_result` + incremental `h_t`: consecutive failures, recurring error signatures, target churn, lexical signals) | **Harness-agnostic, zero-LLM** async sidecar; strictly append-only hint (never rewrites prior history; adds new prompt tokens on subsequent turns) with `max_lag` staleness drop | Declarative `ReflexPack` JSON (designed for offline LLM compilation + `reflex replay` check; generator not yet shipped) | **Supports externally randomized holdouts (`shadow_withheld`)** + exploratory `reflex audit`; full longitudinal RCT protocol specified in [`docs/evaluation-and-falsification.md`](docs/evaluation-and-falsification.md) |

### Key Architectural Distinctions

1. **Outbound stream rules (`omp` TTSR) vs. cross-turn thread-history linting (Reflex).**
   `omp`'s Time-Traveling Stream Rules (TTSR) monitor what the model *emits* within a turn (prose, thinking, edit/write arguments via regex or `ast-grep`), with cross-turn repeat suppression (`once` / `after-gap` / `always`) and either mid-stream abort/discard or non-interrupting `developer`-message reminders. Reflex targets a different observation surface: the **cross-turn interaction tape** including `tool_result` payloads (`exit_code`, `stdout_tail`, `stderr_tail`) and multi-step trajectory state (`h_t`), stays strictly append-only (never aborting or rewriting prior messages), and decouples from any single harness runtime via `reflex/v0`. Both architectures face the same hard empirical question—whether net end-to-end ROI is positive—discussed symmetrically in [`docs/evaluation-and-falsification.md`](docs/evaluation-and-falsification.md).

2. **Code linters check artifacts; Reflex lints execution trajectories.**
   A code linter checks whether written source files satisfy syntax, type, or dependency rules. It cannot observe runtime behavioral pitfalls across a thread—such as unauthenticated `curl` hitting misleading GitHub API 403 rate limits, repeated edit-fail thrashing on the same target file, or recurring shell/workflow loops outside source compilation. Reflex operates on the append-only thread `Event` stream across any harness.

3. **Why not Pull-based retrieval or static manuals?**
   Pull-based retrieval may fail when an agent enters tunnel vision and does not know which query to issue. Preloading every known pitfall into the initial system prompt bloats every turn's context. Reflex aims to inject one targeted hint only when an observable pitfall signature occurs (subject to rule precision; overly broad rules can still false-positive).

4. **Why not an online async LLM advisor?**
   An online advisor introduces secondary-model token cost and inference RTT, which can produce stale findings on fast tool loops. Reflex moves rule synthesis offline so runtime evaluation invokes zero LLMs and drops hints whose causal lag exceeds `max_lag` (`dropped_stale`).

5. **Falsifiability first: treating attention inertia, context rot, and net ROI as empirical tests.**
   Once a thread accumulates many failed turns (context rot), even a direct steer prompt can suffer delayed relapse a few turns later. Reflex does not assume its hints work. [`docs/evaluation-and-falsification.md`](docs/evaluation-and-falsification.md) defines four falsifiable hypotheses (with **H2: end-to-end net full cost + task-success non-inferiority against a No-Reflex baseline** as the sole product-level verdict), a 30–60 day pre-registered RCT protocol, mandatory stop/retire rules, and an honest list of current `v0` measurement gaps.

---

## Architecture

```mermaid
flowchart LR
    subgraph Offline["Offline Cold Path (Conditioning, Replay Check & Longitudinal Audit)"]
        Logs["Harness Session Logs<br/>(Claude Code / Cybion / Codex)"] --> Convert["reflex convert"]
        Convert --> Tapes["Standard Tape JSONL<br/>(reflex/v0 Events)"]
        Tapes --> Reflect["Offline Conditioning (design target)<br/>authors / compiles candidate ReflexPack"]
        Reflect --> Pack["ReflexPack JSON<br/>(rules + complexity budgets)"]
        Pack --> Validate["reflex validate<br/>(schema + deterministic pack_hash)"]
        Tapes --> Replay["reflex replay<br/>(optional offline detection check)"]
        Validate --> Replay
        Tapes --> Audit["External Assignment Ledger +<br/>Longitudinal ITT Analysis / reflex audit"]
        Audit -. "prune ineffective / harmful rules" .-> Reflect
    end

    subgraph Online["Online Hot Path (Zero-LLM, Non-Blocking Submission Thread Linter)"]
        Harness["Any Agent Harness<br/>(ReAct Loop)"] -- "push_event(Δ_t)" --> Worker["Reflex Sidecar / Worker<br/>step(h_{t-1}, Δ_t) → (h_t, Option&lt;Hint&gt;)"]
        Worker -- "poll_hint(current_seq)<br/>fresh iff lag ≤ max_lag" --> Gate{"Freshness &<br/>External Holdout Arm"}
        Gate -- "delivered (append-only)" --> Harness
        Gate -- "hint_feedback<br/>(delivered | dropped_stale | shadow_withheld)" --> Worker
    end

    Replay -- "Promoted Pack" --> Worker
    Harness -. "Recorded Tape" .-> Tapes
```

---

## Core Design Principles

1. **Zero LLM, non-blocking submission interface at runtime.** The worker thread runs outside the ReAct loop with `try_send` / `try_lock` interfaces and never calls an external LLM. *(End-to-end latency still includes stdio framing, JSON serialization, and snapshotting; see `docs/evaluation-and-falsification.md` §5.)*
2. **One action only: silence or one short append-only hint.** A reflex emits either nothing or a concise prompt string bounded by `max_prompt_chars`. It never rewrites prior message history, mutates tool arguments, or takes over tool execution.
3. **Incremental hidden state decoupled from thread length.** The runtime maintains a serializable incremental hidden state `h_t` (a 64-event ring buffer for window detectors plus session-long counters for `consecutive_failures` and `min_steps`) and advances via `(h_{t-1}, Δ_t) -> (h_t, Option<Hint>)` without rescanning full session history.
4. **Causal watermarks and delivery feedback.** Every hint carries `(based_on_seq, max_lag)`. A hint is fresh if and only if `current_seq - based_on_seq <= max_lag`. The harness writes back `hint_feedback(delivered | dropped_stale | shadow_withheld)` to track cooldown and holdout labels.
5. **Harness-agnostic protocol.** The core `reflex/v0` schema and transition ABI contain no harness-specific primitives. Harnesses integrate through stateless converters (`claude-code`, `cybion`, `codex`) or the NDJSON sidecar.
6. **Shared `Event` JSONL schema across offline and online paths.** Historical log conversion, offline detection replay, online streaming, and post-hoc auditing consume the same `Event` JSONL schema. *(Note: `reflex replay` currently simulates synchronous delivery and validates historical detection rather than live async backlog or counterfactual trajectories.)*
7. **Falsifiable empirical validation.** Rule packs and the Reflex paradigm itself remain subject to pre-registered longitudinal RCT evaluation and explicit retire/kill criteria documented in [`docs/evaluation-and-falsification.md`](docs/evaluation-and-falsification.md).

---

## Protocol (`reflex/v0`)

### Transition ABI

```text
init(pack)          -> h_0
step(h_{t-1}, Δ_t)  -> (h_t, Option<Hint>)
poll_outbox(seq)    -> { hint: Option<Hint>, dropped_stale: [Hint] }
```

### Standard `Event` Schema

Every event in a tape or live stream carries a strictly monotonic sequence number `seq`, a millisecond timestamp `ts_ms`, a `kind`, and a `payload`:

| `kind` | Key payload fields | Purpose |
| :--- | :--- | :--- |
| `session_start` | `goal`, `cwd`, `meta` | Initializes session goal and working directory context. |
| `user_message` | `text` | Records user messages (including ordinary follow-ups and interventions). |
| `assistant_turn` | `text_tail`, `tool_calls` | Records assistant output tails and planned tool calls. |
| `tool_call` | `call_id`, `tool`, `args`, `target?` | Records tool invocation arguments and target file/resource. |
| `tool_result` | `call_id`, `tool`, `exit_code`, `stdout_tail`, `stderr_tail`, `duration_ms`, `target?` | Records execution exit status, output tails, and timing. |
| `hint_feedback` | `hint_id`, `reflex_id`, `status` | Records `delivered`, `dropped_stale`, or `shadow_withheld`. |

Run `reflex schema` to print the machine-readable protocol summary.

### Sidecar NDJSON Protocol (`reflex serve`)

`reflex serve` spawns a dedicated background `AsyncReflexWorker` thread and communicates over line-delimited JSON on stdin/stdout:

| Request (`op`) | Response (`status`) | Behavior |
| :--- | :--- | :--- |
| `{"op":"push_event","event":{...}}` | `{"status":"accepted","accepted":true\|false}` | Non-blocking enqueue into the bounded worker queue. |
| `{"op":"poll_hint","current_seq":42}` | `{"status":"poll","result":{"hint":...,"dropped_stale":[...]}}` | Non-blocking outbox pop; discards any hint with `current_seq - based_on_seq > max_lag`. |
| `{"op":"snapshot"}` | `{"status":"snapshot","state_json":{...}}` | Captures a consistent snapshot of `h_t` and pending outbox hints. |
| `{"op":"shutdown"}` | `{"status":"shutdown"}` | Stops the worker and atomically persists `--state` if configured. |

---

## Declarative Reflex Packs

A **Reflex Pack** is a versioned JSON file compiled into linear-time Rust `regex` automata and bounded rules with a deterministic SHA-256 `pack_hash`. Packs enforce explicit complexity budgets (`max_rules`, default `64`; `max_prompt_chars`, default `600`) and per-rule delivery guards (`max_lag`, `refractory_events`, `max_fires_per_session`).

### Supported `Condition` Primitives

- **Event & Tool Matchers**: `event_kind`, `tool_name`, `exit_code`, `exit_non_zero`
- **Regex Matchers**: `args_regex`, `stdout_regex`, `stderr_regex`, `text_regex`, `cwd_regex`, `goal_regex`
- **Stateful Trajectory Detectors** (evaluated over incremental `h_t`):
  - `consecutive_failures` (`min_count`, optional `tool`) — independent cumulative counter of consecutive tool failures (not capped by the 64-event ring buffer)
  - `repeated_error_signature` (`min_count`, `window_events`) — normalized error signatures recurring in the 64-event ring buffer (effective max `64`)
  - `target_churn` (`min_touches`, `window_events`) — repeated touches on the same target path in the 64-event ring buffer (effective max `64`)
  - `min_steps` (`min_events`) — session-long monotonic event counter suppressing early firing
  - `lexical_score` (`terms`, `threshold`, `scope: event | window | goal`) — weighted keyword scoring (`window` scope uses the 64-event ring buffer)
- **Boolean Combinators**: `all`, `any`, `not`

See [`examples/starter-pack.json`](examples/starter-pack.json) for a minimal illustrative example (not production-calibrated).

---

## Installation

### Prebuilt Binary (macOS arm64, Linux x86_64/arm64)

```sh
curl -fsSL https://raw.githubusercontent.com/zccz14/reflex/main/scripts/install.sh | sh
```

### Build from Source (Rust)

```sh
cargo install --git https://github.com/zccz14/reflex
```

---

## Quick Start

```sh
# 1. Validate a declarative reflex pack and compute its deterministic pack_hash
reflex validate --pack examples/starter-pack.json

# 2. Convert harness session logs into standard reflex/v0 tape JSONL
reflex convert --from claude-code --input session.jsonl --output tape.jsonl
reflex convert --from cybion --input archive.jsonl --output tape.jsonl
reflex convert --from codex --input rollout.jsonl --output tape.jsonl

# 3. Run the optional offline replay detection check over labeled clean + pitfall tapes
reflex replay \
  --pack examples/starter-pack.json \
  --clean examples/clean-tape.jsonl \
  --pitfall examples/pitfall-tape.jsonl:5 \
  --max-fp-rate 0.0 \
  --min-hit-rate 1.0

# 4. Step incremental hidden state over a tape (persists h_t atomically)
cat examples/pitfall-tape.jsonl | reflex step --pack examples/starter-pack.json --state thread.state.json

# 5. Run the non-blocking NDJSON sidecar worker parallel to any ReAct loop
reflex serve --pack examples/starter-pack.json --state thread.state.json

# 6. Run the exploratory Treatment vs. Shadow audit diagnostic (see docs/evaluation-and-falsification.md §5 for v0 caveats)
reflex audit \
  --pack examples/starter-pack.json \
  --tape examples/audit-treatment.jsonl \
  --tape examples/audit-shadow.jsonl \
  --min-samples 1
```

All commands that output structured reports (`validate`, `replay`, `audit`) support `--json` for CI or automated offline loops.

---

## Behavioral Contracts

Scoped `src/**` code slices in this repository are bound to behavioral contracts via [Sutra](https://github.com/zccz14/sutra) (`sutra.json`) and checked on every pull request with `sutra check`. *(Code-binding coverage verifies structural contract synchronization, not causal efficacy or experimental validity.)*

## License

MIT

# Reflex

> Conditioned reflex protocol and streaming runtime for AI agent threads — zero-LLM, non-blocking, incremental hidden-state hints across any agent harness.

<p align="center">
  <a href="https://sutra.ntnl.io/#/s/zccz14/reflex">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://sutra.ntnl.io/card/zccz14/reflex.svg?theme=dark" />
      <source media="(prefers-color-scheme: light)" srcset="https://sutra.ntnl.io/card/zccz14/reflex.svg?theme=light" />
      <img alt="zccz14/reflex — Sutra Pavilion Card" src="https://sutra.ntnl.io/card/zccz14/reflex.svg" width="800" />
    </picture>
  </a>
</p>

**Reflex** is a harness-agnostic runtime and protocol (`reflex/v0`) that separates **offline LLM conditioning** from **online deterministic reaction**.

An offline model analyzes historical session **tapes** (standardized JSONL event logs) and compiles recurring failure patterns into a declarative **Reflex Pack**. Candidate packs must pass deterministic historical replay (`reflex replay`) before promotion. At runtime, a lightweight Rust engine runs outside the ReAct loop with **zero LLM calls**, **zero blocking latency**, and a bounded **incremental hidden state** (`h_t`), emitting at most one short, freshness-checked hint when a known pitfall trajectory begins. After deployment, Reflex measures whether each rule actually changes agent behavior using a built-in randomized holdout audit (`shadow_withheld` + `reflex audit`).

---

## How Reflex Differs from Existing Approaches

Reflex is frequently conflated with skills/RAG, online LLM advisors, or harness hooks. Each solves a different problem under different cost, latency, and verification models:

| Dimension | Pull-based Skills / RAG / Static Manuals | Online Async LLM Advisor / Watchdog (e.g., `omp` Advisor) | Static Harness Hooks / Guardrails | **Reflex** |
| :--- | :--- | :--- | :--- | :--- |
| **How guidance enters context** | **Pull** (agent decides to retrieve) or upfront static prompt injection | **Push** from a second live LLM watching transcript deltas | **Intercept** (pre/post single tool call; typically allow/deny/rewrite) | **Push** at turn boundary: silence or one bounded short hint; never mutates tool calls |
| **Hot-path LLM & latency** | Retrieval tool call or permanent prompt token overhead | Continuous second-LLM inference + file reads; seconds of RTT lag | Zero LLM; synchronous per-call check | **Zero LLM, non-blocking**; in-memory state transition with `max_lag` staleness drop |
| **Detection scope** | Semantic query or global static instructions | Open-ended LLM judgment over recent transcript window | Single-event regex or schema check; usually stateless | **Multi-step trajectory state (`h_t`)**: consecutive failures, recurring error signatures, target churn, lexical score |
| **Where rules come from** | Manually authored docs / memory stores | Live LLM reasoning + manually authored `WATCHDOG.md` | Manually authored per-harness scripts | **Offline LLM reflection** compiled from historical tapes, gated by `reflex replay` |
| **Harness coupling** | Often bound to a specific tool/memory plugin | Tightly coupled to one harness runtime | Tied to one harness hook API | **Harness-agnostic `reflex/v0`** protocol + stateless converters (`claude-code`, `cybion`, `codex`) |
| **Proof of actual lift** | Rarely measured; prone to silent irrelevance | Heuristic noise filtering; no counterfactual control group | Pass/block logs only | **Built-in RCT (`shadow_withheld`) + `reflex audit`**: measures causal lift and auto-verdicts `KEEP_PROVEN` / `PRUNE_NO_LIFT` / `PRUNE_HARMFUL` |

### Why this distinction matters

1. **Why not Pull-based retrieval or static manuals?**
   Pull-based retrieval fails at the exact moment an agent enters tunnel vision: the agent does not know what it does not know, so the relevant guidance never enters context. Stuffing every known pitfall into the initial system prompt degrades context budget on clean runs. Reflex stays silent on clean trajectories and pushes one targeted hint only when an observable pitfall signature appears.

2. **Why not an online async LLM advisor?**
   An online advisor attaches a second LLM to the live session. That pays continuous token cost and introduces multi-second inference lag: by the time the advisor finishes reasoning and reading files, the primary agent has moved several steps ahead and entrenched its trajectory. Reflex moves the LLM entirely **offline** to distill recurring failures from past tapes into deterministic rules. Online evaluation costs zero tokens, adds zero blocking latency, and attaches a causal watermark `(based_on_seq, max_lag)` so any hint that falls behind is dropped (`dropped_stale`) rather than polluting context.

3. **Why not static harness hooks, and how does Reflex handle attention inertia?**
   Static hooks are hand-written per harness and typically inspect one event at a time. Reflex tracks bounded multi-step trajectory state (`h_t`) across any harness via `reflex/v0` tapes. More importantly, Reflex treats the effectiveness of every pushed hint as an **empirical question**, not an assumption:
   - **Early firing**: Zero-latency triggering intervenes before long error trajectories accumulate heavy self-conditioning.
   - **Replay promotion gate (`reflex replay`)**: Candidate rules must pass full-corpus historical replay with near-zero false positives on clean sessions and verified lead-time hits on pitfall sessions before shipping.
   - **Causal RCT audit (`reflex audit`)**: Harnesses can withhold a deterministic fraction of eligible fresh hints via `should_shadow_withhold(session_key, reflex_id, shadow_rate)` and log `shadow_withheld`. `reflex audit` compares Treatment vs. Shadow repeat rates, post-error counts, human interrupt rates, and per-exposure receipts (`break_out`, `ignored`, `backfire`, `inconclusive`). Rules that fail to overcome attention inertia are flagged `PRUNE_NO_LIFT`; rules that hurt outcomes are flagged `PRUNE_HARMFUL`.

---

## Architecture

```mermaid
flowchart LR
    subgraph Offline["Offline Cold Path (Conditioning, Replay Gate & Causal Audit)"]
        Logs["Harness Session Logs<br/>(Claude Code / Cybion / Codex)"] --> Convert["reflex convert"]
        Convert --> Tapes["Standard Tape JSONL<br/>(reflex/v0 Events)"]
        Tapes --> Reflect["Offline LLM Reflection<br/>(compiles candidate ReflexPack)"]
        Reflect --> Pack["ReflexPack JSON<br/>(rules + complexity budgets)"]
        Pack --> Validate["reflex validate<br/>(schema + deterministic pack_hash)"]
        Tapes --> Replay["reflex replay<br/>(clean FP gate + pitfall lead-time)"]
        Validate --> Replay
        Tapes --> Audit["reflex audit<br/>(Treatment vs Shadow RCT P&L)"]
        Audit -. "PRUNE_NO_LIFT / PRUNE_HARMFUL" .-> Reflect
    end

    subgraph Online["Online Hot Path (Zero-LLM, Non-Blocking)"]
        Harness["Any Agent Harness<br/>(ReAct Loop)"] -- "push_event(Δ_t)" --> Worker["Reflex Sidecar / Worker<br/>step(h_{t-1}, Δ_t) → (h_t, Option&lt;Hint&gt;)"]
        Worker -- "poll_hint(current_seq)<br/>fresh iff lag ≤ max_lag" --> Gate{"Freshness &<br/>Shadow Holdout"}
        Gate -- "delivered" --> Harness
        Gate -- "hint_feedback<br/>(delivered | dropped_stale | shadow_withheld)" --> Worker
    end

    Replay -- "Promoted Pack" --> Worker
    Harness -. "Recorded Tape" .-> Tapes
```

---

## Core Design Principles

1. **Zero LLM, zero blocking at runtime.** The runtime executes in parallel outside the ReAct loop. Event submission (`try_send`) and outbox polling (`try_lock`) never block the main loop and never call an external LLM.
2. **One action only: silence or one short hint.** A reflex emits either nothing or a concise prompt string bounded by `max_prompt_chars`. It never rewrites tool arguments or takes over tool execution.
3. **Incremental hidden state decoupled from thread length.** The runtime maintains a serializable, bounded hidden state `h_t` and advances via `(h_{t-1}, Δ_t) -> (h_t, Option<Hint>)` without rescanning full session history.
4. **Causal watermarks and closed-loop delivery feedback.** Every hint carries `(based_on_seq, max_lag)`. A hint is fresh if and only if `current_seq - based_on_seq <= max_lag`. The harness writes back `hint_feedback(delivered | dropped_stale | shadow_withheld)` so deduplication, refractory cooldown, and causal auditing emerge directly from the event stream.
5. **Harness-agnostic protocol.** The core `reflex/v0` schema and transition ABI contain no harness-specific primitives. Harnesses integrate through thin stateless adapters (`claude-code`, `cybion`, `codex`) or the NDJSON sidecar.
6. **Online/offline isomorphism (Tape-first).** Historical log conversion, offline replay gating, online streaming, and post-hoc RCT auditing all consume the exact same `Event` JSONL format.
7. **Offline conditioning with promotion and pruning gates.** Candidate packs must pass `reflex replay` before promotion and continue to justify their existence under `reflex audit` after deployment.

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
| `user_message` | `text` | Records user instructions and human interventions. |
| `assistant_turn` | `text_tail`, `tool_calls` | Records assistant output tails and planned tool calls. |
| `tool_call` | `call_id`, `tool`, `args`, `target?` | Records tool invocation arguments and target file/resource. |
| `tool_result` | `call_id`, `tool`, `exit_code`, `stdout_tail`, `stderr_tail`, `duration_ms`, `target?` | Records execution exit status, output tails, and timing. |
| `hint_feedback` | `hint_id`, `reflex_id`, `status` | Closes the loop with `delivered`, `dropped_stale`, or `shadow_withheld`. |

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

A **Reflex Pack** is a versioned JSON file compiled into regex automata and bounded rules with a deterministic SHA-256 `pack_hash`. Packs enforce explicit complexity budgets (`max_rules`, default `64`; `max_prompt_chars`, default `600`) and per-rule delivery guards (`max_lag`, `refractory_events`, `max_fires_per_session`).

### Supported `Condition` Primitives

- **Event & Tool Matchers**: `event_kind`, `tool_name`, `exit_code`, `exit_non_zero`
- **Regex Matchers**: `args_regex`, `stdout_regex`, `stderr_regex`, `text_regex`, `cwd_regex`, `goal_regex`
- **Stateful Trajectory Detectors** (evaluated over incremental `h_t`):
  - `consecutive_failures` (`min_count`, optional `tool`) — detects repeated tool failures in sequence
  - `repeated_error_signature` (`min_count`, `window_events`) — detects normalized error signatures recurring in a sliding window
  - `target_churn` (`min_touches`, `window_events`) — detects repeated edits/touches on the same file or target
  - `min_steps` (`min_events`) — suppresses early firing until sufficient session progress
  - `lexical_score` (`terms`, `threshold`, `scope: event | window | goal`) — weighted keyword scoring
- **Boolean Combinators**: `all`, `any`, `not`

See [`examples/starter-pack.json`](examples/starter-pack.json) for a complete working example.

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

# 3. Run the offline replay promotion gate (zero clean FP + verified pitfall lead-time)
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

# 6. Audit Treatment vs. Shadow Holdout RCT tapes for causal lift and pruning verdicts
reflex audit \
  --pack examples/starter-pack.json \
  --tape examples/audit-treatment.jsonl \
  --tape examples/audit-shadow.jsonl \
  --min-samples 1
```

All commands that output structured reports (`validate`, `replay`, `audit`) support `--json` for CI or automated offline loops.

---

## Behavioral Contracts

All behavioral contracts in this repository are bound to 100% of scoped `src/**` code via [Sutra](https://github.com/zccz14/sutra) (`sutra.json`) and verified on every pull request with `sutra check`.

## License

MIT

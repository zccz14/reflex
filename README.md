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

Asking an agent to self-retrieve troubleshooting playbooks fails at the exact moment it matters most: an agent stuck inside tunnel vision does not know what it does not know. **Reflex** separates offline intelligence from online reaction: an expensive background model trains or updates a personal, lightweight reflex pack from your historical session tapes, while the online runtime executes in parallel outside the ReAct loop with **zero LLM calls**, **zero blocking latency**, and **bounded incremental hidden state**.

## Soul Statements

1. **Zero LLM, zero blocking at runtime.** The reflex runtime executes in parallel outside the ReAct loop; the main loop never waits on reflex evaluation and never calls an external LLM on the hot path.
2. **One action only: silence or one short hint.** A reflex emits either nothing or a concise prompt hint. It never rewrites tool arguments or takes over tool execution.
3. **Incremental hidden state decoupled from thread length.** The runtime maintains a serializable, bounded hidden state `h_t` and advances via `(h_{t-1}, Δ_t) -> (h_t, Option<Hint>)` without rescanning full history.
4. **Causal watermarks and delivery feedback.** Every hint carries `(based_on_seq, max_lag)`. The harness injects fresh hints non-blockingly at turn boundaries and writes back `hint_feedback(delivered | dropped_stale | shadow_withheld)` so deduplication and cooldown emerge inside `h_t`.
5. **Harness-agnostic protocol.** The core `reflex/v0` event stream and plugin transition ABI contain no harness-specific primitives. Any harness integrates via a thin stateless adapter.
6. **Online/offline isomorphism (Tape-first).** Historical normalization, offline backtesting, and online streaming consume the exact same standard `Event` JSONL schema.
7. **Offline conditioning with replay promotion gates.** Candidate reflex packs trained offline by a background model must pass full-corpus historical tape replay (near-zero false positives on clean sessions, verified lead-time hits on pitfall sessions) before promotion.

All behavioral contracts in this repository are bound to 100% of scoped `src/**` code via [Sutra](https://github.com/zccz14/sutra) (`sutra.json`).

## Protocol (`reflex/v0`)

Transition ABI:

```text
init(pack)          -> h_0
step(h_{t-1}, Δ_t)  -> (h_t, Option<Hint>)
poll_outbox(seq)    -> { hint: Option<Hint>, dropped_stale: [Hint] }
```

Standard append-only `Event` kinds (`seq` strictly monotonic):

- `session_start` (`goal`, `cwd`, `meta`)
- `user_message` (`text`)
- `assistant_turn` (`text_tail`, `tool_calls`)
- `tool_call` (`call_id`, `tool`, `args`, `target?`)
- `tool_result` (`call_id`, `tool`, `exit_code`, `stdout_tail`, `stderr_tail`, `duration_ms`, `target?`)
- `hint_feedback` (`hint_id`, `reflex_id`, `status: delivered | dropped_stale | shadow_withheld`)

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/zccz14/reflex/main/scripts/install.sh | sh
```

Or build from source:

```sh
cargo install --git https://github.com/zccz14/reflex
```

## Quick Start

```sh
# 1. Validate a declarative reflex pack and compute its deterministic pack_hash
reflex validate --pack examples/starter-pack.json

# 2. Replay historical clean + pitfall tapes through the promotion gate
reflex replay \
  --pack examples/starter-pack.json \
  --clean examples/clean-tape.jsonl \
  --pitfall examples/pitfall-tape.jsonl:5 \
  --max-fp-rate 0.0 \
  --min-hit-rate 1.0

# 3. Convert harness session logs into standard reflex/v0 tape JSONL
reflex convert --from claude-code --input session.jsonl --output tape.jsonl
reflex convert --from cybion --input archive.jsonl --output tape.jsonl
reflex convert --from codex --input rollout.jsonl --output tape.jsonl

# 4. Run incremental hidden-state stepping (persists h_t atomically)
cat examples/pitfall-tape.jsonl | reflex step --pack examples/starter-pack.json --state thread.state.json

# 5. Run a non-blocking NDJSON sidecar worker parallel to any ReAct loop
reflex serve --pack examples/starter-pack.json --state thread.state.json

# 6. Audit Treatment vs Shadow Holdout RCT tapes for causal P&L and rule pruning verdicts
reflex audit \
  --pack examples/starter-pack.json \
  --tape examples/audit-treatment.jsonl \
  --tape examples/audit-shadow.jsonl
```

## License

MIT

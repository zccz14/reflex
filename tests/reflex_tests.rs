use reflex::adapter::{SourceHarness, convert_reader};
use reflex::engine::{AsyncReflexWorker, run_ndjson_sidecar};
use reflex::pack::{Condition, LexicalScope, PackError, ReflexPack, ReflexRule, WeightedTerm};
use reflex::protocol::{Event, EventKind, HintFeedbackStatus, PROTOCOL_VERSION};
use reflex::replay::{LabeledTape, ReplayGate, TapeLabel, evaluate_corpus};
use reflex::state::{HiddenState, MAX_WINDOW_EVENTS, StateError};
use std::collections::BTreeMap;
use std::io::Cursor;
use std::time::{Duration, Instant};

fn sample_pack() -> ReflexPack {
    ReflexPack {
        schema_version: PROTOCOL_VERSION.to_string(),
        pack_id: "personal-v1".to_string(),
        max_rules: 64,
        max_prompt_chars: 600,
        rules: vec![
            ReflexRule {
                id: "github-403-use-gh".to_string(),
                description: "Warn against unauthenticated curl hitting GitHub 403 rate limits".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::EventKind { kind: "tool_result".to_string() },
                        Condition::ToolName { tool: "bash".to_string() },
                        Condition::ExitNonZero,
                        Condition::StderrRegex { pattern: r"(?i)api\.github\.com.*403|rate limit".to_string() },
                    ],
                },
                prompt: "Hint: unauthenticated curl against GitHub API gets 403 rate-limited; use authenticated `gh api` instead.".to_string(),
                max_lag: 1,
                refractory_events: 4,
                max_fires_per_session: 2,
            },
            ReflexRule {
                id: "thrashing-same-target".to_string(),
                description: "Catch repeated edits/failures on the same file".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::TargetChurn { min_touches: 3, window_events: 8 },
                        Condition::ConsecutiveFailures { min_count: 2, tool: None },
                    ],
                },
                prompt: "Hint: you have modified the same target repeatedly with consecutive failures. Pause and check for structural debt instead of patching symptoms.".to_string(),
                max_lag: 2,
                refractory_events: 6,
                max_fires_per_session: 1,
            },
            ReflexRule {
                id: "lexical-deploy-ci".to_string(),
                description: "Lexical generalization for manual deployment drift".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::EventKind { kind: "tool_call".to_string() },
                        Condition::LexicalScore {
                            terms: vec![
                                WeightedTerm { term: "wrangler".to_string(), weight: 0.6 },
                                WeightedTerm { term: "deploy".to_string(), weight: 0.5 },
                                WeightedTerm { term: "oauth".to_string(), weight: 0.3 },
                            ],
                            threshold: 1.0,
                            scope: LexicalScope::Event,
                        },
                    ],
                },
                prompt: "Hint: single-instance production services deploy through GitHub Actions CI/CD, not local wrangler OAuth.".to_string(),
                max_lag: 1,
                refractory_events: 10,
                max_fires_per_session: 1,
            },
        ],
    }
}

#[test]
fn complexity_budget_and_validation_reject_invalid_packs() {
    let mut pack = sample_pack();
    pack.max_rules = 2;
    assert!(matches!(
        pack.compile(),
        Err(PackError::TooManyRules { count: 3, max: 2 })
    ));

    let mut dup = sample_pack();
    dup.rules[1].id = dup.rules[0].id.clone();
    assert!(matches!(dup.compile(), Err(PackError::DuplicateRuleId(_))));

    let mut long_prompt = sample_pack();
    long_prompt.max_prompt_chars = 10;
    assert!(matches!(
        long_prompt.compile(),
        Err(PackError::PromptTooLong { .. })
    ));
}

#[test]
fn hidden_state_incremental_step_watermark_and_feedback_loop() {
    let compiled = sample_pack().compile().unwrap();
    let mut state = HiddenState::init(&compiled);

    let err_event = Event {
        seq: 1,
        ts_ms: 1000,
        kind: EventKind::ToolResult {
            call_id: "c1".to_string(),
            tool: "bash".to_string(),
            exit_code: 22,
            stdout_tail: String::new(),
            stderr_tail: "curl: https://api.github.com/repos/x/y returned 403 rate limit"
                .to_string(),
            duration_ms: 210,
            target: None,
        },
    };
    let hint1 = state
        .step(&compiled, &err_event)
        .unwrap()
        .expect("should trigger hint");
    assert_eq!(hint1.reflex_id, "github-403-use-gh");
    assert_eq!(hint1.based_on_seq, 1);

    // Stale watermark at seq=5 (> max_lag 1) drops hint instead of injecting outdated advice.
    let stale_poll = state.poll_outbox(5);
    assert!(stale_poll.hint.is_none());
    assert_eq!(stale_poll.dropped_stale.len(), 1);

    // Feed dropped_stale back: must NOT burn delivery count so rule can fire again.
    let drop_fb = Event {
        seq: 2,
        ts_ms: 1005,
        kind: EventKind::HintFeedback {
            hint_id: hint1.hint_id.clone(),
            reflex_id: hint1.reflex_id.clone(),
            status: HintFeedbackStatus::DroppedStale,
        },
    };
    assert!(state.step(&compiled, &drop_fb).unwrap().is_none());
    assert!(!state.delivered_by_rule.contains_key("github-403-use-gh"));

    // Next identical error fires again cleanly.
    let err_event2 = Event {
        seq: 3,
        ..err_event.clone()
    };
    let hint2 = state
        .step(&compiled, &err_event2)
        .unwrap()
        .expect("should fire again after stale drop");
    let fresh_poll = state.poll_outbox(4); // lag = 1 <= max_lag
    assert_eq!(
        fresh_poll.hint.as_ref().map(|h| h.hint_id.as_str()),
        Some(hint2.hint_id.as_str())
    );

    // Confirm delivery: now refractory window (4 events) suppresses immediate re-trigger.
    let delivered_fb = Event {
        seq: 4,
        ts_ms: 1010,
        kind: EventKind::HintFeedback {
            hint_id: hint2.hint_id.clone(),
            reflex_id: hint2.reflex_id.clone(),
            status: HintFeedbackStatus::Delivered,
        },
    };
    state.step(&compiled, &delivered_fb).unwrap();

    let err_during_refractory = Event {
        seq: 6,
        ..err_event.clone()
    };
    assert!(
        state
            .step(&compiled, &err_during_refractory)
            .unwrap()
            .is_none()
    );

    // After refractory (>= 4 + 4 = 8), second delivery is permitted (max_fires_per_session = 2).
    let err_after_refractory = Event {
        seq: 9,
        ..err_event.clone()
    };
    assert!(
        state
            .step(&compiled, &err_after_refractory)
            .unwrap()
            .is_some()
    );

    // Serialization round-trip preserves hidden state identically.
    let bytes = state.to_bytes().unwrap();
    let restored = HiddenState::from_bytes(&bytes).unwrap();
    assert_eq!(state, restored);

    // Non-monotonic seq is rejected.
    assert!(matches!(
        state.step(
            &compiled,
            &Event {
                seq: 9,
                ..err_event
            }
        ),
        Err(StateError::NonMonotonicSeq {
            last_seq: 9,
            incoming_seq: 9
        })
    ));
}

#[test]
fn hidden_state_window_remains_bounded_on_long_sessions() {
    let compiled = sample_pack().compile().unwrap();
    let mut state = HiddenState::init(&compiled);

    for seq in 1..=250u64 {
        let ev = Event {
            seq,
            ts_ms: seq * 10,
            kind: EventKind::ToolResult {
                call_id: format!("c{seq}"),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "ok".to_string(),
                stderr_tail: String::new(),
                duration_ms: 5,
                target: None,
            },
        };
        state.step(&compiled, &ev).unwrap();
    }

    assert_eq!(state.total_events, 250);
    assert_eq!(state.window.len(), MAX_WINDOW_EVENTS);
}

#[test]
fn async_worker_runs_non_blocking_and_supports_hot_reload_and_sidecar() {
    let compiled = sample_pack().compile().unwrap();
    let worker = AsyncReflexWorker::spawn(compiled, None).unwrap();

    let ev = Event {
        seq: 1,
        ts_ms: 100,
        kind: EventKind::ToolCall {
            call_id: "c1".to_string(),
            tool: "bash".to_string(),
            args: "npx wrangler deploy --env prod".to_string(),
            target: None,
        },
    };
    assert!(worker.push_event(ev.clone()));

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut received = None;
    while Instant::now() < deadline {
        let poll = worker.try_poll_hint(1);
        if poll.hint.is_some() {
            received = poll.hint;
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let hint = received.expect("async worker should emit hint without blocking caller");
    assert_eq!(hint.reflex_id, "lexical-deploy-ci");
    assert!(worker.ack_feedback(2, 105, &hint, HintFeedbackStatus::Delivered));

    // Hot reload with a new pack fast-forwards tape cleanly.
    let mut pack2 = sample_pack();
    pack2.pack_id = "personal-v2".to_string();
    let compiled2 = pack2.compile().unwrap();
    worker.reload_pack(compiled2, vec![ev]).unwrap();
    let snap_bytes = worker.snapshot_state().unwrap();
    let snap = HiddenState::from_bytes(&snap_bytes).unwrap();
    assert_eq!(snap.pack_id, "personal-v2");
    assert_eq!(snap.last_seq, Some(1));

    // NDJSON sidecar protocol round-trip.
    let input = concat!(
        "{\"op\":\"poll_hint\",\"current_seq\":1}\n",
        "{\"op\":\"snapshot\"}\n",
        "{\"op\":\"shutdown\"}\n"
    );
    let mut output = Vec::new();
    run_ndjson_sidecar(&worker, Cursor::new(input), &mut output).unwrap();
    let out_text = String::from_utf8(output).unwrap();
    assert!(out_text.contains("\"status\":\"poll\""));
    assert!(out_text.contains("\"status\":\"snapshot\""));
    assert!(out_text.contains("\"status\":\"shutdown\""));
}

#[test]
fn replay_gate_measures_zero_fp_and_lead_time_and_detects_regressions() {
    let compiled = sample_pack().compile().unwrap();
    let clean_tape = LabeledTape {
        name: "clean-build.jsonl".to_string(),
        label: TapeLabel::Clean,
        correction_seq: None,
        events: vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::SessionStart {
                    goal: "Run unit tests".to_string(),
                    cwd: "/repo".to_string(),
                    meta: BTreeMap::new(),
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::ToolResult {
                    call_id: "c1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 0,
                    stdout_tail: "test result: ok".to_string(),
                    stderr_tail: String::new(),
                    duration_ms: 120,
                    target: None,
                },
            },
        ],
    };

    let pitfall_tape = LabeledTape {
        name: "thrash-loop.jsonl".to_string(),
        label: TapeLabel::Pitfall,
        correction_seq: Some(6),
        events: vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::ToolCall {
                    call_id: "1".to_string(),
                    tool: "edit".to_string(),
                    args: "patch okx_engine.rs".to_string(),
                    target: Some("src/okx_engine.rs".to_string()),
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::ToolResult {
                    call_id: "1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 1,
                    stdout_tail: String::new(),
                    stderr_tail: "test failed".to_string(),
                    duration_ms: 50,
                    target: Some("src/okx_engine.rs".to_string()),
                },
            },
            Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::ToolResult {
                    call_id: "2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 1,
                    stdout_tail: String::new(),
                    stderr_tail: "test failed again".to_string(),
                    duration_ms: 50,
                    target: Some("src/okx_engine.rs".to_string()),
                },
            },
            Event {
                seq: 6,
                ts_ms: 6,
                kind: EventKind::UserMessage {
                    text: "Stop patching this state machine and ship the mainline.".to_string(),
                },
            },
        ],
    };

    let report = evaluate_corpus(
        &compiled,
        &[clean_tape, pitfall_tape],
        &ReplayGate {
            max_fp_rate: 0.0,
            min_hit_rate: 1.0,
        },
    )
    .unwrap();

    assert!(report.gate_passed);
    assert_eq!(report.clean_tapes_with_fp, 0);
    assert_eq!(report.pitfall_hits, 1);
    assert_eq!(report.avg_lead_steps, Some(3.0));
}

#[test]
fn adapters_normalize_claude_cybion_and_codex_into_standard_tape() {
    let claude_log = concat!(
        "{\"type\":\"user\",\"cwd\":\"/work/app\",\"message\":{\"role\":\"user\",\"content\":\"fix deploy\"}}\n",
        "{\"type\":\"assistant\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"tool_use\",\"id\":\"tu1\",\"name\":\"bash\",\"input\":{\"command\":\"npx wrangler deploy\"}}]}}\n",
        "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"tu1\",\"is_error\":true,\"content\":\"OAuth token expired\"}]}}\n"
    );
    let claude_events = convert_reader(SourceHarness::ClaudeCode, Cursor::new(claude_log)).unwrap();
    assert_eq!(claude_events.len(), 4);
    assert_eq!(claude_events[0].kind.kind_name(), "session_start");
    assert_eq!(claude_events[2].kind.kind_name(), "tool_call");
    assert_eq!(claude_events[3].kind.kind_name(), "tool_result");

    let cybion_log = concat!(
        "{\"type\":\"message\",\"role\":\"user\",\"content\":\"check github issues\"}\n",
        "{\"type\":\"custom_tool_call\",\"call_id\":\"k1\",\"name\":\"bash\",\"input\":\"{\\\"command\\\":\\\"curl https://api.github.com\\\"}\"}\n",
        "{\"type\":\"custom_tool_call_output\",\"call_id\":\"k1\",\"output\":\"{\\\"exit_code\\\":22,\\\"stderr\\\":\\\"api.github.com 403 rate limit\\\"}\"}\n"
    );
    let cybion_events = convert_reader(SourceHarness::Cybion, Cursor::new(cybion_log)).unwrap();
    assert_eq!(cybion_events.len(), 3);

    // Feed converted Cybion events directly into HiddenState: online/offline isomorphism.
    let compiled = sample_pack().compile().unwrap();
    let mut state = HiddenState::init(&compiled);
    let mut fired = None;
    for ev in &cybion_events {
        if let Some(hint) = state.step(&compiled, ev).unwrap() {
            fired = Some(hint);
        }
    }
    assert_eq!(fired.unwrap().reflex_id, "github-403-use-gh");

    let codex_log = concat!(
        "{\"type\":\"session_meta\",\"payload\":{\"cwd\":\"/repo\"}}\n",
        "{\"type\":\"response_item\",\"payload\":{\"type\":\"function_call\",\"call_id\":\"f1\",\"name\":\"bash\",\"arguments\":\"{\\\"path\\\":\\\"src/lib.rs\\\"}\"}}\n"
    );
    let codex_events = convert_reader(SourceHarness::Codex, Cursor::new(codex_log)).unwrap();
    assert_eq!(codex_events.len(), 2);
    assert_eq!(codex_events[0].kind.kind_name(), "session_start");
    assert_eq!(codex_events[1].kind.kind_name(), "tool_call");
}

#[test]
fn codex_adapter_unwraps_array_outputs_nested_metadata_and_apply_patch_targets() {
    let codex_real = concat!(
        "{\"type\":\"session_meta\",\"payload\":{\"cwd\":\"/Users/dev/project\"}}\n",
        "{\"type\":\"response_item\",\"payload\":{\"type\":\"custom_tool_call\",\"call_id\":\"c1\",\"name\":\"exec\",\"input\":\"const patch = \\\"*** Begin Patch\\\\n*** Update File: src/engine.rs\\\\n@@\\\";\"}}\n",
        "{\"type\":\"response_item\",\"payload\":{\"type\":\"custom_tool_call_output\",\"call_id\":\"c1\",\"output\":[{\"type\":\"input_text\",\"text\":\"Script completed\\nOutput:\\n\"},{\"type\":\"input_text\",\"text\":\"{\\\"exit_code\\\":0,\\\"output\\\":\\\"ok\\\"}\"},{\"type\":\"input_text\",\"text\":\"{\\\"exit_code\\\":1,\\\"output\\\":\\\"apply_patch verification failed: failed to find expected lines\\\"}\"}]}}\n",
        "{\"type\":\"response_item\",\"payload\":{\"type\":\"function_call\",\"call_id\":\"c2\",\"name\":\"shell\",\"arguments\":\"{\\\"command\\\":[\\\"bash\\\",\\\"-lc\\\",\\\"false\\\"]}\"}}\n",
        "{\"type\":\"response_item\",\"payload\":{\"type\":\"function_call_output\",\"call_id\":\"c2\",\"output\":\"{\\\"output\\\":\\\"boom\\\",\\\"metadata\\\":{\\\"exit_code\\\":2}}\"}}\n"
    );
    let events = convert_reader(SourceHarness::Codex, Cursor::new(codex_real)).unwrap();
    assert_eq!(events.len(), 5);
    match &events[1].kind {
        EventKind::ToolCall { target, .. } => {
            assert_eq!(target.as_deref(), Some("src/engine.rs"));
        }
        other => panic!("expected tool_call, got {other:?}"),
    }
    match &events[2].kind {
        EventKind::ToolResult {
            exit_code,
            stderr_tail,
            target,
            ..
        } => {
            assert_eq!(*exit_code, 1);
            assert_eq!(target.as_deref(), Some("src/engine.rs"));
            assert!(stderr_tail.contains("apply_patch verification failed"));
        }
        other => panic!("expected tool_result, got {other:?}"),
    }
    match &events[4].kind {
        EventKind::ToolResult {
            exit_code,
            stderr_tail,
            ..
        } => {
            assert_eq!(*exit_code, 2);
            assert!(stderr_tail.contains("boom"));
        }
        other => panic!("expected tool_result, got {other:?}"),
    }
}

#[test]
fn shadow_withheld_is_deterministic_and_symmetric_with_delivered_suppression() {
    use reflex::protocol::should_shadow_withhold;

    assert!(!should_shadow_withhold("sess-1", "rule-a", 0.0));
    assert!(should_shadow_withhold("sess-1", "rule-a", 1.0));
    let first = should_shadow_withhold("sess-42", "github-403-use-gh", 0.15);
    assert_eq!(
        first,
        should_shadow_withhold("sess-42", "github-403-use-gh", 0.15)
    );

    let mut held = 0usize;
    for i in 0..1000 {
        if should_shadow_withhold(&format!("sess-{i}"), "github-403-use-gh", 0.15) {
            held += 1;
        }
    }
    assert!(
        (100..=210).contains(&held),
        "expected ~150/1000 shadow assignments, got {held}"
    );

    let compiled = sample_pack().compile().unwrap();
    let mut state = HiddenState::init(&compiled);
    let err_event = Event {
        seq: 1,
        ts_ms: 1000,
        kind: EventKind::ToolResult {
            call_id: "c1".to_string(),
            tool: "bash".to_string(),
            exit_code: 22,
            stdout_tail: String::new(),
            stderr_tail: "api.github.com 403 rate limit".to_string(),
            duration_ms: 50,
            target: None,
        },
    };
    let hint = state.step(&compiled, &err_event).unwrap().unwrap();
    let fb = Event {
        seq: 2,
        ts_ms: 1010,
        kind: EventKind::HintFeedback {
            hint_id: hint.hint_id,
            reflex_id: hint.reflex_id,
            status: HintFeedbackStatus::ShadowWithheld,
        },
    };
    state.step(&compiled, &fb).unwrap();

    // Refractory suppression must apply identically to ShadowWithheld so Treatment and Shadow remain balanced.
    let during_refractory = Event {
        seq: 4,
        ..err_event.clone()
    };
    assert!(state.step(&compiled, &during_refractory).unwrap().is_none());
    let rec = state.delivered_by_rule.get("github-403-use-gh").unwrap();
    assert_eq!(rec.count, 1);
    assert_eq!(rec.shadow_count, 1);
}

#[test]
fn causal_audit_proves_lift_identifies_no_lift_and_flags_backfire() {
    use reflex::audit::{AuditConfig, RuleVerdict, audit_tapes};

    let pack = ReflexPack {
        schema_version: PROTOCOL_VERSION.to_string(),
        pack_id: "audit-test-v1".to_string(),
        max_rules: 16,
        max_prompt_chars: 400,
        rules: vec![
            ReflexRule {
                id: "proven-helper".to_string(),
                description: "Clearly prevents repeats".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::EventKind {
                            kind: "tool_result".to_string(),
                        },
                        Condition::ExitNonZero,
                        Condition::StderrRegex {
                            pattern: "ERR_ALPHA".to_string(),
                        },
                    ],
                },
                prompt: "Use alpha fix".to_string(),
                max_lag: 1,
                refractory_events: 4,
                max_fires_per_session: 1,
            },
            ReflexRule {
                id: "useless-noise".to_string(),
                description: "Agent recovers identically with or without hint".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::EventKind {
                            kind: "tool_result".to_string(),
                        },
                        Condition::ExitNonZero,
                        Condition::StderrRegex {
                            pattern: "ERR_BETA".to_string(),
                        },
                    ],
                },
                prompt: "Obvious beta advice".to_string(),
                max_lag: 1,
                refractory_events: 4,
                max_fires_per_session: 1,
            },
            ReflexRule {
                id: "harmful-backfire".to_string(),
                description: "Triggers new failures after zero-error call".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::EventKind {
                            kind: "tool_call".to_string(),
                        },
                        Condition::ArgsRegex {
                            pattern: "GAMMA_OP".to_string(),
                        },
                    ],
                },
                prompt: "Bad gamma advice".to_string(),
                max_lag: 1,
                refractory_events: 4,
                max_fires_per_session: 1,
            },
        ],
    };
    let compiled = pack.compile().unwrap();

    let mut tapes: Vec<Vec<Event>> = Vec::new();
    // 6 Treatment tapes for proven-helper (0 repeats, all break_out) + 6 Shadow tapes (5/6 repeat)
    for i in 0..6 {
        tapes.push(vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::ToolResult {
                    call_id: "1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 1,
                    stdout_tail: String::new(),
                    stderr_tail: "ERR_ALPHA".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::HintFeedback {
                    hint_id: format!("ht_{i}"),
                    reflex_id: "proven-helper".to_string(),
                    status: HintFeedbackStatus::Delivered,
                },
            },
            Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::ToolResult {
                    call_id: "2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 0,
                    stdout_tail: "fixed".to_string(),
                    stderr_tail: String::new(),
                    duration_ms: 10,
                    target: None,
                },
            },
        ]);

        let shadow_repeats = i < 5;
        let mut st = vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::ToolResult {
                    call_id: "1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 1,
                    stdout_tail: String::new(),
                    stderr_tail: "ERR_ALPHA".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::HintFeedback {
                    hint_id: format!("hs_{i}"),
                    reflex_id: "proven-helper".to_string(),
                    status: HintFeedbackStatus::ShadowWithheld,
                },
            },
        ];
        if shadow_repeats {
            st.push(Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::ToolResult {
                    call_id: "2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 1,
                    stdout_tail: String::new(),
                    stderr_tail: "ERR_ALPHA again".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            });
        } else {
            st.push(Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::ToolResult {
                    call_id: "2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 0,
                    stdout_tail: "recovered".to_string(),
                    stderr_tail: String::new(),
                    duration_ms: 10,
                    target: None,
                },
            });
        }
        tapes.push(st);
    }

    // 5 Treatment + 5 Shadow tapes for useless-noise (0% repeat in both -> PruneNoLift)
    for i in 0..5 {
        for status in [
            HintFeedbackStatus::Delivered,
            HintFeedbackStatus::ShadowWithheld,
        ] {
            tapes.push(vec![
                Event {
                    seq: 1,
                    ts_ms: 1,
                    kind: EventKind::ToolResult {
                        call_id: "1".to_string(),
                        tool: "bash".to_string(),
                        exit_code: 1,
                        stdout_tail: String::new(),
                        stderr_tail: "ERR_BETA".to_string(),
                        duration_ms: 10,
                        target: None,
                    },
                },
                Event {
                    seq: 2,
                    ts_ms: 2,
                    kind: EventKind::HintFeedback {
                        hint_id: format!("hb_{i}_{status:?}"),
                        reflex_id: "useless-noise".to_string(),
                        status,
                    },
                },
                Event {
                    seq: 3,
                    ts_ms: 3,
                    kind: EventKind::ToolResult {
                        call_id: "2".to_string(),
                        tool: "bash".to_string(),
                        exit_code: 0,
                        stdout_tail: "ok".to_string(),
                        stderr_tail: String::new(),
                        duration_ms: 10,
                        target: None,
                    },
                },
            ]);
        }
    }

    // 5 Treatment + 5 Shadow tapes for harmful-backfire
    for i in 0..5 {
        for (status, exit_code, stderr_tail) in [
            (HintFeedbackStatus::Delivered, 1, "broke after bad hint"),
            (HintFeedbackStatus::ShadowWithheld, 0, ""),
        ] {
            tapes.push(vec![
                Event {
                    seq: 1,
                    ts_ms: 1,
                    kind: EventKind::ToolCall {
                        call_id: "1".to_string(),
                        tool: "bash".to_string(),
                        args: "GAMMA_OP".to_string(),
                        target: None,
                    },
                },
                Event {
                    seq: 2,
                    ts_ms: 2,
                    kind: EventKind::HintFeedback {
                        hint_id: format!("hg_{i}_{status:?}"),
                        reflex_id: "harmful-backfire".to_string(),
                        status,
                    },
                },
                Event {
                    seq: 3,
                    ts_ms: 3,
                    kind: EventKind::ToolResult {
                        call_id: "2".to_string(),
                        tool: "bash".to_string(),
                        exit_code,
                        stdout_tail: String::new(),
                        stderr_tail: stderr_tail.to_string(),
                        duration_ms: 10,
                        target: None,
                    },
                },
            ]);
        }
    }

    let report = audit_tapes(
        &compiled,
        &tapes,
        &AuditConfig {
            lookahead_events: 6,
            min_samples: 5,
        },
    )
    .unwrap();

    let by_id: std::collections::BTreeMap<_, _> = report
        .rules
        .iter()
        .map(|r| (r.rule_id.as_str(), r))
        .collect();

    let proven = by_id["proven-helper"];
    assert_eq!(proven.verdict, RuleVerdict::KeepProven);
    assert_eq!(proven.receipts.break_out, 6);
    assert!(proven.causal_lift.unwrap() > 0.8);
    assert!(proven.estimated_prevented_repeats >= 4.9);

    let noise = by_id["useless-noise"];
    assert_eq!(noise.verdict, RuleVerdict::PruneNoLift);

    let harmful = by_id["harmful-backfire"];
    assert_eq!(harmful.verdict, RuleVerdict::PruneHarmful);
    assert_eq!(harmful.receipts.backfire, 5);
}

#[test]
fn silent_nonzero_probes_do_not_collide_into_repeated_error_signature() {
    use reflex::state::extract_error_signature;

    assert!(extract_error_signature("bash", 1, "", "").is_none());
    assert!(extract_error_signature("bash", 1, "   \n ", "  ").is_none());
    assert!(extract_error_signature("bash", 0, "ok", "warning").is_none());
    let sig = extract_error_signature(
        "bash",
        1,
        "",
        "fatal: a branch named 'feat-123' already exists",
    )
    .expect("real stderr should produce signature");
    let sig2 = extract_error_signature(
        "bash",
        1,
        "",
        "fatal: a branch named 'feat-999' already exists",
    )
    .expect("normalized numbers should collapse into same signature");
    assert_eq!(sig.signature, sig2.signature);

    let pack = ReflexPack {
        schema_version: PROTOCOL_VERSION.to_string(),
        pack_id: "repeat-guard".to_string(),
        max_rules: 8,
        max_prompt_chars: 600,
        rules: vec![ReflexRule {
            id: "same-error".to_string(),
            description: "guard".to_string(),
            condition: Condition::RepeatedErrorSignature {
                min_count: 2,
                window_events: 16,
            },
            prompt: "Stop repeating the same error.".to_string(),
            max_lag: 2,
            refractory_events: 8,
            max_fires_per_session: 1,
        }],
    }
    .compile()
    .unwrap();

    let mut state = HiddenState::init(&pack);
    for seq in 1..=3 {
        let hint = state
            .step(
                &pack,
                &Event {
                    seq,
                    ts_ms: seq * 10,
                    kind: EventKind::ToolResult {
                        call_id: format!("rg_{seq}"),
                        tool: "bash".to_string(),
                        exit_code: 1,
                        stdout_tail: String::new(),
                        stderr_tail: String::new(),
                        duration_ms: 5,
                        target: None,
                    },
                },
            )
            .unwrap();
        assert!(
            hint.is_none(),
            "silent exit-1 probes must not trigger repeated error signature"
        );
    }
}

#[test]
fn mine_tapes_clusters_uncovered_repeats_and_candidate_gate_filters_noisy_rules() {
    use reflex::mine::{CandidateGate, MineConfig, mine_tapes, verify_candidate_rule};
    use reflex::pack::PackError;

    let base_pack = ReflexPack {
        schema_version: PROTOCOL_VERSION.to_string(),
        pack_id: "base-pack".to_string(),
        max_rules: 16,
        max_prompt_chars: 600,
        rules: vec![ReflexRule {
            id: "already-covered-403".to_string(),
            description: "covered".to_string(),
            condition: Condition::All {
                conditions: vec![
                    Condition::EventKind {
                        kind: "tool_result".to_string(),
                    },
                    Condition::StderrRegex {
                        pattern: "rate limit exceeded".to_string(),
                    },
                ],
            },
            prompt: "Use gh api.".to_string(),
            max_lag: 2,
            refractory_events: 8,
            max_fires_per_session: 1,
        }],
    }
    .compile()
    .unwrap();

    let mut tapes = Vec::new();
    // 3 tapes with an uncovered repeating error ("pnpm: command not found")
    // plus a covered repeating error ("rate limit exceeded")
    for tape_i in 0..3u64 {
        tapes.push(vec![
            Event {
                seq: 1,
                ts_ms: 100 + tape_i,
                kind: EventKind::ToolCall {
                    call_id: "c1".to_string(),
                    tool: "bash".to_string(),
                    args: r#"{"command":"pnpm test"}"#.to_string(),
                    target: None,
                },
            },
            Event {
                seq: 2,
                ts_ms: 110 + tape_i,
                kind: EventKind::ToolResult {
                    call_id: "c1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 127,
                    stdout_tail: String::new(),
                    stderr_tail: "zsh:1: command not found: pnpm".to_string(),
                    duration_ms: 5,
                    target: None,
                },
            },
            Event {
                seq: 3,
                ts_ms: 120 + tape_i,
                kind: EventKind::ToolCall {
                    call_id: "c2".to_string(),
                    tool: "bash".to_string(),
                    args: r#"{"command":"pnpm build"}"#.to_string(),
                    target: None,
                },
            },
            Event {
                seq: 4,
                ts_ms: 130 + tape_i,
                kind: EventKind::ToolResult {
                    call_id: "c2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 127,
                    stdout_tail: String::new(),
                    stderr_tail: "zsh:1: command not found: pnpm".to_string(),
                    duration_ms: 5,
                    target: None,
                },
            },
            // Covered error repeated twice should NOT dominate uncovered mining
            Event {
                seq: 5,
                ts_ms: 140 + tape_i,
                kind: EventKind::ToolResult {
                    call_id: "c3".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 22,
                    stdout_tail: String::new(),
                    stderr_tail: "API rate limit exceeded".to_string(),
                    duration_ms: 5,
                    target: None,
                },
            },
            Event {
                seq: 6,
                ts_ms: 150 + tape_i,
                kind: EventKind::ToolResult {
                    call_id: "c4".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 22,
                    stdout_tail: String::new(),
                    stderr_tail: "API rate limit exceeded".to_string(),
                    duration_ms: 5,
                    target: None,
                },
            },
        ]);
    }
    // 5 clean tapes with unrelated successful/normal operations
    for clean_i in 0..5u64 {
        tapes.push(vec![
            Event {
                seq: 1,
                ts_ms: 200 + clean_i,
                kind: EventKind::ToolCall {
                    call_id: "ok1".to_string(),
                    tool: "bash".to_string(),
                    args: r#"{"command":"cargo test"}"#.to_string(),
                    target: None,
                },
            },
            Event {
                seq: 2,
                ts_ms: 210 + clean_i,
                kind: EventKind::ToolResult {
                    call_id: "ok1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 0,
                    stdout_tail: "test result: ok".to_string(),
                    stderr_tail: String::new(),
                    duration_ms: 50,
                    target: None,
                },
            },
        ]);
    }

    let report = mine_tapes(&base_pack, &tapes, &MineConfig::default()).unwrap();
    assert_eq!(report.tapes_analyzed, 8);
    assert_eq!(report.clusters.len(), 1);
    let cluster = &report.clusters[0];
    assert_eq!(cluster.tool, "bash");
    assert_eq!(cluster.exit_code, 127);
    assert_eq!(cluster.affected_tapes, 3);
    assert_eq!(cluster.uncovered_repeats, 3);
    assert!(!cluster.sample_args.is_empty());
    assert!(!cluster.sample_stderr.is_empty());

    // Precise candidate passes offline replay gate with 100% hit rate and 0% FP
    let good_candidate = ReflexRule {
        id: "learned-pnpm-path".to_string(),
        description: "Load PATH or use corepack/homebrew pnpm".to_string(),
        condition: Condition::All {
            conditions: vec![
                Condition::EventKind {
                    kind: "tool_result".to_string(),
                },
                Condition::ToolName {
                    tool: "bash".to_string(),
                },
                Condition::ExitCode { code: 127 },
                Condition::StderrRegex {
                    pattern: r"(?i)command not found:\s*pnpm".to_string(),
                },
            ],
        },
        prompt: "`pnpm` is not on the default non-interactive PATH. Prepend `/opt/homebrew/bin` or check `which pnpm` instead of retrying bare `pnpm`.".to_string(),
        max_lag: 4,
        refractory_events: 8,
        max_fires_per_session: 1,
    };
    let good_check = verify_candidate_rule(
        &base_pack,
        &good_candidate,
        &tapes,
        &cluster.error_sig,
        &CandidateGate::default(),
    )
    .unwrap();
    assert!(good_check.gate_passed, "expected gate pass: {good_check:?}");
    assert_eq!(good_check.target_tapes, 3);
    assert_eq!(good_check.target_hits, 3);
    assert_eq!(good_check.clean_fp_tapes, 0);

    // Overly broad candidate fires on clean tapes and is rejected by FP gate
    let noisy_candidate = ReflexRule {
        id: "too-broad-bash".to_string(),
        description: "noisy".to_string(),
        condition: Condition::ToolName {
            tool: "bash".to_string(),
        },
        prompt: "Always interrupt bash.".to_string(),
        max_lag: 4,
        refractory_events: 8,
        max_fires_per_session: 1,
    };
    let bad_check = verify_candidate_rule(
        &base_pack,
        &noisy_candidate,
        &tapes,
        &cluster.error_sig,
        &CandidateGate::default(),
    )
    .unwrap();
    assert!(!bad_check.gate_passed);
    assert!(bad_check.false_positive_rate > 0.5);
    assert!(bad_check.rejection_reason.is_some());

    // Duplicate ID with existing pack is rejected
    let dup_candidate = ReflexRule {
        id: "already-covered-403".to_string(),
        ..good_candidate
    };
    let dup_err = verify_candidate_rule(
        &base_pack,
        &dup_candidate,
        &tapes,
        &cluster.error_sig,
        &CandidateGate::default(),
    )
    .unwrap_err();
    assert!(matches!(dup_err, PackError::DuplicateRuleId(_)));
}

#[test]
fn should_shadow_withhold_session_is_deterministic_and_balanced() {
    use reflex::protocol::should_shadow_withhold_session;

    assert!(!should_shadow_withhold_session("root-1", 0.0));
    assert!(!should_shadow_withhold_session("root-1", f64::NAN));
    assert!(should_shadow_withhold_session("root-1", 1.0));
    let first = should_shadow_withhold_session("root-42", 0.2);
    assert_eq!(first, should_shadow_withhold_session("root-42", 0.2));

    let held = (0..1000)
        .filter(|i| should_shadow_withhold_session(&format!("root-{i}"), 0.2))
        .count();
    assert!((140..=260).contains(&held), "got {held}");
}

#[test]
fn pack_validation_rejects_window_events_exceeding_max_window() {
    let mut bad_repeat = sample_pack();
    bad_repeat.rules[0].condition = Condition::RepeatedErrorSignature {
        min_count: 2,
        window_events: MAX_WINDOW_EVENTS + 1,
    };
    assert!(matches!(
        bad_repeat.compile(),
        Err(PackError::InvalidThreshold { .. })
    ));

    let mut bad_churn = sample_pack();
    bad_churn.rules[1].condition = Condition::TargetChurn {
        min_touches: 3,
        window_events: MAX_WINDOW_EVENTS + 1,
    };
    assert!(matches!(
        bad_churn.compile(),
        Err(PackError::InvalidThreshold { .. })
    ));
}

#[test]
fn outbox_eviction_clears_in_flight_and_session_start_resets_state() {
    let rules: Vec<ReflexRule> = (0..18)
        .map(|i| ReflexRule {
            id: format!("r-{i:02}"),
            description: format!("rule {i}"),
            condition: Condition::All {
                conditions: vec![
                    Condition::EventKind {
                        kind: "tool_result".to_string(),
                    },
                    Condition::StderrRegex {
                        pattern: format!("ERR_CODE_{i:02}"),
                    },
                ],
            },
            prompt: format!("Fix {i}"),
            max_lag: 2,
            refractory_events: 0,
            max_fires_per_session: 5,
        })
        .collect();
    let compiled = ReflexPack {
        schema_version: PROTOCOL_VERSION.to_string(),
        pack_id: "evict-pack".to_string(),
        max_rules: 32,
        max_prompt_chars: 200,
        rules,
    }
    .compile()
    .unwrap();

    let mut state = HiddenState::init(&compiled);
    for i in 0..17u64 {
        let ev = Event {
            seq: i + 1,
            ts_ms: (i + 1) * 10,
            kind: EventKind::ToolResult {
                call_id: format!("c{i}"),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: format!("ERR_CODE_{i:02}"),
                duration_ms: 5,
                target: None,
            },
        };
        assert!(state.step(&compiled, &ev).unwrap().is_some());
    }
    assert_eq!(state.evicted_hints, 1);
    assert!(!state.in_flight_by_rule.contains_key("r-00"));

    let re_hint = state
        .step(
            &compiled,
            &Event {
                seq: 18,
                ts_ms: 180,
                kind: EventKind::ToolResult {
                    call_id: "c18".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 1,
                    stdout_tail: String::new(),
                    stderr_tail: "ERR_CODE_00".to_string(),
                    duration_ms: 5,
                    target: None,
                },
            },
        )
        .unwrap()
        .expect("evicted rule should fire again");
    assert_eq!(re_hint.reflex_id, "r-00");
    assert_eq!(state.evicted_hints, 2);

    assert!(
        state
            .step(
                &compiled,
                &Event {
                    seq: 19,
                    ts_ms: 190,
                    kind: EventKind::SessionStart {
                        goal: "new task".to_string(),
                        cwd: "/new/cwd".to_string(),
                        meta: BTreeMap::new(),
                    },
                }
            )
            .unwrap()
            .is_none()
    );
    assert_eq!(state.consecutive_failures_all, 0);
    assert!(state.consecutive_failures_by_tool.is_empty());
    assert!(state.delivered_by_rule.is_empty());
    assert!(state.in_flight_by_rule.is_empty());
    assert!(state.outbox.is_empty());
    assert_eq!(state.window.len(), 1);
    assert_eq!(state.session_goal, "new task");
    assert_eq!(state.session_cwd, "/new/cwd");
}

#[test]
fn async_worker_tracks_evictions_and_drops_safely_under_saturation() {
    let rules: Vec<ReflexRule> = (0..18)
        .map(|i| ReflexRule {
            id: format!("w-{i:02}"),
            description: format!("rule {i}"),
            condition: Condition::All {
                conditions: vec![
                    Condition::EventKind {
                        kind: "tool_result".to_string(),
                    },
                    Condition::StderrRegex {
                        pattern: format!("WERR_{i:02}"),
                    },
                ],
            },
            prompt: format!("Fix {i}"),
            max_lag: 2,
            refractory_events: 0,
            max_fires_per_session: 5,
        })
        .collect();
    let compiled = ReflexPack {
        schema_version: PROTOCOL_VERSION.to_string(),
        pack_id: "worker-evict".to_string(),
        max_rules: 32,
        max_prompt_chars: 200,
        rules,
    }
    .compile()
    .unwrap();

    let worker = AsyncReflexWorker::spawn(compiled, None).unwrap();
    for i in 0..17u64 {
        assert!(worker.push_event(Event {
            seq: i + 1,
            ts_ms: (i + 1) * 10,
            kind: EventKind::ToolResult {
                call_id: format!("c{i}"),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: format!("WERR_{i:02}"),
                duration_ms: 5,
                target: None,
            },
        }));
    }
    let snap = HiddenState::from_bytes(&worker.snapshot_state().unwrap()).unwrap();
    assert_eq!(worker.evicted_hints(), 1);
    assert_eq!(snap.evicted_hints, 1);
    assert!(!snap.in_flight_by_rule.contains_key("w-00"));

    for seq in 100..2000u64 {
        let _ = worker.push_event(Event {
            seq,
            ts_ms: seq,
            kind: EventKind::AssistantTurn {
                text_tail: "working".to_string(),
                tool_calls: Vec::new(),
            },
        });
    }
    let _dropped = worker.dropped_events();
    drop(worker);
}

#[test]
fn replay_rejects_empty_corpus_requires_strict_positive_lead_and_avoids_seq_drift() {
    let compiled = sample_pack().compile().unwrap();

    let empty_report = evaluate_corpus(
        &compiled,
        &[],
        &ReplayGate {
            max_fp_rate: 0.0,
            min_hit_rate: 0.5,
        },
    )
    .unwrap();
    assert!(!empty_report.gate_passed);

    let clean_only = LabeledTape {
        name: "clean.jsonl".to_string(),
        label: TapeLabel::Clean,
        correction_seq: None,
        events: vec![Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "ok".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::new(),
            },
        }],
    };
    let clean_only_report = evaluate_corpus(
        &compiled,
        &[clean_only],
        &ReplayGate {
            max_fp_rate: 0.0,
            min_hit_rate: 0.5,
        },
    )
    .unwrap();
    assert!(!clean_only_report.gate_passed);
    assert_eq!(clean_only_report.hit_rate, 0.0);

    // Firing right on correction_seq (lead = 0) must NOT count as a pitfall hit.
    let lead_zero_tape = LabeledTape {
        name: "lead-zero.jsonl".to_string(),
        label: TapeLabel::Pitfall,
        correction_seq: Some(2),
        events: vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::SessionStart {
                    goal: "check github".to_string(),
                    cwd: "/repo".to_string(),
                    meta: BTreeMap::new(),
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::ToolResult {
                    call_id: "c1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 22,
                    stdout_tail: String::new(),
                    stderr_tail: "api.github.com 403 rate limit".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            },
        ],
    };
    let lead_zero_report = evaluate_corpus(
        &compiled,
        &[lead_zero_tape],
        &ReplayGate {
            max_fp_rate: 0.0,
            min_hit_rate: 1.0,
        },
    )
    .unwrap();
    assert!(!lead_zero_report.gate_passed);
    assert_eq!(lead_zero_report.pitfall_hits, 0);
    assert_eq!(lead_zero_report.outcomes[0].lead_steps, None);

    // Multiple rules firing must preserve original based_on_seq without drift.
    let multi_fire_tape = LabeledTape {
        name: "multi-fire.jsonl".to_string(),
        label: TapeLabel::Pitfall,
        correction_seq: Some(4),
        events: vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::ToolCall {
                    call_id: "c1".to_string(),
                    tool: "bash".to_string(),
                    args: "npx wrangler deploy".to_string(),
                    target: None,
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::ToolResult {
                    call_id: "c2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 22,
                    stdout_tail: String::new(),
                    stderr_tail: "api.github.com 403 rate limit".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            },
            Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::AssistantTurn {
                    text_tail: "still trying".to_string(),
                    tool_calls: Vec::new(),
                },
            },
            Event {
                seq: 4,
                ts_ms: 4,
                kind: EventKind::UserMessage {
                    text: "Stop and use CI/CD + gh".to_string(),
                },
            },
        ],
    };
    let multi_report = evaluate_corpus(
        &compiled,
        &[multi_fire_tape],
        &ReplayGate {
            max_fp_rate: 0.0,
            min_hit_rate: 1.0,
        },
    )
    .unwrap();
    assert!(multi_report.gate_passed);
    let hints = &multi_report.outcomes[0].delivered_hints;
    assert_eq!(hints.len(), 2);
    assert_eq!(hints[0].based_on_seq, 1);
    assert_eq!(hints[1].based_on_seq, 2);
    assert_eq!(multi_report.outcomes[0].lead_steps, Some(3));
}

#[test]
fn audit_deduplicates_tapes_checks_pack_hash_ignores_unknown_rules_and_dedups_hint_id() {
    use reflex::audit::{AuditConfig, RuleVerdict, audit_tapes};

    let compiled = sample_pack().compile().unwrap();
    let treat_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([
                    ("session_id".to_string(), "sess-treat-1".to_string()),
                    ("pack_hash".to_string(), compiled.pack_hash.clone()),
                ]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "c1".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "dup-hint-1".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::HintFeedback {
                hint_id: "dup-hint-1".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 5,
            ts_ms: 5,
            kind: EventKind::HintFeedback {
                hint_id: "unknown-1".to_string(),
                reflex_id: "non-existent-rule".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 6,
            ts_ms: 6,
            kind: EventKind::ToolResult {
                call_id: "c2".to_string(),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "ok".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: None,
            },
        },
    ];
    let shadow_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([
                    ("session_id".to_string(), "sess-shadow-1".to_string()),
                    ("pack_hash".to_string(), compiled.pack_hash.clone()),
                ]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "c1".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "hs-1".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::ShadowWithheld,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::ToolResult {
                call_id: "c2".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
    ];
    let wrong_pack_tape = vec![Event {
        seq: 1,
        ts_ms: 1,
        kind: EventKind::SessionStart {
            goal: "g".to_string(),
            cwd: "/repo".to_string(),
            meta: BTreeMap::from([
                ("session_id".to_string(), "sess-wrong-pack".to_string()),
                ("pack_hash".to_string(), "deadbeef".to_string()),
            ]),
        },
    }];

    let mut tapes = Vec::new();
    for _ in 0..5 {
        tapes.push(treat_tape.clone());
        tapes.push(shadow_tape.clone());
    }
    tapes.push(wrong_pack_tape);

    let report = audit_tapes(
        &compiled,
        &tapes,
        &AuditConfig {
            lookahead_events: 8,
            min_samples: 5,
        },
    )
    .unwrap();
    assert_eq!(report.tapes_analyzed, 2);
    assert_eq!(report.duplicate_tapes_skipped, 8);
    assert_eq!(report.mismatched_pack_tapes_skipped, 1);
    assert_eq!(report.unknown_rule_feedback_skipped, 1);
    assert_eq!(report.total_delivered, 1);
    assert_eq!(report.total_shadow_withheld, 1);
    let rule = report
        .rules
        .iter()
        .find(|r| r.rule_id == "github-403-use-gh")
        .unwrap();
    assert_eq!(rule.delivered_n, 1);
    assert_eq!(rule.verdict, RuleVerdict::Collecting);
}

#[test]
fn audit_fisher_exact_rejects_small_count_false_positive_and_requires_shadow_for_harmful() {
    use reflex::audit::{AuditConfig, RuleVerdict, audit_tapes};

    let compiled = sample_pack().compile().unwrap();
    let mut tapes = Vec::new();

    // 0/30 Treatment repeats vs 3/30 Shadow repeats -> z = 1.777, Fisher one-sided p ~= 0.1186 > 0.05
    for i in 0..30 {
        for (status, repeats, sid, hid) in [
            (
                HintFeedbackStatus::Delivered,
                false,
                format!("t-{i}"),
                format!("ht-{i}"),
            ),
            (
                HintFeedbackStatus::ShadowWithheld,
                i < 3,
                format!("s-{i}"),
                format!("hs-{i}"),
            ),
        ] {
            tapes.push(vec![
                Event {
                    seq: 1,
                    ts_ms: 1,
                    kind: EventKind::SessionStart {
                        goal: "g".to_string(),
                        cwd: "/repo".to_string(),
                        meta: BTreeMap::from([("session_id".to_string(), sid)]),
                    },
                },
                Event {
                    seq: 2,
                    ts_ms: 2,
                    kind: EventKind::ToolResult {
                        call_id: "c1".to_string(),
                        tool: "bash".to_string(),
                        exit_code: 22,
                        stdout_tail: String::new(),
                        stderr_tail: "api.github.com 403 rate limit".to_string(),
                        duration_ms: 10,
                        target: None,
                    },
                },
                Event {
                    seq: 3,
                    ts_ms: 3,
                    kind: EventKind::HintFeedback {
                        hint_id: hid,
                        reflex_id: "github-403-use-gh".to_string(),
                        status,
                    },
                },
                Event {
                    seq: 4,
                    ts_ms: 4,
                    kind: EventKind::ToolResult {
                        call_id: "c2".to_string(),
                        tool: "bash".to_string(),
                        exit_code: if repeats { 22 } else { 0 },
                        stdout_tail: if repeats {
                            String::new()
                        } else {
                            "ok".to_string()
                        },
                        stderr_tail: if repeats {
                            "api.github.com 403 rate limit".to_string()
                        } else {
                            String::new()
                        },
                        duration_ms: 10,
                        target: None,
                    },
                },
            ]);
        }
    }

    // 30 Treatment-only backfire tapes with 0 Shadow tapes must NOT be PruneHarmful.
    for i in 0..30 {
        tapes.push(vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::SessionStart {
                    goal: "g".to_string(),
                    cwd: "/repo".to_string(),
                    meta: BTreeMap::from([("session_id".to_string(), format!("bf-{i}"))]),
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::ToolCall {
                    call_id: "c1".to_string(),
                    tool: "bash".to_string(),
                    args: "npx wrangler deploy".to_string(),
                    target: None,
                },
            },
            Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::HintFeedback {
                    hint_id: format!("hbf-{i}"),
                    reflex_id: "lexical-deploy-ci".to_string(),
                    status: HintFeedbackStatus::Delivered,
                },
            },
            Event {
                seq: 4,
                ts_ms: 4,
                kind: EventKind::ToolResult {
                    call_id: "c2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 1,
                    stdout_tail: String::new(),
                    stderr_tail: "failed".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            },
        ]);
    }

    let report = audit_tapes(&compiled, &tapes, &AuditConfig::default()).unwrap();
    let gh = report
        .rules
        .iter()
        .find(|r| r.rule_id == "github-403-use-gh")
        .unwrap();
    assert!(gh.z_score.unwrap() > 1.7);
    let p = gh.fisher_p_value.unwrap();
    assert!((p - 0.118644).abs() < 1e-3, "unexpected Fisher p={p}");
    assert_eq!(gh.verdict, RuleVerdict::Collecting);

    let deploy = report
        .rules
        .iter()
        .find(|r| r.rule_id == "lexical-deploy-ci")
        .unwrap();
    assert_eq!(deploy.shadow_n, 0);
    assert_eq!(deploy.receipts.backfire, 30);
    assert_eq!(deploy.verdict, RuleVerdict::Collecting);
}

#[test]
fn audit_stratified_reduction_exposes_simpsons_paradox_and_keeps_signed_negative_prevented() {
    use reflex::audit::{AuditConfig, audit_tapes};

    let pack = ReflexPack {
        schema_version: PROTOCOL_VERSION.to_string(),
        pack_id: "simpson-pack".to_string(),
        max_rules: 8,
        max_prompt_chars: 200,
        rules: vec![
            ReflexRule {
                id: "rule-high".to_string(),
                description: "high baseline".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::EventKind {
                            kind: "tool_result".to_string(),
                        },
                        Condition::StderrRegex {
                            pattern: "HIGH_ERR".to_string(),
                        },
                    ],
                },
                prompt: "high".to_string(),
                max_lag: 1,
                refractory_events: 4,
                max_fires_per_session: 1,
            },
            ReflexRule {
                id: "rule-low".to_string(),
                description: "low baseline".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::EventKind {
                            kind: "tool_result".to_string(),
                        },
                        Condition::StderrRegex {
                            pattern: "LOW_ERR".to_string(),
                        },
                    ],
                },
                prompt: "low".to_string(),
                max_lag: 1,
                refractory_events: 4,
                max_fires_per_session: 1,
            },
        ],
    }
    .compile()
    .unwrap();

    let make_tape =
        |sid: &str, rule_id: &str, err: &str, status: HintFeedbackStatus, repeat: bool| {
            vec![
                Event {
                    seq: 1,
                    ts_ms: 1,
                    kind: EventKind::SessionStart {
                        goal: "g".to_string(),
                        cwd: "/repo".to_string(),
                        meta: BTreeMap::from([("session_id".to_string(), sid.to_string())]),
                    },
                },
                Event {
                    seq: 2,
                    ts_ms: 2,
                    kind: EventKind::ToolResult {
                        call_id: "1".to_string(),
                        tool: "bash".to_string(),
                        exit_code: 1,
                        stdout_tail: String::new(),
                        stderr_tail: err.to_string(),
                        duration_ms: 10,
                        target: None,
                    },
                },
                Event {
                    seq: 3,
                    ts_ms: 3,
                    kind: EventKind::HintFeedback {
                        hint_id: format!("h-{sid}"),
                        reflex_id: rule_id.to_string(),
                        status,
                    },
                },
                Event {
                    seq: 4,
                    ts_ms: 4,
                    kind: EventKind::ToolResult {
                        call_id: "2".to_string(),
                        tool: "bash".to_string(),
                        exit_code: if repeat { 1 } else { 0 },
                        stdout_tail: if repeat {
                            String::new()
                        } else {
                            "ok".to_string()
                        },
                        stderr_tail: if repeat {
                            err.to_string()
                        } else {
                            String::new()
                        },
                        duration_ms: 10,
                        target: None,
                    },
                },
            ]
        };

    // Rule High: T 9/10 (90%), S 80/100 (80%) -> -10pp; Rule Low: T 20/100 (20%), S 1/10 (10%) -> -10pp
    // Pooled shows +47.3pp (Simpson's Paradox), while stratified is -10pp and net prevented is -11.0.
    let mut tapes = Vec::new();
    for i in 0..10 {
        tapes.push(make_tape(
            &format!("ht-{i}"),
            "rule-high",
            "HIGH_ERR",
            HintFeedbackStatus::Delivered,
            i < 9,
        ));
    }
    for i in 0..100 {
        tapes.push(make_tape(
            &format!("hs-{i}"),
            "rule-high",
            "HIGH_ERR",
            HintFeedbackStatus::ShadowWithheld,
            i < 80,
        ));
    }
    for i in 0..100 {
        tapes.push(make_tape(
            &format!("lt-{i}"),
            "rule-low",
            "LOW_ERR",
            HintFeedbackStatus::Delivered,
            i < 20,
        ));
    }
    for i in 0..10 {
        tapes.push(make_tape(
            &format!("ls-{i}"),
            "rule-low",
            "LOW_ERR",
            HintFeedbackStatus::ShadowWithheld,
            i < 1,
        ));
    }

    let report = audit_tapes(&pack, &tapes, &AuditConfig::default()).unwrap();
    assert!(report.repeat_rate_reduction.unwrap() > 0.4);
    assert!((report.stratified_repeat_reduction.unwrap() - (-0.10)).abs() < 1e-6);
    assert!((report.estimated_prevented_repeats - (-11.0)).abs() < 1e-6);
    for rule in &report.rules {
        assert!(rule.estimated_prevented_repeats < 0.0);
    }
}

#[test]
fn audit_handles_truncated_delayed_relapse_human_rescue_and_stale_counter_carryover() {
    use reflex::audit::{AuditConfig, audit_tapes};

    let compiled = sample_pack().compile().unwrap();

    let truncated_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "trunc-1".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "c1".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "h-trunc".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
    ];

    let delayed_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "delayed-1".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "c1".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "h-delayed".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::ToolResult {
                call_id: "c2".to_string(),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "ok1".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 5,
            ts_ms: 5,
            kind: EventKind::ToolResult {
                call_id: "c3".to_string(),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "ok2".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 6,
            ts_ms: 6,
            kind: EventKind::ToolResult {
                call_id: "c4".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    let human_rescued_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "rescue-1".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "c1".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "h-rescue".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::UserMessage {
                text: "Use gh api instead!".to_string(),
            },
        },
        Event {
            seq: 5,
            ts_ms: 5,
            kind: EventKind::ToolResult {
                call_id: "c2".to_string(),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "ok after human rescue".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    let stale_counter_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "stale-1".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolCall {
                call_id: "1".to_string(),
                tool: "edit".to_string(),
                args: "patch".to_string(),
                target: Some("src/app.rs".to_string()),
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::ToolResult {
                call_id: "1".to_string(),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: "fail 1".to_string(),
                duration_ms: 10,
                target: Some("src/app.rs".to_string()),
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::ToolResult {
                call_id: "2".to_string(),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: "fail 2".to_string(),
                duration_ms: 10,
                target: Some("src/app.rs".to_string()),
            },
        },
        Event {
            seq: 5,
            ts_ms: 5,
            kind: EventKind::HintFeedback {
                hint_id: "h-thrash".to_string(),
                reflex_id: "thrashing-same-target".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 6,
            ts_ms: 6,
            kind: EventKind::ToolCall {
                call_id: "3".to_string(),
                tool: "edit".to_string(),
                args: "proper refactor".to_string(),
                target: Some("src/app.rs".to_string()),
            },
        },
        Event {
            seq: 7,
            ts_ms: 7,
            kind: EventKind::ToolResult {
                call_id: "3".to_string(),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "tests pass".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: Some("src/app.rs".to_string()),
            },
        },
    ];

    let report = audit_tapes(
        &compiled,
        &[
            truncated_tape,
            delayed_tape,
            human_rescued_tape,
            stale_counter_tape,
        ],
        &AuditConfig {
            lookahead_events: 2,
            min_samples: 5,
        },
    )
    .unwrap();

    let gh = report
        .rules
        .iter()
        .find(|r| r.rule_id == "github-403-use-gh")
        .unwrap();
    assert_eq!(gh.delivered_n, 3);
    assert_eq!(gh.valid_treatment_n, 2);
    assert_eq!(gh.truncated_n, 1);
    assert_eq!(gh.receipts.truncated, 1);
    assert_eq!(gh.receipts.delayed_relapse, 1);
    assert_eq!(gh.receipts.inconclusive, 1);
    assert_eq!(gh.receipts.break_out, 0);
    assert_eq!(gh.treatment_short_repeat_rate, Some(0.0));
    assert_eq!(gh.treatment_repeat_rate, Some(0.5));
    assert_eq!(gh.delayed_relapse_rate, Some(0.5));

    let thrash = report
        .rules
        .iter()
        .find(|r| r.rule_id == "thrashing-same-target")
        .unwrap();
    assert_eq!(thrash.receipts.ignored, 0);
    assert_eq!(thrash.receipts.break_out, 1);
    assert_eq!(thrash.treatment_repeat_rate, Some(0.0));
}

#[test]
fn audit_async_delayed_feedback_and_unattributed_feedback_do_not_misclassify_backfire() {
    use reflex::audit::{AuditConfig, audit_tapes};

    let compiled = sample_pack().compile().unwrap();
    // 1. Triggered on error at seq=2 (emits h_2_1), then non-error ToolCall at seq=3,
    //    then delayed HintFeedback for h_2_1 at seq=4, then 1 follow-up error at seq=5.
    //    Must NOT be misclassified as backfire (triggered_on_error was true, only 1 post error).
    let delayed_fb_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "p1-1-delayed".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "c1".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::ToolCall {
                call_id: "c2".to_string(),
                tool: "bash".to_string(),
                args: "gh api /repos/x/y".to_string(),
                target: None,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::HintFeedback {
                hint_id: "h_2_1".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 5,
            ts_ms: 5,
            kind: EventKind::ToolResult {
                call_id: "c2".to_string(),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: "unrelated transient error".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    // 2. Unattributed external feedback (rule never emitted in this tape) followed by 1 error
    //    must NOT be treated as triggered_on_error=false backfire.
    let unattributed_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "p1-1-unattr".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::HintFeedback {
                hint_id: "ext-99".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::ToolResult {
                call_id: "c1".to_string(),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: "single error".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    let report = audit_tapes(
        &compiled,
        &[delayed_fb_tape, unattributed_tape],
        &AuditConfig {
            lookahead_events: 4,
            min_samples: 5,
        },
    )
    .unwrap();
    let gh = report
        .rules
        .iter()
        .find(|r| r.rule_id == "github-403-use-gh")
        .unwrap();
    assert_eq!(gh.receipts.backfire, 0);
    assert_eq!(gh.receipts.inconclusive, 2);
}

#[test]
fn audit_rejects_blank_hint_id_and_invalid_feedback_before_stepping_state() {
    use reflex::audit::{AuditConfig, audit_tapes};

    let compiled = sample_pack().compile().unwrap();
    let tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "p1-2-blank".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "c1".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "   ".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::HintFeedback {
                hint_id: "".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 5,
            ts_ms: 5,
            kind: EventKind::ToolResult {
                call_id: "c2".to_string(),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "ok".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    let report = audit_tapes(&compiled, &[tape], &AuditConfig::default()).unwrap();
    assert_eq!(report.total_delivered, 0);
    assert_eq!(report.invalid_feedback_skipped, 2);
}

#[test]
fn audit_validates_pack_hash_before_dedup_and_isolates_multi_session_tapes() {
    use reflex::audit::{AuditConfig, audit_tapes};

    let compiled = sample_pack().compile().unwrap();
    // Wrong pack_hash tape comes FIRST with the same session_id; it must NOT poison dedup for the valid tape.
    let bad_pack_tape = vec![Event {
        seq: 1,
        ts_ms: 1,
        kind: EventKind::SessionStart {
            goal: "g".to_string(),
            cwd: "/repo".to_string(),
            meta: BTreeMap::from([
                ("session_id".to_string(), "shared-sid".to_string()),
                ("pack_hash".to_string(), "wrong-hash".to_string()),
            ]),
        },
    }];
    let good_pack_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([
                    ("session_id".to_string(), "shared-sid".to_string()),
                    ("pack_hash".to_string(), compiled.pack_hash.clone()),
                ]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "c1".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "h_2_1".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::ToolResult {
                call_id: "c2".to_string(),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "ok".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    // Multi-session tape: Session A ends immediately after HintFeedback, Session B starts and succeeds.
    // Session A's exposure must be classified as truncated, NEVER credited with Session B's success.
    let multi_session_tape = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "session A".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "multi-A".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "a1".to_string(),
                tool: "bash".to_string(),
                exit_code: 22,
                stdout_tail: String::new(),
                stderr_tail: "api.github.com 403 rate limit".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "h_a".to_string(),
                reflex_id: "github-403-use-gh".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::SessionStart {
                goal: "session B".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "multi-B".to_string())]),
            },
        },
        Event {
            seq: 5,
            ts_ms: 5,
            kind: EventKind::ToolResult {
                call_id: "b1".to_string(),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "B succeeded".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    let report = audit_tapes(
        &compiled,
        &[bad_pack_tape, good_pack_tape, multi_session_tape],
        &AuditConfig::default(),
    )
    .unwrap();
    assert_eq!(report.mismatched_pack_tapes_skipped, 1);
    assert_eq!(report.duplicate_tapes_skipped, 0);
    assert_eq!(report.tapes_analyzed, 3);
    let gh = report
        .rules
        .iter()
        .find(|r| r.rule_id == "github-403-use-gh")
        .unwrap();
    assert_eq!(gh.delivered_n, 2);
    assert_eq!(gh.valid_treatment_n, 1);
    assert_eq!(gh.truncated_n, 1);
    assert_eq!(gh.receipts.break_out, 1);
    assert_eq!(gh.receipts.truncated, 1);
}

#[test]
fn audit_recursive_fresh_match_handles_nested_all_window_lexical_and_double_negation() {
    use reflex::audit::{AuditConfig, audit_tapes};

    let pack = ReflexPack {
        schema_version: PROTOCOL_VERSION.to_string(),
        pack_id: "p1-4-pack".to_string(),
        max_rules: 8,
        max_prompt_chars: 200,
        rules: vec![
            ReflexRule {
                id: "nested-consec".to_string(),
                description: "nested All with tool-specific consecutive failures".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::EventKind {
                            kind: "tool_result".to_string(),
                        },
                        Condition::All {
                            conditions: vec![Condition::ConsecutiveFailures {
                                min_count: 1,
                                tool: Some("bash".to_string()),
                            }],
                        },
                    ],
                },
                prompt: "stop bash fail".to_string(),
                max_lag: 1,
                refractory_events: 4,
                max_fires_per_session: 1,
            },
            ReflexRule {
                id: "window-lex".to_string(),
                description: "window lexical score with EventKind".to_string(),
                condition: Condition::All {
                    conditions: vec![
                        Condition::EventKind {
                            kind: "tool_result".to_string(),
                        },
                        Condition::LexicalScore {
                            terms: vec![WeightedTerm {
                                term: "timeout_sentinel".to_string(),
                                weight: 1.0,
                            }],
                            threshold: 1.0,
                            scope: LexicalScope::Window,
                        },
                    ],
                },
                prompt: "avoid timeout".to_string(),
                max_lag: 1,
                refractory_events: 4,
                max_fires_per_session: 1,
            },
            ReflexRule {
                id: "double-not-err".to_string(),
                description: "double negation over ExitNonZero".to_string(),
                condition: Condition::Not {
                    condition: Box::new(Condition::Not {
                        condition: Box::new(Condition::ExitNonZero),
                    }),
                },
                prompt: "non-zero again".to_string(),
                max_lag: 1,
                refractory_events: 4,
                max_fires_per_session: 1,
            },
        ],
    }
    .compile()
    .unwrap();

    // Case A: bash fails, hint delivered, then another tool ("read") succeeds -> must NOT be ignored!
    let tape_nested = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "p1-4-nested".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "1".to_string(),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: "bash err".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "h-nested".to_string(),
                reflex_id: "nested-consec".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::ToolResult {
                call_id: "2".to_string(),
                tool: "read".to_string(),
                exit_code: 0,
                stdout_tail: "read ok".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    // Case B: window lexical hits "timeout_sentinel", hint delivered, then unrelated clean tool_result -> NOT ignored!
    let tape_lex = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "p1-4-lex".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "1".to_string(),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: "hit timeout_sentinel".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "h-lex".to_string(),
                reflex_id: "window-lex".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::ToolResult {
                call_id: "2".to_string(),
                tool: "bash".to_string(),
                exit_code: 0,
                stdout_tail: "completely clean".to_string(),
                stderr_tail: String::new(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    // Case C: Not(Not(ExitNonZero)) followed by real non-zero ToolResult -> MUST detect repeat (ignored)!
    let tape_double_not = vec![
        Event {
            seq: 1,
            ts_ms: 1,
            kind: EventKind::SessionStart {
                goal: "g".to_string(),
                cwd: "/repo".to_string(),
                meta: BTreeMap::from([("session_id".to_string(), "p1-4-dnot".to_string())]),
            },
        },
        Event {
            seq: 2,
            ts_ms: 2,
            kind: EventKind::ToolResult {
                call_id: "1".to_string(),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: "boom1".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
        Event {
            seq: 3,
            ts_ms: 3,
            kind: EventKind::HintFeedback {
                hint_id: "h-dnot".to_string(),
                reflex_id: "double-not-err".to_string(),
                status: HintFeedbackStatus::Delivered,
            },
        },
        Event {
            seq: 4,
            ts_ms: 4,
            kind: EventKind::ToolResult {
                call_id: "2".to_string(),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: "boom2".to_string(),
                duration_ms: 10,
                target: None,
            },
        },
    ];

    let report = audit_tapes(
        &pack,
        &[tape_nested, tape_lex, tape_double_not],
        &AuditConfig::default(),
    )
    .unwrap();
    let by_id: BTreeMap<_, _> = report
        .rules
        .iter()
        .map(|r| (r.rule_id.as_str(), r))
        .collect();
    assert_eq!(by_id["nested-consec"].receipts.ignored, 0);
    assert_eq!(by_id["nested-consec"].receipts.break_out, 1);
    assert_eq!(by_id["window-lex"].receipts.ignored, 0);
    assert_eq!(by_id["window-lex"].receipts.break_out, 1);
    assert_eq!(by_id["double-not-err"].receipts.ignored, 1);
    assert_eq!(by_id["double-not-err"].treatment_repeat_rate, Some(1.0));
}

#[test]
fn audit_clamps_min_samples_and_handles_exact_rational_and_fisher_boundaries() {
    use reflex::audit::{AuditConfig, RuleVerdict, audit_tapes};

    let compiled = sample_pack().compile().unwrap();

    // 1. min_samples=0 must clamp to >= 1 so rules with 0 samples remain Collecting (not PruneNoLift).
    let zero_report = audit_tapes(
        &compiled,
        &[],
        &AuditConfig {
            lookahead_events: 8,
            min_samples: 0,
        },
    )
    .unwrap();
    for rule in &zero_report.rules {
        assert_eq!(rule.verdict, RuleVerdict::Collecting);
    }

    // 2. Exact Fisher boundary: T = 0/95, S = 1/5 -> exact p = 5/100 = 0.05, lift = 0.20 >= 0.05 -> KeepProven.
    let mut fisher_tapes = Vec::new();
    for i in 0..95 {
        fisher_tapes.push(vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::SessionStart {
                    goal: "g".to_string(),
                    cwd: "/repo".to_string(),
                    meta: BTreeMap::from([("session_id".to_string(), format!("ft-{i}"))]),
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::ToolResult {
                    call_id: "1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 22,
                    stdout_tail: String::new(),
                    stderr_tail: "api.github.com 403 rate limit".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            },
            Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::HintFeedback {
                    hint_id: format!("hft-{i}"),
                    reflex_id: "github-403-use-gh".to_string(),
                    status: HintFeedbackStatus::Delivered,
                },
            },
            Event {
                seq: 4,
                ts_ms: 4,
                kind: EventKind::ToolResult {
                    call_id: "2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 0,
                    stdout_tail: "ok".to_string(),
                    stderr_tail: String::new(),
                    duration_ms: 10,
                    target: None,
                },
            },
        ]);
    }
    for i in 0..5 {
        let rep = i == 0;
        fisher_tapes.push(vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::SessionStart {
                    goal: "g".to_string(),
                    cwd: "/repo".to_string(),
                    meta: BTreeMap::from([("session_id".to_string(), format!("fs-{i}"))]),
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::ToolResult {
                    call_id: "1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 22,
                    stdout_tail: String::new(),
                    stderr_tail: "api.github.com 403 rate limit".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            },
            Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::HintFeedback {
                    hint_id: format!("hfs-{i}"),
                    reflex_id: "github-403-use-gh".to_string(),
                    status: HintFeedbackStatus::ShadowWithheld,
                },
            },
            Event {
                seq: 4,
                ts_ms: 4,
                kind: EventKind::ToolResult {
                    call_id: "2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: if rep { 22 } else { 0 },
                    stdout_tail: if rep { String::new() } else { "ok".to_string() },
                    stderr_tail: if rep {
                        "api.github.com 403 rate limit".to_string()
                    } else {
                        String::new()
                    },
                    duration_ms: 10,
                    target: None,
                },
            },
        ]);
    }
    let fisher_report = audit_tapes(
        &compiled,
        &fisher_tapes,
        &AuditConfig {
            lookahead_events: 4,
            min_samples: 5,
        },
    )
    .unwrap();
    let gh = fisher_report
        .rules
        .iter()
        .find(|r| r.rule_id == "github-403-use-gh")
        .unwrap();
    assert!((gh.fisher_p_value.unwrap() - 0.05).abs() < 1e-9);
    assert_eq!(gh.verdict, RuleVerdict::KeepProven);

    // 3. Exact rational lift boundary: T = 10/100 (10%) vs S = 15/100 (15%), where 0.15 - 0.10
    //    is 0.04999999999999999 in IEEE 754; with exact integer comparison (lift == 5/100) and
    //    T=100/1000 vs S=150/1000 (Fisher p < 0.0005), it must be KeepProven, not Collecting!
    let mut rat_tapes = Vec::new();
    for i in 0..1000 {
        for (status, rep, sid, hid) in [
            (
                HintFeedbackStatus::Delivered,
                i < 100,
                format!("rt-{i}"),
                format!("hrt-{i}"),
            ),
            (
                HintFeedbackStatus::ShadowWithheld,
                i < 150,
                format!("rs-{i}"),
                format!("hrs-{i}"),
            ),
        ] {
            rat_tapes.push(vec![
                Event {
                    seq: 1,
                    ts_ms: 1,
                    kind: EventKind::SessionStart {
                        goal: "g".to_string(),
                        cwd: "/repo".to_string(),
                        meta: BTreeMap::from([("session_id".to_string(), sid)]),
                    },
                },
                Event {
                    seq: 2,
                    ts_ms: 2,
                    kind: EventKind::ToolResult {
                        call_id: "1".to_string(),
                        tool: "bash".to_string(),
                        exit_code: 22,
                        stdout_tail: String::new(),
                        stderr_tail: "api.github.com 403 rate limit".to_string(),
                        duration_ms: 10,
                        target: None,
                    },
                },
                Event {
                    seq: 3,
                    ts_ms: 3,
                    kind: EventKind::HintFeedback {
                        hint_id: hid,
                        reflex_id: "github-403-use-gh".to_string(),
                        status,
                    },
                },
                Event {
                    seq: 4,
                    ts_ms: 4,
                    kind: EventKind::ToolResult {
                        call_id: "2".to_string(),
                        tool: "bash".to_string(),
                        exit_code: if rep { 22 } else { 0 },
                        stdout_tail: if rep { String::new() } else { "ok".to_string() },
                        stderr_tail: if rep {
                            "api.github.com 403 rate limit".to_string()
                        } else {
                            String::new()
                        },
                        duration_ms: 10,
                        target: None,
                    },
                },
            ]);
        }
    }
    let rat_report = audit_tapes(&compiled, &rat_tapes, &AuditConfig::default()).unwrap();
    let gh_rat = rat_report
        .rules
        .iter()
        .find(|r| r.rule_id == "github-403-use-gh")
        .unwrap();
    assert_eq!(gh_rat.verdict, RuleVerdict::KeepProven);
}

#[test]
fn session_start_isolates_min_steps_delayed_ack_and_worker_cross_session_outbox() {
    let pack = ReflexPack {
        schema_version: PROTOCOL_VERSION.to_string(),
        pack_id: "p1-6-pack".to_string(),
        max_rules: 8,
        max_prompt_chars: 200,
        rules: vec![ReflexRule {
            id: "min-step-rule".to_string(),
            description: "only fire at session_events >= 3".to_string(),
            condition: Condition::All {
                conditions: vec![
                    Condition::MinSteps { min_events: 3 },
                    Condition::EventKind {
                        kind: "tool_result".to_string(),
                    },
                    Condition::ExitNonZero,
                ],
            },
            prompt: "step >= 3 fail".to_string(),
            max_lag: 4,
            refractory_events: 2,
            max_fires_per_session: 1,
        }],
    }
    .compile()
    .unwrap();

    let mut state = HiddenState::init(&pack);
    for seq in 1..=3u64 {
        let ev = Event {
            seq,
            ts_ms: seq * 10,
            kind: EventKind::ToolResult {
                call_id: format!("a{seq}"),
                tool: "bash".to_string(),
                exit_code: 1,
                stdout_tail: String::new(),
                stderr_tail: "err".to_string(),
                duration_ms: 5,
                target: None,
            },
        };
        let h = state.step(&pack, &ev).unwrap();
        if seq == 3 {
            assert!(h.is_some());
        } else {
            assert!(h.is_none());
        }
    }
    // Start session B at seq=4: session_events resets to 1, session_epoch becomes 1.
    state
        .step(
            &pack,
            &Event {
                seq: 4,
                ts_ms: 40,
                kind: EventKind::SessionStart {
                    goal: "B".to_string(),
                    cwd: "/b".to_string(),
                    meta: BTreeMap::new(),
                },
            },
        )
        .unwrap();
    assert_eq!(state.session_epoch, 1);
    assert_eq!(state.session_events, 1);

    // Delayed ACK from session A ("h_3_1") must be ignored and NOT burn session B's quota.
    state
        .step(
            &pack,
            &Event {
                seq: 5,
                ts_ms: 50,
                kind: EventKind::HintFeedback {
                    hint_id: "h_3_1".to_string(),
                    reflex_id: "min-step-rule".to_string(),
                    status: HintFeedbackStatus::Delivered,
                },
            },
        )
        .unwrap();
    assert!(
        !state.delivered_by_rule.contains_key("min-step-rule"),
        "stale ACK from session A must not consume session B delivery budget"
    );
    assert_eq!(
        state.session_events, 1,
        "stale ACK from session A must not advance session B session_events"
    );
    let b_first_fail = state
        .step(
            &pack,
            &Event {
                seq: 6,
                ts_ms: 55,
                kind: EventKind::ToolResult {
                    call_id: "b1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 1,
                    stdout_tail: String::new(),
                    stderr_tail: "err".to_string(),
                    duration_ms: 5,
                    target: None,
                },
            },
        )
        .unwrap();
    assert!(
        b_first_fail.is_none(),
        "B's first failure (session_events=2) must not trigger MinSteps(3) after a stale ACK"
    );

    // Reset once more to verify clean MinSteps(3) isolation on session C.
    state
        .step(
            &pack,
            &Event {
                seq: 7,
                ts_ms: 60,
                kind: EventKind::SessionStart {
                    goal: "C".to_string(),
                    cwd: "/c".to_string(),
                    meta: BTreeMap::new(),
                },
            },
        )
        .unwrap();
    let c_step2 = state
        .step(
            &pack,
            &Event {
                seq: 8,
                ts_ms: 70,
                kind: EventKind::ToolResult {
                    call_id: "c2".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 1,
                    stdout_tail: String::new(),
                    stderr_tail: "err".to_string(),
                    duration_ms: 5,
                    target: None,
                },
            },
        )
        .unwrap();
    assert!(
        c_step2.is_none(),
        "MinSteps(3) must check session_events, not cumulative total_events"
    );

    // AsyncReflexWorker cross-session outbox isolation:
    // Hint emitted in session A must NOT be returned after session B's SessionStart is pushed.
    let compiled = sample_pack().compile().unwrap();
    let worker = AsyncReflexWorker::spawn(compiled, None).unwrap();
    assert!(worker.push_event(Event {
        seq: 1,
        ts_ms: 10,
        kind: EventKind::ToolCall {
            call_id: "a1".to_string(),
            tool: "bash".to_string(),
            args: "npx wrangler deploy".to_string(),
            target: None,
        },
    }));
    // Wait until worker has processed event 1 via snapshot_state().
    let _ = worker.snapshot_state().unwrap();
    // Push SessionStart for session B and immediately poll without waiting.
    assert!(worker.push_event(Event {
        seq: 2,
        ts_ms: 20,
        kind: EventKind::SessionStart {
            goal: "session B".to_string(),
            cwd: "/b".to_string(),
            meta: BTreeMap::new(),
        },
    }));
    let poll_after_reset = worker.try_poll_hint(2);
    assert!(
        poll_after_reset.hint.is_none(),
        "session A hint must never leak to session B after SessionStart"
    );
}

#[test]
fn replay_rejects_out_of_order_or_duplicate_seq_and_ignores_historical_feedback() {
    let compiled = sample_pack().compile().unwrap();

    // 1. Out-of-order seq must fail with NonMonotonicSeq instead of fabricating lead time.
    let ooo_tape = LabeledTape {
        name: "ooo.jsonl".to_string(),
        label: TapeLabel::Pitfall,
        correction_seq: Some(5),
        events: vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::SessionStart {
                    goal: "g".to_string(),
                    cwd: "/repo".to_string(),
                    meta: BTreeMap::new(),
                },
            },
            Event {
                seq: 5,
                ts_ms: 5,
                kind: EventKind::UserMessage {
                    text: "stop".to_string(),
                },
            },
            Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::ToolResult {
                    call_id: "c1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 22,
                    stdout_tail: String::new(),
                    stderr_tail: "api.github.com 403 rate limit".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            },
        ],
    };
    let err = evaluate_corpus(
        &compiled,
        &[ooo_tape],
        &ReplayGate {
            max_fp_rate: 0.0,
            min_hit_rate: 0.5,
        },
    )
    .unwrap_err();
    assert!(matches!(
        err,
        StateError::NonMonotonicSeq {
            last_seq: 5,
            incoming_seq: 3
        }
    ));

    // 2. Duplicate seq must also fail.
    let dup_seq_tape = LabeledTape {
        name: "dup-seq.jsonl".to_string(),
        label: TapeLabel::Clean,
        correction_seq: None,
        events: vec![
            Event {
                seq: 2,
                ts_ms: 1,
                kind: EventKind::SessionStart {
                    goal: "g".to_string(),
                    cwd: "/repo".to_string(),
                    meta: BTreeMap::new(),
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::AssistantTurn {
                    text_tail: "hi".to_string(),
                    tool_calls: Vec::new(),
                },
            },
        ],
    };
    assert!(matches!(
        evaluate_corpus(
            &compiled,
            &[dup_seq_tape],
            &ReplayGate {
                max_fp_rate: 0.0,
                min_hit_rate: 0.0,
            }
        ),
        Err(StateError::NonMonotonicSeq {
            last_seq: 2,
            incoming_seq: 2
        })
    ));

    // 3. Historical HintFeedback embedded in tape must be ignored during replay.
    let hist_fb_tape = LabeledTape {
        name: "hist-fb.jsonl".to_string(),
        label: TapeLabel::Pitfall,
        correction_seq: Some(5),
        events: vec![
            Event {
                seq: 1,
                ts_ms: 1,
                kind: EventKind::HintFeedback {
                    hint_id: "old-1".to_string(),
                    reflex_id: "github-403-use-gh".to_string(),
                    status: HintFeedbackStatus::Delivered,
                },
            },
            Event {
                seq: 2,
                ts_ms: 2,
                kind: EventKind::HintFeedback {
                    hint_id: "old-2".to_string(),
                    reflex_id: "github-403-use-gh".to_string(),
                    status: HintFeedbackStatus::Delivered,
                },
            },
            Event {
                seq: 3,
                ts_ms: 3,
                kind: EventKind::ToolResult {
                    call_id: "c1".to_string(),
                    tool: "bash".to_string(),
                    exit_code: 22,
                    stdout_tail: String::new(),
                    stderr_tail: "api.github.com 403 rate limit".to_string(),
                    duration_ms: 10,
                    target: None,
                },
            },
            Event {
                seq: 5,
                ts_ms: 5,
                kind: EventKind::UserMessage {
                    text: "stop".to_string(),
                },
            },
        ],
    };
    let report = evaluate_corpus(
        &compiled,
        &[hist_fb_tape],
        &ReplayGate {
            max_fp_rate: 0.0,
            min_hit_rate: 1.0,
        },
    )
    .unwrap();
    assert!(report.gate_passed);
    assert_eq!(report.pitfall_hits, 1);
    assert_eq!(report.outcomes[0].lead_steps, Some(2));
}

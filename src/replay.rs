use crate::pack::CompiledPack;
use crate::protocol::{Event, EventKind, Hint, HintFeedbackStatus};
use crate::state::{HiddenState, StateError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TapeLabel {
    Clean,
    Pitfall,
}

#[derive(Debug, Clone)]
pub struct LabeledTape {
    pub name: String,
    pub label: TapeLabel,
    pub correction_seq: Option<u64>,
    pub events: Vec<Event>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TapeReplayOutcome {
    pub name: String,
    pub label: TapeLabel,
    pub delivered_hints: Vec<Hint>,
    pub dropped_stale: usize,
    pub lead_steps: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RuleAttribution {
    pub rule_id: String,
    pub clean_fires: usize,
    pub pitfall_fires: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayGate {
    pub max_fp_rate: f64,
    pub min_hit_rate: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayReport {
    pub pack_id: String,
    pub pack_hash: String,
    pub clean_tapes: usize,
    pub clean_tapes_with_fp: usize,
    pub total_clean_hints: usize,
    pub false_positive_rate: f64,
    pub pitfall_tapes: usize,
    pub pitfall_hits: usize,
    pub hit_rate: f64,
    pub avg_lead_steps: Option<f64>,
    pub gate_passed: bool,
    pub rules: Vec<RuleAttribution>,
    pub outcomes: Vec<TapeReplayOutcome>,
}

pub fn replay_tape(
    pack: &CompiledPack,
    tape: &LabeledTape,
) -> Result<TapeReplayOutcome, StateError> {
    let mut prev_orig_seq: Option<u64> = None;
    for event in &tape.events {
        if let Some(last) = prev_orig_seq
            && event.seq <= last
        {
            return Err(StateError::NonMonotonicSeq {
                last_seq: last,
                incoming_seq: event.seq,
            });
        }
        prev_orig_seq = Some(event.seq);
    }

    let mut state = HiddenState::init(pack);
    let mut delivered_hints = Vec::new();
    let mut dropped_stale = 0usize;
    let mut internal_to_orig_seq: BTreeMap<u64, u64> = BTreeMap::new();

    for event in &tape.events {
        if matches!(event.kind, EventKind::HintFeedback { .. }) {
            continue;
        }
        let orig_seq = event.seq;
        let mut normalized = event.clone();
        if let Some(last) = state.last_seq
            && normalized.seq <= last
        {
            normalized.seq = last + 1;
        }
        let current_seq = normalized.seq;
        internal_to_orig_seq.insert(current_seq, orig_seq);
        let _ = state.step(pack, &normalized)?;

        let poll = state.poll_outbox(current_seq);
        for stale in poll.dropped_stale {
            dropped_stale += 1;
            let fb_seq = state
                .last_seq
                .map(|last| last + 1)
                .unwrap_or(current_seq + 1);
            let _ = state.step(
                pack,
                &Event {
                    seq: fb_seq,
                    ts_ms: normalized.ts_ms,
                    kind: EventKind::HintFeedback {
                        hint_id: stale.hint_id,
                        reflex_id: stale.reflex_id,
                        status: HintFeedbackStatus::DroppedStale,
                    },
                },
            );
        }

        if let Some(mut hint) = poll.hint {
            let fb_seq = state
                .last_seq
                .map(|last| last + 1)
                .unwrap_or(current_seq + 1);
            let feedback = Event {
                seq: fb_seq,
                ts_ms: normalized.ts_ms,
                kind: EventKind::HintFeedback {
                    hint_id: hint.hint_id.clone(),
                    reflex_id: hint.reflex_id.clone(),
                    status: HintFeedbackStatus::Delivered,
                },
            };
            let _ = state.step(pack, &feedback);
            if let Some(&mapped_orig_seq) = internal_to_orig_seq.get(&hint.based_on_seq) {
                hint.based_on_seq = mapped_orig_seq;
            }
            delivered_hints.push(hint);
        }
    }

    let lead_steps = match (tape.label, delivered_hints.first()) {
        (TapeLabel::Pitfall, Some(first)) => match tape.correction_seq {
            Some(limit) => {
                if first.based_on_seq < limit {
                    Some(limit - first.based_on_seq)
                } else {
                    None
                }
            }
            None => {
                let target_seq = tape
                    .events
                    .last()
                    .map(|e| e.seq)
                    .unwrap_or(first.based_on_seq);
                if first.based_on_seq <= target_seq {
                    Some(target_seq - first.based_on_seq)
                } else {
                    None
                }
            }
        },
        _ => None,
    };

    Ok(TapeReplayOutcome {
        name: tape.name.clone(),
        label: tape.label,
        delivered_hints,
        dropped_stale,
        lead_steps,
    })
}

pub fn evaluate_corpus(
    pack: &CompiledPack,
    tapes: &[LabeledTape],
    gate: &ReplayGate,
) -> Result<ReplayReport, StateError> {
    let mut clean_tapes = 0usize;
    let mut clean_tapes_with_fp = 0usize;
    let mut total_clean_hints = 0usize;
    let mut pitfall_tapes = 0usize;
    let mut pitfall_hits = 0usize;
    let mut lead_sum = 0u64;
    let mut lead_count = 0usize;

    let mut rule_map: BTreeMap<String, RuleAttribution> = pack
        .rules
        .iter()
        .map(|r| {
            (
                r.id.clone(),
                RuleAttribution {
                    rule_id: r.id.clone(),
                    clean_fires: 0,
                    pitfall_fires: 0,
                },
            )
        })
        .collect();

    let mut outcomes = Vec::with_capacity(tapes.len());
    for tape in tapes {
        let outcome = replay_tape(pack, tape)?;
        match tape.label {
            TapeLabel::Clean => {
                clean_tapes += 1;
                if !outcome.delivered_hints.is_empty() {
                    clean_tapes_with_fp += 1;
                    total_clean_hints += outcome.delivered_hints.len();
                }
                for hint in &outcome.delivered_hints {
                    if let Some(attr) = rule_map.get_mut(&hint.reflex_id) {
                        attr.clean_fires += 1;
                    }
                }
            }
            TapeLabel::Pitfall => {
                pitfall_tapes += 1;
                let hit_on_time = match tape.correction_seq {
                    Some(limit) => outcome
                        .delivered_hints
                        .iter()
                        .any(|h| h.based_on_seq < limit),
                    None => !outcome.delivered_hints.is_empty(),
                };
                if hit_on_time {
                    pitfall_hits += 1;
                }
                if let Some(lead) = outcome.lead_steps {
                    lead_sum += lead;
                    lead_count += 1;
                }
                for hint in &outcome.delivered_hints {
                    if let Some(attr) = rule_map.get_mut(&hint.reflex_id) {
                        attr.pitfall_fires += 1;
                    }
                }
            }
        }
        outcomes.push(outcome);
    }

    let false_positive_rate = if clean_tapes == 0 {
        0.0
    } else {
        clean_tapes_with_fp as f64 / clean_tapes as f64
    };
    let hit_rate = if pitfall_tapes == 0 {
        0.0
    } else {
        pitfall_hits as f64 / pitfall_tapes as f64
    };
    let avg_lead_steps = if lead_count == 0 {
        None
    } else {
        Some(lead_sum as f64 / lead_count as f64)
    };
    let gate_passed = if pitfall_tapes == 0 && (clean_tapes == 0 || gate.min_hit_rate > 0.0) {
        false
    } else {
        false_positive_rate <= gate.max_fp_rate && hit_rate >= gate.min_hit_rate
    };

    Ok(ReplayReport {
        pack_id: pack.pack_id.clone(),
        pack_hash: pack.pack_hash.clone(),
        clean_tapes,
        clean_tapes_with_fp,
        total_clean_hints,
        false_positive_rate,
        pitfall_tapes,
        pitfall_hits,
        hit_rate,
        avg_lead_steps,
        gate_passed,
        rules: rule_map.into_values().collect(),
        outcomes,
    })
}

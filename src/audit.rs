use crate::pack::{CompiledPack, CompiledRule};
use crate::protocol::{Event, EventKind, HintFeedbackStatus};
use crate::state::{HiddenState, StateError, eval_condition};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const DEFAULT_LOOKAHEAD_EVENTS: usize = 8;
pub const DEFAULT_MIN_SAMPLES: usize = 5;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct AuditConfig {
    pub lookahead_events: usize,
    pub min_samples: usize,
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self {
            lookahead_events: DEFAULT_LOOKAHEAD_EVENTS,
            min_samples: DEFAULT_MIN_SAMPLES,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReceiptCounts {
    pub break_out: usize,
    pub ignored: usize,
    pub backfire: usize,
    pub inconclusive: usize,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RuleVerdict {
    KeepProven,
    PruneNoLift,
    PruneHarmful,
    Collecting,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuleAudit {
    pub rule_id: String,
    pub delivered_n: usize,
    pub shadow_n: usize,
    pub dropped_stale_n: usize,
    pub treatment_repeat_rate: Option<f64>,
    pub shadow_repeat_rate: Option<f64>,
    pub causal_lift: Option<f64>,
    pub z_score: Option<f64>,
    pub estimated_prevented_repeats: f64,
    pub treatment_post_error_avg: Option<f64>,
    pub shadow_post_error_avg: Option<f64>,
    pub treatment_human_interrupt_rate: Option<f64>,
    pub shadow_human_interrupt_rate: Option<f64>,
    pub receipts: ReceiptCounts,
    pub verdict: RuleVerdict,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditReport {
    pub pack_id: String,
    pub pack_hash: String,
    pub tapes_analyzed: usize,
    pub total_delivered: usize,
    pub total_shadow_withheld: usize,
    pub total_dropped_stale: usize,
    pub treatment_repeat_rate: Option<f64>,
    pub shadow_repeat_rate: Option<f64>,
    pub repeat_rate_reduction: Option<f64>,
    pub estimated_prevented_repeats: f64,
    pub treatment_post_error_avg: Option<f64>,
    pub shadow_post_error_avg: Option<f64>,
    pub treatment_human_interrupt_rate: Option<f64>,
    pub shadow_human_interrupt_rate: Option<f64>,
    pub receipts: ReceiptCounts,
    pub rules: Vec<RuleAudit>,
}

#[derive(Debug, Clone)]
struct OpenExposure {
    rule_id: String,
    status: HintFeedbackStatus,
    triggered_on_error: bool,
    remaining_lookahead: usize,
    repeated_in_window: bool,
    repeated_in_session: bool,
    post_errors: usize,
    post_successes: usize,
    human_intervened: bool,
}

#[derive(Debug, Default)]
struct GroupAccumulator {
    n: usize,
    repeats: usize,
    post_errors: usize,
    human_interrupts: usize,
}

#[derive(Debug, Default)]
struct RuleAccumulator {
    treatment: GroupAccumulator,
    shadow: GroupAccumulator,
    dropped_stale: usize,
    receipts: ReceiptCounts,
}

pub fn audit_tapes(
    pack: &CompiledPack,
    tapes: &[Vec<Event>],
    config: &AuditConfig,
) -> Result<AuditReport, StateError> {
    let rule_index: BTreeMap<&str, &CompiledRule> = pack
        .rules
        .iter()
        .map(|rule| (rule.id.as_str(), rule))
        .collect();
    let mut by_rule: BTreeMap<String, RuleAccumulator> = pack
        .rules
        .iter()
        .map(|rule| (rule.id.clone(), RuleAccumulator::default()))
        .collect();

    for tape in tapes {
        audit_single_tape(
            pack,
            &rule_index,
            tape,
            config.lookahead_events,
            &mut by_rule,
        )?;
    }

    let mut global_treatment = GroupAccumulator::default();
    let mut global_shadow = GroupAccumulator::default();
    let mut total_dropped_stale = 0usize;
    let mut global_receipts = ReceiptCounts::default();
    let mut rules = Vec::with_capacity(by_rule.len());

    for (rule_id, acc) in by_rule {
        global_treatment.n += acc.treatment.n;
        global_treatment.repeats += acc.treatment.repeats;
        global_treatment.post_errors += acc.treatment.post_errors;
        global_treatment.human_interrupts += acc.treatment.human_interrupts;

        global_shadow.n += acc.shadow.n;
        global_shadow.repeats += acc.shadow.repeats;
        global_shadow.post_errors += acc.shadow.post_errors;
        global_shadow.human_interrupts += acc.shadow.human_interrupts;

        total_dropped_stale += acc.dropped_stale;
        global_receipts.break_out += acc.receipts.break_out;
        global_receipts.ignored += acc.receipts.ignored;
        global_receipts.backfire += acc.receipts.backfire;
        global_receipts.inconclusive += acc.receipts.inconclusive;

        rules.push(finalize_rule_audit(rule_id, &acc, config.min_samples));
    }

    let treatment_repeat_rate = ratio(global_treatment.repeats, global_treatment.n);
    let shadow_repeat_rate = ratio(global_shadow.repeats, global_shadow.n);
    let repeat_rate_reduction = match (shadow_repeat_rate, treatment_repeat_rate) {
        (Some(s), Some(t)) => Some(s - t),
        _ => None,
    };
    let estimated_prevented_repeats = repeat_rate_reduction
        .map(|delta| (delta.max(0.0)) * (global_treatment.n as f64))
        .unwrap_or(0.0);

    Ok(AuditReport {
        pack_id: pack.pack_id.clone(),
        pack_hash: pack.pack_hash.clone(),
        tapes_analyzed: tapes.len(),
        total_delivered: global_treatment.n,
        total_shadow_withheld: global_shadow.n,
        total_dropped_stale,
        treatment_repeat_rate,
        shadow_repeat_rate,
        repeat_rate_reduction,
        estimated_prevented_repeats,
        treatment_post_error_avg: ratio(global_treatment.post_errors, global_treatment.n),
        shadow_post_error_avg: ratio(global_shadow.post_errors, global_shadow.n),
        treatment_human_interrupt_rate: ratio(
            global_treatment.human_interrupts,
            global_treatment.n,
        ),
        shadow_human_interrupt_rate: ratio(global_shadow.human_interrupts, global_shadow.n),
        receipts: global_receipts,
        rules,
    })
}

fn audit_single_tape(
    pack: &CompiledPack,
    rule_index: &BTreeMap<&str, &CompiledRule>,
    tape: &[Event],
    lookahead_events: usize,
    by_rule: &mut BTreeMap<String, RuleAccumulator>,
) -> Result<(), StateError> {
    let mut state = HiddenState::init(pack);
    let mut open_exposures: Vec<OpenExposure> = Vec::new();
    let mut last_event_was_error = false;

    for raw_event in tape {
        let mut event = raw_event.clone();
        if let Some(last) = state.last_seq
            && event.seq <= last
        {
            event.seq = last + 1;
        }
        let _ = state.step(pack, &event)?;

        if let EventKind::HintFeedback {
            reflex_id, status, ..
        } = &event.kind
        {
            let acc = by_rule.entry(reflex_id.clone()).or_default();
            match status {
                HintFeedbackStatus::DroppedStale => {
                    acc.dropped_stale += 1;
                }
                HintFeedbackStatus::Delivered | HintFeedbackStatus::ShadowWithheld => {
                    open_exposures.push(OpenExposure {
                        rule_id: reflex_id.clone(),
                        status: *status,
                        triggered_on_error: last_event_was_error,
                        remaining_lookahead: lookahead_events,
                        repeated_in_window: false,
                        repeated_in_session: false,
                        post_errors: 0,
                        post_successes: 0,
                        human_intervened: false,
                    });
                }
            }
            continue;
        }

        let is_error_event = matches!(
            &event.kind,
            EventKind::ToolResult { exit_code, .. } if *exit_code != 0
        );
        let is_success_event = matches!(
            &event.kind,
            EventKind::ToolResult { exit_code, .. } if *exit_code == 0
        );
        let is_user_event = matches!(&event.kind, EventKind::UserMessage { .. });
        last_event_was_error = is_error_event;

        for exp in &mut open_exposures {
            let re_matched = rule_index
                .get(exp.rule_id.as_str())
                .map(|rule| eval_condition(&rule.condition, &state, &event))
                .unwrap_or(false);
            if re_matched {
                exp.repeated_in_session = true;
            }
            if exp.remaining_lookahead > 0 {
                exp.remaining_lookahead -= 1;
                if re_matched {
                    exp.repeated_in_window = true;
                }
                if is_error_event {
                    exp.post_errors += 1;
                }
                if is_success_event {
                    exp.post_successes += 1;
                }
                if is_user_event {
                    exp.human_intervened = true;
                }
            }
        }
    }

    for exp in open_exposures {
        let acc = by_rule.entry(exp.rule_id.clone()).or_default();
        let group = match exp.status {
            HintFeedbackStatus::Delivered => &mut acc.treatment,
            HintFeedbackStatus::ShadowWithheld => &mut acc.shadow,
            HintFeedbackStatus::DroppedStale => continue,
        };
        group.n += 1;
        if exp.repeated_in_session {
            group.repeats += 1;
        }
        group.post_errors += exp.post_errors;
        if exp.human_intervened {
            group.human_interrupts += 1;
        }

        if exp.status == HintFeedbackStatus::Delivered {
            if exp.repeated_in_window {
                acc.receipts.ignored += 1;
            } else if exp.post_errors >= 2 || (!exp.triggered_on_error && exp.post_errors >= 1) {
                acc.receipts.backfire += 1;
            } else if !exp.repeated_in_session && exp.post_successes >= 1 {
                acc.receipts.break_out += 1;
            } else {
                acc.receipts.inconclusive += 1;
            }
        }
    }

    Ok(())
}

fn finalize_rule_audit(rule_id: String, acc: &RuleAccumulator, min_samples: usize) -> RuleAudit {
    let treatment_repeat_rate = ratio(acc.treatment.repeats, acc.treatment.n);
    let shadow_repeat_rate = ratio(acc.shadow.repeats, acc.shadow.n);
    let causal_lift = match (shadow_repeat_rate, treatment_repeat_rate) {
        (Some(s), Some(t)) => Some(s - t),
        _ => None,
    };
    let z_score = two_proportion_z(
        acc.shadow.repeats,
        acc.shadow.n,
        acc.treatment.repeats,
        acc.treatment.n,
    );
    let estimated_prevented_repeats = causal_lift
        .map(|lift| lift.max(0.0) * (acc.treatment.n as f64))
        .unwrap_or(0.0);

    let backfire_rate = ratio(acc.receipts.backfire, acc.treatment.n).unwrap_or(0.0);
    let enough_samples = acc.treatment.n >= min_samples && acc.shadow.n >= min_samples;
    let verdict = if (acc.treatment.n >= min_samples && backfire_rate > 0.15)
        || (enough_samples && causal_lift.unwrap_or(0.0) <= -0.05)
    {
        RuleVerdict::PruneHarmful
    } else if enough_samples && causal_lift.unwrap_or(0.0) > 0.0 && z_score.unwrap_or(0.0) >= 1.64 {
        RuleVerdict::KeepProven
    } else if enough_samples && causal_lift.unwrap_or(0.0) <= 0.02 {
        RuleVerdict::PruneNoLift
    } else {
        RuleVerdict::Collecting
    };

    RuleAudit {
        rule_id,
        delivered_n: acc.treatment.n,
        shadow_n: acc.shadow.n,
        dropped_stale_n: acc.dropped_stale,
        treatment_repeat_rate,
        shadow_repeat_rate,
        causal_lift,
        z_score,
        estimated_prevented_repeats,
        treatment_post_error_avg: ratio(acc.treatment.post_errors, acc.treatment.n),
        shadow_post_error_avg: ratio(acc.shadow.post_errors, acc.shadow.n),
        treatment_human_interrupt_rate: ratio(acc.treatment.human_interrupts, acc.treatment.n),
        shadow_human_interrupt_rate: ratio(acc.shadow.human_interrupts, acc.shadow.n),
        receipts: acc.receipts,
        verdict,
    }
}

fn ratio(num: usize, den: usize) -> Option<f64> {
    if den == 0 {
        None
    } else {
        Some(num as f64 / den as f64)
    }
}

fn two_proportion_z(x1: usize, n1: usize, x2: usize, n2: usize) -> Option<f64> {
    if n1 == 0 || n2 == 0 {
        return None;
    }
    let p1 = x1 as f64 / n1 as f64;
    let p2 = x2 as f64 / n2 as f64;
    let pooled = (x1 + x2) as f64 / (n1 + n2) as f64;
    let se = (pooled * (1.0 - pooled) * (1.0 / n1 as f64 + 1.0 / n2 as f64)).sqrt();
    if se <= 1e-12 {
        return None;
    }
    Some((p1 - p2) / se)
}

use crate::pack::{CompiledCondition, CompiledPack, CompiledRule, LexicalScope};
use crate::protocol::{Event, EventKind, HintFeedbackStatus};
use crate::state::{HiddenState, StateError, eval_condition};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};

pub const DEFAULT_LOOKAHEAD_EVENTS: usize = 8;
pub const DEFAULT_MIN_SAMPLES: usize = 30;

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
    #[serde(default)]
    pub delayed_relapse: usize,
    #[serde(default)]
    pub truncated: usize,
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
    #[serde(default)]
    pub valid_treatment_n: usize,
    #[serde(default)]
    pub valid_shadow_n: usize,
    #[serde(default)]
    pub truncated_n: usize,
    pub treatment_repeat_rate: Option<f64>,
    pub shadow_repeat_rate: Option<f64>,
    #[serde(default)]
    pub treatment_short_repeat_rate: Option<f64>,
    #[serde(default)]
    pub shadow_short_repeat_rate: Option<f64>,
    #[serde(default)]
    pub delayed_relapse_rate: Option<f64>,
    pub causal_lift: Option<f64>,
    pub z_score: Option<f64>,
    #[serde(default)]
    pub fisher_p_value: Option<f64>,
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
    #[serde(default)]
    pub duplicate_tapes_skipped: usize,
    #[serde(default)]
    pub mismatched_pack_tapes_skipped: usize,
    #[serde(default)]
    pub unknown_rule_feedback_skipped: usize,
    pub total_delivered: usize,
    pub total_shadow_withheld: usize,
    pub total_dropped_stale: usize,
    #[serde(default)]
    pub valid_treatment_n: usize,
    #[serde(default)]
    pub valid_shadow_n: usize,
    #[serde(default)]
    pub truncated_n: usize,
    pub treatment_repeat_rate: Option<f64>,
    pub shadow_repeat_rate: Option<f64>,
    #[serde(default)]
    pub treatment_short_repeat_rate: Option<f64>,
    #[serde(default)]
    pub shadow_short_repeat_rate: Option<f64>,
    #[serde(default)]
    pub delayed_relapse_rate: Option<f64>,
    pub repeat_rate_reduction: Option<f64>,
    #[serde(default)]
    pub stratified_repeat_reduction: Option<f64>,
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
    observed_post_events: usize,
    repeated_in_window: bool,
    repeated_in_session: bool,
    post_errors: usize,
    post_successes_before_human: usize,
    human_intervened: bool,
}

#[derive(Debug, Default)]
struct GroupAccumulator {
    total_n: usize,
    valid_n: usize,
    truncated_n: usize,
    repeats: usize,
    short_repeats: usize,
    delayed_relapses: usize,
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

    let mut seen_tape_keys: HashSet<String> = HashSet::with_capacity(tapes.len());
    let mut tapes_analyzed = 0usize;
    let mut duplicate_tapes_skipped = 0usize;
    let mut mismatched_pack_tapes_skipped = 0usize;
    let mut unknown_rule_feedback_skipped = 0usize;

    for tape in tapes {
        let key = tape_dedup_key(tape);
        if !seen_tape_keys.insert(key) {
            duplicate_tapes_skipped += 1;
            continue;
        }
        if let Some(tape_pack_hash) = tape_declared_pack_hash(tape)
            && tape_pack_hash != pack.pack_hash
        {
            mismatched_pack_tapes_skipped += 1;
            continue;
        }
        tapes_analyzed += 1;
        audit_single_tape(
            pack,
            &rule_index,
            tape,
            config.lookahead_events,
            &mut by_rule,
            &mut unknown_rule_feedback_skipped,
        )?;
    }

    let mut global_treatment = GroupAccumulator::default();
    let mut global_shadow = GroupAccumulator::default();
    let mut total_dropped_stale = 0usize;
    let mut global_receipts = ReceiptCounts::default();
    let mut rules = Vec::with_capacity(by_rule.len());

    for (rule_id, acc) in by_rule {
        global_treatment.total_n += acc.treatment.total_n;
        global_treatment.valid_n += acc.treatment.valid_n;
        global_treatment.truncated_n += acc.treatment.truncated_n;
        global_treatment.repeats += acc.treatment.repeats;
        global_treatment.short_repeats += acc.treatment.short_repeats;
        global_treatment.delayed_relapses += acc.treatment.delayed_relapses;
        global_treatment.post_errors += acc.treatment.post_errors;
        global_treatment.human_interrupts += acc.treatment.human_interrupts;

        global_shadow.total_n += acc.shadow.total_n;
        global_shadow.valid_n += acc.shadow.valid_n;
        global_shadow.truncated_n += acc.shadow.truncated_n;
        global_shadow.repeats += acc.shadow.repeats;
        global_shadow.short_repeats += acc.shadow.short_repeats;
        global_shadow.delayed_relapses += acc.shadow.delayed_relapses;
        global_shadow.post_errors += acc.shadow.post_errors;
        global_shadow.human_interrupts += acc.shadow.human_interrupts;

        total_dropped_stale += acc.dropped_stale;
        global_receipts.break_out += acc.receipts.break_out;
        global_receipts.ignored += acc.receipts.ignored;
        global_receipts.backfire += acc.receipts.backfire;
        global_receipts.inconclusive += acc.receipts.inconclusive;
        global_receipts.delayed_relapse += acc.receipts.delayed_relapse;
        global_receipts.truncated += acc.receipts.truncated;

        rules.push(finalize_rule_audit(rule_id, &acc, config.min_samples));
    }

    let treatment_repeat_rate = ratio(global_treatment.repeats, global_treatment.valid_n);
    let shadow_repeat_rate = ratio(global_shadow.repeats, global_shadow.valid_n);
    let treatment_short_repeat_rate =
        ratio(global_treatment.short_repeats, global_treatment.valid_n);
    let shadow_short_repeat_rate = ratio(global_shadow.short_repeats, global_shadow.valid_n);
    let delayed_relapse_rate = ratio(global_treatment.delayed_relapses, global_treatment.valid_n);
    let repeat_rate_reduction = match (shadow_repeat_rate, treatment_repeat_rate) {
        (Some(s), Some(t)) => Some(s - t),
        _ => None,
    };

    let mut stratified_sum = 0.0f64;
    let mut stratified_count = 0usize;
    let mut estimated_prevented_repeats = 0.0f64;
    for rule in &rules {
        estimated_prevented_repeats += rule.estimated_prevented_repeats;
        if rule.valid_treatment_n > 0
            && rule.valid_shadow_n > 0
            && let Some(lift) = rule.causal_lift
        {
            stratified_sum += lift;
            stratified_count += 1;
        }
    }
    let stratified_repeat_reduction = if stratified_count == 0 {
        None
    } else {
        Some(stratified_sum / stratified_count as f64)
    };

    Ok(AuditReport {
        pack_id: pack.pack_id.clone(),
        pack_hash: pack.pack_hash.clone(),
        tapes_analyzed,
        duplicate_tapes_skipped,
        mismatched_pack_tapes_skipped,
        unknown_rule_feedback_skipped,
        total_delivered: global_treatment.total_n,
        total_shadow_withheld: global_shadow.total_n,
        total_dropped_stale,
        valid_treatment_n: global_treatment.valid_n,
        valid_shadow_n: global_shadow.valid_n,
        truncated_n: global_treatment.truncated_n + global_shadow.truncated_n,
        treatment_repeat_rate,
        shadow_repeat_rate,
        treatment_short_repeat_rate,
        shadow_short_repeat_rate,
        delayed_relapse_rate,
        repeat_rate_reduction,
        stratified_repeat_reduction,
        estimated_prevented_repeats,
        treatment_post_error_avg: ratio(global_treatment.post_errors, global_treatment.valid_n),
        shadow_post_error_avg: ratio(global_shadow.post_errors, global_shadow.valid_n),
        treatment_human_interrupt_rate: ratio(
            global_treatment.human_interrupts,
            global_treatment.valid_n,
        ),
        shadow_human_interrupt_rate: ratio(global_shadow.human_interrupts, global_shadow.valid_n),
        receipts: global_receipts,
        rules,
    })
}

fn tape_dedup_key(tape: &[Event]) -> String {
    for event in tape {
        if let EventKind::SessionStart { meta, .. } = &event.kind
            && let Some(session_id) = meta.get("session_id")
            && !session_id.trim().is_empty()
        {
            return format!("sid:{}", session_id.trim());
        }
    }
    let mut hasher = Sha256::new();
    for event in tape {
        if let Ok(bytes) = serde_json::to_vec(event) {
            hasher.update(bytes);
        }
        hasher.update(b"\n");
    }
    format!("sha:{:x}", hasher.finalize())
}

fn tape_declared_pack_hash(tape: &[Event]) -> Option<&str> {
    for event in tape {
        if let EventKind::SessionStart { meta, .. } = &event.kind
            && let Some(hash) = meta.get("pack_hash")
            && !hash.trim().is_empty()
        {
            return Some(hash.trim());
        }
    }
    None
}

fn audit_single_tape(
    pack: &CompiledPack,
    rule_index: &BTreeMap<&str, &CompiledRule>,
    tape: &[Event],
    lookahead_events: usize,
    by_rule: &mut BTreeMap<String, RuleAccumulator>,
    unknown_rule_feedback_skipped: &mut usize,
) -> Result<(), StateError> {
    let mut state = HiddenState::init(pack);
    let mut open_exposures: Vec<OpenExposure> = Vec::new();
    let mut seen_exposure_hint_ids: HashSet<String> = HashSet::new();
    let mut last_non_feedback_was_error = false;

    for raw_event in tape {
        let mut event = raw_event.clone();
        if let Some(last) = state.last_seq
            && event.seq <= last
        {
            event.seq = last + 1;
        }
        let _ = state.step(pack, &event)?;

        if let EventKind::HintFeedback {
            hint_id,
            reflex_id,
            status,
        } = &event.kind
        {
            if !rule_index.contains_key(reflex_id.as_str()) {
                *unknown_rule_feedback_skipped += 1;
                continue;
            }
            let acc = by_rule.entry(reflex_id.clone()).or_default();
            match status {
                HintFeedbackStatus::DroppedStale => {
                    acc.dropped_stale += 1;
                }
                HintFeedbackStatus::Delivered | HintFeedbackStatus::ShadowWithheld => {
                    if !hint_id.is_empty() && !seen_exposure_hint_ids.insert(hint_id.clone()) {
                        continue;
                    }
                    open_exposures.push(OpenExposure {
                        rule_id: reflex_id.clone(),
                        status: *status,
                        triggered_on_error: last_non_feedback_was_error,
                        remaining_lookahead: lookahead_events,
                        observed_post_events: 0,
                        repeated_in_window: false,
                        repeated_in_session: false,
                        post_errors: 0,
                        post_successes_before_human: 0,
                        human_intervened: false,
                    });
                }
            }
            continue;
        }

        if matches!(&event.kind, EventKind::SessionStart { .. }) {
            last_non_feedback_was_error = false;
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
        last_non_feedback_was_error = is_error_event;

        for exp in &mut open_exposures {
            exp.observed_post_events += 1;
            let re_matched = rule_index
                .get(exp.rule_id.as_str())
                .map(|rule| is_fresh_re_match(&rule.condition, &state, &event))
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
                if is_user_event {
                    exp.human_intervened = true;
                }
                if is_success_event && !exp.human_intervened {
                    exp.post_successes_before_human += 1;
                }
            }
        }
    }

    for exp in open_exposures {
        let Some(acc) = by_rule.get_mut(&exp.rule_id) else {
            continue;
        };
        let group = match exp.status {
            HintFeedbackStatus::Delivered => &mut acc.treatment,
            HintFeedbackStatus::ShadowWithheld => &mut acc.shadow,
            HintFeedbackStatus::DroppedStale => continue,
        };
        group.total_n += 1;

        if exp.observed_post_events == 0 {
            group.truncated_n += 1;
            if exp.status == HintFeedbackStatus::Delivered {
                acc.receipts.truncated += 1;
            }
            continue;
        }

        group.valid_n += 1;
        if exp.repeated_in_session {
            group.repeats += 1;
        }
        if exp.repeated_in_window {
            group.short_repeats += 1;
        }
        if !exp.repeated_in_window && exp.repeated_in_session {
            group.delayed_relapses += 1;
        }
        group.post_errors += exp.post_errors;
        if exp.human_intervened {
            group.human_interrupts += 1;
        }

        if exp.status == HintFeedbackStatus::Delivered {
            if exp.repeated_in_window {
                acc.receipts.ignored += 1;
            } else if exp.repeated_in_session {
                acc.receipts.delayed_relapse += 1;
            } else if exp.post_errors >= 2 || (!exp.triggered_on_error && exp.post_errors >= 1) {
                acc.receipts.backfire += 1;
            } else if exp.post_successes_before_human >= 1 {
                acc.receipts.break_out += 1;
            } else {
                acc.receipts.inconclusive += 1;
            }
        }
    }

    Ok(())
}

fn is_fresh_re_match(cond: &CompiledCondition, state: &HiddenState, event: &Event) -> bool {
    if !eval_condition(cond, state, event) {
        return false;
    }
    condition_has_fresh_event_trigger(cond, state, event)
}

fn requires_failure_trigger(cond: &CompiledCondition) -> bool {
    matches!(
        cond,
        CompiledCondition::ConsecutiveFailures { .. }
            | CompiledCondition::RepeatedErrorSignature { .. }
    )
}

fn condition_has_fresh_event_trigger(
    cond: &CompiledCondition,
    state: &HiddenState,
    event: &Event,
) -> bool {
    match cond {
        CompiledCondition::EventKind(_)
        | CompiledCondition::ToolName(_)
        | CompiledCondition::ExitCode(_)
        | CompiledCondition::ExitNonZero
        | CompiledCondition::ArgsRegex(_)
        | CompiledCondition::StdoutRegex(_)
        | CompiledCondition::StderrRegex(_)
        | CompiledCondition::TextRegex(_) => true,
        CompiledCondition::CwdRegex(_)
        | CompiledCondition::GoalRegex(_)
        | CompiledCondition::MinSteps(_)
        | CompiledCondition::Not(_) => false,
        CompiledCondition::ConsecutiveFailures { tool, .. } => match &event.kind {
            EventKind::ToolResult {
                tool: ev_tool,
                exit_code,
                ..
            } => *exit_code != 0 && tool.as_deref().map(|t| t == ev_tool).unwrap_or(true),
            _ => false,
        },
        CompiledCondition::RepeatedErrorSignature { .. } => matches!(
            &event.kind,
            EventKind::ToolResult { exit_code, .. } if *exit_code != 0
        ),
        CompiledCondition::TargetChurn { .. } => matches!(
            &event.kind,
            EventKind::ToolCall {
                target: Some(_),
                ..
            } | EventKind::ToolResult {
                target: Some(_),
                ..
            }
        ),
        CompiledCondition::LexicalScore { terms, scope, .. } => match scope {
            LexicalScope::Event => !matches!(
                &event.kind,
                EventKind::SessionStart { .. } | EventKind::HintFeedback { .. }
            ),
            LexicalScope::Window => {
                let body = event.kind.text_body().to_lowercase();
                terms
                    .iter()
                    .any(|(term, _)| !term.is_empty() && body.contains(term.as_str()))
            }
            LexicalScope::Goal => false,
        },
        CompiledCondition::All(items) => {
            for item in items {
                if requires_failure_trigger(item)
                    && !condition_has_fresh_event_trigger(item, state, event)
                {
                    return false;
                }
            }
            items
                .iter()
                .any(|item| condition_has_fresh_event_trigger(item, state, event))
        }
        CompiledCondition::Any(items) => items.iter().any(|item| {
            eval_condition(item, state, event)
                && condition_has_fresh_event_trigger(item, state, event)
        }),
    }
}

fn finalize_rule_audit(rule_id: String, acc: &RuleAccumulator, min_samples: usize) -> RuleAudit {
    let treatment_valid_n = acc.treatment.valid_n;
    let shadow_valid_n = acc.shadow.valid_n;
    let treatment_repeat_rate = ratio(acc.treatment.repeats, treatment_valid_n);
    let shadow_repeat_rate = ratio(acc.shadow.repeats, shadow_valid_n);
    let treatment_short_repeat_rate = ratio(acc.treatment.short_repeats, treatment_valid_n);
    let shadow_short_repeat_rate = ratio(acc.shadow.short_repeats, shadow_valid_n);
    let delayed_relapse_rate = ratio(acc.treatment.delayed_relapses, treatment_valid_n);
    let causal_lift = match (shadow_repeat_rate, treatment_repeat_rate) {
        (Some(s), Some(t)) => Some(s - t),
        _ => None,
    };
    let z_score = two_proportion_z(
        acc.shadow.repeats,
        shadow_valid_n,
        acc.treatment.repeats,
        treatment_valid_n,
    );
    let fisher_p_value = fisher_exact_one_sided_less(
        acc.treatment.repeats,
        treatment_valid_n,
        acc.shadow.repeats,
        shadow_valid_n,
    );
    let harm_fisher_p = fisher_exact_one_sided_less(
        acc.shadow.repeats,
        shadow_valid_n,
        acc.treatment.repeats,
        treatment_valid_n,
    );
    let estimated_prevented_repeats = causal_lift
        .map(|lift| lift * (treatment_valid_n as f64))
        .unwrap_or(0.0);

    let treatment_post_error_avg = ratio(acc.treatment.post_errors, treatment_valid_n);
    let shadow_post_error_avg = ratio(acc.shadow.post_errors, shadow_valid_n);
    let backfire_rate = ratio(acc.receipts.backfire, treatment_valid_n).unwrap_or(0.0);
    let enough_samples = treatment_valid_n >= min_samples && shadow_valid_n >= min_samples;

    let is_harmful = enough_samples
        && ((causal_lift.unwrap_or(0.0) <= -0.05 && harm_fisher_p.unwrap_or(1.0) <= 0.10)
            || (backfire_rate > 0.15
                && treatment_post_error_avg.unwrap_or(0.0) > shadow_post_error_avg.unwrap_or(0.0)));

    let verdict = if is_harmful {
        RuleVerdict::PruneHarmful
    } else if enough_samples
        && causal_lift.unwrap_or(0.0) >= 0.05
        && fisher_p_value.unwrap_or(1.0) <= 0.05
    {
        RuleVerdict::KeepProven
    } else if enough_samples && causal_lift.unwrap_or(0.0) <= 0.02 {
        RuleVerdict::PruneNoLift
    } else {
        RuleVerdict::Collecting
    };

    RuleAudit {
        rule_id,
        delivered_n: acc.treatment.total_n,
        shadow_n: acc.shadow.total_n,
        dropped_stale_n: acc.dropped_stale,
        valid_treatment_n: treatment_valid_n,
        valid_shadow_n: shadow_valid_n,
        truncated_n: acc.treatment.truncated_n + acc.shadow.truncated_n,
        treatment_repeat_rate,
        shadow_repeat_rate,
        treatment_short_repeat_rate,
        shadow_short_repeat_rate,
        delayed_relapse_rate,
        causal_lift,
        z_score,
        fisher_p_value,
        estimated_prevented_repeats,
        treatment_post_error_avg,
        shadow_post_error_avg,
        treatment_human_interrupt_rate: ratio(acc.treatment.human_interrupts, treatment_valid_n),
        shadow_human_interrupt_rate: ratio(acc.shadow.human_interrupts, shadow_valid_n),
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

/// Exact one-sided Fisher test P(A <= a) for a 2x2 table with row totals `n_a`, `n_b`
/// and column total `k = a + b` out of `n_total = n_a + n_b`.
fn fisher_exact_one_sided_less(a: usize, n_a: usize, b: usize, n_b: usize) -> Option<f64> {
    if n_a == 0 || n_b == 0 || a > n_a || b > n_b {
        return None;
    }
    let k = a + b;
    let n_total = n_a + n_b;
    let min_x = k.saturating_sub(n_b);
    let max_x = a.min(k).min(n_a);

    let log_denom = ln_choose(n_total, k);
    let mut p_sum = 0.0f64;
    for x in min_x..=max_x {
        let log_num = ln_choose(n_a, x) + ln_choose(n_b, k - x);
        p_sum += (log_num - log_denom).exp();
    }
    Some(p_sum.clamp(0.0, 1.0))
}

fn ln_choose(n: usize, k: usize) -> f64 {
    if k == 0 || k == n {
        return 0.0;
    }
    ln_factorial(n) - ln_factorial(k) - ln_factorial(n - k)
}

fn ln_factorial(n: usize) -> f64 {
    if n <= 1 {
        return 0.0;
    }
    ln_gamma((n as f64) + 1.0)
}

/// Lanczos approximation for ln(Gamma(z)) accurate to ~15 decimal digits for z > 0.
fn ln_gamma(z: f64) -> f64 {
    const COEFFS: [f64; 9] = [
        0.999_999_999_999_809_9,
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    let z = z - 1.0;
    let mut x = COEFFS[0];
    for (idx, &coeff) in COEFFS.iter().enumerate().skip(1) {
        x += coeff / (z + idx as f64);
    }
    let t = z + 7.5;
    0.5 * (2.0 * std::f64::consts::PI).ln() + (z + 0.5) * t.ln() - t + x.ln()
}

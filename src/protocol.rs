use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const PROTOCOL_VERSION: &str = "reflex/v0";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Event {
    pub seq: u64,
    #[serde(default)]
    pub ts_ms: u64,
    #[serde(flatten)]
    pub kind: EventKind,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum EventKind {
    SessionStart {
        #[serde(default)]
        goal: String,
        #[serde(default)]
        cwd: String,
        #[serde(default)]
        meta: BTreeMap<String, String>,
    },
    UserMessage {
        text: String,
    },
    AssistantTurn {
        #[serde(default)]
        text_tail: String,
        #[serde(default)]
        tool_calls: Vec<String>,
    },
    ToolCall {
        #[serde(default)]
        call_id: String,
        tool: String,
        #[serde(default)]
        args: String,
        #[serde(default)]
        target: Option<String>,
    },
    ToolResult {
        #[serde(default)]
        call_id: String,
        tool: String,
        exit_code: i32,
        #[serde(default)]
        stdout_tail: String,
        #[serde(default)]
        stderr_tail: String,
        #[serde(default)]
        duration_ms: u64,
        #[serde(default)]
        target: Option<String>,
    },
    HintFeedback {
        hint_id: String,
        reflex_id: String,
        status: HintFeedbackStatus,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HintFeedbackStatus {
    Delivered,
    DroppedStale,
    ShadowWithheld,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Hint {
    pub hint_id: String,
    pub reflex_id: String,
    pub based_on_seq: u64,
    pub max_lag: u64,
    pub prompt: String,
}

impl Hint {
    pub fn is_fresh_at(&self, current_seq: u64) -> bool {
        current_seq.saturating_sub(self.based_on_seq) <= self.max_lag
    }
}

pub fn should_shadow_withhold(session_key: &str, reflex_id: &str, shadow_rate: f64) -> bool {
    if !shadow_rate.is_finite() || shadow_rate <= 0.0 {
        return false;
    }
    if shadow_rate >= 1.0 {
        return true;
    }
    let mut hasher = Sha256::new();
    hasher.update(session_key.as_bytes());
    hasher.update(b"::");
    hasher.update(reflex_id.as_bytes());
    let digest = hasher.finalize();
    let sample = u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ]);
    let unit = (sample as f64) / (u64::MAX as f64);
    unit < shadow_rate
}

pub fn should_shadow_withhold_session(root_session_key: &str, shadow_rate: f64) -> bool {
    if !shadow_rate.is_finite() || shadow_rate <= 0.0 {
        return false;
    }
    if shadow_rate >= 1.0 {
        return true;
    }
    let mut hasher = Sha256::new();
    hasher.update(b"session::");
    hasher.update(root_session_key.as_bytes());
    let digest = hasher.finalize();
    let sample = u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ]);
    let unit = (sample as f64) / (u64::MAX as f64);
    unit < shadow_rate
}

impl EventKind {
    pub fn kind_name(&self) -> &'static str {
        match self {
            EventKind::SessionStart { .. } => "session_start",
            EventKind::UserMessage { .. } => "user_message",
            EventKind::AssistantTurn { .. } => "assistant_turn",
            EventKind::ToolCall { .. } => "tool_call",
            EventKind::ToolResult { .. } => "tool_result",
            EventKind::HintFeedback { .. } => "hint_feedback",
        }
    }

    pub fn text_body(&self) -> String {
        match self {
            EventKind::SessionStart { goal, cwd, .. } => format!("{goal} {cwd}"),
            EventKind::UserMessage { text } => text.clone(),
            EventKind::AssistantTurn { text_tail, .. } => text_tail.clone(),
            EventKind::ToolCall { tool, args, .. } => format!("{tool} {args}"),
            EventKind::ToolResult {
                tool,
                stdout_tail,
                stderr_tail,
                ..
            } => format!("{tool} {stdout_tail} {stderr_tail}"),
            EventKind::HintFeedback { .. } => String::new(),
        }
    }
}

pub fn schema_json() -> Value {
    json!({
        "protocol_version": PROTOCOL_VERSION,
        "transition_abi": "step(hidden_state, event) -> (next_hidden_state, Option<Hint>)",
        "event_kinds": [
            "session_start",
            "user_message",
            "assistant_turn",
            "tool_call",
            "tool_result",
            "hint_feedback"
        ],
        "hint_feedback_statuses": [
            "delivered",
            "dropped_stale",
            "shadow_withheld"
        ],
        "watermark_rule": "deliver iff current_seq - hint.based_on_seq <= hint.max_lag; always emit hint_feedback(delivered|dropped_stale|shadow_withheld) back into the stream",
        "causal_audit": "harnesses may withhold a deterministic fraction of eligible fresh hints via shadow_withheld to measure Treatment vs Shadow causal lift via `reflex audit`",
        "single_action": "emit silence or one short prompt Hint; never mutate tool arguments or execute external LLM calls at runtime"
    })
}

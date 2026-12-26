use crate::protocol::{Event, EventKind};
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::BufRead;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceHarness {
    ClaudeCode,
    Cybion,
    Codex,
}

impl SourceHarness {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "claude-code" | "claude_code" | "claude" => Some(Self::ClaudeCode),
            "cybion" | "responses" => Some(Self::Cybion),
            "codex" => Some(Self::Codex),
            _ => None,
        }
    }
}

pub fn convert_reader<R: BufRead>(source: SourceHarness, reader: R) -> std::io::Result<Vec<Event>> {
    let mut seq = 0u64;
    let mut events = Vec::new();
    let mut call_tools: BTreeMap<String, (String, Option<String>)> = BTreeMap::new();

    for line in reader.lines() {
        let raw = line?;
        if raw.trim().is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let ts_ms = extract_ts_ms(&value);
        match source {
            SourceHarness::ClaudeCode => {
                convert_claude_record(&value, ts_ms, &mut seq, &mut call_tools, &mut events);
            }
            SourceHarness::Cybion => {
                convert_cybion_record(&value, ts_ms, &mut seq, &mut call_tools, &mut events);
            }
            SourceHarness::Codex => {
                convert_codex_record(&value, ts_ms, &mut seq, &mut call_tools, &mut events);
            }
        }
    }

    Ok(events)
}

fn push_event(events: &mut Vec<Event>, seq: &mut u64, ts_ms: u64, kind: EventKind) {
    *seq += 1;
    events.push(Event {
        seq: *seq,
        ts_ms,
        kind,
    });
}

fn extract_ts_ms(value: &Value) -> u64 {
    value
        .get("ts_ms")
        .or_else(|| value.get("timestamp_ms"))
        .or_else(|| value.get("created_at_ms"))
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

fn extract_target_from_args(args: &Value) -> Option<String> {
    for key in ["path", "file_path", "target", "filename"] {
        if let Some(found) = args.get(key).and_then(Value::as_str)
            && !found.trim().is_empty()
        {
            return Some(found.to_string());
        }
    }
    None
}

fn extract_target_from_raw(raw: &str) -> Option<String> {
    if let Ok(parsed) = serde_json::from_str::<Value>(raw)
        && let Some(target) = extract_target_from_args(&parsed)
    {
        return Some(target);
    }
    for prefix in ["*** Update File: ", "*** Add File: ", "*** Delete File: "] {
        if let Some(idx) = raw.find(prefix) {
            let rest = &raw[idx + prefix.len()..];
            let end = rest.find(['\n', '\r', '"', '\\']).unwrap_or(rest.len());
            let candidate = rest[..end].trim();
            if !candidate.is_empty() {
                return Some(candidate.to_string());
            }
        }
    }
    None
}

fn collect_output_parts(output: Option<&Value>) -> Vec<String> {
    match output {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|part| {
                part.get("text")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| part.as_str().map(str::to_string))
            })
            .collect(),
        Some(Value::Null) | None => Vec::new(),
        Some(other) => vec![other.to_string()],
    }
}

fn parse_exit_code_from_json(parsed: &Value) -> Option<i32> {
    parsed
        .get("exit_code")
        .and_then(Value::as_i64)
        .map(|n| n as i32)
        .or_else(|| {
            parsed
                .pointer("/metadata/exit_code")
                .and_then(Value::as_i64)
                .map(|n| n as i32)
        })
        .or_else(|| {
            parsed
                .get("is_error")
                .and_then(Value::as_bool)
                .map(|is_err| if is_err { 1 } else { 0 })
        })
}

fn parse_exit_code_from_text(text: &str) -> Option<i32> {
    for needle in [
        "Process exited with code ",
        "\"exit_code\":",
        "\"exit_code\": ",
    ] {
        let mut cursor = text;
        let mut saw_zero = false;
        while let Some(pos) = cursor.find(needle) {
            let after = &cursor[pos + needle.len()..];
            let token: String = after
                .chars()
                .skip_while(|c| c.is_ascii_whitespace())
                .take_while(|c| c.is_ascii_digit() || *c == '-')
                .collect();
            if let Ok(code) = token.parse::<i32>() {
                if code != 0 {
                    return Some(code);
                }
                saw_zero = true;
            }
            cursor = after;
        }
        if saw_zero {
            return Some(0);
        }
    }
    let head: String = text.chars().take(600).collect();
    if head.contains("Script failed")
        || head.contains("apply_patch verification failed")
        || head.contains("Failed to find expected lines")
        || head.contains("write_stdin failed")
        || (head.contains("exec cell ") && head.contains("not found"))
        || head.contains("ReferenceError:")
        || head.contains("SyntaxError:")
    {
        return Some(1);
    }
    None
}

fn extract_exit_and_streams_from_value(output: Option<&Value>) -> (i32, String, String) {
    let parts = collect_output_parts(output);
    let mut best_code = 0i32;
    let mut stdouts = Vec::new();
    let mut stderrs = Vec::new();

    for part in parts {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('{')
            && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
        {
            if let Some(code) = parse_exit_code_from_json(&parsed)
                && code != 0
                && best_code == 0
            {
                best_code = code;
            }
            let out_str = parsed
                .get("stdout")
                .or_else(|| parsed.get("output"))
                .or_else(|| parsed.get("content"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let err_str = parsed
                .get("stderr")
                .or_else(|| parsed.get("error"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if !out_str.is_empty() {
                if best_code != 0 && err_str.is_empty() {
                    stderrs.push(out_str.to_string());
                } else {
                    stdouts.push(out_str.to_string());
                }
            }
            if !err_str.is_empty() {
                stderrs.push(err_str.to_string());
            }
            continue;
        }

        let part_code = parse_exit_code_from_text(trimmed).unwrap_or(0);
        if part_code != 0 && best_code == 0 {
            best_code = part_code;
        }
        if part_code != 0 {
            stderrs.push(part);
        } else {
            stdouts.push(part);
        }
    }

    (best_code, stdouts.join("\n"), stderrs.join("\n"))
}

fn convert_claude_record(
    value: &Value,
    ts_ms: u64,
    seq: &mut u64,
    call_tools: &mut BTreeMap<String, (String, Option<String>)>,
    events: &mut Vec<Event>,
) {
    if let Some(cwd) = value.get("cwd").and_then(Value::as_str)
        && *seq == 0
    {
        let goal = value
            .pointer("/message/content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        push_event(
            events,
            seq,
            ts_ms,
            EventKind::SessionStart {
                goal,
                cwd: cwd.to_string(),
                meta: BTreeMap::from([("harness".to_string(), "claude-code".to_string())]),
            },
        );
    }

    let role = value
        .pointer("/message/role")
        .or_else(|| value.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let content = value
        .pointer("/message/content")
        .or_else(|| value.get("content"));

    match content {
        Some(Value::String(text)) if !text.trim().is_empty() => {
            if role == "user" {
                push_event(
                    events,
                    seq,
                    ts_ms,
                    EventKind::UserMessage { text: text.clone() },
                );
            } else if role == "assistant" {
                push_event(
                    events,
                    seq,
                    ts_ms,
                    EventKind::AssistantTurn {
                        text_tail: text.clone(),
                        tool_calls: Vec::new(),
                    },
                );
            }
        }
        Some(Value::Array(blocks)) => {
            for block in blocks {
                let btype = block.get("type").and_then(Value::as_str).unwrap_or("");
                match btype {
                    "text" => {
                        let text = block.get("text").and_then(Value::as_str).unwrap_or("");
                        if text.trim().is_empty() {
                            continue;
                        }
                        if role == "user" {
                            push_event(
                                events,
                                seq,
                                ts_ms,
                                EventKind::UserMessage {
                                    text: text.to_string(),
                                },
                            );
                        } else {
                            push_event(
                                events,
                                seq,
                                ts_ms,
                                EventKind::AssistantTurn {
                                    text_tail: text.to_string(),
                                    tool_calls: Vec::new(),
                                },
                            );
                        }
                    }
                    "tool_use" => {
                        let call_id = block
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let tool = block
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown")
                            .to_string();
                        let input = block.get("input").cloned().unwrap_or(Value::Null);
                        let target = extract_target_from_args(&input);
                        call_tools.insert(call_id.clone(), (tool.clone(), target.clone()));
                        push_event(
                            events,
                            seq,
                            ts_ms,
                            EventKind::ToolCall {
                                call_id,
                                tool,
                                args: input.to_string(),
                                target,
                            },
                        );
                    }
                    "tool_result" => {
                        let call_id = block
                            .get("tool_use_id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let (tool, target) = call_tools
                            .get(&call_id)
                            .cloned()
                            .unwrap_or_else(|| ("unknown".to_string(), None));
                        let is_error = block
                            .get("is_error")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        let (parsed_code, stdout_tail, stderr_tail) =
                            extract_exit_and_streams_from_value(block.get("content"));
                        let exit_code = if is_error && parsed_code == 0 {
                            1
                        } else {
                            parsed_code
                        };
                        push_event(
                            events,
                            seq,
                            ts_ms,
                            EventKind::ToolResult {
                                call_id,
                                tool,
                                exit_code,
                                stdout_tail,
                                stderr_tail,
                                duration_ms: 0,
                                target,
                            },
                        );
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

fn convert_cybion_record(
    value: &Value,
    ts_ms: u64,
    seq: &mut u64,
    call_tools: &mut BTreeMap<String, (String, Option<String>)>,
    events: &mut Vec<Event>,
) {
    let item = value.get("payload").unwrap_or(value);
    let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
    match item_type {
        "session_start" => {
            let goal = item
                .get("goal")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let cwd = item
                .get("cwd")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            push_event(
                events,
                seq,
                ts_ms,
                EventKind::SessionStart {
                    goal,
                    cwd,
                    meta: BTreeMap::from([("harness".to_string(), "cybion".to_string())]),
                },
            );
        }
        "message" => {
            let role = item.get("role").and_then(Value::as_str).unwrap_or("");
            let text = collect_message_text(item.get("content"));
            if text.trim().is_empty() {
                return;
            }
            if role == "user" {
                push_event(events, seq, ts_ms, EventKind::UserMessage { text });
            } else if role == "assistant" {
                push_event(
                    events,
                    seq,
                    ts_ms,
                    EventKind::AssistantTurn {
                        text_tail: text,
                        tool_calls: Vec::new(),
                    },
                );
            }
        }
        "function_call" | "custom_tool_call" => {
            let call_id = item
                .get("call_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let tool = item
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string();
            let args_raw = item
                .get("arguments")
                .or_else(|| item.get("input"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| {
                    item.get("arguments")
                        .or_else(|| item.get("input"))
                        .map(ToString::to_string)
                        .unwrap_or_default()
                });
            let target = extract_target_from_raw(&args_raw);
            call_tools.insert(call_id.clone(), (tool.clone(), target.clone()));
            push_event(
                events,
                seq,
                ts_ms,
                EventKind::ToolCall {
                    call_id,
                    tool,
                    args: args_raw,
                    target,
                },
            );
        }
        "function_call_output" | "custom_tool_call_output" => {
            let call_id = item
                .get("call_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let (tool, target) = call_tools
                .get(&call_id)
                .cloned()
                .unwrap_or_else(|| ("unknown".to_string(), None));
            let (exit_code, stdout_tail, stderr_tail) =
                extract_exit_and_streams_from_value(item.get("output"));
            push_event(
                events,
                seq,
                ts_ms,
                EventKind::ToolResult {
                    call_id,
                    tool,
                    exit_code,
                    stdout_tail,
                    stderr_tail,
                    duration_ms: 0,
                    target,
                },
            );
        }
        _ => {}
    }
}

fn convert_codex_record(
    value: &Value,
    ts_ms: u64,
    seq: &mut u64,
    call_tools: &mut BTreeMap<String, (String, Option<String>)>,
    events: &mut Vec<Event>,
) {
    let record_type = value.get("type").and_then(Value::as_str).unwrap_or("");
    if record_type == "session_meta" {
        let cwd = value
            .pointer("/payload/cwd")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        push_event(
            events,
            seq,
            ts_ms,
            EventKind::SessionStart {
                goal: String::new(),
                cwd,
                meta: BTreeMap::from([("harness".to_string(), "codex".to_string())]),
            },
        );
        return;
    }
    if record_type == "response_item" {
        convert_cybion_record(value, ts_ms, seq, call_tools, events);
    }
}

fn collect_message_text(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

//! Bounded capture and parsing for one native CLI execution snapshot.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fmt::Write as _;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::fd::OwnedFd;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use forge_domain::{AgentAssignmentId, DagNodeId, DagRevisionNumber, GoalId, WorkspaceId};
use heterarchy_orchestration_operations::{ExecutionAttemptKey, ProviderModelCapture};
use heterarchy_orchestration_sessions::CliEngine;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use super::invocation::is_allowed_snapshot_persistence_dir;

const MAX_RETAINED_SNAPSHOTS: usize = 64;
const DEFAULT_MAX_PERSISTED_SNAPSHOT_FILES: usize = 128;
const DEFAULT_MAX_PERSISTED_SNAPSHOT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_PERSISTED_SNAPSHOT_FILE_BYTES: u64 = 8 * 1024 * 1024;
const MAX_OUTPUT_BYTES: usize = 1_048_576;
const OUTPUT_TRUNCATION_MARKER: &str = "[OUTPUT TRUNCATED]\n";
const MAX_OUTPUT_PREFIX_BYTES: usize = MAX_OUTPUT_BYTES - OUTPUT_TRUNCATION_MARKER.len();
const MAX_DIAGNOSTIC_BYTES: usize = 64 * 1024;
const MAX_EVENT_LINE_BYTES: usize = 64 * 1024;
const MAX_OUTPUT_EVENTS: usize = 2_048;
const MAX_OUTPUT_CHUNK_BYTES: usize = 32 * 1024;
const MAX_DRAIN_BYTES_PER_STREAM: usize = 256 * 1024;
const MAX_TERMINAL_DRAIN_PASSES: usize = 8;
const READ_BUFFER_BYTES: usize = 8 * 1024;

/// Normalized event parsed from a native Codex JSONL or Agy stream-json line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CliJsonStreamEvent {
    /// Provider session initialization.
    SessionInit {
        engine: String,
        session_id: String,
        model: Option<String>,
    },
    /// Provider-emitted reasoning summary.
    Reasoning { engine: String, text: String },
    /// Provider-emitted plan update.
    Plan { engine: String, text: String },
    /// Provider-emitted user-facing response update.
    AgentResponse { engine: String, text: String },
    /// Provider-emitted completion event.
    Completed {
        engine: String,
        status: String,
        response: Option<String>,
        thinking_tokens: u64,
    },
    /// Subagent session initialization observed during a parent turn.
    SubagentInit {
        engine: String,
        subagent_id: String,
        role: String,
        subagent_type: Option<String>,
        model: Option<String>,
    },
    /// Subagent-emitted reasoning summary.
    SubagentReasoning {
        engine: String,
        subagent_id: String,
        text: String,
    },
    /// Subagent-emitted plan or tool activity update.
    SubagentPlan {
        engine: String,
        subagent_id: String,
        text: String,
    },
    /// Subagent-emitted response update.
    SubagentResponse {
        engine: String,
        subagent_id: String,
        text: String,
    },
    /// Subagent completion event.
    SubagentCompleted {
        engine: String,
        subagent_id: String,
        status: String,
        summary: Option<String>,
    },
}

impl CliJsonStreamEvent {
    /// Format the actual parsed event for the snapshot output text stream.
    #[must_use]
    pub fn format_stream_line(&self) -> String {
        match self {
            Self::SessionInit {
                engine,
                session_id,
                model,
            } => {
                let model_label = model.as_deref().unwrap_or("default");
                format!("[INIT:{engine}] session={session_id} model={model_label}")
            }
            Self::Reasoning { engine, text } => format!("[THINKING:{engine}] {text}"),
            Self::Plan { engine, text } => format!("[PLAN:{engine}] {text}"),
            Self::AgentResponse { engine, text } => format!("[RESPONSE:{engine}] {text}"),
            Self::Completed {
                engine,
                status,
                response,
                thinking_tokens,
            } => match response {
                Some(body) if !body.is_empty() => format!(
                    "[RESULT:{engine}] status={status} thinking_tokens={thinking_tokens} :: {body}"
                ),
                _ => format!("[RESULT:{engine}] status={status} thinking_tokens={thinking_tokens}"),
            },
            Self::SubagentInit {
                engine,
                subagent_id,
                role,
                subagent_type,
                model,
            } => {
                let id_label = normalize_bounded_single_line(subagent_id, MAX_SUBAGENT_LABEL_CHARS)
                    .replace(' ', "-");
                let type_label = subagent_type
                    .as_deref()
                    .map(|raw| {
                        normalize_bounded_single_line(raw, MAX_SUBAGENT_LABEL_CHARS)
                            .replace(' ', "-")
                    })
                    .filter(|value| !value.is_empty())
                    .unwrap_or_else(|| "custom".to_owned());
                let model_label = model
                    .as_deref()
                    .map(|raw| {
                        normalize_bounded_single_line(raw, MAX_SUBAGENT_LABEL_CHARS)
                            .replace(' ', "-")
                    })
                    .filter(|value| !value.is_empty())
                    .unwrap_or_else(|| "inherit".to_owned());
                let single_line_role = normalize_bounded_single_line(role, MAX_SUBAGENT_ROLE_CHARS);
                format!(
                    "[SUBAGENT_INIT:{engine}] id={id_label} type={type_label} model={model_label} :: {single_line_role}"
                )
            }
            Self::SubagentReasoning {
                engine,
                subagent_id,
                text,
            } => format!("[SUBAGENT_THINKING:{engine}:{subagent_id}] {text}"),
            Self::SubagentPlan {
                engine,
                subagent_id,
                text,
            } => {
                let single_line = normalize_bounded_single_line(text, MAX_TOOL_TARGET_CHARS);
                format!("[SUBAGENT_PLAN:{engine}:{subagent_id}] {single_line}")
            }
            Self::SubagentResponse {
                engine,
                subagent_id,
                text,
            } => format!("[SUBAGENT_RESPONSE:{engine}:{subagent_id}] {text}"),
            Self::SubagentCompleted {
                engine,
                subagent_id,
                status,
                summary,
            } => match summary
                .as_deref()
                .map(|raw| normalize_bounded_single_line(raw, MAX_SUBAGENT_SUMMARY_CHARS))
                .filter(|value| !value.is_empty())
            {
                Some(single_line_summary) => format!(
                    "[SUBAGENT_RESULT:{engine}:{subagent_id}] status={status} :: {single_line_summary}"
                ),
                None => format!("[SUBAGENT_RESULT:{engine}:{subagent_id}] status={status}"),
            },
        }
    }
}

/// Parse one line of `agy --output-format stream-json --print=<prompt>` NDJSON output.
///
/// # Errors
/// Returns a stable parse code for empty, malformed, incomplete, or unsupported events.
pub fn parse_agy_stream_json_line(line: &str) -> Result<CliJsonStreamEvent, &'static str> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Err("empty_cli_event");
    }
    let value: Value = serde_json::from_str(trimmed).map_err(|_| "malformed_cli_json")?;
    match value.get("event").and_then(Value::as_str) {
        Some("init") => {
            let session_id = value
                .get("conversation_id")
                .and_then(Value::as_str)
                .filter(|value| is_valid_session_id(value))
                .ok_or("missing_cli_session")?
                .to_owned();
            let init = value
                .get("init")
                .and_then(Value::as_object)
                .ok_or("missing_agy_init")?;
            let model = parse_optional_provider_model(init.get("model"))?;
            Ok(CliJsonStreamEvent::SessionInit {
                engine: "agy".to_owned(),
                session_id,
                model,
            })
        }
        Some("step_update") => {
            let step = value.get("step_update").ok_or("missing_step_update")?;
            parse_agy_step_update(step)
        }
        Some("result") => {
            let result = value.get("result").ok_or("missing_cli_result")?;
            let status = result
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("SUCCESS")
                .to_owned();
            let response = result
                .get("response")
                .or_else(|| result.get("error"))
                .or_else(|| result.get("message"))
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(str::to_owned);
            let thinking_tokens = result
                .pointer("/thinking_tokens")
                .or_else(|| result.pointer("/usage/thinking_tokens"))
                .and_then(Value::as_u64)
                .unwrap_or(0);
            Ok(CliJsonStreamEvent::Completed {
                engine: "agy".to_owned(),
                status,
                response,
                thinking_tokens,
            })
        }
        _ => Err("cli_event_type_unsupported"),
    }
}

fn parse_agy_step_update(step: &Value) -> Result<CliJsonStreamEvent, &'static str> {
    let step_type = step
        .get("step_type")
        .and_then(Value::as_str)
        .ok_or("missing_step_type")?;
    match step_type {
        "thinking" => step
            .get("summary")
            .and_then(Value::as_str)
            .map(|summary| CliJsonStreamEvent::Reasoning {
                engine: "agy".to_owned(),
                text: summary.to_owned(),
            })
            .ok_or("private_cli_reasoning_not_exposed"),
        "plan" | "checkpoint" => {
            let text = step
                .get("content")
                .or_else(|| step.get("text"))
                .or_else(|| step.get("summary"))
                .and_then(Value::as_str)
                .unwrap_or(step_type)
                .to_owned();
            Ok(CliJsonStreamEvent::Plan {
                engine: "agy".to_owned(),
                text,
            })
        }
        "agent_response" => {
            let text = step
                .get("text_delta")
                .or_else(|| step.get("content"))
                .or_else(|| step.get("text"))
                .or_else(|| step.get("summary"))
                .and_then(Value::as_str)
                .filter(|candidate| !candidate.is_empty())
                .ok_or("empty_agy_agent_response")?
                .to_owned();
            Ok(CliJsonStreamEvent::AgentResponse {
                engine: "agy".to_owned(),
                text,
            })
        }
        "tool" => {
            let state_upper = step
                .get("state")
                .or_else(|| step.get("status"))
                .and_then(Value::as_str)
                .unwrap_or("ACTIVE")
                .to_ascii_uppercase();
            if state_upper != "ACTIVE" {
                return Err("duplicate_agy_tool_completion");
            }
            let text = format_agy_tool_step(step).ok_or("empty_agy_tool_step")?;
            Ok(CliJsonStreamEvent::Plan {
                engine: "agy".to_owned(),
                text,
            })
        }
        "user_input" => Err("cli_user_input_not_exposed"),
        _ => Err("cli_step_type_unsupported"),
    }
}

/// Parse one line of `codex exec --json` JSONL output.
///
/// # Errors
/// Returns a stable parse code for empty, malformed, incomplete, or unsupported events.
pub fn parse_codex_jsonl_line(line: &str) -> Result<CliJsonStreamEvent, &'static str> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Err("empty_cli_event");
    }
    let value: Value = serde_json::from_str(trimmed).map_err(|_| "malformed_cli_json")?;
    let event_type = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or("missing_codex_event_type")?;
    match event_type {
        "thread.started" => {
            let session_id = value
                .get("thread_id")
                .and_then(Value::as_str)
                .filter(|value| is_valid_session_id(value))
                .ok_or("missing_codex_thread_id")?
                .to_owned();
            let model = parse_optional_provider_model(value.get("model"))?;
            Ok(CliJsonStreamEvent::SessionInit {
                engine: "codex".to_owned(),
                session_id,
                model,
            })
        }
        "turn.started" => Err("codex_turn_started_not_session_init"),
        "item.started" | "item.updated" | "item.completed" => {
            let item = value.get("item").ok_or("missing_codex_item")?;
            let item_type = item
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("reasoning");
            let text = item
                .get("text")
                .or_else(|| item.get("summary"))
                .or_else(|| item.get("command"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            match item_type {
                "reasoning" => Ok(CliJsonStreamEvent::Reasoning {
                    engine: "codex".to_owned(),
                    text,
                }),
                "plan" | "todo_list" => {
                    let plan_text = if text.trim().is_empty() {
                        extract_codex_todo_summary(item).unwrap_or(text)
                    } else {
                        text
                    };
                    Ok(CliJsonStreamEvent::Plan {
                        engine: "codex".to_owned(),
                        text: plan_text,
                    })
                }
                "command_execution" | "local_shell_call" | "file_change" | "web_search"
                | "web_search_call" | "mcp_tool_call" | "custom_tool_call" | "code_mode"
                | "js_repl" | "function_call" | "tool_call" => {
                    parse_codex_tool_item(event_type, item_type, item)
                }
                "agent_message" | "message" => Ok(CliJsonStreamEvent::AgentResponse {
                    engine: "codex".to_owned(),
                    text,
                }),
                "collab_tool_call" | "subagent" => {
                    parse_codex_subagent_item(event_type, item_type, item)
                }
                _ => Err("codex_item_type_unsupported"),
            }
        }
        "turn.completed" => {
            let thinking_tokens = value
                .pointer("/usage/reasoning_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let response = value
                .get("response")
                .and_then(Value::as_str)
                .map(str::to_owned);
            Ok(CliJsonStreamEvent::Completed {
                engine: "codex".to_owned(),
                status: "SUCCESS".to_owned(),
                response,
                thinking_tokens,
            })
        }
        _ => Err("codex_event_type_unsupported"),
    }
}

/// Parse one line of `claude -p --output-format stream-json --verbose` NDJSON output.
///
/// # Errors
/// Returns a stable parse code for empty, malformed, incomplete, or unsupported events.
pub fn parse_claude_stream_json_line(line: &str) -> Result<CliJsonStreamEvent, &'static str> {
    let mut events = parse_claude_stream_json_events(line)?;
    events
        .drain(..)
        .next()
        .ok_or("claude_event_type_unsupported")
}

fn parse_claude_stream_json_events(line: &str) -> Result<Vec<CliJsonStreamEvent>, &'static str> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Err("empty_cli_event");
    }
    let value: Value = serde_json::from_str(trimmed).map_err(|_| "malformed_cli_json")?;
    let event_type = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or("missing_claude_event_type")?;
    match event_type {
        "system" => {
            if value.get("subtype").and_then(Value::as_str) != Some("init") {
                return Err("claude_system_subtype_unsupported");
            }
            let session_id = value
                .get("session_id")
                .and_then(Value::as_str)
                .filter(|candidate| is_valid_session_id(candidate))
                .ok_or("missing_cli_session")?
                .to_owned();
            let model = parse_optional_provider_model(value.get("model"))?;
            Ok(vec![CliJsonStreamEvent::SessionInit {
                engine: "claude".to_owned(),
                session_id,
                model,
            }])
        }
        "assistant" => parse_claude_assistant_blocks(&value),
        "result" => Ok(vec![parse_claude_result_event(&value)]),
        _ => Err("claude_event_type_unsupported"),
    }
}

fn parse_claude_assistant_blocks(value: &Value) -> Result<Vec<CliJsonStreamEvent>, &'static str> {
    let content = value
        .pointer("/message/content")
        .and_then(Value::as_array)
        .ok_or("missing_claude_assistant_content")?;
    let mut events = Vec::new();
    for block in content {
        let Some(block_type) = block.get("type").and_then(Value::as_str) else {
            continue;
        };
        match block_type {
            "thinking" => {
                if let Some(thinking) = block
                    .get("thinking")
                    .or_else(|| block.get("text"))
                    .or_else(|| block.get("summary"))
                    .and_then(Value::as_str)
                    .filter(|candidate| !candidate.trim().is_empty())
                {
                    events.push(CliJsonStreamEvent::Reasoning {
                        engine: "claude".to_owned(),
                        text: thinking.to_owned(),
                    });
                }
            }
            "tool_use" => {
                if let Some(summary) = format_claude_tool_use(block) {
                    events.push(CliJsonStreamEvent::Plan {
                        engine: "claude".to_owned(),
                        text: summary,
                    });
                }
            }
            "text" => {
                if let Some(text) = block
                    .get("text")
                    .and_then(Value::as_str)
                    .filter(|candidate| !candidate.is_empty())
                {
                    events.push(CliJsonStreamEvent::AgentResponse {
                        engine: "claude".to_owned(),
                        text: text.to_owned(),
                    });
                }
            }
            _ => {}
        }
    }
    if events.is_empty() {
        return Err("empty_claude_assistant_message");
    }
    Ok(events)
}

fn parse_claude_result_event(value: &Value) -> CliJsonStreamEvent {
    let is_error = value
        .get("is_error")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let subtype = value.get("subtype").and_then(Value::as_str).unwrap_or("");
    let status = if is_error || (!subtype.is_empty() && !subtype.eq_ignore_ascii_case("success")) {
        "ERROR".to_owned()
    } else {
        "SUCCESS".to_owned()
    };
    let response = value
        .get("result")
        .or_else(|| value.get("error"))
        .and_then(Value::as_str)
        .filter(|candidate| !candidate.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            value
                .get("errors")
                .and_then(Value::as_array)
                .and_then(|errors| {
                    errors
                        .iter()
                        .filter_map(Value::as_str)
                        .find(|candidate| !candidate.trim().is_empty())
                })
                .map(str::to_owned)
        });
    let thinking_tokens = value
        .pointer("/usage/thinking_tokens")
        .or_else(|| value.pointer("/usage/reasoning_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    CliJsonStreamEvent::Completed {
        engine: "claude".to_owned(),
        status,
        response,
        thinking_tokens,
    }
}

fn format_claude_tool_use(block: &Value) -> Option<String> {
    let name = block
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|candidate| !candidate.is_empty())?;
    let detail = block.get("input").and_then(|input| {
        ["file_path", "path", "command", "pattern", "query", "url"]
            .into_iter()
            .find_map(|key| {
                input
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|candidate| !candidate.is_empty())
            })
    });
    let raw = match detail {
        Some(target) => format!("{name} {target}"),
        None => name.to_owned(),
    };
    Some(normalize_bounded_single_line(&raw, MAX_TOOL_TARGET_CHARS))
}

fn parse_optional_provider_model(value: Option<&Value>) -> Result<Option<String>, &'static str> {
    match value {
        None => Ok(None),
        Some(Value::String(model)) if ProviderModelCapture::is_valid_provider_model(model) => {
            Ok(Some(model.clone()))
        }
        Some(_) => Err("invalid_cli_model"),
    }
}

fn is_valid_session_id(session_id: &str) -> bool {
    !session_id.is_empty()
        && session_id.trim() == session_id
        && !session_id.chars().any(char::is_control)
}

const MAX_TOOL_TARGET_CHARS: usize = 8_192;
const MAX_CODEX_TOOL_SUMMARY_CHARS: usize = 512;
const MAX_CODEX_CODE_SNIPPET_CHARS: usize = 240;
const MAX_REASONING_TEXT_CHARS: usize = 32_768;
const MAX_TRACKED_SUBAGENTS: usize = 32;
const MAX_SUBAGENT_ROLE_CHARS: usize = 256;
const MAX_SUBAGENT_LABEL_CHARS: usize = 128;
const MAX_SUBAGENT_SUMMARY_CHARS: usize = 1_024;

fn parse_codex_tool_item(
    event_type: &str,
    item_type: &str,
    item: &Value,
) -> Result<CliJsonStreamEvent, &'static str> {
    if item_type == "file_change" {
        let text = format_codex_file_change(item);
        return Ok(CliJsonStreamEvent::Plan {
            engine: "codex".to_owned(),
            text,
        });
    }
    if matches!(item_type, "web_search" | "web_search_call") {
        let text = format_codex_web_search(item).ok_or("empty_codex_tool_item")?;
        return Ok(CliJsonStreamEvent::Plan {
            engine: "codex".to_owned(),
            text,
        });
    }
    if event_type == "item.updated" {
        return Err("duplicate_codex_tool_update");
    }
    let summary = format_codex_action_item(item_type, item);
    if event_type == "item.completed" {
        if let Some(failure_tag) = codex_tool_failure_tag(item) {
            return Ok(CliJsonStreamEvent::Plan {
                engine: "codex".to_owned(),
                text: format!("{summary} ({failure_tag})"),
            });
        }
        return Err("duplicate_codex_tool_completion");
    }
    Ok(CliJsonStreamEvent::Plan {
        engine: "codex".to_owned(),
        text: summary,
    })
}

fn codex_tool_failure_tag(item: &Value) -> Option<String> {
    if let Some(code) = item.get("exit_code").and_then(Value::as_i64)
        && code != 0
    {
        return Some(format!("exit {code}"));
    }
    if let Some(status) = item.get("status").and_then(Value::as_str)
        && (status.eq_ignore_ascii_case("failed")
            || status.eq_ignore_ascii_case("error")
            || status.eq_ignore_ascii_case("errored"))
    {
        return Some("failed".to_owned());
    }
    if let Some(error) = item.get("error")
        && !error.is_null()
    {
        return Some("failed".to_owned());
    }
    None
}

fn extract_codex_todo_summary(item: &Value) -> Option<String> {
    let items = item.get("items").and_then(Value::as_array)?;
    let mut labels = Vec::new();
    for entry in items.iter().take(4) {
        if let Some(text) = extract_first_non_empty_str(entry, &["text", "title", "summary"]) {
            let done = entry
                .get("completed")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let marker = if done { "[x]" } else { "[ ]" };
            labels.push(format!("{marker} {text}"));
        }
    }
    if labels.is_empty() {
        return None;
    }
    let mut joined = labels.join("; ");
    if items.len() > 4 {
        let remaining = items.len() - 4;
        let _ = write!(joined, " (+{remaining} more)");
    }
    Some(normalize_bounded_single_line(
        &joined,
        MAX_CODEX_TOOL_SUMMARY_CHARS,
    ))
}

fn format_codex_file_change(item: &Value) -> String {
    if let Some(changes) = item.get("changes").and_then(Value::as_array) {
        let mut entries = Vec::new();
        for change in changes.iter().take(4) {
            if let Some(path) = extract_first_non_empty_str(change, &["path", "file_path"]) {
                let kind = extract_first_non_empty_str(change, &["kind", "action", "change_type"]);
                let entry = match kind {
                    Some(k) => format!("{k} {path}"),
                    None => path,
                };
                entries.push(entry);
            }
        }
        if !entries.is_empty() {
            let mut summary = entries.join(", ");
            if changes.len() > 4 {
                let remaining = changes.len() - 4;
                let _ = write!(summary, " (+{remaining} more)");
            }
            return normalize_bounded_single_line(
                &format!("file_change: {summary}"),
                MAX_TOOL_TARGET_CHARS,
            );
        }
    }
    match extract_first_non_empty_str(item, &["path", "file_path", "text", "summary"]) {
        Some(detail) => {
            normalize_bounded_single_line(&format!("file_change: {detail}"), MAX_TOOL_TARGET_CHARS)
        }
        None => "file_change".to_owned(),
    }
}

fn format_codex_web_search(item: &Value) -> Option<String> {
    let query = extract_first_non_empty_str(item, &["query", "text", "summary"])
        .or_else(|| {
            item.get("action")
                .and_then(|action| extract_first_non_empty_str(action, &["query", "url", "text"]))
        })
        .or_else(|| {
            item.get("input")
                .and_then(|input| extract_first_non_empty_str(input, &["query", "text"]))
        })?;
    Some(normalize_bounded_single_line(
        &format!("web_search: {query}"),
        MAX_CODEX_TOOL_SUMMARY_CHARS,
    ))
}

fn extract_codex_command(item: &Value) -> Option<String> {
    let from_value = |val: &Value| -> Option<String> {
        if let Some(raw) = val.as_str() {
            let trimmed = raw.trim();
            return (!trimmed.is_empty()).then(|| trimmed.to_owned());
        }
        if let Some(arr) = val.as_array() {
            let parts: Vec<&str> = arr
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            if !parts.is_empty() {
                return Some(parts.join(" "));
            }
        }
        None
    };
    item.get("command")
        .and_then(from_value)
        .or_else(|| item.pointer("/action/command").and_then(from_value))
        .or_else(|| item.get("cmd").and_then(from_value))
        .or_else(|| extract_first_non_empty_str(item, &["text", "summary"]))
}

fn extract_codex_structured_detail(item: &Value, max_chars: usize) -> Option<String> {
    for key in ["arguments", "input", "params"] {
        let Some(field) = item.get(key) else {
            continue;
        };
        if let Some(target) = extract_tool_target(field) {
            return Some(normalize_bounded_single_line(&target, max_chars));
        }
        if let Some(raw) = field.as_str() {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
                && let Some(target) = extract_tool_target(&parsed)
            {
                return Some(normalize_bounded_single_line(&target, max_chars));
            }
            return Some(normalize_bounded_single_line(trimmed, max_chars));
        }
    }
    extract_first_non_empty_str(
        item,
        &[
            "command",
            "query",
            "path",
            "file_path",
            "code",
            "script",
            "text",
            "summary",
        ],
    )
    .map(|raw| normalize_bounded_single_line(&raw, max_chars))
}

fn format_codex_action_item(item_type: &str, item: &Value) -> String {
    match item_type {
        "command_execution" | "local_shell_call" => extract_codex_command(item).map_or_else(
            || item_type.to_owned(),
            |cmd| normalize_bounded_single_line(&cmd, MAX_TOOL_TARGET_CHARS),
        ),
        "mcp_tool_call" => {
            let server = extract_first_non_empty_str(item, &["server", "server_name"]);
            let tool = extract_first_non_empty_str(item, &["tool", "name", "tool_name"]);
            let label = match (server, tool) {
                (Some(srv), Some(name)) => format!("{srv}/{name}"),
                (None, Some(name)) => name,
                (Some(srv), None) => srv,
                (None, None) => "mcp_tool_call".to_owned(),
            };
            let detail = extract_codex_structured_detail(item, MAX_CODEX_TOOL_SUMMARY_CHARS);
            match detail {
                Some(target) => normalize_bounded_single_line(
                    &format!("mcp: {label}: {target}"),
                    MAX_CODEX_TOOL_SUMMARY_CHARS,
                ),
                None => normalize_bounded_single_line(
                    &format!("mcp: {label}"),
                    MAX_CODEX_TOOL_SUMMARY_CHARS,
                ),
            }
        }
        "code_mode" | "js_repl" => {
            let name = extract_first_non_empty_str(item, &["tool", "name"])
                .filter(|candidate| candidate != item_type);
            let snippet =
                extract_first_non_empty_str(item, &["code", "script", "input", "text", "summary"])
                    .or_else(|| extract_codex_structured_detail(item, MAX_CODEX_CODE_SNIPPET_CHARS))
                    .map(|raw| normalize_bounded_single_line(&raw, MAX_CODEX_CODE_SNIPPET_CHARS));
            let prefix = match name {
                Some(label) => format!("{item_type}({label})"),
                None => item_type.to_owned(),
            };
            match snippet {
                Some(body) => normalize_bounded_single_line(
                    &format!("{prefix}: {body}"),
                    MAX_CODEX_TOOL_SUMMARY_CHARS,
                ),
                None => prefix,
            }
        }
        _ => {
            let name = extract_first_non_empty_str(item, &["tool", "name", "tool_name"])
                .unwrap_or_else(|| item_type.to_owned());
            let detail = extract_codex_structured_detail(item, MAX_CODEX_TOOL_SUMMARY_CHARS);
            match detail {
                Some(target) => normalize_bounded_single_line(
                    &format!("{name}: {target}"),
                    MAX_CODEX_TOOL_SUMMARY_CHARS,
                ),
                None => normalize_bounded_single_line(&name, MAX_CODEX_TOOL_SUMMARY_CHARS),
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AgySubagentMeta {
    role: String,
    subagent_type: Option<String>,
    model: Option<String>,
}

#[derive(Debug, Default)]
struct AgySubagentTailState {
    offset: u64,
    init_emitted: bool,
    completed_emitted: bool,
    last_response: Option<String>,
}

fn parse_codex_subagent_item(
    event_type: &str,
    item_type: &str,
    item: &Value,
) -> Result<CliJsonStreamEvent, &'static str> {
    let subagent_id = extract_codex_subagent_id(item);
    let tool = item
        .get("tool")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let status = normalize_codex_subagent_status(item.get("status").and_then(Value::as_str));

    match event_type {
        "item.started" => {
            if item_type == "subagent" || matches!(tool, None | Some("spawn_agent")) {
                Ok(build_codex_subagent_init(subagent_id, item, tool))
            } else {
                let detail = extract_first_non_empty_str(item, &["prompt", "text", "summary"]);
                let plan_text = match (tool, detail) {
                    (Some(name), Some(body)) => format!("{name}: {body}"),
                    (Some(name), None) => name.to_owned(),
                    (None, Some(body)) => body,
                    (None, None) => "subagent".to_owned(),
                };
                Ok(CliJsonStreamEvent::SubagentPlan {
                    engine: "codex".to_owned(),
                    subagent_id,
                    text: normalize_bounded_single_line(&plan_text, MAX_TOOL_TARGET_CHARS),
                })
            }
        }
        "item.updated" => {
            if let Some(thinking) = extract_first_non_empty_str(item, &["thinking", "reasoning"]) {
                Ok(CliJsonStreamEvent::SubagentReasoning {
                    engine: "codex".to_owned(),
                    subagent_id,
                    text: normalize_bounded_multiline(&thinking, MAX_REASONING_TEXT_CHARS),
                })
            } else if let Some(response) =
                extract_first_non_empty_str(item, &["response", "output", "agent_message"])
            {
                Ok(CliJsonStreamEvent::SubagentResponse {
                    engine: "codex".to_owned(),
                    subagent_id,
                    text: normalize_bounded_multiline(&response, MAX_REASONING_TEXT_CHARS),
                })
            } else {
                let text = extract_first_non_empty_str(item, &["text", "summary", "prompt"])
                    .or_else(|| tool.map(str::to_owned))
                    .unwrap_or_else(|| "in_progress".to_owned());
                Ok(CliJsonStreamEvent::SubagentPlan {
                    engine: "codex".to_owned(),
                    subagent_id,
                    text: normalize_bounded_single_line(&text, MAX_TOOL_TARGET_CHARS),
                })
            }
        }
        "item.completed" => {
            if item_type == "collab_tool_call" && tool == Some("spawn_agent") && status != "ERROR" {
                Ok(build_codex_subagent_init(subagent_id, item, tool))
            } else if item_type == "collab_tool_call"
                && tool == Some("send_input")
                && status != "ERROR"
            {
                if let Some(response) =
                    extract_first_non_empty_str(item, &["response", "output", "agent_message"])
                {
                    Ok(CliJsonStreamEvent::SubagentResponse {
                        engine: "codex".to_owned(),
                        subagent_id,
                        text: normalize_bounded_multiline(&response, MAX_REASONING_TEXT_CHARS),
                    })
                } else {
                    let detail = extract_first_non_empty_str(item, &["prompt", "text", "summary"]);
                    let text = match detail {
                        Some(body) => format!("send_input: {body}"),
                        None => "send_input".to_owned(),
                    };
                    Ok(CliJsonStreamEvent::SubagentPlan {
                        engine: "codex".to_owned(),
                        subagent_id,
                        text: normalize_bounded_single_line(&text, MAX_TOOL_TARGET_CHARS),
                    })
                }
            } else {
                let summary = extract_codex_subagent_summary(item, &subagent_id);
                Ok(CliJsonStreamEvent::SubagentCompleted {
                    engine: "codex".to_owned(),
                    subagent_id,
                    status,
                    summary,
                })
            }
        }
        _ => Err("codex_event_type_unsupported"),
    }
}

fn build_codex_subagent_init(
    subagent_id: String,
    item: &Value,
    tool: Option<&str>,
) -> CliJsonStreamEvent {
    let role = extract_first_non_empty_str(
        item,
        &["role", "agent_role", "nickname", "name", "prompt", "text"],
    )
    .map_or_else(
        || "subagent".to_owned(),
        |raw| normalize_bounded_single_line(&raw, MAX_SUBAGENT_ROLE_CHARS),
    );
    let subagent_type =
        extract_first_non_empty_str(item, &["subagent_type", "agent_type", "type_name"])
            .or_else(|| tool.map(str::to_owned));
    let model = extract_first_non_empty_str(item, &["model"]);
    CliJsonStreamEvent::SubagentInit {
        engine: "codex".to_owned(),
        subagent_id,
        role,
        subagent_type,
        model,
    }
}

fn extract_codex_subagent_id(item: &Value) -> String {
    let direct = extract_first_non_empty_str(
        item,
        &["subagent_id", "agent_id", "receiver_thread_id", "thread_id"],
    )
    .or_else(|| {
        item.get("receiver_thread_ids")
            .and_then(Value::as_array)
            .and_then(|arr| arr.iter().find_map(Value::as_str))
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    })
    .or_else(|| extract_first_non_empty_str(item, &["id"]));
    match direct {
        Some(raw) => {
            let single = normalize_bounded_single_line(&raw, MAX_SUBAGENT_LABEL_CHARS);
            let sanitized = single.replace(' ', "-");
            if sanitized.is_empty() {
                "codex-subagent".to_owned()
            } else {
                sanitized
            }
        }
        None => "codex-subagent".to_owned(),
    }
}

fn normalize_codex_subagent_status(raw: Option<&str>) -> String {
    let Some(trimmed) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return "SUCCESS".to_owned();
    };
    if trimmed.eq_ignore_ascii_case("completed")
        || trimmed.eq_ignore_ascii_case("success")
        || trimmed.eq_ignore_ascii_case("succeeded")
        || trimmed.eq_ignore_ascii_case("ok")
        || trimmed.eq_ignore_ascii_case("done")
    {
        "SUCCESS".to_owned()
    } else if trimmed.eq_ignore_ascii_case("failed")
        || trimmed.eq_ignore_ascii_case("error")
        || trimmed.eq_ignore_ascii_case("errored")
        || trimmed.eq_ignore_ascii_case("cancelled")
        || trimmed.eq_ignore_ascii_case("canceled")
    {
        "ERROR".to_owned()
    } else {
        trimmed.to_ascii_uppercase()
    }
}

fn extract_codex_subagent_summary(item: &Value, subagent_id: &str) -> Option<String> {
    extract_first_non_empty_str(
        item,
        &["summary", "result", "output", "response", "text", "message"],
    )
    .or_else(|| {
        let states = item.get("agents_states").and_then(Value::as_object)?;
        let targeted = states
            .get(subagent_id)
            .and_then(|entry| extract_first_non_empty_str(entry, &["message", "summary", "text"]));
        targeted.or_else(|| {
            states.values().find_map(|entry| {
                extract_first_non_empty_str(entry, &["message", "summary", "text"])
            })
        })
    })
}

fn extract_first_non_empty_str(value: &Value, keys: &[&str]) -> Option<String> {
    let obj = value.as_object()?;
    for key in keys {
        if let Some(raw) = obj.get(*key).and_then(Value::as_str) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

fn unquote_possibly_json_string(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('"') && trimmed.ends_with('"') {
        if let Ok(unquoted) = serde_json::from_str::<String>(trimmed) {
            return unquoted.trim().to_owned();
        }
        return trimmed[1..trimmed.len() - 1].trim().to_owned();
    }
    trimmed.to_owned()
}

fn extract_unquoted_str_field(value: &Value, keys: &[&str]) -> Option<String> {
    let obj = value.as_object()?;
    for key in keys {
        if let Some(raw) = obj.get(*key).and_then(Value::as_str) {
            let cleaned = unquote_possibly_json_string(raw);
            if !cleaned.is_empty() {
                return Some(cleaned);
            }
        }
    }
    None
}

fn normalize_bounded_single_line(raw: &str, max_chars: usize) -> String {
    let collapsed: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= max_chars {
        collapsed
    } else {
        collapsed.chars().take(max_chars).collect()
    }
}

fn normalize_bounded_multiline(raw: &str, max_chars: usize) -> String {
    let normalized = raw.replace("\r\n", "\n");
    let trimmed = normalized.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_owned()
    } else {
        trimmed.chars().take(max_chars).collect()
    }
}

fn extract_tool_target(params: &Value) -> Option<String> {
    let obj = params.as_object()?;
    for key in [
        "Path",
        "path",
        "file_path",
        "AbsolutePath",
        "CommandLine",
        "command",
        "cmd",
        "Query",
        "query",
        "SearchPath",
        "DirectoryPath",
        "focus",
        "toolSummary",
    ] {
        if let Some(val) = obj.get(key).and_then(Value::as_str) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(normalize_bounded_single_line(
                    trimmed,
                    MAX_TOOL_TARGET_CHARS,
                ));
            }
        }
    }
    None
}

fn format_agy_tool_step(step: &Value) -> Option<String> {
    let tool_name = step
        .get("tool_name")
        .or_else(|| step.pointer("/tool_info/name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let detail = step
        .pointer("/tool_info/parameters")
        .and_then(extract_tool_target)
        .or_else(|| step.get("tool_info").and_then(extract_tool_target))
        .or_else(|| extract_tool_target(step));
    Some(match detail {
        Some(target) => format!("{tool_name}: {target}"),
        None => tool_name.to_owned(),
    })
}

fn agy_brain_transcript_path(runtime_dir: &Path, canonical_uuid: &str) -> PathBuf {
    runtime_dir
        .join("brain")
        .join(canonical_uuid)
        .join(".system_generated")
        .join("logs")
        .join("transcript.jsonl")
}

fn resolve_agy_transcript_file(
    session_id: &str,
    agy_runtime_dir: Option<&Path>,
) -> Option<PathBuf> {
    let parsed = Uuid::parse_str(session_id.trim()).ok()?;
    let canonical = parsed.hyphenated().to_string();
    if let Some(runtime_dir) = agy_runtime_dir {
        let candidate = agy_brain_transcript_path(runtime_dir, &canonical);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    let home = std::env::var_os("HOME").map(PathBuf::from)?;
    for root in [".gemini/antigravity-cli", ".gemini/antigravity"] {
        let candidate = agy_brain_transcript_path(&home.join(root), &canonical);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn format_agy_planner_tool_call(call: &Value) -> Option<String> {
    let name = call
        .get("name")
        .or_else(|| call.get("tool_name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())?;
    let args_val = call.get("args").or_else(|| call.get("arguments"));
    let parsed_json_args: Option<Value> = args_val
        .and_then(Value::as_str)
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let detail = parsed_json_args
        .as_ref()
        .and_then(extract_tool_target)
        .or_else(|| args_val.and_then(extract_tool_target));
    if name == "update_focus" {
        return detail;
    }
    Some(match detail {
        Some(target) => format!("{name}: {target}"),
        None => name.to_owned(),
    })
}

fn parse_agy_transcript_activity_events(raw_chunk: &[u8]) -> Vec<CliJsonStreamEvent> {
    let mut out = Vec::new();
    for raw_line in raw_chunk.split(|b| *b == b'\n') {
        let trimmed = raw_line.trim_ascii();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_slice::<Value>(trimmed) else {
            continue;
        };
        if value.get("type").and_then(Value::as_str) != Some("PLANNER_RESPONSE") {
            continue;
        }
        if let Some(thinking) = value.get("thinking").and_then(Value::as_str) {
            let full_reasoning = normalize_bounded_multiline(thinking, MAX_REASONING_TEXT_CHARS);
            if !full_reasoning.is_empty() {
                out.push(CliJsonStreamEvent::Reasoning {
                    engine: "agy".to_owned(),
                    text: full_reasoning,
                });
            }
        }
        if let Some(calls) = value.get("tool_calls").and_then(Value::as_array) {
            for call in calls {
                if let Some(label) = format_agy_planner_tool_call(call) {
                    out.push(CliJsonStreamEvent::Plan {
                        engine: "agy".to_owned(),
                        text: label,
                    });
                }
            }
        }
    }
    out
}

fn collect_agy_parent_subagent_metadata(
    raw_chunk: &[u8],
    pending: &mut VecDeque<AgySubagentMeta>,
    meta_by_id: &mut HashMap<String, AgySubagentMeta>,
) {
    for raw_line in raw_chunk.split(|b| *b == b'\n') {
        let trimmed = raw_line.trim_ascii();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_slice::<Value>(trimmed) else {
            continue;
        };
        if value.get("type").and_then(Value::as_str) == Some("PLANNER_RESPONSE") {
            collect_invoke_subagent_calls(&value, pending);
        } else {
            collect_created_subagent_results(&value, pending, meta_by_id);
        }
    }
}

fn collect_invoke_subagent_calls(value: &Value, pending: &mut VecDeque<AgySubagentMeta>) {
    let Some(calls) = value.get("tool_calls").and_then(Value::as_array) else {
        return;
    };
    for call in calls {
        let name = call
            .get("name")
            .or_else(|| call.get("tool_name"))
            .and_then(Value::as_str)
            .map(str::trim);
        if name != Some("invoke_subagent") {
            continue;
        }
        let args_val = call.get("args").or_else(|| call.get("arguments"));
        let parsed_args: Option<Value> = args_val
            .and_then(Value::as_str)
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let effective_args = parsed_args.as_ref().or(args_val);
        let subagent_type = effective_args.and_then(|args| {
            extract_unquoted_str_field(args, &["TypeName", "type_name", "typeName", "type"])
        });
        let model =
            effective_args.and_then(|args| extract_unquoted_str_field(args, &["Model", "model"]));
        let role = effective_args
            .and_then(|args| {
                extract_unquoted_str_field(
                    args,
                    &[
                        "Role",
                        "role",
                        "Name",
                        "name",
                        "Task",
                        "task",
                        "Description",
                        "description",
                    ],
                )
            })
            .or_else(|| subagent_type.clone())
            .unwrap_or_else(|| "subagent".to_owned());
        if pending.len() < MAX_TRACKED_SUBAGENTS * 2 {
            pending.push_back(AgySubagentMeta {
                role: normalize_bounded_single_line(&role, MAX_SUBAGENT_ROLE_CHARS),
                subagent_type,
                model,
            });
        }
    }
}

fn collect_created_subagent_results(
    value: &Value,
    pending: &mut VecDeque<AgySubagentMeta>,
    meta_by_id: &mut HashMap<String, AgySubagentMeta>,
) {
    let mut texts = Vec::new();
    for key in ["content", "output", "result", "text"] {
        match value.get(key) {
            Some(Value::String(raw)) if !raw.is_empty() => texts.push(raw.clone()),
            Some(other) if !other.is_null() => {
                if let Ok(serialized) = serde_json::to_string(other) {
                    texts.push(serialized);
                }
            }
            _ => {}
        }
    }
    for text in texts {
        if text.contains("Created the following subagent") {
            let uuids = extract_conversation_ids_from_text(&text);
            for subagent_uuid in uuids {
                if meta_by_id.len() >= MAX_TRACKED_SUBAGENTS * 2 {
                    break;
                }
                if let Some(meta) = pending.pop_front() {
                    meta_by_id.insert(subagent_uuid, meta);
                }
            }
        } else if !pending.is_empty()
            && (text.contains("Subagents are disabled for this node.")
                || text.contains("Coordinator/Verifier nodes may only invoke")
                || text.contains("Recursive self subagent chains are disabled"))
        {
            let _ = pending.pop_front();
        }
    }
}

fn extract_conversation_ids_from_text(text: &str) -> Vec<String> {
    const MARKERS: [&str; 2] = ["conversationId", "conversation_id"];
    let mut matches: Vec<(usize, String)> = Vec::new();
    for marker in MARKERS {
        let mut search_from = 0usize;
        while let Some(rel) = text[search_from..].find(marker) {
            let after_marker = search_from + rel + marker.len();
            let rest = &text[after_marker..];
            let trimmed = rest.trim_start_matches(|ch: char| {
                matches!(ch, '"' | '\'' | ':' | '=' | ' ' | '\t' | '\r' | '\n' | '\\')
            });
            let token: String = trimmed
                .chars()
                .take_while(|ch| ch.is_ascii_hexdigit() || *ch == '-')
                .take(36)
                .collect();
            if let Ok(parsed) = Uuid::parse_str(&token) {
                matches.push((search_from + rel, parsed.hyphenated().to_string()));
            }
            search_from = after_marker;
        }
    }
    matches.sort_by_key(|(pos, _)| *pos);
    let mut deduped = Vec::new();
    for (_, id) in matches {
        if !deduped.contains(&id) {
            deduped.push(id);
        }
    }
    deduped
}

fn parse_agy_subagent_transcript_events(
    subagent_id: &str,
    raw_chunk: &[u8],
    tail_state: &mut AgySubagentTailState,
) -> Vec<CliJsonStreamEvent> {
    let mut out = Vec::new();
    for raw_line in raw_chunk.split(|b| *b == b'\n') {
        let trimmed = raw_line.trim_ascii();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_slice::<Value>(trimmed) else {
            continue;
        };
        if value.get("type").and_then(Value::as_str) != Some("PLANNER_RESPONSE") {
            continue;
        }
        if let Some(thinking) = value.get("thinking").and_then(Value::as_str) {
            let full_reasoning = normalize_bounded_multiline(thinking, MAX_REASONING_TEXT_CHARS);
            if !full_reasoning.is_empty() {
                out.push(CliJsonStreamEvent::SubagentReasoning {
                    engine: "agy".to_owned(),
                    subagent_id: subagent_id.to_owned(),
                    text: full_reasoning,
                });
            }
        }
        let mut has_tool_calls = false;
        if let Some(calls) = value.get("tool_calls").and_then(Value::as_array) {
            for call in calls {
                if let Some(label) = format_agy_planner_tool_call(call) {
                    has_tool_calls = true;
                    out.push(CliJsonStreamEvent::SubagentPlan {
                        engine: "agy".to_owned(),
                        subagent_id: subagent_id.to_owned(),
                        text: label,
                    });
                }
            }
        }
        if has_tool_calls {
            tail_state.completed_emitted = false;
        }
        if let Some(raw_response) = value
            .get("response")
            .or_else(|| value.get("text"))
            .and_then(Value::as_str)
        {
            let response = normalize_bounded_multiline(raw_response, MAX_REASONING_TEXT_CHARS);
            if !response.is_empty() {
                out.push(CliJsonStreamEvent::SubagentResponse {
                    engine: "agy".to_owned(),
                    subagent_id: subagent_id.to_owned(),
                    text: response.clone(),
                });
                tail_state.last_response = Some(response.clone());
                if !has_tool_calls && !tail_state.completed_emitted {
                    out.push(CliJsonStreamEvent::SubagentCompleted {
                        engine: "agy".to_owned(),
                        subagent_id: subagent_id.to_owned(),
                        status: "SUCCESS".to_owned(),
                        summary: Some(response),
                    });
                    tail_state.completed_emitted = true;
                }
            }
        }
    }
    out
}

/// Error reading one bounded per-snapshot output buffer.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SnapshotOutputError {
    /// No retained output exists for the requested snapshot.
    #[error("snapshot output is unavailable")]
    NotFound,
    /// Snapshot ID was paired with a different execution attempt.
    #[error("snapshot output attempt fence does not match")]
    AttemptMismatch,
    /// Requested byte cursor is beyond the captured output.
    #[error("snapshot output cursor is ahead of captured output")]
    CursorAhead,
    /// Requested byte cursor splits a UTF-8 code point.
    #[error("snapshot output cursor is not a UTF-8 boundary")]
    InvalidUtf8Boundary,
    /// Bounded output retention has no closed entry available for eviction.
    #[error("snapshot output capacity is exhausted")]
    CapacityReached,
    /// Snapshot ID was already registered for output capture.
    #[error("snapshot output capture already exists")]
    DuplicateSnapshot,
    /// Output state lock was poisoned.
    #[error("snapshot output state lock is poisoned")]
    LockPoisoned,
    /// Creating a nonblocking output stream failed.
    #[error("create snapshot output stream: {0}")]
    Io(String),
}

/// One bounded UTF-8 range from a snapshot's formatted CLI output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotOutputChunk {
    snapshot_id: Uuid,
    start_offset: u64,
    offset: u64,
    text: String,
    closed: bool,
    truncated: bool,
    diagnostic_text: String,
    diagnostic_truncated: bool,
}

impl SnapshotOutputChunk {
    /// Snapshot whose output was read.
    #[must_use]
    pub const fn snapshot_id(&self) -> Uuid {
        self.snapshot_id
    }

    /// First byte carried in this response.
    #[must_use]
    pub const fn start_offset(&self) -> u64 {
        self.start_offset
    }

    /// Next byte cursor after this response's text.
    #[must_use]
    pub const fn offset(&self) -> u64 {
        self.offset
    }

    /// Provider-tagged event text for this byte range.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Whether capture ended and both streams were drained or deliberately capped.
    #[must_use]
    pub const fn closed(&self) -> bool {
        self.closed
    }

    /// Whether stdout event capture exceeded its fixed retention limit.
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }

    /// Bounded stderr prefix, present after capture closes.
    #[must_use]
    pub fn diagnostic_text(&self) -> &str {
        &self.diagnostic_text
    }

    /// Whether stderr exceeded its fixed diagnostic retention limit.
    #[must_use]
    pub const fn diagnostic_truncated(&self) -> bool {
        self.diagnostic_truncated
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn closed_for_test(
        snapshot_id: Uuid,
        text: String,
        diagnostic_text: String,
    ) -> Self {
        let offset = u64::try_from(text.len()).unwrap_or(u64::MAX);
        Self {
            snapshot_id,
            start_offset: 0,
            offset,
            text,
            closed: true,
            truncated: false,
            diagnostic_text,
            diagnostic_truncated: false,
        }
    }
}

/// Ordered parsed CLI events retained by one execution snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotCliEvents {
    snapshot_id: Uuid,
    attempt_key: ExecutionAttemptKey,
    events: Vec<CliJsonStreamEvent>,
    closed: bool,
    truncated: bool,
}

impl SnapshotCliEvents {
    /// Snapshot whose parsed events were read.
    #[must_use]
    pub const fn snapshot_id(&self) -> Uuid {
        self.snapshot_id
    }

    /// Exact attempt fence associated with the snapshot.
    #[must_use]
    pub const fn attempt_key(&self) -> ExecutionAttemptKey {
        self.attempt_key
    }

    /// Parsed events in provider emission order.
    #[must_use]
    pub fn events(&self) -> &[CliJsonStreamEvent] {
        &self.events
    }

    /// Consume this readback and move out its bounded parsed event records.
    #[must_use]
    pub fn into_events(self) -> Vec<CliJsonStreamEvent> {
        self.events
    }

    /// Render each parsed event using the provider-tagged output format.
    pub fn formatted_lines(&self) -> impl ExactSizeIterator<Item = String> + '_ {
        self.events
            .iter()
            .map(CliJsonStreamEvent::format_stream_line)
    }

    /// Whether process capture ended and both streams drained.
    #[must_use]
    pub const fn closed(&self) -> bool {
        self.closed
    }

    /// Whether bounded stdout event retention omitted output.
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedAttemptKey {
    workspace_id: Uuid,
    goal_id: Uuid,
    dag_revision: i64,
    node_id: Uuid,
    assignment_id: Uuid,
    attempt: u32,
}

impl From<ExecutionAttemptKey> for PersistedAttemptKey {
    fn from(value: ExecutionAttemptKey) -> Self {
        Self {
            workspace_id: value.workspace_id().into_uuid(),
            goal_id: value.goal_id().into_uuid(),
            dag_revision: value.dag_revision().get(),
            node_id: value.node_id().into_uuid(),
            assignment_id: value.assignment_id().into_uuid(),
            attempt: value.attempt(),
        }
    }
}

impl PersistedAttemptKey {
    fn to_domain(&self) -> Option<ExecutionAttemptKey> {
        let dag_revision = DagRevisionNumber::new(self.dag_revision).ok()?;
        ExecutionAttemptKey::new(
            WorkspaceId::from_uuid(self.workspace_id),
            GoalId::from_uuid(self.goal_id),
            dag_revision,
            DagNodeId::from_uuid(self.node_id),
            AgentAssignmentId::from_uuid(self.assignment_id),
            self.attempt,
        )
        .ok()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedSnapshotOutput {
    snapshot_id: Uuid,
    attempt_key: PersistedAttemptKey,
    output: String,
    diagnostics: String,
    diagnostic_truncated: bool,
    truncated: bool,
    closed: bool,
    events: Vec<CliJsonStreamEvent>,
}

#[derive(Debug, Clone)]
struct SnapshotPersistenceConfig {
    dir: PathBuf,
    max_files: usize,
    max_bytes: u64,
}

#[derive(Debug, Clone)]
pub(super) struct SnapshotOutputStore {
    inner: Arc<Mutex<OutputStoreState>>,
    persistence: Option<Arc<SnapshotPersistenceConfig>>,
}

impl Default for SnapshotOutputStore {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(OutputStoreState::default())),
            persistence: None,
        }
    }
}

#[derive(Debug, Default)]
struct OutputStoreState {
    entries: HashMap<Uuid, Arc<Mutex<SnapshotOutputState>>>,
    insertion_order: VecDeque<Uuid>,
}
#[derive(Debug, Default)]
struct OutputStreams {
    stdout: OutputStreamState,
    stderr: OutputStreamState,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum OutputStreamState {
    #[default]
    Open,
    Eof,
    Failed,
}
impl OutputStreamState {
    fn is_closed(self) -> bool {
        matches!(self, Self::Eof)
    }

    fn is_terminal(self) -> bool {
        !matches!(self, Self::Open)
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum ProcessCaptureState {
    #[default]
    Running,
    Completed,
    Abandoned,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum TruncationMarkerState {
    #[default]
    NotRequired,
    Pending,
    Appended,
}
#[derive(Debug)]
struct SnapshotOutputState {
    attempt_key: ExecutionAttemptKey,
    output: Vec<u8>,
    diagnostics: Vec<u8>,
    events: Vec<CliJsonStreamEvent>,
    streams: OutputStreams,
    process: ProcessCaptureState,
    diagnostic_truncated: bool,
    diagnostic_surfaced_in_output: bool,
    marker: TruncationMarkerState,
}
impl SnapshotOutputState {
    fn is_cleanly_closed(&self) -> bool {
        self.process == ProcessCaptureState::Completed
            && self.streams.stdout.is_closed()
            && self.streams.stderr.is_closed()
    }

    fn is_capture_ended(&self) -> bool {
        self.is_reclaimable()
    }

    fn is_reclaimable(&self) -> bool {
        self.process != ProcessCaptureState::Running
            && self.streams.stdout.is_terminal()
            && self.streams.stderr.is_terminal()
    }
    fn mark_stdout_truncated(&mut self) {
        self.marker = TruncationMarkerState::Pending;
    }
    fn mark_diagnostic_truncated(&mut self) {
        self.diagnostic_truncated = true;
    }
    fn ensure_trailing_newline(&mut self) {
        if !self.output.is_empty() && !self.output.ends_with(b"\n") {
            if self.output.len() < MAX_OUTPUT_PREFIX_BYTES {
                self.output.push(b'\n');
            } else {
                self.mark_stdout_truncated();
            }
        }
    }
    fn append_event(&mut self, event: CliJsonStreamEvent) {
        if self.marker != TruncationMarkerState::NotRequired {
            return;
        }
        if let CliJsonStreamEvent::AgentResponse {
            ref engine,
            ref text,
        } = event
        {
            if let Some(CliJsonStreamEvent::AgentResponse {
                engine: prev_engine,
                text: prev_text,
            }) = self.events.last_mut()
                && prev_engine == engine
                && !self.output.ends_with(b"\n")
            {
                if self.output.len().saturating_add(text.len()) > MAX_OUTPUT_PREFIX_BYTES {
                    self.ensure_trailing_newline();
                    self.mark_stdout_truncated();
                    return;
                }
                self.output.extend_from_slice(text.as_bytes());
                prev_text.push_str(text);
                return;
            }
            if self.events.len() >= MAX_OUTPUT_EVENTS {
                self.ensure_trailing_newline();
                self.mark_stdout_truncated();
                return;
            }
            self.ensure_trailing_newline();
            let line = event.format_stream_line();
            if self.output.len().saturating_add(line.len()) > MAX_OUTPUT_PREFIX_BYTES {
                self.mark_stdout_truncated();
                return;
            }
            self.output.extend_from_slice(line.as_bytes());
            self.events.push(event);
            return;
        }
        self.ensure_trailing_newline();
        if self.events.len() >= MAX_OUTPUT_EVENTS {
            self.mark_stdout_truncated();
            return;
        }
        let mut line = event.format_stream_line();
        line.push('\n');
        if self.output.len().saturating_add(line.len()) > MAX_OUTPUT_PREFIX_BYTES {
            self.mark_stdout_truncated();
            return;
        }
        self.output.extend_from_slice(line.as_bytes());
        self.events.push(event);
    }
    fn append_failure_diagnostics_if_closed(&mut self, engine: CliEngine) {
        if !self.is_capture_ended() {
            return;
        }
        self.ensure_trailing_newline();
        if self.diagnostic_surfaced_in_output || self.diagnostics.is_empty() {
            return;
        }
        let has_terminal_error = self.events.is_empty()
            || self.events.iter().any(|event| {
                matches!(
                    event,
                    CliJsonStreamEvent::Completed { status, .. } if status != "SUCCESS"
                )
            });
        if !has_terminal_error {
            return;
        }
        self.diagnostic_surfaced_in_output = true;
        let engine_label = engine.as_str();
        let diag_str = String::from_utf8_lossy(&self.diagnostics);
        for raw_line in diag_str.lines() {
            let trimmed = raw_line.trim();
            if trimmed.is_empty() || trimmed.starts_with("warning:") {
                continue;
            }
            let formatted = format!("[STDERR:{engine_label}] {trimmed}\n");
            if self.output.len().saturating_add(formatted.len()) > MAX_OUTPUT_PREFIX_BYTES {
                break;
            }
            self.output.extend_from_slice(formatted.as_bytes());
        }
    }
    fn append_truncation_marker_if_finished(&mut self) {
        if self.is_reclaimable() {
            if !self.output.is_empty()
                && !self.output.ends_with(b"\n")
                && self.output.len() < MAX_OUTPUT_PREFIX_BYTES
            {
                self.output.push(b'\n');
            }
            if self.marker == TruncationMarkerState::Pending {
                self.output
                    .extend_from_slice(OUTPUT_TRUNCATION_MARKER.as_bytes());
                self.marker = TruncationMarkerState::Appended;
            }
        }
    }
    fn append_diagnostic(&mut self, bytes: &[u8]) {
        let remaining = MAX_DIAGNOSTIC_BYTES.saturating_sub(self.diagnostics.len());
        let retained = remaining.min(bytes.len());
        self.diagnostics.extend_from_slice(&bytes[..retained]);
        if retained < bytes.len() {
            self.mark_diagnostic_truncated();
        }
    }

    fn to_persisted(&self, snapshot_id: Uuid) -> PersistedSnapshotOutput {
        PersistedSnapshotOutput {
            snapshot_id,
            attempt_key: PersistedAttemptKey::from(self.attempt_key),
            output: String::from_utf8_lossy(&self.output).into_owned(),
            diagnostics: String::from_utf8_lossy(&self.diagnostics).into_owned(),
            diagnostic_truncated: self.diagnostic_truncated,
            truncated: self.marker != TruncationMarkerState::NotRequired,
            closed: self.is_capture_ended(),
            events: self.events.clone(),
        }
    }
}

struct SnapshotChunkView<'a> {
    snapshot_id: Uuid,
    output: &'a str,
    diagnostics: &'a str,
    diagnostic_truncated: bool,
    truncated: bool,
    capture_ended: bool,
}

fn slice_snapshot_output_chunk(
    view: &SnapshotChunkView<'_>,
    from_offset: u64,
) -> Result<SnapshotOutputChunk, SnapshotOutputError> {
    let end = u64::try_from(view.output.len()).map_err(|_| SnapshotOutputError::CursorAhead)?;
    if from_offset > end {
        return Err(SnapshotOutputError::CursorAhead);
    }
    let start = usize::try_from(from_offset).map_err(|_| SnapshotOutputError::CursorAhead)?;
    if !view.output.is_char_boundary(start) {
        return Err(SnapshotOutputError::InvalidUtf8Boundary);
    }
    let requested_end = start
        .saturating_add(MAX_OUTPUT_CHUNK_BYTES)
        .min(view.output.len());
    let mut chunk_end = requested_end;
    while !view.output.is_char_boundary(chunk_end) {
        chunk_end -= 1;
    }
    let text = view.output[start..chunk_end].to_owned();
    let offset = from_offset
        .checked_add(u64::try_from(text.len()).map_err(|_| SnapshotOutputError::CursorAhead)?)
        .ok_or(SnapshotOutputError::CursorAhead)?;
    let closed = view.capture_ended && chunk_end == view.output.len();
    let diagnostic_text = if closed {
        view.diagnostics.to_owned()
    } else {
        String::new()
    };
    Ok(SnapshotOutputChunk {
        snapshot_id: view.snapshot_id,
        start_offset: from_offset,
        offset,
        text,
        closed,
        truncated: view.truncated,
        diagnostic_text,
        diagnostic_truncated: view.diagnostic_truncated,
    })
}

fn ensure_persistence_dir(dir: &Path) -> bool {
    if !is_allowed_snapshot_persistence_dir(dir) {
        return false;
    }
    if DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .is_err()
    {
        return false;
    }
    let Ok(metadata) = fs::symlink_metadata(dir) else {
        return false;
    };
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return false;
    }
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).is_ok()
}

fn persisted_snapshot_path(dir: &Path, snapshot_id: Uuid) -> PathBuf {
    dir.join(format!("{snapshot_id}.json"))
}

fn enforce_disk_lru_cap(
    dir: &Path,
    max_files: usize,
    max_bytes: u64,
    protected_path: Option<&Path>,
) {
    let Ok(read_dir) = fs::read_dir(dir) else {
        return;
    };
    let mut files: Vec<(SystemTime, String, PathBuf, u64)> = Vec::new();
    let mut total_bytes: u64 = 0;
    for entry in read_dir.flatten() {
        let Ok(file_name) = entry.file_name().into_string() else {
            continue;
        };
        if file_name.starts_with('.')
            || !Path::new(&file_name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
        {
            continue;
        }
        let path = entry.path();
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            continue;
        };
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            continue;
        }
        let modified = metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let len = metadata.len();
        total_bytes = total_bytes.saturating_add(len);
        files.push((modified, file_name, path, len));
    }
    let mut total_files = files.len();
    if total_files <= max_files && total_bytes <= max_bytes {
        return;
    }
    files.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
    for (_, _, path, len) in files {
        if total_files <= max_files && total_bytes <= max_bytes {
            break;
        }
        if protected_path.is_some_and(|protected| protected == path) {
            continue;
        }
        if fs::remove_file(&path).is_ok() {
            total_files = total_files.saturating_sub(1);
            total_bytes = total_bytes.saturating_sub(len);
        }
    }
}

impl SnapshotOutputStore {
    pub(super) fn with_persistence_dir(dir: Option<PathBuf>) -> Self {
        Self::with_persistence_limits(
            dir,
            DEFAULT_MAX_PERSISTED_SNAPSHOT_FILES,
            DEFAULT_MAX_PERSISTED_SNAPSHOT_BYTES,
        )
    }

    pub(super) fn with_persistence_limits(
        dir: Option<PathBuf>,
        max_files: usize,
        max_bytes: u64,
    ) -> Self {
        let persistence = dir.filter(|path| ensure_persistence_dir(path)).map(|path| {
            Arc::new(SnapshotPersistenceConfig {
                dir: path,
                max_files,
                max_bytes,
            })
        });
        Self {
            inner: Arc::new(Mutex::new(OutputStoreState::default())),
            persistence,
        }
    }

    fn has_persistence(&self) -> bool {
        self.persistence.is_some()
    }

    fn persist_snapshot(&self, record: &PersistedSnapshotOutput) {
        let Some(config) = &self.persistence else {
            return;
        };
        let Ok(payload) = serde_json::to_vec(record) else {
            return;
        };
        let final_path = persisted_snapshot_path(&config.dir, record.snapshot_id);
        let temp_path = config
            .dir
            .join(format!(".{}.{}.tmp", record.snapshot_id, Uuid::now_v7()));
        let write_result = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp_path)
            .and_then(|mut file| {
                file.write_all(&payload)?;
                file.flush()
            });
        if write_result.is_err() {
            let _ = fs::remove_file(&temp_path);
            return;
        }
        if fs::rename(&temp_path, &final_path).is_err() {
            let _ = fs::remove_file(&temp_path);
            return;
        }
        enforce_disk_lru_cap(
            &config.dir,
            config.max_files,
            config.max_bytes,
            Some(&final_path),
        );
    }

    fn load_persisted(&self, snapshot_id: Uuid) -> Option<PersistedSnapshotOutput> {
        let config = self.persistence.as_ref()?;
        let path = persisted_snapshot_path(&config.dir, snapshot_id);
        let metadata = fs::symlink_metadata(&path).ok()?;
        if metadata.file_type().is_symlink()
            || !metadata.is_file()
            || metadata.len() > MAX_PERSISTED_SNAPSHOT_FILE_BYTES
        {
            return None;
        }
        let file = File::open(&path).ok()?;
        let mut raw = Vec::new();
        let mut bounded = file.take(MAX_PERSISTED_SNAPSHOT_FILE_BYTES.saturating_add(1));
        if bounded.read_to_end(&mut raw).is_err()
            || u64::try_from(raw.len()).is_ok_and(|len| len > MAX_PERSISTED_SNAPSHOT_FILE_BYTES)
        {
            return None;
        }
        let parsed: PersistedSnapshotOutput = serde_json::from_slice(&raw).ok()?;
        if parsed.snapshot_id != snapshot_id {
            return None;
        }
        Some(parsed)
    }

    pub(super) fn purge_snapshots(
        &self,
        snapshot_ids: &[Uuid],
    ) -> Result<usize, SnapshotOutputError> {
        let unique: BTreeSet<Uuid> = snapshot_ids.iter().copied().collect();
        if unique.is_empty() {
            return Ok(0);
        }
        let removed_from_ram = {
            let mut store = self
                .inner
                .lock()
                .map_err(|_| SnapshotOutputError::LockPoisoned)?;
            let mut removed = BTreeSet::new();
            for &id in &unique {
                if store.entries.remove(&id).is_some() {
                    removed.insert(id);
                }
            }
            if !removed.is_empty() {
                store
                    .insertion_order
                    .retain(|candidate| !removed.contains(candidate));
            }
            removed
        };
        let mut purged_count: usize = 0;
        for id in unique {
            let mut purged = removed_from_ram.contains(&id);
            if let Some(config) = &self.persistence {
                let path = persisted_snapshot_path(&config.dir, id);
                match fs::remove_file(&path) {
                    Ok(()) => purged = true,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(SnapshotOutputError::Io(error.to_string())),
                }
            }
            if purged {
                purged_count = purged_count.saturating_add(1);
            }
        }
        Ok(purged_count)
    }

    pub(super) fn begin_capture(
        &self,
        snapshot_id: Uuid,
        attempt_key: ExecutionAttemptKey,
        engine: CliEngine,
    ) -> Result<SnapshotOutputCapture, SnapshotOutputError> {
        let (stdout_reader, stdout_child) =
            UnixStream::pair().map_err(|error| SnapshotOutputError::Io(error.to_string()))?;
        let (stderr_reader, stderr_child) =
            UnixStream::pair().map_err(|error| SnapshotOutputError::Io(error.to_string()))?;
        stdout_reader
            .set_nonblocking(true)
            .map_err(|error| SnapshotOutputError::Io(error.to_string()))?;
        stderr_reader
            .set_nonblocking(true)
            .map_err(|error| SnapshotOutputError::Io(error.to_string()))?;

        let state = Arc::new(Mutex::new(SnapshotOutputState {
            attempt_key,
            output: Vec::with_capacity(MAX_OUTPUT_BYTES.min(64 * 1024)),
            diagnostics: Vec::with_capacity(MAX_DIAGNOSTIC_BYTES),
            events: Vec::new(),
            streams: OutputStreams::default(),
            process: ProcessCaptureState::Running,
            diagnostic_truncated: false,
            diagnostic_surfaced_in_output: false,
            marker: TruncationMarkerState::NotRequired,
        }));
        self.insert(snapshot_id, Arc::clone(&state))?;

        Ok(SnapshotOutputCapture {
            snapshot_id,
            store: self.clone(),
            state,
            stdout_reader: Some(stdout_reader),
            stderr_reader: Some(stderr_reader),
            stdout_child: Some(stdout_child),
            stderr_child: Some(stderr_child),
            parser: JsonLineParser::default(),
            engine,
            agy_runtime_dir: None,
            agy_session_id: None,
            agy_transcript_offset: 0,
            agy_subagent_meta: HashMap::new(),
            agy_pending_invocations: VecDeque::new(),
            agy_subagents: HashMap::new(),
            last_transcript_poll: None,
            retained: false,
            persisted: false,
        })
    }

    pub(super) fn begin_remote_capture(
        &self,
        snapshot_id: Uuid,
        attempt_key: ExecutionAttemptKey,
        engine: CliEngine,
    ) -> Result<RemoteOutputSink, SnapshotOutputError> {
        let state = Arc::new(Mutex::new(SnapshotOutputState {
            attempt_key,
            output: Vec::with_capacity(MAX_OUTPUT_BYTES.min(64 * 1024)),
            diagnostics: Vec::with_capacity(MAX_DIAGNOSTIC_BYTES),
            events: Vec::new(),
            streams: OutputStreams::default(),
            process: ProcessCaptureState::Running,
            diagnostic_truncated: false,
            diagnostic_surfaced_in_output: false,
            marker: TruncationMarkerState::NotRequired,
        }));
        self.insert(snapshot_id, Arc::clone(&state))?;
        Ok(RemoteOutputSink {
            snapshot_id,
            store: self.clone(),
            state,
            engine,
            completed: false,
            persisted: false,
        })
    }

    fn insert(
        &self,
        snapshot_id: Uuid,
        state: Arc<Mutex<SnapshotOutputState>>,
    ) -> Result<(), SnapshotOutputError> {
        let mut store = self
            .inner
            .lock()
            .map_err(|_| SnapshotOutputError::LockPoisoned)?;
        if store.entries.contains_key(&snapshot_id) {
            return Err(SnapshotOutputError::DuplicateSnapshot);
        }
        while store.entries.len() >= MAX_RETAINED_SNAPSHOTS {
            let removable = store.insertion_order.iter().position(|candidate| {
                store
                    .entries
                    .get(candidate)
                    .and_then(|state| state.lock().ok())
                    .is_some_and(|state| state.is_reclaimable())
            });
            let Some(index) = removable else {
                return Err(SnapshotOutputError::CapacityReached);
            };
            if let Some(evicted) = store.insertion_order.remove(index) {
                store.entries.remove(&evicted);
            }
        }
        store.insertion_order.push_back(snapshot_id);
        store.entries.insert(snapshot_id, state);
        Ok(())
    }

    fn remove(&self, snapshot_id: Uuid) {
        if let Ok(mut store) = self.inner.lock() {
            store.entries.remove(&snapshot_id);
            store
                .insertion_order
                .retain(|candidate| *candidate != snapshot_id);
        }
    }

    pub(super) fn read(
        &self,
        snapshot_id: Uuid,
        attempt_key: ExecutionAttemptKey,
        from_offset: u64,
    ) -> Result<Option<SnapshotOutputChunk>, SnapshotOutputError> {
        let state = {
            let store = self
                .inner
                .lock()
                .map_err(|_| SnapshotOutputError::LockPoisoned)?;
            store.entries.get(&snapshot_id).cloned()
        };
        if let Some(state) = state {
            let state = state
                .lock()
                .map_err(|_| SnapshotOutputError::LockPoisoned)?;
            if state.attempt_key != attempt_key {
                return Err(SnapshotOutputError::AttemptMismatch);
            }
            let output = std::str::from_utf8(&state.output)
                .map_err(|_| SnapshotOutputError::InvalidUtf8Boundary)?;
            let diagnostics = String::from_utf8_lossy(&state.diagnostics);
            let view = SnapshotChunkView {
                snapshot_id,
                output,
                diagnostics: diagnostics.as_ref(),
                diagnostic_truncated: state.diagnostic_truncated,
                truncated: state.marker != TruncationMarkerState::NotRequired,
                capture_ended: state.is_capture_ended(),
            };
            return slice_snapshot_output_chunk(&view, from_offset).map(Some);
        }
        let Some(persisted) = self.load_persisted(snapshot_id) else {
            return Ok(None);
        };
        let Some(persisted_key) = persisted.attempt_key.to_domain() else {
            return Ok(None);
        };
        if persisted_key != attempt_key {
            return Err(SnapshotOutputError::AttemptMismatch);
        }
        let view = SnapshotChunkView {
            snapshot_id,
            output: &persisted.output,
            diagnostics: &persisted.diagnostics,
            diagnostic_truncated: persisted.diagnostic_truncated,
            truncated: persisted.truncated,
            capture_ended: persisted.closed,
        };
        slice_snapshot_output_chunk(&view, from_offset).map(Some)
    }

    pub(super) fn read_cli_events(
        &self,
        snapshot_id: Uuid,
    ) -> Result<Option<SnapshotCliEvents>, SnapshotOutputError> {
        let state = {
            let store = self
                .inner
                .lock()
                .map_err(|_| SnapshotOutputError::LockPoisoned)?;
            store.entries.get(&snapshot_id).cloned()
        };
        if let Some(state) = state {
            let state = state
                .lock()
                .map_err(|_| SnapshotOutputError::LockPoisoned)?;
            return Ok(Some(SnapshotCliEvents {
                snapshot_id,
                attempt_key: state.attempt_key,
                events: state.events.clone(),
                closed: state.is_capture_ended(),
                truncated: state.marker != TruncationMarkerState::NotRequired,
            }));
        }
        let Some(persisted) = self.load_persisted(snapshot_id) else {
            return Ok(None);
        };
        let Some(attempt_key) = persisted.attempt_key.to_domain() else {
            return Ok(None);
        };
        Ok(Some(SnapshotCliEvents {
            snapshot_id,
            attempt_key,
            events: persisted.events,
            closed: persisted.closed,
            truncated: persisted.truncated,
        }))
    }
}

/// Nonblocking, process-owned stdout/stderr readers attached to one snapshot.
#[derive(Debug)]
pub(super) struct SnapshotOutputCapture {
    snapshot_id: Uuid,
    store: SnapshotOutputStore,
    state: Arc<Mutex<SnapshotOutputState>>,
    stdout_reader: Option<UnixStream>,
    stderr_reader: Option<UnixStream>,
    stdout_child: Option<UnixStream>,
    stderr_child: Option<UnixStream>,
    parser: JsonLineParser,
    engine: CliEngine,
    agy_runtime_dir: Option<PathBuf>,
    agy_session_id: Option<String>,
    agy_transcript_offset: u64,
    agy_subagent_meta: HashMap<String, AgySubagentMeta>,
    agy_pending_invocations: VecDeque<AgySubagentMeta>,
    agy_subagents: HashMap<String, AgySubagentTailState>,
    last_transcript_poll: Option<Instant>,
    retained: bool,
    persisted: bool,
}

impl SnapshotOutputCapture {
    pub(super) fn set_agy_runtime_dir(&mut self, dir: PathBuf) {
        self.agy_runtime_dir = Some(dir);
    }
    pub(super) fn take_child_fds(&mut self) -> Result<(OwnedFd, OwnedFd), SnapshotOutputError> {
        let stdout = self.stdout_child.take().ok_or(SnapshotOutputError::Io(
            "stdout stream was already taken".to_owned(),
        ))?;
        let stderr = self.stderr_child.take().ok_or(SnapshotOutputError::Io(
            "stderr stream was already taken".to_owned(),
        ))?;
        Ok((OwnedFd::from(stdout), OwnedFd::from(stderr)))
    }

    pub(super) fn retain(&mut self) {
        self.retained = true;
    }

    pub(super) fn drain_available(&mut self) -> Result<(), SnapshotOutputError> {
        let _ = self.drain_stdout()?;
        self.drain_agy_transcript(false)?;
        let _ = self.drain_stderr()?;
        Ok(())
    }

    fn drain_available_terminal_bounded(&mut self) -> Result<(), SnapshotOutputError> {
        for _ in 0..MAX_TERMINAL_DRAIN_PASSES {
            let stdout_bytes = self.drain_stdout()?;
            let stderr_bytes = self.drain_stderr()?;
            if stdout_bytes == 0 && stderr_bytes == 0 {
                break;
            }
            if self.stdout_reader.is_none() && self.stderr_reader.is_none() {
                break;
            }
        }
        Ok(())
    }

    pub(super) fn mark_process_completed(&mut self) -> Result<(), SnapshotOutputError> {
        self.drain_available_terminal_bounded()?;
        self.drain_agy_transcript(true)?;
        // Immediately close any still-open capture sockets so a live child
        // blocked writing to stdout/stderr receives `EPIPE`/`SIGPIPE` and can
        // never deadlock with a subsequent `wait`/`try_wait`.
        let dropped_stdout = self.stdout_reader.take().is_some();
        let dropped_stderr = self.stderr_reader.take().is_some();
        let _ = self.stdout_child.take();
        let _ = self.stderr_child.take();
        if dropped_stdout && let Some(events) = self.parser.finish(self.engine) {
            self.append_events(events)?;
        }
        let persisted = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| SnapshotOutputError::LockPoisoned)?;
            if dropped_stdout {
                state.streams.stdout = OutputStreamState::Failed;
                state.mark_stdout_truncated();
            }
            if dropped_stderr {
                state.streams.stderr = OutputStreamState::Failed;
                state.mark_diagnostic_truncated();
            }
            state.process = ProcessCaptureState::Completed;
            state.append_failure_diagnostics_if_closed(self.engine);
            state.append_truncation_marker_if_finished();
            self.store
                .has_persistence()
                .then(|| state.to_persisted(self.snapshot_id))
        };
        if let Some(record) = persisted {
            self.store.persist_snapshot(&record);
            self.persisted = true;
        }
        Ok(())
    }

    pub(super) fn provider_model_capture(
        &self,
        snapshot_id: Uuid,
        attempt_key: ExecutionAttemptKey,
    ) -> ProviderModelCapture {
        if self.snapshot_id != snapshot_id {
            return ProviderModelCapture::new(snapshot_id, attempt_key, false, true, None);
        }
        let Ok(state) = self.state.lock() else {
            return ProviderModelCapture::new(snapshot_id, attempt_key, false, true, None);
        };
        if state.attempt_key != attempt_key {
            return ProviderModelCapture::new(snapshot_id, attempt_key, false, true, None);
        }
        let output_closed = state.is_cleanly_closed();
        let output_truncated =
            state.marker != TruncationMarkerState::NotRequired || state.diagnostic_truncated;
        let observed_model = if output_closed && !output_truncated {
            unambiguous_session_model(&state.events, self.engine)
        } else {
            None
        };
        ProviderModelCapture::new(
            snapshot_id,
            attempt_key,
            output_closed,
            output_truncated,
            observed_model,
        )
    }

    fn drain_stdout(&mut self) -> Result<usize, SnapshotOutputError> {
        let mut buffer = [0_u8; READ_BUFFER_BYTES];
        let mut remaining = MAX_DRAIN_BYTES_PER_STREAM;
        let mut total_read = 0_usize;
        while remaining > 0 {
            let read_result = match self.stdout_reader.as_mut() {
                Some(reader) => {
                    let count = remaining.min(buffer.len());
                    reader.read(&mut buffer[..count])
                }
                None => break,
            };
            match read_result {
                Ok(0) => {
                    if let Some(events) = self.parser.finish(self.engine) {
                        self.append_events(events)?;
                    }
                    self.stdout_reader = None;
                    let mut state = self
                        .state
                        .lock()
                        .map_err(|_| SnapshotOutputError::LockPoisoned)?;
                    state.streams.stdout = OutputStreamState::Eof;
                    state.append_failure_diagnostics_if_closed(self.engine);
                    state.append_truncation_marker_if_finished();
                    break;
                }
                Ok(read) => {
                    total_read = total_read.saturating_add(read);
                    remaining = remaining.saturating_sub(read);
                    let events = self.parser.push(&buffer[..read], self.engine);
                    self.append_events(events)?;
                    if self.parser.take_oversized_line() {
                        self.state
                            .lock()
                            .map_err(|_| SnapshotOutputError::LockPoisoned)?
                            .mark_stdout_truncated();
                    }
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) =>
                {
                    break;
                }
                Err(_) => {
                    self.stdout_reader = None;
                    let mut state = self
                        .state
                        .lock()
                        .map_err(|_| SnapshotOutputError::LockPoisoned)?;
                    state.streams.stdout = OutputStreamState::Failed;
                    state.mark_stdout_truncated();
                    break;
                }
            }
        }
        Ok(total_read)
    }

    fn drain_stderr(&mut self) -> Result<usize, SnapshotOutputError> {
        let mut buffer = [0_u8; READ_BUFFER_BYTES];
        let mut remaining = MAX_DRAIN_BYTES_PER_STREAM;
        let mut total_read = 0_usize;
        while remaining > 0 {
            let read_result = match self.stderr_reader.as_mut() {
                Some(reader) => {
                    let count = remaining.min(buffer.len());
                    reader.read(&mut buffer[..count])
                }
                None => break,
            };
            match read_result {
                Ok(0) => {
                    self.stderr_reader = None;
                    let mut state = self
                        .state
                        .lock()
                        .map_err(|_| SnapshotOutputError::LockPoisoned)?;
                    state.streams.stderr = OutputStreamState::Eof;
                    state.append_failure_diagnostics_if_closed(self.engine);
                    state.append_truncation_marker_if_finished();
                    break;
                }
                Ok(read) => {
                    total_read = total_read.saturating_add(read);
                    remaining = remaining.saturating_sub(read);
                    self.state
                        .lock()
                        .map_err(|_| SnapshotOutputError::LockPoisoned)?
                        .append_diagnostic(&buffer[..read]);
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) =>
                {
                    break;
                }
                Err(_) => {
                    self.stderr_reader = None;
                    let mut state = self
                        .state
                        .lock()
                        .map_err(|_| SnapshotOutputError::LockPoisoned)?;
                    state.streams.stderr = OutputStreamState::Failed;
                    state.mark_diagnostic_truncated();
                    break;
                }
            }
        }
        Ok(total_read)
    }

    fn append_events(
        &mut self,
        events: Vec<CliJsonStreamEvent>,
    ) -> Result<(), SnapshotOutputError> {
        if events.is_empty() {
            return Ok(());
        }
        for event in &events {
            if let CliJsonStreamEvent::SessionInit { session_id, .. } = event
                && self.engine == CliEngine::Agy
                && self.agy_session_id.is_none()
            {
                self.agy_session_id = Some(session_id.clone());
            }
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| SnapshotOutputError::LockPoisoned)?;
        for event in events {
            state.append_event(event);
        }
        Ok(())
    }

    fn drain_agy_transcript(&mut self, force: bool) -> Result<(), SnapshotOutputError> {
        if self.engine != CliEngine::Agy {
            return Ok(());
        }
        let Some(session_id) = self.agy_session_id.clone() else {
            return Ok(());
        };
        let now = Instant::now();
        if !force
            && self.last_transcript_poll.is_some_and(|prev| {
                now.saturating_duration_since(prev) < Duration::from_millis(600)
            })
        {
            return Ok(());
        }
        self.last_transcript_poll = Some(now);
        // Always parse parent transcript FIRST so `invoke_subagent` metadata is
        // populated before scanning `<agy_runtime_dir>/brain` for subagent logs.
        self.drain_agy_parent_transcript(&session_id)?;
        self.drain_agy_subagent_transcripts(&session_id, force)?;
        Ok(())
    }

    fn drain_agy_parent_transcript(&mut self, session_id: &str) -> Result<(), SnapshotOutputError> {
        let Some(path) = resolve_agy_transcript_file(session_id, self.agy_runtime_dir.as_deref())
        else {
            return Ok(());
        };
        let Some(complete) = read_complete_jsonl_chunk(&path, &mut self.agy_transcript_offset)
        else {
            return Ok(());
        };
        collect_agy_parent_subagent_metadata(
            &complete,
            &mut self.agy_pending_invocations,
            &mut self.agy_subagent_meta,
        );
        let activity_events = parse_agy_transcript_activity_events(&complete);
        if !activity_events.is_empty() {
            self.append_events(activity_events)?;
        }
        Ok(())
    }

    fn drain_agy_subagent_transcripts(
        &mut self,
        parent_session_id: &str,
        force: bool,
    ) -> Result<(), SnapshotOutputError> {
        let Some(runtime_dir) = self.agy_runtime_dir.clone() else {
            return Ok(());
        };
        let brain_dir = runtime_dir.join("brain");
        let parent_canonical = Uuid::parse_str(parent_session_id.trim())
            .ok()
            .map(|parsed| parsed.hyphenated().to_string());

        let mut discovered: Vec<(String, PathBuf)> = Vec::new();
        if let Ok(entries) = fs::read_dir(&brain_dir) {
            for entry in entries.flatten() {
                let Ok(file_name) = entry.file_name().into_string() else {
                    continue;
                };
                let Ok(parsed) = Uuid::parse_str(file_name.trim()) else {
                    continue;
                };
                let canonical = parsed.hyphenated().to_string();
                if parent_canonical.as_deref() == Some(canonical.as_str()) {
                    continue;
                }
                let transcript_path = entry
                    .path()
                    .join(".system_generated")
                    .join("logs")
                    .join("transcript.jsonl");
                if transcript_path.is_file() {
                    discovered.push((canonical, transcript_path));
                }
            }
        }
        discovered.sort_by(|left, right| left.0.cmp(&right.0));

        let mut pending_events = Vec::new();
        for (subagent_id, transcript_path) in discovered {
            if !self.agy_subagents.contains_key(&subagent_id)
                && self.agy_subagents.len() >= MAX_TRACKED_SUBAGENTS
            {
                continue;
            }
            let tail_state = self.agy_subagents.entry(subagent_id.clone()).or_default();
            if !tail_state.init_emitted {
                let meta = self.agy_subagent_meta.get(&subagent_id);
                let role = meta
                    .map(|entry| entry.role.clone())
                    .filter(|value| !value.is_empty())
                    .unwrap_or_else(|| format!("subagent-{}", &subagent_id[..8]));
                pending_events.push(CliJsonStreamEvent::SubagentInit {
                    engine: "agy".to_owned(),
                    subagent_id: subagent_id.clone(),
                    role,
                    subagent_type: meta.and_then(|entry| entry.subagent_type.clone()),
                    model: meta.and_then(|entry| entry.model.clone()),
                });
                tail_state.init_emitted = true;
            }
            if let Some(complete) =
                read_complete_jsonl_chunk(&transcript_path, &mut tail_state.offset)
            {
                let mut sub_events =
                    parse_agy_subagent_transcript_events(&subagent_id, &complete, tail_state);
                pending_events.append(&mut sub_events);
            }
            if force && tail_state.init_emitted && !tail_state.completed_emitted {
                pending_events.push(CliJsonStreamEvent::SubagentCompleted {
                    engine: "agy".to_owned(),
                    subagent_id: subagent_id.clone(),
                    status: "SUCCESS".to_owned(),
                    summary: tail_state.last_response.clone(),
                });
                tail_state.completed_emitted = true;
            }
        }
        if !pending_events.is_empty() {
            self.append_events(pending_events)?;
        }
        Ok(())
    }
}

fn read_complete_jsonl_chunk(path: &Path, offset: &mut u64) -> Option<Vec<u8>> {
    let mut file = File::open(path).ok()?;
    file.seek(SeekFrom::Start(*offset)).ok()?;
    let mut chunk = Vec::new();
    let mut bounded = file.take(MAX_DRAIN_BYTES_PER_STREAM as u64);
    if bounded.read_to_end(&mut chunk).is_err() || chunk.is_empty() {
        return None;
    }
    let last_nl = chunk.iter().rposition(|byte| *byte == b'\n')?;
    chunk.truncate(last_nl + 1);
    *offset = offset.saturating_add(u64::try_from(chunk.len()).unwrap_or(0));
    Some(chunk)
}

impl Drop for SnapshotOutputCapture {
    fn drop(&mut self) {
        if !self.retained {
            self.store.remove(self.snapshot_id);
            return;
        }
        let _ = self.drain_available_terminal_bounded();
        let _ = self.drain_agy_transcript(true);
        let dropped_stdout = self.stdout_reader.take().is_some();
        let dropped_stderr = self.stderr_reader.take().is_some();
        let _ = self.stdout_child.take();
        let _ = self.stderr_child.take();
        if dropped_stdout && let Some(events) = self.parser.finish(self.engine) {
            let _ = self.append_events(events);
        }
        let persisted = if let Ok(mut state) = self.state.lock() {
            if dropped_stdout {
                state.streams.stdout = OutputStreamState::Failed;
                state.mark_stdout_truncated();
            }
            if dropped_stderr {
                state.streams.stderr = OutputStreamState::Failed;
                state.mark_diagnostic_truncated();
            }
            if state.process == ProcessCaptureState::Running {
                state.process = ProcessCaptureState::Abandoned;
            }
            state.append_failure_diagnostics_if_closed(self.engine);
            state.append_truncation_marker_if_finished();
            (!self.persisted && self.store.has_persistence())
                .then(|| state.to_persisted(self.snapshot_id))
        } else {
            None
        };
        if let Some(record) = persisted {
            self.store.persist_snapshot(&record);
            self.persisted = true;
        }
    }
}

/// Bounded live/terminal output sink attached to one snapshot executed remotely
/// through `heterarchy-runner`.
#[derive(Debug)]
pub struct RemoteOutputSink {
    snapshot_id: Uuid,
    store: SnapshotOutputStore,
    state: Arc<Mutex<SnapshotOutputState>>,
    engine: CliEngine,
    completed: bool,
    persisted: bool,
}

impl RemoteOutputSink {
    /// Append one normalized CLI stream event into the bounded snapshot buffer.
    ///
    /// # Errors
    /// Returns [`SnapshotOutputError::LockPoisoned`] if the capture state mutex is poisoned.
    pub fn push_event(&mut self, event: CliJsonStreamEvent) -> Result<(), SnapshotOutputError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| SnapshotOutputError::LockPoisoned)?;
        state.append_event(event);
        Ok(())
    }

    /// Append bounded diagnostic text (e.g. runner error/stderr summary) for the snapshot.
    ///
    /// # Errors
    /// Returns [`SnapshotOutputError::LockPoisoned`] if the capture state mutex is poisoned.
    pub fn push_diagnostic(&mut self, text: &str) -> Result<(), SnapshotOutputError> {
        if text.is_empty() {
            return Ok(());
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| SnapshotOutputError::LockPoisoned)?;
        state.append_diagnostic(text.as_bytes());
        if !text.ends_with('\n') {
            state.append_diagnostic(b"\n");
        }
        Ok(())
    }

    /// Record upstream stdout/stderr truncation reported by `heterarchy-runner`.
    ///
    /// # Errors
    /// Returns [`SnapshotOutputError::LockPoisoned`] if the capture state mutex is poisoned.
    pub fn mark_truncated(
        &mut self,
        stdout_truncated: bool,
        stderr_truncated: bool,
    ) -> Result<(), SnapshotOutputError> {
        if !stdout_truncated && !stderr_truncated {
            return Ok(());
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| SnapshotOutputError::LockPoisoned)?;
        if stdout_truncated {
            state.mark_stdout_truncated();
        }
        if stderr_truncated {
            state.mark_diagnostic_truncated();
        }
        Ok(())
    }

    /// Finalize remote output capture, flush diagnostics/truncation markers, and
    /// persist to disk when snapshot persistence is configured.
    ///
    /// # Errors
    /// Returns [`SnapshotOutputError::LockPoisoned`] if the capture state mutex is poisoned.
    pub fn complete(&mut self) -> Result<(), SnapshotOutputError> {
        if self.completed {
            return Ok(());
        }
        self.completed = true;
        let persisted = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| SnapshotOutputError::LockPoisoned)?;
            state.streams.stdout = OutputStreamState::Eof;
            state.streams.stderr = OutputStreamState::Eof;
            state.process = ProcessCaptureState::Completed;
            state.append_failure_diagnostics_if_closed(self.engine);
            state.append_truncation_marker_if_finished();
            (!self.persisted && self.store.has_persistence())
                .then(|| state.to_persisted(self.snapshot_id))
        };
        if let Some(record) = persisted {
            self.store.persist_snapshot(&record);
            self.persisted = true;
        }
        Ok(())
    }

    /// Derive the deterministic [`ProviderModelCapture`] for launch-ledger recording.
    #[must_use]
    pub fn provider_model_capture(
        &self,
        snapshot_id: Uuid,
        attempt_key: ExecutionAttemptKey,
    ) -> ProviderModelCapture {
        if self.snapshot_id != snapshot_id {
            return ProviderModelCapture::new(snapshot_id, attempt_key, false, true, None);
        }
        let Ok(state) = self.state.lock() else {
            return ProviderModelCapture::new(snapshot_id, attempt_key, false, true, None);
        };
        if state.attempt_key != attempt_key {
            return ProviderModelCapture::new(snapshot_id, attempt_key, false, true, None);
        }
        let output_closed = state.is_cleanly_closed();
        let output_truncated =
            state.marker != TruncationMarkerState::NotRequired || state.diagnostic_truncated;
        let observed_model = if output_closed && !output_truncated {
            unambiguous_session_model(&state.events, self.engine)
        } else {
            None
        };
        ProviderModelCapture::new(
            snapshot_id,
            attempt_key,
            output_closed,
            output_truncated,
            observed_model,
        )
    }
}

impl Drop for RemoteOutputSink {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.completed = true;
        let persisted = if let Ok(mut state) = self.state.lock() {
            state.streams.stdout = OutputStreamState::Failed;
            state.streams.stderr = OutputStreamState::Failed;
            if state.process == ProcessCaptureState::Running {
                state.process = ProcessCaptureState::Abandoned;
            }
            state.mark_stdout_truncated();
            state.append_failure_diagnostics_if_closed(self.engine);
            state.append_truncation_marker_if_finished();
            (!self.persisted && self.store.has_persistence())
                .then(|| state.to_persisted(self.snapshot_id))
        } else {
            None
        };
        if let Some(record) = persisted {
            self.store.persist_snapshot(&record);
            self.persisted = true;
        }
    }
}

#[derive(Debug, Default)]
struct JsonLineParser {
    pending: Vec<u8>,
    discarding_line: bool,
    oversized_line_seen: bool,
    last_codex_plan: Option<String>,
}

impl JsonLineParser {
    fn record_parsed_event(
        &mut self,
        engine: CliEngine,
        event: CliJsonStreamEvent,
        events: &mut Vec<CliJsonStreamEvent>,
    ) {
        if engine == CliEngine::Codex {
            match &event {
                CliJsonStreamEvent::Plan { text, .. } => {
                    if self.last_codex_plan.as_deref() == Some(text.as_str()) {
                        return;
                    }
                    self.last_codex_plan = Some(text.clone());
                }
                _ => {
                    self.last_codex_plan = None;
                }
            }
        }
        events.push(event);
    }

    fn push(&mut self, mut input: &[u8], engine: CliEngine) -> Vec<CliJsonStreamEvent> {
        let mut events = Vec::new();
        while !input.is_empty() {
            let newline = input.iter().position(|byte| *byte == b'\n');
            let segment_len = newline.map_or(input.len(), |index| index + 1);
            let segment = &input[..segment_len];
            if self.discarding_line {
                if newline.is_some() {
                    self.discarding_line = false;
                }
            } else if self.pending.len().saturating_add(segment.len()) <= MAX_EVENT_LINE_BYTES {
                self.pending.extend_from_slice(segment);
                if newline.is_some() {
                    for event in parse_event_lines(engine, &self.pending) {
                        self.record_parsed_event(engine, event, &mut events);
                    }
                    self.pending.clear();
                }
            } else {
                self.pending.clear();
                self.discarding_line = newline.is_none();
                self.oversized_line_seen = true;
            }
            input = &input[segment_len..];
        }
        events
    }

    fn finish(&mut self, engine: CliEngine) -> Option<Vec<CliJsonStreamEvent>> {
        if self.discarding_line || self.pending.is_empty() {
            self.pending.clear();
            self.discarding_line = false;
            return None;
        }
        let parsed_events = parse_event_lines(engine, &self.pending);
        self.pending.clear();
        self.discarding_line = false;
        let mut events = Vec::new();
        for parsed in parsed_events {
            self.record_parsed_event(engine, parsed, &mut events);
        }
        (!events.is_empty()).then_some(events)
    }

    fn take_oversized_line(&mut self) -> bool {
        std::mem::take(&mut self.oversized_line_seen)
    }
}

fn parse_event_lines(engine: CliEngine, bytes: &[u8]) -> Vec<CliJsonStreamEvent> {
    let Ok(line) = std::str::from_utf8(bytes) else {
        return Vec::new();
    };
    match engine {
        CliEngine::Codex => parse_codex_jsonl_line(line).into_iter().collect(),
        CliEngine::Agy => parse_agy_stream_json_line(line).into_iter().collect(),
        CliEngine::Claude => parse_claude_stream_json_events(line).unwrap_or_default(),
    }
}

fn unambiguous_session_model(events: &[CliJsonStreamEvent], engine: CliEngine) -> Option<String> {
    let expected_engine = engine.as_str();
    let mut observed_model: Option<&str> = None;
    let mut found_session_init = false;
    for event in events {
        let CliJsonStreamEvent::SessionInit {
            engine,
            session_id,
            model,
        } = event
        else {
            continue;
        };
        found_session_init = true;
        if engine != expected_engine || !is_valid_session_id(session_id) {
            return None;
        }
        let model = model.as_deref()?;
        if !ProviderModelCapture::is_valid_provider_model(model) {
            return None;
        }
        if observed_model.is_some_and(|observed| observed != model) {
            return None;
        }
        observed_model = Some(model);
    }
    found_session_init
        .then(|| observed_model.map(str::to_owned))
        .flatten()
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::io::Write;

    use forge_domain::{AgentAssignmentId, DagNodeId, DagRevisionNumber, GoalId, WorkspaceId};
    use uuid::Uuid;

    use super::*;

    type TestResult = Result<(), Box<dyn Error>>;

    fn attempt_key() -> Result<ExecutionAttemptKey, Box<dyn Error>> {
        Ok(ExecutionAttemptKey::new(
            WorkspaceId::from_uuid(Uuid::from_u128(0xA101)),
            GoalId::from_uuid(Uuid::from_u128(0xA102)),
            DagRevisionNumber::new(1)?,
            DagNodeId::from_uuid(Uuid::from_u128(0xA103)),
            AgentAssignmentId::from_uuid(Uuid::from_u128(0xA104)),
            1,
        )?)
    }

    #[test]
    fn provider_model_parser_only_accepts_native_session_init_events() -> TestResult {
        let agy = parse_agy_stream_json_line(
            r#"{"event":"init","conversation_id":"agy-session","init":{"model":"gemini-4-hydrogen"}}"#,
        )?;
        assert!(matches!(
            agy,
            CliJsonStreamEvent::SessionInit {
                engine,
                session_id,
                model: Some(model),
            } if engine == "agy" && session_id == "agy-session" && model == "gemini-4-hydrogen"
        ));
        assert!(
            parse_agy_stream_json_line(
                r#"{"event":"init","conversation_id":"agy-session","init":{"model":42}}"#
            )
            .is_err()
        );
        assert!(
            parse_agy_stream_json_line(
                r#"{"event":"init","conversation_id":"agy-session","init":{"model":""}}"#
            )
            .is_err()
        );
        assert!(
            parse_agy_stream_json_line(r#"{"event":"assistant","text":"I am gemini-4-hydrogen"}"#)
                .is_err()
        );

        let codex = parse_codex_jsonl_line(r#"{"type":"thread.started","thread_id":"thread-1"}"#)?;
        assert!(matches!(
            codex,
            CliJsonStreamEvent::SessionInit {
                engine,
                session_id,
                model: None,
            } if engine == "codex" && session_id == "thread-1"
        ));
        assert!(
            parse_codex_jsonl_line(r#"{"type":"turn.started","turn_id":"turn-1","model":"gpt-9"}"#)
                .is_err()
        );
        assert!(parse_codex_jsonl_line(r#"{"type":"thread.started","model":"gpt-9"}"#).is_err());
        assert!(
            parse_codex_jsonl_line(
                r#"{"type":"thread.started","thread_id":"thread-1","model":42}"#
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn provider_model_capture_requires_process_exit_both_eofs_and_complete_events() -> TestResult {
        let snapshot_id = Uuid::from_u128(0xA105);
        let attempt_key = attempt_key()?;
        let store = SnapshotOutputStore::default();
        let mut capture = store.begin_capture(snapshot_id, attempt_key, CliEngine::Agy)?;
        let mut stdout = capture
            .stdout_child
            .take()
            .ok_or("expected stdout fixture writer")?;
        stdout.write_all(
            b"{\"event\":\"init\",\"conversation_id\":\"agy-session\",\"init\":{\"model\":\"gemini-4-hydrogen\"}}\n{\"event\":\"step_update\",\"step_update\":{\"step_type\":\"agent_response\",\"text_delta\":\"the model is gemini-4-neon\"}}\n",
        )?;
        drop(stdout);
        drop(capture.stderr_child.take());
        capture.drain_available()?;

        let eof_only = capture.provider_model_capture(snapshot_id, attempt_key);
        assert!(!eof_only.output_closed());
        assert!(!eof_only.output_truncated());
        assert!(eof_only.observed_model().is_none());

        capture.mark_process_completed()?;
        let completed = capture.provider_model_capture(snapshot_id, attempt_key);
        assert!(completed.output_closed());
        assert!(!completed.output_truncated());
        assert_eq!(completed.observed_model(), Some("gemini-4-hydrogen"));
        drop(capture);

        let truncated_id = Uuid::from_u128(0xA106);
        let truncated_attempt = ExecutionAttemptKey::new(
            WorkspaceId::from_uuid(Uuid::from_u128(0xA201)),
            GoalId::from_uuid(Uuid::from_u128(0xA202)),
            DagRevisionNumber::new(1)?,
            DagNodeId::from_uuid(Uuid::from_u128(0xA203)),
            AgentAssignmentId::from_uuid(Uuid::from_u128(0xA204)),
            1,
        )?;
        let mut truncated = store.begin_capture(truncated_id, truncated_attempt, CliEngine::Agy)?;
        let mut stdout = truncated
            .stdout_child
            .take()
            .ok_or("expected truncated stdout writer")?;
        stdout.write_all(
            b"{\"event\":\"init\",\"conversation_id\":\"agy-session\",\"init\":{\"model\":\"gemini-4-hydrogen\"}}\n",
        )?;
        drop(stdout);
        drop(truncated.stderr_child.take());
        truncated.drain_available()?;
        truncated
            .state
            .lock()
            .map_err(|_| "capture state poisoned")?
            .mark_stdout_truncated();
        truncated.mark_process_completed()?;
        let receipt = truncated.provider_model_capture(truncated_id, truncated_attempt);
        assert!(receipt.output_closed());
        assert!(receipt.output_truncated());
        assert!(receipt.observed_model().is_none());
        Ok(())
    }

    #[test]
    fn provider_model_requires_unambiguous_session_init_models() {
        let hydrogen = CliJsonStreamEvent::SessionInit {
            engine: "agy".to_owned(),
            session_id: "agy-session-one".to_owned(),
            model: Some("gemini-4-hydrogen".to_owned()),
        };
        let same_model = CliJsonStreamEvent::SessionInit {
            engine: "agy".to_owned(),
            session_id: "agy-session-two".to_owned(),
            model: Some("gemini-4-hydrogen".to_owned()),
        };
        let conflicting_model = CliJsonStreamEvent::SessionInit {
            engine: "agy".to_owned(),
            session_id: "agy-session-two".to_owned(),
            model: Some("gemini-4-neon".to_owned()),
        };
        let missing_model = CliJsonStreamEvent::SessionInit {
            engine: "agy".to_owned(),
            session_id: "agy-session-two".to_owned(),
            model: None,
        };
        assert_eq!(
            unambiguous_session_model(&[hydrogen.clone(), same_model], CliEngine::Agy),
            Some("gemini-4-hydrogen".to_owned())
        );
        assert!(
            unambiguous_session_model(&[hydrogen.clone(), conflicting_model], CliEngine::Agy)
                .is_none()
        );
        assert!(unambiguous_session_model(&[hydrogen, missing_model], CliEngine::Agy).is_none());
        assert!(
            unambiguous_session_model(
                &[CliJsonStreamEvent::AgentResponse {
                    engine: "agy".to_owned(),
                    text: "I am gemini-4-neon".to_owned(),
                }],
                CliEngine::Agy,
            )
            .is_none()
        );
    }

    #[test]
    fn error_result_surfaces_stderr_diagnostics_and_json_error_fields() -> TestResult {
        let parsed_err = parse_agy_stream_json_line(
            r#"{"event":"result","result":{"status":"ERROR","error":"backend returned an empty conversation id"}}"#,
        )?;
        assert_eq!(
            parsed_err.format_stream_line(),
            "[RESULT:agy] status=ERROR thinking_tokens=0 :: backend returned an empty conversation id"
        );

        let snapshot_id = Uuid::from_u128(0xA305);
        let attempt_key = attempt_key()?;
        let store = SnapshotOutputStore::default();
        let mut capture = store.begin_capture(snapshot_id, attempt_key, CliEngine::Agy)?;
        capture.retain();
        let mut stdout = capture
            .stdout_child
            .take()
            .ok_or("expected stdout writer")?;
        let mut stderr = capture
            .stderr_child
            .take()
            .ok_or("expected stderr writer")?;
        stdout.write_all(b"{\"event\":\"result\",\"result\":{\"status\":\"ERROR\"}}\n")?;
        stderr.write_all(
            b"warning: --mode plan has no effect\nerror: failed to start conversation: backend returned an empty conversation id\n",
        )?;
        finish_test_capture(&mut capture, stdout, stderr)?;

        let chunk = store
            .read(snapshot_id, attempt_key, 0)?
            .ok_or("expected closed error chunk")?;
        assert!(chunk.closed());
        assert!(
            chunk
                .text()
                .contains("[RESULT:agy] status=ERROR thinking_tokens=0")
        );
        assert!(
            chunk
                .text()
                .contains("[STDERR:agy] error: failed to start conversation: backend returned an empty conversation id")
        );
        assert!(!chunk.text().contains("warning: --mode plan"));
        Ok(())
    }

    #[test]
    fn agy_transcript_preserves_full_multiline_thinking_and_long_commands_without_ellipsis() {
        let long_thinking = format!(
            "First paragraph explaining why the bearer file check failed in detail: {}.\n\nSecond paragraph confirming full reasoning visibility: {}.",
            "alpha ".repeat(45),
            "beta ".repeat(45),
        );
        let long_command = format!(
            "find /workspace/heterarchy -maxdepth 4 -name '*.rs' -o -name '*.tsx' | head -n 50 # {}",
            "segment_".repeat(30),
        );
        let line = serde_json::json!({
            "type": "PLANNER_RESPONSE",
            "thinking": long_thinking,
            "tool_calls": [{
                "name": "run_command",
                "args": { "CommandLine": long_command }
            }]
        })
        .to_string()
            + "\n";

        let events = parse_agy_transcript_activity_events(line.as_bytes());
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0],
            CliJsonStreamEvent::Reasoning {
                engine: "agy".to_owned(),
                text: long_thinking,
            }
        );
        assert_eq!(
            events[1],
            CliJsonStreamEvent::Plan {
                engine: "agy".to_owned(),
                text: format!("run_command: {long_command}"),
            }
        );
        assert!(!events[0].format_stream_line().contains('…'));
        assert!(!events[1].format_stream_line().contains('…'));
    }

    struct TempRuntimeDir(PathBuf);

    impl TempRuntimeDir {
        fn new(label: &str) -> Result<Self, Box<dyn Error>> {
            let path = std::env::temp_dir().join(format!(
                "heterarchy-snapshot-output-{label}-{}",
                Uuid::now_v7()
            ));
            fs::create_dir_all(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for TempRuntimeDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn seed_isolated_agy_transcripts(
        agy_cli_dir: &Path,
        parent_uuid: &str,
        tracer_uuid: &str,
        fallback_uuid: &str,
    ) -> Result<(PathBuf, String), Box<dyn Error>> {
        let parent_log = agy_brain_transcript_path(agy_cli_dir, parent_uuid);
        let tracer_log = agy_brain_transcript_path(agy_cli_dir, tracer_uuid);
        let fallback_log = agy_brain_transcript_path(agy_cli_dir, fallback_uuid);
        for path in [&parent_log, &tracer_log, &fallback_log] {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
        }

        let parent_lines = format!(
            "{}\n{}\n",
            serde_json::json!({
                "type": "PLANNER_RESPONSE",
                "thinking": "Delegating architecture lookup",
                "tool_calls": [{
                    "name": "invoke_subagent",
                    "args": {
                        "Role": "\"Architecture\\nTracer\"",
                        "TypeName": "\"research\"",
                        "Model": "\"gemini-4-argon\""
                    }
                }]
            }),
            serde_json::json!({
                "type": "GENERIC",
                "content": format!("Created the following subagent:\n{{\"conversationId\":\"{tracer_uuid}\"}}")
            })
        );
        fs::write(&parent_log, parent_lines)?;

        // Tracer starts with one complete line and one partial line without trailing `\n`.
        let tracer_step1 = serde_json::json!({
            "type": "PLANNER_RESPONSE",
            "thinking": "Reading invocation rules",
            "tool_calls": [{
                "name": "read_file",
                "args": { "Path": "/repo/src/invocation.rs" }
            }]
        })
        .to_string();
        let tracer_step2 = serde_json::json!({
            "type": "PLANNER_RESPONSE",
            "response": "Line 1: clamp verified.\nLine 2: ready."
        })
        .to_string();
        let split_at = tracer_step2.len() / 2;
        fs::write(
            &tracer_log,
            format!("{tracer_step1}\n{}", &tracer_step2[..split_at]),
        )?;

        // Fallback subagent has no parent invocation metadata and no final response before exit.
        let fallback_step1 = serde_json::json!({
            "type": "PLANNER_RESPONSE",
            "thinking": "Background grep check",
            "tool_calls": [{
                "name": "run_command",
                "args": { "CommandLine": "git status" }
            }]
        })
        .to_string();
        fs::write(&fallback_log, format!("{fallback_step1}\n"))?;
        Ok((tracer_log, tracer_step2[split_at..].to_owned()))
    }

    #[test]
    fn isolated_parent_and_subagent_transcripts_stream_live_and_preserve_provider_model_capture()
    -> TestResult {
        let runtime_dir = TempRuntimeDir::new("subagent-stream")?;
        let agy_cli_dir = runtime_dir.0.join("antigravity-cli");
        let parent_uuid = Uuid::from_u128(0xAA00_0001).hyphenated().to_string();
        let tracer_uuid = Uuid::from_u128(0xAA00_0002).hyphenated().to_string();
        let fallback_uuid = Uuid::from_u128(0xAA00_0003).hyphenated().to_string();
        let (tracer_log, tracer_step2_tail) = seed_isolated_agy_transcripts(
            &agy_cli_dir,
            &parent_uuid,
            &tracer_uuid,
            &fallback_uuid,
        )?;

        let snapshot_id = Uuid::from_u128(0xA405);
        let attempt_key = attempt_key()?;
        let store = SnapshotOutputStore::default();
        let mut capture = store.begin_capture(snapshot_id, attempt_key, CliEngine::Agy)?;
        capture.retain();
        capture.set_agy_runtime_dir(agy_cli_dir);
        let mut stdout = capture
            .stdout_child
            .take()
            .ok_or("expected stdout writer")?;
        let stderr = capture
            .stderr_child
            .take()
            .ok_or("expected stderr writer")?;

        writeln!(
            stdout,
            "{}",
            serde_json::json!({
                "event": "init",
                "conversation_id": parent_uuid,
                "init": { "model": "gemini-4-hydrogen" }
            })
        )?;
        capture.drain_available()?;

        let mid_chunk = store
            .read(snapshot_id, attempt_key, 0)?
            .ok_or("expected mid-turn chunk")?;
        assert!(mid_chunk.text().contains(&format!(
            "[SUBAGENT_INIT:agy] id={tracer_uuid} type=research model=gemini-4-argon :: Architecture Tracer\n"
        )));
        assert!(mid_chunk.text().contains(&format!(
            "[SUBAGENT_THINKING:agy:{tracer_uuid}] Reading invocation rules\n"
        )));
        assert!(mid_chunk.text().contains(&format!(
            "[SUBAGENT_PLAN:agy:{tracer_uuid}] read_file: /repo/src/invocation.rs\n"
        )));
        assert!(mid_chunk.text().contains(&format!(
            "[SUBAGENT_INIT:agy] id={fallback_uuid} type=custom model=inherit :: subagent-{}\n",
            &fallback_uuid[..8]
        )));
        assert!(!mid_chunk.text().contains("Line 1: clamp verified."));

        let mut append_file = fs::OpenOptions::new().append(true).open(&tracer_log)?;
        writeln!(append_file, "{tracer_step2_tail}")?;
        writeln!(
            stdout,
            "{}",
            serde_json::json!({"event": "result", "result": {"status": "SUCCESS"}})
        )?;
        finish_test_capture(&mut capture, stdout, stderr)?;

        let final_chunk = store
            .read(snapshot_id, attempt_key, 0)?
            .ok_or("expected final chunk")?;
        assert!(final_chunk.closed());
        assert!(final_chunk.text().contains(&format!(
            "[SUBAGENT_RESPONSE:agy:{tracer_uuid}] Line 1: clamp verified.\nLine 2: ready.\n"
        )));
        assert!(final_chunk.text().contains(&format!(
            "[SUBAGENT_RESULT:agy:{tracer_uuid}] status=SUCCESS :: Line 1: clamp verified. Line 2: ready.\n"
        )));
        assert!(final_chunk.text().contains(&format!(
            "[SUBAGENT_RESULT:agy:{fallback_uuid}] status=SUCCESS\n"
        )));
        assert_eq!(
            final_chunk
                .text()
                .matches(&format!("[SUBAGENT_INIT:agy] id={tracer_uuid}"))
                .count(),
            1
        );
        assert_eq!(
            final_chunk
                .text()
                .matches(&format!("[SUBAGENT_RESULT:agy:{tracer_uuid}]"))
                .count(),
            1
        );

        let model_receipt = capture.provider_model_capture(snapshot_id, attempt_key);
        assert!(model_receipt.output_closed());
        assert!(!model_receipt.output_truncated());
        assert_eq!(model_receipt.observed_model(), Some("gemini-4-hydrogen"));
        Ok(())
    }

    #[test]
    fn codex_collab_and_subagent_items_format_canonical_subagent_wire_lines() -> TestResult {
        let spawn = parse_codex_jsonl_line(
            r#"{"type":"item.started","item":{"id":"call_1","type":"collab_tool_call","tool":"spawn_agent","receiver_thread_id":"thr-sub-1","role":"Slice Verifier","agent_type":"custom explorer","model":"gpt 6.2 sol"}}"#,
        )?;
        assert_eq!(
            spawn.format_stream_line(),
            "[SUBAGENT_INIT:codex] id=thr-sub-1 type=custom-explorer model=gpt-6.2-sol :: Slice Verifier"
        );

        let multiline_plan = parse_codex_jsonl_line(
            r#"{"type":"item.started","item":{"id":"call_2","type":"collab_tool_call","tool":"send_input","receiver_thread_id":"thr-sub-1","prompt":"Step 1: read files\nStep 2: verify"}}"#,
        )?;
        let formatted_plan = multiline_plan.format_stream_line();
        assert_eq!(
            formatted_plan,
            "[SUBAGENT_PLAN:codex:thr-sub-1] send_input: Step 1: read files Step 2: verify"
        );
        assert!(!formatted_plan.contains('\n'));

        let update = parse_codex_jsonl_line(
            r#"{"type":"item.updated","item":{"type":"subagent","subagent_id":"thr-sub-1","thinking":"Checking invariants"}}"#,
        )?;
        assert_eq!(
            update.format_stream_line(),
            "[SUBAGENT_THINKING:codex:thr-sub-1] Checking invariants"
        );

        let done = parse_codex_jsonl_line(
            r#"{"type":"item.completed","item":{"id":"call_3","type":"collab_tool_call","tool":"wait","receiver_thread_ids":["thr-sub-1"],"status":"completed","agents_states":{"thr-sub-1":{"status":"completed","message":"All 4 checks passed"}}}}"#,
        )?;
        assert_eq!(
            done.format_stream_line(),
            "[SUBAGENT_RESULT:codex:thr-sub-1] status=SUCCESS :: All 4 checks passed"
        );
        Ok(())
    }

    #[test]
    fn codex_tool_items_emit_bounded_plan_events_and_suppress_completion_duplicates() -> TestResult
    {
        for (raw, expected) in [
            (
                r#"{"type":"item.completed","item":{"id":"fc_1","type":"file_change","changes":[{"path":"src/a.rs","kind":"update"},{"path":"src/b.rs","kind":"add"}],"status":"completed"}}"#,
                "[PLAN:codex] file_change: update src/a.rs, add src/b.rs",
            ),
            (
                r#"{"type":"item.completed","item":{"id":"ws_1","type":"web_search","query":"rust cargo locked workspace"}}"#,
                "[PLAN:codex] web_search: rust cargo locked workspace",
            ),
            (
                r#"{"type":"item.started","item":{"id":"ws_2","type":"web_search_call","action":{"type":"search","query":"codex jsonl schema"}}}"#,
                "[PLAN:codex] web_search: codex jsonl schema",
            ),
            (
                r#"{"type":"item.started","item":{"id":"mcp_1","type":"mcp_tool_call","server":"codegraph","tool":"get_callers","arguments":{"Path":"crates/runtime/src/lib.rs"},"status":"in_progress"}}"#,
                "[PLAN:codex] mcp: codegraph/get_callers: crates/runtime/src/lib.rs",
            ),
            (
                r#"{"type":"item.started","item":{"id":"cm_1","type":"code_mode","code":"const x = 1;\nconsole.log(x);"}}"#,
                "[PLAN:codex] code_mode: const x = 1; console.log(x);",
            ),
            (
                r#"{"type":"item.started","item":{"id":"jr_1","type":"js_repl","input":"await run()"}}"#,
                "[PLAN:codex] js_repl: await run()",
            ),
            (
                r#"{"type":"item.started","item":{"id":"ct_1","type":"custom_tool_call","name":"apply_patch","input":"*** Update File: src/lib.rs"}}"#,
                "[PLAN:codex] apply_patch: *** Update File: src/lib.rs",
            ),
            (
                r#"{"type":"item.started","item":{"id":"cmd_1","type":"command_execution","command":"cargo test -p runtime","status":"in_progress"}}"#,
                "[PLAN:codex] cargo test -p runtime",
            ),
            (
                r#"{"type":"item.completed","item":{"id":"cmd_2","type":"command_execution","command":"cargo test -p runtime","exit_code":101,"status":"failed"}}"#,
                "[PLAN:codex] cargo test -p runtime (exit 101)",
            ),
        ] {
            assert_eq!(parse_codex_jsonl_line(raw)?.format_stream_line(), expected);
        }

        for (raw, expected_err) in [
            (
                r#"{"type":"item.started","item":{"id":"ws_empty","type":"web_search","query":""}}"#,
                "empty_codex_tool_item",
            ),
            (
                r#"{"type":"item.completed","item":{"id":"mcp_1","type":"mcp_tool_call","server":"codegraph","tool":"get_callers","status":"completed"}}"#,
                "duplicate_codex_tool_completion",
            ),
            (
                r#"{"type":"item.completed","item":{"id":"cm_1","type":"code_mode","code":"const x = 1;","status":"completed"}}"#,
                "duplicate_codex_tool_completion",
            ),
            (
                r#"{"type":"item.completed","item":{"id":"cmd_1","type":"command_execution","command":"cargo test -p runtime","exit_code":0,"status":"completed"}}"#,
                "duplicate_codex_tool_completion",
            ),
        ] {
            assert_eq!(parse_codex_jsonl_line(raw), Err(expected_err));
        }

        let mut parser = JsonLineParser::default();
        let deduped = parser.push(
            concat!(
                r#"{"type":"item.started","item":{"id":"ws_3","type":"web_search","query":"dup check"}}"#,
                "\n",
                r#"{"type":"item.completed","item":{"id":"ws_3","type":"web_search","query":"dup check"}}"#,
                "\n",
            )
            .as_bytes(),
            CliEngine::Codex,
        );
        assert_eq!(deduped.len(), 1);
        assert_eq!(
            deduped[0].format_stream_line(),
            "[PLAN:codex] web_search: dup check"
        );
        Ok(())
    }

    struct NonSsdScratchDir(PathBuf);

    impl NonSsdScratchDir {
        fn new(label: &str) -> Result<Self, Box<dyn Error>> {
            let base = std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
                .map(PathBuf::from)
                .filter(|path| is_allowed_snapshot_persistence_dir(path))
                .unwrap_or_else(|| PathBuf::from("/var/tmp"));
            let dir = base.join(format!("{label}-{}-{}", std::process::id(), Uuid::now_v7()));
            fs::create_dir_all(&dir)?;
            Ok(Self(dir))
        }
    }

    impl Drop for NonSsdScratchDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn finish_test_capture<W: Write>(
        capture: &mut SnapshotOutputCapture,
        mut stdout: W,
        stderr: W,
    ) -> TestResult {
        stdout.flush()?;
        drop(stdout);
        drop(stderr);
        for _ in 0..50 {
            capture.drain_available()?;
            if capture.stdout_reader.is_none() && capture.stderr_reader.is_none() {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        capture.mark_process_completed()?;
        Ok(())
    }

    fn write_completed_agy_snapshot(
        store: &SnapshotOutputStore,
        snapshot_id: Uuid,
        attempt_key: ExecutionAttemptKey,
        body: &str,
        stderr_line: Option<&str>,
    ) -> TestResult {
        let mut capture = store.begin_capture(snapshot_id, attempt_key, CliEngine::Agy)?;
        capture.retain();
        let (stdout_fd, stderr_fd) = capture.take_child_fds()?;
        let mut stdout = File::from(stdout_fd);
        let mut stderr = File::from(stderr_fd);
        writeln!(
            stdout,
            "{}",
            serde_json::json!({
                "event": "init",
                "conversation_id": "00000000-0000-0000-0000-00000000a001",
                "init": {"model": "gemini-4-hydrogen"}
            })
        )?;
        writeln!(
            stdout,
            "{}",
            serde_json::json!({
                "event": "step_update",
                "step_update": {"step_type": "agent_response", "content": body}
            })
        )?;
        writeln!(
            stdout,
            "{}",
            serde_json::json!({"event": "result", "result": {"status": "SUCCESS"}})
        )?;
        if let Some(diag) = stderr_line {
            writeln!(stderr, "{diag}")?;
        }
        finish_test_capture(&mut capture, stdout, stderr)?;
        Ok(())
    }

    #[test]
    fn persisted_snapshot_survives_fresh_store_enforces_fences_and_rejects_ssd_root() -> TestResult
    {
        let ssd_store = SnapshotOutputStore::with_persistence_dir(Some(PathBuf::from(
            "/Volumes/256.SSD/RustBuild/forbidden-snapshot-outputs",
        )));
        assert!(!ssd_store.has_persistence());

        let scratch = NonSsdScratchDir::new("snapshot-persist-contract")?;
        let persist_dir = scratch.0.join("snapshot-outputs");
        let snapshot_id = Uuid::now_v7();
        let attempt_key = ExecutionAttemptKey::new(
            WorkspaceId::from_uuid(Uuid::from_u128(0x7101)),
            GoalId::from_uuid(Uuid::from_u128(0x7102)),
            DagRevisionNumber::INITIAL,
            DagNodeId::from_uuid(Uuid::from_u128(0x7103)),
            AgentAssignmentId::from_uuid(Uuid::from_u128(0x7104)),
            1,
        )?;
        let wrong_attempt_key = ExecutionAttemptKey::new(
            attempt_key.workspace_id(),
            attempt_key.goal_id(),
            attempt_key.dag_revision(),
            attempt_key.node_id(),
            attempt_key.assignment_id(),
            2,
        )?;

        {
            let writer_store = SnapshotOutputStore::with_persistence_dir(Some(persist_dir.clone()));
            assert!(writer_store.has_persistence());
            write_completed_agy_snapshot(
                &writer_store,
                snapshot_id,
                attempt_key,
                "Persisted verbatim deliverable.",
                Some("stderr trace line"),
            )?;
        }

        let dir_mode = fs::metadata(&persist_dir)?.permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert!(persisted_snapshot_path(&persist_dir, snapshot_id).is_file());

        // Fresh store has an empty RAM map and must read back from disk with identical fences.
        let reader_store = SnapshotOutputStore::with_persistence_dir(Some(persist_dir.clone()));
        let chunk = reader_store
            .read(snapshot_id, attempt_key, 0)?
            .ok_or("expected persisted snapshot chunk")?;
        assert!(chunk.closed());
        assert!(!chunk.truncated());
        assert!(
            chunk
                .text()
                .contains("[RESPONSE:agy] Persisted verbatim deliverable.")
        );
        assert!(chunk.diagnostic_text().contains("stderr trace line"));

        assert_eq!(
            reader_store.read(snapshot_id, wrong_attempt_key, 0),
            Err(SnapshotOutputError::AttemptMismatch)
        );
        assert_eq!(
            reader_store.read(snapshot_id, attempt_key, chunk.offset().saturating_add(1)),
            Err(SnapshotOutputError::CursorAhead)
        );

        let cli_events = reader_store
            .read_cli_events(snapshot_id)?
            .ok_or("expected persisted cli events")?;
        assert_eq!(cli_events.attempt_key(), attempt_key);
        assert!(cli_events.closed());
        assert_eq!(cli_events.events().len(), 3);

        assert_eq!(
            reader_store.purge_snapshots(&[snapshot_id, snapshot_id])?,
            1
        );
        assert!(!persisted_snapshot_path(&persist_dir, snapshot_id).exists());
        assert!(reader_store.read(snapshot_id, attempt_key, 0)?.is_none());
        assert_eq!(reader_store.purge_snapshots(&[snapshot_id])?, 0);
        Ok(())
    }

    #[test]
    fn persisted_snapshot_lru_cap_evicts_oldest_by_mtime_for_file_and_byte_limits() -> TestResult {
        let scratch = NonSsdScratchDir::new("snapshot-lru-contract")?;
        let base_key = ExecutionAttemptKey::new(
            WorkspaceId::from_uuid(Uuid::from_u128(0x7201)),
            GoalId::from_uuid(Uuid::from_u128(0x7202)),
            DagRevisionNumber::INITIAL,
            DagNodeId::from_uuid(Uuid::from_u128(0x7203)),
            AgentAssignmentId::from_uuid(Uuid::from_u128(0x7204)),
            1,
        )?;

        // 1. File-count cap (`max_files = 2`): oldest mtime is evicted on 3rd write.
        let count_dir = scratch.0.join("by-count");
        let count_store =
            SnapshotOutputStore::with_persistence_limits(Some(count_dir.clone()), 2, 1024 * 1024);
        let id1 = Uuid::from_u128(0x8001);
        let id2 = Uuid::from_u128(0x8002);
        let id3 = Uuid::from_u128(0x8003);
        let base_time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        write_completed_agy_snapshot(&count_store, id1, base_key, "first", None)?;
        File::options()
            .write(true)
            .open(persisted_snapshot_path(&count_dir, id1))?
            .set_modified(base_time)?;
        write_completed_agy_snapshot(&count_store, id2, base_key, "second", None)?;
        File::options()
            .write(true)
            .open(persisted_snapshot_path(&count_dir, id2))?
            .set_modified(base_time + Duration::from_secs(10))?;
        write_completed_agy_snapshot(&count_store, id3, base_key, "third", None)?;
        assert!(!persisted_snapshot_path(&count_dir, id1).exists());
        assert!(persisted_snapshot_path(&count_dir, id2).exists());
        assert!(persisted_snapshot_path(&count_dir, id3).exists());

        // 2. Total-byte cap: two ~3 KiB files exceed a 4.5 KiB cap, evicting the oldest.
        let bytes_dir = scratch.0.join("by-bytes");
        let payload = "x".repeat(1_400);
        let bytes_store =
            SnapshotOutputStore::with_persistence_limits(Some(bytes_dir.clone()), 128, 4_500);
        let b1 = Uuid::from_u128(0x8101);
        let b2 = Uuid::from_u128(0x8102);
        write_completed_agy_snapshot(&bytes_store, b1, base_key, &payload, None)?;
        let first_len = fs::metadata(persisted_snapshot_path(&bytes_dir, b1))?.len();
        assert!(first_len > 2_500 && first_len < 4_500);
        File::options()
            .write(true)
            .open(persisted_snapshot_path(&bytes_dir, b1))?
            .set_modified(base_time)?;
        write_completed_agy_snapshot(&bytes_store, b2, base_key, &payload, None)?;
        assert!(!persisted_snapshot_path(&bytes_dir, b1).exists());
        assert!(persisted_snapshot_path(&bytes_dir, b2).exists());
        Ok(())
    }

    #[test]
    fn claude_stream_json_parses_init_multiblock_assistant_and_terminal_results() -> TestResult {
        let init = parse_claude_stream_json_line(
            r#"{"type":"system","subtype":"init","session_id":"claude-sess-1","model":"claude-sonnet-5-5"}"#,
        )
        .map_err(|code| format!("unexpected init parse failure: {code}"))?;
        assert_eq!(
            init,
            CliJsonStreamEvent::SessionInit {
                engine: "claude".to_owned(),
                session_id: "claude-sess-1".to_owned(),
                model: Some("claude-sonnet-5-5".to_owned()),
            }
        );
        assert_eq!(
            unambiguous_session_model(&[init], CliEngine::Claude).as_deref(),
            Some("claude-sonnet-5-5")
        );
        assert!(
            parse_claude_stream_json_line(r#"{"type":"system","subtype":"hook_response"}"#)
                .is_err()
        );
        assert!(parse_claude_stream_json_line(r#"{"type":"rate_limit_event"}"#).is_err());

        let mut parser = JsonLineParser::default();
        let multi = parser.push(
            concat!(
                r#"{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"Inspecting schema"},{"type":"tool_use","name":"Read","input":{"file_path":"/repo/src/lib.rs"}},{"type":"text","text":"Migration ready."}]}}"#,
                "\n",
                r#"{"type":"result","subtype":"success","is_error":false,"result":"Migration ready.","usage":{"thinking_tokens":42}}"#,
                "\n",
            )
            .as_bytes(),
            CliEngine::Claude,
        );
        assert_eq!(multi.len(), 4);
        assert_eq!(
            multi[0],
            CliJsonStreamEvent::Reasoning {
                engine: "claude".to_owned(),
                text: "Inspecting schema".to_owned(),
            }
        );
        assert_eq!(
            multi[1],
            CliJsonStreamEvent::Plan {
                engine: "claude".to_owned(),
                text: "Read /repo/src/lib.rs".to_owned(),
            }
        );
        assert_eq!(
            multi[2],
            CliJsonStreamEvent::AgentResponse {
                engine: "claude".to_owned(),
                text: "Migration ready.".to_owned(),
            }
        );
        assert_eq!(
            multi[3],
            CliJsonStreamEvent::Completed {
                engine: "claude".to_owned(),
                status: "SUCCESS".to_owned(),
                response: Some("Migration ready.".to_owned()),
                thinking_tokens: 42,
            }
        );

        let err_result = parse_claude_stream_json_line(
            r#"{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["auth expired"]}"#,
        )
        .map_err(|code| format!("unexpected error result parse failure: {code}"))?;
        assert_eq!(
            err_result,
            CliJsonStreamEvent::Completed {
                engine: "claude".to_owned(),
                status: "ERROR".to_owned(),
                response: Some("auth expired".to_owned()),
                thinking_tokens: 0,
            }
        );
        Ok(())
    }

    #[test]
    fn dropped_capture_flushes_trailing_partial_line_and_failure_diagnostics() -> TestResult {
        let snapshot_id = Uuid::from_u128(0xA901);
        let attempt_key = attempt_key()?;
        let store = SnapshotOutputStore::default();
        let mut capture = store.begin_capture(snapshot_id, attempt_key, CliEngine::Agy)?;
        capture.retain();
        let mut stdout = capture
            .stdout_child
            .take()
            .ok_or("expected stdout fixture writer")?;
        let mut stderr = capture
            .stderr_child
            .take()
            .ok_or("expected stderr fixture writer")?;
        // Write a valid JSONL result WITHOUT trailing newline and keep writer sockets open to
        // simulate an abrupt process abort / handle drop before EOF.
        stdout.write_all(
            b"{\"event\":\"result\",\"result\":{\"status\":\"ERROR\",\"error\":\"killed\"}}",
        )?;
        stderr.write_all(b"error: process terminated by signal\n")?;
        drop(capture);
        drop(stdout);
        drop(stderr);

        let chunk = store
            .read(snapshot_id, attempt_key, 0)?
            .ok_or("expected closed chunk after capture drop")?;
        assert!(chunk.closed());
        assert!(
            chunk
                .text()
                .contains("[RESULT:agy] status=ERROR thinking_tokens=0 :: killed"),
            "trailing unterminated JSONL line was not flushed on drop: {:?}",
            chunk.text()
        );
        assert!(
            chunk
                .text()
                .contains("[STDERR:agy] error: process terminated by signal"),
            "stderr diagnostics were not surfaced on drop: {:?}",
            chunk.text()
        );
        Ok(())
    }
}

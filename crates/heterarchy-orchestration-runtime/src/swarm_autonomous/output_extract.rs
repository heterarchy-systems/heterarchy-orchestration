//! Clean assistant markdown output extraction from supervised CLI snapshots.
//!
//! Reads parsed [`CliJsonStreamEvent`] records or persisted snapshot text from
//! [`LocalProcessRunner`], stripping raw JSONL stream envelopes, private
//! thinking/plan steps, and `[SUBAGENT_*]` side-channel noise.

use heterarchy_orchestration_operations::ExecutionAttemptKey;
use uuid::Uuid;

use crate::execution_supervisor::{
    CliJsonStreamEvent, LocalProcessRunner, parse_agy_stream_json_line,
    parse_claude_stream_json_line, parse_codex_jsonl_line,
};

const MAX_SNAPSHOT_READ_BYTES: usize = 1_048_576;
const MAX_SNAPSHOT_READ_PASSES: usize = 64;

/// Extract clean assistant markdown text from parsed [`CliJsonStreamEvent`]s.
#[must_use]
pub fn extract_clean_response_from_cli_events(events: &[CliJsonStreamEvent]) -> String {
    let mut response_parts: Vec<&str> = Vec::new();
    let mut completed_fallback: Option<&str> = None;

    for event in events {
        match event {
            CliJsonStreamEvent::AgentResponse { text, .. } => {
                let trimmed = text.trim();
                if !trimmed.is_empty() && trimmed != "agent_response" {
                    response_parts.push(text.as_str());
                }
            }
            CliJsonStreamEvent::Completed {
                response: Some(body),
                ..
            } => {
                if !body.trim().is_empty() {
                    completed_fallback = Some(body.as_str());
                }
            }
            CliJsonStreamEvent::SessionInit { .. }
            | CliJsonStreamEvent::Reasoning { .. }
            | CliJsonStreamEvent::Plan { .. }
            | CliJsonStreamEvent::Completed { response: None, .. }
            | CliJsonStreamEvent::SubagentInit { .. }
            | CliJsonStreamEvent::SubagentReasoning { .. }
            | CliJsonStreamEvent::SubagentPlan { .. }
            | CliJsonStreamEvent::SubagentResponse { .. }
            | CliJsonStreamEvent::SubagentCompleted { .. } => {}
        }
    }

    if !response_parts.is_empty() {
        return response_parts.join("\n").trim().to_owned();
    }
    completed_fallback
        .map(str::trim)
        .unwrap_or_default()
        .to_owned()
}

fn is_subagent_tag_line(line: &str) -> bool {
    line.starts_with("[SUBAGENT_INIT:")
        || line.starts_with("[SUBAGENT_THINKING:")
        || line.starts_with("[SUBAGENT_PLAN:")
        || line.starts_with("[SUBAGENT_RESPONSE:")
        || line.starts_with("[SUBAGENT_RESULT:")
}

fn parse_response_tag_body(line: &str) -> Option<&str> {
    let rest = line.strip_prefix("[RESPONSE:")?;
    let (_, after_bracket) = rest.split_once(']')?;
    Some(after_bracket.strip_prefix(' ').unwrap_or(after_bracket))
}

fn parse_result_tag_body(line: &str) -> Option<&str> {
    let rest = line.strip_prefix("[RESULT:")?;
    let (_, after_bracket) = rest.split_once(']')?;
    let (_, body) = after_bracket.split_once(" :: ")?;
    let trimmed = body.trim();
    (!trimmed.is_empty()).then_some(trimmed)
}

fn is_non_response_tag_line(line: &str) -> bool {
    line.starts_with("[INIT:")
        || line.starts_with("[THINKING:")
        || line.starts_with("[PLAN:")
        || line.starts_with("[RESULT:")
        || line.starts_with("[STDERR]")
        || is_subagent_tag_line(line)
}

fn has_structured_stream_tags(raw_text: &str) -> bool {
    raw_text.lines().any(|line| {
        parse_response_tag_body(line).is_some()
            || line.starts_with("[INIT:")
            || line.starts_with("[THINKING:")
            || line.starts_with("[PLAN:")
            || line.starts_with("[RESULT:")
            || line.starts_with("[STDERR]")
    })
}

fn try_extract_from_raw_jsonl(raw_text: &str) -> Option<String> {
    let mut parsed_events = Vec::new();
    let mut json_line_count = 0usize;
    for line in raw_text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !trimmed.starts_with('{') || !trimmed.ends_with('}') {
            return None;
        }
        json_line_count += 1;
        if let Ok(event) = parse_codex_jsonl_line(trimmed)
            .or_else(|_| parse_agy_stream_json_line(trimmed))
            .or_else(|_| parse_claude_stream_json_line(trimmed))
        {
            parsed_events.push(event);
        }
    }
    if json_line_count == 0 || parsed_events.is_empty() {
        return None;
    }
    Some(extract_clean_response_from_cli_events(&parsed_events))
}

/// Extract clean assistant markdown text from formatted or raw CLI stream output,
/// stripping `[SUBAGENT_*]`, `[INIT]`, `[THINKING]`, `[PLAN]`, `[RESULT]`, `[STDERR]`,
/// and raw JSONL stream envelopes while preserving plain unstructured text.
#[must_use]
pub fn extract_clean_response_from_stream_text(raw_text: &str) -> String {
    if let Some(from_jsonl) = try_extract_from_raw_jsonl(raw_text) {
        return from_jsonl;
    }

    // First strip subagent tagged lines (and any indented/continuation lines belonging to them
    // up to the next top-level stream tag).
    let mut main_lines: Vec<&str> = Vec::new();
    let mut in_subagent = false;
    for line in raw_text.lines() {
        if is_subagent_tag_line(line) {
            in_subagent = true;
            continue;
        }
        if parse_response_tag_body(line).is_some()
            || line.starts_with("[INIT:")
            || line.starts_with("[THINKING:")
            || line.starts_with("[PLAN:")
            || line.starts_with("[RESULT:")
            || line.starts_with("[STDERR]")
        {
            in_subagent = false;
        }
        if !in_subagent {
            main_lines.push(line);
        }
    }
    let without_subagents = main_lines.join("\n");
    if !has_structured_stream_tags(&without_subagents) {
        return without_subagents.trim().to_owned();
    }

    let mut response_lines: Vec<&str> = Vec::new();
    let mut result_fallback: Option<&str> = None;
    let mut in_response = false;

    for line in without_subagents.lines() {
        if let Some(body) = parse_response_tag_body(line) {
            if body.trim() == "agent_response" {
                continue;
            }
            response_lines.push(body);
            in_response = true;
            continue;
        }
        if let Some(result_body) = parse_result_tag_body(line) {
            result_fallback = Some(result_body);
            in_response = false;
            continue;
        }
        if is_non_response_tag_line(line) {
            in_response = false;
            continue;
        }
        if in_response {
            response_lines.push(line);
        }
    }

    let joined = response_lines.join("\n").trim().to_owned();
    if !joined.is_empty() {
        return joined;
    }
    result_fallback.unwrap_or_default().to_owned()
}

/// Read finished turn output from [`LocalProcessRunner`] (`read_cli_events` first, falling
/// back to bounded `read_snapshot_output`) and strip JSONL envelopes / private thinking steps.
#[must_use]
pub fn extract_clean_swarm_turn_output(
    runner: &LocalProcessRunner,
    snapshot_id: Uuid,
    attempt_key: ExecutionAttemptKey,
) -> String {
    if let Ok(Some(captured)) = runner.read_cli_events(snapshot_id) {
        let cleaned = extract_clean_response_from_cli_events(captured.events());
        if !cleaned.is_empty() {
            return cleaned;
        }
    }

    let mut raw_text = String::new();
    let mut offset = 0_u64;
    for _ in 0..MAX_SNAPSHOT_READ_PASSES {
        let Ok(Some(chunk)) = runner.read_snapshot_output(snapshot_id, attempt_key, offset) else {
            break;
        };
        if !chunk.text().is_empty() {
            let remaining = MAX_SNAPSHOT_READ_BYTES.saturating_sub(raw_text.len());
            if remaining == 0 {
                break;
            }
            if chunk.text().len() <= remaining {
                raw_text.push_str(chunk.text());
            } else {
                let mut end = remaining;
                while end > 0 && !chunk.text().is_char_boundary(end) {
                    end -= 1;
                }
                raw_text.push_str(&chunk.text()[..end]);
                break;
            }
        }
        let next_offset = chunk.offset();
        if next_offset <= offset {
            break;
        }
        offset = next_offset;
        if chunk.closed() && chunk.text().is_empty() {
            break;
        }
    }

    if raw_text.trim().is_empty() {
        return String::new();
    }
    extract_clean_response_from_stream_text(&raw_text)
}

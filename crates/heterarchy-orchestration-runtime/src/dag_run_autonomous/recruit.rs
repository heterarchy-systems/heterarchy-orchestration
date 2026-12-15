//! `dag-recruit` JSON fence extraction, resilient prose fallback synthesis,
//! `NO_RECRUITMENT_NEEDED` handling, `max_members` and verifier quorum enforcement,
//! and disjoint `OWNED_FILES` / `OUT_OF_SCOPE` worker brief isolation.

use std::collections::{BTreeMap, BTreeSet};

use heterarchy_orchestration_sessions::{CliEngine, is_valid_persona_skill_id};
use serde_json::Value;

use super::event_and_assessment::clamp_utf8_text;
use super::model_catalog::{
    ModelAffinityRole, ModelCatalog, RecruitedMemberRole, ResolveRecruitedMemberModelParams,
    TaskLaneKind, active_model_catalog, is_coordinator_model_monoculture_in,
    is_coordinator_top_specialist_for_role_in, resolve_recruited_member_model_in,
};

/// One-turn follow-up prompt sent to `@coordinator` when Turn 1 omitted a required
/// ```` ```dag-recruit ```` JSON block without declaring `NO_RECRUITMENT_NEEDED`.
pub const MISSING_RECRUIT_FENCE_FOLLOWUP: &str = "필수 ```dag-recruit JSON 모집 블록이 응답 말미에 누락되었습니다. 추가 셸·파일 탐색 명령을 실행하지 말고, 지금까지 완료한 설계 분석을 바탕으로 각 워커의 배타적 OWNED_FILES / OUT_OF_SCOPE와 독립 verifier가 포함된 ```dag-recruit JSON 블록을 즉시 출력하세요.";

/// One-turn follow-up prompt for autonomous 3-Wave DAG coordinator runs.
pub const MISSING_DAG_RECRUIT_FOLLOWUP: &str = "필수 ```dag-recruit JSON 모집 블록이 응답 말미에 누락되었습니다. 추가 탐색 명령 없이 지금까지 완료한 설계 분석을 바탕으로 배타적 OWNED_FILES / OUT_OF_SCOPE와 독립 verifier가 지정된 ```dag-recruit JSON 블록만 즉시 출력하세요.";

/// Scoped verification rule embedded in fallback worker and verifier briefs.
pub const SCOPED_VERIFICATION_RULE: &str = "SCOPED VERIFICATION: Run targeted checks/tests ONLY for the specific crate, package, or files modified (e.g. `cargo check --locked -p <crate>`, `cargo test --locked -p <crate> --lib <filter>`, targeted `vitest`/`pytest`). NEVER run blind monorepo `make test`, `make ci`, `cargo test --workspace`, or `--all-targets` unless explicitly requested by the user.";

const DAG_HARNESS_MARKER: &str = "[HETERARCHY DAG HARNESS CONTRACT]";
const AUTONOMOUS_DAG_HEADER: &str = "[HETERARCHY DAG HARNESS CONTRACT] Autonomous 3-Wave Pipeline:";
const MAX_FALLBACK_PLAN_BYTES: usize = 24_000;

/// Append Stage 1 Coordinator decomposition and specialist model-selection guidance
/// for autonomous 3-Wave DAG runs while embedding the canonical DAG harness marker.
#[must_use]
pub fn append_autonomous_dag_coordinator_brief(base_prompt: &str, max_members: usize) -> String {
    let trimmed = base_prompt.trim();
    if trimmed.contains(AUTONOMOUS_DAG_HEADER) {
        return trimmed.to_owned();
    }
    let downstream_cap = max_members.saturating_sub(1).max(1);
    format!(
        "{trimmed}\n\n\
         {AUTONOMOUS_DAG_HEADER}\n\
         - Stage 1 (@coordinator, read-only): analyze scope and decompose downstream Stage 2 (disjoint `worker` slices with explicit `OWNED_FILES`) and Stage 3 (independent `verifier`) within 1..={downstream_cap} recruited nodes (total cap: {max_members}).\n\
         - Strict non-duplicate worker briefs: NEVER assign two workers identical briefs or overlapping `OWNED_FILES`; each worker `brief` must start with `OWNED_FILES:` for its exclusive slice only and list `OUT_OF_SCOPE:` for sibling workers.\n\
         - Specialist model routing: assign each recruited Stage 2 worker and Stage 3 verifier the best-fit specialist `model` and reasoning `effect` from the Allowed Model Catalog by role strength instead of repeating your own Coordinator model.\n\
         - MANDATORY output fence: prose tables alone do NOT dispatch workers; end your response with one fenced ```dag-recruit JSON block (`members[].{{rosterName, role, model, effect, personaSkillId, allowSubagents, brief}}`)."
    )
}

/// Returns `true` when `base_prompt` already carries the DAG harness marker.
#[must_use]
pub fn has_dag_harness_marker(text: &str) -> bool {
    text.contains(DAG_HARNESS_MARKER)
}

/// Raw member declaration extracted from a `dag-recruit` JSON block or synthesized fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawRecruitMember {
    pub roster_name: String,
    pub role: RecruitedMemberRole,
    pub model: String,
    pub effect: String,
    pub persona_skill_id: Option<String>,
    pub allow_subagents: bool,
    pub brief: String,
}

/// Materialized specialist assignment ready to be admitted to a DAG run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecruitedDagRunMemberSpec {
    pub roster_name: String,
    pub role: RecruitedMemberRole,
    pub provider: CliEngine,
    pub model_id: String,
    pub effect: String,
    pub persona_skill_id: Option<String>,
    pub allow_subagents: bool,
    pub brief: String,
}

/// Result of parsing or synthesizing autonomous recruitment from Coordinator output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutonomousRecruitmentPlan {
    pub clean_summary: String,
    pub members: Vec<RecruitedDagRunMemberSpec>,
    pub used_fallback: bool,
}

/// Inputs governing autonomous recruitment planning.
pub struct PlanAutonomousRecruitmentParams<'a> {
    pub coordinator_response: &'a str,
    pub original_prompt: &'a str,
    pub max_members: usize,
    pub excluded_models: &'a [String],
    pub coordinator_model_id: &'a str,
    pub coordinator_provider: CliEngine,
    pub coordinator_effect: &'a str,
    pub available_providers: &'a BTreeSet<CliEngine>,
    pub existing_roster_names: &'a [String],
    pub allow_fallback: bool,
    pub task_lane: Option<TaskLaneKind>,
}

const fn is_ascii_word_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_'
}

/// Returns `true` when `text` contains the exact word-bounded token `NO_RECRUITMENT_NEEDED`.
#[must_use]
pub fn contains_no_recruitment_needed(text: &str) -> bool {
    const TOKEN: &str = "NO_RECRUITMENT_NEEDED";
    let bytes = text.as_bytes();
    let mut offset = 0usize;
    while let Some(rel) = text[offset..].find(TOKEN) {
        let start = offset + rel;
        let end = start + TOKEN.len();
        let left_ok = start == 0 || !is_ascii_word_char(char::from(bytes[start - 1]));
        let right_ok = end == bytes.len() || !is_ascii_word_char(char::from(bytes[end]));
        if left_ok && right_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn normalize_recruited_role(raw_role: &str) -> RecruitedMemberRole {
    match raw_role.trim().to_ascii_lowercase().as_str() {
        "verifier" => RecruitedMemberRole::Verifier,
        "reviewer" => RecruitedMemberRole::Reviewer,
        "researcher" => RecruitedMemberRole::Researcher,
        "synthesizer" => RecruitedMemberRole::Synthesizer,
        "helper" => RecruitedMemberRole::Helper,
        _ => RecruitedMemberRole::Worker,
    }
}

fn read_trimmed_json_string(obj: &serde_json::Map<String, Value>, key: &str) -> String {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_owned()
}

fn parse_raw_recruit_members_from_json(raw_json: &str) -> Option<Vec<RawRecruitMember>> {
    let parsed: Value = serde_json::from_str(raw_json.trim()).ok()?;
    let members = parsed.as_object()?.get("members")?.as_array()?;
    let mut results = Vec::new();
    for item in members {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let raw_role = read_trimmed_json_string(obj, "role");
        let brief = read_trimmed_json_string(obj, "brief");
        if raw_role.is_empty() || brief.is_empty() {
            continue;
        }
        let persona_skill_id = obj
            .get("personaSkillId")
            .or_else(|| obj.get("persona_skill_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty() && is_valid_persona_skill_id(id))
            .map(str::to_owned);
        results.push(RawRecruitMember {
            roster_name: read_trimmed_json_string(obj, "rosterName"),
            role: normalize_recruited_role(&raw_role),
            model: read_trimmed_json_string(obj, "model"),
            effect: read_trimmed_json_string(obj, "effect"),
            persona_skill_id,
            allow_subagents: obj
                .get("allowSubagents")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            brief,
        });
    }
    (!results.is_empty()).then_some(results)
}

struct FenceMatch {
    start: usize,
    end: usize,
    body_start: usize,
    body_end: usize,
    members: Vec<RawRecruitMember>,
}

fn find_last_matching_fence(text: &str, expected_tag: &str) -> Option<FenceMatch> {
    let mut last_match: Option<FenceMatch> = None;
    let mut cursor = 0usize;
    while let Some(rel_open) = text[cursor..].find("```") {
        let open_start = cursor + rel_open;
        let after_ticks = open_start + 3;
        let Some(rel_nl) = text[after_ticks..].find('\n') else {
            break;
        };
        let header_line = text[after_ticks..after_ticks + rel_nl].trim();
        let body_start = after_ticks + rel_nl + 1;
        let Some(rel_close) = text[body_start..].find("```") else {
            break;
        };
        let body_end = body_start + rel_close;
        let close_end = body_end + 3;
        if header_line.eq_ignore_ascii_case(expected_tag)
            && let Some(members) = parse_raw_recruit_members_from_json(&text[body_start..body_end])
        {
            last_match = Some(FenceMatch {
                start: open_start,
                end: close_end,
                body_start,
                body_end,
                members,
            });
        }
        cursor = close_end;
    }
    last_match
}

fn strip_range_from_summary(text: &str, start: usize, end: usize) -> String {
    let before = text[..start].trim_end();
    let after = text[end..].trim_start();
    if before.is_empty() {
        after.to_owned()
    } else if after.is_empty() {
        before.to_owned()
    } else {
        format!("{before}\n\n{after}")
    }
}

/// Extract the last valid ```` ```dag-recruit ```` (or fallback ```` ```json ````) member payload
/// and return `(parsed_members, clean_summary_without_fence)`.
#[must_use]
pub fn extract_dag_recruit_payload(raw_response: &str) -> (Option<Vec<RawRecruitMember>>, String) {
    let trimmed = raw_response.trim();
    if trimmed.is_empty() {
        return (None, String::new());
    }
    let matched = find_last_matching_fence(trimmed, "dag-recruit")
        .or_else(|| find_last_matching_fence(trimmed, "json"));
    match matched {
        Some(fence) => (
            Some(fence.members),
            strip_range_from_summary(trimmed, fence.start, fence.end),
        ),
        None => (None, trimmed.to_owned()),
    }
}

/// Parse the full JSON object of the same fence [`extract_dag_recruit_payload`] selects, so
/// top-level directives beside `members` are read from exactly the dispatched plan.
pub(super) fn extract_dag_recruit_fence_json(raw_response: &str) -> Option<Value> {
    let trimmed = raw_response.trim();
    let fence = find_last_matching_fence(trimmed, "dag-recruit")
        .or_else(|| find_last_matching_fence(trimmed, "json"))?;
    serde_json::from_str(trimmed[fence.body_start..fence.body_end].trim()).ok()
}

/// Compute required verifier quorum (`ceil(authors / 4).max(1)` when `author_count > 0`).
#[must_use]
pub const fn required_verifier_quorum_for_authors(author_count: usize) -> usize {
    if author_count == 0 {
        0
    } else {
        author_count.div_ceil(4)
    }
}

/// Maximum number of author (`worker`/`helper`) seats that still leave room for the
/// required independent verifier quorum inside `remaining_slots`.
#[must_use]
pub fn max_settling_authors_for_remaining_slots(remaining_slots: usize) -> usize {
    if remaining_slots == 0 {
        return 0;
    }
    if remaining_slots == 1 {
        return 1;
    }
    let mut best = 1usize;
    for candidate in 1..=remaining_slots {
        if candidate + required_verifier_quorum_for_authors(candidate) <= remaining_slots {
            best = candidate;
        }
    }
    best
}

fn is_valid_roster_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 24
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
}

fn is_forbidden_roster_name(name: &str, used_names: &BTreeSet<String>) -> bool {
    name.is_empty()
        || name == "all"
        || name == "coordinator"
        || name.starts_with("coordinator-")
        || used_names.contains(name)
}

fn sanitize_roster_name(
    raw_name: &str,
    role: RecruitedMemberRole,
    used_names: &mut BTreeSet<String>,
) -> String {
    let mut cleaned = String::new();
    let mut prev_dash = false;
    for ch in raw_name.trim().to_ascii_lowercase().chars() {
        if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-' || ch == '_' {
            cleaned.push(ch);
            prev_dash = false;
        } else if !prev_dash {
            cleaned.push('-');
            prev_dash = true;
        }
    }
    let trimmed = cleaned.trim_matches(|ch| ch == '-' || ch == '_');
    let bounded = &trimmed[..trimmed.len().min(24)];
    if is_valid_roster_name(bounded) && !is_forbidden_roster_name(bounded, used_names) {
        let owned = bounded.to_owned();
        used_names.insert(owned.clone());
        return owned;
    }
    let prefix = role.default_prefix();
    for seq in 1..=999_u32 {
        let candidate = format!("{prefix}-{seq}");
        if !used_names.contains(&candidate) {
            used_names.insert(candidate.clone());
            return candidate;
        }
    }
    let fallback = format!("{prefix}-x");
    used_names.insert(fallback.clone());
    fallback
}

const fn is_handle_boundary_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'
}

/// Count the highest explicit `@worker-N` / `worker-N` ordinal (`1..=12`) declared in prose.
#[must_use]
pub fn count_explicit_worker_slices_in_prose(prose: &str) -> usize {
    let lower = prose.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut highest = 0usize;
    let mut offset = 0usize;
    while let Some(rel) = lower[offset..].find("worker-") {
        let start = offset + rel;
        let check_left = if start > 0 && bytes[start - 1] == b'@' {
            start - 1
        } else {
            start
        };
        let left_ok =
            check_left == 0 || !is_handle_boundary_char(char::from(bytes[check_left - 1]));
        let digits_start = start + "worker-".len();
        let mut digits_end = digits_start;
        while digits_end < bytes.len()
            && digits_end - digits_start < 2
            && bytes[digits_end].is_ascii_digit()
        {
            digits_end += 1;
        }
        let right_ok =
            digits_end == bytes.len() || !is_handle_boundary_char(char::from(bytes[digits_end]));
        if left_ok
            && right_ok
            && digits_end > digits_start
            && let Ok(parsed) = lower[digits_start..digits_end].parse::<usize>()
            && (1..=12).contains(&parsed)
        {
            highest = highest.max(parsed);
        }
        offset = start + 1;
    }
    highest
}

fn contains_roster_handle(line: &str, target_lower: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut offset = 0usize;
    while let Some(rel) = lower[offset..].find(target_lower) {
        let start = offset + rel;
        let check_left = if start > 0 && bytes[start - 1] == b'@' {
            start - 1
        } else {
            start
        };
        let left_ok =
            check_left == 0 || !is_handle_boundary_char(char::from(bytes[check_left - 1]));
        let end = start + target_lower.len();
        let right_ok = end == bytes.len() || !is_handle_boundary_char(char::from(bytes[end]));
        if left_ok && right_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn find_worker_ordinals_in_line(line: &str) -> Vec<String> {
    let lower = line.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut found = Vec::new();
    let mut offset = 0usize;
    while let Some(rel) = lower[offset..].find("worker-") {
        let start = offset + rel;
        let check_left = if start > 0 && bytes[start - 1] == b'@' {
            start - 1
        } else {
            start
        };
        let left_ok =
            check_left == 0 || !is_handle_boundary_char(char::from(bytes[check_left - 1]));
        let mut end = start + "worker-".len();
        while end < bytes.len() && bytes[end].is_ascii_digit() {
            end += 1;
        }
        let right_ok = end == bytes.len() || !is_handle_boundary_char(char::from(bytes[end]));
        if left_ok && right_ok && end > start + "worker-".len() {
            found.push(lower[start..end].to_owned());
        }
        offset = start + 1;
    }
    found
}

fn is_dedicated_self_only_reference(line: &str, roster_lower: &str) -> bool {
    if !contains_roster_handle(line, roster_lower) {
        return false;
    }
    find_worker_ordinals_in_line(line)
        .iter()
        .all(|name| name == roster_lower)
}

fn split_markdown_cells(row: &str) -> Vec<&str> {
    row.trim()
        .trim_start_matches('|')
        .trim_end_matches('|')
        .split('|')
        .map(str::trim)
        .collect()
}

fn is_markdown_separator_row(cells: &[&str]) -> bool {
    !cells.is_empty()
        && cells.iter().all(|cell| {
            let trimmed = cell.trim_matches(':');
            !trimmed.is_empty() && trimmed.bytes().all(|b| b == b'-')
        })
}

fn extract_worker_column_cells_from_tables(lines: &[&str], roster_lower: &str) -> Vec<String> {
    let mut extracted = Vec::new();
    let mut active_col: Option<usize> = None;
    let mut label_col = 0usize;

    for raw_line in lines {
        let trimmed = raw_line.trim();
        if !trimmed.starts_with('|') || !trimmed.contains('|') {
            active_col = None;
            continue;
        }
        let cells = split_markdown_cells(trimmed);
        if is_markdown_separator_row(&cells) {
            continue;
        }
        if active_col.is_none()
            && let Some(header_idx) = cells
                .iter()
                .position(|cell| cell.to_ascii_lowercase().contains(roster_lower))
        {
            active_col = Some(header_idx);
            label_col = usize::from(header_idx == 0);
            continue;
        }
        if let Some(col_idx) = active_col
            && let Some(&value) = cells.get(col_idx)
            && !value.is_empty()
            && value != "-"
            && value != "—"
        {
            let row_label = cells.get(label_col).copied().unwrap_or_default();
            if row_label.is_empty() {
                extracted.push(format!("- {value}"));
            } else {
                extracted.push(format!("- [{row_label}] {value}"));
            }
        }
    }
    extracted
}

fn is_top_level_list_item(trimmed: &str) -> bool {
    if trimmed.starts_with("- ") || trimmed.starts_with("* ") || trimmed.starts_with("+ ") {
        return true;
    }
    let digits = trimmed.bytes().take_while(u8::is_ascii_digit).count();
    digits > 0
        && trimmed[digits..]
            .strip_prefix('.')
            .or_else(|| trimmed[digits..].strip_prefix(')'))
            .is_some_and(|rest| rest.starts_with(' '))
}

fn extract_worker_bullets_and_sections(lines: &[&str], roster_lower: &str) -> Vec<String> {
    let mut collected = Vec::new();
    let mut in_dedicated_heading = false;
    let mut in_dedicated_list_item = false;

    for &raw_line in lines {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
        if (1..=4).contains(&hashes) && trimmed[hashes..].starts_with(' ') {
            let only_self = is_dedicated_self_only_reference(trimmed, roster_lower);
            in_dedicated_heading = only_self;
            in_dedicated_list_item = false;
            if only_self {
                collected.push(trimmed.to_owned());
            }
            continue;
        }
        if trimmed.starts_with('|') {
            in_dedicated_list_item = false;
            continue;
        }
        let leading_indent = raw_line.len() - raw_line.trim_start().len();
        if leading_indent == 0 && is_top_level_list_item(trimmed) {
            let only_self = is_dedicated_self_only_reference(trimmed, roster_lower);
            in_dedicated_list_item = only_self;
            if only_self || in_dedicated_heading {
                collected.push(raw_line.to_owned());
            }
            continue;
        }
        if in_dedicated_heading
            || in_dedicated_list_item
            || contains_roster_handle(trimmed, roster_lower)
        {
            collected.push(raw_line.to_owned());
        }
    }
    collected
}

/// Extract a dedicated, non-duplicated slice brief for `roster_name` from Markdown prose/tables.
#[must_use]
pub fn extract_dedicated_worker_slice_from_prose(
    coordinator_prose: &str,
    roster_name: &str,
    sibling_roster_names: &[String],
) -> Option<String> {
    let trimmed = coordinator_prose.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lines: Vec<&str> = trimmed.lines().collect();
    let roster_lower = roster_name.to_ascii_lowercase();
    let table_items = extract_worker_column_cells_from_tables(&lines, &roster_lower);
    let prose_items = extract_worker_bullets_and_sections(&lines, &roster_lower);
    if table_items.is_empty() && prose_items.is_empty() {
        return None;
    }

    let mut sections = vec![
        format!("### Exclusive Assignment for @{roster_name}"),
        format!("- Execute ONLY the tasks and `OWNED_FILES` assigned to `@{roster_name}` below."),
    ];
    if !sibling_roster_names.is_empty() {
        let siblings = sibling_roster_names
            .iter()
            .map(|name| format!("@{name}"))
            .collect::<Vec<_>>()
            .join(", ");
        sections.push(format!(
            "- OUT_OF_SCOPE: Do NOT implement or modify any slice or file assigned to {siblings}."
        ));
    }
    if !table_items.is_empty() {
        sections.push(String::new());
        sections.push("#### Assigned Stage / Table Rows".to_owned());
        sections.extend(table_items);
    }
    if !prose_items.is_empty() {
        sections.push(String::new());
        sections.push("#### Assigned Slice Specification & Files".to_owned());
        sections.extend(prose_items);
    }
    Some(sections.join("\n"))
}

fn find_owned_files_line(brief: &str) -> Option<(usize, &str, &str)> {
    for (line_idx, line) in brief.lines().enumerate() {
        let trimmed = line.trim_start();
        let stripped = trimmed.trim_start_matches('*');
        if stripped.len() >= "OWNED_FILES".len()
            && stripped[.."OWNED_FILES".len()].eq_ignore_ascii_case("OWNED_FILES")
        {
            let after_key = stripped["OWNED_FILES".len()..].trim_start_matches('*');
            let after_ws = after_key.trim_start();
            if let Some(rest) = after_ws.strip_prefix(':') {
                let prefix_len = line.len() - rest.len();
                return Some((line_idx, &line[..prefix_len], rest.trim()));
            }
        }
    }
    None
}

fn parse_owned_files_list(raw_list: &str) -> Vec<String> {
    let mut backticked = Vec::new();
    let mut cursor = 0usize;
    while let Some(rel_open) = raw_list[cursor..].find('`') {
        let open = cursor + rel_open + 1;
        let Some(rel_close) = raw_list[open..].find('`') else {
            break;
        };
        let token = raw_list[open..open + rel_close].trim();
        if !token.is_empty() {
            backticked.push(token.to_owned());
        }
        cursor = open + rel_close + 1;
    }
    if !backticked.is_empty() {
        return backticked;
    }
    raw_list
        .split(',')
        .map(|item| item.trim().trim_matches('`').to_owned())
        .filter(|item| !item.is_empty())
        .collect()
}

fn deduplicate_worker_owned_files(brief: &str, claimed_files: &mut BTreeSet<String>) -> String {
    let Some((target_line_idx, prefix, raw_list)) = find_owned_files_line(brief) else {
        return brief.to_owned();
    };
    let files = parse_owned_files_list(raw_list);
    if files.is_empty() {
        return brief.to_owned();
    }
    let exclusive: Vec<String> = files
        .iter()
        .filter(|file| !claimed_files.contains(file.as_str()))
        .cloned()
        .collect();
    for file in &exclusive {
        claimed_files.insert(file.clone());
    }
    if exclusive.len() == files.len() || exclusive.is_empty() {
        for file in files {
            claimed_files.insert(file);
        }
        return brief.to_owned();
    }
    let mut out_lines: Vec<String> = Vec::new();
    for (idx, line) in brief.lines().enumerate() {
        if idx == target_line_idx {
            out_lines.push(format!("{prefix} {}", exclusive.join(", ")));
        } else {
            out_lines.push(line.to_owned());
        }
    }
    out_lines.join("\n")
}

fn normalize_brief_for_comparison(brief: &str, roster_name: &str) -> String {
    let lower = brief.to_ascii_lowercase();
    let self_lower = roster_name.to_ascii_lowercase();
    let replaced = lower
        .replace(&format!("@{self_lower}"), "@worker")
        .replace(&self_lower, "@worker");
    replaced.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Guarantee that multiple recruited `worker`/`helper` specs never share identical briefs
/// or overlapping `OWNED_FILES` declarations.
#[must_use]
pub fn enforce_disjoint_worker_briefs(
    members: &[RawRecruitMember],
    coordinator_plan: &str,
) -> Vec<RawRecruitMember> {
    let worker_names: Vec<String> = members
        .iter()
        .filter(|member| {
            matches!(
                member.role,
                RecruitedMemberRole::Worker | RecruitedMemberRole::Helper
            )
        })
        .enumerate()
        .map(|(idx, member)| {
            if member.roster_name.trim().is_empty() {
                format!("worker-{}", idx + 1)
            } else {
                member.roster_name.trim().to_owned()
            }
        })
        .collect();
    if worker_names.len() <= 1 {
        return members.to_vec();
    }

    let mut claimed_files = BTreeSet::new();
    let mut seen_normalized = BTreeSet::new();
    let mut worker_ordinal = 0usize;

    members
        .iter()
        .map(|member| {
            if !matches!(
                member.role,
                RecruitedMemberRole::Worker | RecruitedMemberRole::Helper
            ) {
                return member.clone();
            }
            worker_ordinal += 1;
            let effective_name = if member.roster_name.trim().is_empty() {
                format!("worker-{worker_ordinal}")
            } else {
                member.roster_name.trim().to_owned()
            };
            let siblings: Vec<String> = worker_names
                .iter()
                .filter(|name| !name.eq_ignore_ascii_case(&effective_name))
                .cloned()
                .collect();

            let mut updated_brief =
                deduplicate_worker_owned_files(&member.brief, &mut claimed_files);
            let normalized = normalize_brief_for_comparison(&updated_brief, &effective_name);
            if seen_normalized.contains(&normalized) {
                updated_brief = extract_dedicated_worker_slice_from_prose(
                    coordinator_plan,
                    &effective_name,
                    &siblings,
                )
                .unwrap_or_else(|| {
                    let sibling_tags = siblings
                        .iter()
                        .map(|name| format!("@{name}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(
                        "[EXCLUSIVE SLICE #{worker_ordinal} OF {} FOR @{effective_name}]\n\
                         OUT_OF_SCOPE: Slices assigned to {sibling_tags} — do NOT duplicate their edits.\n\n\
                         {updated_brief}",
                        worker_names.len(),
                    )
                });
            }
            seen_normalized.insert(normalize_brief_for_comparison(
                &updated_brief,
                &effective_name,
            ));
            let mut next = member.clone();
            next.brief = updated_brief;
            next
        })
        .collect()
}

fn clamp_members_to_remaining_slots(
    members: &[RawRecruitMember],
    remaining_slots: usize,
) -> Vec<RawRecruitMember> {
    if remaining_slots == 0 {
        return Vec::new();
    }
    let verifiers: Vec<RawRecruitMember> = members
        .iter()
        .filter(|member| member.role == RecruitedMemberRole::Verifier)
        .cloned()
        .collect();
    let workers: Vec<RawRecruitMember> = members
        .iter()
        .filter(|member| member.role != RecruitedMemberRole::Verifier)
        .cloned()
        .collect();
    if remaining_slots >= 2 && !workers.is_empty() {
        let max_workers = max_settling_authors_for_remaining_slots(remaining_slots);
        let kept_workers: Vec<RawRecruitMember> = workers.into_iter().take(max_workers).collect();
        let max_verifiers = remaining_slots.saturating_sub(kept_workers.len());
        let kept_verifiers: Vec<RawRecruitMember> =
            verifiers.into_iter().take(max_verifiers).collect();
        return kept_workers.into_iter().chain(kept_verifiers).collect();
    }
    members.iter().take(remaining_slots).cloned().collect()
}

fn build_fallback_verifier_brief(coordinator_plan: &str) -> String {
    let trimmed_plan = clamp_utf8_text(coordinator_plan.trim(), MAX_FALLBACK_PLAN_BYTES);
    let mut lines = vec![
        "Independently inspect all worker changes, verify contract invariants, edge cases, and targeted test/build gates. Report concrete file:line findings and test receipts.".to_owned(),
        SCOPED_VERIFICATION_RULE.to_owned(),
    ];
    if !trimmed_plan.is_empty() {
        lines.push(String::new());
        lines.push("COORDINATOR PLAN REFERENCE:".to_owned());
        lines.push(trimmed_plan);
    }
    lines.join("\n")
}

fn build_fallback_worker_brief(
    worker_index: usize,
    total_workers: usize,
    original_prompt: &str,
    coordinator_plan: &str,
) -> String {
    let roster_name = format!("worker-{}", worker_index + 1);
    let siblings: Vec<String> = (0..total_workers)
        .map(|idx| format!("worker-{}", idx + 1))
        .filter(|name| name != &roster_name)
        .collect();

    if total_workers > 1
        && let Some(extracted) =
            extract_dedicated_worker_slice_from_prose(coordinator_plan, &roster_name, &siblings)
    {
        return format!("{extracted}\n\n{SCOPED_VERIFICATION_RULE}");
    }
    if total_workers > 1
        && let Some(extracted) =
            extract_dedicated_worker_slice_from_prose(original_prompt, &roster_name, &siblings)
    {
        let mut out = format!("{extracted}\n\n{SCOPED_VERIFICATION_RULE}");
        if !coordinator_plan.trim().is_empty() {
            out.push_str("\n\nCOORDINATOR NOTES:\n");
            out.push_str(&clamp_utf8_text(
                coordinator_plan.trim(),
                MAX_FALLBACK_PLAN_BYTES,
            ));
        }
        return out;
    }

    let slice_line = if total_workers == 1 {
        "Own end-to-end implementation, targeted tests, and verification for the coordinator plan below.".to_owned()
    } else {
        let sibling_tags = siblings
            .iter()
            .map(|name| format!("@{name}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "Own Slice {} of {total_workers} ONLY from the plan below. Do NOT edit files owned by {sibling_tags}.",
            worker_index + 1
        )
    };

    let mut sections = vec![
        slice_line,
        SCOPED_VERIFICATION_RULE.to_owned(),
        String::new(),
        "COORDINATOR PLAN:".to_owned(),
        clamp_utf8_text(coordinator_plan.trim(), MAX_FALLBACK_PLAN_BYTES),
    ];
    if !original_prompt.trim().is_empty() {
        sections.push(String::new());
        sections.push("USER GOAL:".to_owned());
        sections.push(original_prompt.trim().to_owned());
    }
    sections.join("\n")
}

fn ensure_verifier_when_required(
    members: Vec<RawRecruitMember>,
    remaining_slots: usize,
    plan_context: &str,
) -> Vec<RawRecruitMember> {
    let workers: Vec<RawRecruitMember> = members
        .iter()
        .filter(|member| member.role != RecruitedMemberRole::Verifier)
        .cloned()
        .collect();
    let verifiers: Vec<RawRecruitMember> = members
        .iter()
        .filter(|member| member.role == RecruitedMemberRole::Verifier)
        .cloned()
        .collect();
    if workers.is_empty() || remaining_slots < 2 {
        return members;
    }
    let max_workers = max_settling_authors_for_remaining_slots(remaining_slots);
    let kept_workers: Vec<RawRecruitMember> = workers.into_iter().take(max_workers).collect();
    let required_verifiers = required_verifier_quorum_for_authors(kept_workers.len());
    let max_verifiers = remaining_slots
        .saturating_sub(kept_workers.len())
        .max(required_verifiers);
    let mut next_verifiers: Vec<RawRecruitMember> =
        verifiers.into_iter().take(max_verifiers).collect();
    while next_verifiers.len() < required_verifiers {
        let ordinal = next_verifiers.len() + 1;
        next_verifiers.push(RawRecruitMember {
            roster_name: format!("verifier-{ordinal}"),
            role: RecruitedMemberRole::Verifier,
            model: String::new(),
            effect: String::new(),
            persona_skill_id: None,
            allow_subagents: false,
            brief: build_fallback_verifier_brief(plan_context),
        });
    }
    kept_workers.into_iter().chain(next_verifiers).collect()
}

fn synthesize_fallback_members(
    remaining_slots: usize,
    original_prompt: &str,
    coordinator_plan: &str,
) -> Vec<RawRecruitMember> {
    if remaining_slots == 0
        || (coordinator_plan.trim().is_empty() && original_prompt.trim().is_empty())
    {
        return Vec::new();
    }
    let include_verifier = remaining_slots >= 2;
    let max_worker_budget = if include_verifier {
        max_settling_authors_for_remaining_slots(remaining_slots)
    } else {
        1
    };
    let explicit_slices = count_explicit_worker_slices_in_prose(coordinator_plan)
        .max(count_explicit_worker_slices_in_prose(original_prompt));
    let worker_count = if explicit_slices >= 1 {
        explicit_slices.min(max_worker_budget)
    } else if remaining_slots == 1 {
        1
    } else {
        2.min(max_worker_budget)
    };

    let mut synthesized = Vec::new();
    for idx in 0..worker_count {
        synthesized.push(RawRecruitMember {
            roster_name: format!("worker-{}", idx + 1),
            role: RecruitedMemberRole::Worker,
            model: String::new(),
            effect: String::new(),
            persona_skill_id: None,
            allow_subagents: false,
            brief: build_fallback_worker_brief(
                idx,
                worker_count,
                original_prompt,
                coordinator_plan,
            ),
        });
    }
    if include_verifier {
        let verifier_count = required_verifier_quorum_for_authors(worker_count);
        for v in 0..verifier_count {
            synthesized.push(RawRecruitMember {
                roster_name: format!("verifier-{}", v + 1),
                role: RecruitedMemberRole::Verifier,
                model: String::new(),
                effect: String::new(),
                persona_skill_id: None,
                allow_subagents: false,
                brief: build_fallback_verifier_brief(coordinator_plan),
            });
        }
    }
    synthesized
}

fn materialize_recruited_members(
    catalog: &ModelCatalog,
    candidates: &[RawRecruitMember],
    break_monoculture: bool,
    params: &PlanAutonomousRecruitmentParams<'_>,
) -> Vec<RecruitedDagRunMemberSpec> {
    let mut used_names: BTreeSet<String> = BTreeSet::new();
    used_names.insert("coordinator".to_owned());
    for name in params.existing_roster_names {
        used_names.insert(name.to_ascii_lowercase());
    }

    let mut role_ordinals: BTreeMap<ModelAffinityRole, usize> = BTreeMap::new();
    let mut used_models_by_role: BTreeMap<ModelAffinityRole, BTreeSet<String>> = BTreeMap::new();
    let mut used_providers_by_role: BTreeMap<ModelAffinityRole, BTreeSet<CliEngine>> =
        BTreeMap::new();
    used_providers_by_role
        .entry(ModelAffinityRole::Coordinator)
        .or_default()
        .insert(params.coordinator_provider);
    used_providers_by_role
        .entry(ModelAffinityRole::Verifier)
        .or_default()
        .insert(params.coordinator_provider);

    let empty_models = BTreeSet::new();
    let empty_providers = BTreeSet::new();

    candidates
        .iter()
        .map(|entry| {
            let affinity_role = entry.role.affinity_role();
            let ordinal = {
                let count = role_ordinals.entry(affinity_role).or_insert(0);
                *count += 1;
                *count
            };
            let is_top_specialist = is_coordinator_top_specialist_for_role_in(
                catalog,
                params.coordinator_model_id,
                entry.role,
                params.excluded_models,
                params.available_providers,
            );
            let used_models = used_models_by_role
                .get(&affinity_role)
                .unwrap_or(&empty_models);
            let used_providers = used_providers_by_role
                .get(&affinity_role)
                .unwrap_or(&empty_providers);

            let resolved = resolve_recruited_member_model_in(
                catalog,
                &ResolveRecruitedMemberModelParams {
                    raw_model: &entry.model,
                    raw_effect: &entry.effect,
                    role: entry.role,
                    role_ordinal: ordinal,
                    ignore_cloned_coordinator_model: break_monoculture && !is_top_specialist,
                    task_lane: params.task_lane,
                    used_model_ids: used_models,
                    used_providers,
                    excluded_models: params.excluded_models,
                    available_providers: params.available_providers,
                    coordinator_model_id: params.coordinator_model_id,
                    coordinator_provider: params.coordinator_provider,
                    coordinator_effect: params.coordinator_effect,
                },
            );
            used_models_by_role
                .entry(affinity_role)
                .or_default()
                .insert(resolved.model_id.clone());
            used_providers_by_role
                .entry(affinity_role)
                .or_default()
                .insert(resolved.provider);

            RecruitedDagRunMemberSpec {
                roster_name: sanitize_roster_name(&entry.roster_name, entry.role, &mut used_names),
                role: entry.role,
                provider: resolved.provider,
                model_id: resolved.model_id,
                effect: resolved.effect,
                persona_skill_id: entry.persona_skill_id.clone(),
                allow_subagents: entry.allow_subagents
                    && entry.role != RecruitedMemberRole::Synthesizer,
                brief: entry.brief.clone(),
            }
        })
        .collect()
}

/// Parse `@coordinator`'s `dag-recruit` fence (with resilient prose fallback when allowed)
/// using one consistent [`ModelCatalog`] snapshot, enforcing slot caps, verifier quorum,
/// disjoint worker briefs, monoculture breaking, and non-excluded canonical specialist models.
#[must_use]
pub fn plan_autonomous_recruitment_in(
    catalog: &ModelCatalog,
    params: &PlanAutonomousRecruitmentParams<'_>,
) -> AutonomousRecruitmentPlan {
    let existing_count = params.existing_roster_names.len().max(1);
    let remaining_slots = params.max_members.saturating_sub(existing_count);
    let (parsed_members, clean_summary) = extract_dag_recruit_payload(params.coordinator_response);
    if remaining_slots == 0 {
        return AutonomousRecruitmentPlan {
            clean_summary,
            members: Vec::new(),
            used_fallback: false,
        };
    }

    let mut used_fallback = false;
    let raw_candidates = if let Some(parsed) = parsed_members {
        parsed
    } else if params.allow_fallback
        && !clean_summary.is_empty()
        && !contains_no_recruitment_needed(&clean_summary)
    {
        let fallback =
            synthesize_fallback_members(remaining_slots, params.original_prompt, &clean_summary);
        used_fallback = !fallback.is_empty();
        fallback
    } else {
        Vec::new()
    };

    if raw_candidates.is_empty() {
        return AutonomousRecruitmentPlan {
            clean_summary,
            members: Vec::new(),
            used_fallback: false,
        };
    }

    let clamped = clamp_members_to_remaining_slots(&raw_candidates, remaining_slots);
    let bounded = enforce_disjoint_worker_briefs(&clamped, &clean_summary);
    let with_verifier = if params.allow_fallback {
        ensure_verifier_when_required(bounded.clone(), remaining_slots, &clean_summary)
    } else {
        bounded.clone()
    };

    let member_models: Vec<&str> = bounded.iter().map(|m| m.model.as_str()).collect();
    let break_monoculture = is_coordinator_model_monoculture_in(
        catalog,
        &member_models,
        params.coordinator_model_id,
        params.excluded_models,
        params.available_providers,
    );

    AutonomousRecruitmentPlan {
        clean_summary,
        members: materialize_recruited_members(catalog, &with_verifier, break_monoculture, params),
        used_fallback,
    }
}

/// Parse `@coordinator`'s `dag-recruit` fence (with resilient prose fallback when allowed),
/// enforce slot caps, verifier quorum, disjoint worker briefs, monoculture breaking, and
/// non-excluded canonical specialist models.
#[must_use]
pub fn plan_autonomous_recruitment(
    params: &PlanAutonomousRecruitmentParams<'_>,
) -> AutonomousRecruitmentPlan {
    let catalog = active_model_catalog();
    plan_autonomous_recruitment_in(&catalog, params)
}

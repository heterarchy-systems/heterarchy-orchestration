//! Deterministic Mission Persona Charter resolution and bounded `SKILL.md` injection
//! for Organization / Team `DagRun` staffing turns.

use std::fs::File;
use std::io::Read;
use std::path::PathBuf;

use heterarchy_orchestration_runtime::TeamDagRunMemberCandidate;
use heterarchy_orchestration_sessions::ExecutionPreference;

const ENV_PERSONA_SKILLS_DIR: &str = "HETERARCHY_PERSONA_SKILLS_DIR";
const MAX_SKILL_ID_LEN: usize = 64;
const MAX_SKILL_FILE_READ_BYTES: u64 = 64 * 1024;
/// Bounded UTF-8 charter budget safely below single-chunk DAG-run event headroom (`7,500` B)
/// while preserving all four sections of the 14 canonical Korean quant persona charters (`<= 1,750` B).
pub(super) const MAX_PERSONA_CHARTER_BYTES: usize = 1_850;
const PERSONA_CHARTER_MARKER: &str = "[임무 페르소나 헌장 (Mission Persona:";

const ROLE_KEYWORD_MAP: &[(&[&str], &str)] = &[
    (
        &["거시경제", "거시 분석", "macro"],
        "persona-macro-economist",
    ),
    (
        &["미시경제", "미시 분석", "미시구조", "micro"],
        "persona-micro-economist",
    ),
    (
        &["전략 개발", "전략 설계", "strategy architect"],
        "persona-strategy-architect",
    ),
    (
        &["가설 검증", "반증", "hypothesis"],
        "persona-hypothesis-verifier",
    ),
    (&["백테스트", "backtest"], "persona-quant-backtester"),
    (
        &["파라미터", "강건성", "walk-forward", "robustness"],
        "persona-param-robustness",
    ),
    (&["모의투자", "페이퍼", "paper"], "persona-paper-trader"),
    (
        &["전략 심사", "언더라이터", "underwriter"],
        "persona-risk-underwriter",
    ),
    (
        &["자본 배분", "자본배분", "capital"],
        "persona-capital-allocator",
    ),
    (
        &["손실 통제", "손실통제", "스탑로스", "loss"],
        "persona-loss-controller",
    ),
    (
        &["실거래", "라이브 관제", "live operator"],
        "persona-live-operator",
    ),
    (
        &["주문 관리", "주문관리", "체결 관리", "order"],
        "persona-order-manager",
    ),
    (
        &["성과 분석", "성과분석", "귀인", "attribution"],
        "persona-perf-attribution",
    ),
    (&["ceo", "cio", "투자 총괄"], "persona-quant-ceo"),
];

/// Return `true` if `objective` already carries an injected Mission Persona Charter section.
#[must_use]
pub(crate) fn has_persona_charter(objective: &str) -> bool {
    objective.contains(PERSONA_CHARTER_MARKER)
}

/// Resolve and append the candidate's Mission Persona Charter to `base` when available.
#[must_use]
pub(super) fn append_persona_charter(
    base: String,
    candidate: &TeamDagRunMemberCandidate,
) -> String {
    append_persona_charter_in(base, candidate, &default_skill_roots())
}

fn append_persona_charter_in(
    base: String,
    candidate: &TeamDagRunMemberCandidate,
    roots: &[PathBuf],
) -> String {
    let Some((skill_id, body)) = resolve_and_load_charter_in(candidate, roots) else {
        return base;
    };
    format!("{base}\n\n{PERSONA_CHARTER_MARKER} {skill_id})]\n{body}")
}

fn is_valid_skill_id(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    (1..=MAX_SKILL_ID_LEN).contains(&bytes.len())
        && bytes
            .first()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

fn match_role_keyword(text: &str) -> Option<&'static str> {
    let lowered = text.to_lowercase();
    for &(keywords, skill_id) in ROLE_KEYWORD_MAP {
        if keywords.iter().any(|kw| lowered.contains(kw)) {
            return Some(skill_id);
        }
    }
    None
}

fn resolve_persona_skill_id(candidate: &TeamDagRunMemberCandidate) -> Option<String> {
    let exec_caps = candidate
        .execution_preference
        .as_ref()
        .map(ExecutionPreference::capabilities)
        .unwrap_or_default();
    for cap in exec_caps.iter().chain(candidate.base_capabilities.iter()) {
        if let Some(raw_id) = cap.trim().strip_prefix("persona:") {
            return is_valid_skill_id(raw_id).then(|| raw_id.to_owned());
        }
    }
    for label in [
        candidate.team_role.as_deref(),
        candidate.profile_name.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if let Some(skill_id) = match_role_keyword(label) {
            return Some(skill_id.to_owned());
        }
    }
    None
}

fn default_skill_roots() -> Vec<PathBuf> {
    if let Some(explicit) = std::env::var_os(ENV_PERSONA_SKILLS_DIR)
        && !explicit.is_empty()
        && explicit.to_str().is_none_or(|s| !s.trim().is_empty())
    {
        return vec![PathBuf::from(explicit)];
    }
    let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty()) else {
        return Vec::new();
    };
    let home = PathBuf::from(home);
    vec![
        home.join(".agents/skills"),
        home.join(".gemini/config/skills"),
        home.join(".claude/skills"),
        home.join(".codex/skills"),
    ]
}

fn load_skill_markdown(roots: &[PathBuf], skill_id: &str) -> Option<String> {
    if !is_valid_skill_id(skill_id) {
        return None;
    }
    for root in roots {
        let path = root.join(skill_id).join("SKILL.md");
        let Ok(file) = File::open(&path) else {
            continue;
        };
        let mut buf = Vec::new();
        if file
            .take(MAX_SKILL_FILE_READ_BYTES)
            .read_to_end(&mut buf)
            .is_ok()
            && let Ok(raw) = String::from_utf8(buf)
        {
            return Some(raw);
        }
    }
    None
}

fn strip_yaml_frontmatter(raw: &str) -> &str {
    let text = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let Some(rest) = text
        .strip_prefix("---\n")
        .or_else(|| text.strip_prefix("---\r\n"))
    else {
        return text;
    };
    let mut offset = 0usize;
    for line in rest.split_inclusive('\n') {
        offset += line.len();
        if line.trim_end_matches(['\r', '\n']) == "---" {
            return &rest[offset..];
        }
    }
    text
}

fn clamp_charter_body(body: &str, max_bytes: usize) -> String {
    const SUFFIX: &str = "…";
    let trimmed = body.trim();
    if trimmed.len() <= max_bytes {
        return trimmed.to_owned();
    }
    let budget = max_bytes.saturating_sub(SUFFIX.len());
    let mut end = budget.min(trimmed.len());
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    if let Some(nl) = trimmed[..end].rfind('\n')
        && nl >= end / 2
    {
        end = nl;
    }
    format!("{}{SUFFIX}", trimmed[..end].trim_end())
}

fn resolve_and_load_charter_in(
    candidate: &TeamDagRunMemberCandidate,
    roots: &[PathBuf],
) -> Option<(String, String)> {
    let skill_id = resolve_persona_skill_id(candidate)?;
    let raw = load_skill_markdown(roots, &skill_id)?;
    let stripped = strip_yaml_frontmatter(&raw).trim();
    if stripped.is_empty() {
        return None;
    }
    Some((
        skill_id,
        clamp_charter_body(stripped, MAX_PERSONA_CHARTER_BYTES),
    ))
}

#[cfg(test)]
mod tests;

//! Deterministic Mission Persona Charter resolution, dynamic installed-skill
//! discovery, and bounded `SKILL.md` injection for `DagRun` staffing turns.
//!
//! Resolution is strictly explicit (bound `persona_skill_id` or legacy
//! `persona:<skill-id>` capability tag) with zero domain-keyword heuristics.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::Read;
use std::path::PathBuf;

use heterarchy_orchestration_runtime::TeamDagRunMemberCandidate;
use heterarchy_orchestration_sessions::{ExecutionPreference, is_valid_persona_skill_id};

const ENV_PERSONA_SKILLS_DIR: &str = "HETERARCHY_PERSONA_SKILLS_DIR";
const MAX_SKILL_FILE_READ_BYTES: u64 = 64 * 1024;
const PERSONA_SKILL_PREFIX: &str = "persona-";
const MAX_DISCOVERED_PERSONA_SKILLS: usize = 32;
const MAX_DISCOVERED_DESCRIPTION_CHARS: usize = 120;
/// Bounded UTF-8 charter budget safely below single-chunk DAG-run event headroom (`7,500` B).
pub(super) const MAX_PERSONA_CHARTER_BYTES: usize = 1_850;
const PERSONA_CHARTER_MARKER: &str = "[임무 페르소나 헌장 (Mission Persona:";
const AVAILABLE_PERSONA_SKILLS_HEADER: &str =
    "Available Persona Skills (optional members[].personaSkillId):";

/// Return `true` if `objective` already carries an injected Mission Persona Charter section.
#[must_use]
pub(crate) fn has_persona_charter(objective: &str) -> bool {
    objective.contains(PERSONA_CHARTER_MARKER)
}

/// Resolve and append the candidate's explicit Mission Persona Charter to `base` when available.
#[must_use]
pub(super) fn append_persona_charter(
    base: String,
    candidate: &TeamDagRunMemberCandidate,
) -> String {
    append_persona_charter_in(base, candidate, &default_skill_roots())
}

/// Append the Mission Persona Charter for an explicit `skill_id` to `base` when installed on disk.
#[must_use]
pub(crate) fn append_persona_charter_by_id(base: String, skill_id: &str) -> String {
    append_persona_charter_by_id_in(base, skill_id, &default_skill_roots())
}

pub(super) fn append_persona_charter_by_id_in(
    base: String,
    skill_id: &str,
    roots: &[PathBuf],
) -> String {
    if has_persona_charter(&base) {
        return base;
    }
    let Some((resolved_id, body)) = load_charter_by_id_in(skill_id, roots) else {
        return base;
    };
    format!("{base}\n\n{PERSONA_CHARTER_MARKER} {resolved_id})]\n{body}")
}

fn append_persona_charter_in(
    base: String,
    candidate: &TeamDagRunMemberCandidate,
    roots: &[PathBuf],
) -> String {
    let Some(skill_id) = resolve_persona_skill_id(candidate) else {
        return base;
    };
    append_persona_charter_by_id_in(base, &skill_id, roots)
}

/// Dynamically scan `roots` for installed `<skill-id>/SKILL.md` directories whose
/// ID starts with `persona-`, returning deduplicated, sorted `(skill_id, description)`
/// pairs capped at 32 items with single-line descriptions clamped to `<= 120` chars.
#[must_use]
pub(crate) fn discover_installed_persona_skills(roots: &[PathBuf]) -> Vec<(String, String)> {
    let mut discovered: BTreeMap<String, String> = BTreeMap::new();
    for root in roots {
        let Ok(entries) = fs::read_dir(root) else {
            continue;
        };
        for entry in entries.flatten() {
            let file_name = entry.file_name();
            let Some(skill_id) = file_name.to_str() else {
                continue;
            };
            if !skill_id.starts_with(PERSONA_SKILL_PREFIX)
                || !is_valid_persona_skill_id(skill_id)
                || discovered.contains_key(skill_id)
            {
                continue;
            }
            let skill_path = entry.path().join("SKILL.md");
            let Some(raw) = read_bounded_utf8_file(&skill_path) else {
                continue;
            };
            let description = extract_frontmatter_description(&raw)
                .map(|text| clamp_single_line_chars(&text, MAX_DISCOVERED_DESCRIPTION_CHARS))
                .unwrap_or_default();
            discovered.insert(skill_id.to_owned(), description);
        }
    }
    discovered
        .into_iter()
        .take(MAX_DISCOVERED_PERSONA_SKILLS)
        .collect()
}

/// Dynamically discover installed `persona-*` skills across the default skill roots.
#[must_use]
pub(crate) fn discover_default_installed_persona_skills() -> Vec<(String, String)> {
    discover_installed_persona_skills(&default_skill_roots())
}

/// Append a compact catalog of discovered installed `persona-*` skills to a
/// Coordinator prompt when `skills` is non-empty.
#[must_use]
pub(crate) fn append_available_persona_skills_catalog(
    base: String,
    skills: &[(String, String)],
) -> String {
    if skills.is_empty() || base.contains(AVAILABLE_PERSONA_SKILLS_HEADER) {
        return base;
    }
    let mut out = String::with_capacity(base.len() + skills.len().saturating_mul(96) + 96);
    out.push_str(&base);
    out.push_str("\n\n");
    out.push_str(AVAILABLE_PERSONA_SKILLS_HEADER);
    for (skill_id, description) in skills {
        out.push('\n');
        if description.is_empty() {
            let _ = write!(out, "- {skill_id}");
        } else {
            let _ = write!(out, "- {skill_id}: {description}");
        }
    }
    out
}

fn resolve_persona_skill_id(candidate: &TeamDagRunMemberCandidate) -> Option<String> {
    if let Some(raw_id) = candidate.persona_skill_id.as_deref() {
        let trimmed = raw_id.trim();
        if !trimmed.is_empty() {
            return is_valid_persona_skill_id(trimmed).then(|| trimmed.to_owned());
        }
    }
    let exec_caps = candidate
        .execution_preference
        .as_ref()
        .map(ExecutionPreference::capabilities)
        .unwrap_or_default();
    for cap in exec_caps.iter().chain(candidate.base_capabilities.iter()) {
        if let Some(raw_id) = cap.trim().strip_prefix("persona:") {
            return is_valid_persona_skill_id(raw_id).then(|| raw_id.to_owned());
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

fn read_bounded_utf8_file(path: &std::path::Path) -> Option<String> {
    let file = File::open(path).ok()?;
    let mut buf = Vec::new();
    file.take(MAX_SKILL_FILE_READ_BYTES)
        .read_to_end(&mut buf)
        .ok()?;
    String::from_utf8(buf).ok()
}

fn load_skill_markdown(roots: &[PathBuf], skill_id: &str) -> Option<String> {
    if !is_valid_persona_skill_id(skill_id) {
        return None;
    }
    for root in roots {
        let path = root.join(skill_id).join("SKILL.md");
        if let Some(raw) = read_bounded_utf8_file(&path) {
            return Some(raw);
        }
    }
    None
}

fn extract_yaml_frontmatter(raw: &str) -> Option<&str> {
    let text = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let rest = text
        .strip_prefix("---\n")
        .or_else(|| text.strip_prefix("---\r\n"))?;
    let mut offset = 0usize;
    for line in rest.split_inclusive('\n') {
        if line.trim_end_matches(['\r', '\n']) == "---" {
            return Some(&rest[..offset]);
        }
        offset += line.len();
    }
    None
}

fn extract_frontmatter_description(raw: &str) -> Option<String> {
    let frontmatter = extract_yaml_frontmatter(raw)?;
    let mut lines = frontmatter.lines();
    while let Some(line) = lines.next() {
        let trimmed_end = line.trim_end_matches('\r');
        let Some(rest) = trimmed_end.strip_prefix("description:") else {
            continue;
        };
        let value = rest.trim();
        if matches!(value, ">" | "|-" | ">-" | "|") {
            let mut collected = Vec::new();
            for next in lines.by_ref() {
                let next_line = next.trim_end_matches('\r');
                if !next_line.is_empty() && !next_line.starts_with([' ', '\t']) {
                    break;
                }
                let piece = next_line.trim();
                if !piece.is_empty() {
                    collected.push(piece);
                }
            }
            let joined = collected.join(" ");
            return (!joined.is_empty()).then_some(joined);
        }
        let unquoted = unquote_yaml_scalar(value);
        return (!unquoted.is_empty()).then_some(unquoted);
    }
    None
}

fn unquote_yaml_scalar(raw: &str) -> String {
    if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        raw[1..raw.len() - 1]
            .replace("\\\"", "\"")
            .replace("\\\\", "\\")
            .trim()
            .to_owned()
    } else if raw.len() >= 2 && raw.starts_with('\'') && raw.ends_with('\'') {
        raw[1..raw.len() - 1].replace("''", "'").trim().to_owned()
    } else {
        raw.trim().to_owned()
    }
}

fn clamp_single_line_chars(text: &str, max_chars: usize) -> String {
    let compact: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = compact.chars();
    let keep = max_chars.saturating_sub(1);
    let prefix: String = chars.by_ref().take(keep).collect();
    if let Some(last) = chars.next() {
        if chars.next().is_some() {
            format!("{prefix}…")
        } else {
            format!("{prefix}{last}")
        }
    } else {
        prefix
    }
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

fn load_charter_by_id_in(skill_id: &str, roots: &[PathBuf]) -> Option<(String, String)> {
    let raw = load_skill_markdown(roots, skill_id)?;
    let stripped = strip_yaml_frontmatter(&raw).trim();
    if stripped.is_empty() {
        return None;
    }
    Some((
        skill_id.to_owned(),
        clamp_charter_body(stripped, MAX_PERSONA_CHARTER_BYTES),
    ))
}

#[cfg(test)]
mod tests;

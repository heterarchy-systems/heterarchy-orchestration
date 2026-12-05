//! Deterministic, idempotent Swarm launch prompt envelope unwrapping and
//! excluded-model policy prescription sanitization.
//!
//! Unwraps balanced JSON plan handoff envelopes (`planPrompt` / `plan_prompt` /
//! `markdownBody`), strips CLI directive lines (`::directive{...}`) and rewrites
//! excluded-model prescriptions **only outside fenced code blocks**, and safely
//! unescapes double-escaped literal `\n` markdown envelopes.

use std::collections::BTreeSet;

use heterarchy_orchestration_sessions::CliEngine;

use super::model_catalog::{
    BenchmarkModelSpec, ModelCatalog, PickBestAllowedModelParams, RecruitedMemberRole,
    active_model_catalog, canonicalize_benchmark_model_id_in, is_excluded_benchmark_model_id_in,
    pick_best_allowed_model_for_role_in,
};

/// Idempotency marker prepended once when excluded-model prescriptions are rewritten.
pub const MODEL_POLICY_OVERRIDE_MARKER: &str = "[MODEL POLICY OVERRIDE]";

/// Resolved allowed role model labels substituted when rewriting excluded-model prescriptions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveModelPolicyLabels {
    pub coordinator: String,
    pub worker: String,
    pub verifier: String,
}

/// Output of balanced JSON plan envelope unwrapping and directive/newline normalization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnwrappedSwarmPrompt {
    pub prompt: String,
    pub plan_title: Option<String>,
    pub unwrapped_from_envelope: bool,
}

/// Combined result of prompt unwrapping and excluded-model policy sanitization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SanitizedSwarmPrompt {
    pub prompt: String,
    pub plan_title: Option<String>,
    pub unwrapped_from_envelope: bool,
    pub replaced_prescriptions: usize,
}

/// Parameters for resolving [`ActiveModelPolicyLabels`] from the active coordinator and
/// optional pre-resolved manual worker/verifier roster models.
#[derive(Debug, Clone, Copy)]
pub struct ResolveModelPolicyLabelsParams<'a> {
    pub coordinator_provider: CliEngine,
    pub coordinator_model_id: &'a str,
    pub coordinator_effect: &'a str,
    pub explicit_worker_model_id: Option<&'a str>,
    pub explicit_verifier_model_id: Option<&'a str>,
    pub excluded_models: &'a [String],
    pub available_providers: &'a BTreeSet<CliEngine>,
}

/// Resolve canonical allowed role labels (`coordinator`, `worker`, `verifier`) for prompt
/// policy rewriting using one consistent [`ModelCatalog`] snapshot.
#[must_use]
pub fn resolve_active_model_policy_labels_in(
    catalog: &ModelCatalog,
    params: &ResolveModelPolicyLabelsParams<'_>,
) -> ActiveModelPolicyLabels {
    let coord_canonical = canonicalize_benchmark_model_id_in(
        catalog,
        params.coordinator_model_id,
        Some(params.coordinator_provider),
    );
    let trimmed_effect = params.coordinator_effect.trim();
    let coordinator = if trimmed_effect.is_empty() {
        coord_canonical.clone()
    } else {
        format!("{coord_canonical}/{trimmed_effect}")
    };

    let mut used_models = BTreeSet::from([coord_canonical.clone()]);
    let mut used_providers = BTreeSet::from([params.coordinator_provider]);

    let worker = params
        .explicit_worker_model_id
        .map(str::trim)
        .filter(|id| {
            !id.is_empty()
                && !is_excluded_benchmark_model_id_in(catalog, id, params.excluded_models)
        })
        .map_or_else(
            || {
                let picked = pick_best_allowed_model_for_role_in(
                    catalog,
                    &PickBestAllowedModelParams {
                        role: RecruitedMemberRole::Worker,
                        role_ordinal: 1,
                        used_model_ids: &used_models,
                        used_providers: &used_providers,
                        excluded_models: params.excluded_models,
                        available_providers: params.available_providers,
                        coordinator_model_id: &coord_canonical,
                        coordinator_provider: params.coordinator_provider,
                        coordinator_effect: trimmed_effect,
                    },
                );
                used_models.insert(picked.model_id.clone());
                used_providers.insert(picked.provider);
                picked.model_id
            },
            |id| canonicalize_benchmark_model_id_in(catalog, id, None),
        );

    let verifier = params
        .explicit_verifier_model_id
        .map(str::trim)
        .filter(|id| {
            !id.is_empty()
                && !is_excluded_benchmark_model_id_in(catalog, id, params.excluded_models)
        })
        .map_or_else(
            || {
                let picked = pick_best_allowed_model_for_role_in(
                    catalog,
                    &PickBestAllowedModelParams {
                        role: RecruitedMemberRole::Verifier,
                        role_ordinal: 1,
                        used_model_ids: &used_models,
                        used_providers: &used_providers,
                        excluded_models: params.excluded_models,
                        available_providers: params.available_providers,
                        coordinator_model_id: &coord_canonical,
                        coordinator_provider: params.coordinator_provider,
                        coordinator_effect: trimmed_effect,
                    },
                );
                picked.model_id
            },
            |id| canonicalize_benchmark_model_id_in(catalog, id, None),
        );

    ActiveModelPolicyLabels {
        coordinator,
        worker,
        verifier,
    }
}

/// Resolve canonical allowed role labels (`coordinator`, `worker`, `verifier`) for prompt
/// policy rewriting using the catalog's `pick_best_allowed_model_for_role` authority.
#[must_use]
pub fn resolve_active_model_policy_labels(
    params: &ResolveModelPolicyLabelsParams<'_>,
) -> ActiveModelPolicyLabels {
    let catalog = active_model_catalog();
    resolve_active_model_policy_labels_in(&catalog, params)
}

fn detect_fence_line(line: &str) -> Option<(char, usize, bool)> {
    let trimmed = line.trim_start();
    let first = trimmed.chars().next()?;
    if first != '`' && first != '~' {
        return None;
    }
    let count = trimmed.chars().take_while(|&ch| ch == first).count();
    if count < 3 {
        return None;
    }
    let rest = &trimmed[count..];
    let is_pure_closing = rest.trim().is_empty();
    if first == '`' && !is_pure_closing && rest.contains('`') {
        return None;
    }
    Some((first, count, is_pure_closing))
}

fn is_cli_directive_line(line: &str) -> bool {
    let trimmed = line.trim();
    let Some(after_colons) = trimmed.strip_prefix("::") else {
        return false;
    };
    if !after_colons.ends_with('}') {
        return false;
    }
    let Some(brace_pos) = after_colons.find('{') else {
        return false;
    };
    let name = &after_colons[..brace_pos];
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Strip CLI directive lines matching `^::[a-zA-Z0-9_-]+\{.*\}$` only outside fenced code blocks.
#[must_use]
pub fn strip_cli_directive_lines_outside_fences(raw: &str) -> String {
    let normalized = raw.replace("\r\n", "\n");
    let mut active_fence: Option<(char, usize)> = None;
    let mut kept = Vec::new();

    for line in normalized.split('\n') {
        if let Some((f_ch, f_len)) = active_fence {
            if let Some((ch, count, true)) = detect_fence_line(line)
                && ch == f_ch
                && count >= f_len
            {
                active_fence = None;
            }
            kept.push(line);
            continue;
        }
        if let Some((ch, count, _)) = detect_fence_line(line) {
            active_fence = Some((ch, count));
            kept.push(line);
            continue;
        }
        if is_cli_directive_line(line) {
            continue;
        }
        kept.push(line);
    }

    kept.join("\n").trim().to_owned()
}

fn is_markdown_structure_prefix(input: &str) -> bool {
    let trimmed = input.trim_start_matches([' ', '\t']);
    if trimmed.starts_with("- ")
        || trimmed.starts_with("* ")
        || trimmed.starts_with("+ ")
        || trimmed.starts_with("> ")
        || trimmed.starts_with("```")
    {
        return true;
    }
    let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
    if (1..=6).contains(&hashes) && trimmed.as_bytes().get(hashes) == Some(&b' ') {
        return true;
    }
    let digits = trimmed.bytes().take_while(u8::is_ascii_digit).count();
    if digits > 0
        && trimmed.as_bytes().get(digits) == Some(&b'.')
        && trimmed.as_bytes().get(digits + 1) == Some(&b' ')
    {
        return true;
    }
    false
}

fn looks_like_escaped_markdown_structure(normalized: &str) -> bool {
    if is_markdown_structure_prefix(normalized) {
        return true;
    }
    let mut offset = 0usize;
    while let Some(rel) = normalized[offset..].find("\\n") {
        let after = offset + rel + 2;
        if is_markdown_structure_prefix(&normalized[after..]) {
            return true;
        }
        offset = after;
    }
    false
}

/// Safely unescape double-escaped literal `\n` / `\r\n` / `\t` / `\"` markdown envelopes while
/// leaving genuine multi-line Markdown containing code examples (e.g. `` `\n` ``) untouched.
#[must_use]
pub fn unescape_double_escaped_markdown(raw: &str) -> String {
    if !raw.contains("\\n") {
        return raw.to_owned();
    }
    let normalized = raw.replace("\r\n", "\n");
    if normalized.contains("\n```") {
        return raw.to_owned();
    }
    let real_newlines = normalized.bytes().filter(|&b| b == b'\n').count();
    let literal_newlines = normalized.matches("\\n").count();
    let should_unescape = (real_newlines == 0
        && (literal_newlines >= 2
            || (literal_newlines == 1 && looks_like_escaped_markdown_structure(&normalized))))
        || (literal_newlines >= 3 && literal_newlines > real_newlines.saturating_mul(2));
    if !should_unescape {
        return raw.to_owned();
    }

    let mut out = String::with_capacity(normalized.len());
    let mut cursor = 0usize;
    while let Some(rel) = normalized[cursor..].find('\\') {
        let idx = cursor + rel;
        out.push_str(&normalized[cursor..idx]);
        let rest = &normalized[idx..];
        if rest.starts_with("\\r\\n") {
            out.push('\n');
            cursor = idx + 4;
        } else if rest.starts_with("\\n") {
            out.push('\n');
            cursor = idx + 2;
        } else if rest.starts_with("\\t") {
            out.push('\t');
            cursor = idx + 2;
        } else if rest.starts_with("\\\"") {
            out.push('"');
            cursor = idx + 2;
        } else {
            out.push('\\');
            cursor = idx + 1;
        }
    }
    out.push_str(&normalized[cursor..]);
    out
}

fn finalize_extracted_markdown(raw: &str) -> String {
    let first_clean = strip_cli_directive_lines_outside_fences(raw);
    let unescaped = unescape_double_escaped_markdown(&first_clean);
    strip_cli_directive_lines_outside_fences(&unescaped)
}

fn looks_like_plan_envelope_json(text: &str) -> bool {
    text.contains("\"planPrompt\"")
        || text.contains("\"plan_prompt\"")
        || text.contains("\"markdownBody\"")
}

/// If `text` consists solely of an optional non-heading preamble followed by a single fenced
/// JSON block (with nothing non-whitespace after the closing fence), return the inner block.
fn extract_single_trailing_json_fence(text: &str) -> Option<String> {
    let normalized = text.replace("\r\n", "\n");
    let lines: Vec<&str> = normalized.split('\n').collect();
    let mut open_idx: Option<(usize, char, usize)> = None;
    let mut close_idx: Option<usize> = None;

    for (idx, line) in lines.iter().enumerate() {
        if let Some((_, f_ch, f_len)) = open_idx {
            if let Some((ch, count, true)) = detect_fence_line(line)
                && ch == f_ch
                && count >= f_len
            {
                close_idx = Some(idx);
                break;
            }
        } else if let Some((ch, count, _)) = detect_fence_line(line) {
            let trimmed = line.trim_start();
            let info = trimmed[count..].trim();
            if info.is_empty() || info.eq_ignore_ascii_case("json") {
                open_idx = Some((idx, ch, count));
            } else {
                return None;
            }
        } else if line.trim_start().starts_with('#') {
            return None;
        }
    }

    let (open, _, _) = open_idx?;
    let close = close_idx?;
    if lines[close + 1..]
        .iter()
        .any(|line| !line.trim().is_empty())
    {
        return None;
    }
    Some(lines[open + 1..close].join("\n"))
}

/// Collect balanced `{ ... }` JSON objects appearing outside fenced code blocks.
fn extract_balanced_json_objects_outside_fences(
    raw: &str,
) -> Vec<serde_json::Map<String, serde_json::Value>> {
    let normalized = raw.replace("\r\n", "\n");
    let mut active_fence: Option<(char, usize)> = None;
    let mut prose = String::with_capacity(normalized.len());
    for line in normalized.split('\n') {
        if let Some((f_ch, f_len)) = active_fence {
            if let Some((ch, count, true)) = detect_fence_line(line)
                && ch == f_ch
                && count >= f_len
            {
                active_fence = None;
            }
            prose.push('\n');
            continue;
        }
        if let Some((ch, count, _)) = detect_fence_line(line) {
            active_fence = Some((ch, count));
            prose.push('\n');
            continue;
        }
        prose.push_str(line);
        prose.push('\n');
    }
    extract_balanced_json_objects(&prose)
}

fn extract_balanced_json_objects(raw: &str) -> Vec<serde_json::Map<String, serde_json::Value>> {
    let mut results = Vec::new();
    let bytes = raw.as_bytes();
    let mut start = 0usize;

    while start < bytes.len() {
        if bytes[start] != b'{' {
            start += 1;
            continue;
        }
        let mut depth = 0usize;
        let mut in_string = false;
        let mut escaped = false;
        let mut end = None;

        for (offset, ch) in raw[start..].char_indices() {
            if in_string {
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    in_string = false;
                }
                continue;
            }
            match ch {
                '"' => in_string = true,
                '{' => depth += 1,
                '}' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        end = Some(start + offset);
                        break;
                    }
                }
                _ => {}
            }
        }

        if let Some(end_idx) = end {
            let candidate = &raw[start..=end_idx];
            if let Ok(serde_json::Value::Object(map)) =
                serde_json::from_str::<serde_json::Value>(candidate)
            {
                results.push(map);
                start = end_idx + 1;
                continue;
            }
        }
        start += 1;
    }

    results
}

fn read_non_empty_json_string(
    map: &serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Option<String> {
    map.get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn unwrap_plan_prompt_once(raw: &str) -> UnwrappedSwarmPrompt {
    let pre_cleaned = strip_cli_directive_lines_outside_fences(raw);
    let mut objects = extract_balanced_json_objects_outside_fences(&pre_cleaned);
    if objects.is_empty()
        && let Some(fenced_json) = extract_single_trailing_json_fence(&pre_cleaned)
    {
        objects = extract_balanced_json_objects(&fenced_json);
    }

    for map in objects.into_iter().rev() {
        let extracted_prompt = read_non_empty_json_string(&map, "planPrompt")
            .or_else(|| read_non_empty_json_string(&map, "plan_prompt"))
            .or_else(|| read_non_empty_json_string(&map, "markdownBody"));
        if let Some(prompt_body) = extracted_prompt {
            let plan_title = read_non_empty_json_string(&map, "planTitle")
                .or_else(|| read_non_empty_json_string(&map, "plan_title"))
                .or_else(|| read_non_empty_json_string(&map, "title"));
            return UnwrappedSwarmPrompt {
                prompt: finalize_extracted_markdown(&prompt_body),
                plan_title,
                unwrapped_from_envelope: true,
            };
        }
    }

    UnwrappedSwarmPrompt {
        prompt: finalize_extracted_markdown(raw),
        plan_title: None,
        unwrapped_from_envelope: false,
    }
}

/// Unwrap balanced JSON plan envelopes (`planPrompt` / `plan_prompt` / `markdownBody`), strip
/// CLI directive lines outside fenced code blocks, and unescape double-escaped markdown.
#[must_use]
pub fn unwrap_swarm_plan_prompt(raw: &str) -> UnwrappedSwarmPrompt {
    let first = unwrap_plan_prompt_once(raw);
    if first.unwrapped_from_envelope && looks_like_plan_envelope_json(&first.prompt) {
        let second = unwrap_plan_prompt_once(&first.prompt);
        if second.unwrapped_from_envelope {
            return UnwrappedSwarmPrompt {
                prompt: second.prompt,
                plan_title: second.plan_title.or(first.plan_title),
                unwrapped_from_envelope: true,
            };
        }
    }
    first
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelFamily {
    Gpt,
    Gemini,
    Claude,
}

fn is_family_excluded(
    catalog: &ModelCatalog,
    family: ModelFamily,
    excluded_models: &[String],
) -> bool {
    let (family_token, family_prefix) = match family {
        ModelFamily::Gpt => ("gpt", "gpt-"),
        ModelFamily::Gemini => ("gemini", "gemini-"),
        ModelFamily::Claude => ("claude", "claude-"),
    };
    if is_excluded_benchmark_model_id_in(catalog, family_token, excluded_models) {
        return true;
    }
    let mut found_in_family = false;
    for spec in &catalog.models {
        let lower = spec.id.to_ascii_lowercase();
        let stripped = lower
            .strip_prefix("agy/")
            .or_else(|| lower.strip_prefix("claude/"))
            .unwrap_or(&lower);
        if stripped.starts_with(family_prefix) {
            found_in_family = true;
            if !is_excluded_benchmark_model_id_in(catalog, &spec.id, excluded_models) {
                return false;
            }
        }
    }
    found_in_family
}

const fn is_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn starts_with_ci(haystack: &str, prefix: &str) -> bool {
    haystack.len() >= prefix.len()
        && haystack.is_char_boundary(prefix.len())
        && haystack[..prefix.len()].eq_ignore_ascii_case(prefix)
}

fn consume_optional_effect_suffix(rest: &str) -> usize {
    let bytes = rest.as_bytes();
    if bytes.first() != Some(&b'/') {
        return 0;
    }
    let mut end = 1usize;
    while end < bytes.len() && bytes[end].is_ascii_alphabetic() {
        end += 1;
    }
    if end > 1 { end } else { 0 }
}

fn consume_optional_hyphen_word(rest: &str) -> usize {
    let bytes = rest.as_bytes();
    if bytes.first() != Some(&b'-') {
        return 0;
    }
    let mut end = 1usize;
    while end < bytes.len() && bytes[end].is_ascii_alphabetic() {
        end += 1;
    }
    if end > 1 { end } else { 0 }
}

fn consume_optional_minor_version(rest: &str) -> usize {
    let bytes = rest.as_bytes();
    if bytes.first() != Some(&b'.') {
        return 0;
    }
    let mut end = 1usize;
    while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
    }
    if end > 1 { end } else { 0 }
}

fn match_gpt6_role_token(rest: &str, wrapper: &str, suffix: &str) -> Option<usize> {
    let bytes = rest.as_bytes();
    let mut cursor = 0usize;
    let mut has_open_paren = false;
    if starts_with_ci(rest, wrapper) {
        let mut probe = wrapper.len();
        while probe < bytes.len() && bytes[probe].is_ascii_whitespace() {
            probe += 1;
        }
        if bytes.get(probe) == Some(&b'(') {
            probe += 1;
            while probe < bytes.len() && bytes[probe].is_ascii_whitespace() {
                probe += 1;
            }
            cursor = probe;
            has_open_paren = true;
        }
    }

    if !starts_with_ci(&rest[cursor..], "gpt-6") {
        return None;
    }
    cursor += "gpt-6".len();
    cursor += consume_optional_minor_version(&rest[cursor..]);
    if !starts_with_ci(&rest[cursor..], suffix) {
        return None;
    }
    cursor += suffix.len();
    cursor += consume_optional_effect_suffix(&rest[cursor..]);

    if has_open_paren {
        let mut close = cursor;
        while close < bytes.len() && bytes[close].is_ascii_whitespace() {
            close += 1;
        }
        if bytes.get(close) == Some(&b')') {
            return Some(close + 1);
        }
        return None;
    }
    let right_ok = bytes.get(cursor).is_none_or(|&b| !is_word_byte(b));
    right_ok.then_some(cursor)
}

fn match_gpt5_token(rest: &str) -> Option<usize> {
    if !starts_with_ci(rest, "gpt-5") {
        return None;
    }
    let bytes = rest.as_bytes();
    let mut cursor = "gpt-5".len();
    cursor += consume_optional_minor_version(&rest[cursor..]);
    if bytes.get(cursor) == Some(&b'-') {
        let mut seg = cursor + 1;
        while seg < bytes.len() && bytes[seg].is_ascii_alphanumeric() {
            seg += 1;
        }
        if seg > cursor + 1 {
            cursor = seg;
        }
    }
    cursor += consume_optional_effect_suffix(&rest[cursor..]);
    let right_ok = bytes.get(cursor).is_none_or(|&b| !is_word_byte(b));
    right_ok.then_some(cursor)
}

fn match_named_tier_slash_effect(rest: &str, name: &str) -> Option<usize> {
    if !rest.starts_with(name) {
        return None;
    }
    let after_name = &rest[name.len()..];
    let after_slash = after_name.strip_prefix('/')?;
    for tier in ["xhigh", "medium", "ultra", "high", "low", "max"] {
        if let Some(tail) = after_slash.strip_prefix(tier) {
            let right_ok = tail.as_bytes().first().is_none_or(|&b| !is_word_byte(b));
            if right_ok {
                return Some(name.len() + 1 + tier.len());
            }
        }
    }
    None
}

fn match_gemini_family_token(rest: &str) -> Option<(usize, bool)> {
    let bytes = rest.as_bytes();
    if starts_with_ci(rest, "gemini-4-") {
        let after = &rest["gemini-4-".len()..];
        for variant in ["hydrogen", "carbon", "argon", "neon"] {
            if starts_with_ci(after, variant) {
                let mut cursor = "gemini-4-".len() + variant.len();
                cursor += consume_optional_hyphen_word(&rest[cursor..]);
                cursor += consume_optional_effect_suffix(&rest[cursor..]);
                if bytes.get(cursor).is_none_or(|&b| !is_word_byte(b)) {
                    return Some((cursor, true));
                }
            }
        }
    }
    if starts_with_ci(rest, "gemini-3.8-flash") || starts_with_ci(rest, "gemini-3-8-flash") {
        let mut cursor = "gemini-3.8-flash".len();
        cursor += consume_optional_hyphen_word(&rest[cursor..]);
        cursor += consume_optional_effect_suffix(&rest[cursor..]);
        if bytes.get(cursor).is_none_or(|&b| !is_word_byte(b)) {
            return Some((cursor, false));
        }
    }
    None
}

fn match_claude_family_token(rest: &str) -> Option<(usize, bool)> {
    let bytes = rest.as_bytes();
    let prefix_len = if starts_with_ci(rest, "agy/") { 4 } else { 0 };
    let after_prefix = &rest[prefix_len..];
    if !starts_with_ci(after_prefix, "claude-") {
        return None;
    }
    let after_claude = &after_prefix["claude-".len()..];
    for (variant, is_coord) in [
        ("fable-5-2", true),
        ("opus-5-5", true),
        ("sonnet-5-5", false),
        ("haiku-5-5", false),
    ] {
        if starts_with_ci(after_claude, variant) {
            let mut cursor = prefix_len + "claude-".len() + variant.len();
            cursor += consume_optional_hyphen_word(&rest[cursor..]);
            cursor += consume_optional_effect_suffix(&rest[cursor..]);
            if bytes.get(cursor).is_none_or(|&b| !is_word_byte(b)) {
                return Some((cursor, is_coord));
            }
        }
    }
    None
}

fn replacement_for_spec<'a>(
    spec: &BenchmarkModelSpec,
    labels: &'a ActiveModelPolicyLabels,
) -> &'a str {
    if spec.role_affinity.coordinator > spec.role_affinity.verifier
        && spec.role_affinity.coordinator > spec.role_affinity.worker
    {
        &labels.coordinator
    } else if spec.role_affinity.verifier >= spec.role_affinity.worker {
        &labels.verifier
    } else {
        &labels.worker
    }
}

fn match_excluded_token<'a>(
    rest: &str,
    gpt_excluded: bool,
    gemini_excluded: bool,
    claude_excluded: bool,
    excluded_specs: &[&BenchmarkModelSpec],
    labels: &'a ActiveModelPolicyLabels,
) -> Option<(usize, &'a str)> {
    if gpt_excluded {
        if let Some(len) = match_gpt6_role_token(rest, "Main", "-astra") {
            return Some((len, &labels.coordinator));
        }
        if let Some(len) = match_gpt6_role_token(rest, "Sol", "-sol") {
            return Some((len, &labels.verifier));
        }
        if let Some(len) = match_gpt6_role_token(rest, "Luna", "-luna") {
            return Some((len, &labels.worker));
        }
        if let Some(len) = match_gpt5_token(rest) {
            return Some((len, &labels.worker));
        }
        if let Some(len) = match_named_tier_slash_effect(rest, "Astra") {
            return Some((len, &labels.coordinator));
        }
        if let Some(len) = match_named_tier_slash_effect(rest, "Sol") {
            return Some((len, &labels.verifier));
        }
        if let Some(len) = match_named_tier_slash_effect(rest, "Luna") {
            return Some((len, &labels.worker));
        }
    }

    if gemini_excluded && let Some((len, is_coord)) = match_gemini_family_token(rest) {
        let target = if is_coord {
            &labels.coordinator
        } else {
            &labels.worker
        };
        return Some((len, target));
    }

    if claude_excluded && let Some((len, is_coord)) = match_claude_family_token(rest) {
        let target = if is_coord {
            &labels.coordinator
        } else {
            &labels.worker
        };
        return Some((len, target));
    }

    let bytes = rest.as_bytes();
    for spec in excluded_specs {
        if starts_with_ci(rest, &spec.id) {
            let mut cursor = spec.id.len();
            cursor += consume_optional_effect_suffix(&rest[cursor..]);
            if bytes.get(cursor).is_none_or(|&b| !is_word_byte(b)) {
                return Some((cursor, replacement_for_spec(spec, labels)));
            }
        }
    }

    None
}

fn is_preceded_by_agy_slash(segment: &str, cursor: usize) -> bool {
    cursor >= 4
        && segment.is_char_boundary(cursor - 4)
        && segment[cursor - 4..cursor].eq_ignore_ascii_case("agy/")
}

fn rewrite_prose_segment(
    segment: &str,
    gpt_excluded: bool,
    gemini_excluded: bool,
    claude_excluded: bool,
    excluded_specs: &[&BenchmarkModelSpec],
    labels: &ActiveModelPolicyLabels,
) -> (String, usize) {
    let bytes = segment.as_bytes();
    let mut out = String::with_capacity(segment.len());
    let mut replaced_count = 0usize;
    let mut cursor = 0usize;

    while cursor < bytes.len() {
        let left_boundary = cursor == 0 || !is_word_byte(bytes[cursor - 1]);
        if left_boundary
            && !is_preceded_by_agy_slash(segment, cursor)
            && let Some((match_len, replacement)) = match_excluded_token(
                &segment[cursor..],
                gpt_excluded,
                gemini_excluded,
                claude_excluded,
                excluded_specs,
                labels,
            )
        {
            out.push_str(replacement);
            replaced_count += 1;
            cursor += match_len;
            continue;
        }
        let Some(ch) = segment[cursor..].chars().next() else {
            break;
        };
        out.push(ch);
        cursor += ch.len_utf8();
    }

    (out, replaced_count)
}

/// Rewrite excluded-model prescriptions outside ```` ``` ```` fenced code blocks using `catalog`
/// and `labels`, prepending `[MODEL POLICY OVERRIDE]` once when `replacements > 0` and the
/// marker is absent.
#[must_use]
pub fn sanitize_excluded_model_prescriptions_in(
    catalog: &ModelCatalog,
    prompt: &str,
    excluded_models: &[String],
    labels: &ActiveModelPolicyLabels,
) -> (String, usize) {
    if excluded_models.is_empty() || prompt.trim().is_empty() {
        return (prompt.to_owned(), 0);
    }

    let gpt_excluded = is_family_excluded(catalog, ModelFamily::Gpt, excluded_models);
    let gemini_excluded = is_family_excluded(catalog, ModelFamily::Gemini, excluded_models);
    let claude_excluded = is_family_excluded(catalog, ModelFamily::Claude, excluded_models);

    let mut excluded_specs: Vec<&BenchmarkModelSpec> = catalog
        .models
        .iter()
        .filter(|spec| is_excluded_benchmark_model_id_in(catalog, &spec.id, excluded_models))
        .collect();
    excluded_specs.sort_by(|a, b| b.id.len().cmp(&a.id.len()).then_with(|| a.id.cmp(&b.id)));

    if !gpt_excluded && !gemini_excluded && !claude_excluded && excluded_specs.is_empty() {
        return (prompt.to_owned(), 0);
    }

    let mut out = String::with_capacity(prompt.len() + 160);
    let mut total_replaced = 0usize;
    let mut cursor = 0usize;

    while let Some(rel_open) = prompt[cursor..].find("```") {
        let open_idx = cursor + rel_open;
        let (rewritten_prose, count) = rewrite_prose_segment(
            &prompt[cursor..open_idx],
            gpt_excluded,
            gemini_excluded,
            claude_excluded,
            &excluded_specs,
            labels,
        );
        out.push_str(&rewritten_prose);
        total_replaced += count;

        let after_open = open_idx + 3;
        if let Some(rel_close) = prompt[after_open..].find("```") {
            let close_end = after_open + rel_close + 3;
            out.push_str(&prompt[open_idx..close_end]);
            cursor = close_end;
        } else {
            out.push_str(&prompt[open_idx..]);
            cursor = prompt.len();
            break;
        }
    }

    if cursor < prompt.len() {
        let (rewritten_tail, count) = rewrite_prose_segment(
            &prompt[cursor..],
            gpt_excluded,
            gemini_excluded,
            claude_excluded,
            &excluded_specs,
            labels,
        );
        out.push_str(&rewritten_tail);
        total_replaced += count;
    }

    if total_replaced == 0 || out.contains(MODEL_POLICY_OVERRIDE_MARKER) {
        return (out, total_replaced);
    }

    let header = format!(
        "{MODEL_POLICY_OVERRIDE_MARKER} Excluded models MUST NOT be requested or spawned. Active allowed roles -> Coordinator: {}, Worker: {}, Verifier: {}.",
        labels.coordinator, labels.worker, labels.verifier
    );
    (format!("{header}\n\n{out}"), total_replaced)
}

/// Rewrite excluded-model prescriptions outside ```` ``` ```` fenced code blocks using the active
/// catalog snapshot and `labels`.
#[must_use]
pub fn sanitize_excluded_model_prescriptions(
    prompt: &str,
    excluded_models: &[String],
    labels: &ActiveModelPolicyLabels,
) -> (String, usize) {
    let catalog = active_model_catalog();
    sanitize_excluded_model_prescriptions_in(&catalog, prompt, excluded_models, labels)
}

/// Deterministically unwrap any JSON plan envelope, strip CLI directives outside fences,
/// unescape double-escaped markdown, and sanitize excluded-model prescriptions against `catalog`.
#[must_use]
pub fn unwrap_and_sanitize_swarm_prompt_in(
    catalog: &ModelCatalog,
    raw_prompt: &str,
    excluded_models: &[String],
    labels: &ActiveModelPolicyLabels,
) -> SanitizedSwarmPrompt {
    let unwrapped = unwrap_swarm_plan_prompt(raw_prompt);
    let (sanitized, replaced_prescriptions) = sanitize_excluded_model_prescriptions_in(
        catalog,
        &unwrapped.prompt,
        excluded_models,
        labels,
    );
    SanitizedSwarmPrompt {
        prompt: sanitized,
        plan_title: unwrapped.plan_title,
        unwrapped_from_envelope: unwrapped.unwrapped_from_envelope,
        replaced_prescriptions,
    }
}

/// Deterministically unwrap any JSON plan envelope, strip CLI directives outside fences,
/// unescape double-escaped markdown, and sanitize excluded-model prescriptions.
#[must_use]
pub fn unwrap_and_sanitize_swarm_prompt(
    raw_prompt: &str,
    excluded_models: &[String],
    labels: &ActiveModelPolicyLabels,
) -> SanitizedSwarmPrompt {
    let catalog = active_model_catalog();
    unwrap_and_sanitize_swarm_prompt_in(&catalog, raw_prompt, excluded_models, labels)
}

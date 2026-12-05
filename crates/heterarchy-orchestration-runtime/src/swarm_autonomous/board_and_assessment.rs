//! UTF-8 safe Swarm board chunking, `@mention` extraction and neutralization,
//! Verifier review assessment classification, and Coordinator synthesis
//! disposition / author redispatch analysis.

use std::collections::{BTreeMap, BTreeSet};

use heterarchy_orchestration_operations::SwarmRunState;
use thiserror::Error;
use uuid::Uuid;

/// Maximum UTF-8 bytes per single Swarm `#main` board message (safely under SQLite's `16,384`-byte cap).
pub const MAX_BOARD_CHUNK_BYTES: usize = 15_000;
/// Maximum number of chunks emitted for a single logical board post.
pub const MAX_BOARD_MESSAGE_CHUNKS: usize = 8;
/// Aggregate UTF-8 ceiling for one chunked board post.
pub const MAX_BOARD_TOTAL_BYTES: usize = MAX_BOARD_CHUNK_BYTES * MAX_BOARD_MESSAGE_CHUNKS;
/// Maximum UTF-8 bytes relayed from a member's turn output onto `#main`.
pub const MAX_RELAY_BODY_BYTES: usize = 100_000;
/// Maximum UTF-8 bytes persisted in a Verifier verdict rationale.
pub const MAX_VERDICT_RATIONALE_BYTES: usize = 7_500;
/// Maximum UTF-8 bytes emitted in wire `terminalSummary` responses.
pub const MAX_TERMINAL_SUMMARY_BYTES: usize = 32 * 1024;

/// Error returned when a board message exceeds the maximum allowed chunk budget.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("swarm board message exceeds maximum allowed {max_chunks}x{max_chunk_bytes}-byte budget")]
pub struct BoardChunkError {
    pub max_chunk_bytes: usize,
    pub max_chunks: usize,
}

/// Clamp `text` to at most `max_bytes` UTF-8 bytes on a valid char boundary,
/// appending `…` when truncated.
#[must_use]
pub fn clamp_utf8_text(text: &str, max_bytes: usize) -> String {
    const SUFFIX: &str = "…";
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    if max_bytes <= SUFFIX.len() {
        let mut end = max_bytes;
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        return text[..end].to_owned();
    }
    let target = max_bytes - SUFFIX.len();
    let mut end = target.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + SUFFIX.len());
    out.push_str(&text[..end]);
    out.push_str(SUFFIX);
    out
}

fn split_long_line_by_utf8_bytes(line: &str, max_bytes: usize) -> Vec<String> {
    let budget = max_bytes.max(4);
    let mut parts = Vec::new();
    let mut current = String::new();
    for ch in line.chars() {
        let ch_len = ch.len_utf8();
        if !current.is_empty() && current.len() + ch_len > budget {
            parts.push(std::mem::take(&mut current));
        }
        current.push(ch);
    }
    if !current.is_empty() {
        parts.push(current);
    }
    parts
}

fn split_text_by_utf8_lines(text: &str, max_bytes: usize) -> Vec<String> {
    if text.is_empty() {
        return vec![String::new()];
    }
    if text.len() <= max_bytes {
        return vec![text.to_owned()];
    }
    let mut chunks = Vec::new();
    let mut current = String::new();

    for line in text.split('\n') {
        if line.len() > max_bytes {
            if !current.is_empty() {
                chunks.push(std::mem::take(&mut current));
            }
            chunks.extend(split_long_line_by_utf8_bytes(line, max_bytes));
            continue;
        }
        let sep_len = usize::from(!current.is_empty());
        if !current.is_empty() && current.len() + sep_len + line.len() > max_bytes {
            chunks.push(std::mem::take(&mut current));
        }
        if !current.is_empty() {
            current.push('\n');
        }
        current.push_str(line);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    if chunks.is_empty() {
        vec![String::new()]
    } else {
        chunks
    }
}

/// Split a Swarm board message into UTF-8 line/codepoint-safe chunks (`<= max_chunk_bytes`,
/// up to `max_chunks`).
///
/// - Single-chunk messages preserve exact formatting (`"{header}{single_separator}{content_body}"`).
/// - Multi-chunk messages emit context chunks `1/K .. (K-1)/K` first and place `wakeup_header`
///   on the final chunk `K/K` so awakened members receive all preceding context sequences.
///
/// # Errors
/// Returns [`BoardChunkError`] when the payload cannot fit inside `max_chunks * max_chunk_bytes`.
pub fn split_board_body_into_chunks(
    wakeup_header: &str,
    content_body: &str,
    single_separator: &str,
    max_chunk_bytes: usize,
    max_chunks: usize,
) -> Result<Vec<String>, BoardChunkError> {
    let err = || BoardChunkError {
        max_chunk_bytes,
        max_chunks,
    };
    let trimmed_header = wakeup_header.trim();
    let single_body = if trimmed_header.is_empty() {
        content_body.to_owned()
    } else if content_body.is_empty() {
        trimmed_header.to_owned()
    } else {
        format!("{trimmed_header}{single_separator}{content_body}")
    };

    if single_body.len() <= max_chunk_bytes {
        return Ok(vec![single_body]);
    }
    if single_body.len() > max_chunk_bytes.saturating_mul(max_chunks) {
        return Err(err());
    }

    let max_prefix_bytes = format!("[실행 계획 컨텍스트 {max_chunks}/{max_chunks}]\n").len();
    let normal_budget = max_chunk_bytes.saturating_sub(max_prefix_bytes).max(256);
    let wakeup_block_bytes = if trimmed_header.is_empty() {
        0
    } else {
        trimmed_header.len() + 2
    };
    let last_budget = max_chunk_bytes
        .saturating_sub(wakeup_block_bytes)
        .saturating_sub(max_prefix_bytes);

    let mut raw_slices = split_text_by_utf8_lines(content_body, normal_budget);

    if !trimmed_header.is_empty() && last_budget < 128 {
        if trimmed_header.len() + max_prefix_bytes + 2 > max_chunk_bytes
            || raw_slices.len() + 1 > max_chunks
        {
            return Err(err());
        }
        let total = raw_slices.len() + 1;
        let mut out: Vec<String> = raw_slices
            .into_iter()
            .enumerate()
            .map(|(idx, slice)| format!("[실행 계획 컨텍스트 {}/{total}]\n{slice}", idx + 1))
            .collect();
        out.push(format!(
            "{trimmed_header}\n\n[실행 계획 컨텍스트 {total}/{total}]"
        ));
        return Ok(out);
    }

    if let Some(last_len) = raw_slices.last().map(String::len)
        && !trimmed_header.is_empty()
        && last_len > last_budget
        && let Some(last_slice) = raw_slices.pop()
    {
        raw_slices.extend(split_text_by_utf8_lines(&last_slice, last_budget));
    }

    if raw_slices.len() > max_chunks {
        return Err(err());
    }

    let total = raw_slices.len();
    Ok(raw_slices
        .into_iter()
        .enumerate()
        .map(|(idx, slice)| {
            let label = format!("[실행 계획 컨텍스트 {}/{total}]\n", idx + 1);
            if idx + 1 == total && !trimmed_header.is_empty() {
                format!("{trimmed_header}\n\n{label}{slice}")
            } else {
                format!("{label}{slice}")
            }
        })
        .collect())
}

/// Replace all fenced ```` ```...``` ```` blocks with single spaces so mention and keyword
/// scanners inspect prose without false matches inside code snippets or JSON fences.
#[must_use]
pub fn strip_fenced_code(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    while let Some(rel_start) = text[cursor..].find("```") {
        let start = cursor + rel_start;
        out.push_str(&text[cursor..start]);
        let after_open = start + 3;
        if let Some(rel_end) = text[after_open..].find("```") {
            out.push(' ');
            cursor = after_open + rel_end + 3;
        } else {
            out.push_str(&text[start..]);
            return out;
        }
    }
    out.push_str(&text[cursor..]);
    out
}

const fn is_mention_prefix_disallowed(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_' || ch == '@'
}

const fn is_roster_token_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '-' || ch == '_'
}

const fn is_ascii_word_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_'
}

/// Scan `prose` for `@<handle>` spans, returning `(at_byte_index, end_byte_index, handle)` triples.
fn scan_roster_mentions(text: &str) -> Vec<(usize, usize, &str)> {
    let mut found = Vec::new();
    let bytes = text.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() {
        if bytes[idx] != b'@' {
            idx += 1;
            continue;
        }
        let preceded_by_disallowed = text[..idx]
            .chars()
            .next_back()
            .is_some_and(is_mention_prefix_disallowed);
        if preceded_by_disallowed {
            idx += 1;
            continue;
        }
        let start = idx + 1;
        if start >= bytes.len() || !bytes[start].is_ascii_alphanumeric() {
            idx += 1;
            continue;
        }
        let mut end = start;
        while end < bytes.len() && end - start < 24 && is_roster_token_char(char::from(bytes[end]))
        {
            end += 1;
        }
        let followed_by_word = end < bytes.len() && is_ascii_word_char(char::from(bytes[end]));
        if !followed_by_word && end > start {
            found.push((idx, end, &text[start..end]));
            idx = end;
        } else {
            idx += 1;
        }
    }
    found
}

/// Extract distinct known `@rosterName` mentions outside fenced code blocks,
/// excluding `self_roster_name`.
#[must_use]
pub fn extract_mentioned_roster_names(
    text: &str,
    known_roster_names: &BTreeSet<String>,
    self_roster_name: &str,
) -> Vec<String> {
    let mut canonical_by_lower: BTreeMap<String, String> = BTreeMap::new();
    for name in known_roster_names {
        canonical_by_lower.insert(name.to_ascii_lowercase(), name.clone());
    }
    let self_lower = self_roster_name.to_ascii_lowercase();
    let prose = strip_fenced_code(text);
    let mut found = Vec::new();
    let mut seen = BTreeSet::new();

    for (_, _, raw) in scan_roster_mentions(&prose) {
        let lower = raw.to_ascii_lowercase();
        if lower == self_lower {
            continue;
        }
        if let Some(canonical) = canonical_by_lower.get(&lower)
            && seen.insert(canonical.clone())
        {
            found.push(canonical.clone());
        }
    }
    found
}

/// Convert retrospective `@rosterName` references inside a terminal Coordinator summary
/// into inline code spans (`` `rosterName` ``) so Orchestration's board `@mention` scanner
/// does not re-queue idle members into `WAKE_QUEUED` after final synthesis.
#[must_use]
pub fn neutralize_terminal_board_mentions(
    text: &str,
    known_roster_names: &BTreeSet<String>,
) -> String {
    if text.is_empty() || known_roster_names.is_empty() {
        return text.to_owned();
    }
    let lower_set: BTreeSet<String> = known_roster_names
        .iter()
        .map(|name| name.to_ascii_lowercase())
        .collect();
    let mentions = scan_roster_mentions(text);
    if mentions.is_empty() {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len() + mentions.len() * 2);
    let mut cursor = 0usize;
    for (at_idx, end_idx, raw_name) in mentions {
        if lower_set.contains(&raw_name.to_ascii_lowercase()) {
            out.push_str(&text[cursor..at_idx]);
            out.push('`');
            out.push_str(raw_name);
            out.push('`');
            cursor = end_idx;
        }
    }
    out.push_str(&text[cursor..]);
    out
}

/// Classification of an independent Verifier's turn output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifierReviewAssessment {
    pub passed: bool,
    pub fix_targets: Vec<String>,
    pub rationale: String,
}

/// Terminal disposition of a Coordinator synthesis turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinatorSynthesisDisposition {
    Delivered,
    NeedsUserDecision,
    HoldUnresolved,
}

impl CoordinatorSynthesisDisposition {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Delivered => "DELIVERED",
            Self::NeedsUserDecision => "NEEDS_USER_DECISION",
            Self::HoldUnresolved => "HOLD_UNRESOLVED",
        }
    }

    #[must_use]
    pub const fn terminal_board_tag(self) -> &'static str {
        match self {
            Self::Delivered => "[done]",
            Self::NeedsUserDecision => "[decision-needed]",
            Self::HoldUnresolved => "[hold]",
        }
    }
}

fn contains_ascii_word_ignore_case(haystack: &str, needle: &str) -> bool {
    let h_lower = haystack.to_ascii_lowercase();
    let n_lower = needle.to_ascii_lowercase();
    if n_lower.is_empty() {
        return false;
    }
    let bytes = h_lower.as_bytes();
    let mut offset = 0usize;
    while let Some(rel) = h_lower[offset..].find(&n_lower) {
        let start = offset + rel;
        let end = start + n_lower.len();
        let left_ok = start == 0 || !is_ascii_word_char(char::from(bytes[start - 1]));
        let right_ok = end == bytes.len() || !is_ascii_word_char(char::from(bytes[end]));
        if left_ok && right_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn contains_verdict_value(prose: &str, allowed_values: &[&str]) -> bool {
    let lower = prose.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut offset = 0usize;
    while let Some(rel) = lower[offset..].find("verdict") {
        let start = offset + rel;
        let left_ok = start == 0 || !is_ascii_word_char(char::from(bytes[start - 1]));
        let mut cursor = start + "verdict".len();
        if left_ok {
            while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
                cursor += 1;
            }
            if cursor < bytes.len() && bytes[cursor] == b':' {
                cursor += 1;
                while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
                    cursor += 1;
                }
                let val_start = cursor;
                while cursor < bytes.len() && is_ascii_word_char(char::from(bytes[cursor])) {
                    cursor += 1;
                }
                let token = &lower[val_start..cursor];
                if allowed_values.contains(&token) {
                    return true;
                }
            }
        }
        offset = start + 1;
    }
    false
}

fn contains_any_literal_ignore_case(haystack: &str, needles: &[&str]) -> bool {
    let lower = haystack.to_ascii_lowercase();
    needles
        .iter()
        .any(|needle| lower.contains(&needle.to_ascii_lowercase()))
}

fn has_line_with_both(prose: &str, a: &str, b: &str) -> bool {
    prose
        .lines()
        .any(|line| line.contains(a) && line.contains(b))
}

fn has_korean_need_phrase(prose: &str, stem: &str) -> bool {
    let compact: String = prose.chars().filter(|ch| !ch.is_whitespace()).collect();
    compact.contains(&format!("{stem}필요")) || compact.contains(&format!("{stem}이필요"))
}

fn has_explicit_final_pass(prose: &str) -> bool {
    contains_verdict_value(prose, &["pass", "passed", "accepted", "approved"])
}

fn has_reject_or_hold_signal(prose: &str) -> bool {
    if contains_any_literal_ignore_case(prose, &["[fix-needed]", "[blocked]"]) {
        return true;
    }
    if contains_verdict_value(
        prose,
        &[
            "reject",
            "rejected",
            "block",
            "blocked",
            "fail",
            "failed",
            "needs_changes",
            "changes_requested",
        ],
    ) {
        return true;
    }
    for word in [
        "rejected",
        "needs_changes",
        "changes_requested",
        "hold",
        "incomplete",
    ] {
        if contains_ascii_word_ignore_case(prose, word) {
            return true;
        }
    }
    for stem in ["수정", "수선", "보완", "구현", "추가구현"] {
        if has_korean_need_phrase(prose, stem) {
            return true;
        }
    }
    for phrase in [
        "미구현",
        "미완료",
        "결함 발견",
        "검증 실패",
        "빌드 실패",
        "테스트 실패",
        "보류",
        "판정 보류",
        "통과 판정으로 받지 않",
        "완료 표시는 받지 않",
        "근거가 없어",
        "증거 없음",
    ] {
        if prose.contains(phrase) {
            return true;
        }
    }
    has_line_with_both(prose, "정족수", "비어")
}

fn has_pass_signal(prose: &str) -> bool {
    if has_explicit_final_pass(prose) {
        return true;
    }
    for word in ["accepted", "approved", "pass", "passed"] {
        if contains_ascii_word_ignore_case(prose, word) {
            return true;
        }
    }
    prose.contains("검증 통과") || prose.contains("이상 없음") || prose.contains("승인")
}

/// Classify a Verifier's response into approval vs defect/repair request, extracting
/// any `@mentioned` workers/helpers that must repair before re-verification.
/// Fails closed when output is empty or declares a hold/missing-evidence verdict.
#[must_use]
pub fn classify_verifier_assessment(
    response_text: &str,
    worker_roster_names: &[String],
    verifier_roster_name: &str,
) -> VerifierReviewAssessment {
    let trimmed = response_text.trim();
    if trimmed.is_empty() {
        return VerifierReviewAssessment {
            passed: false,
            fix_targets: Vec::new(),
            rationale: "Verifier returned empty output without verification evidence.".to_owned(),
        };
    }
    let prose = strip_fenced_code(trimmed);
    let worker_set: BTreeSet<String> = worker_roster_names.iter().cloned().collect();
    let mentioned_workers =
        extract_mentioned_roster_names(&prose, &worker_set, verifier_roster_name);

    if has_reject_or_hold_signal(&prose) && !has_explicit_final_pass(&prose) {
        return VerifierReviewAssessment {
            passed: false,
            fix_targets: if mentioned_workers.is_empty() {
                worker_roster_names.to_vec()
            } else {
                mentioned_workers
            },
            rationale: trimmed.to_owned(),
        };
    }
    if !mentioned_workers.is_empty() && !has_pass_signal(&prose) {
        return VerifierReviewAssessment {
            passed: false,
            fix_targets: mentioned_workers,
            rationale: trimmed.to_owned(),
        };
    }
    VerifierReviewAssessment {
        passed: true,
        fix_targets: Vec::new(),
        rationale: trimmed.to_owned(),
    }
}

/// Resolve the `#main` board wakeup header for a completed worker/helper post.
#[must_use]
pub fn build_worker_board_wakeup_header(
    clean_output: &str,
    self_roster_name: &str,
    known_roster_names: &BTreeSet<String>,
    verifier_roster_names: &[String],
) -> String {
    let existing =
        extract_mentioned_roster_names(clean_output, known_roster_names, self_roster_name);
    if !existing.is_empty() {
        return String::new();
    }
    if !verifier_roster_names.is_empty() {
        let mentions = verifier_roster_names
            .iter()
            .map(|name| format!("@{name}"))
            .collect::<Vec<_>>()
            .join(" ");
        return format!("{mentions} [done]");
    }
    "@coordinator [done]".to_owned()
}

/// Resolve the `#main` board wakeup header for a completed Verifier post.
#[must_use]
pub fn build_verifier_board_wakeup_header(
    clean_output: &str,
    assessment: &VerifierReviewAssessment,
    self_roster_name: &str,
    known_roster_names: &BTreeSet<String>,
) -> String {
    let existing =
        extract_mentioned_roster_names(clean_output, known_roster_names, self_roster_name);
    if !assessment.passed {
        let already_targets_worker = assessment
            .fix_targets
            .iter()
            .any(|target| existing.iter().any(|seen| seen == target));
        if already_targets_worker {
            return String::new();
        }
        let targets = if assessment.fix_targets.is_empty() {
            "@coordinator".to_owned()
        } else {
            assessment
                .fix_targets
                .iter()
                .map(|name| format!("@{name}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        return format!("{targets} [fix-needed]");
    }
    if existing.iter().any(|name| name == "coordinator") {
        return String::new();
    }
    "@coordinator [done]".to_owned()
}

fn contains_user_decision_fence(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    let mut cursor = 0usize;
    while let Some(rel) = lower[cursor..].find("```") {
        let start = cursor + rel + 3;
        let rest = &lower[start..];
        let header_end = rest.find('\n').unwrap_or(rest.len());
        let tag = rest[..header_end].trim();
        let after_header = start + header_end;
        if (tag == "swarm-user-decision" || tag == "user-decision")
            && lower[after_header..].contains("```")
        {
            return true;
        }
        cursor = start;
    }
    false
}

fn is_list_item_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    if trimmed.starts_with("- ") || trimmed.starts_with("* ") || trimmed.starts_with("+ ") {
        return trimmed.len() > 2;
    }
    let digits_end = trimmed.bytes().take_while(u8::is_ascii_digit).count();
    if digits_end > 0 {
        let rest = &trimmed[digits_end..];
        if let Some(after_punct) = rest.strip_prefix('.').or_else(|| rest.strip_prefix(')')) {
            return after_punct.starts_with(' ') && !after_punct.trim().is_empty();
        }
    }
    false
}

fn has_user_decision_section_with_list(prose: &str) -> bool {
    let mut in_decision_section = false;
    for line in prose.lines() {
        let trimmed = line.trim();
        let lower = trimmed.to_ascii_lowercase();
        let is_heading =
            trimmed.starts_with('#') && trimmed.trim_start_matches('#').starts_with(' ');
        if (is_heading
            && (trimmed.contains("사용자 결정")
                || lower.contains("user decision")
                || lower.contains("open decision")))
            || trimmed.contains("사용자 결정으로 남는 것")
        {
            in_decision_section = true;
            continue;
        }
        if in_decision_section && is_list_item_line(line) {
            return true;
        }
    }
    false
}

/// Classify `@coordinator`'s synthesis turn into `DELIVERED`, `NEEDS_USER_DECISION`,
/// or `HOLD_UNRESOLVED`.
#[must_use]
pub fn classify_coordinator_synthesis_disposition(text: &str) -> CoordinatorSynthesisDisposition {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return CoordinatorSynthesisDisposition::HoldUnresolved;
    }
    if contains_user_decision_fence(trimmed) {
        return CoordinatorSynthesisDisposition::NeedsUserDecision;
    }
    let prose = strip_fenced_code(trimmed);
    if contains_any_literal_ignore_case(
        &prose,
        &[
            "[decision-needed]",
            "[needs_user_decision]",
            "user decision needed",
            "user decisions needed",
            "user decision required",
            "user decisions required",
        ],
    ) || has_korean_need_phrase(&prose, "사용자결정")
        || has_user_decision_section_with_list(&prose)
    {
        return CoordinatorSynthesisDisposition::NeedsUserDecision;
    }

    if contains_any_literal_ignore_case(
        &prose,
        &[
            "[fix-needed]",
            "[hold]",
            "[hold_unresolved]",
            "[blocked]",
            "최종 납품 보류",
            "납품 보류",
            "완료 표시는 받지 않",
            "통과 판정으로 받지 않",
        ],
    ) || has_line_with_both(&prose, "정족수", "비어")
    {
        return CoordinatorSynthesisDisposition::HoldUnresolved;
    }

    CoordinatorSynthesisDisposition::Delivered
}

fn starts_with_terminal_synthesis_tag(trimmed: &str) -> bool {
    let lower = trimmed.to_ascii_lowercase();
    for tag in ["[done]", "[final_delivery]"] {
        if let Some(rest) = lower.strip_prefix(tag)
            && (rest.is_empty() || rest.starts_with(|ch: char| ch.is_whitespace()))
        {
            return true;
        }
    }
    false
}

/// Strip a leading `[done]` or `[final_delivery]` marker line from a Coordinator synthesis post.
#[must_use]
pub fn strip_leading_done_tag(text: &str) -> String {
    let trimmed = text.trim();
    let lower = trimmed.to_ascii_lowercase();
    for tag in ["[done]", "[final_delivery]"] {
        if lower.starts_with(tag) {
            let after = &trimmed[tag.len()..];
            if after.is_empty() || after.starts_with(|ch: char| ch.is_whitespace()) {
                return after.trim().to_owned();
            }
        }
    }
    trimmed.to_owned()
}

fn has_coordinator_redispatch_signal(prose: &str) -> bool {
    if contains_ascii_word_ignore_case(prose, "owned_files")
        || contains_any_literal_ignore_case(
            prose,
            &[
                "[fix-needed]",
                "[redispatch]",
                "start implementing",
                "please implement",
                "please fix",
                "please repair",
                "please update",
                "implement the following",
            ],
        )
    {
        return true;
    }
    for phrase in [
        "구현 시작",
        "구현을 시작",
        "구현 진행",
        "구현을 진행",
        "구현 계속",
        "구현을 계속",
        "구현 완료",
        "구현을 완료",
        "수선하세요",
        "수정하세요",
        "진행하세요",
        "수행하세요",
        "반영하세요",
        "추가하세요",
        "작성하세요",
        "착수하세요",
    ] {
        if prose.contains(phrase) {
            return true;
        }
    }
    false
}

/// Determine whether `@coordinator`'s synthesis turn is redispatching existing authors
/// for a follow-up wave rather than delivering a final summary.
#[must_use]
pub fn extract_coordinator_redispatch_targets(
    synthesis_text: &str,
    author_roster_names: &[String],
    coordinator_roster_name: &str,
    verification_passed: bool,
) -> Vec<String> {
    let trimmed = synthesis_text.trim();
    if trimmed.is_empty() || starts_with_terminal_synthesis_tag(trimmed) {
        return Vec::new();
    }
    let prose = strip_fenced_code(trimmed);
    let author_set: BTreeSet<String> = author_roster_names.iter().cloned().collect();
    let mentioned = extract_mentioned_roster_names(&prose, &author_set, coordinator_roster_name);
    if mentioned.is_empty() {
        return Vec::new();
    }
    if !verification_passed || has_coordinator_redispatch_signal(&prose) {
        mentioned
    } else {
        Vec::new()
    }
}

/// Resolve the final terminal Swarm disposition given Coordinator synthesis classification,
/// verifier pass status, and whether any member is still `WORKING`.
#[must_use]
pub const fn resolve_terminal_swarm_disposition(
    synthesis_disposition: CoordinatorSynthesisDisposition,
    verification_passed: bool,
    has_still_working_member: bool,
) -> CoordinatorSynthesisDisposition {
    if matches!(
        synthesis_disposition,
        CoordinatorSynthesisDisposition::NeedsUserDecision
    ) {
        return CoordinatorSynthesisDisposition::NeedsUserDecision;
    }
    if matches!(
        synthesis_disposition,
        CoordinatorSynthesisDisposition::HoldUnresolved
    ) || !verification_passed
        || has_still_working_member
    {
        return CoordinatorSynthesisDisposition::HoldUnresolved;
    }
    CoordinatorSynthesisDisposition::Delivered
}

/// Lightweight `#main` board message view used to derive authoritative terminal disposition
/// and `terminalSummary` without allocating full message clones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TerminalBoardMessageRef<'a> {
    pub sequence: u64,
    pub author_member_id: Option<Uuid>,
    pub author_display_name: &'a str,
    pub body: &'a str,
}

/// Extracted durable leading tag and cleaned summary from the latest coordinator post run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalBoardExtraction {
    pub durable_tag_disposition: Option<CoordinatorSynthesisDisposition>,
    pub terminal_summary: Option<String>,
}

#[derive(Debug, Clone, Copy)]
struct ParsedBoardChunkEnvelope<'a> {
    header_tag: Option<CoordinatorSynthesisDisposition>,
    body_leading_tag: Option<CoordinatorSynthesisDisposition>,
    chunk_meta: Option<(usize, usize)>,
    body: &'a str,
}

fn strip_ci_tag_prefix<'a>(input: &'a str, tag: &str) -> Option<&'a str> {
    if input.len() < tag.len() || !input.is_char_boundary(tag.len()) {
        return None;
    }
    if !input[..tag.len()].eq_ignore_ascii_case(tag) {
        return None;
    }
    let after = &input[tag.len()..];
    (after.is_empty() || after.starts_with(char::is_whitespace)).then_some(after)
}

fn strip_leading_mentions_and_tags(input: &str) -> (Option<CoordinatorSynthesisDisposition>, &str) {
    let mut tag = None;
    let mut rest = input.trim_start();
    loop {
        if rest.starts_with('@') {
            let bytes = rest.as_bytes();
            if bytes.get(1).is_some_and(u8::is_ascii_alphanumeric) {
                let mut end = 1usize;
                while end < bytes.len()
                    && end - 1 < 24
                    && is_roster_token_char(char::from(bytes[end]))
                {
                    end += 1;
                }
                if end == bytes.len() || bytes[end].is_ascii_whitespace() {
                    rest = rest[end..].trim_start();
                    continue;
                }
            }
        }
        if let Some(after) = strip_ci_tag_prefix(rest, "[done]") {
            tag.get_or_insert(CoordinatorSynthesisDisposition::Delivered);
            rest = after.trim_start();
            continue;
        }
        if let Some(after) = strip_ci_tag_prefix(rest, "[decision-needed]") {
            tag.get_or_insert(CoordinatorSynthesisDisposition::NeedsUserDecision);
            rest = after.trim_start();
            continue;
        }
        if let Some(after) = strip_ci_tag_prefix(rest, "[hold]") {
            tag.get_or_insert(CoordinatorSynthesisDisposition::HoldUnresolved);
            rest = after.trim_start();
            continue;
        }
        if let Some(after) = strip_ci_tag_prefix(rest, "[final_delivery]") {
            rest = after.trim_start();
            continue;
        }
        break;
    }
    (tag, rest)
}

fn parse_chunk_marker_prefix(input: &str) -> Option<((usize, usize), &str)> {
    const CHUNK_PREFIX: &str = "[실행 계획 컨텍스트 ";
    let trimmed = input.trim_start();
    let after_prefix = trimmed.strip_prefix(CHUNK_PREFIX)?;
    let close_idx = after_prefix.find(']')?;
    if close_idx > 16 {
        return None;
    }
    let (idx_raw, total_raw) = after_prefix[..close_idx].split_once('/')?;
    let idx: usize = idx_raw.trim().parse().ok()?;
    let total: usize = total_raw.trim().parse().ok()?;
    if idx == 0 || total == 0 || idx > total || total > 64 {
        return None;
    }
    let after_bracket = &after_prefix[close_idx + 1..];
    let rest = after_bracket
        .strip_prefix("\r\n")
        .or_else(|| after_bracket.strip_prefix('\n'))
        .unwrap_or(after_bracket);
    Some(((idx, total), rest))
}

fn parse_board_chunk_envelope(raw: &str) -> ParsedBoardChunkEnvelope<'_> {
    let (header_tag, after_header) = strip_leading_mentions_and_tags(raw);
    if let Some((chunk_meta, after_marker)) = parse_chunk_marker_prefix(after_header) {
        let (body_leading_tag, body) = strip_leading_mentions_and_tags(after_marker);
        ParsedBoardChunkEnvelope {
            header_tag,
            body_leading_tag,
            chunk_meta: Some(chunk_meta),
            body,
        }
    } else {
        ParsedBoardChunkEnvelope {
            header_tag,
            body_leading_tag: None,
            chunk_meta: None,
            body: after_header,
        }
    }
}

fn is_coordinator_board_message(
    msg: &TerminalBoardMessageRef<'_>,
    coordinator_member_ids: &BTreeSet<Uuid>,
) -> bool {
    msg.author_member_id.is_some_and(|member_id| {
        coordinator_member_ids.contains(&member_id)
            || msg.author_display_name.eq_ignore_ascii_case("coordinator")
    })
}

/// Locate the latest coordinator-authored message (or contiguous multi-chunk post run
/// `[실행 계획 컨텍스트 i/n]`) in ascending `messages`, extracting its durable leading terminal
/// tag and cleaned reassembled summary (clamped to [`MAX_TERMINAL_SUMMARY_BYTES`]).
#[must_use]
pub fn extract_coordinator_terminal_board_run(
    messages: &[TerminalBoardMessageRef<'_>],
    coordinator_member_ids: &BTreeSet<Uuid>,
) -> Option<TerminalBoardExtraction> {
    let end_idx = messages
        .iter()
        .rposition(|msg| is_coordinator_board_message(msg, coordinator_member_ids))?;
    let end_author = messages[end_idx].author_member_id;
    let end_env = parse_board_chunk_envelope(messages[end_idx].body);
    let mut run_chunks = vec![end_env];

    if let Some((mut expected_idx, total)) = end_env.chunk_meta
        && expected_idx > 1
    {
        let mut cursor = end_idx;
        while cursor > 0 && expected_idx > 1 {
            cursor -= 1;
            let prev = &messages[cursor];
            if prev.author_member_id != end_author {
                break;
            }
            let prev_env = parse_board_chunk_envelope(prev.body);
            if prev_env.chunk_meta == Some((expected_idx - 1, total)) {
                run_chunks.push(prev_env);
                expected_idx -= 1;
            } else {
                break;
            }
        }
        run_chunks.reverse();
    }

    let durable_tag_disposition = run_chunks
        .last()
        .and_then(|chunk| chunk.header_tag)
        .or_else(|| run_chunks.first().and_then(|chunk| chunk.header_tag))
        .or_else(|| run_chunks.first().and_then(|chunk| chunk.body_leading_tag));

    let joined = run_chunks
        .iter()
        .map(|chunk| chunk.body)
        .filter(|body| !body.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    let (_, stripped) = strip_leading_mentions_and_tags(&joined);
    let cleaned = stripped.trim();
    let terminal_summary =
        (!cleaned.is_empty()).then(|| clamp_utf8_text(cleaned, MAX_TERMINAL_SUMMARY_BYTES));

    Some(TerminalBoardExtraction {
        durable_tag_disposition,
        terminal_summary,
    })
}

/// Resolve authoritative `(terminal_disposition, terminal_summary)` for an idle/terminal Swarm run
/// without active `WORKING`/`WAKE_QUEUED` members.
///
/// Priority:
/// 1. In-memory explicit driver registry disposition (`explicit_disposition`);
/// 2. Durable leading board tag (`[done]` / `[decision-needed]` / `[hold]`);
/// 3. Untagged fallback (unstarted `Active` with 0 turns -> `(None, None)`; `Settled` /
///    `CandidateReady` -> `NeedsUserDecision` if classified so else `Delivered`; idle `Active`
///    after turns -> `NeedsUserDecision` if classified so else `HoldUnresolved`).
#[must_use]
pub fn resolve_authoritative_terminal_projection(
    run_state: SwarmRunState,
    all_members_zero_turns: bool,
    explicit_disposition: Option<CoordinatorSynthesisDisposition>,
    extraction: Option<TerminalBoardExtraction>,
) -> (Option<CoordinatorSynthesisDisposition>, Option<String>) {
    let has_coordinator_post = extraction.is_some();
    let (durable_tag, summary) = match extraction {
        Some(ext) => (ext.durable_tag_disposition, ext.terminal_summary),
        None => (None, None),
    };
    if let Some(disposition) = explicit_disposition.or(durable_tag) {
        return (Some(disposition), summary);
    }
    if !has_coordinator_post && all_members_zero_turns && run_state == SwarmRunState::Active {
        return (None, None);
    }
    let classified = summary
        .as_deref()
        .map(classify_coordinator_synthesis_disposition);
    let disposition = match run_state {
        SwarmRunState::Settled | SwarmRunState::CandidateReady => {
            if classified == Some(CoordinatorSynthesisDisposition::NeedsUserDecision) {
                CoordinatorSynthesisDisposition::NeedsUserDecision
            } else {
                CoordinatorSynthesisDisposition::Delivered
            }
        }
        SwarmRunState::Active => {
            if classified == Some(CoordinatorSynthesisDisposition::NeedsUserDecision) {
                CoordinatorSynthesisDisposition::NeedsUserDecision
            } else {
                CoordinatorSynthesisDisposition::HoldUnresolved
            }
        }
        SwarmRunState::Converging | SwarmRunState::Aborted => return (None, summary),
    };
    (Some(disposition), summary)
}

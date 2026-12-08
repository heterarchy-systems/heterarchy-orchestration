//! Run-level acceptance pass helpers: the token-bound Verifier criterion-line parser,
//! Coordinator `dag-recruit` criteria/baseline directives, and mention defusing for
//! server-composed event bodies that quote untrusted criterion text or evidence.

use std::collections::{BTreeMap, BTreeSet};

use heterarchy_orchestration_operations::{
    DagRunAcceptanceCriterion, DagRunCriterionStatus, MAX_DAG_RUN_ACCEPTANCE_CRITERIA,
    bound_criterion_evidence, is_valid_acceptance_criterion_id,
};
use serde_json::Value;

use super::recruit::extract_dag_recruit_fence_json;

/// Lines longer than this many bytes are cut before parsing.
pub const MAX_CRITERION_LINE_BYTES: usize = 400;
/// Only the last this-many `CRITERION` lines of a Verifier output are considered.
pub const MAX_CRITERION_LINES_SCANNED: usize = 64;
const CRITERION_KEYWORD: &str = "CRITERION";

/// One Verifier's parsed report for one criterion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CriterionLineReport {
    pub status: DagRunCriterionStatus,
    pub evidence: String,
}

/// Parse `CRITERION <id> #<token>: met | unmet | unobserved - <evidence>` lines bound to
/// `attempt_token`. Lines carrying another token are ignored, the last valid line per id wins,
/// and `met` without concrete evidence degrades to `unobserved`.
#[must_use]
pub fn parse_acceptance_criterion_lines(
    output: &str,
    attempt_token: &str,
) -> BTreeMap<String, CriterionLineReport> {
    let candidates: Vec<&str> = output
        .lines()
        .filter(|line| line.contains(CRITERION_KEYWORD))
        .collect();
    let start = candidates.len().saturating_sub(MAX_CRITERION_LINES_SCANNED);
    let mut reports = BTreeMap::new();
    for line in &candidates[start..] {
        if let Some((id, report)) = parse_criterion_line(cut_line(line), attempt_token) {
            reports.insert(id, report);
        }
    }
    reports
}

/// Resolve one Verifier's statuses for every declared criterion id; ids without a valid line
/// are `UNOBSERVED` with empty evidence.
#[must_use]
pub fn verifier_criterion_reports(
    output: &str,
    attempt_token: &str,
    criterion_ids: &[String],
) -> Vec<(String, CriterionLineReport)> {
    let mut parsed = parse_acceptance_criterion_lines(output, attempt_token);
    criterion_ids
        .iter()
        .map(|id| {
            let report = parsed.remove(id).unwrap_or(CriterionLineReport {
                status: DagRunCriterionStatus::Unobserved,
                evidence: String::new(),
            });
            (id.clone(), report)
        })
        .collect()
}

fn cut_line(line: &str) -> &str {
    let mut end = line.len().min(MAX_CRITERION_LINE_BYTES);
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    &line[..end]
}

fn parse_criterion_line(line: &str, attempt_token: &str) -> Option<(String, CriterionLineReport)> {
    let rest = line
        .trim_start_matches([' ', '\t', '-', '*', '`'])
        .strip_prefix(CRITERION_KEYWORD)?;
    if !rest.starts_with([' ', '\t']) {
        return None;
    }
    let rest = rest.trim_start();
    let id_end = rest.find(char::is_whitespace)?;
    let id = rest[..id_end].to_ascii_lowercase();
    if !is_valid_acceptance_criterion_id(&id) {
        return None;
    }
    let rest = rest[id_end..].trim_start().strip_prefix('#')?;
    let rest = rest.strip_prefix(attempt_token)?;
    let rest = rest.trim_start().strip_prefix(':')?.trim_start();
    let word_end = rest
        .find(|ch: char| !ch.is_ascii_alphabetic())
        .unwrap_or(rest.len());
    let mut status = match rest[..word_end].to_ascii_lowercase().as_str() {
        "met" => DagRunCriterionStatus::Met,
        "unmet" => DagRunCriterionStatus::Unmet,
        "unobserved" => DagRunCriterionStatus::Unobserved,
        _ => return None,
    };
    let tail = rest[word_end..].trim_start();
    let evidence = if tail.trim_end_matches(['`', ' ', '\t']).is_empty() {
        ""
    } else {
        let mut chars = tail.chars();
        match chars.next() {
            Some('-' | ':' | '\u{2013}' | '\u{2014}') => chars.as_str(),
            _ => return None,
        }
    };
    let evidence = bound_criterion_evidence(evidence.trim().trim_end_matches('`'));
    if status == DagRunCriterionStatus::Met && !has_concrete_evidence(&evidence) {
        status = DagRunCriterionStatus::Unobserved;
    }
    Some((id, CriterionLineReport { status, evidence }))
}

/// Evidence is concrete when a letter or digit remains after removing `<...>` placeholders.
fn has_concrete_evidence(evidence: &str) -> bool {
    let mut depth = 0usize;
    for ch in evidence.chars() {
        match ch {
            '<' => depth = depth.saturating_add(1),
            '>' if depth > 0 => depth -= 1,
            _ if depth == 0 && ch.is_alphanumeric() => return true,
            _ => {}
        }
    }
    false
}

/// Replace every `@` with a full-width `＠` so server-composed event bodies that quote
/// criterion text, evidence, or baseline output never wake members through `@mentions`.
#[must_use]
pub fn defuse_event_mentions(text: &str) -> String {
    text.replace('@', "\u{FF20}")
}

/// Criteria and baseline directives read from the Coordinator's last `dag-recruit` fence.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CoordinatorAcceptanceDirectives {
    /// Valid criteria in declaration order (empty when absent or all invalid).
    pub criteria: Vec<DagRunAcceptanceCriterion>,
    /// Human-readable descriptions of entries that were dropped as invalid.
    pub dropped: Vec<String>,
    /// `baseline: true|false` when present as a JSON boolean.
    pub baseline: Option<bool>,
}

/// Read top-level `criteria` and `baseline` from the same fence the recruiter selects.
/// Invalid, duplicate, or over-cap criteria are dropped and described in `dropped`.
#[must_use]
pub fn extract_coordinator_acceptance_directives(
    raw_response: &str,
) -> CoordinatorAcceptanceDirectives {
    let Some(root) = extract_dag_recruit_fence_json(raw_response) else {
        return CoordinatorAcceptanceDirectives::default();
    };
    let mut directives = CoordinatorAcceptanceDirectives {
        baseline: root.get("baseline").and_then(Value::as_bool),
        ..CoordinatorAcceptanceDirectives::default()
    };
    let Some(items) = root.get("criteria") else {
        return directives;
    };
    let Some(items) = items.as_array() else {
        directives
            .dropped
            .push("`criteria` is not an array".to_owned());
        return directives;
    };
    let mut seen = BTreeSet::new();
    for (index, item) in items.iter().enumerate() {
        let id = item.get("id").and_then(Value::as_str).unwrap_or_default();
        let text = item.get("text").and_then(Value::as_str).unwrap_or_default();
        let label = if id.is_empty() {
            format!("#{}", index + 1)
        } else {
            format!("`{}`", defuse_event_mentions(&clip(id, 48)))
        };
        if directives.criteria.len() >= MAX_DAG_RUN_ACCEPTANCE_CRITERIA {
            directives.dropped.push(format!(
                "{label}: more than {MAX_DAG_RUN_ACCEPTANCE_CRITERIA} criteria"
            ));
            continue;
        }
        match DagRunAcceptanceCriterion::try_new(id, text) {
            Ok(criterion) if seen.insert(criterion.id().to_owned()) => {
                directives.criteria.push(criterion);
            }
            Ok(_) => directives.dropped.push(format!("{label}: duplicate id")),
            Err(err) => directives.dropped.push(format!("{label}: {err}")),
        }
    }
    directives
}

fn clip(text: &str, max_bytes: usize) -> String {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    use DagRunCriterionStatus::{Met, Unmet, Unobserved};

    const TOKEN: &str = "a1b2c3";

    fn status_of(output: &str, id: &str) -> Option<DagRunCriterionStatus> {
        parse_acceptance_criterion_lines(output, TOKEN)
            .get(id)
            .map(|report| report.status)
    }

    #[test]
    fn only_lines_bound_to_the_current_token_count() {
        let output = "CRITERION build #ffffff: met - cargo check passed\n\
                      CRITERION tests #a1b2c3 : unmet - test foo failed";
        assert_eq!(status_of(output, "build"), None);
        assert_eq!(status_of(output, "tests"), Some(Unmet));
    }

    #[test]
    fn met_without_concrete_evidence_is_unobserved() {
        assert_eq!(status_of("CRITERION a #a1b2c3: met", "a"), Some(Unobserved));
        assert_eq!(
            status_of(
                "CRITERION a #a1b2c3: met - <the command you ran or artifact you read>",
                "a"
            ),
            Some(Unobserved)
        );
        assert_eq!(
            status_of(
                "- `CRITERION A #a1b2c3: MET — ran `make test` -> 12 passed`",
                "a"
            ),
            Some(Met)
        );
    }

    #[test]
    fn status_word_must_end_at_eol_or_separator_and_line_must_lead() {
        assert_eq!(status_of("CRITERION a #a1b2c3: metric - x", "a"), None);
        assert_eq!(status_of("CRITERION a #a1b2c3: met because x", "a"), None);
        assert_eq!(status_of("note: CRITERION a #a1b2c3: met - x", "a"), None);
        assert_eq!(
            status_of("  * CRITERION a #a1b2c3: unmet", "a"),
            Some(Unmet)
        );
    }

    #[test]
    fn last_valid_line_wins_and_missing_ids_are_unobserved() {
        let output = "CRITERION a #a1b2c3: unmet - first run failed\n\
                      CRITERION a #a1b2c3: met - rerun passed: 3 tests ok\n\
                      CRITERION a #a1b2c3: met because";
        let reports = verifier_criterion_reports(output, TOKEN, &["a".to_owned(), "b".to_owned()]);
        assert_eq!(reports[0].1.status, Met);
        assert_eq!(reports[0].1.evidence, "rerun passed: 3 tests ok");
        assert_eq!(reports[1].1.status, Unobserved);
    }

    #[test]
    fn scan_is_bounded_to_recent_lines_and_line_length() {
        let mut output = String::from("CRITERION early #a1b2c3: met - ok\n");
        for _ in 0..MAX_CRITERION_LINES_SCANNED {
            output.push_str("CRITERION filler #a1b2c3: unobserved\n");
        }
        assert_eq!(status_of(&output, "early"), None);

        let padded = format!("{}CRITERION far #a1b2c3: met - ok", " ".repeat(400));
        assert_eq!(status_of(&padded, "far"), None);
    }

    #[test]
    fn coordinator_directives_drop_invalid_entries_and_read_baseline() {
        let response = "plan\n```dag-recruit\n{\"members\":[{\"role\":\"worker\",\"brief\":\"OWNED_FILES: a\"}],\
                        \"criteria\":[{\"id\":\"ok\",\"text\":\"cargo test passes\"},{\"id\":\"Bad\",\"text\":\"x\"},\
                        {\"id\":\"ok\",\"text\":\"dup\"}],\"baseline\":true}\n```";
        let directives = extract_coordinator_acceptance_directives(response);
        assert_eq!(directives.criteria.len(), 1);
        assert_eq!(directives.dropped.len(), 2);
        assert_eq!(directives.baseline, Some(true));
    }
}

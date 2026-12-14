//! G5 `Synthesizer` settlement memory candidate extraction, fail-closed validation,
//! and provenance binding that never blocks core DAG settlement on malformed candidate text.

use std::collections::BTreeSet;

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::{
    MAX_CANDIDATES_PER_SETTLEMENT, MemoryAdmissionValidationError, MemorySettlementProvenance,
    SettlementMemoryAdmissionBatch, SettlementMemoryAdmissionCandidate,
};
use serde_json::Value;

use crate::OrchestrationRuntime;

pub use heterarchy_orchestration_operations::{
    MemoryAdmissionDisposition as SettlementMemoryDisposition,
    MemoryAdmissionValidationError as SettlementMemoryError,
    MemorySettlementProvenance as SettlementMemoryProvenance,
};

const MAX_DIAGNOSTIC_CHARS: usize = 240;

/// Diagnostic describing one rejected `Synthesizer` settlement memory candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedMemoryCandidate {
    pub index: usize,
    pub candidate_slug: Option<String>,
    pub reason: String,
}

/// Non-blocking result of extracting and fail-closed validating `Synthesizer` memory candidates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SynthesizerSettlementMemoryExtraction {
    pub accepted_batch: Option<SettlementMemoryAdmissionBatch>,
    pub rejected_candidates: Vec<RejectedMemoryCandidate>,
    pub malformed_payload_reason: Option<String>,
}

impl SynthesizerSettlementMemoryExtraction {
    fn non_blocking_malformed(reason: impl Into<String>) -> Self {
        Self {
            accepted_batch: None,
            rejected_candidates: Vec::new(),
            malformed_payload_reason: Some(truncate_diagnostic(&reason.into())),
        }
    }
}

/// Extract and validate G5 `Synthesizer` memory admission candidates against immutable DAG
/// provenance fail-closed, never returning an error that blocks core DAG settlement.
#[must_use]
pub fn extract_synthesizer_settlement_candidates(
    synthesizer_reply: &str,
    provenance: MemorySettlementProvenance,
) -> SynthesizerSettlementMemoryExtraction {
    if let Err(err) = provenance.validate() {
        return SynthesizerSettlementMemoryExtraction::non_blocking_malformed(err.to_string());
    }

    let raw_items = match extract_raw_candidate_array(synthesizer_reply) {
        Ok(Some(items)) => items,
        Ok(None) => {
            return SynthesizerSettlementMemoryExtraction {
                accepted_batch: None,
                rejected_candidates: Vec::new(),
                malformed_payload_reason: None,
            };
        }
        Err(reason) => {
            return SynthesizerSettlementMemoryExtraction::non_blocking_malformed(reason);
        }
    };

    if raw_items.is_empty() {
        return SynthesizerSettlementMemoryExtraction {
            accepted_batch: None,
            rejected_candidates: Vec::new(),
            malformed_payload_reason: None,
        };
    }

    let (valid_candidates, rejected_candidates) = partition_valid_candidates(raw_items);

    if valid_candidates.is_empty() {
        return SynthesizerSettlementMemoryExtraction {
            accepted_batch: None,
            rejected_candidates,
            malformed_payload_reason: Some(
                "all synthesizer memory candidates failed validation".to_owned(),
            ),
        };
    }

    match SettlementMemoryAdmissionBatch::new(provenance, valid_candidates) {
        Ok(batch) => SynthesizerSettlementMemoryExtraction {
            accepted_batch: Some(batch),
            rejected_candidates,
            malformed_payload_reason: None,
        },
        Err(err) => SynthesizerSettlementMemoryExtraction {
            accepted_batch: None,
            rejected_candidates,
            malformed_payload_reason: Some(truncate_diagnostic(&err.to_string())),
        },
    }
}

fn partition_valid_candidates(
    raw_items: Vec<Value>,
) -> (
    Vec<SettlementMemoryAdmissionCandidate>,
    Vec<RejectedMemoryCandidate>,
) {
    let mut valid_candidates = Vec::new();
    let mut seen_slugs = BTreeSet::new();
    let mut rejected_candidates = Vec::new();

    for (index, item) in raw_items.into_iter().enumerate() {
        let fallback_slug = item
            .get("candidateSlug")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if valid_candidates.len() >= MAX_CANDIDATES_PER_SETTLEMENT {
            rejected_candidates.push(RejectedMemoryCandidate {
                index,
                candidate_slug: fallback_slug,
                reason: truncate_diagnostic(&format!(
                    "batch candidate limit {MAX_CANDIDATES_PER_SETTLEMENT} exceeded"
                )),
            });
            continue;
        }
        let candidate = match serde_json::from_value::<SettlementMemoryAdmissionCandidate>(item) {
            Ok(parsed) => parsed,
            Err(err) => {
                rejected_candidates.push(RejectedMemoryCandidate {
                    index,
                    candidate_slug: fallback_slug,
                    reason: truncate_diagnostic(&format!("malformed candidate schema: {err}")),
                });
                continue;
            }
        };
        if let Err(err) = candidate.validate() {
            rejected_candidates.push(RejectedMemoryCandidate {
                index,
                candidate_slug: Some(candidate.candidate_slug),
                reason: truncate_diagnostic(&err.to_string()),
            });
            continue;
        }
        if !seen_slugs.insert(candidate.candidate_slug.clone()) {
            rejected_candidates.push(RejectedMemoryCandidate {
                index,
                candidate_slug: Some(candidate.candidate_slug.clone()),
                reason: truncate_diagnostic(
                    &MemoryAdmissionValidationError::DuplicateCandidateSlug(
                        candidate.candidate_slug,
                    )
                    .to_string(),
                ),
            });
            continue;
        }
        valid_candidates.push(candidate);
    }

    (valid_candidates, rejected_candidates)
}

impl OrchestrationRuntime {
    /// Extract, workspace-fence, and fail-closed validate `Synthesizer` settlement memory
    /// admission candidates for a settled DAG run without blocking settlement on malformed text.
    #[must_use]
    pub fn prepare_synthesizer_settlement_memory_batch(
        &self,
        workspace_id: WorkspaceId,
        synthesizer_reply: &str,
        provenance: MemorySettlementProvenance,
    ) -> SynthesizerSettlementMemoryExtraction {
        if workspace_id.into_uuid().is_nil() || provenance.workspace_id != workspace_id.into_uuid()
        {
            return SynthesizerSettlementMemoryExtraction::non_blocking_malformed(
                "provenance workspaceId does not match target workspace scope",
            );
        }
        extract_synthesizer_settlement_candidates(synthesizer_reply, provenance)
    }
}

fn extract_raw_candidate_array(reply: &str) -> Result<Option<Vec<Value>>, String> {
    for block in extract_fenced_json_blocks(reply) {
        if let Ok(parsed) = serde_json::from_str::<Value>(block)
            && let Some(items) = extract_array_from_json_value(&parsed)
        {
            return Ok(Some(items));
        }
    }

    if let Some(json_slice) = find_top_level_candidate_json(reply) {
        let parsed: Value = serde_json::from_str(json_slice)
            .map_err(|err| format!("invalid synthesizer memory JSON block: {err}"))?;
        if let Some(items) = extract_array_from_json_value(&parsed) {
            return Ok(Some(items));
        }
        return Err("synthesizer memory JSON object must supply a candidate array".to_owned());
    }

    if mentions_candidate_keys(reply) {
        return Err("synthesizer memory candidate block is truncated or malformed JSON".to_owned());
    }

    Ok(None)
}

fn mentions_candidate_keys(text: &str) -> bool {
    text.contains("memoryAdmissionCandidates")
        || text.contains("memory_admission_candidates")
        || text.contains("\"candidateSlug\"")
}

fn extract_array_from_json_value(value: &Value) -> Option<Vec<Value>> {
    match value {
        Value::Object(map) => map
            .get("memoryAdmissionCandidates")
            .or_else(|| map.get("memory_admission_candidates"))
            .or_else(|| map.get("candidates"))
            .and_then(Value::as_array)
            .cloned(),
        Value::Array(items)
            if items.iter().any(|item| {
                item.get("candidateSlug").is_some() || item.get("targetPath").is_some()
            }) =>
        {
            Some(items.clone())
        }
        _ => None,
    }
}

fn extract_fenced_json_blocks(text: &str) -> Vec<&str> {
    let mut blocks = Vec::new();
    let mut rest = text;
    while let Some(open_idx) = rest.find("```") {
        let after_open = &rest[open_idx + 3..];
        let Some(line_end) = after_open.find('\n') else {
            break;
        };
        let lang = after_open[..line_end].trim();
        let body_start = &after_open[line_end + 1..];
        let Some(close_idx) = body_start.find("\n```") else {
            break;
        };
        let body = body_start[..close_idx].trim();
        if (lang.is_empty()
            || lang.eq_ignore_ascii_case("json")
            || lang.eq_ignore_ascii_case("memory-candidates"))
            && !body.is_empty()
        {
            blocks.push(body);
        }
        rest = &body_start[close_idx + 4..];
    }
    blocks
}

fn find_top_level_candidate_json(text: &str) -> Option<&str> {
    let mut idx = 0_usize;
    while let Some(rel) = text[idx..].find('{') {
        let start = idx + rel;
        if let Some(end) = scan_balanced_braces(text, start) {
            let slice = &text[start..=end];
            if mentions_candidate_keys(slice) || slice.contains("\"candidates\"") {
                return Some(slice);
            }
            idx = end + 1;
        } else {
            idx = start + 1;
        }
    }
    None
}

fn scan_balanced_braces(text: &str, start: usize) -> Option<usize> {
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut escaped = false;
    for (rel_idx, ch) in text[start..].char_indices() {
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
                    return Some(start + rel_idx);
                }
            }
            _ => {}
        }
    }
    None
}

fn truncate_diagnostic(raw: &str) -> String {
    let single: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if single.chars().count() <= MAX_DIAGNOSTIC_CHARS {
        return single;
    }
    single.chars().take(MAX_DIAGNOSTIC_CHARS).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::autonomy_loop::tests::open_test_runtime;
    use heterarchy_orchestration_operations::MemoryAdmissionDisposition;
    use serde_json::json;
    use uuid::Uuid;

    fn sample_provenance(workspace_id: Uuid) -> MemorySettlementProvenance {
        MemorySettlementProvenance {
            dag_run_id: Uuid::from_u128(0xF501_0000_0000_7000_8000_0000_0000_0001),
            workspace_id,
            converged_commit_oid: "fedcba9876543210fedcba9876543210fedcba98".to_owned(),
            event_seq_start: 4,
            event_seq_end: 19,
            verification_receipt_sha256: "b".repeat(64),
        }
    }

    #[test]
    fn synthesizer_extraction_validates_mixed_tiers_and_isolates_invalid_candidates()
    -> Result<(), Box<dyn std::error::Error>> {
        let workspace_id = Uuid::from_u128(0xF502_0000_0000_7000_8000_0000_0000_0002);
        let provenance = sample_provenance(workspace_id);
        let reply = format!(
            "## Delivery Summary\nAll gates green.\n\n```json\n{}\n```",
            json!({
                "memoryAdmissionCandidates": [
                    {
                        "candidateSlug": "settled-pattern",
                        "title": "Bounded convergence receipts",
                        "targetPath": "Contexts/Decisions/bounded-loop.md",
                        "project": "heterarchy",
                        "tags": ["g5", "convergence"],
                        "markdownBody": "# Context\nRecorded #seq provenance cleanly.",
                        "disposition": "ADMITTED_AUTO",
                        "rationale": "Verified implementation pattern",
                        "alexandriaType": "implementation_history"
                    },
                    {
                        "candidateSlug": "bad-long-filename",
                        "title": "Filename exceeds 48 chars",
                        "targetPath": format!("Contexts/Decisions/{}.md", "x".repeat(48)),
                        "markdownBody": "Should fail closed",
                        "disposition": "DEFERRED_TO_DECISION_INBOX",
                        "rationale": "Testing <48 char filename fence"
                    },
                    {
                        "candidateSlug": "settled-pattern",
                        "title": "Duplicate slug must fail closed",
                        "targetPath": "Contexts/Decisions/dup.md",
                        "markdownBody": "Duplicate slug",
                        "disposition": "REJECTED_EPHEMERAL",
                        "rationale": "Duplicate"
                    },
                    {
                        "candidateSlug": "adr-pending-review",
                        "title": "New wire contract needs ADR approval",
                        "targetPath": "Contexts/ADR/g5-wire-contract.md",
                        "tags": ["adr"],
                        "markdownBody": "# ADR\nPropose Decision Inbox review.",
                        "disposition": "DEFERRED_TO_DECISION_INBOX",
                        "rationale": "ADR-grade cross-repo wire change"
                    }
                ]
            })
        );

        let extracted = extract_synthesizer_settlement_candidates(&reply, provenance.clone());
        let batch = extracted
            .accepted_batch
            .as_ref()
            .ok_or("expected surviving valid batch")?;
        assert_eq!(batch.candidates.len(), 2);
        assert_eq!(
            batch.candidates[0].disposition,
            MemoryAdmissionDisposition::AdmittedAuto
        );
        assert_eq!(
            batch.candidates[1].disposition,
            MemoryAdmissionDisposition::DeferredToDecisionInbox
        );
        assert_eq!(extracted.rejected_candidates.len(), 2);
        assert_eq!(
            extracted.rejected_candidates[0].candidate_slug.as_deref(),
            Some("bad-long-filename")
        );
        assert_eq!(
            extracted.rejected_candidates[1].candidate_slug.as_deref(),
            Some("settled-pattern")
        );

        // Runtime workspace fence rejects cross-workspace provenance cleanly.
        let (_root, runtime) = open_test_runtime("g5-synth-scope")?;
        let wrong_ws =
            WorkspaceId::from_uuid(Uuid::from_u128(0xF599_0000_0000_7000_8000_0000_0000_0099));
        let fenced_out =
            runtime.prepare_synthesizer_settlement_memory_batch(wrong_ws, &reply, provenance);
        assert!(fenced_out.accepted_batch.is_none());
        assert!(fenced_out.malformed_payload_reason.is_some());
        Ok(())
    }

    #[test]
    fn malformed_synthesizer_payload_never_blocks_settlement() {
        let provenance =
            sample_provenance(Uuid::from_u128(0xF503_0000_0000_7000_8000_0000_0000_0003));
        let truncated =
            "## Summary\n```json\n{\"memoryAdmissionCandidates\": [{\"candidateSlug\": \"broken\"";
        let outcome = extract_synthesizer_settlement_candidates(truncated, provenance.clone());
        assert!(outcome.accepted_batch.is_none());
        assert!(outcome.malformed_payload_reason.is_some());

        let plain_prose = "## Summary\nDelivered work cleanly without proposing memory notes.";
        let empty = extract_synthesizer_settlement_candidates(plain_prose, provenance);
        assert!(empty.accepted_batch.is_none());
        assert!(empty.rejected_candidates.is_empty());
        assert!(empty.malformed_payload_reason.is_none());
    }
}

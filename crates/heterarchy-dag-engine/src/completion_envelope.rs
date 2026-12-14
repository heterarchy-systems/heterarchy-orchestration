//! Mechanical completion proof gate (`S3`: "No Self-Reported Done").
//!
//! A `Worker` or `Verifier` round claiming `"Done"` in prose cannot transition
//! a DAG run to verified convergence (`CANDIDATE_READY` / `SETTLED`) without
//! mechanical completion evidence:
//! 1. [`TargetedTestReceipt`] with `exit_code == 0` and zero failed tests,
//! 2. [`CleanWorktreeProof`] with zero untracked or out-of-scope files,
//! 3. Non-empty, non-zero 64-hex `candidate_tree_blake3_hex` matching the
//!    expected candidate tree digest, and
//! 4. Every declared acceptance criterion mapped to [`CriterionProofStatus::Met`]
//!    with zero `Unmet` or `Unobserved` entries.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

/// Mechanical execution receipt proving targeted verification commands ran and exited cleanly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetedTestReceipt {
    pub command: String,
    pub exit_code: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passed_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

/// Mechanical worktree cleanliness proof asserting zero untracked or out-of-scope litter.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CleanWorktreeProof {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub untracked_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub out_of_scope_files: Vec<String>,
}

impl CleanWorktreeProof {
    /// Returns `true` strictly when both untracked and out-of-scope file lists are empty.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.untracked_files.is_empty() && self.out_of_scope_files.is_empty()
    }
}

/// Evaluation state of one acceptance criterion inside a mechanical completion proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CriterionProofStatus {
    Met,
    Unmet,
    Unobserved,
}

/// One mechanically observed acceptance criterion inside [`CompletionEnvelopeContract`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CriterionProofEntry {
    pub criterion_id: String,
    pub status: CriterionProofStatus,
    #[serde(default)]
    pub evidence: String,
}

/// Fail-closed completion envelope evaluated before a round may enter verified convergence.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompletionEnvelopeContract {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_tree_blake3_hex: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_tree_blake3_hex: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_receipt: Option<TargetedTestReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_proof: Option<CleanWorktreeProof>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_criteria: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub observed_criteria: Vec<CriterionProofEntry>,
    #[serde(default)]
    pub self_reported_summary: String,
}

/// Specific mechanical invariant violation preventing self-reported completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompletionEnvelopeFailure {
    MissingTestReceipt,
    EmptyTestCommand,
    TestsFailed {
        exit_code: i32,
        failed_count: Option<u32>,
    },
    MissingWorktreeProof,
    DirtyWorktree {
        untracked_files: Vec<String>,
        out_of_scope_files: Vec<String>,
    },
    MissingOrInvalidTreeDigest,
    TreeDigestMismatch {
        candidate: String,
        expected: String,
    },
    UnmetOrMissingCriteria {
        missing: Vec<String>,
        unmet: Vec<String>,
        unobserved: Vec<String>,
    },
}

impl fmt::Display for CompletionEnvelopeFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingTestReceipt => {
                formatter.write_str("missing targeted test execution receipt (exit_code == 0)")
            }
            Self::EmptyTestCommand => formatter.write_str("targeted test receipt command is empty"),
            Self::TestsFailed {
                exit_code,
                failed_count,
            } => write!(
                formatter,
                "targeted test receipt failed (exit_code={exit_code}, failed_count={failed_count:?})"
            ),
            Self::MissingWorktreeProof => formatter.write_str("missing clean worktree proof"),
            Self::DirtyWorktree {
                untracked_files,
                out_of_scope_files,
            } => write!(
                formatter,
                "dirty worktree rejected (untracked={}, out_of_scope={})",
                untracked_files.len(),
                out_of_scope_files.len()
            ),
            Self::MissingOrInvalidTreeDigest => {
                formatter.write_str("missing or invalid non-zero 64-hex candidate_tree_blake3_hex")
            }
            Self::TreeDigestMismatch {
                candidate,
                expected,
            } => write!(
                formatter,
                "candidate_tree_blake3_hex {candidate} does not match expected tree {expected}"
            ),
            Self::UnmetOrMissingCriteria {
                missing,
                unmet,
                unobserved,
            } => write!(
                formatter,
                "acceptance criteria incomplete (missing={missing:?}, unmet={unmet:?}, unobserved={unobserved:?})"
            ),
        }
    }
}

/// Verified mechanical completion receipt produced only when all `S3` proofs pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedCompletionReceipt {
    pub candidate_tree_blake3_hex: String,
    pub test_command: String,
    pub verified_criteria_count: usize,
}

impl CompletionEnvelopeContract {
    /// Verify all mechanical completion proofs fail-closed.
    ///
    /// Prose `self_reported_summary` (e.g. `"Done"`) is never sufficient by itself.
    ///
    /// # Errors
    /// Returns every violated [`CompletionEnvelopeFailure`] preventing convergence.
    pub fn verify(&self) -> Result<VerifiedCompletionReceipt, Vec<CompletionEnvelopeFailure>> {
        let mut failures = Vec::new();
        let mut verified_command = String::new();

        match self.test_receipt.as_ref() {
            None => failures.push(CompletionEnvelopeFailure::MissingTestReceipt),
            Some(receipt) => {
                let cmd = receipt.command.trim();
                if cmd.is_empty() {
                    failures.push(CompletionEnvelopeFailure::EmptyTestCommand);
                } else {
                    cmd.clone_into(&mut verified_command);
                }
                if receipt.exit_code != 0 || receipt.failed_count.is_some_and(|n| n > 0) {
                    failures.push(CompletionEnvelopeFailure::TestsFailed {
                        exit_code: receipt.exit_code,
                        failed_count: receipt.failed_count,
                    });
                }
            }
        }

        match self.worktree_proof.as_ref() {
            None => failures.push(CompletionEnvelopeFailure::MissingWorktreeProof),
            Some(proof) if !proof.is_clean() => {
                failures.push(CompletionEnvelopeFailure::DirtyWorktree {
                    untracked_files: proof.untracked_files.clone(),
                    out_of_scope_files: proof.out_of_scope_files.clone(),
                });
            }
            Some(_) => {}
        }

        let verified_tree = verify_tree_digests(
            self.candidate_tree_blake3_hex.as_deref(),
            self.expected_tree_blake3_hex.as_deref(),
            &mut failures,
        );

        let verified_criteria_count = verify_acceptance_criteria(
            &self.required_criteria,
            &self.observed_criteria,
            &mut failures,
        );

        if failures.is_empty() {
            Ok(VerifiedCompletionReceipt {
                candidate_tree_blake3_hex: verified_tree,
                test_command: verified_command,
                verified_criteria_count,
            })
        } else {
            Err(failures)
        }
    }
}

/// Format mechanical [`CompletionEnvelopeFailure`]s into structured feedback lines
/// suitable for rework routing or human-review escalation.
#[must_use]
pub fn format_completion_envelope_failures(failures: &[CompletionEnvelopeFailure]) -> String {
    failures
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

/// Validate a non-zero lowercase 64-character hexadecimal BLAKE3 digest string.
#[must_use]
pub fn normalize_non_zero_64_hex(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() != 64 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let lowered = trimmed.to_ascii_lowercase();
    if lowered.bytes().all(|b| b == b'0') {
        return None;
    }
    Some(lowered)
}

fn verify_tree_digests(
    candidate_raw: Option<&str>,
    expected_raw: Option<&str>,
    failures: &mut Vec<CompletionEnvelopeFailure>,
) -> String {
    let Some(candidate) = candidate_raw.and_then(normalize_non_zero_64_hex) else {
        failures.push(CompletionEnvelopeFailure::MissingOrInvalidTreeDigest);
        return String::new();
    };
    let Some(expected) = expected_raw.and_then(normalize_non_zero_64_hex) else {
        failures.push(CompletionEnvelopeFailure::MissingOrInvalidTreeDigest);
        return String::new();
    };
    if candidate != expected {
        failures.push(CompletionEnvelopeFailure::TreeDigestMismatch {
            candidate: candidate.clone(),
            expected,
        });
    }
    candidate
}

fn verify_acceptance_criteria(
    required_criteria: &[String],
    observed_criteria: &[CriterionProofEntry],
    failures: &mut Vec<CompletionEnvelopeFailure>,
) -> usize {
    let mut observed_map: BTreeMap<&str, CriterionProofStatus> = BTreeMap::new();
    let mut unmet = BTreeSet::new();
    let mut unobserved = BTreeSet::new();

    for entry in observed_criteria {
        let id = entry.criterion_id.trim();
        if id.is_empty() {
            continue;
        }
        observed_map.insert(id, entry.status);
        match entry.status {
            CriterionProofStatus::Met => {}
            CriterionProofStatus::Unmet => {
                unmet.insert(id.to_owned());
            }
            CriterionProofStatus::Unobserved => {
                unobserved.insert(id.to_owned());
            }
        }
    }

    let mut missing = Vec::new();
    let mut met_count = 0usize;
    for req_id in required_criteria {
        let id = req_id.trim();
        if id.is_empty() {
            continue;
        }
        match observed_map.get(id) {
            Some(CriterionProofStatus::Met) => met_count = met_count.saturating_add(1),
            Some(CriterionProofStatus::Unmet) => {
                unmet.insert(id.to_owned());
            }
            Some(CriterionProofStatus::Unobserved) => {
                unobserved.insert(id.to_owned());
            }
            None => missing.push(id.to_owned()),
        }
    }

    if !missing.is_empty() || !unmet.is_empty() || !unobserved.is_empty() {
        failures.push(CompletionEnvelopeFailure::UnmetOrMissingCriteria {
            missing,
            unmet: unmet.into_iter().collect(),
            unobserved: unobserved.into_iter().collect(),
        });
    }
    met_count
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawCompletionEnvelopeBlock {
    #[serde(default)]
    candidate_tree_blake3_hex: Option<String>,
    #[serde(default)]
    test_receipt: Option<TargetedTestReceipt>,
    #[serde(default)]
    worktree_proof: Option<CleanWorktreeProof>,
    #[serde(default)]
    observed_criteria: Vec<CriterionProofEntry>,
}

/// Extract an optional fenced ```` ```completion-envelope ```` JSON block from
/// a turn's prose output and bind it against the host-observed candidate tree
/// digest and required criteria list.
///
/// If no valid block is present (e.g. a prose-only `"Done"` turn), returns a
/// [`CompletionEnvelopeContract`] lacking mechanical receipts that fails closed
/// on [`CompletionEnvelopeContract::verify`].
#[must_use]
pub fn extract_completion_envelope_from_output(
    output: &str,
    expected_tree_blake3_hex: Option<&str>,
    required_criteria: &[String],
) -> CompletionEnvelopeContract {
    let mut contract = CompletionEnvelopeContract {
        expected_tree_blake3_hex: expected_tree_blake3_hex.map(str::to_owned),
        required_criteria: required_criteria.to_vec(),
        self_reported_summary: output.trim().to_owned(),
        ..CompletionEnvelopeContract::default()
    };
    let Some(json_slice) = extract_fenced_json_block(output, "completion-envelope") else {
        return contract;
    };
    if let Ok(parsed) = serde_json::from_str::<RawCompletionEnvelopeBlock>(json_slice) {
        contract.candidate_tree_blake3_hex = parsed.candidate_tree_blake3_hex;
        contract.test_receipt = parsed.test_receipt;
        contract.worktree_proof = parsed.worktree_proof;
        contract.observed_criteria = parsed.observed_criteria;
    }
    contract
}

fn extract_fenced_json_block<'a>(text: &'a str, tag: &str) -> Option<&'a str> {
    let marker = format!("```{tag}");
    let start_idx = text.find(&marker)?;
    let after_marker = &text[start_idx + marker.len()..];
    let newline_idx = after_marker.find('\n')?;
    let body = &after_marker[newline_idx + 1..];
    let end_idx = body.find("\n```").or_else(|| body.find("```"))?;
    Some(body[..end_idx].trim())
}

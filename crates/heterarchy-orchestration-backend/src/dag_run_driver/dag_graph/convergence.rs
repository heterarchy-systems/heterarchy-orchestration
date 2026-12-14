//! `G4` Reviewer fast-fail gate, `S3` mechanical completion envelope binding,
//! and attempt-independent worktree/output tree digest helpers for `dag_graph`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use heterarchy_dag_engine::{
    CompletionEnvelopeContract, NodeCandidate, ReviewerVerdictKind,
    extract_completion_envelope_from_output,
};
use heterarchy_execution_substrate::QuiescenceTracker;
use heterarchy_orchestration_runtime::dag_run_autonomous::classify_verifier_assessment;
use heterarchy_orchestration_runtime::dag_run_dispatcher::TurnHandoffDispatchHint;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::dag_run_driver::anchor::compute_tree_diff_digest;
use crate::dag_run_driver::context::{DagRunDriverContext, DriverMemberSlot, DriverTurnOutcome};

/// Aggregated result of running the read-only `Reviewer` fast-fail gate prior to `Verifier`.
#[derive(Debug, Clone)]
pub(super) struct ReviewerGateOutcome {
    pub(super) verdict: ReviewerVerdictKind,
    pub(super) defective_names: BTreeSet<String>,
    pub(super) rejection_summary: Option<String>,
}

/// Dispatch read-only `Reviewer` slots before heavy `Verifier` execution.
///
/// Any failed reviewer turn or `REJECTED`/`NEEDS_CHANGES` verdict short-circuits
/// verification so `Verifier` is never invoked during the failing round.
pub(super) async fn run_reviewer_fast_fail_gate(
    ctx: &DagRunDriverContext,
    quiescence: &QuiescenceTracker,
    reviewers: &[DriverMemberSlot],
    all_author_names: &[String],
    round_ordinal: u32,
) -> ReviewerGateOutcome {
    if reviewers.is_empty() {
        return ReviewerGateOutcome {
            verdict: ReviewerVerdictKind::Skipped,
            defective_names: BTreeSet::new(),
            rejection_summary: None,
        };
    }

    let mut join_set = JoinSet::new();
    for reviewer in reviewers.iter().cloned() {
        let ctx = ctx.clone();
        let quiescence = quiescence.clone();
        join_set.spawn(async move {
            let _guard = quiescence.track_in_flight_turn();
            ctx.set_next_turn_handoff_hint(
                reviewer.member_id,
                TurnHandoffDispatchHint {
                    round_ordinal,
                    attempt_ordinal: 1,
                    write_files: Vec::new(),
                    rejection_feedback: Vec::new(),
                },
            );
            if !ctx.is_member_wake_queued(reviewer.member_id).await {
                let header = format!("@{}", reviewer.roster_name);
                let _ = ctx
                    .post_event_chunks(
                        None,
                        &header,
                        &format!(
                            "Review round {round_ordinal} worker output before heavy verification. Respond with VERDICT: APPROVED or VERDICT: NEEDS_CHANGES with actionable defects."
                        ),
                        "\n",
                        None,
                    )
                    .await;
            }
            let turn = ctx.dispatch_member_turn(&reviewer).await;
            (reviewer, turn)
        });
    }

    let mut defective_names = BTreeSet::new();
    let mut rejection_summaries = Vec::new();
    let mut approved_count = 0usize;

    while let Some(joined) = join_set.join_next().await {
        let Ok((reviewer, turn)) = joined else {
            continue;
        };
        if turn.outcome != DriverTurnOutcome::Done {
            rejection_summaries.push(format!(
                "reviewer @{} turn failed ({:?})",
                reviewer.roster_name, turn.outcome
            ));
            continue;
        }
        let assessment = classify_verifier_assessment(
            &turn.clean_output,
            all_author_names,
            &reviewer.roster_name,
        );
        if assessment.passed && assessment.fix_targets.is_empty() {
            approved_count += 1;
        } else {
            for target in assessment.fix_targets {
                defective_names.insert(target);
            }
            let reason = assessment.rationale.trim();
            if !reason.is_empty() {
                rejection_summaries.push(reason.to_owned());
            }
        }
    }

    if !rejection_summaries.is_empty() || !defective_names.is_empty() || approved_count == 0 {
        if defective_names.is_empty() {
            for name in all_author_names {
                defective_names.insert(name.clone());
            }
        }
        let summary = if rejection_summaries.is_empty() {
            "reviewer rejected wave candidate before verification".to_owned()
        } else {
            rejection_summaries.join("; ")
        };
        ReviewerGateOutcome {
            verdict: ReviewerVerdictKind::Rejected,
            defective_names,
            rejection_summary: Some(summary),
        }
    } else {
        ReviewerGateOutcome {
            verdict: ReviewerVerdictKind::Approved,
            defective_names: BTreeSet::new(),
            rejection_summary: None,
        }
    }
}

/// Compute an attempt-independent candidate tree BLAKE3 hex digest and diff digest hex.
///
/// Prefers the live worktree tree digest whenever the worktree diverged from baseline;
/// otherwise hashes `(node_id, trimmed_output)` without mixing `attempt_ordinal` so `S4`
/// spin/oscillation detection catches identical outputs or ping-pong reversals accurately.
pub(super) async fn compute_round_tree_and_diff_hex(
    ctx: &DagRunDriverContext,
    candidates: &[NodeCandidate],
    author_outputs: &BTreeMap<Uuid, String>,
) -> (String, Option<String>) {
    let tree_bytes = match ctx.capture_converged_anchor().await {
        Some((_, worktree_tree)) if worktree_tree != ctx.baseline_tree_blake3 => worktree_tree,
        _ => compute_attempt_independent_output_tree(candidates, author_outputs),
    };
    let diff_bytes = compute_tree_diff_digest(&ctx.baseline_tree_blake3, &tree_bytes);
    (encode_hex_32(tree_bytes), Some(encode_hex_32(diff_bytes)))
}

/// Extract and fail-closed bind a round's [`CompletionEnvelopeContract`] (`S3`).
///
/// Only independent `Verifier` outputs may satisfy `CompletionEnvelopeContract`
/// (Worker/Helper self-reported completion envelopes are never trusted); always
/// binds `expected_tree_blake3_hex` to the orchestrator-observed candidate tree
/// digest and `required_criteria` to the run's declared acceptance criteria IDs,
/// and returns an empty failing contract when only self-reported prose `"Done"`
/// is present.
pub(super) fn build_round_completion_envelope(
    verifier_outputs: &[String],
    candidate_tree_hex: &str,
    required_criteria: &[String],
) -> CompletionEnvelopeContract {
    let has_envelope_evidence = |contract: &CompletionEnvelopeContract| {
        contract.test_receipt.is_some()
            || contract.worktree_proof.is_some()
            || contract.candidate_tree_blake3_hex.is_some()
            || !contract.observed_criteria.is_empty()
    };
    verifier_outputs
        .iter()
        .map(|output| {
            extract_completion_envelope_from_output(
                output,
                Some(candidate_tree_hex),
                required_criteria,
            )
        })
        .find(has_envelope_evidence)
        .unwrap_or_else(|| CompletionEnvelopeContract {
            expected_tree_blake3_hex: Some(candidate_tree_hex.to_owned()),
            required_criteria: required_criteria.to_vec(),
            ..CompletionEnvelopeContract::default()
        })
}

fn compute_attempt_independent_output_tree(
    candidates: &[NodeCandidate],
    author_outputs: &BTreeMap<Uuid, String>,
) -> [u8; 32] {
    let mut sorted_ids: Vec<Uuid> = candidates.iter().map(|c| c.node_id).collect();
    sorted_ids.sort();
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"heterarchy.dag.convergence-round-tree.v1\0");
    for node_id in sorted_ids {
        hasher.update(node_id.as_bytes());
        if let Some(output) = author_outputs.get(&node_id) {
            hasher.update(output.trim().as_bytes());
        }
        hasher.update(b"\0");
    }
    let mut digest = *hasher.finalize().as_bytes();
    if digest.iter().all(|&byte| byte == digest[0]) {
        digest[0] = digest[0].wrapping_add(1);
    }
    digest
}

pub(super) fn encode_hex_32(bytes: [u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for byte in bytes {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

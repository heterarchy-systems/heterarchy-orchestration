//! Optimistic batch verification with deterministic sequential cumulative fallback
//! (`P_max <= 2W` pass bound) serialized per workspace via [`VerificationQueue`].

use std::collections::BTreeSet;
use std::future::Future;

use heterarchy_execution_substrate::VerificationQueue;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

/// Candidate output produced by one completed DAG node awaiting wave verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeCandidate {
    #[serde(with = "crate::uuid_serde")]
    pub node_id: Uuid,
    pub attempt_ordinal: u32,
    pub candidate_tree_blake3: [u8; 32],
    #[serde(default)]
    pub written_paths: Vec<String>,
}

/// Structured failure summary returned by a verification command pass.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationFailure {
    pub summary: String,
    pub exit_code: Option<i32>,
}

/// Verdict of a single workspace verification pass over a cumulative slice of candidates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchPassVerdict {
    Passed { verified_tree_blake3: [u8; 32] },
    Failed(VerificationFailure),
}

/// Forge-transport-decoupled async verification port driving workspace patch application,
/// command execution, and deterministic baseline/prefix rollback.
pub trait BatchVerificationPort: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Restore the workspace to the wave baseline preimage (empty accepted prefix).
    fn rollback_to_baseline(&self) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Restore the workspace to the exact cumulative accepted prefix
    /// (`baseline + accepted_prefix` in order) after a single fallback candidate fails.
    fn rollback_to_prefix(
        &self,
        accepted_prefix: &[NodeCandidate],
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Apply `candidates` onto the baseline preimage (optimistic wave or cumulative prefix
    /// plus trial candidate) and execute the verification suite.
    fn apply_and_verify(
        &self,
        candidates: &[NodeCandidate],
    ) -> impl Future<Output = Result<BatchPassVerdict, Self::Error>> + Send;
}

/// Per-node verification outcome produced by [`verify_wave_with_fallback`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum NodeVerificationStatus {
    Accepted,
    Rejected { failure: VerificationFailure },
}

/// Ordered verification verdict for one node in the wave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeVerificationOutcome {
    #[serde(with = "crate::uuid_serde")]
    pub node_id: Uuid,
    pub attempt_ordinal: u32,
    pub status: NodeVerificationStatus,
}

/// Rejected node candidate plus its isolating verification failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectedNodeCandidate {
    pub candidate: NodeCandidate,
    pub failure: VerificationFailure,
}

/// Deterministic wave verification report proving the `P_max <= 2W` pass bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaveVerificationReport {
    pub wave_size: usize,
    pub passes_executed: usize,
    pub max_passes_bound: usize,
    pub used_fallback: bool,
    pub optimistic_batch_failure: Option<VerificationFailure>,
    pub accepted: Vec<NodeCandidate>,
    pub rejected: Vec<RejectedNodeCandidate>,
    pub final_verified_tree_blake3: Option<[u8; 32]>,
    pub outcomes: Vec<NodeVerificationOutcome>,
}

/// Errors returned by [`verify_wave_with_fallback`].
#[derive(Debug, Error)]
pub enum WaveVerificationError<E> {
    #[error("wave contains duplicate candidate node_id {node_id}")]
    DuplicateCandidateNodeId { node_id: Uuid },
    #[error("verification queue unavailable: {0}")]
    QueueUnavailable(&'static str),
    #[error("verification port error: {0}")]
    Port(#[source] E),
}

/// Verify a completed wave of `W >= 1` node candidates under the workspace's serial
/// [`VerificationQueue`] lock using optimistic batch verification plus deterministic
/// sequential cumulative fallback (`passes_executed <= 1 + W <= 2W`).
///
/// - When `W == 1`, executes 1 direct pass and rolls back to baseline on failure.
/// - When `W > 1`, executes 1 optimistic combined batch pass over all `W` candidates.
///   If it passes, all `W` candidates are accepted in 1 pass.
/// - If the combined pass fails, rolls back to the baseline preimage and tests each
///   candidate cumulatively in wave order (`[accepted_prefix..., candidate_i]`):
///   passing candidates remain in the cumulative prefix; failing candidates roll back
///   to `accepted_prefix` and are marked rejected/retryable without discarding healthy
///   sibling work.
///
/// # Errors
/// Fails closed on duplicate wave candidate IDs, verification queue lock errors, or
/// underlying [`BatchVerificationPort`] transport/rollback errors.
pub async fn verify_wave_with_fallback<K, P>(
    workspace_id: K,
    verification_queue: &VerificationQueue<K>,
    port: &P,
    candidates: &[NodeCandidate],
) -> Result<WaveVerificationReport, WaveVerificationError<P::Error>>
where
    K: Ord,
    P: BatchVerificationPort,
{
    let mut seen_ids = BTreeSet::new();
    for candidate in candidates {
        if !seen_ids.insert(candidate.node_id) {
            return Err(WaveVerificationError::DuplicateCandidateNodeId {
                node_id: candidate.node_id,
            });
        }
    }

    let wave_size = candidates.len();
    if wave_size == 0 {
        return Ok(WaveVerificationReport {
            wave_size: 0,
            passes_executed: 0,
            max_passes_bound: 0,
            used_fallback: false,
            optimistic_batch_failure: None,
            accepted: Vec::new(),
            rejected: Vec::new(),
            final_verified_tree_blake3: None,
            outcomes: Vec::new(),
        });
    }

    let _permit = verification_queue
        .acquire_workspace_permit(workspace_id)
        .await
        .map_err(WaveVerificationError::QueueUnavailable)?;

    let max_passes_bound = wave_size.saturating_mul(2);

    if wave_size == 1 {
        return verify_single_candidate(port, &candidates[0], max_passes_bound).await;
    }

    // Step 1: Optimistic combined batch pass across all W candidates.
    let optimistic_failure = match port
        .apply_and_verify(candidates)
        .await
        .map_err(WaveVerificationError::Port)?
    {
        BatchPassVerdict::Passed {
            verified_tree_blake3,
        } => {
            let outcomes = candidates
                .iter()
                .map(|candidate| NodeVerificationOutcome {
                    node_id: candidate.node_id,
                    attempt_ordinal: candidate.attempt_ordinal,
                    status: NodeVerificationStatus::Accepted,
                })
                .collect();
            return Ok(WaveVerificationReport {
                wave_size,
                passes_executed: 1,
                max_passes_bound,
                used_fallback: false,
                optimistic_batch_failure: None,
                accepted: candidates.to_vec(),
                rejected: Vec::new(),
                final_verified_tree_blake3: Some(verified_tree_blake3),
                outcomes,
            });
        }
        BatchPassVerdict::Failed(failure) => failure,
    };

    // Step 2: Roll back to baseline preimage and execute sequential cumulative fallback.
    run_sequential_cumulative_fallback(port, candidates, optimistic_failure, max_passes_bound).await
}

async fn verify_single_candidate<P: BatchVerificationPort>(
    port: &P,
    single: &NodeCandidate,
    max_passes_bound: usize,
) -> Result<WaveVerificationReport, WaveVerificationError<P::Error>> {
    let verdict = port
        .apply_and_verify(std::slice::from_ref(single))
        .await
        .map_err(WaveVerificationError::Port)?;
    match verdict {
        BatchPassVerdict::Passed {
            verified_tree_blake3,
        } => Ok(WaveVerificationReport {
            wave_size: 1,
            passes_executed: 1,
            max_passes_bound,
            used_fallback: false,
            optimistic_batch_failure: None,
            accepted: vec![single.clone()],
            rejected: Vec::new(),
            final_verified_tree_blake3: Some(verified_tree_blake3),
            outcomes: vec![NodeVerificationOutcome {
                node_id: single.node_id,
                attempt_ordinal: single.attempt_ordinal,
                status: NodeVerificationStatus::Accepted,
            }],
        }),
        BatchPassVerdict::Failed(failure) => {
            port.rollback_to_baseline()
                .await
                .map_err(WaveVerificationError::Port)?;
            Ok(WaveVerificationReport {
                wave_size: 1,
                passes_executed: 1,
                max_passes_bound,
                used_fallback: false,
                optimistic_batch_failure: None,
                accepted: Vec::new(),
                rejected: vec![RejectedNodeCandidate {
                    candidate: single.clone(),
                    failure: failure.clone(),
                }],
                final_verified_tree_blake3: None,
                outcomes: vec![NodeVerificationOutcome {
                    node_id: single.node_id,
                    attempt_ordinal: single.attempt_ordinal,
                    status: NodeVerificationStatus::Rejected { failure },
                }],
            })
        }
    }
}

async fn run_sequential_cumulative_fallback<P: BatchVerificationPort>(
    port: &P,
    candidates: &[NodeCandidate],
    optimistic_failure: VerificationFailure,
    max_passes_bound: usize,
) -> Result<WaveVerificationReport, WaveVerificationError<P::Error>> {
    port.rollback_to_baseline()
        .await
        .map_err(WaveVerificationError::Port)?;

    let wave_size = candidates.len();
    let mut passes_executed: usize = 1;
    let mut accepted_prefix: Vec<NodeCandidate> = Vec::with_capacity(wave_size);
    let mut rejected: Vec<RejectedNodeCandidate> = Vec::new();
    let mut outcomes: Vec<NodeVerificationOutcome> = Vec::with_capacity(wave_size);
    let mut final_verified_tree_blake3: Option<[u8; 32]> = None;

    for candidate in candidates {
        let mut trial = Vec::with_capacity(accepted_prefix.len() + 1);
        trial.extend_from_slice(&accepted_prefix);
        trial.push(candidate.clone());

        passes_executed = passes_executed.saturating_add(1);
        match port
            .apply_and_verify(&trial)
            .await
            .map_err(WaveVerificationError::Port)?
        {
            BatchPassVerdict::Passed {
                verified_tree_blake3,
            } => {
                accepted_prefix.push(candidate.clone());
                final_verified_tree_blake3 = Some(verified_tree_blake3);
                outcomes.push(NodeVerificationOutcome {
                    node_id: candidate.node_id,
                    attempt_ordinal: candidate.attempt_ordinal,
                    status: NodeVerificationStatus::Accepted,
                });
            }
            BatchPassVerdict::Failed(failure) => {
                port.rollback_to_prefix(&accepted_prefix)
                    .await
                    .map_err(WaveVerificationError::Port)?;
                rejected.push(RejectedNodeCandidate {
                    candidate: candidate.clone(),
                    failure: failure.clone(),
                });
                outcomes.push(NodeVerificationOutcome {
                    node_id: candidate.node_id,
                    attempt_ordinal: candidate.attempt_ordinal,
                    status: NodeVerificationStatus::Rejected { failure },
                });
            }
        }
    }

    Ok(WaveVerificationReport {
        wave_size,
        passes_executed,
        max_passes_bound,
        used_fallback: true,
        optimistic_batch_failure: Some(optimistic_failure),
        accepted: accepted_prefix,
        rejected,
        final_verified_tree_blake3,
        outcomes,
    })
}

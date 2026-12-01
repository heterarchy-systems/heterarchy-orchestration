//! Bounded client for the Goal/DAG source reads.

use std::collections::BTreeSet;

use forge_domain::{
    DagHeadRevision, DagNodeId, DagNodeOrdinal, DagNodeRevision, DagRevisionNumber,
    ExecutionCommandId, GoalRevision, MAX_DAG_EDGES, MAX_DAG_NODE_VERIFICATION_PATHS,
    MAX_DAG_NODES, TimestampMillis,
};
use hyper::Method;
use hyper::header::HeaderValue;
use uuid::Uuid;

use super::super::{ClientError, OrchestrationHttpClient, canonical_identity};
use crate::wire::forge_reads::{
    DagCurrentQueryRequest, DagCurrentQueryResponse, DagCurrentWire, DagNodeReceiptQueryRequest,
    DagNodeReceiptQueryResponse, DagNodeWire, GoalGetQueryRequest, GoalGetQueryResponse,
    GoalListQueryRequest, GoalListQueryResponse, GoalWire,
};
use crate::wire::leadership::WorkspaceQueryScope;

const MAX_WORKSPACE_LOCATOR_BYTES: usize = 4096;
const MAX_GOAL_LIST_RESULTS: u32 = 100;

impl OrchestrationHttpClient {
    /// Observe the bounded Goal list for one exact Activity.
    ///
    /// # Errors
    /// Returns invalid input, a bounded transport error, a typed service
    /// rejection, or a protocol error for a response exceeding its bounds.
    pub async fn goal_list(
        &self,
        authorization: &HeaderValue,
        request: &GoalListQueryRequest,
    ) -> Result<GoalListQueryResponse, ClientError> {
        validate_common(&request.scope, request.session_id, request.activity_id)?;
        if request.limit == 0 || request.limit > MAX_GOAL_LIST_RESULTS {
            return Err(ClientError::InvalidRequest);
        }
        let response: GoalListQueryResponse = self
            .call(
                authorization,
                Method::POST,
                format!(
                    "/internal/v1/workspaces/{}/forge/goal-list",
                    request.scope.workspace_id
                ),
                Some(request),
                None,
            )
            .await?;
        if response.goals.len() > usize::try_from(request.limit).unwrap_or(usize::MAX)
            || !response
                .goals
                .iter()
                .all(|goal| valid_goal(goal, request.scope.workspace_id))
        {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }

    /// Observe one exact Goal row; a missing row returns `goal: null`.
    ///
    /// # Errors
    /// Returns invalid input, a bounded transport error, a typed service
    /// rejection, or a protocol error for an inconsistent response.
    pub async fn goal_get(
        &self,
        authorization: &HeaderValue,
        request: &GoalGetQueryRequest,
    ) -> Result<GoalGetQueryResponse, ClientError> {
        validate_common(&request.scope, request.session_id, request.activity_id)?;
        if request.goal_id.is_nil() {
            return Err(ClientError::InvalidRequest);
        }
        let response: GoalGetQueryResponse = self
            .call(
                authorization,
                Method::POST,
                format!(
                    "/internal/v1/workspaces/{}/forge/goal-get",
                    request.scope.workspace_id
                ),
                Some(request),
                None,
            )
            .await?;
        if let Some(goal) = &response.goal
            && (!valid_goal(goal, request.scope.workspace_id)
                || goal.goal_id != request.goal_id.to_string())
        {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }

    /// Observe the current DAG revision for one Goal; a missing DAG returns
    /// `dag: null`.
    ///
    /// # Errors
    /// Returns invalid input, a bounded transport error, a typed service
    /// rejection, or a protocol error for an inconsistent response.
    pub async fn dag_get_current(
        &self,
        authorization: &HeaderValue,
        request: &DagCurrentQueryRequest,
    ) -> Result<DagCurrentQueryResponse, ClientError> {
        validate_common(&request.scope, request.session_id, request.activity_id)?;
        if request.goal_id.is_nil() {
            return Err(ClientError::InvalidRequest);
        }
        let response: DagCurrentQueryResponse = self
            .call(
                authorization,
                Method::POST,
                format!(
                    "/internal/v1/workspaces/{}/forge/dag-get-current",
                    request.scope.workspace_id
                ),
                Some(request),
                None,
            )
            .await?;
        if let Some(dag) = &response.dag
            && !valid_dag(dag, request.goal_id)
        {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }

    /// Read the exact completion receipt and its separate local provider
    /// observation for one Forge DAG node attempt.
    ///
    /// # Errors
    /// Returns invalid input, bounded transport error, typed service rejection,
    /// or protocol error for a mismatched identity/evidence projection.
    pub async fn dag_node_receipt_get(
        &self,
        authorization: &HeaderValue,
        request: &DagNodeReceiptQueryRequest,
    ) -> Result<DagNodeReceiptQueryResponse, ClientError> {
        validate_dag_node_receipt_request(request)?;
        let response: DagNodeReceiptQueryResponse = self
            .call(
                authorization,
                Method::POST,
                format!(
                    "/internal/v1/workspaces/{}/forge/dag-node-receipt-get",
                    request.scope.workspace_id
                ),
                Some(request),
                None,
            )
            .await?;
        if !valid_dag_node_receipt_response(&response, request) {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }
}

#[allow(clippy::too_many_lines)]
fn valid_dag_node_receipt_response(
    response: &DagNodeReceiptQueryResponse,
    request: &DagNodeReceiptQueryRequest,
) -> bool {
    use crate::wire::forge_reads::{
        DagGoalSettlementWire as GoalSettlement, DagNodeAcceptanceWire as Acceptance,
        DagNodeProgressStateWire as ProgressState, DagNodeReceiptAttemptWire as Attempt,
        DagNodeReceiptHandoffWire as Handoff, DagNodeReceiptNodeStateWire as NodeState,
        DagNodeReceiptStateWire as ReceiptState, DagNodeReceiptWire as Receipt,
        DagNodeSettlementMissingEvidenceWire as Missing, ExecutionReadbackWire as Execution,
        ProviderModelObservationWire as ProviderObservation,
        ProviderSnapshotWire as ProviderSnapshot, StdoutCaptureWire as StdoutCapture,
    };

    let identity = &response.identity;
    if response.schema_version != 1
        || identity.scope != request.scope
        || identity.activity_id != request.activity_id
        || identity.goal_id != request.goal_id
        || identity.expected_goal_created_at_ms != request.expected_goal_created_at_ms
        || identity.expected_goal_revision != request.expected_goal_revision
        || identity.dag_revision != request.dag_revision
        || identity.node_id != request.node_id
        || identity.expected_node_revision != request.expected_node_revision
        || identity.completion_request_id != request.completion_request_id
        || identity.execution_id != request.execution_id
        || identity.provider_snapshot_id != request.provider_snapshot_id
    {
        return false;
    }

    let receipt_found = match &response.receipt {
        Receipt::Absent => false,
        Receipt::Found {
            state,
            request_digest,
            observed_at_ms,
            completed_node_revision,
        } => {
            if !valid_digest(request_digest) || *observed_at_ms < 0 {
                return false;
            }
            match state {
                ReceiptState::Pending if completed_node_revision.is_none() => true,
                ReceiptState::Sealed if completed_node_revision.is_some_and(|rev| rev > 0) => true,
                _ => return false,
            }
        }
    };

    match (&response.node_state, &response.receipt) {
        (NodeState::Unknown { reason }, Receipt::Absent)
            if !reason.trim().is_empty() && reason.len() <= 256 => {}
        (
            NodeState::Found { node },
            Receipt::Found {
                state,
                completed_node_revision,
                ..
            },
        ) => {
            let expected_revision = match state {
                ReceiptState::Pending => request.expected_node_revision,
                ReceiptState::Sealed => match completed_node_revision {
                    Some(revision) => *revision,
                    None => return false,
                },
            };
            if node.node_id != request.node_id
                || node.goal_id != request.goal_id
                || node.dag_revision != request.dag_revision
                || node.node_revision != expected_revision
                || node.updated_at_ms < 0
                || node.state.trim().is_empty()
            {
                return false;
            }
        }
        (NodeState::Unknown { reason }, Receipt::Found { .. })
            if !reason.trim().is_empty() && reason.len() <= 256 => {}
        _ => return false,
    }

    let bound_provider_snapshot = match &response.attempt {
        Attempt::Unknown {
            reason,
            provider_snapshot,
        } => {
            let snapshot_id = match provider_snapshot {
                ProviderSnapshot::Absent => None,
                ProviderSnapshot::CallerCorrelation { snapshot_id, .. } => Some(*snapshot_id),
            };
            match (&response.receipt, reason.as_str()) {
                (Receipt::Absent, _) => {
                    if snapshot_id.is_some() {
                        return false;
                    }
                }
                (Receipt::Found { .. }, "forge_execution_id_absent") => {
                    if request.execution_id.is_some() || snapshot_id != request.provider_snapshot_id
                    {
                        return false;
                    }
                }
                _ => return false,
            }
            snapshot_id
        }
        Attempt::ForgeExecution {
            execution_id,
            provider_snapshot,
        } => {
            if !receipt_found || Some(*execution_id) != request.execution_id {
                return false;
            }
            let snapshot_id = match provider_snapshot {
                ProviderSnapshot::Absent => None,
                ProviderSnapshot::CallerCorrelation { snapshot_id, .. } => Some(*snapshot_id),
            };
            if snapshot_id != request.provider_snapshot_id {
                return false;
            }
            snapshot_id
        }
    };

    match (&response.execution, request.execution_id, &response.receipt) {
        (Execution::Unknown { reason }, _, Receipt::Absent)
            if !reason.trim().is_empty() && reason.len() <= 256 => {}
        (Execution::Absent, None, Receipt::Found { .. }) => {}
        (Execution::Unknown { reason }, Some(_), Receipt::Found { .. })
            if !reason.trim().is_empty() && reason.len() <= 256 => {}
        (
            Execution::Found {
                record,
                stdout_capture: capture,
            },
            Some(execution_id),
            Receipt::Found { .. },
        ) => {
            if record.execution_id != execution_id
                || record.workspace_id != request.scope.workspace_id
                || record.activity_id != request.activity_id
                || record.revision <= 0
                || record.created_at_ms < 0
                || record.updated_at_ms < record.created_at_ms
                || record.terminal
                    != matches!(
                        record.state,
                        crate::wire::forge_reads::ForgeExecutionStateWire::Completed
                            | crate::wire::forge_reads::ForgeExecutionStateWire::Failed
                            | crate::wire::forge_reads::ForgeExecutionStateWire::TimedOut
                            | crate::wire::forge_reads::ForgeExecutionStateWire::Cancelled
                            | crate::wire::forge_reads::ForgeExecutionStateWire::Interrupted
                    )
                || record.terminal != record.outcome.is_some()
            {
                return false;
            }
            if let Some(provenance) = &record.provenance
                && (provenance.goal_id != request.goal_id
                    || provenance.goal_revision != request.expected_goal_revision
                    || provenance.dag_revision != request.dag_revision
                    || provenance.node_id != request.node_id
                    || provenance.node_revision != request.expected_node_revision)
            {
                return false;
            }
            if let Some(verification) = &record.verification
                && (verification.execution_id != execution_id
                    || verification.workspace_id != request.scope.workspace_id
                    || verification.revision <= 0
                    || verification.created_at_ms < 0
                    || verification.updated_at_ms < verification.created_at_ms
                    || verification.requirements.iter().any(|requirement| {
                        requirement.execution_id != execution_id
                            || requirement.goal_id != request.goal_id
                            || requirement.goal_revision != request.expected_goal_revision
                    }))
            {
                return false;
            }
            match capture {
                StdoutCapture::Unknown { reason } if reason.trim().is_empty() => return false,
                StdoutCapture::Complete {
                    digest_algorithm: _,
                    digest,
                    captured_bytes,
                    total_bytes,
                    truncated,
                } if !valid_digest(digest) || captured_bytes != total_bytes || *truncated => {
                    return false;
                }
                StdoutCapture::CapturedPrefix {
                    digest_algorithm: _,
                    digest,
                    captured_bytes,
                    total_bytes,
                    truncated,
                } if !valid_digest(digest) || captured_bytes > total_bytes || !*truncated => {
                    return false;
                }
                _ => {}
            }
        }
        _ => return false,
    }

    let node_failed = matches!(
        &response.node_state,
        NodeState::Found { node }
            if matches!(node.lifecycle, crate::wire::forge_reads::DagNodeLifecycleWire::Failed)
    );
    let forge_execution_failed = match &response.execution {
        Execution::Found { record, .. } => {
            matches!(
                record.state,
                crate::wire::forge_reads::ForgeExecutionStateWire::Failed
                    | crate::wire::forge_reads::ForgeExecutionStateWire::TimedOut
                    | crate::wire::forge_reads::ForgeExecutionStateWire::Cancelled
                    | crate::wire::forge_reads::ForgeExecutionStateWire::Interrupted
            ) || record.outcome.as_ref().is_some_and(|outcome| {
                outcome.status != crate::wire::forge_reads::ExecutionCompletionWire::Exited
                    || outcome.exit_code != Some(0)
            }) || record.verification.as_ref().is_some_and(|verification| {
                verification.disposition
                    == Some(crate::wire::forge_reads::VerificationDispositionWire::Rejected)
            })
        }
        _ => false,
    };
    let provider_process_state = match &response.provider_observation {
        ProviderObservation::Unknown { process_state, .. }
        | ProviderObservation::Found { process_state, .. } => Some(*process_state),
        _ => None,
    };
    let provider_failed = match &response.provider_observation {
        ProviderObservation::Found {
            model_mismatch: true,
            ..
        } => true,
        ProviderObservation::Found {
            process_state,
            exit_code,
            ..
        }
        | ProviderObservation::Unknown {
            process_state,
            exit_code,
            ..
        } => {
            matches!(
                process_state,
                crate::wire::forge_reads::ProviderProcessStateWire::Exited
            ) && exit_code.is_some_and(|code| code != 0)
        }
        _ => false,
    };
    let node_state = response.node_progress.state;
    match (&response.receipt, node_state) {
        (Receipt::Absent, ProgressState::Unknown) => {
            if !response
                .node_progress
                .missing_evidence
                .contains(&Missing::ForgeReceipt)
                || !matches!(&response.handoff, Handoff::Unknown { .. })
                || !matches!(&response.node_acceptance, Acceptance::Unknown { reason } if reason == "no_node_scoped_gate_receipt")
                || !matches!(
                    &response.goal_settlement,
                    GoalSettlement::Absent {
                        attempt_proof: false,
                        ..
                    }
                )
            {
                return false;
            }
        }
        (
            Receipt::Found {
                state: ReceiptState::Pending,
                ..
            },
            ProgressState::Pending,
        )
        | (
            Receipt::Found {
                state: ReceiptState::Pending,
                ..
            },
            ProgressState::Running,
        )
        | (
            Receipt::Found {
                state: ReceiptState::Pending,
                ..
            },
            ProgressState::Stopped,
        )
        | (
            Receipt::Found {
                state: ReceiptState::Pending,
                ..
            },
            ProgressState::Failed,
        )
        | (
            Receipt::Found {
                state: ReceiptState::Pending,
                ..
            },
            ProgressState::Unknown,
        ) => {
            if !response
                .node_progress
                .missing_evidence
                .contains(&Missing::ForgeReceipt)
            {
                return false;
            }
        }
        (
            Receipt::Found {
                state: ReceiptState::Sealed,
                ..
            },
            ProgressState::Stopped
            | ProgressState::Failed
            | ProgressState::Unknown
            | ProgressState::Verified,
        ) => {
            if matches!(&response.handoff, Handoff::Pending) {
                return false;
            }
        }
        _ => return false,
    }
    let acceptance_pending = matches!(&response.node_acceptance, Acceptance::Pending { .. });
    let acceptance_rejected = matches!(&response.node_acceptance, Acceptance::Rejected { .. });
    let acceptance_verified = matches!(&response.node_acceptance, Acceptance::Verified { .. });
    if matches!(node_state, ProgressState::Stopped)
        && !acceptance_pending
        && (bound_provider_snapshot.is_none()
            || !matches!(
                provider_process_state,
                Some(crate::wire::forge_reads::ProviderProcessStateWire::Exited)
            ))
    {
        return false;
    }
    if matches!(node_state, ProgressState::Running)
        && (!matches!(
            &response.receipt,
            Receipt::Found {
                state: ReceiptState::Pending,
                ..
            }
        ) || !matches!(
            provider_process_state,
            Some(crate::wire::forge_reads::ProviderProcessStateWire::Spawned)
        ))
    {
        return false;
    }
    if matches!(node_state, ProgressState::Failed)
        && !(node_failed || forge_execution_failed || provider_failed || acceptance_rejected)
    {
        return false;
    }
    if matches!(node_state, ProgressState::Verified)
        && (!response.node_progress.missing_evidence.is_empty() || !acceptance_verified)
    {
        return false;
    }

    let requested_provider_id = request.provider_snapshot_id;
    match (&response.provider_observation, bound_provider_snapshot, requested_provider_id, receipt_found) {
        (ProviderObservation::NotRequested, None, None, _) => {}
        (ProviderObservation::Unbound { snapshot_id }, None, Some(expected), false)
            if *snapshot_id == expected => {}
        (
            ProviderObservation::Missing { snapshot_id }
            | ProviderObservation::Mismatch { snapshot_id },
            Some(bound),
            Some(expected),
            true,
        ) if *snapshot_id == bound && bound == expected => {}
        (ProviderObservation::Unknown {
            snapshot_id,
            attempt_key,
            requested_model,
            process_state: _,
            exit_code: _,
            capture_closed: _,
            capture_truncated: _,
            observed_model: _,
            reason,
        }, Some(bound), Some(expected), true)
            if *snapshot_id == bound
                && bound == expected
                && (reason != &crate::wire::forge_reads::ProviderObservationUnknownReasonWire::RequestedModelMissing
                    || requested_model.trim().is_empty()) => {
                if attempt_key.workspace_id != request.scope.workspace_id
                    || attempt_key.goal_id != request.goal_id
                    || attempt_key.dag_revision != request.dag_revision
                    || attempt_key.node_id != request.node_id
                {
                    return false;
                }
            }
        (ProviderObservation::Found {
            snapshot_id,
            attempt_key,
            requested_model,
            model_mismatch,
            process_state,
            capture_closed,
            capture_truncated,
            observed_model,
            ..
        }, Some(bound), Some(expected), true)
            if *snapshot_id == bound
                && bound == expected
                && attempt_key.workspace_id == request.scope.workspace_id
                && attempt_key.goal_id == request.goal_id
                && attempt_key.dag_revision == request.dag_revision
                && attempt_key.node_id == request.node_id
                && !requested_model.trim().is_empty()
                && !observed_model.trim().is_empty()
                && *capture_closed
                && !*capture_truncated
                && matches!(process_state, crate::wire::forge_reads::ProviderProcessStateWire::Exited)
                && *model_mismatch
                    != heterarchy_orchestration_operations::provider_models_match(
                        requested_model,
                        observed_model,
                    ) => {}
        _ => return false,
    }

    if matches!(response.node_progress.state, ProgressState::Verified)
        && (!response.node_progress.missing_evidence.is_empty()
            || matches!(&response.node_acceptance, Acceptance::Unknown { .. }))
    {
        return false;
    }
    let unique_missing = response
        .node_progress
        .missing_evidence
        .iter()
        .collect::<BTreeSet<_>>();
    let unique_diagnostics = response
        .node_progress
        .diagnostics
        .iter()
        .collect::<BTreeSet<_>>();
    unique_missing.len() == response.node_progress.missing_evidence.len()
        && unique_diagnostics.len() == response.node_progress.diagnostics.len()
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn validate_common(
    scope: &WorkspaceQueryScope,
    session_id: Option<Uuid>,
    activity_id: Uuid,
) -> Result<(), ClientError> {
    if scope.workspace_id.is_nil()
        || scope.location_id.is_nil()
        || scope.location_revision <= 0
        || scope.workspace_revision <= 0
        || scope.locator.is_empty()
        || scope.locator.len() > MAX_WORKSPACE_LOCATOR_BYTES
        || scope.locator.chars().any(char::is_control)
        || session_id.is_some_and(|id| id.is_nil())
        || activity_id.is_nil()
    {
        return Err(ClientError::InvalidRequest);
    }
    Ok(())
}

fn validate_dag_node_receipt_request(
    request: &DagNodeReceiptQueryRequest,
) -> Result<(), ClientError> {
    validate_common(&request.scope, request.session_id, request.activity_id)?;
    if request.goal_id.is_nil()
        || TimestampMillis::new(request.expected_goal_created_at_ms).is_err()
        || request.node_id.is_nil()
        || request.completion_request_id.is_nil()
        || GoalRevision::new(request.expected_goal_revision).is_err()
        || DagRevisionNumber::new(request.dag_revision).is_err()
        || DagNodeRevision::new(request.expected_node_revision).is_err()
        || request.execution_id.is_some_and(|id| id.is_nil())
        || request.provider_snapshot_id.is_some_and(|id| id.is_nil())
    {
        return Err(ClientError::InvalidRequest);
    }
    Ok(())
}

fn valid_goal(goal: &GoalWire, workspace_id: Uuid) -> bool {
    canonical_identity(&goal.goal_id).is_ok()
        && goal.workspace_id == workspace_id.to_string()
        && goal.revision > 0
}

fn valid_node(node: &DagNodeWire) -> bool {
    canonical_node_id(&node.node_id).is_some()
        && DagNodeOrdinal::new(node.ordinal).is_ok()
        && DagNodeRevision::new(node.revision).is_ok()
        && TimestampMillis::new(node.created_at_ms).is_ok()
        && TimestampMillis::new(node.updated_at_ms).is_ok()
        && node.updated_at_ms >= node.created_at_ms
        && node
            .verification
            .as_ref()
            .is_none_or(valid_verification_declaration)
}

fn valid_verification_declaration(
    declaration: &crate::wire::forge_reads::DagNodeVerificationDeclarationWire,
) -> bool {
    declaration.version == 1
        && (!declaration.read_paths.is_empty() || !declaration.write_paths.is_empty())
        && declaration.read_paths.len() <= MAX_DAG_NODE_VERIFICATION_PATHS
        && declaration.write_paths.len() <= MAX_DAG_NODE_VERIFICATION_PATHS
        && canonical_sorted_paths(&declaration.read_paths)
        && canonical_sorted_paths(&declaration.write_paths)
        && ExecutionCommandId::new(declaration.command_id.clone()).is_ok()
        && valid_canonical_catalog_fingerprint(&declaration.catalog_fingerprint)
}

fn canonical_sorted_paths(paths: &[String]) -> bool {
    paths
        .iter()
        .all(|path| heterarchy_orchestration_operations::is_safe_relative_repo_path(path))
        && paths.windows(2).all(|pair| pair[0] < pair[1])
}

fn valid_canonical_catalog_fingerprint(value: &str) -> bool {
    let Some(hex) = value.strip_prefix("blake3-256:") else {
        return false;
    };
    hex.len() == 64
        && hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn valid_dag(dag: &DagCurrentWire, requested_goal_id: Uuid) -> bool {
    if canonical_identity(&dag.goal_id).ok() != Some(requested_goal_id)
        || dag.goal_id != requested_goal_id.to_string()
        || canonical_identity(&dag.revision_id).is_err()
        || GoalRevision::new(dag.base_goal_revision).is_err()
        || DagHeadRevision::new(dag.head_revision).is_err()
        || TimestampMillis::new(dag.created_at_ms).is_err()
        || TimestampMillis::new(dag.head_updated_at_ms).is_err()
        || !(1..=MAX_DAG_NODES).contains(&dag.nodes.len())
        || dag.edges.len() > MAX_DAG_EDGES
    {
        return false;
    }

    let Ok(dag_revision) = DagRevisionNumber::new(dag.dag_revision) else {
        return false;
    };
    let parent_is_valid = match dag.parent_revision {
        None => dag_revision == DagRevisionNumber::INITIAL,
        Some(parent_revision) => {
            DagRevisionNumber::new(parent_revision).and_then(DagRevisionNumber::checked_next)
                == Ok(dag_revision)
        }
    };
    if !parent_is_valid || !dag.nodes.iter().all(valid_node) {
        return false;
    }

    let Some(node_ids) = dag
        .nodes
        .iter()
        .map(|node| canonical_node_id(&node.node_id))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    let known_node_ids = node_ids.into_iter().collect::<BTreeSet<_>>();
    dag.nodes.iter().all(|node| {
        node.waiting_on.iter().all(|node_id| {
            canonical_node_id(node_id).is_some_and(|node_id| known_node_ids.contains(&node_id))
        })
    }) && dag.edges.iter().all(|edge| {
        canonical_node_id(&edge.upstream).is_some_and(|node_id| known_node_ids.contains(&node_id))
            && canonical_node_id(&edge.downstream)
                .is_some_and(|node_id| known_node_ids.contains(&node_id))
    })
}

fn canonical_node_id(value: &str) -> Option<DagNodeId> {
    canonical_identity(value).ok().map(DagNodeId::from_uuid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::forge_reads::{DagCurrentWire, DagLifecycleWire, DagStatusWire};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn scope() -> WorkspaceQueryScope {
        WorkspaceQueryScope {
            workspace_id: Uuid::from_u128(1),
            location_id: Uuid::from_u128(2),
            location_revision: 3,
            workspace_revision: 4,
            locator: "locator".to_owned(),
        }
    }

    #[test]
    fn dag_node_receipt_selector_checks_all_exact_identity_axes() {
        let base = DagNodeReceiptQueryRequest {
            scope: scope(),
            session_id: None,
            activity_id: Uuid::from_u128(5),
            goal_id: Uuid::from_u128(6),
            expected_goal_created_at_ms: 12,
            expected_goal_revision: 7,
            dag_revision: 8,
            node_id: Uuid::from_u128(9),
            expected_node_revision: 10,
            completion_request_id: Uuid::from_u128(11),
            execution_id: None,
            provider_snapshot_id: None,
        };
        assert!(validate_dag_node_receipt_request(&base).is_ok());

        for invalid in [
            DagNodeReceiptQueryRequest {
                expected_goal_created_at_ms: -1,
                ..base.clone()
            },
            DagNodeReceiptQueryRequest {
                expected_goal_revision: 0,
                ..base.clone()
            },
            DagNodeReceiptQueryRequest {
                dag_revision: 0,
                ..base.clone()
            },
            DagNodeReceiptQueryRequest {
                expected_node_revision: 0,
                ..base.clone()
            },
            DagNodeReceiptQueryRequest {
                execution_id: Some(Uuid::nil()),
                ..base.clone()
            },
            DagNodeReceiptQueryRequest {
                provider_snapshot_id: Some(Uuid::nil()),
                ..base.clone()
            },
        ] {
            assert!(matches!(
                validate_dag_node_receipt_request(&invalid),
                Err(ClientError::InvalidRequest)
            ));
        }
    }

    #[tokio::test]
    async fn dag_node_receipt_client_reads_absence_and_rejects_identity_mismatch() -> TestResult {
        use crate::client::tests::{fixture, reply};
        use crate::wire::forge_reads::{
            DagGoalSettlementScopeWire, DagGoalSettlementWire, DagNodeAcceptanceWire,
            DagNodeProgressProjectionWire, DagNodeProgressStateWire, DagNodeReceiptAttemptWire,
            DagNodeReceiptHandoffWire, DagNodeReceiptIdentityWire, DagNodeReceiptNodeStateWire,
            DagNodeReceiptQueryResponse, DagNodeReceiptWire, DagNodeSettlementMissingEvidenceWire,
            ExecutionReadbackWire, ProviderModelObservationWire, ProviderSnapshotWire,
        };
        use serde_json::json;

        let request = DagNodeReceiptQueryRequest {
            scope: scope(),
            session_id: None,
            activity_id: Uuid::from_u128(5),
            goal_id: Uuid::from_u128(6),
            expected_goal_created_at_ms: 12,
            expected_goal_revision: 7,
            dag_revision: 8,
            node_id: Uuid::from_u128(9),
            expected_node_revision: 10,
            completion_request_id: Uuid::from_u128(11),
            execution_id: None,
            provider_snapshot_id: None,
        };
        let response = DagNodeReceiptQueryResponse {
            schema_version: 1,
            identity: DagNodeReceiptIdentityWire {
                scope: request.scope.clone(),
                activity_id: request.activity_id,
                goal_id: request.goal_id,
                expected_goal_created_at_ms: request.expected_goal_created_at_ms,
                expected_goal_revision: request.expected_goal_revision,
                dag_revision: request.dag_revision,
                node_id: request.node_id,
                expected_node_revision: request.expected_node_revision,
                completion_request_id: request.completion_request_id,
                execution_id: None,
                provider_snapshot_id: None,
            },
            receipt: DagNodeReceiptWire::Absent,
            node_state: DagNodeReceiptNodeStateWire::Unknown {
                reason: "no_forge_receipt".to_owned(),
            },
            attempt: DagNodeReceiptAttemptWire::Unknown {
                reason: "no_forge_receipt".to_owned(),
                provider_snapshot: ProviderSnapshotWire::Absent,
            },
            execution: ExecutionReadbackWire::Unknown {
                reason: "no_forge_receipt".to_owned(),
            },
            handoff: DagNodeReceiptHandoffWire::Unknown {
                reason: "no_forge_receipt".to_owned(),
            },
            node_acceptance: DagNodeAcceptanceWire::Unknown {
                reason: "no_node_scoped_gate_receipt".to_owned(),
            },
            goal_settlement: DagGoalSettlementWire::Absent {
                scope: DagGoalSettlementScopeWire::GoalDagRevision,
                attempt_proof: false,
            },
            provider_observation: ProviderModelObservationWire::NotRequested,
            node_progress: DagNodeProgressProjectionWire {
                state: DagNodeProgressStateWire::Unknown,
                missing_evidence: vec![DagNodeSettlementMissingEvidenceWire::ForgeReceipt],
                diagnostics: vec![
                    crate::wire::forge_reads::DagNodeProgressDiagnosticWire::SourceReceiptAbsent,
                ],
            },
        };
        let (client, server) =
            fixture(Some(reply("200 OK", &serde_json::to_value(&response)?))).await?;
        let returned = client
            .dag_node_receipt_get(&HeaderValue::from_static("Bearer dag-identity"), &request)
            .await?;
        assert_eq!(returned.receipt, DagNodeReceiptWire::Absent);
        let captured = String::from_utf8(server.await??)?;
        assert!(captured.starts_with(&format!(
            "POST /internal/v1/workspaces/{}/forge/dag-node-receipt-get ",
            request.scope.workspace_id
        )));
        let body: serde_json::Value =
            serde_json::from_str(captured.split("\r\n\r\n").nth(1).ok_or("request body")?)?;
        assert_eq!(body["executionId"], json!(null));
        assert_eq!(body["providerSnapshotId"], json!(null));

        let mut mismatched = response;
        mismatched.identity.node_id = Uuid::from_u128(99);
        let (client, server) =
            fixture(Some(reply("200 OK", &serde_json::to_value(mismatched)?))).await?;
        assert!(matches!(
            client
                .dag_node_receipt_get(&HeaderValue::from_static("Bearer dag-identity"), &request)
                .await,
            Err(ClientError::Protocol)
        ));
        let _captured = server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn goal_list_and_get_reject_foreign_workspace_and_malformed_ids() -> TestResult {
        use crate::client::tests::{fixture, reply};
        use serde_json::json;
        let scope = scope();
        let goal_id = Uuid::from_u128(9);
        let valid = json!({"goalId":goal_id,"workspaceId":scope.workspace_id,"revision":2,
            "status":{"kind":"active","reason":null},"objective":"owner goal",
            "successCriteria":[],"constraints":[],"outOfScope":[],
            "verificationRequirements":[],"stopConditions":[],"createdAtMs":1,"updatedAtMs":2});
        let mut foreign = valid.clone();
        foreign["workspaceId"] = json!(Uuid::from_u128(99));
        let mut malformed = valid.clone();
        malformed["goalId"] = json!("not-a-goal-id");
        let mut nil = valid.clone();
        nil["goalId"] = json!(Uuid::nil());
        for goal in [foreign, malformed, nil] {
            let (client, server) =
                fixture(Some(reply("200 OK", &json!({"goals":[goal.clone()]})))).await?;
            let request = GoalListQueryRequest {
                scope: scope.clone(),
                session_id: None,
                activity_id: Uuid::from_u128(5),
                limit: 32,
            };
            assert!(matches!(
                client
                    .goal_list(
                        &HeaderValue::from_static("Bearer identity-fixture"),
                        &request
                    )
                    .await,
                Err(ClientError::Protocol)
            ));
            server.await??;
            let (client, server) = fixture(Some(reply("200 OK", &json!({"goal":goal})))).await?;
            let request = GoalGetQueryRequest {
                scope: scope.clone(),
                session_id: None,
                activity_id: Uuid::from_u128(5),
                goal_id,
            };
            assert!(matches!(
                client
                    .goal_get(
                        &HeaderValue::from_static("Bearer identity-fixture"),
                        &request
                    )
                    .await,
                Err(ClientError::Protocol)
            ));
            server.await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn dag_read_rejects_invalid_revision_and_node_identities() -> TestResult {
        use crate::client::tests::{fixture, reply};
        use serde_json::json;
        let request = DagCurrentQueryRequest {
            scope: scope(),
            session_id: None,
            activity_id: Uuid::from_u128(6),
            goal_id: Uuid::from_u128(7),
        };
        let mut valid = json!({"goalId":request.goal_id,"revisionId":Uuid::from_u128(8),"baseGoalRevision":1,"dagRevision":2,"parentRevision":1,"createdAtMs":3,"headRevision":4,"headUpdatedAtMs":5,
            "nodes":[{"nodeId":Uuid::from_u128(9),"ordinal":0,"title":"node","objective":"owner node","acceptance":[],"lifecycle":"pending","status":"ready","waitingOn":[],"revision":1,"evidenceCount":0,"createdAtMs":3,"updatedAtMs":3}],"edges":[]});
        let mut dependent = valid["nodes"][0].clone();
        dependent["nodeId"] = json!(Uuid::from_u128(10));
        dependent["ordinal"] = json!(1);
        dependent["status"] = json!("pending");
        dependent["waitingOn"] = json!([Uuid::from_u128(9)]);
        valid["nodes"]
            .as_array_mut()
            .ok_or("nodes array")?
            .push(dependent);
        valid["edges"] = json!([{"upstream":Uuid::from_u128(9),"downstream":Uuid::from_u128(10)}]);
        let (client, server) =
            fixture(Some(reply("200 OK", &json!({"dag":valid.clone()})))).await?;
        assert!(
            client
                .dag_get_current(&HeaderValue::from_static("Bearer dag-identity"), &request)
                .await?
                .dag
                .is_some()
        );
        server.await??;
        let mut revision_id = valid.clone();
        revision_id["revisionId"] = json!("not-a-revision-id");
        let mut node_id = valid.clone();
        node_id["nodes"][0]["nodeId"] = json!("not-a-node-id");
        let mut zero = valid.clone();
        zero["dagRevision"] = json!(0);
        let mut parent = valid.clone();
        parent["parentRevision"] = json!(null);
        let mut unknown_dependency = valid.clone();
        unknown_dependency["nodes"][0]["waitingOn"] = json!([Uuid::from_u128(99)]);
        let mut unknown_edge = valid.clone();
        unknown_edge["edges"] =
            json!([{"upstream":Uuid::from_u128(9),"downstream":Uuid::from_u128(99)}]);
        for invalid in [
            revision_id,
            node_id,
            zero,
            parent,
            unknown_dependency,
            unknown_edge,
        ] {
            let (client, server) = fixture(Some(reply("200 OK", &json!({"dag":invalid})))).await?;
            assert!(matches!(
                client
                    .dag_get_current(&HeaderValue::from_static("Bearer dag-identity"), &request)
                    .await,
                Err(ClientError::Protocol)
            ));
            server.await??;
        }
        Ok(())
    }

    #[test]
    fn goal_list_bounds_and_goal_identity_contract_is_enforced() -> TestResult {
        let request = GoalListQueryRequest {
            scope: scope(),
            session_id: None,
            activity_id: Uuid::from_u128(5),
            limit: 32,
        };
        validate_common(&request.scope, request.session_id, request.activity_id)?;
        assert!(request.limit > 0 && request.limit <= MAX_GOAL_LIST_RESULTS);

        let goal = GoalWire {
            goal_id: Uuid::from_u128(9).to_string(),
            workspace_id: request.scope.workspace_id.to_string(),
            revision: 2,
            status: crate::wire::forge_reads::GoalStatusWire {
                kind: crate::wire::forge_reads::GoalStatusKindWire::Active,
                reason: None,
            },
            objective: "obj".to_owned(),
            success_criteria: vec![],
            constraints: vec![],
            out_of_scope: vec![],
            verification_requirements: vec![],
            stop_conditions: vec![],
            created_at_ms: 1,
            updated_at_ms: 2,
        };
        assert!(valid_goal(&goal, request.scope.workspace_id));

        let nil_activity = GoalListQueryRequest {
            scope: scope(),
            session_id: None,
            activity_id: Uuid::nil(),
            limit: 1,
        };
        assert!(
            validate_common(
                &nil_activity.scope,
                nil_activity.session_id,
                nil_activity.activity_id
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn dag_response_must_echo_the_requested_goal_identity() {
        let request = DagCurrentQueryRequest {
            scope: scope(),
            session_id: None,
            activity_id: Uuid::from_u128(6),
            goal_id: Uuid::from_u128(7),
        };
        let dag = DagCurrentWire {
            goal_id: Uuid::from_u128(7).to_string(),
            revision_id: Uuid::from_u128(8).to_string(),
            base_goal_revision: 1,
            dag_revision: 1,
            parent_revision: None,
            created_at_ms: 3,
            head_revision: 4,
            head_updated_at_ms: 5,
            nodes: vec![DagNodeWire {
                node_id: Uuid::from_u128(9).to_string(),
                ordinal: 0,
                title: "node".to_owned(),
                objective: "objective".to_owned(),
                acceptance: vec![],
                lifecycle: DagLifecycleWire::Pending,
                status: DagStatusWire::Pending,
                waiting_on: vec![],
                revision: 1,
                evidence_count: 0,
                created_at_ms: 3,
                updated_at_ms: 3,
                verification: None,
            }],
            edges: vec![],
        };
        assert_eq!(dag.goal_id, request.goal_id.to_string());
        assert!(valid_dag(&dag, request.goal_id));
    }
}

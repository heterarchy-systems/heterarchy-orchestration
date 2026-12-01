//! Authenticated exact node-receipt read and owner-local provider snapshot join.

use axum::{
    Extension, Json,
    extract::{Path, State},
};
use forge_domain::AuthenticatedPrincipal;
use heterarchy_orchestration_operations::{DagNodeLifecycleState, LaunchLedgerState};
use uuid::Uuid;

use crate::forge_source::forge_reads::dag_node_receipt::{
    DagChangedPaths, DagDigestAlgorithm, DagExecutionReadback, DagGoalSettlement,
    DagGoalSettlementState, DagManifestFileState, DagNodeAcceptance, DagNodeReceiptAttempt,
    DagNodeReceiptGetRequest, DagNodeReceiptHandoff, DagNodeReceiptNodeState,
    DagNodeReceiptReadback, DagNodeReceiptState, DagStdoutCapture, DagStdoutCaptureKind,
    ForgeDagNodeLifecycle, ForgeExecutionCompletion, ForgeExecutionProvenance, ForgeExecutionState,
    ForgeProjectCommandClass, ForgeVerificationDisposition, ForgeVerificationEvidence,
    ForgeVerificationOutputIntegrity, ForgeVerificationState,
};
use crate::wire::forge_reads::{
    DagChangedPathEncodingWire, DagChangedPathEntryWire, DagChangedPathsWire,
    DagGoalSettlementScopeWire, DagGoalSettlementWire, DagManifestFileStateWire,
    DagNodeAcceptanceWire, DagNodeLifecycleWire, DagNodeProgressDiagnosticWire as Diagnostic,
    DagNodeProgressProjectionWire, DagNodeProgressStateWire, DagNodeReceiptAttemptWire,
    DagNodeReceiptHandoffWire, DagNodeReceiptIdentityWire, DagNodeReceiptNodeStateWire,
    DagNodeReceiptQueryRequest, DagNodeReceiptQueryResponse, DagNodeReceiptStateWire,
    DagNodeReceiptSurfaceWire as SourceSurface, DagNodeReceiptWire,
    DagNodeSettlementMissingEvidenceWire as Missing, DagNodeStateWire, DagOutputManifestWire,
    DagProjectCommandClassWire, DagProjectCommandWire, DagTreeManifestWire, DigestAlgorithmWire,
    ExecutionCompletionWire, ExecutionFailureCodeWire, ExecutionModeWire, ExecutionOutcomeWire,
    ExecutionOutputSummaryWire, ExecutionPermissionsWire, ExecutionPrincipalWire,
    ExecutionProvenanceWire, ExecutionReadbackWire, ExecutionRecordWire, ForgeExecutionStateWire,
    LiveApplicationBindingKindWire, LiveApplicationBindingWire, PreimageSourceWire,
    ProviderAttemptKeyWire, ProviderModelObservationWire as ProviderWire,
    ProviderObservationUnknownReasonWire as ProviderUnknown,
    ProviderProcessStateWire as ProviderProcessWire, ProviderSnapshotTrustWire,
    ProviderSnapshotWire, StdoutCaptureWire, VerificationDispositionWire, VerificationEvidenceWire,
    VerificationInputWire, VerificationOutputIntegrityWire, VerificationRequirementWire,
    VerificationStateWire,
};
use crate::{ApiError, BackendState};

pub(super) async fn get(
    State(state): State<BackendState>,
    Path(workspace_path): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<DagNodeReceiptQueryRequest>,
) -> Result<Json<DagNodeReceiptQueryResponse>, ApiError> {
    let context = super::file_read_context(
        &state,
        &workspace_path,
        &body.scope,
        body.session_id,
        principal,
        body.activity_id,
    )
    .await?;
    let source_request = DagNodeReceiptGetRequest {
        scope: context.scope,
        activity_id: body.activity_id,
        goal_id: body.goal_id,
        expected_goal_created_at_ms: body.expected_goal_created_at_ms,
        expected_goal_revision: body.expected_goal_revision,
        dag_revision: body.dag_revision,
        node_id: body.node_id,
        expected_node_revision: body.expected_node_revision,
        completion_request_id: body.completion_request_id,
        execution_id: body.execution_id,
        provider_snapshot_id: body.provider_snapshot_id,
    };
    let (_permit, client) = super::forge_source(&state).await?;
    let readback = match client.dag_node_receipt_get(&source_request).await {
        Ok(readback) => readback,
        Err(error) => {
            tracing::warn!(?error, "Forge DAG node receipt read failed");
            return Err(super::map_source_error(error));
        }
    };
    let provider = provider_observation(&state, &readback).await?;
    let node_progress = settlement_projection(&readback, &provider);
    Ok(Json(DagNodeReceiptQueryResponse {
        schema_version: 1,
        identity: DagNodeReceiptIdentityWire {
            scope: body.scope,
            activity_id: body.activity_id,
            goal_id: body.goal_id,
            expected_goal_created_at_ms: body.expected_goal_created_at_ms,
            expected_goal_revision: body.expected_goal_revision,
            dag_revision: body.dag_revision,
            node_id: body.node_id,
            expected_node_revision: body.expected_node_revision,
            completion_request_id: body.completion_request_id,
            execution_id: body.execution_id,
            provider_snapshot_id: body.provider_snapshot_id,
        },
        receipt: receipt_wire(readback.receipt()),
        node_state: node_state_wire(readback.node_state()),
        attempt: attempt_wire(readback.attempt()),
        execution: execution_wire(readback.execution()),
        handoff: handoff_wire(readback.handoff()),
        node_acceptance: node_acceptance_wire(readback.node_acceptance()),
        goal_settlement: goal_settlement_wire(readback.goal_settlement()),
        provider_observation: provider,
        node_progress,
    }))
}

#[allow(clippy::too_many_lines)]
async fn provider_observation(
    state: &BackendState,
    readback: &DagNodeReceiptReadback,
) -> Result<ProviderWire, ApiError> {
    let requested_snapshot_id = readback.identity().provider_snapshot_id();
    let bound_snapshot_id = match readback.attempt() {
        DagNodeReceiptAttempt::Unknown {
            provider_snapshot_id,
            ..
        }
        | DagNodeReceiptAttempt::ForgeExecution {
            provider_snapshot_id,
            ..
        } => *provider_snapshot_id,
    };
    let Some(snapshot_id) = bound_snapshot_id else {
        return Ok(
            requested_snapshot_id.map_or(ProviderWire::NotRequested, |snapshot_id| {
                ProviderWire::Unbound { snapshot_id }
            }),
        );
    };
    if Some(snapshot_id) != requested_snapshot_id {
        return Ok(ProviderWire::Mismatch { snapshot_id });
    }
    let provider = state
        .catalog_job(move |runtime| runtime.get_provider_model_receipt(snapshot_id))
        .await?;
    let Some(provider) = provider else {
        return Ok(ProviderWire::Missing { snapshot_id });
    };
    if provider.snapshot_id() != snapshot_id {
        return Ok(ProviderWire::Mismatch { snapshot_id });
    }
    let key = provider.attempt_key();
    let key_wire = ProviderAttemptKeyWire {
        workspace_id: key.workspace_id().into_uuid(),
        goal_id: key.goal_id().into_uuid(),
        dag_revision: key.dag_revision().get(),
        node_id: key.node_id().into_uuid(),
        assignment_id: key.assignment_id().into_uuid(),
        attempt: key.attempt(),
    };
    let identity = readback.identity();
    if key_wire.workspace_id != identity.scope().workspace_id
        || key_wire.goal_id != identity.goal_id()
        || key_wire.dag_revision != identity.dag_revision()
        || key_wire.node_id != identity.node_id()
    {
        // Snapshot ID is the cross-owner join. The O assignment identity is
        // retained as O-owned evidence; it is never compared with Forge IDs.
        return Ok(ProviderWire::Mismatch { snapshot_id });
    }

    let requested_model = provider.requested_model().to_owned();
    let (process_state, exit_code) = match provider.launch_state() {
        LaunchLedgerState::Prepared => (ProviderProcessWire::Prepared, None),
        LaunchLedgerState::NotStarted { .. } => (ProviderProcessWire::NotStarted, None),
        LaunchLedgerState::Spawned { .. } => (ProviderProcessWire::Spawned, None),
        LaunchLedgerState::Exited { exit_code, .. } => {
            (ProviderProcessWire::Exited, Some(*exit_code))
        }
        LaunchLedgerState::Unknown { .. } => (ProviderProcessWire::Unknown, None),
    };
    let capture_closed = provider.capture_closed();
    let capture_truncated = provider.capture_truncated();
    let observed_model = provider.observed_model().map(str::to_owned);
    let unknown_reason = if requested_model.trim().is_empty() {
        Some(ProviderUnknown::RequestedModelMissing)
    } else if !matches!(provider.launch_state(), LaunchLedgerState::Exited { .. }) {
        Some(ProviderUnknown::ProcessNotTerminal)
    } else if !capture_closed {
        Some(ProviderUnknown::CaptureOpen)
    } else if capture_truncated {
        Some(ProviderUnknown::CaptureTruncated)
    } else if observed_model
        .as_deref()
        .is_none_or(|model| model.trim().is_empty())
    {
        Some(ProviderUnknown::ModelMissing)
    } else {
        None
    };
    if let Some(reason) = unknown_reason {
        return Ok(ProviderWire::Unknown {
            snapshot_id,
            attempt_key: key_wire,
            requested_model,
            process_state,
            exit_code,
            capture_closed,
            capture_truncated,
            observed_model,
            reason,
        });
    }
    let Some(observed_model) = observed_model else {
        return Ok(ProviderWire::Unknown {
            snapshot_id,
            attempt_key: key_wire,
            requested_model,
            process_state,
            exit_code,
            capture_closed,
            capture_truncated,
            observed_model: None,
            reason: ProviderUnknown::ModelMissing,
        });
    };
    let model_mismatch = !heterarchy_orchestration_operations::provider_models_match(
        &requested_model,
        &observed_model,
    );
    Ok(ProviderWire::Found {
        snapshot_id,
        attempt_key: key_wire,
        requested_model,
        model_mismatch,
        process_state,
        exit_code,
        capture_closed,
        capture_truncated,
        observed_model,
    })
}

#[allow(clippy::too_many_lines)]
fn settlement_projection(
    readback: &DagNodeReceiptReadback,
    provider: &ProviderWire,
) -> DagNodeProgressProjectionWire {
    let mut missing = Vec::new();
    let mut diagnostics = Vec::new();
    let goal_lifetime_current = match readback.receipt() {
        DagNodeReceiptState::Absent => {
            missing.push(Missing::ForgeReceipt);
            diagnostics.push(Diagnostic::SourceReceiptAbsent);
            add_source_unknown_diagnostics(readback, &mut diagnostics);
            return projection(DagNodeProgressStateWire::Unknown, missing, diagnostics);
        }
        DagNodeReceiptState::Pending {
            goal_lifetime_current,
            ..
        } => {
            missing.push(Missing::ForgeReceipt);
            diagnostics.push(Diagnostic::SourceReceiptPending);
            *goal_lifetime_current
        }
        DagNodeReceiptState::Sealed {
            goal_lifetime_current,
            ..
        } => *goal_lifetime_current,
    };
    add_source_unknown_diagnostics(readback, &mut diagnostics);
    if !goal_lifetime_current {
        missing.push(Missing::ForgeReceipt);
        diagnostics.push(Diagnostic::GoalGenerationUnavailable);
    }

    let provider_process = provider_process(provider);
    let execution_failed = match readback.execution() {
        DagExecutionReadback::Found { record, .. } => {
            let failed = record.state() == ForgeExecutionState::Failed
                || record.state() == ForgeExecutionState::TimedOut
                || record.state() == ForgeExecutionState::Cancelled
                || record.state() == ForgeExecutionState::Interrupted
                || record.outcome().is_some_and(|outcome| {
                    outcome.status() != ForgeExecutionCompletion::Exited
                        || outcome.exit_code() != Some(0)
                })
                || record.verification().is_some_and(|verification| {
                    verification.disposition() == Some(ForgeVerificationDisposition::Rejected)
                });
            if !record.terminal()
                || record.state() != ForgeExecutionState::Completed
                || record.outcome().is_none_or(|outcome| {
                    outcome.status() != ForgeExecutionCompletion::Exited
                        || outcome.exit_code() != Some(0)
                })
            {
                missing.push(Missing::ExecutionSuccess);
            }
            if record.provenance().is_none() {
                missing.push(Missing::ExecutionProvenance);
                diagnostics.push(Diagnostic::ExecutionProvenanceMissing);
            }
            match record.verification() {
                None => {
                    missing.push(Missing::Verification);
                    diagnostics.push(Diagnostic::VerificationMissing);
                }
                Some(verification) => match verification.disposition() {
                    Some(ForgeVerificationDisposition::Rejected) => {
                        missing.push(Missing::VerificationAccepted);
                        diagnostics.push(Diagnostic::VerificationRejected);
                    }
                    Some(
                        ForgeVerificationDisposition::Incomplete
                        | ForgeVerificationDisposition::RecoveryRequired,
                    )
                    | None => {
                        missing.push(Missing::VerificationAccepted);
                        diagnostics.push(Diagnostic::VerificationIncomplete);
                    }
                    Some(ForgeVerificationDisposition::Accepted) => {
                        if verification.state() != ForgeVerificationState::Terminal
                            || verification.output_integrity()
                                != Some(ForgeVerificationOutputIntegrity::Complete)
                        {
                            missing.push(Missing::VerificationAccepted);
                            diagnostics.push(Diagnostic::VerificationIncomplete);
                        }
                    }
                },
            }
            failed
        }
        DagExecutionReadback::Absent | DagExecutionReadback::Unknown { .. } => {
            missing.push(Missing::ExecutionRecord);
            diagnostics.push(Diagnostic::ExecutionRecordMissing);
            false
        }
    };

    let has_verified_acceptance = matches!(
        readback.node_acceptance(),
        DagNodeAcceptance::Verified { .. }
    );
    match readback.attempt() {
        DagNodeReceiptAttempt::Unknown { .. } => {
            missing.push(Missing::AttemptIdentity);
            diagnostics.push(Diagnostic::AttemptIdentityUnknown);
        }
        DagNodeReceiptAttempt::ForgeExecution {
            provider_snapshot_id,
            ..
        } if provider_snapshot_id.is_none() => {
            if !has_verified_acceptance {
                missing.push(Missing::ProviderSnapshotBinding);
                diagnostics.push(Diagnostic::ProviderSnapshotUnbound);
            }
        }
        DagNodeReceiptAttempt::ForgeExecution { .. } => {}
    }
    if matches!(
        readback.node_state(),
        DagNodeReceiptNodeState::Unknown { .. }
    ) {
        missing.push(Missing::ExecutionProvenance);
    }

    match provider {
        ProviderWire::NotRequested => {
            if !has_verified_acceptance {
                missing.push(Missing::ProviderSnapshotBinding);
                diagnostics.push(Diagnostic::ProviderSnapshotUnbound);
            }
        }
        ProviderWire::Unbound { .. } => {
            missing.push(Missing::ProviderSnapshotBinding);
            diagnostics.push(Diagnostic::ProviderSnapshotUnbound);
        }
        ProviderWire::Missing { .. } => {
            missing.push(Missing::ProviderObservation);
            diagnostics.push(Diagnostic::ProviderObservationMissing);
        }
        ProviderWire::Mismatch { .. } => {
            missing.push(Missing::ProviderAttemptMismatch);
            diagnostics.push(Diagnostic::ProviderAttemptMismatch);
        }
        ProviderWire::Unknown {
            reason,
            process_state,
            exit_code,
            ..
        } => {
            if *process_state == ProviderProcessWire::Spawned {
                diagnostics.push(Diagnostic::ProviderProcessSpawnedLastObserved);
            }
            match reason {
                ProviderUnknown::ProcessNotTerminal => {
                    missing.push(Missing::ProviderProcessClosure);
                    diagnostics.push(Diagnostic::ProviderProcessExitUnknown);
                }
                ProviderUnknown::CaptureOpen => {
                    missing.push(Missing::ProviderObservation);
                    diagnostics.push(Diagnostic::ProviderCaptureOpen);
                }
                ProviderUnknown::CaptureTruncated => {
                    missing.push(Missing::ProviderObservation);
                    diagnostics.push(Diagnostic::ProviderCaptureTruncated);
                }
                ProviderUnknown::RequestedModelMissing => {
                    missing.push(Missing::RequestedModelBinding);
                    diagnostics.push(Diagnostic::RequestedModelMissing);
                }
                ProviderUnknown::ModelMissing => {
                    missing.push(Missing::ProviderModel);
                    diagnostics.push(Diagnostic::ObservedModelMissing);
                }
            }
            if *process_state == ProviderProcessWire::Exited && *exit_code != Some(0) {
                missing.push(Missing::ProviderProcessSuccess);
                diagnostics.push(Diagnostic::ProviderProcessFailed);
            }
        }
        ProviderWire::Found {
            model_mismatch,
            process_state,
            exit_code,
            capture_closed,
            capture_truncated,
            ..
        } => {
            if *model_mismatch {
                missing.push(Missing::ProviderModelMismatch);
                diagnostics.push(Diagnostic::ModelMismatch);
            }
            if *process_state != ProviderProcessWire::Exited {
                missing.push(Missing::ProviderProcessClosure);
                diagnostics.push(Diagnostic::ProviderProcessExitUnknown);
            }
            if *exit_code != Some(0) {
                missing.push(Missing::ProviderProcessSuccess);
                diagnostics.push(Diagnostic::ProviderProcessFailed);
            }
            if !*capture_closed {
                missing.push(Missing::ProviderObservation);
                diagnostics.push(Diagnostic::ProviderCaptureOpen);
            }
            if *capture_truncated {
                missing.push(Missing::ProviderObservation);
                diagnostics.push(Diagnostic::ProviderCaptureTruncated);
            }
        }
    }

    match readback.handoff() {
        DagNodeReceiptHandoff::Pending | DagNodeReceiptHandoff::Unknown { .. } => {
            missing.push(Missing::CompleteChangedPaths);
        }
        DagNodeReceiptHandoff::Found {
            upserted_paths,
            deleted_paths,
            ..
        } => {
            if upserted_paths.truncated() || deleted_paths.truncated() {
                missing.push(Missing::CompleteChangedPaths);
                diagnostics.push(Diagnostic::ChangedPathsTruncated);
            }
        }
    }

    let acceptance_rejected = matches!(
        readback.node_acceptance(),
        DagNodeAcceptance::Rejected { .. }
    );
    let verified_acceptance_proof_ok = match readback.node_acceptance() {
        DagNodeAcceptance::Unknown { .. } => {
            missing.push(Missing::NodeAcceptance);
            diagnostics.push(Diagnostic::NodeAcceptanceMissing);
            missing.extend([
                Missing::PreimageManifest,
                Missing::IsolatedPostManifest,
                Missing::DeclaredWriteFootprint,
            ]);
            diagnostics.push(Diagnostic::NodeVerificationProjectionIncomplete);
            false
        }
        DagNodeAcceptance::Pending { .. } => {
            missing.push(Missing::NodeAcceptance);
            missing.push(Missing::VerificationAccepted);
            diagnostics.push(Diagnostic::NodeAcceptanceMissing);
            false
        }
        DagNodeAcceptance::Rejected { .. } => {
            missing.push(Missing::NodeAcceptance);
            diagnostics.push(Diagnostic::NodeAcceptanceFailed);
            false
        }
        DagNodeAcceptance::Verified { .. } => {
            let consistent = verified_acceptance_matches_readback(readback);
            if !consistent {
                missing.push(Missing::NodeAcceptance);
                missing.extend([
                    Missing::PreimageManifest,
                    Missing::IsolatedPostManifest,
                    Missing::DeclaredWriteFootprint,
                ]);
                diagnostics.push(Diagnostic::NodeVerificationProjectionIncomplete);
            }
            consistent
        }
    };

    let node_failed = matches!(
        readback.node_state(),
        DagNodeReceiptNodeState::Found(node)
            if node.lifecycle() == ForgeDagNodeLifecycle::Failed
    );
    let provider_failed = matches!(
        provider,
        ProviderWire::Found {
            model_mismatch: true,
            ..
        }
    ) || matches!(provider, ProviderWire::Found { exit_code: Some(code), .. } if *code != 0)
        || matches!(
            provider,
            ProviderWire::Unknown {
                process_state: ProviderProcessWire::Exited,
                exit_code: Some(code),
                ..
            } if *code != 0
        );

    let state = if execution_failed || acceptance_rejected || node_failed || provider_failed {
        Some(DagNodeLifecycleState::Failed)
    } else if verified_acceptance_proof_ok && missing.is_empty() {
        Some(DagNodeLifecycleState::Verified)
    } else {
        match (
            readback.receipt(),
            readback.node_acceptance(),
            provider_process,
        ) {
            (DagNodeReceiptState::Pending { .. }, _, Some(ProviderProcessWire::Spawned)) => {
                diagnostics.push(Diagnostic::ProviderProcessSpawnedLastObserved);
                None
            }
            (
                DagNodeReceiptState::Pending { .. },
                DagNodeAcceptance::Pending { .. },
                None | Some(ProviderProcessWire::Exited),
            )
            | (
                DagNodeReceiptState::Pending { .. } | DagNodeReceiptState::Sealed { .. },
                _,
                Some(ProviderProcessWire::Exited),
            ) => Some(DagNodeLifecycleState::Stopped),
            (
                DagNodeReceiptState::Pending { .. },
                _,
                Some(ProviderProcessWire::Prepared | ProviderProcessWire::NotStarted),
            ) => Some(DagNodeLifecycleState::Pending),
            _ => None,
        }
    };
    projection(
        state.map_or(DagNodeProgressStateWire::Unknown, progress_from_harness),
        dedupe_missing(missing),
        dedupe_diagnostics(diagnostics),
    )
}

fn verified_acceptance_matches_readback(readback: &DagNodeReceiptReadback) -> bool {
    let DagNodeAcceptance::Verified {
        gate_command_id,
        catalog_fingerprint,
        execution_id,
        verification_input_id,
        verification_input_fingerprint,
        input_commit_oid,
        input_tree_blake3,
        candidate_commit_oid,
        candidate_tree_blake3,
        candidate_file_count,
        ..
    } = readback.node_acceptance()
    else {
        return false;
    };
    let DagNodeReceiptState::Sealed {
        goal_lifetime_current: true,
        ..
    } = readback.receipt()
    else {
        return false;
    };
    let DagNodeReceiptNodeState::Found(node) = readback.node_state() else {
        return false;
    };
    if node.lifecycle() != ForgeDagNodeLifecycle::Completed {
        return false;
    }
    let DagNodeReceiptAttempt::ForgeExecution {
        execution_id: attempt_execution_id,
        ..
    } = readback.attempt()
    else {
        return false;
    };
    if attempt_execution_id != execution_id {
        return false;
    }
    let DagExecutionReadback::Found { record, .. } = readback.execution() else {
        return false;
    };
    let Some(provenance) = record.provenance() else {
        return false;
    };
    let Some(project_command) = provenance.project_command() else {
        return false;
    };
    let Some(verification) = record.verification() else {
        return false;
    };
    let execution_matches = record.execution_id() == *execution_id
        && record.terminal()
        && record.state() == ForgeExecutionState::Completed
        && record.outcome().is_some_and(|outcome| {
            outcome.status() == ForgeExecutionCompletion::Exited && outcome.exit_code() == Some(0)
        })
        && provenance.command_id() == gate_command_id
        && project_command.class() == ForgeProjectCommandClass::Verify
        && project_command.catalog_fingerprint() == catalog_fingerprint
        && verification.state() == ForgeVerificationState::Terminal
        && verification.disposition() == Some(ForgeVerificationDisposition::Accepted)
        && verification.output_integrity() == Some(ForgeVerificationOutputIntegrity::Complete)
        && verification.catalog_fingerprint() == Some(catalog_fingerprint.as_str())
        && verification.input().input_id() == *verification_input_id
        && verification.input().fingerprint() == verification_input_fingerprint;
    if !execution_matches {
        return false;
    }
    let DagNodeReceiptHandoff::Found {
        input,
        output,
        upserted_paths,
        deleted_paths,
        ..
    } = readback.handoff()
    else {
        return false;
    };
    !upserted_paths.truncated()
        && !deleted_paths.truncated()
        && input.commit_oid() == input_commit_oid
        && input.tree_blake3() == input_tree_blake3
        && output.commit_oid() == candidate_commit_oid
        && output.tree_blake3() == candidate_tree_blake3
        && output.file_count() == *candidate_file_count
}

fn progress_from_harness(state: DagNodeLifecycleState) -> DagNodeProgressStateWire {
    match state {
        DagNodeLifecycleState::Pending => DagNodeProgressStateWire::Pending,
        DagNodeLifecycleState::Running => DagNodeProgressStateWire::Running,
        DagNodeLifecycleState::Stopped => DagNodeProgressStateWire::Stopped,
        DagNodeLifecycleState::Verified => DagNodeProgressStateWire::Verified,
        DagNodeLifecycleState::Failed | DagNodeLifecycleState::RejectedDirtyRead => {
            DagNodeProgressStateWire::Failed
        }
    }
}

fn provider_process(provider: &ProviderWire) -> Option<ProviderProcessWire> {
    match provider {
        ProviderWire::Unknown { process_state, .. } | ProviderWire::Found { process_state, .. } => {
            Some(*process_state)
        }
        ProviderWire::NotRequested
        | ProviderWire::Unbound { .. }
        | ProviderWire::Missing { .. }
        | ProviderWire::Mismatch { .. } => None,
    }
}

fn dedupe_diagnostics(values: Vec<Diagnostic>) -> Vec<Diagnostic> {
    let mut output = Vec::new();
    for value in values {
        if !output.contains(&value) {
            output.push(value);
        }
    }
    output
}

fn add_source_unknown_diagnostics(
    readback: &DagNodeReceiptReadback,
    diagnostics: &mut Vec<Diagnostic>,
) {
    if let DagNodeReceiptNodeState::Unknown { reason } = readback.node_state() {
        diagnostics.push(Diagnostic::SourceUnknown {
            surface: SourceSurface::NodeState,
            reason: reason.clone(),
        });
    }
    if let DagNodeReceiptAttempt::Unknown { reason, .. } = readback.attempt() {
        diagnostics.push(Diagnostic::SourceUnknown {
            surface: SourceSurface::Attempt,
            reason: reason.clone(),
        });
    }
    if let DagExecutionReadback::Unknown { reason } = readback.execution() {
        diagnostics.push(Diagnostic::SourceUnknown {
            surface: SourceSurface::Execution,
            reason: reason.clone(),
        });
    }
    if let DagNodeReceiptHandoff::Unknown { reason } = readback.handoff() {
        diagnostics.push(Diagnostic::SourceUnknown {
            surface: SourceSurface::Handoff,
            reason: reason.clone(),
        });
    }
}

fn dedupe_missing(values: Vec<Missing>) -> Vec<Missing> {
    let mut output = Vec::new();
    for value in values {
        if !output.contains(&value) {
            output.push(value);
        }
    }
    output
}

fn projection(
    state: DagNodeProgressStateWire,
    missing_evidence: Vec<Missing>,
    diagnostics: Vec<Diagnostic>,
) -> DagNodeProgressProjectionWire {
    DagNodeProgressProjectionWire {
        state,
        missing_evidence,
        diagnostics,
    }
}

fn receipt_wire(state: &DagNodeReceiptState) -> DagNodeReceiptWire {
    match state {
        DagNodeReceiptState::Absent => DagNodeReceiptWire::Absent,
        DagNodeReceiptState::Pending {
            request_digest,
            observed_at_ms,
            ..
        } => DagNodeReceiptWire::Found {
            state: DagNodeReceiptStateWire::Pending,
            request_digest: request_digest.clone(),
            observed_at_ms: *observed_at_ms,
            completed_node_revision: None,
        },
        DagNodeReceiptState::Sealed {
            request_digest,
            observed_at_ms,
            completed_node_revision,
            ..
        } => DagNodeReceiptWire::Found {
            state: DagNodeReceiptStateWire::Sealed,
            request_digest: request_digest.clone(),
            observed_at_ms: *observed_at_ms,
            completed_node_revision: Some(*completed_node_revision),
        },
    }
}

fn node_state_wire(state: &DagNodeReceiptNodeState) -> DagNodeReceiptNodeStateWire {
    match state {
        DagNodeReceiptNodeState::Unknown { reason } => DagNodeReceiptNodeStateWire::Unknown {
            reason: reason.clone(),
        },
        DagNodeReceiptNodeState::Found(node) => DagNodeReceiptNodeStateWire::Found {
            node: DagNodeStateWire {
                node_id: node.node_id(),
                state: node.state().to_owned(),
                goal_id: node.goal_id(),
                dag_revision: node.dag_revision(),
                node_revision: node.node_revision(),
                lifecycle: lifecycle_wire(node.lifecycle()),
                lifecycle_reason: node.lifecycle_reason().map(str::to_owned),
                updated_at_ms: node.updated_at_ms(),
            },
        },
    }
}

fn lifecycle_wire(
    value: crate::forge_source::forge_reads::dag_node_receipt::ForgeDagNodeLifecycle,
) -> DagNodeLifecycleWire {
    use crate::forge_source::forge_reads::dag_node_receipt::ForgeDagNodeLifecycle as L;
    match value {
        L::Pending => DagNodeLifecycleWire::Pending,
        L::Active => DagNodeLifecycleWire::Active,
        L::Blocked => DagNodeLifecycleWire::Blocked,
        L::Completed => DagNodeLifecycleWire::Completed,
        L::Failed => DagNodeLifecycleWire::Failed,
        L::Skipped => DagNodeLifecycleWire::Skipped,
        L::Cancelled => DagNodeLifecycleWire::Cancelled,
    }
}

fn provider_snapshot_wire(value: Option<Uuid>) -> ProviderSnapshotWire {
    value.map_or(ProviderSnapshotWire::Absent, |snapshot_id| {
        ProviderSnapshotWire::CallerCorrelation {
            snapshot_id,
            trust: ProviderSnapshotTrustWire::Unverified,
        }
    })
}

fn attempt_wire(value: &DagNodeReceiptAttempt) -> DagNodeReceiptAttemptWire {
    match value {
        DagNodeReceiptAttempt::Unknown {
            reason,
            provider_snapshot_id,
        } => DagNodeReceiptAttemptWire::Unknown {
            reason: reason.clone(),
            provider_snapshot: provider_snapshot_wire(*provider_snapshot_id),
        },
        DagNodeReceiptAttempt::ForgeExecution {
            execution_id,
            provider_snapshot_id,
        } => DagNodeReceiptAttemptWire::ForgeExecution {
            execution_id: *execution_id,
            provider_snapshot: provider_snapshot_wire(*provider_snapshot_id),
        },
    }
}

fn execution_wire(value: &DagExecutionReadback) -> ExecutionReadbackWire {
    match value {
        DagExecutionReadback::Absent => ExecutionReadbackWire::Absent,
        DagExecutionReadback::Unknown { reason } => ExecutionReadbackWire::Unknown {
            reason: reason.clone(),
        },
        DagExecutionReadback::Found {
            record,
            stdout_capture,
        } => ExecutionReadbackWire::Found {
            record: execution_record_wire(record),
            stdout_capture: stdout_capture_wire(stdout_capture),
        },
    }
}

fn execution_record_wire(
    value: &crate::forge_source::forge_reads::dag_node_receipt::DagExecutionRecord,
) -> ExecutionRecordWire {
    use crate::forge_source::forge_reads::dag_node_receipt::{
        ForgeExecutionFailureCode as F, ForgeExecutionMode as M,
    };
    ExecutionRecordWire {
        execution_id: value.execution_id(),
        workspace_id: value.workspace_id(),
        activity_id: value.activity_id(),
        mode: match value.mode() {
            M::Shell => ExecutionModeWire::Shell,
            M::Structured => ExecutionModeWire::Structured,
        },
        cwd_base64: value.cwd_base64().map(str::to_owned),
        timeout_ms: value.timeout_ms(),
        output_limit: value.output_limit(),
        permissions: ExecutionPermissionsWire {
            workspace_read: value.permissions().workspace_read(),
            workspace_write: value.permissions().workspace_write(),
            network: value.permissions().network(),
        },
        state: execution_state_wire(value.state()),
        revision: value.revision(),
        created_at_ms: value.created_at_ms(),
        updated_at_ms: value.updated_at_ms(),
        terminal: value.terminal(),
        request_digest: value.request_digest().to_owned(),
        failure_code: value.failure_code().map(|code| match code {
            F::Admission => ExecutionFailureCodeWire::Admission,
            F::SandboxUnavailable => ExecutionFailureCodeWire::SandboxUnavailable,
            F::InvalidWorkingDirectory => ExecutionFailureCodeWire::InvalidWorkingDirectory,
            F::ProcessSpawn => ExecutionFailureCodeWire::ProcessSpawn,
            F::Supervision => ExecutionFailureCodeWire::Supervision,
        }),
        outcome: value.outcome().map(execution_outcome_wire),
        provenance: value.provenance().map(execution_provenance_wire),
        verification: value.verification().map(verification_wire),
    }
}

fn execution_state_wire(value: ForgeExecutionState) -> ForgeExecutionStateWire {
    match value {
        ForgeExecutionState::Starting => ForgeExecutionStateWire::Starting,
        ForgeExecutionState::Running => ForgeExecutionStateWire::Running,
        ForgeExecutionState::Completed => ForgeExecutionStateWire::Completed,
        ForgeExecutionState::Failed => ForgeExecutionStateWire::Failed,
        ForgeExecutionState::TimedOut => ForgeExecutionStateWire::TimedOut,
        ForgeExecutionState::Cancelled => ForgeExecutionStateWire::Cancelled,
        ForgeExecutionState::Interrupted => ForgeExecutionStateWire::Interrupted,
    }
}

fn execution_outcome_wire(
    value: &crate::forge_source::forge_reads::dag_node_receipt::ForgeExecutionOutcome,
) -> ExecutionOutcomeWire {
    ExecutionOutcomeWire {
        status: match value.status() {
            ForgeExecutionCompletion::Exited => ExecutionCompletionWire::Exited,
            ForgeExecutionCompletion::TimedOut => ExecutionCompletionWire::TimedOut,
            ForgeExecutionCompletion::Cancelled => ExecutionCompletionWire::Cancelled,
        },
        exit_code: value.exit_code(),
        signal: value.signal(),
        duration_ms: value.duration_ms(),
        stdout: output_summary_wire(value.stdout()),
        stderr: output_summary_wire(value.stderr()),
    }
}
fn output_summary_wire(
    value: &crate::forge_source::forge_reads::dag_node_receipt::ForgeExecutionOutputSummary,
) -> ExecutionOutputSummaryWire {
    ExecutionOutputSummaryWire {
        retained_bytes: value.retained_bytes(),
        total_bytes: value.total_bytes(),
        truncated: value.truncated(),
    }
}

fn execution_provenance_wire(value: &ForgeExecutionProvenance) -> ExecutionProvenanceWire {
    use crate::forge_source::forge_reads::dag_node_receipt::{
        ForgeExecutionPrincipal as P, ForgeProjectCommandClass as C,
    };
    ExecutionProvenanceWire {
        session_id: value.session_id(),
        agent_id: value.agent_id(),
        agent_revision: value.agent_revision(),
        principal: match value.principal() {
            P::TrustedStdio => ExecutionPrincipalWire::TrustedStdio,
            P::DirectToken { token_id } => ExecutionPrincipalWire::DirectToken {
                token_id: *token_id,
            },
            P::OAuthGrant { grant_id } => ExecutionPrincipalWire::OAuthGrant {
                grant_id: *grant_id,
            },
        },
        goal_id: value.goal_id(),
        goal_revision: value.goal_revision(),
        dag_revision: value.dag_revision(),
        node_id: value.node_id(),
        node_revision: value.node_revision(),
        command_id: value.command_id().to_owned(),
        project_command: value
            .project_command()
            .map(|command| DagProjectCommandWire {
                class: match command.class() {
                    C::Verify => DagProjectCommandClassWire::Verify,
                    C::GeneratedPackage => DagProjectCommandClassWire::GeneratedPackage,
                },
                catalog_fingerprint: command.catalog_fingerprint().to_owned(),
            }),
    }
}

fn stdout_capture_wire(value: &DagStdoutCapture) -> StdoutCaptureWire {
    match value {
        DagStdoutCapture::Unknown { reason } => StdoutCaptureWire::Unknown {
            reason: reason.clone(),
        },
        DagStdoutCapture::Captured {
            kind,
            digest_algorithm,
            digest,
            captured_bytes,
            total_bytes,
            truncated,
        } => {
            let digest_algorithm = match digest_algorithm {
                DagDigestAlgorithm::Blake3 => DigestAlgorithmWire::Blake3,
                DagDigestAlgorithm::Sha256 => DigestAlgorithmWire::Sha256,
            };
            match kind {
                DagStdoutCaptureKind::Complete => StdoutCaptureWire::Complete {
                    digest_algorithm,
                    digest: digest.clone(),
                    captured_bytes: *captured_bytes,
                    total_bytes: *total_bytes,
                    truncated: *truncated,
                },
                DagStdoutCaptureKind::CapturedPrefix => StdoutCaptureWire::CapturedPrefix {
                    digest_algorithm,
                    digest: digest.clone(),
                    captured_bytes: *captured_bytes,
                    total_bytes: *total_bytes,
                    truncated: *truncated,
                },
            }
        }
    }
}

fn verification_wire(value: &ForgeVerificationEvidence) -> VerificationEvidenceWire {
    use crate::forge_source::forge_reads::dag_node_receipt::{
        ForgeVerificationDisposition as D, ForgeVerificationOutputIntegrity as I,
        ForgeVerificationState as S,
    };
    VerificationEvidenceWire {
        execution_id: value.execution_id(),
        workspace_id: value.workspace_id(),
        revision: value.revision(),
        created_at_ms: value.created_at_ms(),
        updated_at_ms: value.updated_at_ms(),
        state: match value.state() {
            S::Starting => VerificationStateWire::Starting,
            S::Terminal => VerificationStateWire::Terminal,
        },
        disposition: value.disposition().map(|v| match v {
            D::Accepted => VerificationDispositionWire::Accepted,
            D::Rejected => VerificationDispositionWire::Rejected,
            D::Incomplete => VerificationDispositionWire::Incomplete,
            D::RecoveryRequired => VerificationDispositionWire::RecoveryRequired,
        }),
        output_integrity: value.output_integrity().map(|v| match v {
            I::Complete => VerificationOutputIntegrityWire::Complete,
            I::Gapped => VerificationOutputIntegrityWire::Gapped,
            I::Truncated => VerificationOutputIntegrityWire::Truncated,
            I::GappedAndTruncated => VerificationOutputIntegrityWire::GappedAndTruncated,
        }),
        output_fingerprint: value.output_fingerprint().map(str::to_owned),
        catalog_fingerprint: value.catalog_fingerprint().map(str::to_owned),
        input: VerificationInputWire {
            input_id: value.input().input_id(),
            fingerprint: value.input().fingerprint().to_owned(),
            policy: value.input().policy(),
            file_count: value.input().file_count(),
            total_bytes: value.input().total_bytes(),
        },
        requirements: value
            .requirements()
            .iter()
            .map(|r| VerificationRequirementWire {
                execution_id: r.execution_id(),
                goal_id: r.goal_id(),
                goal_revision: r.goal_revision(),
                requirement_index: r.requirement_index(),
            })
            .collect(),
    }
}

fn handoff_wire(value: &DagNodeReceiptHandoff) -> DagNodeReceiptHandoffWire {
    match value {
        DagNodeReceiptHandoff::Pending => DagNodeReceiptHandoffWire::Pending,
        DagNodeReceiptHandoff::Unknown { reason } => DagNodeReceiptHandoffWire::Unknown {
            reason: reason.clone(),
        },
        DagNodeReceiptHandoff::Found {
            preimage_source: _,
            preimage_is_live_write_authority,
            input,
            output,
            completed_at_ms,
            upserted_paths,
            deleted_paths,
            live_application_binding_unknown: _,
        } => DagNodeReceiptHandoffWire::Found {
            preimage_source: PreimageSourceWire::NodeWorkspaceInputManifest,
            preimage_is_live_write_authority: *preimage_is_live_write_authority,
            input_manifest: tree_manifest_wire(input),
            output_manifest: DagOutputManifestWire {
                commit_oid: output.commit_oid().to_owned(),
                tree_blake3: output.tree_blake3().to_owned(),
                file_count: output.file_count(),
                completed_at_ms: *completed_at_ms,
            },
            upserted_paths: changed_paths_wire(upserted_paths),
            deleted_paths: changed_paths_wire(deleted_paths),
            live_application_binding: LiveApplicationBindingWire {
                kind: LiveApplicationBindingKindWire::Unknown,
            },
        },
    }
}
fn tree_manifest_wire(
    value: &crate::forge_source::forge_reads::dag_node_receipt::DagTreeManifest,
) -> DagTreeManifestWire {
    DagTreeManifestWire {
        commit_oid: value.commit_oid().to_owned(),
        tree_blake3: value.tree_blake3().to_owned(),
        file_count: value.file_count(),
    }
}
fn changed_paths_wire(value: &DagChangedPaths) -> DagChangedPathsWire {
    DagChangedPathsWire {
        encoding: DagChangedPathEncodingWire::Base64Utf8Path,
        entries: value
            .entries()
            .iter()
            .map(|entry| DagChangedPathEntryWire {
                path_base64: entry.path_base64().to_owned(),
                before: file_state_wire(entry.before()),
                after: file_state_wire(entry.after()),
            })
            .collect(),
        count: value.count(),
        truncated: value.truncated(),
    }
}
fn file_state_wire(value: &DagManifestFileState) -> DagManifestFileStateWire {
    match value {
        DagManifestFileState::Absent => DagManifestFileStateWire::Absent,
        DagManifestFileState::File {
            content_blake3,
            mode,
        } => DagManifestFileStateWire::File {
            content_blake3: content_blake3.clone(),
            mode: *mode,
        },
    }
}

fn node_acceptance_wire(value: &DagNodeAcceptance) -> DagNodeAcceptanceWire {
    match value {
        DagNodeAcceptance::Unknown { reason } => DagNodeAcceptanceWire::Unknown {
            reason: reason.clone(),
        },
        DagNodeAcceptance::Pending {
            reason,
            candidate_commit_oid,
            candidate_tree_blake3,
            candidate_file_count,
            gate_command_id,
            catalog_fingerprint,
        } => DagNodeAcceptanceWire::Pending {
            reason: reason.clone(),
            candidate_commit_oid: candidate_commit_oid.clone(),
            candidate_tree_blake3: candidate_tree_blake3.clone(),
            candidate_file_count: *candidate_file_count,
            gate_command_id: gate_command_id.clone(),
            catalog_fingerprint: catalog_fingerprint.clone(),
        },
        DagNodeAcceptance::Rejected {
            reason,
            candidate_commit_oid,
            candidate_tree_blake3,
            candidate_file_count,
            gate_command_id,
            catalog_fingerprint,
            execution_id,
            violation_path,
        } => DagNodeAcceptanceWire::Rejected {
            reason: reason.clone(),
            candidate_commit_oid: candidate_commit_oid.clone(),
            candidate_tree_blake3: candidate_tree_blake3.clone(),
            candidate_file_count: *candidate_file_count,
            gate_command_id: gate_command_id.clone(),
            catalog_fingerprint: catalog_fingerprint.clone(),
            execution_id: *execution_id,
            violation_path: violation_path.clone(),
        },
        DagNodeAcceptance::Verified {
            declaration_version,
            gate_command_id,
            catalog_fingerprint,
            execution_id,
            verification_input_id,
            verification_input_fingerprint,
            input_commit_oid,
            input_tree_blake3,
            candidate_commit_oid,
            candidate_tree_blake3,
            candidate_file_count,
            declared_write_paths,
            accepted_at_ms,
        } => DagNodeAcceptanceWire::Verified {
            declaration_version: *declaration_version,
            gate_command_id: gate_command_id.clone(),
            catalog_fingerprint: catalog_fingerprint.clone(),
            execution_id: *execution_id,
            verification_input_id: *verification_input_id,
            verification_input_fingerprint: verification_input_fingerprint.clone(),
            input_commit_oid: input_commit_oid.clone(),
            input_tree_blake3: input_tree_blake3.clone(),
            candidate_commit_oid: candidate_commit_oid.clone(),
            candidate_tree_blake3: candidate_tree_blake3.clone(),
            candidate_file_count: *candidate_file_count,
            declared_write_paths: declared_write_paths.clone(),
            accepted_at_ms: *accepted_at_ms,
        },
    }
}
fn goal_settlement_wire(value: &DagGoalSettlement) -> DagGoalSettlementWire {
    match value.kind() {
        DagGoalSettlementState::Absent => DagGoalSettlementWire::Absent {
            scope: DagGoalSettlementScopeWire::GoalDagRevision,
            attempt_proof: value.attempt_proof(),
        },
        DagGoalSettlementState::Found => DagGoalSettlementWire::Found {
            scope: DagGoalSettlementScopeWire::GoalDagRevision,
            attempt_proof: value.attempt_proof(),
            settlement_id: value.settlement_id().unwrap_or(Uuid::nil()),
            state: value.state().unwrap_or_default().to_owned(),
            settled_at_ms: value.settled_at_ms().unwrap_or_default(),
            terminal_sink_node_ids: value.terminal_sink_node_ids().to_vec(),
            requested_node_is_terminal_sink: value
                .requested_node_is_terminal_sink()
                .unwrap_or_default(),
            settled_tree_blake3: value.settled_tree_blake3().unwrap_or_default().to_owned(),
            settled_file_count: value.settled_file_count().unwrap_or_default(),
        },
    }
}

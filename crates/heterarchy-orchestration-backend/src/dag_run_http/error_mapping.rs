//! Fail-closed HTTP response and error mappings for DAG-run and `DagRunRuntimeDispatcher` operations.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use heterarchy_orchestration_operations::{DagRunError, SnapshotValidationError};
use heterarchy_orchestration_runtime::execution_supervisor::ExecutionSupervisorError;
use heterarchy_orchestration_runtime::{DagRunDispatchError, RuntimeError};
use serde::Serialize;

use crate::ApiError;
use crate::wire::dag_run::DagRunErrorResponse;

pub(crate) enum DagRunReply<T> {
    Success(StatusCode, T),
    DomainRejected(StatusCode, DagRunErrorResponse),
}

impl<T: Serialize> IntoResponse for DagRunReply<T> {
    fn into_response(self) -> Response {
        match self {
            Self::Success(status, payload) => (status, Json(payload)).into_response(),
            Self::DomainRejected(status, err) => (status, Json(err)).into_response(),
        }
    }
}

pub(super) fn map_dag_run_error<T>(error: DagRunError) -> Result<DagRunReply<T>, ApiError> {
    let detail = error.to_string();
    let (status, code) = match error {
        DagRunError::WorkerVerifierSpawnForbidden => {
            (StatusCode::FORBIDDEN, "WORKER_VERIFIER_SPAWN_FORBIDDEN")
        }
        DagRunError::SybilLineageViolation { .. } => {
            (StatusCode::CONFLICT, "SYBIL_LINEAGE_VIOLATION")
        }
        DagRunError::VerifierMustInherit => (StatusCode::CONFLICT, "VERIFIER_MUST_INHERIT"),
        DagRunError::ReadOnlyRoleMustInherit { .. } => {
            (StatusCode::CONFLICT, "READ_ONLY_ROLE_MUST_INHERIT")
        }
        DagRunError::SpawnDepthExceeded { .. } => (StatusCode::CONFLICT, "SPAWN_DEPTH_EXCEEDED"),
        DagRunError::MaxMembersExceeded { .. } => (StatusCode::CONFLICT, "MAX_MEMBERS_EXCEEDED"),
        DagRunError::ExcludedModelForbidden { .. } => {
            (StatusCode::UNPROCESSABLE_ENTITY, "EXCLUDED_MODEL_FORBIDDEN")
        }
        DagRunError::ExcludedModelUnresolved => (
            StatusCode::UNPROCESSABLE_ENTITY,
            "EXCLUDED_MODEL_UNRESOLVED",
        ),
        DagRunError::TurnBudgetExceeded { .. } => (StatusCode::CONFLICT, "TURN_BUDGET_EXCEEDED"),
        DagRunError::VerdictDiffDigestMismatch => {
            (StatusCode::CONFLICT, "VERDICT_DIFF_DIGEST_MISMATCH")
        }
        DagRunError::ReviewNotAccepted => (StatusCode::CONFLICT, "REVIEW_NOT_ACCEPTED"),
        DagRunError::InvalidStateTransition(_) => {
            (StatusCode::CONFLICT, "INVALID_STATE_TRANSITION")
        }
        DagRunError::NotFound(_) => return Err(ApiError::NotFound),
        DagRunError::Operations(ops_err) => {
            return Err(ApiError::Runtime(RuntimeError::from(ops_err)));
        }
    };
    Ok(DagRunReply::DomainRejected(
        status,
        DagRunErrorResponse::permanent(code, detail),
    ))
}

pub(super) fn map_dag_run_dispatch_error<T>(
    error: DagRunDispatchError,
) -> Result<DagRunReply<T>, ApiError> {
    match error {
        DagRunDispatchError::DagRun(dag_run_err) => map_dag_run_error(dag_run_err),
        DagRunDispatchError::Operations(ops_err) => {
            Err(ApiError::Runtime(RuntimeError::from(ops_err)))
        }
        DagRunDispatchError::ProfileCatalog(profile_err) => {
            Err(ApiError::Runtime(RuntimeError::from(profile_err)))
        }
        DagRunDispatchError::ProfileMissing(_) => Err(ApiError::NotFound),
        DagRunDispatchError::ProfileInactive(_) => Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent("PROFILE_INACTIVE", error.to_string()),
        )),
        DagRunDispatchError::MemberAlreadyInFlight { .. } => Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent("MEMBER_ALREADY_IN_FLIGHT", error.to_string()),
        )),
        DagRunDispatchError::MemberNotWakeQueued { .. } => Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent("MEMBER_NOT_WAKE_QUEUED", error.to_string()),
        )),
        DagRunDispatchError::SnapshotValidation(validation_err) => {
            map_dispatch_snapshot_validation_error(&validation_err)
        }
        DagRunDispatchError::Supervisor(sup_err) => map_dispatch_supervisor_error(sup_err),
        DagRunDispatchError::InvalidSlotConfiguration { .. } => {
            Err(ApiError::Runtime(RuntimeError::InvalidInput))
        }
        DagRunDispatchError::OperationsCatalogPoisoned
        | DagRunDispatchError::ProfileCatalogPoisoned
        | DagRunDispatchError::InflightGuardPoisoned
        | DagRunDispatchError::SemaphoreClosed
        | DagRunDispatchError::ForgeBridge("unavailable") => Err(ApiError::Unavailable),
        DagRunDispatchError::ForgeBridge("denied") => Ok(DagRunReply::DomainRejected(
            StatusCode::FORBIDDEN,
            DagRunErrorResponse::permanent("FORGE_BRIDGE_DENIED", error.to_string()),
        )),
        DagRunDispatchError::ForgeBridge(_)
        | DagRunDispatchError::UnsupportedOutboxFactKind(_)
        | DagRunDispatchError::OutboxDestinationMismatch { .. }
        | DagRunDispatchError::OutboxSequenceRegression { .. }
        | DagRunDispatchError::OutboxDigestMismatch => Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent("ORCHESTRATION_CONFLICT", error.to_string()),
        )),
    }
}

fn map_dispatch_snapshot_validation_error<T>(
    error: &SnapshotValidationError,
) -> Result<DagRunReply<T>, ApiError> {
    let code = match error {
        SnapshotValidationError::MissingExecutionPreference => "MISSING_EXECUTION_PREFERENCE",
        SnapshotValidationError::ProfileRevisionMismatch => "PROFILE_REVISION_MISMATCH",
        SnapshotValidationError::EngineMismatch => "ENGINE_MISMATCH",
        SnapshotValidationError::ModelMismatch => "MODEL_MISMATCH",
        SnapshotValidationError::ReasoningMismatch => "REASONING_MISMATCH",
        SnapshotValidationError::RolePromptMismatch => "ROLE_PROMPT_MISMATCH",
        SnapshotValidationError::IncompatibleEngineModel => "INCOMPATIBLE_ENGINE_MODEL",
        SnapshotValidationError::ExcludedModelForbidden { .. } => {
            return Ok(DagRunReply::DomainRejected(
                StatusCode::UNPROCESSABLE_ENTITY,
                DagRunErrorResponse::permanent("EXCLUDED_MODEL_FORBIDDEN", error.to_string()),
            ));
        }
        SnapshotValidationError::ForbiddenSsdBuildWorktree => "FORBIDDEN_SSD_BUILD_WORKTREE",
        SnapshotValidationError::InvalidWorktreePath(_) => "INVALID_WORKTREE_PATH",
        SnapshotValidationError::InvalidIdentity(_)
        | SnapshotValidationError::InvalidGrantWindow
        | SnapshotValidationError::InvalidTimeout(_) => {
            return Err(ApiError::Runtime(RuntimeError::InvalidInput));
        }
    };
    Ok(DagRunReply::DomainRejected(
        StatusCode::CONFLICT,
        DagRunErrorResponse::permanent(code, error.to_string()),
    ))
}

fn map_dispatch_supervisor_error<T>(
    error: ExecutionSupervisorError,
) -> Result<DagRunReply<T>, ApiError> {
    match error {
        ExecutionSupervisorError::ForbiddenSsdBuildWorktree(_) => Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "FORBIDDEN_SSD_BUILD_WORKTREE",
                "DAG-run worktrees under /Volumes/256.SSD/RustBuild are strictly forbidden",
            ),
        )),
        ExecutionSupervisorError::InvalidWorktreePath(_)
        | ExecutionSupervisorError::MissingWorktreeDirectory(_) => Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_WORKTREE_PATH",
                "DAG-run member worktree path is invalid or missing on disk",
            ),
        )),
        ExecutionSupervisorError::InvalidExecutablePath(_)
        | ExecutionSupervisorError::ForbiddenSsdBuildExecutable(_) => {
            Ok(DagRunReply::DomainRejected(
                StatusCode::CONFLICT,
                DagRunErrorResponse::permanent(
                    "INVALID_CLI_EXECUTABLE",
                    "Configured CLI executable path violates launch hygiene rules",
                ),
            ))
        }
        ExecutionSupervisorError::CliProviderDisabled { engine } => {
            Ok(DagRunReply::DomainRejected(
                StatusCode::UNPROCESSABLE_ENTITY,
                DagRunErrorResponse::permanent(
                    "CLI_PROVIDER_DISABLED",
                    format!("CLI provider '{engine}' is disabled by operator configuration"),
                ),
            ))
        }
        ExecutionSupervisorError::AttemptNotFound(_) => Err(ApiError::NotFound),
        ExecutionSupervisorError::AttemptNotPrepared(_) => Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_STATE_TRANSITION",
                "Execution attempt is not in Prepared state",
            ),
        )),
        ExecutionSupervisorError::CancelledBeforeSpawn => Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "DAG_RUN_TURN_CANCELLED",
                "DAG-run member turn was cancelled before process spawn",
            ),
        )),
        ExecutionSupervisorError::InvalidCliArgument { .. }
        | ExecutionSupervisorError::InvalidExecutionContext(_)
        | ExecutionSupervisorError::InvalidConcurrencyLimit
        | ExecutionSupervisorError::InvalidOwnershipIdentity(_)
        | ExecutionSupervisorError::RemoteRunner(
            heterarchy_orchestration_runtime::execution_supervisor::RunnerClientError::InvalidRequest,
        ) => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
        ExecutionSupervisorError::Operations(ops_err) => {
            Err(ApiError::Runtime(RuntimeError::from(*ops_err)))
        }
        ExecutionSupervisorError::CatalogPoisoned
        | ExecutionSupervisorError::ConcurrencyBridgeClosed
        | ExecutionSupervisorError::BlockingTaskJoinFailed
        | ExecutionSupervisorError::OutputCapture(_)
        | ExecutionSupervisorError::ClockBeforeUnixEpoch
        | ExecutionSupervisorError::BootIdUnavailable(_)
        | ExecutionSupervisorError::ProcessGroupNotIsolated { .. }
        | ExecutionSupervisorError::ProcessProbeFailed(_)
        | ExecutionSupervisorError::ProcessProbeParse(_)
        | ExecutionSupervisorError::OwnershipMismatch { .. }
        | ExecutionSupervisorError::KillCommandFailed { .. }
        | ExecutionSupervisorError::GroupTerminationUnconfirmed { .. }
        | ExecutionSupervisorError::RemoteRunner(_)
        | ExecutionSupervisorError::Io(_) => Err(ApiError::Unavailable),
    }
}

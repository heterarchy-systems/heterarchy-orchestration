//! Wire DTOs and bidirectional conversions for single-flight DAG-run member turn dispatch.

use std::path::PathBuf;

use forge_domain::{ActivityId, DirectTokenId, WorkspaceId};
use heterarchy_orchestration_operations::{
    AssignmentExecutionSnapshot, DagRunTurnOutput, ExecutionPermissions, ExecutionTimeouts,
    ForgeWorktreeRef, LatestExecutionSnapshot, LeaseRef, McpGrant, SnapshotValidationError,
};
use heterarchy_orchestration_runtime::execution_supervisor::{
    SupervisionOutcome, TerminationDisposition,
};
use heterarchy_orchestration_runtime::{
    DagRunDispatchTurnRequest, DagRunDispatchedTurnOutcome, DagRunTurnDisposition,
    ModelAutoFailoverReceipt,
};
use heterarchy_orchestration_sessions::RolePromptDigest;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    DagRunClaimedTurnBatchWire, DagRunErrorResponse, DagRunMemberWire, parse_dag_run_commit_oid,
    parse_non_zero_digest_hex,
};
use crate::wire::autonomy_loop::{
    ExecutionPermissionsWire, ExecutionPreferenceWire, ExecutionTimeoutsWire,
    LaunchLedgerRecordWire, McpGrantWire, encode_sha256_hex,
};
use crate::{ApiError, RuntimeError, canonical_uuid};

/// Request to dispatch and supervise one single-flight `WakeQueued` DAG-run member turn.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DispatchDagRunTurnRequest {
    pub snapshot_request_id: String,
    pub snapshot_id: String,
    pub activity_id: String,
    #[serde(default)]
    pub default_worktree_path: String,
    pub lease_id: String,
    pub lease_revision: u64,
    pub lease_expires_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_grant: Option<McpGrantWire>,
    pub permissions: ExecutionPermissionsWire,
    pub timeouts: ExecutionTimeoutsWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatched_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clean_exit_output_commit_oid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clean_exit_output_tree_blake3_hex: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forge_session_id: Option<String>,
    #[serde(default)]
    pub allow_subagents: bool,
}

impl DispatchDagRunTurnRequest {
    /// Validate and convert this wire request into a domain [`DagRunDispatchTurnRequest`].
    ///
    /// # Errors
    /// Returns [`ApiError`] for malformed identities, grant windows, or timeouts, and
    /// `Ok(Err(DagRunErrorResponse))` when `default_worktree_path` targets `/Volumes/256.SSD/RustBuild`.
    pub(crate) fn to_domain(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        member_id: Uuid,
        fallback_dispatched_at_ms: i64,
    ) -> Result<Result<DagRunDispatchTurnRequest, DagRunErrorResponse>, ApiError> {
        if workspace_id.into_uuid().is_nil() || dag_run_id.is_nil() || member_id.is_nil() {
            return Err(ApiError::InvalidIdentity);
        }
        let snapshot_request_id = canonical_uuid(&self.snapshot_request_id)?;
        let snapshot_id = canonical_uuid(&self.snapshot_id)?;
        let activity_id = ActivityId::from_uuid(canonical_uuid(&self.activity_id)?);
        let lease = LeaseRef::new(
            canonical_uuid(&self.lease_id)?,
            self.lease_revision,
            self.lease_expires_at_ms,
        )
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
        let mcp_grant = parse_optional_mcp_grant(self.mcp_grant.as_ref())?;
        let permissions = ExecutionPermissions::new(
            self.permissions.allow_workspace_write,
            self.permissions.allow_local_shell,
            self.permissions.allow_network,
        );
        let timeouts = ExecutionTimeouts::new(
            self.timeouts.startup_timeout_ms,
            self.timeouts.execution_timeout_ms,
            self.timeouts.termination_grace_ms,
        )
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
        let dispatched_at_ms = match self.dispatched_at_ms {
            Some(ts) if ts < 0 => return Err(ApiError::Runtime(RuntimeError::InvalidInput)),
            Some(ts) => ts,
            None => fallback_dispatched_at_ms,
        };
        if let Some(raw_session_id) = &self.forge_session_id {
            let _ = canonical_uuid(raw_session_id)?;
        }
        let clean_exit_output = parse_clean_exit_output(
            self.clean_exit_output_commit_oid.as_deref(),
            self.clean_exit_output_tree_blake3_hex.as_deref(),
        )?;
        let raw_worktree =
            if self.default_worktree_path.trim().is_empty() && self.forge_session_id.is_some() {
                "/var/tmp/heterarchy-forge-auto-provision"
            } else {
                self.default_worktree_path.as_str()
            };
        let default_worktree = match ForgeWorktreeRef::new(PathBuf::from(raw_worktree)) {
            Ok(valid) => valid,
            Err(SnapshotValidationError::ForbiddenSsdBuildWorktree) => {
                return Ok(Err(DagRunErrorResponse::permanent(
                    "FORBIDDEN_SSD_BUILD_WORKTREE",
                    "DAG-run worktrees under /Volumes/256.SSD/RustBuild are strictly forbidden",
                )));
            }
            Err(_) => return Err(ApiError::Runtime(RuntimeError::InvalidInput)),
        };

        Ok(Ok(DagRunDispatchTurnRequest {
            snapshot_request_id,
            snapshot_id,
            workspace_id,
            dag_run_id,
            member_id,
            activity_id,
            default_worktree,
            lease,
            mcp_grant,
            permissions,
            timeouts,
            dispatched_at_ms,
            clean_exit_output,
            allow_subagents: self.allow_subagents,
            mcp_servers: Vec::new(),
        }))
    }
}

impl From<&DagRunDispatchTurnRequest> for DispatchDagRunTurnRequest {
    fn from(req: &DagRunDispatchTurnRequest) -> Self {
        let (clean_exit_output_commit_oid, clean_exit_output_tree_blake3_hex) =
            match &req.clean_exit_output {
                Some(output) => (
                    Some(output.commit_oid.as_str().to_owned()),
                    Some(encode_sha256_hex(output.tree_blake3)),
                ),
                None => (None, None),
            };
        Self {
            snapshot_request_id: req.snapshot_request_id.to_string(),
            snapshot_id: req.snapshot_id.to_string(),
            activity_id: req.activity_id.into_uuid().to_string(),
            default_worktree_path: req.default_worktree.as_str().to_owned(),
            lease_id: req.lease.lease_id().to_string(),
            lease_revision: req.lease.lease_revision(),
            lease_expires_at_ms: req.lease.expires_at_ms(),
            mcp_grant: req.mcp_grant.map(|grant| McpGrantWire {
                token_id: grant.token_id().into_uuid().to_string(),
                issued_at_ms: grant.issued_at_ms(),
                expires_at_ms: grant.expires_at_ms(),
            }),
            permissions: ExecutionPermissionsWire {
                allow_workspace_write: req.permissions.allow_workspace_write(),
                allow_local_shell: req.permissions.allow_local_shell(),
                allow_network: req.permissions.allow_network(),
            },
            timeouts: ExecutionTimeoutsWire {
                startup_timeout_ms: req.timeouts.startup_timeout_ms(),
                execution_timeout_ms: req.timeouts.execution_timeout_ms(),
                termination_grace_ms: req.timeouts.termination_grace_ms(),
            },
            dispatched_at_ms: Some(req.dispatched_at_ms),
            clean_exit_output_commit_oid,
            clean_exit_output_tree_blake3_hex,
            forge_session_id: None,
            allow_subagents: req.allow_subagents,
        }
    }
}

impl From<DagRunDispatchTurnRequest> for DispatchDagRunTurnRequest {
    fn from(req: DagRunDispatchTurnRequest) -> Self {
        Self::from(&req)
    }
}

/// Wire projection of the immutable [`AssignmentExecutionSnapshot`] sealed immediately before spawn.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CommittedExecutionSnapshotWire {
    pub snapshot_id: Uuid,
    pub workspace_id: Uuid,
    pub goal_id: Uuid,
    pub dag_revision: i64,
    pub node_id: Uuid,
    pub assignment_id: Uuid,
    pub attempt: u32,
    pub activity_id: Uuid,
    pub profile_id: Uuid,
    pub profile_revision: i64,
    pub resolved_engine: String,
    pub resolved_model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_reasoning: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_prompt_digest_hex: Option<String>,
    pub worktree_path: String,
    pub lease_id: Uuid,
    pub lease_revision: u64,
    pub lease_expires_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_grant: Option<McpGrantWire>,
    pub permissions: ExecutionPermissionsWire,
    pub timeouts: ExecutionTimeoutsWire,
    pub committed_at_ms: i64,
}

impl From<&AssignmentExecutionSnapshot> for CommittedExecutionSnapshotWire {
    fn from(snapshot: &AssignmentExecutionSnapshot) -> Self {
        let attempt = snapshot.attempt_key();
        Self {
            snapshot_id: snapshot.snapshot_id(),
            workspace_id: attempt.workspace_id().into_uuid(),
            goal_id: attempt.goal_id().into_uuid(),
            dag_revision: attempt.dag_revision().get(),
            node_id: attempt.node_id().into_uuid(),
            assignment_id: attempt.assignment_id().into_uuid(),
            attempt: attempt.attempt(),
            activity_id: snapshot.activity_id().into_uuid(),
            profile_id: snapshot.profile_id().into_uuid(),
            profile_revision: snapshot.profile_revision().get(),
            resolved_engine: snapshot.resolved_engine().as_str().to_owned(),
            resolved_model: snapshot.resolved_model().to_owned(),
            resolved_reasoning: snapshot.resolved_reasoning().map(str::to_owned),
            role_prompt_digest_hex: snapshot
                .role_prompt_digest()
                .as_ref()
                .map(RolePromptDigest::to_hex),
            worktree_path: snapshot.worktree().as_str().to_owned(),
            lease_id: snapshot.lease().lease_id(),
            lease_revision: snapshot.lease().lease_revision(),
            lease_expires_at_ms: snapshot.lease().expires_at_ms(),
            mcp_grant: snapshot.mcp_grant().map(|grant| McpGrantWire {
                token_id: grant.token_id().into_uuid().to_string(),
                issued_at_ms: grant.issued_at_ms(),
                expires_at_ms: grant.expires_at_ms(),
            }),
            permissions: ExecutionPermissionsWire {
                allow_workspace_write: snapshot.permissions().allow_workspace_write(),
                allow_local_shell: snapshot.permissions().allow_local_shell(),
                allow_network: snapshot.permissions().allow_network(),
            },
            timeouts: ExecutionTimeoutsWire {
                startup_timeout_ms: snapshot.timeouts().startup_timeout_ms(),
                execution_timeout_ms: snapshot.timeouts().execution_timeout_ms(),
                termination_grace_ms: snapshot.timeouts().termination_grace_ms(),
            },
            committed_at_ms: snapshot.committed_at_ms(),
        }
    }
}

/// Wire projection of the [`SupervisionOutcome`] recorded in the Launch Ledger.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DispatchedTurnSupervisionWire {
    pub status: String,
    pub ledger: LaunchLedgerRecordWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub termination: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unknown_reason: Option<String>,
}

impl From<&SupervisionOutcome> for DispatchedTurnSupervisionWire {
    fn from(outcome: &SupervisionOutcome) -> Self {
        match outcome {
            SupervisionOutcome::Exited { ledger, exit_code } => Self {
                status: "EXITED".to_owned(),
                ledger: LaunchLedgerRecordWire::from(ledger),
                exit_code: Some(*exit_code),
                termination: None,
                unknown_reason: None,
            },
            SupervisionOutcome::TimedOut {
                ledger,
                termination,
            } => Self {
                status: "TIMED_OUT".to_owned(),
                ledger: LaunchLedgerRecordWire::from(ledger),
                exit_code: None,
                termination: Some(termination_disposition_str(*termination).to_owned()),
                unknown_reason: None,
            },
            SupervisionOutcome::Unknown { ledger, reason } => Self {
                status: "UNKNOWN".to_owned(),
                ledger: LaunchLedgerRecordWire::from(ledger),
                exit_code: None,
                termination: None,
                unknown_reason: Some(reason.as_str().to_owned()),
            },
        }
    }
}

const fn termination_disposition_str(disposition: TerminationDisposition) -> &'static str {
    match disposition {
        TerminationDisposition::AlreadyExited => "ALREADY_EXITED",
        TerminationDisposition::TerminatedAfterTerm => "TERMINATED_AFTER_TERM",
        TerminationDisposition::TerminatedAfterKill => "TERMINATED_AFTER_KILL",
        TerminationDisposition::BootMismatchSkipped => "BOOT_MISMATCH_SKIPPED",
    }
}

/// Wire projection of an automatic model failover receipt (`S1`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelAutoFailoverReceiptWire {
    pub workspace_id: Uuid,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub roster_name: String,
    pub from_provider: String,
    pub from_model_id: String,
    pub to_provider: String,
    pub to_model_id: String,
    pub to_effect: String,
    pub failure_kind: String,
    pub cooldown_until_ms: i64,
    pub switch_ordinal_for_turn: u32,
    pub preserved_committed_seen_seq: u64,
    pub switched_at_ms: i64,
}

impl From<&ModelAutoFailoverReceipt> for ModelAutoFailoverReceiptWire {
    fn from(receipt: &ModelAutoFailoverReceipt) -> Self {
        Self {
            workspace_id: receipt.workspace_id.into_uuid(),
            dag_run_id: receipt.dag_run_id,
            member_id: receipt.member_id,
            roster_name: receipt.roster_name.clone(),
            from_provider: receipt.from_provider.as_str().to_owned(),
            from_model_id: receipt.from_model_id.clone(),
            to_provider: receipt.to_provider.as_str().to_owned(),
            to_model_id: receipt.to_model_id.clone(),
            to_effect: receipt.to_effect.clone(),
            failure_kind: receipt.failure_kind.as_str().to_owned(),
            cooldown_until_ms: receipt.cooldown_until_ms,
            switch_ordinal_for_turn: receipt.switch_ordinal_for_turn,
            preserved_committed_seen_seq: receipt.preserved_committed_seen_seq,
            switched_at_ms: receipt.switched_at_ms,
        }
    }
}

/// Wire projection of the post-turn [`DagRunTurnDisposition`] applied to `ops_dag_run_members`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DispatchedTurnDispositionWire {
    pub kind: String,
    pub member: DagRunMemberWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub timed_out: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_failover_receipt: Option<ModelAutoFailoverReceiptWire>,
}

impl From<&DagRunTurnDisposition> for DispatchedTurnDispositionWire {
    fn from(disposition: &DagRunTurnDisposition) -> Self {
        match disposition {
            DagRunTurnDisposition::Completed { member, exit_code } => Self {
                kind: "COMPLETED".to_owned(),
                member: DagRunMemberWire::from(member),
                exit_code: Some(*exit_code),
                timed_out: false,
                auto_failover_receipt: None,
            },
            DagRunTurnDisposition::SuspendedQuota { member, exit_code } => Self {
                kind: "SUSPENDED_QUOTA".to_owned(),
                member: DagRunMemberWire::from(member),
                exit_code: Some(*exit_code),
                timed_out: false,
                auto_failover_receipt: None,
            },
            DagRunTurnDisposition::AutoFailedOver {
                member,
                exit_code,
                receipt,
            } => Self {
                kind: "AUTO_FAILED_OVER".to_owned(),
                member: DagRunMemberWire::from(member),
                exit_code: *exit_code,
                timed_out: false,
                auto_failover_receipt: Some(ModelAutoFailoverReceiptWire::from(receipt.as_ref())),
            },
            DagRunTurnDisposition::TransientFailed {
                member,
                exit_code,
                timed_out,
            } => Self {
                kind: "TRANSIENT_FAILED".to_owned(),
                member: DagRunMemberWire::from(member),
                exit_code: *exit_code,
                timed_out: *timed_out,
                auto_failover_receipt: None,
            },
            DagRunTurnDisposition::Stopped { member, exit_code } => Self {
                kind: "STOPPED".to_owned(),
                member: DagRunMemberWire::from(member),
                exit_code: *exit_code,
                timed_out: false,
                auto_failover_receipt: None,
            },
            DagRunTurnDisposition::CancelledWhileWorking { member } => Self {
                kind: "CANCELLED_WHILE_WORKING".to_owned(),
                member: DagRunMemberWire::from(member),
                exit_code: None,
                timed_out: false,
                auto_failover_receipt: None,
            },
        }
    }
}

/// Complete receipt returned by `POST /v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members/{member_id}/turns/dispatch`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DispatchDagRunTurnResponse {
    pub claimed_batch: DagRunClaimedTurnBatchWire,
    pub committed_snapshot: CommittedExecutionSnapshotWire,
    pub supervision: DispatchedTurnSupervisionWire,
    pub disposition: DispatchedTurnDispositionWire,
    pub used_parent_spawner_slot: bool,
}

impl DispatchDagRunTurnResponse {
    /// Attach authoritative execution preferences onto both `claimed_batch.member`
    /// and `disposition.member`.
    #[must_use]
    pub fn with_member_preferences(
        mut self,
        claimed_preference: Option<ExecutionPreferenceWire>,
        disposition_preference: Option<ExecutionPreferenceWire>,
    ) -> Self {
        self.claimed_batch.member.execution_preference = claimed_preference;
        self.disposition.member.execution_preference = disposition_preference;
        self
    }
}

impl From<&DagRunDispatchedTurnOutcome> for DispatchDagRunTurnResponse {
    fn from(outcome: &DagRunDispatchedTurnOutcome) -> Self {
        let latest = LatestExecutionSnapshot {
            snapshot_id: outcome.committed_snapshot.snapshot_id(),
            attempt: outcome.committed_snapshot.attempt_key().attempt(),
        };
        let mut disposition = DispatchedTurnDispositionWire::from(&outcome.disposition);
        disposition.member = disposition.member.with_latest_snapshot(Some(latest));
        Self {
            claimed_batch: DagRunClaimedTurnBatchWire::from(&outcome.claimed_batch),
            committed_snapshot: CommittedExecutionSnapshotWire::from(&outcome.committed_snapshot),
            supervision: DispatchedTurnSupervisionWire::from(&outcome.supervision),
            disposition,
            used_parent_spawner_slot: outcome.used_parent_spawner_slot,
        }
    }
}

impl From<DagRunDispatchedTurnOutcome> for DispatchDagRunTurnResponse {
    fn from(outcome: DagRunDispatchedTurnOutcome) -> Self {
        Self::from(&outcome)
    }
}

fn parse_optional_mcp_grant(raw: Option<&McpGrantWire>) -> Result<Option<McpGrant>, ApiError> {
    raw.map(|grant| {
        let token_uuid = canonical_uuid(&grant.token_id)?;
        McpGrant::new(
            DirectTokenId::from_uuid(token_uuid),
            grant.issued_at_ms,
            grant.expires_at_ms,
        )
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))
    })
    .transpose()
}

fn parse_clean_exit_output(
    commit_raw: Option<&str>,
    tree_hex_raw: Option<&str>,
) -> Result<Option<DagRunTurnOutput>, ApiError> {
    match (commit_raw, tree_hex_raw) {
        (None, None) => Ok(None),
        (Some(commit_str), Some(tree_hex)) => Ok(Some(DagRunTurnOutput {
            commit_oid: parse_dag_run_commit_oid(commit_str)?,
            tree_blake3: parse_non_zero_digest_hex(tree_hex)?,
        })),
        _ => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

//! East-West `Orchestration <-> Forge` DAG-run convergence, settlement,
//! and autonomy outbox synchronization wire contracts.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{DagRunConvergenceGateWire, DagRunWire};

/// Request to converge captured DAG-run member candidates via Forge 3-way merge
/// and transition the DAG run to `CandidateReady`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeConvergeDagRunRequest {
    pub request_id: String,
    pub session_id: String,
    #[serde(default)]
    pub candidate_member_ids: Vec<String>,
    #[serde(default)]
    pub stage_candidate_only: bool,
}

/// Response returned after Forge converges DAG-run member candidates and Orchestration
/// records the `CandidateReady` digest.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeConvergeDagRunResponse {
    pub run: DagRunWire,
    pub changed_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate: Option<DagRunConvergenceGateWire>,
}

/// Request to verify the adversarial `Verifier` quorum gate, atomically settle a
/// `CandidateReady` DAG run on Forge, and optionally consume `DAG_RUN_SETTLED_KIND = 6`
/// and purge ephemeral DAG-run worktrees.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeSettleDagRunRequest {
    pub request_id: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_id: Option<String>,
    pub coordinator_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_migration_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_after_sequence: Option<u64>,
    #[serde(default)]
    pub purge_ephemeral: bool,
}

/// Response returned after settling a DAG run across Forge and Orchestration.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeSettleDagRunResponse {
    pub run: DagRunWire,
    pub gate: DagRunConvergenceGateWire,
    pub settlement_id: Uuid,
    pub settled_file_count: usize,
    pub settled_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_sync: Option<SyncAutonomyOutboxResponse>,
    pub purged_ephemeral: bool,
}

/// Request to read one bounded page from Forge's autonomy outbox and reconcile
/// `DAG_SETTLED_KIND = 5` and `DAG_RUN_SETTLED_KIND = 6` facts in Orchestration.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SyncAutonomyOutboxRequest {
    pub migration_id: String,
    #[serde(default)]
    pub after_sequence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// Reconciliation summary returned by `POST /internal/v1/workspaces/{workspace_id}/autonomy-outbox/sync`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SyncAutonomyOutboxResponse {
    pub applied_count: usize,
    pub dag_settled_count: usize,
    pub dag_run_settled_count: usize,
    pub last_sequence: u64,
}

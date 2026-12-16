//! HTTP wire contracts for 2-tier Organization collaboration sessions.
//!
//! All response keys are explicitly serialized (`null` for absent optional
//! fields, `[]` for empty arrays) using canonical `camelCase` JSON names.
//! Request bodies reject unknown fields and keep `ceoFullDelegation` strictly
//! fail-closed (default `false`).

use heterarchy_orchestration_operations::organization_collab::{
    OrganizationCollabDelegationReceiptRecord, OrganizationCollabInspection,
    OrganizationCollabPacketRecord, OrganizationCollabSessionRecord,
    OrganizationCollabTeamRunRecord,
};
use serde::{Deserialize, Deserializer, Serialize};
use uuid::Uuid;

use super::autonomy_loop::ExecutionPermissionsWire;
use super::dag_run::LaunchDagRunMcpServerWire;

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Request payload for `POST /v1/organizations/{organization_id}/collaborations/launch`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchOrganizationCollabRequest {
    pub request_id: String,
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub prompt: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub team_ids: Vec<String>,
    /// Explicit UI switch granting CEO full delegation within configured
    /// workspace sandbox permissions. Always defaults to `false` (fail-closed)
    /// and is never inferred from prompt text.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub ceo_full_delegation: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_peer_rejection_rounds: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<ExecutionPermissionsWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_worktree_path: Option<String>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub mcp_servers: Vec<LaunchDagRunMcpServerWire>,
}

/// Query parameters for `GET /v1/organizations/{organization_id}/collaborations`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ListOrganizationCollabsQuery {
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Wire projection of one durable 2-tier Organization collaboration session.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationCollabSessionWire {
    pub collab_session_id: Uuid,
    pub organization_id: Uuid,
    pub workspace_id: Uuid,
    pub request_id: Uuid,
    pub title: String,
    pub prompt: String,
    pub state: String,
    pub selection_mode: String,
    pub selected_team_ids: Vec<Uuid>,
    pub ceo_full_delegation: bool,
    pub max_peer_rejection_rounds: u8,
    pub peer_rejection_count: u8,
    pub human_review_reason: Option<String>,
    pub owner_inbox_item_id: Option<Uuid>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

impl From<&OrganizationCollabSessionRecord> for OrganizationCollabSessionWire {
    fn from(value: &OrganizationCollabSessionRecord) -> Self {
        Self {
            collab_session_id: value.collab_session_id,
            organization_id: value.organization_id.into_uuid(),
            workspace_id: value.workspace_id.into_uuid(),
            request_id: value.request_id,
            title: value.title.clone(),
            prompt: value.prompt.clone(),
            state: value.state.as_str().to_owned(),
            selection_mode: value.selection_mode.as_str().to_owned(),
            selected_team_ids: value.selected_team_ids.clone(),
            ceo_full_delegation: value.ceo_full_delegation,
            max_peer_rejection_rounds: value.max_peer_rejection_rounds,
            peer_rejection_count: value.peer_rejection_count,
            human_review_reason: value.human_review_reason.clone(),
            owner_inbox_item_id: value.owner_inbox_item_id,
            created_at_ms: value.created_at_ms,
            updated_at_ms: value.updated_at_ms,
        }
    }
}

/// Wire projection of one staffed child Team DAG run within a collaboration session.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationCollabTeamRunWire {
    pub team_run_ordinal: u32,
    pub team_id: Uuid,
    pub team_name: String,
    pub dag_run_id: Uuid,
    pub attempt_round: u32,
    pub run_state: String,
    pub worktree_ref: Option<String>,
    pub promoted_commit_oid: Option<String>,
    pub started_at_ms: i64,
    pub settled_at_ms: Option<i64>,
}

impl From<&OrganizationCollabTeamRunRecord> for OrganizationCollabTeamRunWire {
    fn from(value: &OrganizationCollabTeamRunRecord) -> Self {
        Self {
            team_run_ordinal: value.team_run_ordinal,
            team_id: value.team_id,
            team_name: value.team_name.clone(),
            dag_run_id: value.dag_run_id,
            attempt_round: value.attempt_round,
            run_state: value.run_state.as_str().to_owned(),
            worktree_ref: value.worktree_ref.clone(),
            promoted_commit_oid: value.promoted_commit_oid.clone(),
            started_at_ms: value.started_at_ms,
            settled_at_ms: value.settled_at_ms,
        }
    }
}

/// Wire projection of one audience-separated external collaboration packet.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationCollabPacketWire {
    pub packet_id: Uuid,
    pub collab_session_id: Uuid,
    pub seq: u64,
    pub packet_kind: String,
    pub source_dag_run_id: Option<Uuid>,
    pub from_unit_kind: String,
    pub from_team_id: Option<Uuid>,
    pub from_display_name: String,
    pub to_unit_kind: String,
    pub to_team_id: Option<Uuid>,
    pub to_display_name: String,
    pub summary: String,
    pub body_markdown: String,
    pub decision_request: Option<String>,
    pub risk_and_status: Option<String>,
    pub acceptance_criteria: Vec<String>,
    pub worktree_snapshot_oid: Option<String>,
    pub created_at_ms: i64,
}

impl From<&OrganizationCollabPacketRecord> for OrganizationCollabPacketWire {
    fn from(value: &OrganizationCollabPacketRecord) -> Self {
        Self {
            packet_id: value.packet_id,
            collab_session_id: value.collab_session_id,
            seq: value.seq,
            packet_kind: value.packet_kind.as_str().to_owned(),
            source_dag_run_id: value.source_dag_run_id,
            from_unit_kind: value.from_unit_kind.as_str().to_owned(),
            from_team_id: value.from_team_id,
            from_display_name: value.from_display_name.clone(),
            to_unit_kind: value.to_unit_kind.as_str().to_owned(),
            to_team_id: value.to_team_id,
            to_display_name: value.to_display_name.clone(),
            summary: value.summary.clone(),
            body_markdown: value.body_markdown.clone(),
            decision_request: value.decision_request.clone(),
            risk_and_status: value.risk_and_status.clone(),
            acceptance_criteria: value.acceptance_criteria.clone(),
            worktree_snapshot_oid: value.worktree_snapshot_oid.clone(),
            created_at_ms: value.created_at_ms,
        }
    }
}

/// Wire projection of one CEO delegated arbitration / sign-off receipt.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationCollabDelegationReceiptWire {
    pub receipt_id: Uuid,
    pub collab_session_id: Uuid,
    pub seq: u64,
    pub trigger_reason: String,
    pub decision_summary: String,
    pub rationale_markdown: String,
    pub within_workspace_sandbox: bool,
    pub recorded_at_ms: i64,
}

impl From<&OrganizationCollabDelegationReceiptRecord> for OrganizationCollabDelegationReceiptWire {
    fn from(value: &OrganizationCollabDelegationReceiptRecord) -> Self {
        Self {
            receipt_id: value.receipt_id,
            collab_session_id: value.collab_session_id,
            seq: value.seq,
            trigger_reason: value.trigger_reason.as_str().to_owned(),
            decision_summary: value.decision_summary.clone(),
            rationale_markdown: value.rationale_markdown.clone(),
            within_workspace_sandbox: value.within_workspace_sandbox,
            recorded_at_ms: value.recorded_at_ms,
        }
    }
}

/// Response payload for `GET /v1/organizations/{organization_id}/collaborations`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationCollabListResponse {
    pub sessions: Vec<OrganizationCollabSessionWire>,
}

/// Response payload for `POST .../collaborations/launch` and `GET .../collaborations/{collab_session_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationCollabInspectionResponse {
    pub session: OrganizationCollabSessionWire,
    pub team_runs: Vec<OrganizationCollabTeamRunWire>,
    pub packets: Vec<OrganizationCollabPacketWire>,
    pub delegated_receipts: Vec<OrganizationCollabDelegationReceiptWire>,
}

impl From<&OrganizationCollabInspection> for OrganizationCollabInspectionResponse {
    fn from(value: &OrganizationCollabInspection) -> Self {
        Self {
            session: OrganizationCollabSessionWire::from(&value.session),
            team_runs: value
                .team_runs
                .iter()
                .map(OrganizationCollabTeamRunWire::from)
                .collect(),
            packets: value
                .packets
                .iter()
                .map(OrganizationCollabPacketWire::from)
                .collect(),
            delegated_receipts: value
                .delegated_receipts
                .iter()
                .map(OrganizationCollabDelegationReceiptWire::from)
                .collect(),
        }
    }
}

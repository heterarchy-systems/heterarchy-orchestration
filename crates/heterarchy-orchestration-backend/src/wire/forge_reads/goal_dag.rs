//! Wire contracts for the Goal/DAG source reads: `goal.list`, `goal.read`,
//! and `dag.read_current`.
//!
//! Responses are bounded source observations; no goal or DAG row grants
//! mutation rights, Writer Lease ownership, or scope membership.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::super::leadership::WorkspaceQueryScope;

/// `POST /internal/v1/workspaces/{workspace_id}/forge/goal-list` request.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GoalListQueryRequest {
    pub scope: WorkspaceQueryScope,
    pub session_id: Option<Uuid>,
    pub activity_id: Uuid,
    pub limit: u32,
}

/// `POST /internal/v1/workspaces/{workspace_id}/forge/goal-list` response.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GoalListQueryResponse {
    pub goals: Vec<GoalWire>,
}

/// `POST /internal/v1/workspaces/{workspace_id}/forge/goal-get` request.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GoalGetQueryRequest {
    pub scope: WorkspaceQueryScope,
    pub session_id: Option<Uuid>,
    pub activity_id: Uuid,
    pub goal_id: Uuid,
}

/// `POST /internal/v1/workspaces/{workspace_id}/forge/goal-get` response.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GoalGetQueryResponse {
    pub goal: Option<GoalWire>,
}

/// `POST /internal/v1/workspaces/{workspace_id}/forge/dag-get-current`
/// request.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagCurrentQueryRequest {
    pub scope: WorkspaceQueryScope,
    pub session_id: Option<Uuid>,
    pub activity_id: Uuid,
    pub goal_id: Uuid,
}

/// `POST /internal/v1/workspaces/{workspace_id}/forge/dag-get-current`
/// response.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagCurrentQueryResponse {
    pub dag: Option<DagCurrentWire>,
}

/// `POST /internal/v1/workspaces/{workspace_id}/forge/dag-node-receipt-get`
/// exact source-attempt selector. `execution_id` is a required JSON field:
/// `null` explicitly selects the unknown-execution case, while omission is
/// malformed input.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagNodeReceiptQueryRequest {
    pub scope: WorkspaceQueryScope,
    pub session_id: Option<Uuid>,
    pub activity_id: Uuid,
    pub goal_id: Uuid,
    pub expected_goal_created_at_ms: i64,
    pub expected_goal_revision: i64,
    pub dag_revision: i64,
    pub node_id: Uuid,
    pub expected_node_revision: i64,
    pub completion_request_id: Uuid,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub execution_id: Option<Uuid>,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub provider_snapshot_id: Option<Uuid>,
}

fn deserialize_required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

/// One Goal row.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GoalWire {
    pub goal_id: String,
    pub workspace_id: String,
    pub revision: i64,
    pub status: GoalStatusWire,
    pub objective: String,
    pub success_criteria: Vec<String>,
    pub constraints: Vec<String>,
    pub out_of_scope: Vec<String>,
    pub verification_requirements: Vec<GoalVerificationWire>,
    pub stop_conditions: Vec<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// One Goal status with its optional reason.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GoalStatusWire {
    pub kind: GoalStatusKindWire,
    pub reason: Option<String>,
}

/// The closed Goal status vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalStatusKindWire {
    Active,
    Paused,
    Blocked,
    Completed,
    Failed,
    Cancelled,
}

/// One verification requirement.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GoalVerificationWire {
    pub kind: GoalVerificationKindWire,
    pub description: String,
}

/// The closed verification-kind vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalVerificationKindWire {
    ExecutionSucceeded,
    FilePresent,
    ChangeSetSealed,
    CheckpointReady,
}

/// The current DAG revision for one Goal.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagCurrentWire {
    pub goal_id: String,
    pub revision_id: String,
    pub base_goal_revision: i64,
    pub dag_revision: i64,
    pub parent_revision: Option<i64>,
    pub created_at_ms: i64,
    pub head_revision: i64,
    pub head_updated_at_ms: i64,
    pub nodes: Vec<DagNodeWire>,
    pub edges: Vec<DagEdgeWire>,
}

/// One DAG node.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagNodeWire {
    pub node_id: String,
    pub ordinal: u16,
    pub title: String,
    pub objective: String,
    pub acceptance: Vec<String>,
    pub lifecycle: DagLifecycleWire,
    pub status: DagStatusWire,
    pub waiting_on: Vec<String>,
    pub revision: i64,
    pub evidence_count: u16,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    #[serde(default)]
    pub verification: Option<DagNodeVerificationDeclarationWire>,
}

/// Exact opt-in node verification declaration from the current Forge DAG.
/// Missing declarations remain legacy/unknown and are never synthesized.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagNodeVerificationDeclarationWire {
    pub version: u8,
    pub read_paths: Vec<String>,
    pub write_paths: Vec<String>,
    pub command_id: String,
    pub catalog_fingerprint: String,
}

/// The closed DAG node lifecycle vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagLifecycleWire {
    Pending,
    Active,
    Blocked,
    Completed,
    Failed,
    Skipped,
    Cancelled,
}

/// The closed DAG node status vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagStatusWire {
    Pending,
    Ready,
    Active,
    Blocked,
    Completed,
    Failed,
    Skipped,
    Cancelled,
}

/// One DAG edge.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagEdgeWire {
    pub upstream: String,
    pub downstream: String,
}

#[cfg(test)]
mod tests {
    use super::DagNodeReceiptQueryRequest;
    use serde_json::json;
    use uuid::Uuid;

    fn receipt_request() -> serde_json::Value {
        json!({
            "scope": {
                "workspaceId": Uuid::from_u128(0xa801),
                "locationId": Uuid::from_u128(0xa802),
                "locationRevision": 5,
                "workspaceRevision": 8,
                "locator": "root"
            },
            "sessionId": null,
            "activityId": Uuid::from_u128(0xa803),
            "goalId": Uuid::from_u128(0xa804),
            "expectedGoalCreatedAtMs": 9,
            "expectedGoalRevision": 2,
            "dagRevision": 4,
            "nodeId": Uuid::from_u128(0xa805),
            "expectedNodeRevision": 3,
            "completionRequestId": Uuid::from_u128(0xa806),
            "executionId": null,
            "providerSnapshotId": null
        })
    }

    #[test]
    fn receipt_selector_requires_explicit_execution_id_null_for_unknown()
    -> Result<(), Box<dyn std::error::Error>> {
        let value = receipt_request();
        let parsed: DagNodeReceiptQueryRequest = serde_json::from_value(value.clone())?;
        assert_eq!(parsed.execution_id, None);

        let mut omitted_execution = value;
        omitted_execution
            .as_object_mut()
            .ok_or("request object")?
            .remove("executionId");
        assert!(serde_json::from_value::<DagNodeReceiptQueryRequest>(omitted_execution).is_err());

        let mut omitted_snapshot = receipt_request();
        omitted_snapshot
            .as_object_mut()
            .ok_or("request object")?
            .remove("providerSnapshotId");
        assert!(serde_json::from_value::<DagNodeReceiptQueryRequest>(omitted_snapshot).is_err());

        let serialized = serde_json::to_value(parsed)?;
        assert_eq!(serialized["executionId"], serde_json::Value::Null);
        assert_eq!(serialized["providerSnapshotId"], serde_json::Value::Null);
        Ok(())
    }
}

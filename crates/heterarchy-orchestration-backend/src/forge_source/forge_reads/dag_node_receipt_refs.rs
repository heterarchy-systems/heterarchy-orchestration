//! Current-generation, exact DAG-node receipt references from Forge.
//!
//! This bounded selector observation exposes Forge-owned immutable receipt
//! identifiers only. It does not infer receipt identity from node order, labels,
//! UUID shape, or a prior DAG generation.

use std::collections::BTreeSet;

use forge_backend::ops::{CommandOp, ScopeDto};
use forge_domain::MAX_DAG_NODES;
use serde_json::{Value, json};
use uuid::Uuid;

use super::super::{ForgeSourceError, ForgeSourceHttpClient, canonical_uuid, map_command_error};

/// Exact current-generation selector for `dag.node_receipt_refs.list_current`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagNodeReceiptRefsCurrentRequest {
    pub scope: ScopeDto,
    pub activity_id: Uuid,
    pub goal_id: Uuid,
    pub expected_goal_revision: i64,
    pub expected_goal_created_at_ms: i64,
    pub expected_dag_revision: i64,
}

/// Forge's exact reference observation for the current Goal/DAG generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeDagNodeReceiptRefsCurrent {
    activity_id: Uuid,
    goal_id: Uuid,
    expected_goal_revision: i64,
    expected_dag_revision: i64,
    nodes: Vec<ForgeDagNodeReceiptRef>,
}

impl ForgeDagNodeReceiptRefsCurrent {
    #[must_use]
    pub const fn activity_id(&self) -> Uuid {
        self.activity_id
    }

    #[must_use]
    pub const fn goal_id(&self) -> Uuid {
        self.goal_id
    }

    #[must_use]
    pub const fn expected_goal_revision(&self) -> i64 {
        self.expected_goal_revision
    }

    #[must_use]
    pub const fn expected_dag_revision(&self) -> i64 {
        self.expected_dag_revision
    }

    #[must_use]
    pub fn nodes(&self) -> &[ForgeDagNodeReceiptRef] {
        &self.nodes
    }
}

/// One current DAG node and its exact immutable receipt selector, if present.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeDagNodeReceiptRef {
    node_id: Uuid,
    node_revision: i64,
    receipt_ref: ForgeDagNodeReceiptRefKind,
}

impl ForgeDagNodeReceiptRef {
    #[must_use]
    pub const fn node_id(&self) -> Uuid {
        self.node_id
    }

    #[must_use]
    pub const fn node_revision(&self) -> i64 {
        self.node_revision
    }

    #[must_use]
    pub const fn receipt_ref(&self) -> &ForgeDagNodeReceiptRefKind {
        &self.receipt_ref
    }
}

/// Receipt existence state with exact identifiers for pending/sealed attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForgeDagNodeReceiptRefKind {
    Absent,
    Known {
        state: ForgeDagNodeReceiptState,
        completion_request_id: Uuid,
        expected_node_revision: i64,
        completed_node_revision: Option<i64>,
        execution_id: Option<Uuid>,
        provider_snapshot_id: Option<Uuid>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeDagNodeReceiptState {
    Pending,
    Sealed,
}

impl ForgeDagNodeReceiptRefKind {
    #[must_use]
    pub const fn completion_request_id(&self) -> Option<Uuid> {
        match self {
            Self::Absent => None,
            Self::Known {
                completion_request_id,
                ..
            } => Some(*completion_request_id),
        }
    }

    #[must_use]
    pub const fn expected_node_revision(&self) -> Option<i64> {
        match self {
            Self::Absent => None,
            Self::Known {
                expected_node_revision,
                ..
            } => Some(*expected_node_revision),
        }
    }

    #[must_use]
    pub const fn completed_node_revision(&self) -> Option<i64> {
        match self {
            Self::Absent => None,
            Self::Known {
                completed_node_revision,
                ..
            } => *completed_node_revision,
        }
    }

    #[must_use]
    pub const fn execution_id(&self) -> Option<Uuid> {
        match self {
            Self::Absent => None,
            Self::Known { execution_id, .. } => *execution_id,
        }
    }

    #[must_use]
    pub const fn provider_snapshot_id(&self) -> Option<Uuid> {
        match self {
            Self::Absent => None,
            Self::Known {
                provider_snapshot_id,
                ..
            } => *provider_snapshot_id,
        }
    }

    #[must_use]
    pub const fn is_sealed(&self) -> bool {
        matches!(
            self,
            Self::Known {
                state: ForgeDagNodeReceiptState::Sealed,
                ..
            }
        )
    }
}

impl ForgeSourceHttpClient {
    /// Read exact current-generation receipt references for one selected DAG.
    ///
    /// # Errors
    /// Returns `Stale` when the requested Goal or DAG generation is no longer
    /// current, and `Protocol` when Forge does not echo the exact selector or
    /// returns malformed, duplicate, or unbounded rows.
    pub async fn dag_node_receipt_refs_list_current(
        &self,
        request: &DagNodeReceiptRefsCurrentRequest,
    ) -> Result<ForgeDagNodeReceiptRefsCurrent, ForgeSourceError> {
        if request.scope.workspace_id.is_nil()
            || request.activity_id.is_nil()
            || request.goal_id.is_nil()
            || request.expected_goal_revision <= 0
            || request.expected_goal_created_at_ms < 0
            || request.expected_dag_revision <= 0
        {
            return Err(ForgeSourceError::InvalidScope);
        }

        let payload = json!({
            "schema_version": 1,
            "scope": {
                "workspace_id": request.scope.workspace_id,
                "workspace_revision": request.scope.workspace_revision,
                "locator": {
                    "location_id": request.scope.locator.location_id,
                    "expected_revision": request.scope.locator.expected_revision,
                    "relative_root": request.scope.locator.relative_root,
                },
            },
            "activity_id": request.activity_id,
            "goal_id": request.goal_id,
            "expected_goal_revision": request.expected_goal_revision,
            "expected_goal_created_at_ms": request.expected_goal_created_at_ms,
            "expected_dag_revision": request.expected_dag_revision,
        });
        let readback = self
            .commands()
            .command(CommandOp::DagNodeReceiptRefsListCurrent, payload)
            .await
            .map_err(map_command_error)?;
        dag_node_receipt_refs_current_from_wire(&readback, request)
    }
}

/// Decode and validate one exact current-generation receipt-reference read.
///
/// # Errors
/// Returns `Protocol` for missing, malformed, noncanonical, duplicate,
/// out-of-bounds, or mismatched identity fields.
pub fn dag_node_receipt_refs_current_from_wire(
    readback: &Value,
    request: &DagNodeReceiptRefsCurrentRequest,
) -> Result<ForgeDagNodeReceiptRefsCurrent, ForgeSourceError> {
    if required_i64(readback.get("schema_version"))? != 1 {
        return Err(ForgeSourceError::Protocol);
    }
    let identity = readback.get("identity").ok_or(ForgeSourceError::Protocol)?;
    validate_scope_echo(identity.get("scope"), &request.scope)?;
    let activity_id = uuid_field(identity, "activity_id")?;
    let goal_id = uuid_field(identity, "goal_id")?;
    let goal_created_at_ms = required_i64(identity.get("expected_goal_created_at_ms"))?;
    let expected_goal_revision = required_positive_i64(identity.get("expected_goal_revision"))?;
    let expected_dag_revision = required_positive_i64(identity.get("expected_dag_revision"))?;
    if activity_id != request.activity_id
        || goal_id != request.goal_id
        || goal_created_at_ms != request.expected_goal_created_at_ms
        || expected_goal_revision != request.expected_goal_revision
        || expected_dag_revision != request.expected_dag_revision
    {
        return Err(ForgeSourceError::Protocol);
    }

    let rows = readback
        .get("nodes")
        .and_then(Value::as_array)
        .filter(|rows| !rows.is_empty() && rows.len() <= MAX_DAG_NODES)
        .ok_or(ForgeSourceError::Protocol)?;
    let mut node_ids = BTreeSet::new();
    let mut nodes = Vec::with_capacity(rows.len());
    for row in rows {
        let node_id = uuid_field(row, "node_id")?;
        if !node_ids.insert(node_id) {
            return Err(ForgeSourceError::Protocol);
        }
        let node_revision = required_positive_i64(row.get("node_revision"))?;
        nodes.push(ForgeDagNodeReceiptRef {
            node_id,
            node_revision,
            receipt_ref: receipt_ref_from_wire(row.get("receipt_ref"))?,
        });
    }

    Ok(ForgeDagNodeReceiptRefsCurrent {
        activity_id,
        goal_id,
        expected_goal_revision,
        expected_dag_revision,
        nodes,
    })
}

fn validate_scope_echo(scope: Option<&Value>, expected: &ScopeDto) -> Result<(), ForgeSourceError> {
    let scope = scope.ok_or(ForgeSourceError::Protocol)?;
    let workspace_id = uuid_field(scope, "workspace_id")?;
    let workspace_revision = required_positive_i64(scope.get("workspace_revision"))?;
    let locator = scope.get("locator").ok_or(ForgeSourceError::Protocol)?;
    let location_id = uuid_field(locator, "location_id")?;
    let expected_revision = required_positive_i64(locator.get("expected_revision"))?;
    let relative_root = locator
        .get("relative_root")
        .and_then(Value::as_str)
        .ok_or(ForgeSourceError::Protocol)?;
    if workspace_id != expected.workspace_id
        || workspace_revision != expected.workspace_revision
        || location_id != expected.locator.location_id
        || expected_revision != expected.locator.expected_revision
        || relative_root != expected.locator.relative_root
    {
        return Err(ForgeSourceError::Protocol);
    }
    Ok(())
}

fn receipt_ref_from_wire(
    value: Option<&Value>,
) -> Result<ForgeDagNodeReceiptRefKind, ForgeSourceError> {
    let value = value.ok_or(ForgeSourceError::Protocol)?;
    let object = value.as_object().ok_or(ForgeSourceError::Protocol)?;
    let kind = value
        .get("kind")
        .and_then(Value::as_str)
        .ok_or(ForgeSourceError::Protocol)?;
    if kind == "absent" {
        return if object.len() == 1 {
            Ok(ForgeDagNodeReceiptRefKind::Absent)
        } else {
            Err(ForgeSourceError::Protocol)
        };
    }
    if kind != "known" || object.len() != 7 {
        return Err(ForgeSourceError::Protocol);
    }
    for key in [
        "state",
        "completion_request_id",
        "expected_node_revision",
        "completed_node_revision",
        "execution_id",
        "provider_snapshot_id",
    ] {
        if !object.contains_key(key) {
            return Err(ForgeSourceError::Protocol);
        }
    }
    let completion_request_id = uuid_field(value, "completion_request_id")?;
    let expected_node_revision = required_positive_i64(value.get("expected_node_revision"))?;
    let completed_node_revision = nullable_positive_i64(value.get("completed_node_revision"))?;
    let execution_id = nullable_uuid(value.get("execution_id"))?;
    let provider_snapshot_id = nullable_uuid(value.get("provider_snapshot_id"))?;
    let state = match value.get("state").and_then(Value::as_str) {
        Some("pending") => ForgeDagNodeReceiptState::Pending,
        Some("sealed") => ForgeDagNodeReceiptState::Sealed,
        _ => return Err(ForgeSourceError::Protocol),
    };
    if state == ForgeDagNodeReceiptState::Pending && completed_node_revision.is_some() {
        return Err(ForgeSourceError::Protocol);
    }
    let receipt_ref = ForgeDagNodeReceiptRefKind::Known {
        state,
        completion_request_id,
        expected_node_revision,
        completed_node_revision,
        execution_id,
        provider_snapshot_id,
    };
    Ok(receipt_ref)
}

fn uuid_field(value: &Value, field: &str) -> Result<Uuid, ForgeSourceError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(canonical_uuid)
        .transpose()?
        .filter(|value| !value.is_nil())
        .ok_or(ForgeSourceError::Protocol)
}

fn nullable_uuid(value: Option<&Value>) -> Result<Option<Uuid>, ForgeSourceError> {
    match value {
        Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => {
            let id = canonical_uuid(value)?;
            if id.is_nil() {
                Err(ForgeSourceError::Protocol)
            } else {
                Ok(Some(id))
            }
        }
        _ => Err(ForgeSourceError::Protocol),
    }
}

fn required_i64(value: Option<&Value>) -> Result<i64, ForgeSourceError> {
    value
        .and_then(Value::as_i64)
        .ok_or(ForgeSourceError::Protocol)
}

fn required_positive_i64(value: Option<&Value>) -> Result<i64, ForgeSourceError> {
    let value = required_i64(value)?;
    if value > 0 {
        Ok(value)
    } else {
        Err(ForgeSourceError::Protocol)
    }
}

fn nullable_positive_i64(value: Option<&Value>) -> Result<Option<i64>, ForgeSourceError> {
    match value {
        Some(Value::Null) => Ok(None),
        Some(value) => required_positive_i64(Some(value)).map(Some),
        None => Err(ForgeSourceError::Protocol),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DagNodeReceiptRefsCurrentRequest, ForgeDagNodeReceiptRefKind,
        dag_node_receipt_refs_current_from_wire,
    };
    use forge_backend::ops::{LocatorDto, ScopeDto};
    use serde_json::{Value, json};
    use uuid::Uuid;

    #[test]
    fn current_readback_preserves_exact_immutable_receipt_identifiers()
    -> Result<(), Box<dyn std::error::Error>> {
        let request = request();
        let node_id = Uuid::from_u128(10);
        let completion_request_id = Uuid::from_u128(11);
        let execution_id = Uuid::from_u128(12);
        let provider_snapshot_id = Uuid::from_u128(13);
        let readback = json!({
            "schema_version": 1,
            "identity": {
                "scope": scope_wire(&request.scope),
                "activity_id": request.activity_id,
                "goal_id": request.goal_id,
                "expected_goal_created_at_ms": request.expected_goal_created_at_ms,
                "expected_goal_revision": request.expected_goal_revision,
                "expected_dag_revision": request.expected_dag_revision,
            },
            "nodes": [{
                "node_id": node_id,
                "node_revision": 9,
                "receipt_ref": {
                    "kind": "known",
                    "state": "sealed",
                    "completion_request_id": completion_request_id,
                    "expected_node_revision": 8,
                    "completed_node_revision": 9,
                    "execution_id": execution_id,
                    "provider_snapshot_id": provider_snapshot_id,
                },
            }],
        });
        let current = dag_node_receipt_refs_current_from_wire(&readback, &request)?;
        assert_eq!(
            current.expected_goal_revision(),
            request.expected_goal_revision
        );
        assert_eq!(
            current.expected_dag_revision(),
            request.expected_dag_revision
        );
        assert_eq!(current.nodes().len(), 1);
        assert_eq!(current.nodes()[0].node_id(), node_id);
        assert_eq!(current.nodes()[0].node_revision(), 9);
        assert_eq!(
            current.nodes()[0].receipt_ref(),
            &ForgeDagNodeReceiptRefKind::Known {
                state: super::ForgeDagNodeReceiptState::Sealed,
                completion_request_id,
                expected_node_revision: 8,
                completed_node_revision: Some(9),
                execution_id: Some(execution_id),
                provider_snapshot_id: Some(provider_snapshot_id),
            }
        );
        Ok(())
    }

    #[test]
    fn missing_nullable_selector_fields_and_duplicate_nodes_fail_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let request = request();
        let mut missing_nullable = readback(&request, Uuid::from_u128(10));
        missing_nullable["nodes"][0]["receipt_ref"]
            .as_object_mut()
            .ok_or("reference object")?
            .remove("execution_id");
        assert_eq!(
            dag_node_receipt_refs_current_from_wire(&missing_nullable, &request),
            Err(super::ForgeSourceError::Protocol)
        );

        let duplicate = readback(&request, Uuid::from_u128(10));
        let mut duplicate = duplicate;
        duplicate["nodes"] = json!([duplicate["nodes"][0].clone(), duplicate["nodes"][0].clone()]);
        assert_eq!(
            dag_node_receipt_refs_current_from_wire(&duplicate, &request),
            Err(super::ForgeSourceError::Protocol)
        );
        Ok(())
    }

    #[test]
    fn source_response_must_echo_the_exact_goal_generation() {
        let request = request();
        let mut readback = readback(&request, Uuid::from_u128(10));
        readback["identity"]["expected_goal_revision"] = json!(request.expected_goal_revision + 1);
        assert_eq!(
            dag_node_receipt_refs_current_from_wire(&readback, &request),
            Err(super::ForgeSourceError::Protocol)
        );
    }

    fn request() -> DagNodeReceiptRefsCurrentRequest {
        DagNodeReceiptRefsCurrentRequest {
            scope: ScopeDto {
                workspace_id: Uuid::from_u128(1),
                workspace_revision: 4,
                locator: LocatorDto {
                    location_id: Uuid::from_u128(2),
                    expected_revision: 3,
                    relative_root: "repo".to_owned(),
                },
            },
            activity_id: Uuid::from_u128(3),
            goal_id: Uuid::from_u128(4),
            expected_goal_revision: 7,
            expected_goal_created_at_ms: 20,
            expected_dag_revision: 2,
        }
    }

    fn scope_wire(scope: &ScopeDto) -> Value {
        json!({
            "workspace_id": scope.workspace_id,
            "workspace_revision": scope.workspace_revision,
            "locator": {
                "location_id": scope.locator.location_id,
                "expected_revision": scope.locator.expected_revision,
                "relative_root": scope.locator.relative_root,
            },
        })
    }

    fn readback(request: &DagNodeReceiptRefsCurrentRequest, node_id: Uuid) -> Value {
        json!({
            "schema_version": 1,
            "identity": {
                "scope": scope_wire(&request.scope),
                "activity_id": request.activity_id,
                "goal_id": request.goal_id,
                "expected_goal_created_at_ms": request.expected_goal_created_at_ms,
                "expected_goal_revision": request.expected_goal_revision,
                "expected_dag_revision": request.expected_dag_revision,
            },
            "nodes": [{
                "node_id": node_id,
                "node_revision": 5,
                "receipt_ref": {
                    "kind": "known",
                    "state": "pending",
                    "completion_request_id": Uuid::from_u128(11),
                    "expected_node_revision": 4,
                    "completed_node_revision": Value::Null,
                    "execution_id": Value::Null,
                    "provider_snapshot_id": Value::Null,
                },
            }],
        })
    }
}

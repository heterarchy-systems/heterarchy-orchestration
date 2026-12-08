//! Typed client for the bounded current-DAG progress query.

use std::collections::BTreeSet;

use forge_domain::MAX_DAG_NODES;
use hyper::Method;
use hyper::header::HeaderValue;
use uuid::Uuid;

use super::super::{ClientError, OrchestrationHttpClient};
use crate::wire::forge_reads::{
    DagProgressCanonicalStatusWire, DagProgressCountsWire, DagProgressNodeStatusWire,
    DagProgressQueryRequest, DagProgressQueryResponse, DagProgressSourceStateWire,
};

const MAX_WORKSPACE_LOCATOR_BYTES: usize = 4096;

impl OrchestrationHttpClient {
    /// Observe bounded exact progress for one selected current Goal/DAG.
    ///
    /// # Errors
    /// Returns invalid input, a bounded transport error, a typed service
    /// rejection, or a protocol error for a mismatched/invalid projection.
    pub async fn dag_progress(
        &self,
        authorization: &HeaderValue,
        request: &DagProgressQueryRequest,
    ) -> Result<DagProgressQueryResponse, ClientError> {
        if request.scope.workspace_id.is_nil()
            || request.scope.location_id.is_nil()
            || request.scope.location_revision <= 0
            || request.scope.workspace_revision <= 0
            || request.scope.locator.is_empty()
            || request.scope.locator.len() > MAX_WORKSPACE_LOCATOR_BYTES
            || request
                .session_id
                .is_some_and(|session_id| session_id.is_nil())
            || request.activity_id.is_nil()
            || request.goal_id.is_nil()
        {
            return Err(ClientError::InvalidRequest);
        }
        let response: DagProgressQueryResponse = self
            .call(
                authorization,
                Method::POST,
                format!(
                    "/internal/v1/workspaces/{}/forge/dag-progress",
                    request.scope.workspace_id
                ),
                Some(request),
                None,
            )
            .await?;
        if !valid_progress_response(request, &response) {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }
}

fn valid_progress_response(
    request: &DagProgressQueryRequest,
    response: &DagProgressQueryResponse,
) -> bool {
    if response.nodes.len() > MAX_DAG_NODES
        || response.counts != DagProgressCountsWire::for_nodes(&response.nodes)
        || response.nodes.iter().any(|node| node.node_revision <= 0)
    {
        return false;
    }
    let mut node_ids = BTreeSet::new();
    if response
        .nodes
        .iter()
        .any(|node| node.node_id.is_nil() || !node_ids.insert(node.node_id))
    {
        return false;
    }
    if response.workspace_id != request.scope.workspace_id
        || response.activity_id != request.activity_id
        || response.goal_id != request.goal_id
    {
        return false;
    }
    if response.source_state == DagProgressSourceStateWire::Current
        && (response.goal_revision.is_none_or(|revision| revision <= 0)
            || response.dag_revision.is_none_or(|revision| revision <= 0)
            || !response
                .revision_id
                .as_deref()
                .is_some_and(canonical_non_nil_uuid)
            || response.nodes.is_empty())
    {
        return false;
    }
    if response.canonical.status == DagProgressCanonicalStatusWire::Settled
        && (response.source_state != DagProgressSourceStateWire::Current
            || response.nodes.is_empty()
            || response
                .nodes
                .iter()
                .any(|node| node.status != DagProgressNodeStatusWire::Verified))
    {
        return false;
    }
    true
}

fn canonical_non_nil_uuid(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| !id.is_nil() && id.to_string() == value)
}

#[cfg(test)]
mod tests {
    use super::valid_progress_response;
    use crate::wire::forge_reads::{
        DagProgressCanonicalStatusWire, DagProgressCanonicalWire, DagProgressCountsWire,
        DagProgressNodeStatusWire, DagProgressNodeWire, DagProgressQueryRequest,
        DagProgressQueryResponse, DagProgressSourceStateWire,
    };
    use crate::wire::leadership::WorkspaceQueryScope;
    use uuid::Uuid;

    #[test]
    fn client_rejects_settled_response_with_unverified_node() {
        let request = request();
        let node = DagProgressNodeWire {
            node_id: Uuid::from_u128(10),
            title: "node".to_owned(),
            node_revision: 1,
            status: DagProgressNodeStatusWire::Stopped,
        };
        let response = DagProgressQueryResponse {
            workspace_id: request.scope.workspace_id,
            activity_id: request.activity_id,
            goal_id: request.goal_id,
            goal_revision: Some(1),
            dag_revision: Some(1),
            revision_id: Some(Uuid::from_u128(20).to_string()),
            source_state: DagProgressSourceStateWire::Current,
            nodes: vec![node.clone()],
            counts: DagProgressCountsWire::for_nodes(&[node]),
            canonical: DagProgressCanonicalWire {
                status: DagProgressCanonicalStatusWire::Settled,
            },
        };
        assert!(!valid_progress_response(&request, &response));
    }

    fn request() -> DagProgressQueryRequest {
        DagProgressQueryRequest {
            scope: WorkspaceQueryScope {
                workspace_id: Uuid::from_u128(1),
                location_id: Uuid::from_u128(2),
                location_revision: 1,
                workspace_revision: 1,
                locator: "locator".to_owned(),
            },
            session_id: None,
            activity_id: Uuid::from_u128(3),
            goal_id: Uuid::from_u128(4),
        }
    }
}

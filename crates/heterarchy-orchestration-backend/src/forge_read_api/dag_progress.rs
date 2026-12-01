//! Authenticated, bounded aggregate read for one exact current Forge DAG.

use std::collections::{BTreeMap, BTreeSet};

use axum::extract::{Path, State};
use axum::{Extension, Json};
use forge_backend::ops::ScopeDto;
use forge_domain::AuthenticatedPrincipal;
use heterarchy_orchestration_runtime::RuntimeError;
use uuid::Uuid;

use crate::forge_source::ForgeSourceError;
use crate::forge_source::ForgeSourceHttpClient;
use crate::forge_source::forge_reads::dag_node_receipt_refs::{
    DagNodeReceiptRefsCurrentRequest, ForgeDagNodeReceiptRef, ForgeDagNodeReceiptRefKind,
};
use crate::forge_source::forge_reads::goal_dag::{
    ForgeDagCurrent, ForgeDagLifecycle, ForgeDagNode, ForgeGoal,
};
use crate::wire::forge_reads::{
    DagGoalSettlementScopeWire, DagGoalSettlementWire, DagNodeReceiptQueryRequest,
    DagProgressCanonicalStatusWire, DagProgressCanonicalWire, DagProgressCountsWire,
    DagProgressNodeStatusWire, DagProgressNodeWire, DagProgressQueryRequest,
    DagProgressQueryResponse, DagProgressSourceStateWire,
};
use crate::{ApiError, BackendState};

#[derive(Debug, Clone)]
struct CurrentGeneration {
    goal: ForgeGoal,
    dag: ForgeDagCurrent,
}

struct NodeObservation {
    wire: DagProgressNodeWire,
    receipt_request: Option<DagNodeReceiptQueryRequest>,
    receipt_response: Option<crate::wire::forge_reads::DagNodeReceiptQueryResponse>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SettlementIdentity {
    settlement_id: Uuid,
    settled_at_ms: i64,
    terminal_sink_node_ids: Vec<Uuid>,
    settled_tree_blake3: String,
    settled_file_count: u64,
}

enum CanonicalEvidence {
    Pending,
    Unknown,
    Applied {
        identity: SettlementIdentity,
        terminal_sink_node_id: Uuid,
    },
}

#[allow(clippy::too_many_lines)]
pub(super) async fn get(
    State(state): State<BackendState>,
    Path(workspace_path): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<DagProgressQueryRequest>,
) -> Result<Json<DagProgressQueryResponse>, ApiError> {
    let context = super::file_read_context(
        &state,
        &workspace_path,
        &body.scope,
        body.session_id,
        principal,
        body.activity_id,
    )
    .await?;

    let (generation, receipt_refs) = {
        let (_permit, client) = match super::forge_source(&state).await {
            Ok(source) => source,
            Err(ApiError::WorkspaceScopeUnavailable) => {
                return Ok(Json(unknown_response(&body)));
            }
            Err(error) => return Err(error),
        };
        let generation =
            match current_generation(&client, &context.scope, body.activity_id, body.goal_id).await
            {
                Ok(Some(generation)) => generation,
                Ok(None) => return Ok(Json(unknown_response(&body))),
                Err(ForgeSourceError::Stale) => return Ok(Json(stale_response(&body))),
                Err(error) if source_is_unknown(error) => {
                    return Ok(Json(unknown_response(&body)));
                }
                Err(error) => return Err(super::map_source_error(error)),
            };
        let request = DagNodeReceiptRefsCurrentRequest {
            scope: context.scope.clone(),
            activity_id: body.activity_id,
            goal_id: body.goal_id,
            expected_goal_revision: generation.goal.revision(),
            expected_goal_created_at_ms: generation.goal.created_at_ms(),
            expected_dag_revision: generation.dag.dag_revision(),
        };
        let receipt_refs = match client.dag_node_receipt_refs_list_current(&request).await {
            Ok(readback) => readback,
            Err(ForgeSourceError::Stale) => return Ok(Json(stale_response(&body))),
            Err(error) if source_is_unknown(error) => {
                return Ok(Json(unknown_response(&body)));
            }
            Err(error) => return Err(super::map_source_error(error)),
        };
        (generation, receipt_refs)
    };

    if !receipt_refs_match_dag(&generation.dag, receipt_refs.nodes()) {
        return Ok(Json(stale_response(&body)));
    }

    let refs_by_node = receipt_refs
        .nodes()
        .iter()
        .map(|receipt_ref| (receipt_ref.node_id(), receipt_ref))
        .collect::<BTreeMap<_, _>>();
    let mut observations = Vec::with_capacity(generation.dag.nodes().len());
    let mut pending_receipts = Vec::new();
    for node in generation.dag.nodes() {
        let Some(node_id) = node_uuid(node) else {
            return Ok(Json(unknown_response(&body)));
        };
        let Some(receipt_ref) = refs_by_node.get(&node_id).copied() else {
            return Ok(Json(stale_response(&body)));
        };
        let observation = NodeObservation {
            wire: DagProgressNodeWire {
                node_id,
                title: node.title().to_owned(),
                node_revision: receipt_ref.node_revision(),
                status: absent_receipt_status(node, receipt_ref.receipt_ref()),
            },
            receipt_request: None,
            receipt_response: None,
        };
        if !matches!(
            receipt_ref.receipt_ref(),
            ForgeDagNodeReceiptRefKind::Absent
        ) {
            let request =
                receipt_query_request(&body, &generation.goal, &generation.dag, receipt_ref)?;
            pending_receipts.push((observations.len(), request));
        }
        observations.push(observation);
    }
    let receipt_outcomes =
        read_exact_receipts_bounded(&state, &workspace_path, principal, pending_receipts).await?;
    for IndexedReceiptOutcome {
        index,
        request,
        outcome,
    } in receipt_outcomes
    {
        let observation = &mut observations[index];
        match outcome {
            Ok(response) => {
                observation.wire.status = response.node_progress.state.into();
                observation.receipt_request = Some(request);
                observation.receipt_response = Some(response);
            }
            Err(ApiError::Runtime(RuntimeError::Conflict)) => {
                return Ok(Json(stale_response(&body)));
            }
            Err(ApiError::WorkspaceScopeUnavailable | ApiError::Unavailable) => {
                return Ok(Json(unknown_response(&body)));
            }
            Err(ApiError::NotFound | ApiError::InvalidIdentity) => {
                observation.wire.status = DagProgressNodeStatusWire::Unknown;
                observation.receipt_request = Some(request);
            }
            Err(error) => return Err(error),
        }
    }

    let node_statuses = observations
        .iter()
        .map(|observation| observation.wire.clone())
        .collect::<Vec<_>>();
    let node_ids = node_statuses
        .iter()
        .map(|node| node.node_id)
        .collect::<BTreeSet<_>>();
    let receipt_reads = observations
        .iter()
        .filter_map(|observation| {
            observation
                .receipt_response
                .as_ref()
                .map(|response| (observation.wire.node_id, response.goal_settlement.clone()))
        })
        .collect::<Vec<_>>();
    let canonical_evidence = canonical_evidence(&node_statuses, &node_ids, &receipt_reads);
    let mut canonical_status = match canonical_evidence {
        CanonicalEvidence::Pending => DagProgressCanonicalStatusWire::Pending,
        CanonicalEvidence::Unknown => DagProgressCanonicalStatusWire::Unknown,
        CanonicalEvidence::Applied {
            identity,
            terminal_sink_node_id,
        } => {
            if node_statuses.is_empty()
                || node_statuses
                    .iter()
                    .any(|node| node.status != DagProgressNodeStatusWire::Verified)
            {
                DagProgressCanonicalStatusWire::Unknown
            } else {
                let Some(sink_observation) = observations
                    .iter_mut()
                    .find(|observation| observation.wire.node_id == terminal_sink_node_id)
                else {
                    return Ok(Json(unknown_response(&body)));
                };
                let Some(request) = sink_observation.receipt_request.clone() else {
                    return Ok(Json(unknown_response(&body)));
                };
                let refreshed =
                    match read_exact_receipt(&state, &workspace_path, principal, request).await {
                        Ok(response) => response,
                        Err(ApiError::Runtime(RuntimeError::Conflict)) => {
                            return Ok(Json(stale_response(&body)));
                        }
                        Err(
                            ApiError::WorkspaceScopeUnavailable
                            | ApiError::Unavailable
                            | ApiError::NotFound
                            | ApiError::InvalidIdentity,
                        ) => {
                            return Ok(Json(unknown_response(&body)));
                        }
                        Err(error) => return Err(error),
                    };
                sink_observation.wire.status = refreshed.node_progress.state.into();
                sink_observation.receipt_response = Some(refreshed.clone());
                if sink_observation.wire.status == DagProgressNodeStatusWire::Verified
                    && settlement_matches_applied_sink(
                        &refreshed.goal_settlement,
                        terminal_sink_node_id,
                        &identity,
                    )
                    && observations.iter().all(|observation| {
                        observation.wire.status == DagProgressNodeStatusWire::Verified
                    })
                {
                    DagProgressCanonicalStatusWire::Settled
                } else {
                    DagProgressCanonicalStatusWire::Unknown
                }
            }
        }
    };

    let current = match read_current_generation_for_recheck(
        &state,
        &context.scope,
        body.activity_id,
        body.goal_id,
    )
    .await
    {
        Ok(Some(current)) => current,
        Ok(None) | Err(ApiError::Runtime(RuntimeError::Conflict)) => {
            return Ok(Json(stale_response(&body)));
        }
        Err(ApiError::WorkspaceScopeUnavailable | ApiError::Unavailable | ApiError::NotFound) => {
            return Ok(Json(unknown_response(&body)));
        }
        Err(error) => return Err(error),
    };
    if !same_generation(&generation, &current) {
        return Ok(Json(stale_response(&body)));
    }

    // A settlement witness that conflicts with any node's acceptance or with
    // its current terminal-sink identity is never presented as settled.
    if canonical_status == DagProgressCanonicalStatusWire::Settled
        && observations
            .iter()
            .any(|observation| observation.wire.status != DagProgressNodeStatusWire::Verified)
    {
        canonical_status = DagProgressCanonicalStatusWire::Unknown;
    }
    let nodes = observations
        .into_iter()
        .map(|observation| observation.wire)
        .collect::<Vec<_>>();
    Ok(Json(current_response(
        &body,
        &generation,
        nodes,
        canonical_status,
    )))
}

async fn current_generation(
    client: &ForgeSourceHttpClient,
    scope: &ScopeDto,
    activity_id: Uuid,
    goal_id: Uuid,
) -> Result<Option<CurrentGeneration>, ForgeSourceError> {
    let Some(goal) = client.goal_get(scope, activity_id, goal_id).await? else {
        return Ok(None);
    };
    let Some(dag) = client.dag_get_current(scope, goal_id).await? else {
        return Ok(None);
    };
    Ok(Some(CurrentGeneration { goal, dag }))
}

async fn read_current_generation_for_recheck(
    state: &BackendState,
    scope: &ScopeDto,
    activity_id: Uuid,
    goal_id: Uuid,
) -> Result<Option<CurrentGeneration>, ApiError> {
    let (_permit, client) = super::forge_source(state).await?;
    current_generation(&client, scope, activity_id, goal_id)
        .await
        .map_err(super::map_source_error)
}

struct IndexedReceiptOutcome {
    index: usize,
    request: DagNodeReceiptQueryRequest,
    outcome: Result<crate::wire::forge_reads::DagNodeReceiptQueryResponse, ApiError>,
}

pub(crate) async fn join_bounded_indexed<I, T, F, Fut>(
    items: Vec<I>,
    max_in_flight: usize,
    mut start: F,
) -> Result<Vec<T>, ApiError>
where
    T: Send + 'static,
    F: FnMut(I) -> Fut,
    Fut: std::future::Future<Output = T> + Send + 'static,
{
    let concurrency = max_in_flight.max(1);
    if items.is_empty() {
        return Ok(Vec::new());
    }
    if items.len() == 1 || concurrency == 1 {
        let mut results = Vec::with_capacity(items.len());
        for item in items {
            results.push(start(item).await);
        }
        return Ok(results);
    }
    let total = items.len();
    let mut join_set = tokio::task::JoinSet::new();
    let mut pending = items.into_iter().enumerate();
    let mut ordered = Vec::with_capacity(total);
    for _ in 0..concurrency {
        let Some((index, item)) = pending.next() else {
            break;
        };
        let fut = start(item);
        join_set.spawn(async move { (index, fut.await) });
    }
    while let Some(joined) = join_set.join_next().await {
        ordered.push(joined.map_err(|_| ApiError::Unavailable)?);
        if let Some((index, item)) = pending.next() {
            let fut = start(item);
            join_set.spawn(async move { (index, fut.await) });
        }
    }
    ordered.sort_unstable_by_key(|(index, _)| *index);
    Ok(ordered.into_iter().map(|(_, value)| value).collect())
}

async fn read_exact_receipts_bounded(
    state: &BackendState,
    workspace_path: &str,
    principal: AuthenticatedPrincipal,
    requests: Vec<(usize, DagNodeReceiptQueryRequest)>,
) -> Result<Vec<IndexedReceiptOutcome>, ApiError> {
    const MAX_IN_FLIGHT_RECEIPT_READS: usize = 8;
    join_bounded_indexed(requests, MAX_IN_FLIGHT_RECEIPT_READS, |(index, request)| {
        let owned_state = state.clone();
        let owned_path = workspace_path.to_owned();
        async move {
            let outcome =
                read_exact_receipt(&owned_state, &owned_path, principal, request.clone()).await;
            IndexedReceiptOutcome {
                index,
                request,
                outcome,
            }
        }
    })
    .await
}

async fn read_exact_receipt(
    state: &BackendState,
    workspace_path: &str,
    principal: AuthenticatedPrincipal,
    request: DagNodeReceiptQueryRequest,
) -> Result<crate::wire::forge_reads::DagNodeReceiptQueryResponse, ApiError> {
    let Json(response) = super::dag_node_receipt::get(
        State(state.clone()),
        Path(workspace_path.to_owned()),
        Extension(principal),
        Json(request),
    )
    .await?;
    Ok(response)
}

fn receipt_query_request(
    selected: &DagProgressQueryRequest,
    goal: &ForgeGoal,
    dag: &ForgeDagCurrent,
    receipt_ref: &ForgeDagNodeReceiptRef,
) -> Result<DagNodeReceiptQueryRequest, ApiError> {
    let reference = receipt_ref.receipt_ref();
    let Some(completion_request_id) = reference.completion_request_id() else {
        return Err(ApiError::InvalidIdentity);
    };
    let Some(expected_node_revision) = reference.expected_node_revision() else {
        return Err(ApiError::InvalidIdentity);
    };
    Ok(DagNodeReceiptQueryRequest {
        scope: selected.scope.clone(),
        session_id: selected.session_id,
        activity_id: selected.activity_id,
        goal_id: selected.goal_id,
        expected_goal_created_at_ms: goal.created_at_ms(),
        expected_goal_revision: goal.revision(),
        dag_revision: dag.dag_revision(),
        node_id: receipt_ref.node_id(),
        expected_node_revision,
        completion_request_id,
        execution_id: reference.execution_id(),
        provider_snapshot_id: reference.provider_snapshot_id(),
    })
}

fn receipt_refs_match_dag(dag: &ForgeDagCurrent, refs: &[ForgeDagNodeReceiptRef]) -> bool {
    if dag.nodes().len() != refs.len() || refs.len() > forge_domain::MAX_DAG_NODES {
        return false;
    }
    let expected = dag
        .nodes()
        .iter()
        .filter_map(|node| Some((node_uuid(node)?, node.revision())))
        .collect::<BTreeMap<_, _>>();
    let observed = refs
        .iter()
        .map(|receipt_ref| (receipt_ref.node_id(), receipt_ref.node_revision()))
        .collect::<BTreeMap<_, _>>();
    expected.len() == dag.nodes().len() && expected == observed
}

fn absent_receipt_status(
    node: &ForgeDagNode,
    receipt_ref: &ForgeDagNodeReceiptRefKind,
) -> DagProgressNodeStatusWire {
    match (receipt_ref, node.lifecycle()) {
        (ForgeDagNodeReceiptRefKind::Absent, ForgeDagLifecycle::Pending) => {
            DagProgressNodeStatusWire::Pending
        }
        _ => DagProgressNodeStatusWire::Unknown,
    }
}

#[allow(clippy::too_many_lines)]
fn canonical_evidence(
    nodes: &[DagProgressNodeWire],
    current_node_ids: &BTreeSet<Uuid>,
    settlements: &[(Uuid, DagGoalSettlementWire)],
) -> CanonicalEvidence {
    if nodes.is_empty() {
        return CanonicalEvidence::Unknown;
    }
    if settlements.is_empty() {
        return if nodes
            .iter()
            .all(|node| node.status == DagProgressNodeStatusWire::Pending)
        {
            CanonicalEvidence::Pending
        } else {
            CanonicalEvidence::Unknown
        };
    }

    let all_nodes_verified = nodes
        .iter()
        .all(|node| node.status == DagProgressNodeStatusWire::Verified);
    let mut identity = None;
    let mut last_state = None;
    let mut applied_terminal_sink = None;
    let mut found_settlement = false;
    for (requested_node_id, settlement) in settlements {
        match settlement {
            DagGoalSettlementWire::Absent {
                scope: DagGoalSettlementScopeWire::GoalDagRevision,
                attempt_proof: false,
            } => {
                if found_settlement {
                    return CanonicalEvidence::Unknown;
                }
            }
            DagGoalSettlementWire::Found {
                scope: DagGoalSettlementScopeWire::GoalDagRevision,
                attempt_proof: false,
                settlement_id,
                state,
                settled_at_ms,
                terminal_sink_node_ids,
                requested_node_is_terminal_sink,
                settled_tree_blake3,
                settled_file_count,
            } => {
                found_settlement = true;
                let sinks = terminal_sink_node_ids
                    .iter()
                    .copied()
                    .collect::<BTreeSet<_>>();
                if settlement_id.is_nil()
                    || *settled_at_ms < 0
                    || sinks.is_empty()
                    || sinks.len() != terminal_sink_node_ids.len()
                    || !sinks.is_subset(current_node_ids)
                    || *requested_node_is_terminal_sink != sinks.contains(requested_node_id)
                    || settled_tree_blake3.is_empty()
                {
                    return CanonicalEvidence::Unknown;
                }
                let observed_identity = SettlementIdentity {
                    settlement_id: *settlement_id,
                    settled_at_ms: *settled_at_ms,
                    terminal_sink_node_ids: terminal_sink_node_ids.clone(),
                    settled_tree_blake3: settled_tree_blake3.clone(),
                    settled_file_count: *settled_file_count,
                };
                if identity
                    .as_ref()
                    .is_some_and(|current: &SettlementIdentity| current != &observed_identity)
                {
                    return CanonicalEvidence::Unknown;
                }
                identity = Some(observed_identity);
                match state.as_str() {
                    "prepared" => {
                        if last_state.is_some_and(|previous| previous != "prepared") {
                            return CanonicalEvidence::Unknown;
                        }
                        last_state = Some("prepared");
                    }
                    "applied" => {
                        last_state = Some("applied");
                        if *requested_node_is_terminal_sink {
                            applied_terminal_sink = Some(*requested_node_id);
                        }
                    }
                    _ => return CanonicalEvidence::Unknown,
                }
            }
            DagGoalSettlementWire::Absent { .. } | DagGoalSettlementWire::Found { .. } => {
                return CanonicalEvidence::Unknown;
            }
        }
    }

    match (identity, last_state, applied_terminal_sink) {
        (Some(identity), Some("applied"), Some(terminal_sink_node_id)) if all_nodes_verified => {
            CanonicalEvidence::Applied {
                identity,
                terminal_sink_node_id,
            }
        }
        (Some(_), Some("prepared"), _) | (None, _, _) => CanonicalEvidence::Pending,
        _ => CanonicalEvidence::Unknown,
    }
}

fn settlement_matches_applied_sink(
    settlement: &DagGoalSettlementWire,
    requested_sink_node_id: Uuid,
    expected: &SettlementIdentity,
) -> bool {
    matches!(
        settlement,
        DagGoalSettlementWire::Found {
            scope: DagGoalSettlementScopeWire::GoalDagRevision,
            attempt_proof: false,
            settlement_id,
            state,
            settled_at_ms,
            terminal_sink_node_ids,
            requested_node_is_terminal_sink: true,
            settled_tree_blake3,
            settled_file_count,
        } if *settlement_id == expected.settlement_id
            && state == "applied"
            && *settled_at_ms == expected.settled_at_ms
            && terminal_sink_node_ids == &expected.terminal_sink_node_ids
            && terminal_sink_node_ids.contains(&requested_sink_node_id)
            && settled_tree_blake3 == &expected.settled_tree_blake3
            && *settled_file_count == expected.settled_file_count
    )
}

fn same_generation(left: &CurrentGeneration, right: &CurrentGeneration) -> bool {
    left.goal.revision() == right.goal.revision()
        && left.goal.created_at_ms() == right.goal.created_at_ms()
        && left.dag.revision_id() == right.dag.revision_id()
        && left.dag.dag_revision() == right.dag.dag_revision()
        && left.dag.base_goal_revision() == right.dag.base_goal_revision()
        && left.dag.head_revision() == right.dag.head_revision()
        && right.dag.nodes().len() == left.dag.nodes().len()
        && left
            .dag
            .nodes()
            .iter()
            .zip(right.dag.nodes())
            .all(|(left, right)| {
                left.node_id() == right.node_id() && left.revision() == right.revision()
            })
}

fn node_uuid(node: &ForgeDagNode) -> Option<Uuid> {
    let id = Uuid::parse_str(node.node_id()).ok()?;
    (!id.is_nil() && id.to_string() == node.node_id()).then_some(id)
}

fn source_is_unknown(error: ForgeSourceError) -> bool {
    matches!(
        error,
        ForgeSourceError::Unavailable | ForgeSourceError::Protocol | ForgeSourceError::NotFound
    )
}

fn unknown_response(body: &DagProgressQueryRequest) -> DagProgressQueryResponse {
    DagProgressQueryResponse {
        workspace_id: body.scope.workspace_id,
        activity_id: body.activity_id,
        goal_id: body.goal_id,
        goal_revision: None,
        dag_revision: None,
        revision_id: None,
        source_state: DagProgressSourceStateWire::Unknown,
        nodes: Vec::new(),
        counts: DagProgressCountsWire::default(),
        canonical: DagProgressCanonicalWire {
            status: DagProgressCanonicalStatusWire::Unknown,
        },
    }
}

fn stale_response(body: &DagProgressQueryRequest) -> DagProgressQueryResponse {
    let mut response = unknown_response(body);
    response.source_state = DagProgressSourceStateWire::Stale;
    response
}

fn current_response(
    body: &DagProgressQueryRequest,
    generation: &CurrentGeneration,
    nodes: Vec<DagProgressNodeWire>,
    canonical_status: DagProgressCanonicalStatusWire,
) -> DagProgressQueryResponse {
    let counts = DagProgressCountsWire::for_nodes(&nodes);
    DagProgressQueryResponse {
        workspace_id: body.scope.workspace_id,
        activity_id: body.activity_id,
        goal_id: body.goal_id,
        goal_revision: Some(generation.goal.revision()),
        dag_revision: Some(generation.dag.dag_revision()),
        revision_id: Some(generation.dag.revision_id().to_owned()),
        source_state: DagProgressSourceStateWire::Current,
        nodes,
        counts,
        canonical: DagProgressCanonicalWire {
            status: canonical_status,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CanonicalEvidence, SettlementIdentity, canonical_evidence, stale_response, unknown_response,
    };
    use crate::wire::forge_reads::{
        DagGoalSettlementScopeWire, DagGoalSettlementWire, DagProgressNodeStatusWire,
        DagProgressNodeWire, DagProgressQueryRequest, DagProgressSourceStateWire,
    };
    use crate::wire::leadership::WorkspaceQueryScope;
    use std::collections::BTreeSet;
    use uuid::Uuid;

    #[test]
    fn settlement_requires_all_nodes_verified_and_a_current_applied_sink() {
        let node_id = Uuid::from_u128(10);
        let settlement_id = Uuid::from_u128(20);
        let sink = node_id;
        let nodes = [node(node_id, DagProgressNodeStatusWire::Verified)];
        let readbacks = [(node_id, applied_settlement(settlement_id, sink))];
        let node_ids = BTreeSet::from([node_id]);
        assert!(matches!(
            canonical_evidence(&nodes, &node_ids, &readbacks),
            CanonicalEvidence::Applied {
                identity: SettlementIdentity { settlement_id: id, .. },
                terminal_sink_node_id,
            } if id == settlement_id && terminal_sink_node_id == node_id
        ));

        let stopped = [node(node_id, DagProgressNodeStatusWire::Stopped)];
        assert!(matches!(
            canonical_evidence(&stopped, &node_ids, &readbacks),
            CanonicalEvidence::Unknown
        ));
    }

    #[test]
    fn recovery_required_and_unknown_settlement_states_fail_closed() {
        let node_id = Uuid::from_u128(10);
        let nodes = [node(node_id, DagProgressNodeStatusWire::Verified)];
        let node_ids = BTreeSet::from([node_id]);
        let settlement = DagGoalSettlementWire::Found {
            scope: DagGoalSettlementScopeWire::GoalDagRevision,
            attempt_proof: false,
            settlement_id: Uuid::from_u128(20),
            state: "recovery_required".to_owned(),
            settled_at_ms: 1,
            terminal_sink_node_ids: vec![node_id],
            requested_node_is_terminal_sink: true,
            settled_tree_blake3: "a".repeat(64),
            settled_file_count: 1,
        };
        assert!(matches!(
            canonical_evidence(&nodes, &node_ids, &[(node_id, settlement)]),
            CanonicalEvidence::Unknown
        ));
    }

    #[test]
    fn unknown_and_stale_responses_echo_exact_request_selectors() {
        let request = request();
        let unknown = unknown_response(&request);
        assert_eq!(unknown.workspace_id, request.scope.workspace_id);
        assert_eq!(unknown.activity_id, request.activity_id);
        assert_eq!(unknown.goal_id, request.goal_id);
        assert_eq!(unknown.source_state, DagProgressSourceStateWire::Unknown);
        assert!(unknown.goal_revision.is_none());
        assert!(unknown.dag_revision.is_none());
        assert!(unknown.revision_id.is_none());

        let stale = stale_response(&request);
        assert_eq!(stale.workspace_id, request.scope.workspace_id);
        assert_eq!(stale.activity_id, request.activity_id);
        assert_eq!(stale.goal_id, request.goal_id);
        assert_eq!(stale.source_state, DagProgressSourceStateWire::Stale);
        assert!(stale.nodes.is_empty());
    }

    fn applied_settlement(id: Uuid, sink: Uuid) -> DagGoalSettlementWire {
        DagGoalSettlementWire::Found {
            scope: DagGoalSettlementScopeWire::GoalDagRevision,
            attempt_proof: false,
            settlement_id: id,
            state: "applied".to_owned(),
            settled_at_ms: 1,
            terminal_sink_node_ids: vec![sink],
            requested_node_is_terminal_sink: true,
            settled_tree_blake3: "a".repeat(64),
            settled_file_count: 1,
        }
    }

    fn node(id: Uuid, status: DagProgressNodeStatusWire) -> DagProgressNodeWire {
        DagProgressNodeWire {
            node_id: id,
            title: "node".to_owned(),
            node_revision: 1,
            status,
        }
    }

    fn request() -> DagProgressQueryRequest {
        DagProgressQueryRequest {
            scope: WorkspaceQueryScope {
                workspace_id: Uuid::from_u128(1),
                location_id: Uuid::from_u128(2),
                location_revision: 1,
                workspace_revision: 1,
                locator: "selected-workspace".to_owned(),
            },
            session_id: None,
            activity_id: Uuid::from_u128(3),
            goal_id: Uuid::from_u128(4),
        }
    }

    #[tokio::test]
    async fn join_bounded_indexed_preserves_order_and_caps_in_flight() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        assert!(
            super::join_bounded_indexed(Vec::<usize>::new(), 3, |item| async move { item })
                .await
                .is_ok_and(|items| items.is_empty())
        );

        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let inputs = vec![0_usize, 1, 2, 3, 4, 5, 6];
        let results = super::join_bounded_indexed(inputs, 3, |index| {
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            async move {
                let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(current, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(u64::try_from(7 - index).unwrap_or(0)))
                    .await;
                active.fetch_sub(1, Ordering::SeqCst);
                index * 10
            }
        })
        .await;
        assert_eq!(results.ok(), Some(vec![0, 10, 20, 30, 40, 50, 60]));
        assert!(peak.load(Ordering::SeqCst) <= 3);
        assert!(peak.load(Ordering::SeqCst) >= 2);
    }
}

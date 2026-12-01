//! Authenticated HTTP coverage for the bounded aggregate DAG progress read.
//!
//! The production Orchestration server and bearer path run over loopback; the
//! Forge command endpoint is the existing wire-shape stub, not a live daemon.

use super::*;
use heterarchy_orchestration_backend::wire::forge_reads::{
    DagProgressCanonicalStatusWire, DagProgressNodeStatusWire, DagProgressQueryRequest,
    DagProgressSourceStateWire,
};

const PROGRESS_NODE_ID: Uuid = Uuid::from_u128(0xA806);

#[tokio::test]
async fn authenticated_aggregate_keeps_legacy_and_old_generation_unknown() -> TestResult {
    let fixture = start_fixture().await?;
    seed_goal(&fixture);
    seed_active_dag(&fixture);
    let request = progress_request()?;
    fixture.stub.set(
        "dag.node_receipt_refs.list_current",
        receipt_refs_readback(10, 3, 4, 2, &json!({"kind": "absent"})),
    );

    let legacy = fixture
        .client
        .dag_progress(&fixture.operator_bearer, &request)
        .await?;
    assert_eq!(legacy.source_state, DagProgressSourceStateWire::Current);
    assert_eq!(legacy.workspace_id, WORKSPACE_ID);
    assert_eq!(legacy.activity_id, ACTIVITY_ID);
    assert_eq!(legacy.goal_id, GOAL_ID);
    assert_eq!(legacy.goal_revision, Some(3));
    assert_eq!(legacy.dag_revision, Some(4));
    assert_eq!(legacy.nodes.len(), 1);
    assert_eq!(legacy.nodes[0].node_id, PROGRESS_NODE_ID);
    assert_eq!(legacy.nodes[0].status, DagProgressNodeStatusWire::Unknown);
    assert_eq!(legacy.counts.unknown, 1);
    assert_eq!(
        legacy.canonical.status,
        DagProgressCanonicalStatusWire::Unknown
    );
    assert_eq!(
        fixture
            .stub
            .captured()
            .iter()
            .filter(|(path, _)| path.rsplit('/').next() == Some("dag.node_receipt.get"))
            .count(),
        0,
        "absent refs do not cause guessed per-node receipt reads"
    );

    let refs_call = find_operation(&fixture, "dag.node_receipt_refs.list_current")?;
    assert_eq!(refs_call["payload"]["schema_version"], json!(1));
    assert_eq!(refs_call["payload"]["activity_id"], json!(ACTIVITY_ID));
    assert_eq!(refs_call["payload"]["goal_id"], json!(GOAL_ID));
    assert_eq!(
        refs_call["payload"]["expected_goal_created_at_ms"],
        json!(10)
    );
    assert_eq!(refs_call["payload"]["expected_goal_revision"], json!(3));
    assert_eq!(refs_call["payload"]["expected_dag_revision"], json!(4));

    let refs_before_forbidden = operation_count(&fixture, "dag.node_receipt_refs.list_current");
    let forbidden = fixture
        .client
        .dag_progress(&fixture.foreign_bearer, &request)
        .await;
    assert!(matches!(
        forbidden,
        Err(ClientError::Rejected {
            status: 403,
            code: ServiceCode::Forbidden
        })
    ));
    assert_eq!(
        operation_count(&fixture, "dag.node_receipt_refs.list_current"),
        refs_before_forbidden,
        "unauthorized aggregate reads never reach Forge"
    );

    // A stale Goal-lifetime echo cannot label a prior generation current.
    fixture.stub.set(
        "dag.node_receipt_refs.list_current",
        receipt_refs_readback(9, 3, 4, 2, &json!({"kind": "absent"})),
    );
    let old_generation = fixture
        .client
        .dag_progress(&fixture.operator_bearer, &request)
        .await?;
    assert_eq!(
        old_generation.source_state,
        DagProgressSourceStateWire::Unknown
    );
    assert_eq!(old_generation.workspace_id, WORKSPACE_ID);
    assert_eq!(old_generation.activity_id, ACTIVITY_ID);
    assert_eq!(old_generation.goal_id, GOAL_ID);
    assert!(old_generation.goal_revision.is_none());
    assert!(old_generation.dag_revision.is_none());
    assert!(old_generation.nodes.is_empty());
    assert_eq!(
        old_generation.canonical.status,
        DagProgressCanonicalStatusWire::Unknown
    );

    stop_fixture(fixture).await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn exact_applied_settlement_without_node_gate_is_not_settled() -> TestResult {
    let fixture = start_fixture().await?;
    seed_goal(&fixture);
    seed_completed_dag(&fixture);
    let request = progress_request()?;
    let completion_request_id = Uuid::from_u128(0xA80B);
    let execution_id = Uuid::from_u128(0xA80D);
    let provider_snapshot_id = Uuid::from_u128(0xA80E);
    fixture.stub.set(
        "dag.node_receipt_refs.list_current",
        receipt_refs_readback(
            10,
            3,
            4,
            3,
            &json!({
                "kind": "known",
                "state": "sealed",
                "completion_request_id": completion_request_id,
                "expected_node_revision": 2,
                "completed_node_revision": 3,
                "execution_id": execution_id,
                "provider_snapshot_id": provider_snapshot_id,
            }),
        ),
    );
    fixture.stub.set(
        "dag.node_receipt.get",
        json!({
            "schema_version": 1,
            "identity": {
                "scope": fixture_scope(),
                "activity_id": ACTIVITY_ID,
                "goal_id": GOAL_ID,
                "expected_goal_created_at_ms": 10,
                "expected_goal_revision": 3,
                "dag_revision": 4,
                "node_id": PROGRESS_NODE_ID,
                "expected_node_revision": 2,
                "completion_request_id": completion_request_id,
                "execution_id": execution_id,
                "provider_snapshot_id": provider_snapshot_id,
            },
            "receipt": {
                "kind": "found",
                "state": "sealed",
                "request_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "observed_at_ms": 31,
                "completed_node_revision": 3,
            },
            "node_state": {
                "kind": "found",
                "node": {
                    "node_id": PROGRESS_NODE_ID,
                    "state": "Completed",
                    "goal_id": GOAL_ID,
                    "dag_revision": 4,
                    "node_revision": 3,
                    "lifecycle": "completed",
                    "lifecycle_reason": null,
                    "updated_at_ms": 40,
                },
            },
            "attempt": {
                "kind": "forge_execution",
                "execution_id": execution_id,
                "provider_snapshot": {
                    "kind": "caller_correlation",
                    "snapshot_id": provider_snapshot_id,
                    "trust": "unverified",
                },
            },
            "execution": {"kind": "unknown", "reason": "durable_execution_unavailable"},
            "handoff": {"kind": "unknown", "reason": "sealed_handoff_unavailable"},
            "node_acceptance": {
                "kind": "unknown",
                "reason": "no_node_scoped_gate_receipt",
            },
            "goal_settlement": {
                "kind": "found",
                "scope": "goal_dag_revision",
                "attempt_proof": false,
                "settlement_id": Uuid::from_u128(0xA811),
                "state": "applied",
                "settled_at_ms": 41,
                "terminal_sink_node_ids": [PROGRESS_NODE_ID],
                "requested_node_is_terminal_sink": true,
                "settled_tree_blake3": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "settled_file_count": 1,
            },
        }),
    );

    let progress = fixture
        .client
        .dag_progress(&fixture.operator_bearer, &request)
        .await?;
    assert_eq!(progress.source_state, DagProgressSourceStateWire::Current);
    assert_ne!(
        progress.nodes[0].status,
        DagProgressNodeStatusWire::Verified
    );
    assert_ne!(
        progress.canonical.status,
        DagProgressCanonicalStatusWire::Settled,
        "an applied Goal/DAG receipt cannot settle without node-local isolated acceptance"
    );

    let refs_call = find_operation(&fixture, "dag.node_receipt_refs.list_current")?;
    assert_eq!(
        refs_call["payload"]["expected_goal_created_at_ms"],
        json!(10)
    );
    let receipt_call = find_operation(&fixture, "dag.node_receipt.get")?;
    assert_eq!(
        receipt_call["payload"]["completion_request_id"],
        json!(completion_request_id),
        "the aggregate uses Forge's returned immutable receipt ID"
    );
    assert_eq!(receipt_call["payload"]["execution_id"], json!(execution_id));
    assert_eq!(
        receipt_call["payload"]["provider_snapshot_id"],
        json!(provider_snapshot_id)
    );

    stop_fixture(fixture).await;
    Ok(())
}

const NODE_A_ID: Uuid = Uuid::from_u128(0xA806);
const NODE_B_ID: Uuid = Uuid::from_u128(0xA826);
const CATALOG_FP: &str =
    "blake3-256:1111111111111111111111111111111111111111111111111111111111111111";
const VERIFICATION_INPUT_FP: &str =
    "blake3-256:2222222222222222222222222222222222222222222222222222222222222222";
const OUTPUT_FP: &str =
    "blake3-256:3333333333333333333333333333333333333333333333333333333333333333";
const COMMIT_IN: &str = "1111111111111111111111111111111111111111";
const COMMIT_OUT: &str = "2222222222222222222222222222222222222222";
const TREE_IN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const TREE_OUT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const DIGEST_REQ: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const DIGEST_STDOUT: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn stopped_pending_candidate_blocks_downstream_and_stays_pending() -> TestResult {
    let fixture = start_fixture().await?;
    seed_goal(&fixture);
    seed_two_node_dag(&fixture, "active", "ready", 2, "pending", "pending", 1);
    let request = progress_request()?;
    let candidate_req_a = Uuid::from_u128(0xA831);
    fixture.stub.set(
        "dag.node_receipt_refs.list_current",
        two_node_receipt_refs(
            2,
            &json!({
                "kind": "known",
                "state": "pending",
                "completion_request_id": candidate_req_a,
                "expected_node_revision": 2,
                "completed_node_revision": null,
                "execution_id": null,
                "provider_snapshot_id": null,
            }),
            1,
            &json!({"kind": "absent"}),
        ),
    );
    fixture.stub.set_node_receipt(
        NODE_A_ID,
        json!({
            "schema_version": 1,
            "identity": {
                "scope": fixture_scope(),
                "activity_id": ACTIVITY_ID,
                "goal_id": GOAL_ID,
                "expected_goal_created_at_ms": 10,
                "expected_goal_revision": 3,
                "dag_revision": 4,
                "node_id": NODE_A_ID,
                "expected_node_revision": 2,
                "completion_request_id": candidate_req_a,
                "execution_id": null,
                "provider_snapshot_id": null,
            },
            "receipt": {
                "kind": "found",
                "state": "pending",
                "goal_created_at_ms": 10,
                "goal_lifetime_current": true,
                "request_digest": DIGEST_REQ,
                "observed_at_ms": 35,
                "completed_node_revision": null,
            },
            "node_state": {
                "kind": "found",
                "node": {
                    "node_id": NODE_A_ID,
                    "state": "Active",
                    "goal_id": GOAL_ID,
                    "dag_revision": 4,
                    "node_revision": 2,
                    "lifecycle": "active",
                    "lifecycle_reason": null,
                    "updated_at_ms": 35,
                },
            },
            "attempt": {
                "kind": "unknown",
                "reason": "forge_execution_id_absent",
                "provider_snapshot": {"kind": "absent"},
            },
            "execution": {"kind": "absent"},
            "handoff": {"kind": "pending"},
            "node_acceptance": {
                "kind": "pending",
                "reason": "awaiting_verification_gate",
                "candidate_commit_oid": COMMIT_OUT,
                "candidate_tree_blake3": TREE_OUT,
                "candidate_file_count": 2,
                "gate_command_id": "cmd-verify",
                "catalog_fingerprint": CATALOG_FP,
            },
            "goal_settlement": {
                "kind": "absent",
                "scope": "goal_dag_revision",
                "attempt_proof": false,
            },
        }),
    );

    let progress = fixture
        .client
        .dag_progress(&fixture.operator_bearer, &request)
        .await?;
    assert_eq!(progress.source_state, DagProgressSourceStateWire::Current);
    assert_eq!(progress.nodes.len(), 2);
    assert_eq!(progress.nodes[0].node_id, NODE_A_ID);
    assert_eq!(progress.nodes[0].status, DagProgressNodeStatusWire::Stopped);
    assert_eq!(progress.nodes[1].node_id, NODE_B_ID);
    assert_eq!(progress.nodes[1].status, DagProgressNodeStatusWire::Pending);
    assert_eq!(progress.counts.stopped, 1);
    assert_eq!(progress.counts.pending, 1);
    assert_eq!(progress.counts.verified, 0);
    assert_eq!(
        progress.canonical.status,
        DagProgressCanonicalStatusWire::Pending
    );

    stop_fixture(fixture).await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn rejected_candidate_marks_failed_and_blocks_settlement() -> TestResult {
    let fixture = start_fixture().await?;
    seed_goal(&fixture);
    seed_two_node_dag(&fixture, "active", "ready", 2, "pending", "pending", 1);
    let request = progress_request()?;
    let candidate_req_a = Uuid::from_u128(0xA832);
    fixture.stub.set(
        "dag.node_receipt_refs.list_current",
        two_node_receipt_refs(
            2,
            &json!({
                "kind": "known",
                "state": "pending",
                "completion_request_id": candidate_req_a,
                "expected_node_revision": 2,
                "completed_node_revision": null,
                "execution_id": null,
                "provider_snapshot_id": null,
            }),
            1,
            &json!({"kind": "absent"}),
        ),
    );
    for (reason, violation_path) in [
        ("gate_verification_failed", None),
        ("write_scope_violation", Some("outside.txt")),
        ("manifest_mismatch", None),
    ] {
        fixture.stub.set_node_receipt(
            NODE_A_ID,
            json!({
                "schema_version": 1,
                "identity": {
                    "scope": fixture_scope(),
                    "activity_id": ACTIVITY_ID,
                    "goal_id": GOAL_ID,
                    "expected_goal_created_at_ms": 10,
                    "expected_goal_revision": 3,
                    "dag_revision": 4,
                    "node_id": NODE_A_ID,
                    "expected_node_revision": 2,
                    "completion_request_id": candidate_req_a,
                    "execution_id": null,
                    "provider_snapshot_id": null,
                },
                "receipt": {
                    "kind": "found",
                    "state": "pending",
                    "goal_created_at_ms": 10,
                    "goal_lifetime_current": true,
                    "request_digest": DIGEST_REQ,
                    "observed_at_ms": 36,
                    "completed_node_revision": null,
                },
                "node_state": {
                    "kind": "found",
                    "node": {
                        "node_id": NODE_A_ID,
                        "state": "Active",
                        "goal_id": GOAL_ID,
                        "dag_revision": 4,
                        "node_revision": 2,
                        "lifecycle": "active",
                        "lifecycle_reason": null,
                        "updated_at_ms": 36,
                    },
                },
                "attempt": {
                    "kind": "unknown",
                    "reason": "forge_execution_id_absent",
                    "provider_snapshot": {"kind": "absent"},
                },
                "execution": {"kind": "absent"},
                "handoff": {"kind": "pending"},
                "node_acceptance": {
                    "kind": "rejected",
                    "reason": reason,
                    "candidate_commit_oid": COMMIT_OUT,
                    "candidate_tree_blake3": TREE_OUT,
                    "candidate_file_count": 2,
                    "gate_command_id": "cmd-verify",
                    "catalog_fingerprint": CATALOG_FP,
                    "execution_id": null,
                    "violation_path": violation_path,
                },
                "goal_settlement": {
                    "kind": "absent",
                    "scope": "goal_dag_revision",
                    "attempt_proof": false,
                },
            }),
        );
        let progress = fixture
            .client
            .dag_progress(&fixture.operator_bearer, &request)
            .await?;
        assert_eq!(
            progress.nodes[0].status,
            DagProgressNodeStatusWire::Failed,
            "rejected candidate ({reason}) must project Failed"
        );
        assert_eq!(progress.nodes[1].status, DagProgressNodeStatusWire::Pending);
        assert_ne!(
            progress.canonical.status,
            DagProgressCanonicalStatusWire::Settled
        );
    }

    stop_fixture(fixture).await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn verified_nodes_stay_pending_until_applied_goal_settlement() -> TestResult {
    let fixture = start_fixture().await?;
    seed_goal(&fixture);
    seed_two_node_dag(
        &fixture,
        "completed",
        "completed",
        3,
        "completed",
        "completed",
        3,
    );
    let request = progress_request()?;
    let req_a = Uuid::from_u128(0xA841);
    let exec_a = Uuid::from_u128(0xA842);
    let input_a = Uuid::from_u128(0xA843);
    let req_b = Uuid::from_u128(0xA844);
    let exec_b = Uuid::from_u128(0xA845);
    let input_b = Uuid::from_u128(0xA846);

    fixture.stub.set(
        "dag.node_receipt_refs.list_current",
        two_node_receipt_refs(
            3,
            &json!({
                "kind": "known",
                "state": "sealed",
                "completion_request_id": req_a,
                "expected_node_revision": 2,
                "completed_node_revision": 3,
                "execution_id": exec_a,
                "provider_snapshot_id": null,
            }),
            3,
            &json!({
                "kind": "known",
                "state": "sealed",
                "completion_request_id": req_b,
                "expected_node_revision": 2,
                "completed_node_revision": 3,
                "execution_id": exec_b,
                "provider_snapshot_id": null,
            }),
        ),
    );
    let absent_settlement = json!({
        "kind": "absent",
        "scope": "goal_dag_revision",
        "attempt_proof": false,
    });
    fixture.stub.set_node_receipt(
        NODE_A_ID,
        verified_receipt_json(NODE_A_ID, req_a, exec_a, input_a, None, &absent_settlement),
    );
    fixture.stub.set_node_receipt(
        NODE_B_ID,
        verified_receipt_json(NODE_B_ID, req_b, exec_b, input_b, None, &absent_settlement),
    );

    // Both nodes Verified, but dag.settle has NOT applied yet -> canonical MUST stay Pending!
    let before_settle = fixture
        .client
        .dag_progress(&fixture.operator_bearer, &request)
        .await?;
    assert_eq!(
        before_settle.source_state,
        DagProgressSourceStateWire::Current
    );
    assert_eq!(
        before_settle.nodes[0].status,
        DagProgressNodeStatusWire::Verified
    );
    assert_eq!(
        before_settle.nodes[1].status,
        DagProgressNodeStatusWire::Verified
    );
    assert_eq!(before_settle.counts.verified, 2);
    assert_eq!(
        before_settle.canonical.status,
        DagProgressCanonicalStatusWire::Pending,
        "all nodes Verified without canonical dag.settle must remain Pending"
    );

    // After dag.settle applies to canonical -> canonical becomes Settled!
    let applied_settlement = |is_sink: bool| {
        json!({
            "kind": "found",
            "scope": "goal_dag_revision",
            "attempt_proof": false,
            "settlement_id": Uuid::from_u128(0xA899),
            "state": "applied",
            "settled_at_ms": 50,
            "terminal_sink_node_ids": [NODE_B_ID],
            "requested_node_is_terminal_sink": is_sink,
            "settled_tree_blake3": TREE_OUT,
            "settled_file_count": 2,
        })
    };
    fixture.stub.set_node_receipt(
        NODE_A_ID,
        verified_receipt_json(
            NODE_A_ID,
            req_a,
            exec_a,
            input_a,
            None,
            &applied_settlement(false),
        ),
    );
    fixture.stub.set_node_receipt(
        NODE_B_ID,
        verified_receipt_json(
            NODE_B_ID,
            req_b,
            exec_b,
            input_b,
            None,
            &applied_settlement(true),
        ),
    );
    let after_settle = fixture
        .client
        .dag_progress(&fixture.operator_bearer, &request)
        .await?;
    assert_eq!(
        after_settle.source_state,
        DagProgressSourceStateWire::Current
    );
    assert_eq!(
        after_settle.nodes[0].status,
        DagProgressNodeStatusWire::Verified
    );
    assert_eq!(
        after_settle.nodes[1].status,
        DagProgressNodeStatusWire::Verified
    );
    assert_eq!(after_settle.counts.verified, 2);
    assert_eq!(
        after_settle.canonical.status,
        DagProgressCanonicalStatusWire::Settled,
        "all nodes Verified + applied goal_settlement must project Settled"
    );

    stop_fixture(fixture).await;
    Ok(())
}

#[tokio::test]
async fn verified_acceptance_with_missing_provider_observation_fails_closed() -> TestResult {
    let fixture = start_fixture().await?;
    seed_goal(&fixture);
    seed_completed_dag(&fixture);
    let request = progress_request()?;
    let req_id = Uuid::from_u128(0xA851);
    let exec_id = Uuid::from_u128(0xA852);
    let input_id = Uuid::from_u128(0xA853);
    let missing_snap_id = Uuid::from_u128(0xA854);

    fixture.stub.set(
        "dag.node_receipt_refs.list_current",
        receipt_refs_readback(
            10,
            3,
            4,
            3,
            &json!({
                "kind": "known",
                "state": "sealed",
                "completion_request_id": req_id,
                "expected_node_revision": 2,
                "completed_node_revision": 3,
                "execution_id": exec_id,
                "provider_snapshot_id": missing_snap_id,
            }),
        ),
    );
    fixture.stub.set_node_receipt(
        PROGRESS_NODE_ID,
        verified_receipt_json(
            PROGRESS_NODE_ID,
            req_id,
            exec_id,
            input_id,
            Some(missing_snap_id),
            &json!({
                "kind": "found",
                "scope": "goal_dag_revision",
                "attempt_proof": false,
                "settlement_id": Uuid::from_u128(0xA855),
                "state": "applied",
                "settled_at_ms": 50,
                "terminal_sink_node_ids": [PROGRESS_NODE_ID],
                "requested_node_is_terminal_sink": true,
                "settled_tree_blake3": TREE_OUT,
                "settled_file_count": 2,
            }),
        ),
    );

    let progress = fixture
        .client
        .dag_progress(&fixture.operator_bearer, &request)
        .await?;
    assert_eq!(progress.source_state, DagProgressSourceStateWire::Current);
    assert_eq!(
        progress.nodes[0].status,
        DagProgressNodeStatusWire::Unknown,
        "missing Orchestration provider observation for a bound snapshot must fail closed"
    );
    assert_ne!(
        progress.canonical.status,
        DagProgressCanonicalStatusWire::Settled
    );

    stop_fixture(fixture).await;
    Ok(())
}

fn seed_two_node_dag(
    fixture: &Fixture,
    a_lifecycle: &str,
    a_status: &str,
    a_rev: i64,
    b_lifecycle: &str,
    b_status: &str,
    b_rev: i64,
) {
    let b_waiting = if a_lifecycle == "completed" {
        json!([])
    } else {
        json!([NODE_A_ID])
    };
    fixture.stub.set(
        "dag.read_current",
        json!({
            "found": true,
            "goal_id": GOAL_ID,
            "revision_id": Uuid::from_u128(0xA805),
            "base_goal_revision": 2,
            "dag_revision": 4,
            "parent_revision": 3,
            "created_at_ms": 30,
            "head_revision": 7,
            "head_updated_at_ms": 40,
            "nodes": [
                {
                    "node_id": NODE_A_ID,
                    "ordinal": 0,
                    "title": "Node A",
                    "objective": "Produce output A",
                    "acceptance": ["gate passes"],
                    "lifecycle": a_lifecycle,
                    "status": a_status,
                    "waiting_on": [],
                    "revision": a_rev,
                    "evidence_count": 1,
                    "created_at_ms": 31,
                    "updated_at_ms": 40,
                },
                {
                    "node_id": NODE_B_ID,
                    "ordinal": 1,
                    "title": "Node B",
                    "objective": "Consume output A",
                    "acceptance": ["gate passes"],
                    "lifecycle": b_lifecycle,
                    "status": b_status,
                    "waiting_on": b_waiting,
                    "revision": b_rev,
                    "evidence_count": 1,
                    "created_at_ms": 31,
                    "updated_at_ms": 40,
                },
            ],
            "edges": [{"upstream": NODE_A_ID, "downstream": NODE_B_ID}],
        }),
    );
}

fn two_node_receipt_refs(
    upstream_revision: i64,
    upstream_receipt_ref: &Value,
    downstream_revision: i64,
    downstream_receipt_ref: &Value,
) -> Value {
    json!({
        "schema_version": 1,
        "identity": {
            "scope": fixture_scope(),
            "activity_id": ACTIVITY_ID,
            "goal_id": GOAL_ID,
            "expected_goal_created_at_ms": 10,
            "expected_goal_revision": 3,
            "expected_dag_revision": 4,
        },
        "nodes": [
            {
                "node_id": NODE_A_ID,
                "node_revision": upstream_revision,
                "receipt_ref": upstream_receipt_ref,
            },
            {
                "node_id": NODE_B_ID,
                "node_revision": downstream_revision,
                "receipt_ref": downstream_receipt_ref,
            },
        ],
    })
}

#[allow(clippy::too_many_lines)]
fn verified_receipt_json(
    node_id: Uuid,
    completion_request_id: Uuid,
    execution_id: Uuid,
    verification_input_id: Uuid,
    provider_snapshot_id: Option<Uuid>,
    goal_settlement: &Value,
) -> Value {
    let provider_snapshot = match provider_snapshot_id {
        Some(snapshot_id) => json!({
            "kind": "caller_correlation",
            "snapshot_id": snapshot_id,
            "trust": "unverified",
        }),
        None => json!({"kind": "absent"}),
    };
    let execution = json!({
        "kind": "found",
        "record": {
            "execution_id": execution_id,
            "workspace_id": WORKSPACE_ID,
            "activity_id": ACTIVITY_ID,
            "mode": "structured",
            "cwd_base64": null,
            "timeout_ms": 30_000,
            "output_limit": 65_536,
            "permissions": {
                "workspace_read": true,
                "workspace_write": false,
                "network": false,
            },
            "state": "completed",
            "revision": 2,
            "created_at_ms": 37,
            "updated_at_ms": 39,
            "terminal": true,
            "request_digest": DIGEST_REQ,
            "failure_code": null,
            "outcome": {
                "status": "exited",
                "exit_code": 0,
                "signal": null,
                "duration_ms": 15,
                "stdout": {
                    "retained_bytes": 4,
                    "total_bytes": 4,
                    "truncated": false,
                },
                "stderr": {
                    "retained_bytes": 0,
                    "total_bytes": 0,
                    "truncated": false,
                },
            },
            "provenance": {
                "session_id": null,
                "agent_id": AGENT_ID,
                "agent_revision": 1,
                "principal": {"kind": "trusted_stdio"},
                "goal_id": GOAL_ID,
                "goal_revision": 3,
                "dag_revision": 4,
                "node_id": node_id,
                "node_revision": 2,
                "command_id": "cmd-verify",
                "project_command": {
                    "class": "verify",
                    "catalog_fingerprint": CATALOG_FP,
                },
            },
            "verification": {
                "execution_id": execution_id,
                "workspace_id": WORKSPACE_ID,
                "revision": 2,
                "created_at_ms": 37,
                "updated_at_ms": 39,
                "state": "terminal",
                "disposition": "accepted",
                "output_integrity": "complete",
                "output_fingerprint": OUTPUT_FP,
                "catalog_fingerprint": CATALOG_FP,
                "input": {
                    "input_id": verification_input_id,
                    "fingerprint": VERIFICATION_INPUT_FP,
                    "policy": 1,
                    "file_count": 2,
                    "total_bytes": 42,
                },
                "requirements": [],
            },
        },
        "stdout_capture": {
            "kind": "complete",
            "digest_algorithm": "sha256",
            "digest": DIGEST_STDOUT,
            "captured_bytes": 4,
            "total_bytes": 4,
            "truncated": false,
        },
    });
    let handoff = json!({
        "kind": "found",
        "preimage_source": "node_workspace_input_manifest",
        "preimage_is_live_write_authority": false,
        "input_manifest": {
            "commit_oid": COMMIT_IN,
            "tree_blake3": TREE_IN,
            "file_count": 1,
        },
        "output_manifest": {
            "commit_oid": COMMIT_OUT,
            "tree_blake3": TREE_OUT,
            "file_count": 2,
            "completed_at_ms": 40,
        },
        "upserted_paths": {
            "encoding": "base64_utf8_path",
            "entries": [{
                "path_base64": "b3V0LnR4dA==",
                "before": {"kind": "absent"},
                "after": {"kind": "file", "content_blake3": TREE_OUT, "mode": 420},
            }],
            "count": 1,
            "truncated": false,
        },
        "deleted_paths": {
            "encoding": "base64_utf8_path",
            "entries": [],
            "count": 0,
            "truncated": false,
        },
        "live_application_binding": {"kind": "unknown"},
    });
    let node_acceptance = json!({
        "kind": "verified",
        "declaration_version": 1,
        "gate_command_id": "cmd-verify",
        "catalog_fingerprint": CATALOG_FP,
        "execution_id": execution_id,
        "verification_input_id": verification_input_id,
        "verification_input_fingerprint": VERIFICATION_INPUT_FP,
        "input_commit_oid": COMMIT_IN,
        "input_tree_blake3": TREE_IN,
        "candidate_commit_oid": COMMIT_OUT,
        "candidate_tree_blake3": TREE_OUT,
        "candidate_file_count": 2,
        "declared_write_paths": ["out.txt"],
        "accepted_at_ms": 40,
    });
    json!({
        "schema_version": 1,
        "identity": {
            "scope": fixture_scope(),
            "activity_id": ACTIVITY_ID,
            "goal_id": GOAL_ID,
            "expected_goal_created_at_ms": 10,
            "expected_goal_revision": 3,
            "dag_revision": 4,
            "node_id": node_id,
            "expected_node_revision": 2,
            "completion_request_id": completion_request_id,
            "execution_id": execution_id,
            "provider_snapshot_id": provider_snapshot_id,
        },
        "receipt": {
            "kind": "found",
            "state": "sealed",
            "goal_created_at_ms": 10,
            "goal_lifetime_current": true,
            "request_digest": DIGEST_REQ,
            "observed_at_ms": 40,
            "completed_node_revision": 3,
        },
        "node_state": {
            "kind": "found",
            "node": {
                "node_id": node_id,
                "state": "Completed",
                "goal_id": GOAL_ID,
                "dag_revision": 4,
                "node_revision": 3,
                "lifecycle": "completed",
                "lifecycle_reason": null,
                "updated_at_ms": 40,
            },
        },
        "attempt": {
            "kind": "forge_execution",
            "execution_id": execution_id,
            "provider_snapshot": provider_snapshot,
        },
        "execution": execution,
        "handoff": handoff,
        "node_acceptance": node_acceptance,
        "goal_settlement": goal_settlement,
    })
}

fn progress_request() -> TestResult<DagProgressQueryRequest> {
    Ok(DagProgressQueryRequest {
        scope: request_scope()?,
        session_id: None,
        activity_id: ACTIVITY_ID,
        goal_id: GOAL_ID,
    })
}

fn seed_goal(fixture: &Fixture) {
    let mut goal = goal_row();
    goal["found"] = json!(true);
    fixture.stub.set("goal.read", goal);
}

fn seed_active_dag(fixture: &Fixture) {
    let mut dag = dag_row();
    dag["found"] = json!(true);
    fixture.stub.set("dag.read_current", dag);
}

fn seed_completed_dag(fixture: &Fixture) {
    let mut dag = dag_row();
    dag["found"] = json!(true);
    dag["head_revision"] = json!(7);
    dag["head_updated_at_ms"] = json!(40);
    dag["nodes"][0]["lifecycle"] = json!("completed");
    dag["nodes"][0]["status"] = json!("completed");
    dag["nodes"][0]["revision"] = json!(3);
    dag["nodes"][0]["updated_at_ms"] = json!(40);
    fixture.stub.set("dag.read_current", dag);
}

fn receipt_refs_readback(
    goal_created_at_ms: i64,
    goal_revision: i64,
    dag_revision: i64,
    node_revision: i64,
    receipt_ref: &Value,
) -> Value {
    json!({
        "schema_version": 1,
        "identity": {
            "scope": fixture_scope(),
            "activity_id": ACTIVITY_ID,
            "goal_id": GOAL_ID,
            "expected_goal_created_at_ms": goal_created_at_ms,
            "expected_goal_revision": goal_revision,
            "expected_dag_revision": dag_revision,
        },
        "nodes": [{
            "node_id": PROGRESS_NODE_ID,
            "node_revision": node_revision,
            "receipt_ref": receipt_ref,
        }],
    })
}

fn find_operation(fixture: &Fixture, op: &str) -> TestResult<Value> {
    fixture
        .stub
        .captured()
        .into_iter()
        .find(|(captured_path, _)| captured_path.rsplit('/').next() == Some(op))
        .map(|(_, body)| body)
        .ok_or_else(|| format!("{op} was not captured").into())
}

fn operation_count(fixture: &Fixture, op: &str) -> usize {
    fixture
        .stub
        .captured()
        .iter()
        .filter(|(captured_path, _)| captured_path.rsplit('/').next() == Some(op))
        .count()
}

async fn stop_fixture(fixture: Fixture) {
    fixture.stub_task.abort();
    fixture.cancellation.cancel();
    let _ = fixture.server.await;
}

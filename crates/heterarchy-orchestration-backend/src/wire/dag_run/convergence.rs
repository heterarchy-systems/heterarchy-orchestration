//! Strongly-typed HTTP wire contracts for `G4` bounded convergence loops,
//! per-round Reviewer/Verifier/S4 circuit-breaker telemetry, and immutable
//! `#seq` edge prompt lineage receipts (1:1 parity with Gateway
//! `console_dag_convergence_schema.py`).

use heterarchy_orchestration_operations::dag_run::{
    DagRunConvergenceLoopSpec, DagRunConvergenceProjection, DagRunConvergenceRoundRecord,
    DagRunEdgePromptReceiptRecord, DagRunHandoffCriterion, DagRunStructuredHandoffPacket,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const fn default_convergence_max_rounds() -> u32 {
    3
}

const fn default_require_reviewer_gate() -> bool {
    true
}

/// Bounded convergence loop configuration (`Worker <-> Reviewer -> Verifier`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConvergenceLoopSpecWire {
    #[serde(default = "default_convergence_max_rounds")]
    pub max_rounds: u32,
    #[serde(default = "default_require_reviewer_gate")]
    pub require_reviewer_gate: bool,
}

impl Default for ConvergenceLoopSpecWire {
    fn default() -> Self {
        Self {
            max_rounds: default_convergence_max_rounds(),
            require_reviewer_gate: default_require_reviewer_gate(),
        }
    }
}

impl From<DagRunConvergenceLoopSpec> for ConvergenceLoopSpecWire {
    fn from(spec: DagRunConvergenceLoopSpec) -> Self {
        Self {
            max_rounds: spec.max_rounds,
            require_reviewer_gate: spec.require_reviewer_gate,
        }
    }
}

/// Per-round convergence verdict, Reviewer fast-fail flag, and S4 breaker status.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConvergenceRoundRecordWire {
    pub round_ordinal: u32,
    pub worker_attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer_verdict: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verifier_outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_tripped_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_tree_blake3_hex: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_digest_hex: Option<String>,
    #[serde(default)]
    pub verifier_skipped: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejection_summary: Option<String>,
}

impl From<DagRunConvergenceRoundRecord> for ConvergenceRoundRecordWire {
    fn from(record: DagRunConvergenceRoundRecord) -> Self {
        Self {
            round_ordinal: record.round_ordinal,
            worker_attempt: record.worker_attempt,
            reviewer_verdict: record.reviewer_verdict.map(|v| v.as_str().to_owned()),
            verifier_outcome: record.verifier_outcome.map(|v| v.as_str().to_owned()),
            circuit_tripped_kind: record.circuit_tripped_kind.map(|v| v.as_str().to_owned()),
            candidate_tree_blake3_hex: record.candidate_tree_blake3_hex,
            diff_digest_hex: record.diff_digest_hex,
            verifier_skipped: record.verifier_skipped,
            rejection_summary: record.rejection_summary,
        }
    }
}

/// One acceptance criterion item inside [`StructuredHandoffPacketWire`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HandoffAcceptanceCriterionWire {
    pub id: String,
    pub text: String,
}

impl From<DagRunHandoffCriterion> for HandoffAcceptanceCriterionWire {
    fn from(item: DagRunHandoffCriterion) -> Self {
        Self {
            id: item.id,
            text: item.text,
        }
    }
}

/// Typed handoff packet transmitted across one `#seq` DAG edge.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StructuredHandoffPacketWire {
    #[serde(default)]
    pub write_files: Vec<String>,
    #[serde(default)]
    pub acceptance_criteria: Vec<HandoffAcceptanceCriterionWire>,
    #[serde(default)]
    pub rejection_feedback: Vec<String>,
    #[serde(default)]
    pub context_pack_ids: Vec<String>,
}

impl From<DagRunStructuredHandoffPacket> for StructuredHandoffPacketWire {
    fn from(packet: DagRunStructuredHandoffPacket) -> Self {
        Self {
            write_files: packet.write_files,
            acceptance_criteria: packet
                .acceptance_criteria
                .into_iter()
                .map(Into::into)
                .collect(),
            rejection_feedback: packet.rejection_feedback,
            context_pack_ids: packet.context_pack_ids,
        }
    }
}

/// Immutable `#seq` edge prompt lineage receipt returned by
/// `GET /v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/events/{event_seq}/prompt-receipt`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EdgeDispatchedPromptReceiptWire {
    pub event_seq: u64,
    pub from_node_id: String,
    pub to_node_id: String,
    #[serde(default)]
    pub sender_turn_summary: String,
    #[serde(default)]
    pub structured_handoff_packet: StructuredHandoffPacketWire,
    pub assembled_cli_prompt: String,
    pub dispatched_prompt_sha256: String,
    pub round_ordinal: u32,
    pub attempt_ordinal: u32,
}

impl From<DagRunEdgePromptReceiptRecord> for EdgeDispatchedPromptReceiptWire {
    fn from(record: DagRunEdgePromptReceiptRecord) -> Self {
        Self {
            event_seq: record.event_seq,
            from_node_id: record.from_node_id,
            to_node_id: record.to_node_id,
            sender_turn_summary: record.sender_turn_summary,
            structured_handoff_packet: record.structured_handoff_packet.into(),
            assembled_cli_prompt: record.assembled_cli_prompt,
            dispatched_prompt_sha256: record.dispatched_prompt_sha256,
            round_ordinal: record.round_ordinal,
            attempt_ordinal: record.attempt_ordinal,
        }
    }
}

/// Response returned by
/// `GET /v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/convergence`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunConvergenceProjectionResponse {
    pub workspace_id: Uuid,
    pub dag_run_id: Uuid,
    #[serde(default)]
    pub convergence_loop: Option<ConvergenceLoopSpecWire>,
    #[serde(default)]
    pub rounds: Vec<ConvergenceRoundRecordWire>,
    #[serde(default)]
    pub prompt_receipts: Vec<EdgeDispatchedPromptReceiptWire>,
}

impl From<DagRunConvergenceProjection> for DagRunConvergenceProjectionResponse {
    fn from(projection: DagRunConvergenceProjection) -> Self {
        Self {
            workspace_id: projection.workspace_id.into_uuid(),
            dag_run_id: projection.dag_run_id,
            convergence_loop: projection.convergence_loop.map(Into::into),
            rounds: projection.rounds.into_iter().map(Into::into).collect(),
            prompt_receipts: projection
                .prompt_receipts
                .into_iter()
                .map(Into::into)
                .collect(),
        }
    }
}

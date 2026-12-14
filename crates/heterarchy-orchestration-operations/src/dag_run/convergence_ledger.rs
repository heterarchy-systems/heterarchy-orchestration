//! Durable PostgreSQL storage for `G4` bounded convergence loop specs,
//! strictly monotone round records, and immutable `#seq` edge prompt lineage receipts.

use std::fmt::Write as _;

use forge_domain::WorkspaceId;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::codecs::require_run_by_id;
use super::sql::{
    INSERT_DAG_CONVERGENCE_ROUND_SQL, INSERT_DAG_CONVERGENCE_SPEC_SQL,
    INSERT_DAG_EDGE_PROMPT_RECEIPT_SQL, SELECT_DAG_CONVERGENCE_ROUNDS_SQL,
    SELECT_DAG_CONVERGENCE_SPEC_SQL, SELECT_DAG_EDGE_PROMPT_RECEIPT_BY_SEQ_SQL,
    SELECT_DAG_EDGE_PROMPT_RECEIPTS_SQL, SELECT_MAX_DAG_CONVERGENCE_ROUND_ORDINAL_SQL,
};
use super::{
    DagRunError, check_timestamp_non_negative, validate_non_nil_uuid, validate_workspace_id,
};
use crate::pg_db::{OptionalExtension, TransactionBehavior, params};
use crate::{OperationsCatalog, OperationsError};

/// Maximum configurable `maxRounds` on `ConvergenceLoopSpec`.
pub const MAX_CONVERGENCE_LOOP_ROUNDS: u32 = 12;
/// Maximum convergence rounds stored/projected per DAG run.
pub const MAX_CONVERGENCE_ROUNDS_STORED: usize = 64;
/// Maximum `#seq` prompt receipts stored/projected per DAG run.
pub const MAX_EDGE_PROMPT_RECEIPTS_STORED: usize = 256;
/// Maximum UTF-8 bytes stored in `sender_turn_summary`.
pub const MAX_SENDER_TURN_SUMMARY_BYTES: usize = 32_768;
/// Maximum UTF-8 bytes stored in `assembled_cli_prompt`.
pub const MAX_ASSEMBLED_CLI_PROMPT_BYTES: usize = 262_144;
/// Maximum UTF-8 bytes stored in `rejection_summary`.
pub const MAX_CONVERGENCE_REJECTION_SUMMARY_BYTES: usize = 4_000;

/// Compute exact lowercase 64-char SHA-256 hex digest of UTF-8 `prompt`.
#[must_use]
pub fn compute_prompt_sha256_hex(prompt: &str) -> String {
    let digest = Sha256::digest(prompt.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Durable bounded convergence loop configuration (`Worker <-> Reviewer -> Verifier`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DagRunConvergenceLoopSpec {
    pub max_rounds: u32,
    pub require_reviewer_gate: bool,
}

impl Default for DagRunConvergenceLoopSpec {
    fn default() -> Self {
        Self {
            max_rounds: 3,
            require_reviewer_gate: true,
        }
    }
}

impl DagRunConvergenceLoopSpec {
    /// Validate and construct a bounded convergence loop specification.
    ///
    /// # Errors
    /// Rejects `max_rounds` outside `1..=12`.
    pub const fn try_new(
        max_rounds: u32,
        require_reviewer_gate: bool,
    ) -> Result<Self, OperationsError> {
        if max_rounds == 0 || max_rounds > MAX_CONVERGENCE_LOOP_ROUNDS {
            return Err(OperationsError::Bounds("dag_run convergence max_rounds"));
        }
        Ok(Self {
            max_rounds,
            require_reviewer_gate,
        })
    }
}

/// Closed `Reviewer` fast-fail verdict states stored on convergence rounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DagRunReviewerVerdict {
    Pending,
    Approved,
    Rejected,
    Skipped,
}

impl DagRunReviewerVerdict {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Approved => "APPROVED",
            Self::Rejected => "REJECTED",
            Self::Skipped => "SKIPPED",
        }
    }

    fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "PENDING" => Ok(Self::Pending),
            "APPROVED" => Ok(Self::Approved),
            "REJECTED" => Ok(Self::Rejected),
            "SKIPPED" => Ok(Self::Skipped),
            _ => Err(OperationsError::Corrupt("dag_run reviewer verdict")),
        }
    }
}

/// Closed `Verifier` mechanical outcome states stored on convergence rounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DagRunVerifierOutcome {
    Pending,
    SkippedFastFail,
    Passed,
    Failed,
    Unobserved,
}

impl DagRunVerifierOutcome {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::SkippedFastFail => "SKIPPED_FAST_FAIL",
            Self::Passed => "PASSED",
            Self::Failed => "FAILED",
            Self::Unobserved => "UNOBSERVED",
        }
    }

    fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "PENDING" => Ok(Self::Pending),
            "SKIPPED_FAST_FAIL" => Ok(Self::SkippedFastFail),
            "PASSED" => Ok(Self::Passed),
            "FAILED" => Ok(Self::Failed),
            "UNOBSERVED" => Ok(Self::Unobserved),
            _ => Err(OperationsError::Corrupt("dag_run verifier outcome")),
        }
    }
}

/// Closed `S4` loop circuit breaker classifications stored on convergence rounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DagRunCircuitTrippedKind {
    None,
    MaxRoundsExceeded,
    OscillationDetected,
    SpinDetected,
    BudgetExhausted,
}

impl DagRunCircuitTrippedKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::MaxRoundsExceeded => "MAX_ROUNDS_EXCEEDED",
            Self::OscillationDetected => "OSCILLATION_DETECTED",
            Self::SpinDetected => "SPIN_DETECTED",
            Self::BudgetExhausted => "BUDGET_EXHAUSTED",
        }
    }

    fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "NONE" => Ok(Self::None),
            "MAX_ROUNDS_EXCEEDED" => Ok(Self::MaxRoundsExceeded),
            "OSCILLATION_DETECTED" => Ok(Self::OscillationDetected),
            "SPIN_DETECTED" => Ok(Self::SpinDetected),
            "BUDGET_EXHAUSTED" => Ok(Self::BudgetExhausted),
            _ => Err(OperationsError::Corrupt("dag_run circuit tripped kind")),
        }
    }
}

/// Durable per-round convergence record matching Gateway `ConvergenceRoundRecordSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DagRunConvergenceRoundRecord {
    pub round_ordinal: u32,
    pub worker_attempt: u32,
    pub reviewer_verdict: Option<DagRunReviewerVerdict>,
    pub verifier_outcome: Option<DagRunVerifierOutcome>,
    pub circuit_tripped_kind: Option<DagRunCircuitTrippedKind>,
    pub candidate_tree_blake3_hex: Option<String>,
    pub diff_digest_hex: Option<String>,
    pub verifier_skipped: bool,
    pub rejection_summary: Option<String>,
}

impl DagRunConvergenceRoundRecord {
    /// Enforce Reviewer fast-fail consistency and bounded field lengths.
    ///
    /// # Errors
    /// Rejects out-of-range ordinals, contradictory Reviewer/Verifier states, or oversized fields.
    pub fn validate(&self) -> Result<(), OperationsError> {
        if self.round_ordinal == 0
            || usize::try_from(self.round_ordinal).unwrap_or(usize::MAX)
                > MAX_CONVERGENCE_ROUNDS_STORED
        {
            return Err(OperationsError::Bounds("dag_run convergence round_ordinal"));
        }
        if self.worker_attempt == 0
            || usize::try_from(self.worker_attempt).unwrap_or(usize::MAX)
                > MAX_CONVERGENCE_ROUNDS_STORED
        {
            return Err(OperationsError::Bounds(
                "dag_run convergence worker_attempt",
            ));
        }
        if self.reviewer_verdict == Some(DagRunReviewerVerdict::Rejected)
            && matches!(
                self.verifier_outcome,
                Some(DagRunVerifierOutcome::Passed | DagRunVerifierOutcome::Failed)
            )
        {
            return Err(OperationsError::Bounds(
                "reviewer REJECTED fast-fail cannot record verifier PASSED/FAILED",
            ));
        }
        if self.verifier_outcome == Some(DagRunVerifierOutcome::SkippedFastFail)
            && !self.verifier_skipped
        {
            return Err(OperationsError::Bounds(
                "verifier_skipped must be true for SKIPPED_FAST_FAIL",
            ));
        }
        if let Some(summary) = self.rejection_summary.as_deref()
            && summary.len() > MAX_CONVERGENCE_REJECTION_SUMMARY_BYTES
        {
            return Err(OperationsError::Bounds(
                "dag_run convergence rejection_summary",
            ));
        }
        for digest in [
            self.candidate_tree_blake3_hex.as_deref(),
            self.diff_digest_hex.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            if digest.is_empty()
                || digest.len() > 128
                || !digest.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(OperationsError::Bounds("dag_run convergence digest hex"));
            }
        }
        Ok(())
    }
}

/// One acceptance criterion item embedded inside [`DagRunStructuredHandoffPacket`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DagRunHandoffCriterion {
    pub id: String,
    pub text: String,
}

/// Typed handoff packet transmitted across one `#seq` edge prior to prompt assembly.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DagRunStructuredHandoffPacket {
    #[serde(default)]
    pub write_files: Vec<String>,
    #[serde(default)]
    pub acceptance_criteria: Vec<DagRunHandoffCriterion>,
    #[serde(default)]
    pub rejection_feedback: Vec<String>,
    #[serde(default)]
    pub context_pack_ids: Vec<String>,
}

/// Immutable `#seq` edge prompt lineage receipt matching Gateway `EdgeDispatchedPromptReceiptSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DagRunEdgePromptReceiptRecord {
    pub event_seq: u64,
    pub from_node_id: String,
    pub to_node_id: String,
    pub sender_turn_summary: String,
    pub structured_handoff_packet: DagRunStructuredHandoffPacket,
    pub assembled_cli_prompt: String,
    pub dispatched_prompt_sha256: String,
    pub round_ordinal: u32,
    pub attempt_ordinal: u32,
}

impl DagRunEdgePromptReceiptRecord {
    /// Validate non-blank node labels, bounds, and exact SHA-256 digest match.
    ///
    /// # Errors
    /// Rejects invalid `#seq`, blank labels/prompts, oversized payloads, or SHA-256 mismatch.
    pub fn validate(&self) -> Result<(), OperationsError> {
        if self.event_seq == 0 {
            return Err(OperationsError::Bounds("edge_prompt_receipt event_seq"));
        }
        if self.from_node_id.trim().is_empty() || self.from_node_id.len() > 128 {
            return Err(OperationsError::Bounds("edge_prompt_receipt from_node_id"));
        }
        if self.to_node_id.trim().is_empty() || self.to_node_id.len() > 128 {
            return Err(OperationsError::Bounds("edge_prompt_receipt to_node_id"));
        }
        if self.sender_turn_summary.len() > MAX_SENDER_TURN_SUMMARY_BYTES {
            return Err(OperationsError::Bounds(
                "edge_prompt_receipt sender_turn_summary",
            ));
        }
        if self.assembled_cli_prompt.trim().is_empty()
            || self.assembled_cli_prompt.len() > MAX_ASSEMBLED_CLI_PROMPT_BYTES
        {
            return Err(OperationsError::Bounds(
                "edge_prompt_receipt assembled_cli_prompt",
            ));
        }
        if self.round_ordinal == 0 || self.round_ordinal > 64 {
            return Err(OperationsError::Bounds("edge_prompt_receipt round_ordinal"));
        }
        if self.attempt_ordinal == 0 || self.attempt_ordinal > 64 {
            return Err(OperationsError::Bounds(
                "edge_prompt_receipt attempt_ordinal",
            ));
        }
        let expected_sha256 = compute_prompt_sha256_hex(&self.assembled_cli_prompt);
        if self.dispatched_prompt_sha256 != expected_sha256 {
            return Err(OperationsError::Bounds(
                "edge_prompt_receipt dispatched_prompt_sha256 mismatch",
            ));
        }
        if self.structured_handoff_packet.write_files.len() > 256
            || self.structured_handoff_packet.acceptance_criteria.len() > 32
            || self.structured_handoff_packet.rejection_feedback.len() > 64
            || self.structured_handoff_packet.context_pack_ids.len() > 64
        {
            return Err(OperationsError::Bounds(
                "edge_prompt_receipt structured_handoff_packet bounds",
            ));
        }
        Ok(())
    }
}

/// Complete convergence projection returned by `GET .../convergence`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunConvergenceProjection {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub convergence_loop: Option<DagRunConvergenceLoopSpec>,
    pub rounds: Vec<DagRunConvergenceRoundRecord>,
    pub prompt_receipts: Vec<DagRunEdgePromptReceiptRecord>,
}

impl OperationsCatalog {
    /// Persist a DAG run's bounded convergence loop specification idempotently.
    ///
    /// # Errors
    /// Rejects unknown/foreign runs, out-of-range specs, or conflicting rewrites.
    pub fn record_dag_run_convergence_spec(
        &mut self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        spec: DagRunConvergenceLoopSpec,
        recorded_at_ms: i64,
    ) -> Result<DagRunConvergenceLoopSpec, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        let validated =
            DagRunConvergenceLoopSpec::try_new(spec.max_rounds, spec.require_reviewer_gate)?;
        check_timestamp_non_negative(recorded_at_ms, "dag_run convergence spec recorded_at_ms")?;

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let _run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        if let Some(existing) = load_spec_in_tx(&tx, workspace_id, dag_run_id)? {
            if existing == validated {
                tx.commit().map_err(OperationsError::from)?;
                return Ok(existing);
            }
            return Err(OperationsError::Conflict("dag_run convergence spec already set").into());
        }
        tx.execute(
            INSERT_DAG_CONVERGENCE_SPEC_SQL,
            params![
                dag_run_id.as_bytes(),
                workspace_id.into_uuid().as_bytes(),
                i64::from(validated.max_rounds),
                i64::from(validated.require_reviewer_gate),
                recorded_at_ms,
            ],
        )
        .map_err(OperationsError::from)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(validated)
    }

    /// Append one validated convergence round record with strictly monotone `round_ordinal`.
    ///
    /// # Errors
    /// Rejects unknown/foreign runs, fast-fail contradictions, non-monotone rounds, or conflicts.
    pub fn record_dag_run_convergence_round(
        &mut self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        record: DagRunConvergenceRoundRecord,
        recorded_at_ms: i64,
    ) -> Result<DagRunConvergenceRoundRecord, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        record.validate()?;
        check_timestamp_non_negative(recorded_at_ms, "dag_run convergence round recorded_at_ms")?;

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let _run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        let max_existing: i64 = tx
            .query_row(
                SELECT_MAX_DAG_CONVERGENCE_ROUND_ORDINAL_SQL,
                params![dag_run_id.as_bytes()],
                |row| row.get(0),
            )
            .map_err(OperationsError::from)?;
        let next_ordinal = i64::from(record.round_ordinal);
        if next_ordinal <= max_existing {
            return Err(OperationsError::Conflict(
                "dag_run convergence round_ordinal must be strictly increasing",
            )
            .into());
        }
        tx.execute(
            INSERT_DAG_CONVERGENCE_ROUND_SQL,
            params![
                dag_run_id.as_bytes(),
                next_ordinal,
                workspace_id.into_uuid().as_bytes(),
                i64::from(record.worker_attempt),
                record.reviewer_verdict.map(DagRunReviewerVerdict::as_str),
                record.verifier_outcome.map(DagRunVerifierOutcome::as_str),
                record
                    .circuit_tripped_kind
                    .map(DagRunCircuitTrippedKind::as_str),
                record.candidate_tree_blake3_hex.as_deref(),
                record.diff_digest_hex.as_deref(),
                i64::from(record.verifier_skipped),
                record.rejection_summary.as_deref(),
                recorded_at_ms,
            ],
        )
        .map_err(OperationsError::from)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(record)
    }

    /// Persist one immutable `#seq` edge prompt lineage receipt.
    ///
    /// # Errors
    /// Rejects unknown/foreign runs, SHA-256 mismatch, bounds violations, or conflicting `#seq` overwrites.
    pub fn record_dag_run_edge_prompt_receipt(
        &mut self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        receipt: DagRunEdgePromptReceiptRecord,
        recorded_at_ms: i64,
    ) -> Result<DagRunEdgePromptReceiptRecord, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        receipt.validate()?;
        check_timestamp_non_negative(recorded_at_ms, "dag_run prompt receipt recorded_at_ms")?;

        let packet_json = serde_json::to_string(&receipt.structured_handoff_packet)
            .map_err(|_| OperationsError::Bounds("dag_run structured handoff packet serialize"))?;
        if packet_json.len() > 65_536 {
            return Err(OperationsError::Bounds("dag_run structured handoff packet bytes").into());
        }

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let _run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        if let Some(existing) =
            load_prompt_receipt_by_seq_in_tx(&tx, workspace_id, dag_run_id, receipt.event_seq)?
        {
            if existing == receipt {
                tx.commit().map_err(OperationsError::from)?;
                return Ok(existing);
            }
            return Err(OperationsError::Conflict(
                "dag_run edge prompt receipt is immutable for event_seq",
            )
            .into());
        }
        tx.execute(
            INSERT_DAG_EDGE_PROMPT_RECEIPT_SQL,
            params![
                dag_run_id.as_bytes(),
                crate::catalog::signed(receipt.event_seq)?,
                workspace_id.into_uuid().as_bytes(),
                receipt.from_node_id.as_str(),
                receipt.to_node_id.as_str(),
                receipt.sender_turn_summary.as_str(),
                packet_json.as_str(),
                receipt.assembled_cli_prompt.as_str(),
                receipt.dispatched_prompt_sha256.as_str(),
                i64::from(receipt.round_ordinal),
                i64::from(receipt.attempt_ordinal),
                recorded_at_ms,
            ],
        )
        .map_err(OperationsError::from)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(receipt)
    }

    /// Load workspace-scoped convergence spec, ordered round records, and `#seq` prompt receipts.
    ///
    /// # Errors
    /// Fails closed with [`DagRunError::NotFound`] if the run does not exist in `workspace_id`.
    pub fn load_dag_run_convergence_projection(
        &mut self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<DagRunConvergenceProjection, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(OperationsError::from)?;
        let _run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        let convergence_loop = load_spec_in_tx(&tx, workspace_id, dag_run_id)?;
        let rounds = load_rounds_in_tx(&tx, workspace_id, dag_run_id)?;
        let prompt_receipts = load_prompt_receipts_in_tx(&tx, workspace_id, dag_run_id)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(DagRunConvergenceProjection {
            workspace_id,
            dag_run_id,
            convergence_loop,
            rounds,
            prompt_receipts,
        })
    }

    /// Load one workspace-scoped immutable `#seq` edge prompt receipt.
    ///
    /// # Errors
    /// Fails closed with [`DagRunError::NotFound`] on missing/foreign run or absent `event_seq`.
    pub fn load_dag_run_edge_prompt_receipt(
        &mut self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        event_seq: u64,
    ) -> Result<DagRunEdgePromptReceiptRecord, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        if event_seq == 0 {
            return Err(DagRunError::NotFound("dag_run edge prompt receipt"));
        }

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(OperationsError::from)?;
        let _run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        let receipt = load_prompt_receipt_by_seq_in_tx(&tx, workspace_id, dag_run_id, event_seq)?
            .ok_or(DagRunError::NotFound("dag_run edge prompt receipt"))?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(receipt)
    }
}

fn load_spec_in_tx(
    tx: &crate::pg_db::Transaction<'_>,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<Option<DagRunConvergenceLoopSpec>, OperationsError> {
    let row = tx
        .query_row(
            SELECT_DAG_CONVERGENCE_SPEC_SQL,
            params![workspace_id.into_uuid().as_bytes(), dag_run_id.as_bytes()],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?;
    let Some((max_rounds_raw, require_gate_raw)) = row else {
        return Ok(None);
    };
    let max_rounds = u32::try_from(max_rounds_raw)
        .map_err(|_| OperationsError::Corrupt("dag_run convergence max_rounds"))?;
    let require_reviewer_gate = match require_gate_raw {
        0 => false,
        1 => true,
        _ => return Err(OperationsError::Corrupt("dag_run require_reviewer_gate")),
    };
    Ok(Some(DagRunConvergenceLoopSpec::try_new(
        max_rounds,
        require_reviewer_gate,
    )?))
}

fn load_rounds_in_tx(
    tx: &crate::pg_db::Transaction<'_>,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<Vec<DagRunConvergenceRoundRecord>, OperationsError> {
    let mut stmt = tx.prepare(SELECT_DAG_CONVERGENCE_ROUNDS_SQL)?;
    let rows = stmt.query_map(
        params![
            workspace_id.into_uuid().as_bytes(),
            dag_run_id.as_bytes(),
            i64::try_from(MAX_CONVERGENCE_ROUNDS_STORED).unwrap_or(64),
        ],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, i64>(7)?,
                row.get::<_, Option<String>>(8)?,
            ))
        },
    )?;
    let mut records = Vec::new();
    for item in rows {
        let (
            round_raw,
            attempt_raw,
            rev_raw,
            ver_raw,
            circuit_raw,
            tree_hex,
            diff_hex,
            skipped_raw,
            rejection_summary,
        ) = item?;
        let record = DagRunConvergenceRoundRecord {
            round_ordinal: u32::try_from(round_raw)
                .map_err(|_| OperationsError::Corrupt("dag_run round_ordinal"))?,
            worker_attempt: u32::try_from(attempt_raw)
                .map_err(|_| OperationsError::Corrupt("dag_run worker_attempt"))?,
            reviewer_verdict: rev_raw
                .as_deref()
                .map(DagRunReviewerVerdict::parse)
                .transpose()?,
            verifier_outcome: ver_raw
                .as_deref()
                .map(DagRunVerifierOutcome::parse)
                .transpose()?,
            circuit_tripped_kind: circuit_raw
                .as_deref()
                .map(DagRunCircuitTrippedKind::parse)
                .transpose()?,
            candidate_tree_blake3_hex: tree_hex,
            diff_digest_hex: diff_hex,
            verifier_skipped: match skipped_raw {
                0 => false,
                1 => true,
                _ => return Err(OperationsError::Corrupt("dag_run verifier_skipped")),
            },
            rejection_summary,
        };
        record.validate()?;
        records.push(record);
    }
    Ok(records)
}

fn load_prompt_receipts_in_tx(
    tx: &crate::pg_db::Transaction<'_>,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<Vec<DagRunEdgePromptReceiptRecord>, OperationsError> {
    let mut stmt = tx.prepare(SELECT_DAG_EDGE_PROMPT_RECEIPTS_SQL)?;
    let rows = stmt.query_map(
        params![
            workspace_id.into_uuid().as_bytes(),
            dag_run_id.as_bytes(),
            i64::try_from(MAX_EDGE_PROMPT_RECEIPTS_STORED).unwrap_or(256),
        ],
        decode_prompt_receipt_row,
    )?;
    let mut receipts = Vec::new();
    for item in rows {
        let record = decode_prompt_receipt_tuple(item?)?;
        receipts.push(record);
    }
    Ok(receipts)
}

fn load_prompt_receipt_by_seq_in_tx(
    tx: &crate::pg_db::Transaction<'_>,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    event_seq: u64,
) -> Result<Option<DagRunEdgePromptReceiptRecord>, OperationsError> {
    let raw = tx
        .query_row(
            SELECT_DAG_EDGE_PROMPT_RECEIPT_BY_SEQ_SQL,
            params![
                workspace_id.into_uuid().as_bytes(),
                dag_run_id.as_bytes(),
                crate::catalog::signed(event_seq)?,
            ],
            decode_prompt_receipt_row,
        )
        .optional()?;
    raw.map(decode_prompt_receipt_tuple).transpose()
}

type PromptReceiptRawRow = (
    i64,
    String,
    String,
    String,
    String,
    String,
    String,
    i64,
    i64,
);

fn decode_prompt_receipt_row(
    row: &crate::pg_db::Row<'_>,
) -> Result<PromptReceiptRawRow, crate::pg_db::Error> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
    ))
}

fn decode_prompt_receipt_tuple(
    raw: PromptReceiptRawRow,
) -> Result<DagRunEdgePromptReceiptRecord, OperationsError> {
    let (
        seq_raw,
        from_node_id,
        to_node_id,
        sender_turn_summary,
        packet_json,
        assembled_cli_prompt,
        dispatched_prompt_sha256,
        round_raw,
        attempt_raw,
    ) = raw;
    let structured_handoff_packet: DagRunStructuredHandoffPacket =
        serde_json::from_str(&packet_json)
            .map_err(|_| OperationsError::Corrupt("dag_run structured_handoff_packet json"))?;
    let record = DagRunEdgePromptReceiptRecord {
        event_seq: u64::try_from(seq_raw)
            .map_err(|_| OperationsError::Corrupt("dag_run receipt event_seq"))?,
        from_node_id,
        to_node_id,
        sender_turn_summary,
        structured_handoff_packet,
        assembled_cli_prompt,
        dispatched_prompt_sha256,
        round_ordinal: u32::try_from(round_raw)
            .map_err(|_| OperationsError::Corrupt("dag_run receipt round_ordinal"))?,
        attempt_ordinal: u32::try_from(attempt_raw)
            .map_err(|_| OperationsError::Corrupt("dag_run receipt attempt_ordinal"))?,
    };
    record.validate()?;
    Ok(record)
}

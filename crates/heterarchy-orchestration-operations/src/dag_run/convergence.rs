//! DAG-run convergence, settlement gating, and abort transitions.

use forge_domain::WorkspaceId;
use uuid::Uuid;

use super::codecs::{load_members_by_run, require_run_by_id};
use super::members_and_turns::count_working_members;
use super::sql::{
    QUIESCE_DAG_RUN_WAKE_QUEUED_MEMBERS_SQL, UPDATE_DAG_RUN_ABORTED_SQL,
    UPDATE_DAG_RUN_CANDIDATE_READY_SQL, UPDATE_DAG_RUN_CONVERGING_SQL,
    UPDATE_DAG_RUN_MEMBER_KILL_SQL, UPDATE_DAG_RUN_SETTLED_SQL,
};
use super::types::{
    DagRunMemberState, DagRunRecord, DagRunRoleKind, DagRunState, RecordDagRunConvergenceCommand,
    SettleDagRunCommand,
};
use super::{
    DagRunError, check_timestamp_non_negative, validate_non_nil_uuid, validate_non_zero_digest,
    validate_workspace_id,
};
use crate::pg_db::{Transaction, TransactionBehavior, params};
use crate::{OperationsCatalog, OperationsError};

impl OperationsCatalog {
    /// Transition an `Active` DAG run to `Converging`.
    ///
    /// # Errors
    /// Rejects non-`Active` runs or storage failures.
    pub fn mark_dag_run_converging(
        &mut self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        observed_at_ms: i64,
    ) -> Result<DagRunRecord, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        check_timestamp_non_negative(observed_at_ms, "dag_run observed_at_ms")?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        if observed_at_ms < run.created_at_ms {
            return Err(
                OperationsError::Bounds("dag_run observed_at_ms precedes run creation").into(),
            );
        }
        if run.state != DagRunState::Active {
            return Err(DagRunError::InvalidStateTransition(
                "only Active DAG run can transition to Converging",
            ));
        }
        let changed = tx
            .execute(
                UPDATE_DAG_RUN_CONVERGING_SQL,
                params![
                    workspace_id.into_uuid().as_bytes(),
                    dag_run_id.as_bytes(),
                    observed_at_ms,
                    crate::catalog::signed(run.revision)?,
                ],
            )
            .map_err(OperationsError::from)?;
        if changed != 1 {
            return Err(DagRunError::InvalidStateTransition(
                "dag_run converging CAS mismatch",
            ));
        }
        let updated = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(updated)
    }

    /// Record a converged candidate commit/tree/diff digest on a DAG run and transition it to `CandidateReady`.
    ///
    /// # Errors
    /// Rejects terminal (`Settled`/`Aborted`) runs, zero digests, or storage failures.
    pub fn record_dag_run_convergence_candidate(
        &mut self,
        command: &RecordDagRunConvergenceCommand,
    ) -> Result<DagRunRecord, DagRunError> {
        validate_workspace_id(command.workspace_id)?;
        validate_non_nil_uuid(command.dag_run_id, "dag_run_id")?;
        validate_non_zero_digest(
            command.converged_tree_blake3,
            "dag_run converged_tree_blake3",
        )?;
        validate_non_zero_digest(
            command.converged_diff_digest,
            "dag_run converged_diff_digest",
        )?;
        check_timestamp_non_negative(command.recorded_at_ms, "dag_run recorded_at_ms")?;

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if command.recorded_at_ms < run.created_at_ms {
            return Err(
                OperationsError::Bounds("dag_run recorded_at_ms precedes run creation").into(),
            );
        }
        if run.state.is_terminal() {
            return Err(DagRunError::InvalidStateTransition(
                "cannot record convergence candidate on terminal DAG run",
            ));
        }
        let changed = tx
            .execute(
                UPDATE_DAG_RUN_CANDIDATE_READY_SQL,
                params![
                    command.workspace_id.into_uuid().as_bytes(),
                    command.dag_run_id.as_bytes(),
                    command.converged_commit_oid.as_str(),
                    command.converged_tree_blake3.as_slice(),
                    command.converged_diff_digest.as_slice(),
                    command.recorded_at_ms,
                    crate::catalog::signed(run.revision)?,
                ],
            )
            .map_err(OperationsError::from)?;
        if changed != 1 {
            return Err(DagRunError::InvalidStateTransition(
                "dag_run convergence candidate CAS mismatch",
            ));
        }
        if run.total_turns_used >= run.max_total_turns
            && count_working_members(&tx, command.dag_run_id)? == 0
        {
            tx.execute(
                QUIESCE_DAG_RUN_WAKE_QUEUED_MEMBERS_SQL,
                params![command.dag_run_id.as_bytes(), command.recorded_at_ms],
            )
            .map_err(OperationsError::from)?;
        }
        let updated = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(updated)
    }

    /// Abort a non-terminal DAG run and cascade-kill all active members.
    ///
    /// # Errors
    /// Rejects `Settled` runs or storage failures.
    pub fn abort_dag_run(
        &mut self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        observed_at_ms: i64,
    ) -> Result<DagRunRecord, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        check_timestamp_non_negative(observed_at_ms, "dag_run observed_at_ms")?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        if run.state == DagRunState::Settled {
            return Err(DagRunError::InvalidStateTransition(
                "cannot abort an already Settled DAG run",
            ));
        }
        if run.state == DagRunState::Aborted {
            tx.commit().map_err(OperationsError::from)?;
            return Ok(run);
        }
        if observed_at_ms < run.created_at_ms {
            return Err(
                OperationsError::Bounds("dag_run observed_at_ms precedes run creation").into(),
            );
        }
        let aborted = abort_run_in_tx(&tx, &run, observed_at_ms)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(aborted)
    }

    /// Settle a DAG run after verifying the adversarial verifier quorum gate
    /// and matching `converged_diff_digest`.
    ///
    /// # Errors
    /// Fails closed with [`DagRunError::VerdictDiffDigestMismatch`], [`DagRunError::ReviewNotAccepted`],
    /// [`DagRunError::SybilLineageViolation`], or [`DagRunError::InvalidStateTransition`].
    pub fn settle_dag_run(
        &mut self,
        command: SettleDagRunCommand,
    ) -> Result<DagRunRecord, DagRunError> {
        validate_non_nil_uuid(command.request_id, "dag_run settlement request_id")?;
        validate_workspace_id(command.workspace_id)?;
        validate_non_nil_uuid(command.dag_run_id, "dag_run_id")?;
        check_timestamp_non_negative(command.settled_at_ms, "dag_run settled_at_ms")?;

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if run.state == DagRunState::Settled {
            if run.settlement_request_id == Some(command.request_id) {
                let mut replayed = run;
                replayed.replayed = true;
                tx.commit().map_err(OperationsError::from)?;
                return Ok(replayed);
            }
            return Err(OperationsError::Conflict(
                "dag_run already settled under another request_id",
            )
            .into());
        }
        if run.state != DagRunState::CandidateReady {
            return Err(DagRunError::InvalidStateTransition(
                "only CandidateReady DAG run can settle",
            ));
        }
        if command.settled_at_ms < run.created_at_ms {
            return Err(
                OperationsError::Bounds("dag_run settled_at_ms precedes run creation").into(),
            );
        }
        if count_working_members(&tx, command.dag_run_id)? > 0 {
            return Err(DagRunError::InvalidStateTransition(
                "cannot settle DAG run while members are still WORKING",
            ));
        }
        if !is_readonly_coordinator_only_baseline_settlement(&tx, &run)? {
            let _gate = super::verifier_panel::verify_dag_run_convergence_gate_in_tx(&tx, &run)?;
        }
        super::acceptance::ensure_acceptance_criteria_met(&tx, &run)?;
        tx.execute(
            QUIESCE_DAG_RUN_WAKE_QUEUED_MEMBERS_SQL,
            params![command.dag_run_id.as_bytes(), command.settled_at_ms],
        )
        .map_err(OperationsError::from)?;
        let changed = tx
            .execute(
                UPDATE_DAG_RUN_SETTLED_SQL,
                params![
                    command.workspace_id.into_uuid().as_bytes(),
                    command.dag_run_id.as_bytes(),
                    command.request_id.as_bytes(),
                    command.settled_at_ms,
                    crate::catalog::signed(run.revision)?,
                ],
            )
            .map_err(OperationsError::from)?;
        if changed != 1 {
            return Err(DagRunError::InvalidStateTransition(
                "settle_dag_run CAS mismatch",
            ));
        }
        let settled = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(settled)
    }
}

pub(super) fn abort_run_in_tx(
    tx: &Transaction<'_>,
    run: &DagRunRecord,
    observed_at_ms: i64,
) -> Result<DagRunRecord, DagRunError> {
    let changed = tx
        .execute(
            UPDATE_DAG_RUN_ABORTED_SQL,
            params![
                run.workspace_id.into_uuid().as_bytes(),
                run.dag_run_id.as_bytes(),
                observed_at_ms,
                crate::catalog::signed(run.revision)?,
            ],
        )
        .map_err(OperationsError::from)?;
    if changed != 1 {
        return Err(DagRunError::InvalidStateTransition(
            "abort_dag_run CAS mismatch",
        ));
    }
    let members = load_members_by_run(tx, run.dag_run_id)?;
    for member in members {
        if member.member_state != DagRunMemberState::Killed {
            tx.execute(
                UPDATE_DAG_RUN_MEMBER_KILL_SQL,
                params![
                    run.dag_run_id.as_bytes(),
                    member.member_id.as_bytes(),
                    observed_at_ms,
                ],
            )
            .map_err(OperationsError::from)?;
        }
    }
    require_run_by_id(tx, run.workspace_id, run.dag_run_id)
}

fn is_readonly_coordinator_only_baseline_settlement(
    tx: &Transaction<'_>,
    run: &DagRunRecord,
) -> Result<bool, DagRunError> {
    if run.converged_commit_oid.as_ref() != Some(&run.baseline_commit_oid)
        || run.converged_tree_blake3 != Some(run.baseline_tree_blake3)
    {
        return Ok(false);
    }
    let members = load_members_by_run(tx, run.dag_run_id)?;
    Ok(!members.is_empty()
        && members.iter().all(|member| {
            matches!(
                member.role_kind(),
                DagRunRoleKind::Coordinator
                    | DagRunRoleKind::Monitor
                    | DagRunRoleKind::Researcher
                    | DagRunRoleKind::Reviewer
                    | DagRunRoleKind::Synthesizer
            )
        }))
}

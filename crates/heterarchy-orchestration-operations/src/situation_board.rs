//! Read-only single-snapshot Situation Board projection for a Workspace.
//!
//! Combines Workspace DAG runs with linked ACTIVE Organization missions, owner
//! decisions, and governance procedures in one catalog read transaction with
//! zero schema changes and bounded active/terminal caps.

mod dag_runs;
mod governance;
mod missions;

use forge_domain::{TimestampMillis, WorkspaceId};
use uuid::Uuid;

use crate::dag_run::DagRunState;
use crate::organization::governance::{
    MotionKind, MotionOutcome, MotionState, MotionVoidReason, OrchestratorDecisionCause,
    OrchestratorDecisionKind, OrchestratorMotionOutcome, OrchestratorNotSelectedReason,
    OrchestratorResolution, OrchestratorVoidReason, OwnerDecisionKind, OwnerDecisionState,
    OwnerResolution, RecallPhase, RecallVoidCause, ReplacementCauseKind,
    SelectionNotSelectedReason, SelectionOutcome, SelectionPhase, SelectionState,
    SelectionVoidReason,
};
use crate::organization::mission::{
    MissionCloseReason, MissionDispositionKind, MissionHoldReason, MissionPlanState, MissionState,
};
use crate::organization::{OrganizationId, OrganizationRecord};
use crate::{OperationsCatalog, OperationsError};

/// Maximum active/non-terminal subjects admitted into one Situation Board read.
pub const MAX_SITUATION_BOARD_ACTIVE_ITEMS: usize = 256;
/// Maximum recent terminal DAG runs (`SETTLED`/`ABORTED`) per read.
pub const RECENT_TERMINAL_DAG_RUNS_LIMIT: usize = 20;
/// Maximum recent closed missions per read.
pub const RECENT_CLOSED_MISSIONS_LIMIT: usize = 15;
/// Maximum recent closed owner decisions (per scope: team and orchestrator) per read.
pub const RECENT_CLOSED_DECISIONS_LIMIT: usize = 15;
/// Maximum recent closed governance procedures (per table) per read.
pub const RECENT_CLOSED_PROCEDURES_LIMIT: usize = 10;

const ACTIVE_BOUNDS_LABEL: &str = "situation board active items";

/// Single-snapshot catalog projection of a Workspace's Situation Board.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceSituationBoardRead {
    pub workspace_id: WorkspaceId,
    pub organization: Option<OrganizationRecord>,
    pub generated_at_ms: i64,
    pub active_catalog_count: usize,
    pub dag_runs: Vec<SituationBoardDagRunRead>,
    pub missions: Vec<SituationBoardMissionRead>,
    pub team_owner_decisions: Vec<SituationBoardTeamOwnerDecisionRead>,
    pub orchestrator_decisions: Vec<SituationBoardOrchestratorDecisionRead>,
    pub team_motions: Vec<SituationBoardTeamMotionRead>,
    pub successor_selections: Vec<SituationBoardSuccessorSelectionRead>,
    pub orchestrator_motions: Vec<SituationBoardOrchestratorMotionRead>,
    pub orchestrator_selections: Vec<SituationBoardOrchestratorSelectionRead>,
    pub pending_orchestrator_replacements: Vec<SituationBoardOrchestratorReplacementRead>,
}

/// One Workspace DAG run projected for the Situation Board.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SituationBoardDagRunRead {
    pub dag_run_id: Uuid,
    pub title: String,
    pub state: DagRunState,
    pub converged_commit_oid: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub last_activity_at_ms: i64,
    pub working_count: u64,
    pub suspended_quota_count: u64,
    pub waiting_count: u64,
    pub wake_queued_count: u64,
    pub staffed_organization_id: Option<Uuid>,
    pub team_id: Option<Uuid>,
    pub team_name: Option<String>,
}

/// One linked ACTIVE Organization Mission projected for the Situation Board.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SituationBoardMissionRead {
    pub mission_id: Uuid,
    pub team_id: Uuid,
    pub team_name: String,
    pub purpose: String,
    pub state: MissionState,
    pub close_reason: Option<MissionCloseReason>,
    pub created_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub last_activity_at_ms: i64,
    pub plan_state: Option<MissionPlanState>,
    pub t1_submission_cutoff_ms: Option<i64>,
    pub t2_checkpoint_ms: Option<i64>,
    pub latest_disposition_kind: Option<MissionDispositionKind>,
    pub latest_hold_reason: Option<MissionHoldReason>,
}

/// One linked ACTIVE Organization Team owner decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SituationBoardTeamOwnerDecisionRead {
    pub decision_id: Uuid,
    pub team_id: Uuid,
    pub team_name: String,
    pub kind: OwnerDecisionKind,
    pub state: OwnerDecisionState,
    pub resolution: Option<OwnerResolution>,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
}

/// One linked ACTIVE Organization Orchestrator owner decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SituationBoardOrchestratorDecisionRead {
    pub decision_id: Uuid,
    pub kind: OrchestratorDecisionKind,
    pub cause: OrchestratorDecisionCause,
    pub state: OwnerDecisionState,
    pub resolution: Option<OrchestratorResolution>,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
}

/// One linked ACTIVE Organization Team motion (recall or legacy election).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SituationBoardTeamMotionRead {
    pub motion_id: Uuid,
    pub team_id: Uuid,
    pub team_name: String,
    pub kind: MotionKind,
    pub state: MotionState,
    pub outcome: Option<MotionOutcome>,
    pub void_reason: Option<MotionVoidReason>,
    pub opened_at_ms: i64,
    pub deadline_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub proceeding_phase: Option<RecallPhase>,
    pub opinions_deadline_ms: Option<i64>,
    pub ballots_deadline_ms: Option<i64>,
    pub proceeding_void_cause: Option<RecallVoidCause>,
    pub last_activity_at_ms: i64,
}

/// One linked ACTIVE Organization Team successor selection round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SituationBoardSuccessorSelectionRead {
    pub selection_id: Uuid,
    pub team_id: Uuid,
    pub team_name: String,
    pub round: u64,
    pub state: SelectionState,
    pub phase: SelectionPhase,
    pub outcome: Option<SelectionOutcome>,
    pub not_selected_reason: Option<SelectionNotSelectedReason>,
    pub void_reason: Option<SelectionVoidReason>,
    pub opened_at_ms: i64,
    pub statements_deadline_ms: i64,
    pub verification_deadline_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub last_activity_at_ms: i64,
}

/// One linked ACTIVE Organization Orchestrator vote motion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SituationBoardOrchestratorMotionRead {
    pub motion_id: Uuid,
    pub state: MotionState,
    pub outcome: Option<OrchestratorMotionOutcome>,
    pub void_reason: Option<OrchestratorVoidReason>,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub proceeding_phase: Option<RecallPhase>,
    pub opinions_deadline_ms: Option<i64>,
    pub ballots_deadline_ms: Option<i64>,
    pub proceeding_void_cause: Option<RecallVoidCause>,
    pub last_activity_at_ms: i64,
}

/// One linked ACTIVE Organization Orchestrator selection round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SituationBoardOrchestratorSelectionRead {
    pub selection_id: Uuid,
    pub round: u64,
    pub state: SelectionState,
    pub phase: SelectionPhase,
    pub outcome: Option<SelectionOutcome>,
    pub not_selected_reason: Option<OrchestratorNotSelectedReason>,
    pub void_reason: Option<OrchestratorVoidReason>,
    pub opened_at_ms: i64,
    pub statements_deadline_ms: i64,
    pub verification_deadline_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub last_activity_at_ms: i64,
}

/// One unshadowed PENDING Orchestrator replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SituationBoardOrchestratorReplacementRead {
    pub replacement_id: Uuid,
    pub cause_kind: ReplacementCauseKind,
    pub opened_at_ms: i64,
    pub last_activity_at_ms: i64,
}

pub(super) fn decode_uuid(raw: Vec<u8>) -> Result<Uuid, OperationsError> {
    Ok(Uuid::from_bytes(crate::wire::id(raw)?))
}

pub(super) fn optional_uuid(raw: Option<Vec<u8>>) -> Result<Option<Uuid>, OperationsError> {
    raw.map(decode_uuid).transpose()
}

pub(super) fn non_negative_ts(value: i64, label: &'static str) -> Result<i64, OperationsError> {
    if value < 0 {
        return Err(OperationsError::Corrupt(label));
    }
    Ok(value)
}

pub(super) fn optional_non_negative_ts(
    value: Option<i64>,
    label: &'static str,
) -> Result<Option<i64>, OperationsError> {
    value.map(|v| non_negative_ts(v, label)).transpose()
}

pub(super) fn non_negative_count(value: i64, label: &'static str) -> Result<u64, OperationsError> {
    u64::try_from(value).map_err(|_| OperationsError::Corrupt(label))
}

pub(super) fn require_non_empty(
    value: String,
    label: &'static str,
) -> Result<String, OperationsError> {
    if value.trim().is_empty() {
        return Err(OperationsError::Corrupt(label));
    }
    Ok(value)
}

pub(super) fn query_limit(count: usize) -> Result<i64, OperationsError> {
    i64::try_from(count).map_err(|_| OperationsError::Bounds(ACTIVE_BOUNDS_LABEL))
}

pub(super) fn max_activity(started_at_ms: i64, timestamps: &[Option<i64>]) -> i64 {
    let mut latest = started_at_ms;
    for ts in timestamps.iter().flatten() {
        if *ts > latest {
            latest = *ts;
        }
    }
    latest
}

fn account_active(active_count: &mut usize, added: usize) -> Result<(), OperationsError> {
    *active_count = active_count.saturating_add(added);
    if *active_count > MAX_SITUATION_BOARD_ACTIVE_ITEMS {
        return Err(OperationsError::Bounds(ACTIVE_BOUNDS_LABEL));
    }
    Ok(())
}

impl OperationsCatalog {
    /// Read a Workspace's Situation Board subjects inside one read snapshot.
    ///
    /// # Errors
    /// Fails closed with [`OperationsError::Bounds`] when active catalog items
    /// exceed [`MAX_SITUATION_BOARD_ACTIVE_ITEMS`], [`OperationsError::Corrupt`]
    /// on invalid stored rows, or [`OperationsError::Database`] on storage
    /// errors.
    pub fn read_workspace_situation_board(
        &self,
        workspace_id: WorkspaceId,
        now_ms: TimestampMillis,
    ) -> Result<WorkspaceSituationBoardRead, OperationsError> {
        let active_limit = query_limit(MAX_SITUATION_BOARD_ACTIVE_ITEMS.saturating_add(1))?;
        let transaction = self.connection.unchecked_transaction()?;
        transaction.execute_raw(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
            [],
        )?;
        let organization =
            crate::organization::load_active_workspace_organization(&transaction, workspace_id)?;
        let mut active_count = 0_usize;

        let (active_dag_runs, mut dag_runs) =
            dag_runs::load(&transaction, workspace_id, active_limit)?;
        account_active(&mut active_count, active_dag_runs)?;

        let mut missions = Vec::new();
        let mut team_owner_decisions = Vec::new();
        let mut orchestrator_decisions = Vec::new();
        let mut team_motions = Vec::new();
        let mut successor_selections = Vec::new();
        let mut orchestrator_motions = Vec::new();
        let mut orchestrator_selections = Vec::new();
        let mut pending_orchestrator_replacements = Vec::new();

        if let Some(org) = &organization {
            let org_id: OrganizationId = org.organization_id();
            let (open_missions, loaded_missions) =
                missions::load(&transaction, org_id, active_limit)?;
            account_active(&mut active_count, open_missions)?;
            missions = loaded_missions;

            let gov = governance::load(&transaction, org_id, active_limit, &mut active_count)?;
            team_owner_decisions = gov.team_owner_decisions;
            orchestrator_decisions = gov.orchestrator_decisions;
            team_motions = gov.team_motions;
            successor_selections = gov.successor_selections;
            orchestrator_motions = gov.orchestrator_motions;
            orchestrator_selections = gov.orchestrator_selections;
            pending_orchestrator_replacements = gov.pending_orchestrator_replacements;
        }

        transaction.commit().map_err(OperationsError::Database)?;
        dag_runs.shrink_to_fit();
        Ok(WorkspaceSituationBoardRead {
            workspace_id,
            organization,
            generated_at_ms: now_ms.get(),
            active_catalog_count: active_count,
            dag_runs,
            missions,
            team_owner_decisions,
            orchestrator_decisions,
            team_motions,
            successor_selections,
            orchestrator_motions,
            orchestrator_selections,
            pending_orchestrator_replacements,
        })
    }
}

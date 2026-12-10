//! The replacement and its selection rounds. A round freezes every ACTIVE
//! leader at open (eligibility, qualification on its own work in its own
//! Team, the role fixed by an earlier round of the same replacement);
//! statement turns go to the eligible, qualified leaders without a fixed
//! role. When the statements end, the verifier is chosen from the pool of
//! eligible leaders who do not stand (not qualified, a recorded decline,
//! or a role fixed earlier) by the slice 4 ordering among those with
//! standing; with standing candidates and no such verifier the owner
//! appoints. The verifier judges each standing statement; the accepted
//! candidates are ranked by merit and seated in rank order, dropping a
//! candidate that is no longer a valid option. A round nobody's turn ran
//! for is VOIDED `NOT_RUN`; three failed rounds since the replacement
//! opened or the owner's last RETRY stall it to the owner; with no
//! possible candidate it stalls at once.

use heterarchy_orchestration_policy::organization_governance::recall::not_run_retry_after_ms;
use heterarchy_orchestration_policy::organization_governance::succession::{
    FAILED_ROUNDS_BEFORE_OWNER, REOPEN_AFTER_MS, SuccessorCandidate, SuccessorDisqualification,
    SuccessorPhase, SuccessorWork, VerifierCandidate, choose_pool_verifier, successor_rank_tiers,
};
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, params};
use crate::{OperationsError, WorkspaceParticipationId};

use super::super::super::mission::{decode_participation, decode_profile, decode_uuid};
use super::super::super::types::{OrganizationError, OrganizationId};
use super::super::super::{invariant, time};
use super::super::projection::count;
use super::super::recall::proceedings::non_answer;
use super::super::succession::decide::{counted_statement, judged};
use super::super::succession::turns::{
    NewTurn, cancel_waiting, insert_turn, latest, next_attempt, release_settled_at,
};
use super::super::succession::work::standing;
use super::super::succession::{
    DisqualifiedReason, PendingTurn, SelectionOutcome, SelectionPhase, StatementState,
    SuccessorPlan, TurnScope, TurnState, TurnSubjectKind,
};
use super::super::types::MotionParticipant;
use super::decisions::{self, NewDecision};
use super::seat::{self, Leader, Seat};
use super::seating::{self, ClosedBy, Successor};
use super::signals::anything_open;
use super::types::{
    Candidacy, FixedRole, MemberEligibility, MemberResult, OrchestratorDecided,
    OrchestratorDecisionCause, OrchestratorDecisionKind, OrchestratorNotSelectedReason,
    OrchestratorOpened, OrchestratorSeated, OrchestratorSubjectKind, OrchestratorVoidReason,
    ReplacementCauseKind, VerifierPool, optional_label,
};

const LABEL: &str = "organization orchestrator selection";

const INSERT_REPLACEMENT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_replacements(replacement_id,organization_id,seat_revision,state,cause_kind,cause_id,opened_at_ms) VALUES(?1,?2,?3,'PENDING',?4,?5,?6)",
)
.as_str();
const KEEP_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_replacements SET state='KEPT',closed_by_kind='OWNER_DECISION',closed_by_id=?2,closed_at_ms=MAX(opened_at_ms,?3) WHERE replacement_id=?1 AND state='PENDING'",
)
.as_str();
const NEXT_ROUND_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COALESCE(MAX(round),0)+1 FROM ops_org_orchestrator_selections WHERE replacement_id=?1",
)
.as_str();
/// The role a leader's earlier round of the same replacement fixed.
const FIXED_ROLE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT CASE WHEN EXISTS(SELECT 1 FROM ops_org_orchestrator_selections AS s WHERE s.replacement_id=?1 AND s.verifier_participation_id=?2) THEN 'VERIFIED_EARLIER' WHEN EXISTS(SELECT 1 FROM ops_org_orchestrator_statements AS st JOIN ops_org_orchestrator_selections AS s ON s.selection_id=st.selection_id WHERE s.replacement_id=?1 AND st.participation_id=?2 AND st.state='DECLINED') THEN 'DECLINED_EARLIER' ELSE NULL END",
)
.as_str();
const INSERT_ROUND_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_selections(selection_id,organization_id,replacement_id,seat_revision,round,state,phase,opened_at_ms,statements_deadline_ms,verification_deadline_ms) VALUES(?1,?2,?3,?4,?5,'OPEN','STATEMENTS',?6,?7,?8)",
)
.as_str();
const INSERT_MEMBER_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_selection_members(selection_id,participation_id,organization_id,team_id,leadership_revision_at_open,joined_at_ms,accepted_count,high_difficulty_accepted_count,accepted_weight,assigned_weight,disqualified_reason,eligibility,fixed_role,tied,selected) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,0,0)",
)
.as_str();
const OPEN_ROUND_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.selection_id,s.replacement_id,s.seat_revision,s.phase,s.statements_deadline_ms,s.verification_deadline_ms,s.verifier_participation_id,p.agent_profile_id,(SELECT sm.team_id FROM ops_org_orchestrator_selection_members AS sm WHERE sm.selection_id=s.selection_id AND sm.participation_id=s.verifier_participation_id) FROM ops_org_orchestrator_selections AS s LEFT JOIN ops_workspace_participations AS p ON p.workspace_id=s.organization_id AND p.participation_id=s.verifier_participation_id WHERE s.organization_id=?1 AND s.state='OPEN'",
)
.as_str();
const LIVE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT phase,statements_deadline_ms,verification_deadline_ms FROM ops_org_orchestrator_selections WHERE selection_id=?1 AND state='OPEN'",
)
.as_str();
/// Members a statement turn is due for, still the ACTIVE leader they were
/// at open, without a statement, with their latest statement turn.
const STATEMENT_NEEDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT sm.participation_id,p.agent_profile_id,(SELECT g.attempt FROM ops_org_governance_turns AS g WHERE g.subject_kind='ORCHESTRATOR_STATEMENT' AND g.subject_id=sm.selection_id AND g.actor_participation_id=sm.participation_id ORDER BY g.attempt DESC LIMIT 1),(SELECT g.state FROM ops_org_governance_turns AS g WHERE g.subject_kind='ORCHESTRATOR_STATEMENT' AND g.subject_id=sm.selection_id AND g.actor_participation_id=sm.participation_id ORDER BY g.attempt DESC LIMIT 1),sm.team_id FROM ops_org_orchestrator_selection_members AS sm JOIN ops_org_team_leadership AS l ON l.organization_id=sm.organization_id AND l.team_id=sm.team_id AND l.state='ACTIVE' AND l.revision=sm.leadership_revision_at_open AND l.leader_participation_id=sm.participation_id JOIN ops_workspace_participations AS p ON p.workspace_id=sm.organization_id AND p.participation_id=sm.participation_id WHERE sm.selection_id=?1 AND sm.eligibility='ELIGIBLE' AND sm.disqualified_reason IS NULL AND sm.fixed_role IS NULL AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_statements AS st WHERE st.selection_id=sm.selection_id AND st.participation_id=sm.participation_id) ORDER BY sm.participation_id",
)
.as_str();
/// VALID statements of a COMPLETED turn without judgments, with the
/// verifier's latest turn on each.
const VERDICT_NEEDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT st.turn_id,(SELECT g.attempt FROM ops_org_governance_turns AS g WHERE g.subject_kind='ORCHESTRATOR_VERDICT' AND g.subject_id=st.turn_id AND g.actor_participation_id=?2 ORDER BY g.attempt DESC LIMIT 1),(SELECT g.state FROM ops_org_governance_turns AS g WHERE g.subject_kind='ORCHESTRATOR_VERDICT' AND g.subject_id=st.turn_id AND g.actor_participation_id=?2 ORDER BY g.attempt DESC LIMIT 1) FROM ops_org_orchestrator_statements AS st JOIN ops_org_governance_turns AS sg ON sg.turn_id=st.turn_id AND sg.state='COMPLETED' WHERE st.selection_id=?1 AND st.state='VALID' AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_judgments AS j WHERE j.statement_turn_id=st.turn_id) ORDER BY st.turn_id",
)
.as_str();
/// The round's waiting turns of `?2` (statement or verdict).
const WAITING_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_governance_turns AS g WHERE g.state IN('PENDING','DISPATCHED') AND g.subject_kind=?2 AND (g.subject_id=?1 OR g.subject_id IN(SELECT st.turn_id FROM ops_org_orchestrator_statements AS st WHERE st.selection_id=?1))",
)
.as_str();
const PENDING_TURNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT g.turn_id,g.subject_kind,g.subject_id,g.actor_participation_id,g.actor_profile_id,g.attempt,g.team_id FROM ops_org_governance_turns AS g WHERE g.state='PENDING' AND g.selection_id IS NULL AND g.motion_id IS NULL AND ((g.subject_kind='ORCHESTRATOR_STATEMENT' AND g.subject_id=?1) OR (g.subject_kind='ORCHESTRATOR_VERDICT' AND g.subject_id IN(SELECT st.turn_id FROM ops_org_orchestrator_statements AS st WHERE st.selection_id=?1))) AND (g.last_released_at_ms IS NULL OR g.last_released_at_ms<=?2) ORDER BY g.attempt,g.created_at_ms,g.turn_id",
)
.as_str();
const START_VERIFICATION_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_selections SET phase='VERIFICATION',verifier_participation_id=?2,verification_started_at_ms=MAX(opened_at_ms,?3) WHERE selection_id=?1 AND state='OPEN' AND phase='STATEMENTS'",
)
.as_str();
const MEMBERS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT sm.participation_id,p.agent_profile_id,sm.team_id,sm.leadership_revision_at_open,sm.accepted_count,sm.high_difficulty_accepted_count,sm.accepted_weight,sm.assigned_weight,sm.disqualified_reason,sm.eligibility,sm.fixed_role,st.state,st.turn_id,sg.state FROM ops_org_orchestrator_selection_members AS sm JOIN ops_workspace_participations AS p ON p.workspace_id=sm.organization_id AND p.participation_id=sm.participation_id LEFT JOIN ops_org_orchestrator_statements AS st ON st.selection_id=sm.selection_id AND st.participation_id=sm.participation_id LEFT JOIN ops_org_governance_turns AS sg ON sg.turn_id=st.turn_id WHERE sm.selection_id=?1 ORDER BY sm.participation_id",
)
.as_str();
/// The judgments of a statement recorded by a COMPLETED verdict turn.
const JUDGMENTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT j.criterion,j.judgment FROM ops_org_orchestrator_judgments AS j JOIN ops_org_governance_turns AS g ON g.turn_id=j.verdict_turn_id AND g.state='COMPLETED' WHERE j.statement_turn_id=?1",
)
.as_str();
const SET_MAY_VERIFY_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_selection_members SET may_verify=?3 WHERE selection_id=?1 AND participation_id=?2 AND may_verify IS NULL",
)
.as_str();
const SET_RESULT_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_selection_members SET result=?3,rank=?4,tied=?5,selected=?6 WHERE selection_id=?1 AND participation_id=?2",
)
.as_str();
const CLOSE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_selections SET state='CLOSED',closed_at_ms=MAX(opened_at_ms,?2),outcome=?3,not_selected_reason=?4,void_reason=?5,selected_participation_id=?6,counts_as_failed_round=?7 WHERE selection_id=?1 AND state='OPEN'",
)
.as_str();
/// Failed rounds of the replacement since it opened or since the owner's
/// last RETRY (rounds after the round that RETRY answered).
const FAILED_ROUNDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_orchestrator_selections AS s WHERE s.replacement_id=?1 AND s.counts_as_failed_round=1 AND s.round>COALESCE((SELECT MAX(x.round) FROM ops_org_orchestrator_decisions AS d JOIN ops_org_orchestrator_selections AS x ON x.selection_id=d.selection_id WHERE d.replacement_id=?1 AND d.kind='ORCHESTRATOR_SELECTION_STALLED' AND d.resolution='RETRY'),0)",
)
.as_str();
const LAST_ROUND_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT selection_id,outcome,not_selected_reason,void_reason,closed_at_ms FROM ops_org_orchestrator_selections WHERE replacement_id=?1 ORDER BY round DESC LIMIT 1",
)
.as_str();
const LAST_DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT state,resolution,selection_id FROM ops_org_orchestrator_decisions WHERE replacement_id=?1 ORDER BY sequence DESC LIMIT 1",
)
.as_str();
const NOT_RUN_ROUNDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_orchestrator_selections WHERE replacement_id=?1 AND void_reason='NOT_RUN'",
)
.as_str();

fn one(changed: usize) -> Result<(), OperationsError> {
    if changed == 1 {
        Ok(())
    } else {
        Err(OperationsError::Corrupt(LABEL))
    }
}

/// Open the PENDING replacement of the current seat for a vote closed
/// REPLACE or the owner's REPLACE; its identity follows from the cause.
pub(super) fn open_replacement(
    tx: &Transaction<'_>,
    seat: &Seat,
    cause_kind: ReplacementCauseKind,
    cause_id: Uuid,
    now_ms: i64,
) -> Result<Uuid, OperationsError> {
    let replacement_id = Uuid::new_v5(&cause_id, b"orchestrator-replacement");
    tx.execute(
        INSERT_REPLACEMENT_SQL,
        params![
            replacement_id.as_bytes(),
            seat.organization_id.into_uuid().as_bytes(),
            signed(seat.revision)?,
            cause_kind.as_str(),
            cause_id.as_bytes(),
            now_ms,
        ],
    )?;
    Ok(replacement_id)
}

/// End the replacement KEPT by the owner's `KEEP_CURRENT`.
pub(super) fn keep_current(
    tx: &Transaction<'_>,
    replacement_id: Uuid,
    decision_id: Uuid,
    now_ms: i64,
) -> Result<(), OperationsError> {
    one(tx.execute(
        KEEP_SQL,
        params![replacement_id.as_bytes(), decision_id.as_bytes(), now_ms],
    )?)
}

/// The failed rounds the owner's stall counts, also shown on the
/// replacement.
pub(super) fn failed_rounds(
    connection: &Connection,
    replacement_id: Uuid,
) -> Result<u64, OperationsError> {
    let failed: i64 = connection.query_row(
        FAILED_ROUNDS_SQL,
        params![replacement_id.as_bytes()],
        |row| row.get(0),
    )?;
    u64::try_from(failed).map_err(|_| OperationsError::Corrupt(LABEL))
}

pub(super) fn disqualified(
    reason: SuccessorDisqualification,
) -> Result<DisqualifiedReason, OperationsError> {
    Ok(match reason {
        SuccessorDisqualification::NotEvaluable => DisqualifiedReason::NotEvaluable,
        SuccessorDisqualification::BelowMinimumWork => DisqualifiedReason::BelowMinimumWork,
        SuccessorDisqualification::NoHighDifficultyWork => DisqualifiedReason::NoHighDifficultyWork,
        SuccessorDisqualification::BelowMinimumRate => DisqualifiedReason::BelowMinimumRate,
        SuccessorDisqualification::ExcludedIncumbent => {
            return Err(OperationsError::Corrupt(LABEL));
        }
    })
}

fn fixed_role(
    connection: &Connection,
    replacement_id: Uuid,
    participation: WorkspaceParticipationId,
) -> Result<Option<FixedRole>, OperationsError> {
    let role: Option<String> = connection.query_row(
        FIXED_ROLE_SQL,
        params![
            replacement_id.as_bytes(),
            participation.into_uuid().as_bytes()
        ],
        |row| row.get(0),
    )?;
    optional_label(role, FixedRole::decode)
}

fn last_round(
    connection: &Connection,
    replacement_id: Uuid,
) -> Result<Option<Uuid>, OperationsError> {
    connection
        .query_row(LAST_ROUND_SQL, params![replacement_id.as_bytes()], |row| {
            row.get::<_, Vec<u8>>(0)
        })
        .optional()?
        .map(decode_uuid)
        .transpose()
}

/// Open the replacement's next round with every ACTIVE leader frozen, or,
/// when no leader could stand (eligible, qualified, no fixed role), the
/// owner's stall with cause `NO_CANDIDATE`.
pub(super) fn open_next(
    tx: &Transaction<'_>,
    seat: &Seat,
    replacement_id: Uuid,
    now_ms: i64,
) -> Result<Option<OrchestratorOpened>, OrganizationError> {
    let organization = seat.organization_id.into_uuid();
    let leaders = seat::leaders(tx, seat.organization_id)?;
    let mut frozen: Vec<(Leader, Option<FixedRole>)> = Vec::with_capacity(leaders.len());
    for leader in leaders {
        let role = fixed_role(tx, replacement_id, leader.actor.participation_id)?;
        frozen.push((leader, role));
    }
    let possible = frozen.iter().any(|(leader, role)| {
        leader.eligibility() == MemberEligibility::Eligible
            && leader.qualification.is_ok()
            && role.is_none()
    });
    if !possible {
        let decision_id = decisions::open(
            tx,
            seat.organization_id,
            &NewDecision {
                decision_id: None,
                kind: OrchestratorDecisionKind::SelectionStalled,
                cause: OrchestratorDecisionCause::NoCandidate,
                seat_revision: seat.revision,
                replacement_id: Some(replacement_id),
                signal_id: None,
                owner_grounds: None,
                prior: None,
                selection_id: last_round(tx, replacement_id)?,
                failed_rounds: Some(failed_rounds(tx, replacement_id)?),
            },
            now_ms,
        )?;
        return Ok(Some(OrchestratorOpened {
            kind: OrchestratorSubjectKind::OwnerDecision,
            id: decision_id,
        }));
    }
    let round: i64 = tx.query_row(NEXT_ROUND_SQL, params![replacement_id.as_bytes()], |row| {
        row.get(0)
    })?;
    let selection_id = Uuid::new_v5(
        &replacement_id,
        format!("orchestrator-round:{round}").as_bytes(),
    );
    let opened = time(now_ms)?;
    let deadline = |phase: SuccessorPhase| {
        phase
            .deadline_ms(opened)
            .map_err(invariant(LABEL))
            .and_then(signed)
    };
    tx.execute(
        INSERT_ROUND_SQL,
        params![
            selection_id.as_bytes(),
            organization.as_bytes(),
            replacement_id.as_bytes(),
            signed(seat.revision)?,
            round,
            now_ms,
            deadline(SuccessorPhase::Statements)?,
            deadline(SuccessorPhase::Verification)?,
        ],
    )?;
    for (leader, role) in &frozen {
        let work = leader.work;
        tx.execute(
            INSERT_MEMBER_SQL,
            params![
                selection_id.as_bytes(),
                leader.actor.participation_id.into_uuid().as_bytes(),
                organization.as_bytes(),
                leader.team_id.as_bytes(),
                signed(leader.leadership_revision)?,
                leader.joined_at_ms,
                signed(work.accepted_count())?,
                signed(work.high_difficulty_accepted_count())?,
                signed(work.accepted_weight())?,
                signed(work.assigned_weight())?,
                leader
                    .qualification
                    .err()
                    .map(disqualified)
                    .transpose()?
                    .map(DisqualifiedReason::as_str),
                leader.eligibility().as_str(),
                role.map(FixedRole::as_str),
            ],
        )?;
    }
    Ok(Some(OrchestratorOpened {
        kind: OrchestratorSubjectKind::Selection,
        id: selection_id,
    }))
}

/// When the replacement's next round may open: at once for its first
/// round, after a round whose accepted candidates were all dropped, and
/// after the owner's RETRY or a superseded appointment; a failed round
/// waits `REOPEN_AFTER_MS`, a round that did not run the growing `NOT_RUN`
/// backoff. A round referred to the owner or a selected one opens
/// nothing.
fn reopen_at(
    connection: &Connection,
    replacement_id: Uuid,
) -> Result<Option<i64>, OperationsError> {
    let last = connection
        .query_row(LAST_ROUND_SQL, params![replacement_id.as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<i64>>(4)?,
            ))
        })
        .optional()?;
    let Some((round, outcome, reason, void, closed_at_ms)) = last else {
        return Ok(Some(i64::MIN));
    };
    let round = decode_uuid(round)?;
    let decision = connection
        .query_row(
            LAST_DECISION_SQL,
            params![replacement_id.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<Vec<u8>>>(2)?,
                ))
            },
        )
        .optional()?;
    if let Some((state, resolution, selection)) = decision
        && selection.map(decode_uuid).transpose()? == Some(round)
        && (state == "SUPERSEDED" || resolution.as_deref() == Some("RETRY"))
    {
        return Ok(Some(i64::MIN));
    }
    let closed_at_ms = closed_at_ms.ok_or(OperationsError::Corrupt(LABEL))?;
    let outcome = optional_label(outcome, SelectionOutcome::decode)?;
    let reason = optional_label(reason, OrchestratorNotSelectedReason::decode)?;
    let void = optional_label(void, OrchestratorVoidReason::decode)?;
    Ok(match (outcome, reason, void) {
        (Some(SelectionOutcome::NotSelected), Some(reason), None) if reason.failed_round() => {
            Some(closed_at_ms.saturating_add(signed(REOPEN_AFTER_MS)?))
        }
        (
            Some(SelectionOutcome::NotSelected),
            Some(OrchestratorNotSelectedReason::CandidatesDropped),
            None,
        ) => Some(i64::MIN),
        (Some(SelectionOutcome::Voided), None, Some(OrchestratorVoidReason::NotRun)) => {
            let voided: i64 = connection.query_row(
                NOT_RUN_ROUNDS_SQL,
                params![replacement_id.as_bytes()],
                |row| row.get(0),
            )?;
            let before = u64::try_from(voided.saturating_sub(1)).unwrap_or(0);
            Some(
                i64::try_from(not_run_retry_after_ms(before, time(closed_at_ms)?))
                    .map_err(|_| OperationsError::Bounds(LABEL))?,
            )
        }
        _ => None,
    })
}

/// Open the round due for the PENDING replacement, when nothing
/// Organization-level is OPEN.
pub(super) fn open_due(
    tx: &Transaction<'_>,
    seat: &Seat,
    now_ms: i64,
) -> Result<Option<OrchestratorOpened>, OrganizationError> {
    let Some((replacement_id, revision)) = seat::pending_replacement(tx, seat.organization_id)?
    else {
        return Ok(None);
    };
    if revision != seat.revision || anything_open(tx, seat.organization_id)? {
        return Ok(None);
    }
    match reopen_at(tx, replacement_id)? {
        Some(at) if at <= now_ms => open_next(tx, seat, replacement_id, now_ms),
        _ => Ok(None),
    }
}

/// The OPEN round as the steps see it.
pub(super) struct OpenRound {
    pub(super) selection_id: Uuid,
    pub(super) replacement_id: Uuid,
    pub(super) phase: SelectionPhase,
    pub(super) statements_deadline_ms: i64,
    pub(super) verification_deadline_ms: i64,
    /// The verifier and the Team it leads.
    pub(super) verifier: Option<(MotionParticipant, Uuid)>,
}

pub(super) fn open_round(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Option<OpenRound>, OperationsError> {
    let row = connection
        .query_row(
            OPEN_ROUND_SQL,
            params![organization_id.into_uuid().as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, Option<Vec<u8>>>(6)?,
                    row.get::<_, Option<Vec<u8>>>(7)?,
                    row.get::<_, Option<Vec<u8>>>(8)?,
                ))
            },
        )
        .optional()?;
    let Some((selection, replacement, phase, statements, verification, verifier, profile, team)) =
        row
    else {
        return Ok(None);
    };
    let verifier = match (verifier, profile, team) {
        (Some(verifier), Some(profile), Some(team)) => Some((
            MotionParticipant {
                participation_id: decode_participation(verifier)?,
                profile_id: decode_profile(profile)?,
            },
            decode_uuid(team)?,
        )),
        (None, None, None) => None,
        _ => return Err(OperationsError::Corrupt(LABEL)),
    };
    Ok(Some(OpenRound {
        selection_id: decode_uuid(selection)?,
        replacement_id: decode_uuid(replacement)?,
        phase: SelectionPhase::decode(&phase)?,
        statements_deadline_ms: statements,
        verification_deadline_ms: verification,
        verifier,
    }))
}

/// Whether the round phase a turn of `kind` needs still runs at `now_ms`.
pub(in crate::organization::governance) fn round_phase_live(
    connection: &Connection,
    round_id: Uuid,
    kind: TurnSubjectKind,
    now_ms: i64,
) -> Result<bool, OperationsError> {
    let row = connection
        .query_row(LIVE_SQL, params![round_id.as_bytes()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })
        .optional()?;
    let Some((phase, statements, verification)) = row else {
        return Ok(false);
    };
    let phase = SelectionPhase::decode(&phase)?;
    Ok(match kind {
        TurnSubjectKind::OrchestratorStatement => {
            phase == SelectionPhase::Statements && now_ms < statements
        }
        TurnSubjectKind::OrchestratorVerdict => {
            phase == SelectionPhase::Verification && now_ms < verification
        }
        _ => false,
    })
}

/// Statement turns still needed, each with its member's Team, and whether
/// one is waiting.
fn statement_needs(
    tx: &Transaction<'_>,
    round: &OpenRound,
) -> Result<(Vec<(NewTurn, Uuid)>, bool), OperationsError> {
    let mut statement = tx.prepare(STATEMENT_NEEDS_SQL)?;
    let rows = statement
        .query_map(params![round.selection_id.as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Vec<u8>>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let kind = TurnSubjectKind::OrchestratorStatement;
    let mut needs = Vec::new();
    let mut waiting = false;
    for (participation, profile, attempt, state, team) in rows {
        let latest = latest(attempt, state)?;
        waiting |= matches!(
            latest,
            Some((_, TurnState::Pending | TurnState::Dispatched))
        );
        if let Some(attempt) = next_attempt(kind, latest) {
            needs.push((
                NewTurn {
                    kind,
                    subject_id: round.selection_id,
                    actor: MotionParticipant {
                        participation_id: decode_participation(participation)?,
                        profile_id: decode_profile(profile)?,
                    },
                    attempt,
                },
                decode_uuid(team)?,
            ));
        }
    }
    Ok((needs, waiting))
}

fn verdict_needs(
    tx: &Transaction<'_>,
    round: &OpenRound,
) -> Result<Vec<(NewTurn, Uuid)>, OperationsError> {
    let Some((verifier, team)) = round.verifier else {
        return Ok(Vec::new());
    };
    let mut statement = tx.prepare(VERDICT_NEEDS_SQL)?;
    let rows = statement
        .query_map(
            params![
                round.selection_id.as_bytes(),
                verifier.participation_id.into_uuid().as_bytes()
            ],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let kind = TurnSubjectKind::OrchestratorVerdict;
    let mut needs = Vec::new();
    for (statement_turn, attempt, state) in rows {
        if let Some(attempt) = next_attempt(kind, latest(attempt, state)?) {
            needs.push((
                NewTurn {
                    kind,
                    subject_id: decode_uuid(statement_turn)?,
                    actor: verifier,
                    attempt,
                },
                team,
            ));
        }
    }
    Ok(needs)
}

fn waiting(
    tx: &Transaction<'_>,
    round: &OpenRound,
    kind: TurnSubjectKind,
) -> Result<bool, OperationsError> {
    let waiting: i64 = tx.query_row(
        WAITING_SQL,
        params![round.selection_id.as_bytes(), kind.as_str()],
        |row| row.get(0),
    )?;
    Ok(waiting > 0)
}

fn insert_needed(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    round: &OpenRound,
    needed: &[(NewTurn, Uuid)],
    now_ms: i64,
) -> Result<(), OperationsError> {
    for (turn, team_id) in needed {
        insert_turn(
            tx,
            organization_id,
            *team_id,
            TurnScope::OrchestratorSelection(round.selection_id),
            turn,
            now_ms,
        )?;
    }
    Ok(())
}

/// Plan the turns the OPEN round's phase needs; returns every PENDING turn
/// of it not released within the backoff. The end of the statements is a
/// decision (`decide_due`), not a plan.
pub(super) fn plan(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    now_ms: i64,
) -> Result<Option<SuccessorPlan>, OperationsError> {
    let Some(round) = open_round(tx, organization_id)? else {
        return Ok(None);
    };
    match round.phase {
        SelectionPhase::Statements if now_ms < round.statements_deadline_ms => {
            insert_needed(
                tx,
                organization_id,
                &round,
                &statement_needs(tx, &round)?.0,
                now_ms,
            )?;
        }
        SelectionPhase::Verification if now_ms < round.verification_deadline_ms => {
            insert_needed(
                tx,
                organization_id,
                &round,
                &verdict_needs(tx, &round)?,
                now_ms,
            )?;
        }
        _ => {}
    }
    let settled = release_settled_at(now_ms)?;
    let mut statement = tx.prepare(PENDING_TURNS_SQL)?;
    let rows = statement
        .query_map(params![round.selection_id.as_bytes(), settled], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, Vec<u8>>(3)?,
                row.get::<_, Vec<u8>>(4)?,
                count(row, 5, LABEL),
                row.get::<_, Vec<u8>>(6)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let pending = rows
        .into_iter()
        .map(|(turn, kind, subject, actor, profile, attempt, team)| {
            Ok(PendingTurn {
                turn_id: decode_uuid(turn)?,
                organization_id,
                team_id: decode_uuid(team)?,
                scope: TurnScope::OrchestratorSelection(round.selection_id),
                subject_kind: TurnSubjectKind::decode(&kind)?,
                subject_id: decode_uuid(subject)?,
                actor: MotionParticipant {
                    participation_id: decode_participation(actor)?,
                    profile_id: decode_profile(profile)?,
                },
                attempt: attempt?,
            })
        })
        .collect::<Result<Vec<_>, OperationsError>>()?;
    Ok(Some(SuccessorPlan {
        pending,
        cancelled_runs: Vec::new(),
    }))
}

/// One member as frozen, with its statement.
struct Member {
    actor: MotionParticipant,
    team_id: Uuid,
    leadership_revision: u64,
    work: SuccessorWork,
    disqualified: bool,
    eligibility: MemberEligibility,
    fixed_role: Option<FixedRole>,
    /// The statement's state and turn, a VALID one only from a COMPLETED
    /// turn.
    statement: Option<(StatementState, Uuid)>,
    /// A due member without a statement whose statement turn ran (started
    /// or was skipped) and produced nothing.
    ran_silent: bool,
}

impl Member {
    /// Whether a statement turn is due for the member.
    const fn due(&self) -> bool {
        matches!(self.eligibility, MemberEligibility::Eligible)
            && !self.disqualified
            && self.fixed_role.is_none()
    }

    fn stood(&self) -> Option<Uuid> {
        match self.statement {
            Some((StatementState::Valid, turn)) if self.due() => Some(turn),
            _ => None,
        }
    }

    /// The candidacy once the statements ended.
    fn candidacy(&self) -> Option<Candidacy> {
        candidacy(
            self.due(),
            self.statement.map(|(state, _)| state),
            false,
            self.ran_silent,
        )
    }
}

/// The candidacy of a member: `None` when no statement turn is due for it;
/// a member without a statement is PENDING while statements run, then
/// INVALID when its turn ran and produced nothing (neither a candidate
/// nor a verifier) and `NOT_RUN` when no turn of it ever ran.
pub(super) fn candidacy(
    due: bool,
    statement: Option<StatementState>,
    statements_running: bool,
    ran_silent: bool,
) -> Option<Candidacy> {
    if !due {
        return None;
    }
    Some(match statement {
        Some(StatementState::Valid) => Candidacy::Stood,
        Some(StatementState::Declined) => Candidacy::Declined,
        Some(StatementState::Invalid) => Candidacy::Invalid,
        None if statements_running => Candidacy::Pending,
        None if ran_silent => Candidacy::Invalid,
        None => Candidacy::NotRun,
    })
}

/// Whether a due member without a statement had a statement turn that ran
/// and produced nothing (the slice 5 rule).
pub(super) fn ran_silent(
    connection: &Connection,
    selection_id: Uuid,
    participation: WorkspaceParticipationId,
) -> Result<bool, OperationsError> {
    Ok(non_answer(
        connection,
        TurnSubjectKind::OrchestratorStatement,
        selection_id,
        participation.into_uuid().as_bytes(),
    )?
    .is_some())
}

/// The verifier pool a member belongs to: eligible and not standing,
/// because it does not qualify, recorded a decline, or its role was fixed
/// by an earlier round.
pub(super) fn verifier_pool(
    eligibility: MemberEligibility,
    disqualified: bool,
    fixed_role: Option<FixedRole>,
    candidacy: Option<Candidacy>,
) -> Option<VerifierPool> {
    if eligibility != MemberEligibility::Eligible || candidacy == Some(Candidacy::Stood) {
        return None;
    }
    if disqualified {
        Some(VerifierPool::NotQualified)
    } else if fixed_role.is_some() {
        Some(VerifierPool::EarlierRound)
    } else if candidacy == Some(Candidacy::Declined) {
        Some(VerifierPool::Declined)
    } else {
        None
    }
}

fn members(connection: &Connection, selection_id: Uuid) -> Result<Vec<Member>, OperationsError> {
    let mut statement = connection.prepare(MEMBERS_SQL)?;
    let rows = statement
        .query_map(params![selection_id.as_bytes()], |row| {
            Ok((
                (row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?),
                row.get::<_, Vec<u8>>(2)?,
                count(row, 3, LABEL),
                [
                    count(row, 4, LABEL),
                    count(row, 5, LABEL),
                    count(row, 6, LABEL),
                    count(row, 7, LABEL),
                ],
                row.get::<_, Option<String>>(8)?,
                row.get::<_, String>(9)?,
                row.get::<_, Option<String>>(10)?,
                (
                    row.get::<_, Option<String>>(11)?,
                    row.get::<_, Option<Vec<u8>>>(12)?,
                    row.get::<_, Option<String>>(13)?,
                ),
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(
            |(
                (participation, profile),
                team,
                revision,
                sums,
                disqualified,
                eligibility,
                role,
                statement,
            )| {
                let [accepted, high, accepted_weight, assigned_weight] = sums;
                let work =
                    SuccessorWork::from_sums(accepted?, high?, accepted_weight?, assigned_weight?)
                        .map_err(invariant(LABEL))?;
                let statement = match statement {
                    (Some(state), Some(turn), turn_state) => {
                        counted_statement(Some(&state), turn_state.as_deref())?
                            .map(|state| decode_uuid(turn).map(|turn| (state, turn)))
                            .transpose()?
                    }
                    (None, None, None) => None,
                    _ => return Err(OperationsError::Corrupt(LABEL)),
                };
                let participation_id = decode_participation(participation)?;
                let mut member = Member {
                    actor: MotionParticipant {
                        participation_id,
                        profile_id: decode_profile(profile)?,
                    },
                    team_id: decode_uuid(team)?,
                    leadership_revision: revision?,
                    work,
                    disqualified: disqualified.is_some(),
                    eligibility: MemberEligibility::decode(&eligibility)?,
                    fixed_role: optional_label(role, FixedRole::decode)?,
                    statement,
                    ran_silent: false,
                };
                if member.due() && member.statement.is_none() {
                    member.ran_silent = ran_silent(connection, selection_id, participation_id)?;
                }
                Ok(member)
            },
        )
        .collect()
}

/// How a round closes.
#[derive(Debug, Clone, Copy)]
enum Closing {
    Voided(OrchestratorVoidReason),
    NotSelected(OrchestratorNotSelectedReason),
    Selected(WorkspaceParticipationId),
}

impl Closing {
    const fn outcome(self) -> SelectionOutcome {
        match self {
            Self::Voided(_) => SelectionOutcome::Voided,
            Self::NotSelected(_) => SelectionOutcome::NotSelected,
            Self::Selected(_) => SelectionOutcome::Selected,
        }
    }

    const fn failed(self) -> bool {
        matches!(self, Self::NotSelected(reason) if reason.failed_round())
    }
}

fn close(
    tx: &Transaction<'_>,
    selection_id: Uuid,
    closing: Closing,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let (reason, void, selected) = match closing {
        Closing::Voided(reason) => (None, Some(reason.as_str()), None),
        Closing::NotSelected(reason) => (Some(reason.as_str()), None, None),
        Closing::Selected(participation) => {
            (None, None, Some(participation.into_uuid().into_bytes()))
        }
    };
    one(tx.execute(
        CLOSE_SQL,
        params![
            selection_id.as_bytes(),
            now_ms,
            closing.outcome().as_str(),
            reason,
            void,
            selected,
            i64::from(closing.failed()),
        ],
    )?)
}

fn set_result(
    tx: &Transaction<'_>,
    selection_id: Uuid,
    member: &Member,
    result: Option<MemberResult>,
    rank: Option<u64>,
    tied: bool,
    selected: bool,
) -> Result<(), OperationsError> {
    one(tx.execute(
        SET_RESULT_SQL,
        params![
            selection_id.as_bytes(),
            member.actor.participation_id.into_uuid().as_bytes(),
            result.map(MemberResult::as_str),
            rank.map(signed).transpose()?,
            i64::from(tied),
            i64::from(selected),
        ],
    )?)
}

/// The members' merit tiers, best first, with each member's tier number
/// (from 1).
fn tiers<'m>(ranked: &[&'m Member]) -> Result<Vec<Vec<&'m Member>>, OperationsError> {
    let candidates = ranked
        .iter()
        .map(|member| {
            SuccessorCandidate::new(
                member.actor.participation_id.into_uuid().as_u128(),
                member.work,
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(invariant(LABEL))?;
    successor_rank_tiers(&candidates)
        .map_err(invariant(LABEL))?
        .into_iter()
        .map(|tier| {
            tier.into_iter()
                .map(|id| {
                    ranked
                        .iter()
                        .copied()
                        .find(|member| member.actor.participation_id.into_uuid().as_u128() == id)
                        .ok_or(OperationsError::Corrupt(LABEL))
                })
                .collect()
        })
        .collect()
}

/// What deciding a round did.
pub(super) struct RoundDecided {
    pub(super) decided: Option<OrchestratorDecided>,
    pub(super) opened: Option<OrchestratorOpened>,
    pub(super) seated: Option<OrchestratorSeated>,
    pub(super) cancelled_runs: Vec<Uuid>,
}

/// Decide the OPEN round when its phase ended: end the statements at
/// their deadline or once nothing is left to wait for; decide the
/// verification at its deadline or once nothing is left to wait for.
pub(super) fn decide_due(
    tx: &Transaction<'_>,
    seat: &Seat,
    now_ms: i64,
) -> Result<Option<RoundDecided>, OrganizationError> {
    let Some(round) = open_round(tx, seat.organization_id)? else {
        return Ok(None);
    };
    let scope = TurnScope::OrchestratorSelection(round.selection_id);
    match round.phase {
        SelectionPhase::Statements => {
            let statement = TurnSubjectKind::OrchestratorStatement;
            if now_ms < round.statements_deadline_ms {
                let (needs, waiting_now) = statement_needs(tx, &round)?;
                if waiting_now || !needs.is_empty() {
                    return Ok(None);
                }
            }
            let cancelled_runs = cancel_waiting(tx, scope, Some(statement), now_ms)?;
            let mut decided = end_statements(tx, seat, &round, now_ms)?;
            decided.cancelled_runs = cancelled_runs;
            Ok(Some(decided))
        }
        SelectionPhase::Verification => {
            if now_ms < round.verification_deadline_ms
                && (!verdict_needs(tx, &round)?.is_empty()
                    || waiting(tx, &round, TurnSubjectKind::OrchestratorVerdict)?)
            {
                return Ok(None);
            }
            let cancelled_runs = cancel_waiting(tx, scope, None, now_ms)?;
            let mut decided = end_verification(tx, seat, &round, now_ms)?;
            decided.cancelled_runs = cancelled_runs;
            Ok(Some(decided))
        }
    }
}

const fn decided(round: &OpenRound, closing: Closing) -> OrchestratorDecided {
    OrchestratorDecided::Selection {
        selection_id: round.selection_id,
        outcome: closing.outcome(),
    }
}

fn closed(round: &OpenRound, closing: Closing, opened: Option<OrchestratorOpened>) -> RoundDecided {
    RoundDecided {
        decided: Some(decided(round, closing)),
        opened,
        seated: None,
        cancelled_runs: Vec::new(),
    }
}

/// The end of the statements: no standing candidate fails the round (or
/// voids it `NOT_RUN` when a due statement turn never ran); otherwise the
/// verifier is chosen from the pool, or, with none, the owner appoints (or
/// the round is voided when a due statement turn never ran). A turn that
/// ran and produced nothing leaves its leader out of the round.
fn end_statements(
    tx: &Transaction<'_>,
    seat: &Seat,
    round: &OpenRound,
    now_ms: i64,
) -> Result<RoundDecided, OrganizationError> {
    let members = members(tx, round.selection_id)?;
    let not_run = members
        .iter()
        .any(|member| member.candidacy() == Some(Candidacy::NotRun));
    let stood: Vec<&Member> = members
        .iter()
        .filter(|member| member.stood().is_some())
        .collect();
    if stood.is_empty() {
        let closing = if not_run {
            Closing::Voided(OrchestratorVoidReason::NotRun)
        } else {
            Closing::NotSelected(OrchestratorNotSelectedReason::NoStandingCandidate)
        };
        close(tx, round.selection_id, closing, now_ms)?;
        let opened = stall_after(tx, seat, round, closing, now_ms)?;
        return Ok(closed(round, closing, opened));
    }
    if let Some(verifier) = choose_verifier(tx, seat, round, &members)? {
        one(tx.execute(
            START_VERIFICATION_SQL,
            params![
                round.selection_id.as_bytes(),
                verifier.into_uuid().as_bytes(),
                now_ms,
            ],
        )?)?;
        return Ok(RoundDecided {
            decided: None,
            opened: None,
            seated: None,
            cancelled_runs: Vec::new(),
        });
    }
    if not_run {
        let closing = Closing::Voided(OrchestratorVoidReason::NotRun);
        close(tx, round.selection_id, closing, now_ms)?;
        return Ok(closed(round, closing, None));
    }
    // No disinterested verifier: the owner appoints.
    Ok(refer_to_owner(tx, seat, round, &stood, now_ms)?)
}

/// The verifier pool of a round whose statements ended: eligible members
/// who do not stand; `mayVerify` is frozen for each, and the verifier is
/// chosen among those who may by the slice 4 ordering.
fn choose_verifier(
    tx: &Transaction<'_>,
    seat: &Seat,
    round: &OpenRound,
    members: &[Member],
) -> Result<Option<WorkspaceParticipationId>, OperationsError> {
    let mut pool = Vec::new();
    for member in members {
        if verifier_pool(
            member.eligibility,
            member.disqualified,
            member.fixed_role,
            member.candidacy(),
        )
        .is_none()
        {
            continue;
        }
        let candidate = VerifierCandidate {
            standing: standing(
                tx,
                seat.organization_id,
                member.actor.participation_id,
                member.actor.profile_id,
                i64::MIN,
            )?,
            work: member.work,
        };
        tx.execute(
            SET_MAY_VERIFY_SQL,
            params![
                round.selection_id.as_bytes(),
                member.actor.participation_id.into_uuid().as_bytes(),
                i64::from(candidate.may_verify()),
            ],
        )?;
        pool.push((member.actor.participation_id, candidate));
    }
    let candidates: Vec<VerifierCandidate> = pool.iter().map(|(_, candidate)| *candidate).collect();
    Ok(choose_pool_verifier(&candidates).and_then(|chosen| {
        pool.iter()
            .map(|(participation, _)| *participation)
            .find(|participation| participation.into_uuid().as_u128() == chosen)
    }))
}

/// A round with standing candidates and no verifier: every standing
/// candidate is ranked, the round closes `REFERRED_TO_OWNER` and the
/// owner's appointment opens.
fn refer_to_owner(
    tx: &Transaction<'_>,
    seat: &Seat,
    round: &OpenRound,
    stood: &[&Member],
    now_ms: i64,
) -> Result<RoundDecided, OperationsError> {
    for (index, tier) in tiers(stood)?.iter().enumerate() {
        let rank = u64::try_from(index + 1).map_err(|_| OperationsError::Corrupt(LABEL))?;
        for member in tier {
            set_result(
                tx,
                round.selection_id,
                member,
                None,
                Some(rank),
                false,
                false,
            )?;
        }
    }
    let closing = Closing::NotSelected(OrchestratorNotSelectedReason::ReferredToOwner);
    close(tx, round.selection_id, closing, now_ms)?;
    let decision_id = decisions::open(
        tx,
        seat.organization_id,
        &NewDecision {
            decision_id: None,
            kind: OrchestratorDecisionKind::Appointment,
            cause: OrchestratorDecisionCause::NoDisinterestedVerifier,
            seat_revision: seat.revision,
            replacement_id: Some(round.replacement_id),
            signal_id: None,
            owner_grounds: None,
            prior: None,
            selection_id: Some(round.selection_id),
            failed_rounds: None,
        },
        now_ms,
    )?;
    Ok(closed(
        round,
        closing,
        Some(OrchestratorOpened {
            kind: OrchestratorSubjectKind::OwnerDecision,
            id: decision_id,
        }),
    ))
}

/// The end of the verification: rank the accepted candidates and seat
/// the first valid one in rank order; a tier of several valid candidates
/// is an exact tie. Nothing accepted fails the round, unless a verdict
/// turn on a standing candidate's statement never ran (the round did not
/// run); a verdict turn that ran and produced nothing is a failure.
fn end_verification(
    tx: &Transaction<'_>,
    seat: &Seat,
    round: &OpenRound,
    now_ms: i64,
) -> Result<RoundDecided, OrganizationError> {
    let members = members(tx, round.selection_id)?;
    let mut accepted = Vec::new();
    let mut rejected = Vec::new();
    let mut never_judged = false;
    let verifier = round
        .verifier
        .ok_or(OperationsError::Corrupt(LABEL))?
        .0
        .participation_id;
    for member in &members {
        let Some(turn) = member.stood() else {
            continue;
        };
        match judged(tx, JUDGMENTS_SQL, turn)? {
            Some(true) => accepted.push(member),
            Some(false) => rejected.push(member),
            None => {
                never_judged |= non_answer(
                    tx,
                    TurnSubjectKind::OrchestratorVerdict,
                    turn,
                    verifier.into_uuid().as_bytes(),
                )?
                .is_none();
                rejected.push(member);
            }
        }
    }
    if accepted.is_empty() && never_judged {
        let closing = Closing::Voided(OrchestratorVoidReason::NotRun);
        close(tx, round.selection_id, closing, now_ms)?;
        return Ok(closed(round, closing, None));
    }
    for member in &rejected {
        let result = Some(MemberResult::NotAccepted);
        set_result(tx, round.selection_id, member, result, None, false, false)?;
    }
    let (closing, successor) = rank_accepted(tx, seat, round, &accepted)?;
    close(tx, round.selection_id, closing, now_ms)?;
    let Some(member) = successor else {
        let opened = stall_after(tx, seat, round, closing, now_ms)?;
        return Ok(closed(round, closing, opened));
    };
    seating::seat(
        tx,
        seat,
        round.replacement_id,
        ClosedBy::Selection(round.selection_id),
        &Successor {
            actor: member.actor,
            team_id: member.team_id,
            leadership_revision: member.leadership_revision,
        },
        now_ms,
    )?;
    Ok(RoundDecided {
        decided: Some(decided(round, closing)),
        opened: None,
        seated: Some(OrchestratorSeated {
            seat_revision: seat
                .revision
                .checked_add(1)
                .ok_or(OperationsError::Bounds(LABEL))?,
            actor: member.actor,
        }),
        cancelled_runs: Vec::new(),
    })
}

/// Rank the accepted candidates and pick the first valid one in rank
/// order: an invalid candidate is DROPPED, a tier of several valid ones
/// is an exact tie, and tiers after the decided one stay ACCEPTED.
fn rank_accepted<'m>(
    tx: &Transaction<'_>,
    seat: &Seat,
    round: &OpenRound,
    accepted: &[&'m Member],
) -> Result<(Closing, Option<&'m Member>), OperationsError> {
    let mut closing = Closing::NotSelected(if accepted.is_empty() {
        OrchestratorNotSelectedReason::NoAcceptedCandidate
    } else {
        OrchestratorNotSelectedReason::CandidatesDropped
    });
    let mut successor = None;
    for (index, tier) in tiers(accepted)?.iter().enumerate() {
        let rank = Some(u64::try_from(index + 1).map_err(|_| OperationsError::Corrupt(LABEL))?);
        let decided = !matches!(
            closing,
            Closing::NotSelected(OrchestratorNotSelectedReason::CandidatesDropped)
        );
        let mut valid = Vec::new();
        for member in tier {
            if !decided
                && seat::valid_option(
                    tx,
                    seat.organization_id,
                    member.team_id,
                    member.leadership_revision,
                    member.actor,
                )?
            {
                valid.push(*member);
            } else if !decided {
                set_result(
                    tx,
                    round.selection_id,
                    member,
                    Some(MemberResult::Dropped),
                    rank,
                    false,
                    false,
                )?;
            }
        }
        if decided {
            for member in tier {
                let result = Some(MemberResult::Accepted);
                set_result(tx, round.selection_id, member, result, rank, false, false)?;
            }
            continue;
        }
        match valid.as_slice() {
            [] => {}
            [member] => {
                let result = Some(MemberResult::Accepted);
                set_result(tx, round.selection_id, member, result, rank, false, true)?;
                closing = Closing::Selected(member.actor.participation_id);
                successor = Some(*member);
            }
            tied => {
                for member in tied {
                    let result = Some(MemberResult::Accepted);
                    set_result(tx, round.selection_id, member, result, rank, true, false)?;
                }
                closing = Closing::NotSelected(OrchestratorNotSelectedReason::ExactTie);
            }
        }
    }
    Ok((closing, successor))
}

/// After a failed round: the owner's stall once the failed rounds since
/// the replacement opened or the last RETRY reach the threshold.
fn stall_after(
    tx: &Transaction<'_>,
    seat: &Seat,
    round: &OpenRound,
    closing: Closing,
    now_ms: i64,
) -> Result<Option<OrchestratorOpened>, OperationsError> {
    if !closing.failed() {
        return Ok(None);
    }
    let failed = failed_rounds(tx, round.replacement_id)?;
    if failed < FAILED_ROUNDS_BEFORE_OWNER {
        return Ok(None);
    }
    let decision_id = decisions::open(
        tx,
        seat.organization_id,
        &NewDecision {
            decision_id: None,
            kind: OrchestratorDecisionKind::SelectionStalled,
            cause: OrchestratorDecisionCause::FailedRounds,
            seat_revision: seat.revision,
            replacement_id: Some(round.replacement_id),
            signal_id: None,
            owner_grounds: None,
            prior: None,
            selection_id: Some(round.selection_id),
            failed_rounds: Some(failed),
        },
        now_ms,
    )?;
    Ok(Some(OrchestratorOpened {
        kind: OrchestratorSubjectKind::OwnerDecision,
        id: decision_id,
    }))
}

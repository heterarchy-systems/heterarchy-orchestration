//! Deciding a selection, in one transaction: void a moot selection at any
//! time; otherwise, at the verification deadline or once the verification
//! phase has nothing left to wait for, cancel the waiting turns, write
//! every member's final standing, rank the ACCEPTED members through the
//! pure policy ranking and seat a unique winner with a leadership revision
//! CAS. The third `NOT_SELECTED` round in which a governance turn ran
//! opens one owner decision, unless the owner already kept the
//! Orchestrator at this leadership revision or another owner decision is
//! OPEN. A round in which no turn ever reached a runner (every turn only
//! released, or left waiting until the deadline) is infrastructure, not a
//! stall: it closes `NOT_SELECTED` and does not count. Statements and judgments count only when the turn
//! that recorded them COMPLETED.

use heterarchy_orchestration_policy::organization_governance::MeritLeaderlessReason;
use heterarchy_orchestration_policy::organization_governance::succession::{
    FAILED_ROUNDS_BEFORE_OWNER, SuccessorCandidate, SuccessorRanking, SuccessorWork,
    rank_successor_candidates, statement_accepted, team_may_have_leader,
};
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, Transaction, params};
use crate::{OperationsError, WorkspaceParticipationId};

use super::super::super::invariant;
use super::super::super::mission::{decode_participation, decode_uuid};
use super::super::super::types::OrganizationId;
use super::super::projection::count;
use super::owner;
use super::selection::{OpenSelection, open_selection};
use super::turns::{cancel_waiting, verification_settled};
use super::types::{
    Criterion, Judgment, MemberStanding, OwnerDecisionKind, SelectionDecision,
    SelectionNotSelectedReason, SelectionOutcome, SelectionVoidReason, StatementState, TurnScope,
    TurnState,
};
use super::work::team_facts;

const STANDINGS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT sm.participation_id,sm.accepted_count,sm.high_difficulty_accepted_count,sm.accepted_weight,sm.assigned_weight,sm.disqualified_reason,CASE WHEN t.state='JOINED' AND t.joined_at_ms=sm.joined_at_ms THEN 1 ELSE 0 END,st.state,st.turn_id,sg.state FROM ops_org_successor_selection_members AS sm JOIN ops_org_successor_selections AS s ON s.selection_id=sm.selection_id LEFT JOIN ops_team_members AS t ON t.workspace_id=s.organization_id AND t.team_id=s.team_id AND t.participation_id=sm.participation_id LEFT JOIN ops_org_successor_statements AS st ON st.selection_id=sm.selection_id AND st.participation_id=sm.participation_id LEFT JOIN ops_org_governance_turns AS sg ON sg.turn_id=st.turn_id WHERE sm.selection_id=?1 ORDER BY sm.participation_id",
)
.as_str();
const JUDGMENTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT j.criterion,j.judgment FROM ops_org_successor_judgments AS j JOIN ops_org_governance_turns AS g ON g.turn_id=j.verdict_turn_id AND g.state='COMPLETED' WHERE j.statement_turn_id=?1",
)
.as_str();
const STAND_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_successor_selection_members SET standing=?3,tied=?4,selected=?5 WHERE selection_id=?1 AND participation_id=?2 AND standing IS NULL",
)
.as_str();
const CLOSE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_successor_selections SET state='CLOSED',closed_at_ms=MAX(opened_at_ms,?2),outcome=?3,not_selected_reason=?4,void_reason=?5,selected_participation_id=?6,leadership_revision_after=?7 WHERE selection_id=?1 AND state='OPEN'",
)
.as_str();
/// The real cause beside the stored `LEADERSHIP_CHANGED` of a selection
/// voided because its Team fell below the leader line.
const INSERT_VOID_CAUSE_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_successor_selection_void_causes(selection_id,organization_id,cause) VALUES(?1,?2,?3)",
)
.as_str();
const SEAT_SUCCESSOR_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_team_leadership SET state='ACTIVE',leader_participation_id=?5,revision=revision+1,basis='SUCCESSOR',basis_ref=?3,updated_at_ms=?4 WHERE organization_id=?1 AND team_id=?2 AND state='LEADERLESS' AND basis IN('RECALLED','VACATED') AND revision=?6",
)
.as_str();
/// `NOT_SELECTED` rounds of this leadership revision after the round the
/// owner last resolved in which a turn ran: one still carries its run (a
/// release clears it) or was skipped because its actor cannot run.
const UNRESOLVED_FAILURES_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_successor_selections AS s WHERE s.organization_id=?1 AND s.team_id=?2 AND s.leadership_revision_at_open=?3 AND s.outcome='NOT_SELECTED' AND EXISTS(SELECT 1 FROM ops_org_governance_turns AS t WHERE t.selection_id=s.selection_id AND (t.run_id IS NOT NULL OR t.state='SKIPPED')) AND s.round>COALESCE((SELECT MAX(x.round) FROM ops_org_owner_decisions AS d JOIN ops_org_successor_selections AS x ON x.selection_id=d.opening_selection_id WHERE d.organization_id=?1 AND d.team_id=?2 AND d.kind='SUCCESSOR_SELECTION_STALLED' AND d.state='RESOLVED' AND d.leadership_revision_at_open=?3),0)",
)
.as_str();

/// How a selection closes.
enum Closing {
    Voided(SelectionVoidReason),
    NotSelected(SelectionNotSelectedReason),
    Selected(WorkspaceParticipationId),
}

impl Closing {
    const fn outcome(&self) -> SelectionOutcome {
        match self {
            Self::Voided(_) => SelectionOutcome::Voided,
            Self::NotSelected(_) => SelectionOutcome::NotSelected,
            Self::Selected(_) => SelectionOutcome::Selected,
        }
    }
}

/// One member's final standing with its frozen work.
struct FinalStanding {
    participation_id: WorkspaceParticipationId,
    standing: MemberStanding,
    work: SuccessorWork,
}

/// One statement's verdict from the judgments `judgments_sql` reads for
/// its turn (those a COMPLETED verdict turn recorded): `None` without any,
/// else whether all four criteria are MET. Shared by the Team and the
/// Orchestrator selections.
pub(in crate::organization::governance) fn judged(
    connection: &Connection,
    judgments_sql: &str,
    statement_turn: Uuid,
) -> Result<Option<bool>, OperationsError> {
    let mut statement = connection.prepare(judgments_sql)?;
    let rows = statement
        .query_map(params![statement_turn.as_bytes()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if rows.is_empty() {
        return Ok(None);
    }
    let judgments = rows
        .iter()
        .map(|(criterion, judgment)| {
            Ok((
                Criterion::decode(criterion)?.policy(),
                Judgment::decode(judgment)?.policy(),
            ))
        })
        .collect::<Result<Vec<_>, OperationsError>>()?;
    Ok(Some(statement_accepted(judgments)))
}

/// A recorded statement as it counts: an act counts once its turn
/// finished with it, so a VALID statement only from a COMPLETED turn.
/// Shared by the Team and the Orchestrator selections.
pub(in crate::organization::governance) fn counted_statement(
    state: Option<&str>,
    turn_state: Option<&str>,
) -> Result<Option<StatementState>, OperationsError> {
    Ok(state
        .map(StatementState::decode)
        .transpose()?
        .filter(|statement| {
            *statement != StatementState::Valid || turn_state == Some(TurnState::Completed.as_str())
        }))
}

fn standings(
    connection: &Connection,
    selection_id: Uuid,
) -> Result<Vec<FinalStanding>, OperationsError> {
    let label = "organization successor selection member";
    let mut statement = connection.prepare(STANDINGS_SQL)?;
    let rows = statement
        .query_map(params![selection_id.as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                [
                    count(row, 1, label),
                    count(row, 2, label),
                    count(row, 3, label),
                    count(row, 4, label),
                ],
                row.get::<_, Option<String>>(5)?,
                row.get::<_, i64>(6)?,
                row.get::<_, Option<String>>(7)?,
                row.get::<_, Option<Vec<u8>>>(8)?,
                row.get::<_, Option<String>>(9)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut standings = Vec::with_capacity(rows.len());
    for (participation, sums, disqualified, joined, state, turn, turn_state) in rows {
        let [accepted_count, high, accepted_weight, assigned_weight] = sums;
        let work =
            SuccessorWork::from_sums(accepted_count?, high?, accepted_weight?, assigned_weight?)
                .map_err(invariant(label))?;
        let statement = counted_statement(state.as_deref(), turn_state.as_deref())?;
        let standing = match (joined == 1, disqualified.is_some(), statement, turn) {
            (false, ..) => MemberStanding::NotJoined,
            (true, true, ..) => MemberStanding::NotQualified,
            (true, false, None, _) => MemberStanding::NoStatement,
            (true, false, Some(StatementState::Declined), _) => MemberStanding::Declined,
            (true, false, Some(StatementState::Invalid), _) => MemberStanding::Invalid,
            (true, false, Some(StatementState::Valid), Some(turn)) => {
                if judged(connection, JUDGMENTS_SQL, decode_uuid(turn)?)?.unwrap_or(false) {
                    MemberStanding::Accepted
                } else {
                    MemberStanding::NotAccepted
                }
            }
            (true, false, Some(StatementState::Valid), None) => {
                return Err(OperationsError::Corrupt(label));
            }
        };
        standings.push(FinalStanding {
            participation_id: decode_participation(participation)?,
            standing,
            work,
        });
    }
    Ok(standings)
}

/// Rank the ACCEPTED members; returns the closing and the tied members.
fn rank(
    standings: &[FinalStanding],
) -> Result<(Closing, Vec<WorkspaceParticipationId>), OperationsError> {
    let label = "organization successor ranking";
    let accepted: Vec<&FinalStanding> = standings
        .iter()
        .filter(|standing| standing.standing == MemberStanding::Accepted)
        .collect();
    let candidates = accepted
        .iter()
        .map(|standing| {
            SuccessorCandidate::new(
                standing.participation_id.into_uuid().as_u128(),
                standing.work,
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(invariant(label))?;
    let find = |candidate_id: u128| {
        accepted
            .iter()
            .find(|standing| standing.participation_id.into_uuid().as_u128() == candidate_id)
            .map(|standing| standing.participation_id)
            .ok_or(OperationsError::Corrupt(label))
    };
    Ok(
        match rank_successor_candidates(&candidates).map_err(invariant(label))? {
            SuccessorRanking::Selected { candidate_id } => {
                (Closing::Selected(find(candidate_id)?), Vec::new())
            }
            SuccessorRanking::Leaderless(MeritLeaderlessReason::NoEligibleCandidate) => (
                Closing::NotSelected(SelectionNotSelectedReason::NoAcceptedCandidate),
                Vec::new(),
            ),
            SuccessorRanking::Leaderless(MeritLeaderlessReason::ExactTie { candidate_ids }) => (
                Closing::NotSelected(SelectionNotSelectedReason::ExactTie),
                candidate_ids
                    .into_iter()
                    .map(find)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
        },
    )
}

fn close(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
    closing: &Closing,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let (not_selected, void, selected) = match closing {
        // The deployed column has no TEAM_TOO_SMALL: it stores
        // LEADERSHIP_CHANGED, the real cause goes beside it.
        Closing::Voided(SelectionVoidReason::TeamTooSmall) => (
            None,
            Some(SelectionVoidReason::LeadershipChanged.as_str()),
            None,
        ),
        Closing::Voided(reason) => (None, Some(reason.as_str()), None),
        Closing::NotSelected(reason) => (Some(reason.as_str()), None, None),
        Closing::Selected(participation_id) => (None, None, Some(*participation_id)),
    };
    let after = selected
        .map(|_| {
            selection
                .leadership_revision_at_open
                .checked_add(1)
                .ok_or(OperationsError::Bounds(
                    "organization team leadership revision",
                ))
                .and_then(signed)
        })
        .transpose()?;
    let changed = tx.execute(
        CLOSE_SQL,
        params![
            selection.selection_id.as_bytes(),
            now_ms,
            closing.outcome().as_str(),
            not_selected,
            void,
            selected.map(|id| id.into_uuid().into_bytes()),
            after,
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt(
            "organization successor selection close",
        ));
    }
    if let Closing::Voided(cause @ SelectionVoidReason::TeamTooSmall) = closing {
        tx.execute(
            INSERT_VOID_CAUSE_SQL,
            params![
                selection.selection_id.as_bytes(),
                selection.organization_id.into_uuid().as_bytes(),
                cause.as_str(),
            ],
        )?;
    }
    Ok(())
}

/// Write the final standings, then close; returns the closing.
fn decide_ranked(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
    now_ms: i64,
) -> Result<Closing, OperationsError> {
    let standings = standings(tx, selection.selection_id)?;
    let (closing, tied) = rank(&standings)?;
    for standing in &standings {
        let selected = matches!(closing, Closing::Selected(id) if id == standing.participation_id);
        tx.execute(
            STAND_SQL,
            params![
                selection.selection_id.as_bytes(),
                standing.participation_id.into_uuid().as_bytes(),
                standing.standing.as_str(),
                i64::from(tied.contains(&standing.participation_id)),
                i64::from(selected),
            ],
        )?;
    }
    close(tx, selection, &closing, now_ms)?;
    Ok(closing)
}

/// Seat the selected member, or open the owner decision after the third
/// counted `NOT_SELECTED` round.
fn apply(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
    closing: &Closing,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let organization = selection.organization_id.into_uuid();
    let revision = signed(selection.leadership_revision_at_open)?;
    match closing {
        Closing::Selected(participation_id) => {
            let changed = tx.execute(
                SEAT_SUCCESSOR_SQL,
                params![
                    organization.as_bytes(),
                    selection.team_id.as_bytes(),
                    selection.selection_id.as_bytes(),
                    now_ms,
                    participation_id.into_uuid().as_bytes(),
                    revision,
                ],
            )?;
            if changed != 1 {
                return Err(OperationsError::Corrupt(
                    "organization successor leadership",
                ));
            }
            owner::supersede(
                tx,
                selection.organization_id,
                selection.team_id,
                &OwnerDecisionKind::SUCCESSOR,
                now_ms,
            )
        }
        Closing::NotSelected(_) => {
            let failures: i64 = tx.query_row(
                UNRESOLVED_FAILURES_SQL,
                params![
                    organization.as_bytes(),
                    selection.team_id.as_bytes(),
                    revision
                ],
                |row| row.get(0),
            )?;
            let stalled = OwnerDecisionKind::SuccessorSelectionStalled;
            if u64::try_from(failures).unwrap_or(0) < FAILED_ROUNDS_BEFORE_OWNER
                || owner::kept(
                    tx,
                    selection.organization_id,
                    selection.team_id,
                    stalled,
                    selection.leadership_revision_at_open,
                )?
                .is_some()
            {
                return Ok(());
            }
            owner::open(
                tx,
                selection.organization_id,
                selection.team_id,
                stalled,
                selection.leadership_revision_at_open,
                Some(selection.selection_id),
                now_ms,
            )
        }
        Closing::Voided(_) => Ok(()),
    }
}

/// Decide the OPEN selection of the Team when it is moot or due, with the
/// runs of the DISPATCHED turns that cancelled; `None` when there is none
/// or it is not due yet.
pub(super) fn decide(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<Option<SelectionDecision>, OperationsError> {
    let Some(selection) = open_selection(tx, organization_id, team_id)? else {
        return Ok(None);
    };
    let team = team_facts(tx, organization_id, team_id)?
        .ok_or(OperationsError::Corrupt("organization successor team"))?;
    let moot = if !team.active {
        Some(SelectionVoidReason::TeamRetired)
    } else if team.leadership_revision != selection.leadership_revision_at_open {
        Some(SelectionVoidReason::LeadershipChanged)
    } else if !team_may_have_leader(team.joined_members) {
        Some(SelectionVoidReason::TeamTooSmall)
    } else {
        None
    };
    let (closing, cancelled_runs) = if let Some(reason) = moot {
        let cancelled = cancel_waiting(
            tx,
            TurnScope::Selection(selection.selection_id),
            None,
            now_ms,
        )?;
        let closing = Closing::Voided(reason);
        close(tx, &selection, &closing, now_ms)?;
        (closing, cancelled)
    } else if now_ms >= selection.verification_deadline_ms || verification_settled(tx, &selection)?
    {
        let cancelled = cancel_waiting(
            tx,
            TurnScope::Selection(selection.selection_id),
            None,
            now_ms,
        )?;
        (decide_ranked(tx, &selection, now_ms)?, cancelled)
    } else {
        return Ok(None);
    };
    apply(tx, &selection, &closing, now_ms)?;
    Ok(Some(SelectionDecision {
        outcome: closing.outcome(),
        cancelled_runs,
    }))
}

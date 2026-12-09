//! Whether a selection is due, and opening it. A selection opens for an
//! ACTIVE Team whose leadership is LEADERLESS after a recall or a vacancy,
//! with no selection or stalled-selection decision OPEN, when the reopen
//! rule allows it, at least one member qualifies and a verifier is
//! available. Without a verifier an owner decision is opened instead,
//! unless the owner already chose to keep the Orchestrator at this
//! leadership revision.

use heterarchy_orchestration_policy::organization_governance::succession::{
    REOPEN_AFTER_MS, SuccessorPhase, team_may_have_leader,
};
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, params};
use crate::{OperationsError, WorkspaceParticipationId};

use super::super::super::mission::decode_uuid;
use super::super::super::types::OrganizationId;
use super::super::projection::count;
use super::owner;
use super::types::{
    DisqualifiedReason, OwnerDecisionKind, OwnerResolution, SuccessorStanding, SuccessorWaiting,
    SuccessorWaitingReason,
};
use super::work::{Inputs, MemberWork, TeamFacts, inputs, members, team_facts, verifier};

const OPEN_SELECTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT selection_id FROM ops_org_successor_selections WHERE organization_id=?1 AND team_id=?2 AND state='OPEN'",
)
.as_str();
const OPEN_MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_motions WHERE organization_id=?1 AND team_id=?2 AND state='OPEN')",
)
.as_str();
const LAST_ROUND_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT selection_id,round,closed_at_ms,inputs_member_revisions,inputs_decided_count FROM ops_org_successor_selections WHERE organization_id=?1 AND team_id=?2 AND leadership_revision_at_open=?3 ORDER BY round DESC LIMIT 1",
)
.as_str();
const LAST_RESOLUTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT resolution,opening_selection_id FROM ops_org_owner_decisions WHERE organization_id=?1 AND team_id=?2 AND kind='SUCCESSOR_SELECTION_STALLED' AND state='RESOLVED' AND leadership_revision_at_open=?3 ORDER BY sequence DESC LIMIT 1",
)
.as_str();
const INSERT_SELECTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_successor_selections(selection_id,organization_id,team_id,round,state,phase,leadership_revision_at_open,leadership_basis_at_open,excluded_participation_id,verifier_participation_id,inputs_member_revisions,inputs_decided_count,opened_at_ms,statements_deadline_ms,verification_deadline_ms) VALUES(?1,?2,?3,?4,'OPEN','STATEMENTS',?5,?6,?7,?8,?9,?10,?11,?12,?13)",
)
.as_str();
const INSERT_MEMBER_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_successor_selection_members(selection_id,participation_id,organization_id,joined_at_ms,excluded,accepted_count,high_difficulty_accepted_count,accepted_weight,assigned_weight,disqualified_reason,tied,selected) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,0,0)",
)
.as_str();

/// Everything a due selection freezes at open.
pub(super) struct Due {
    team: TeamFacts,
    round: u64,
    inputs: Inputs,
    members: Vec<MemberWork>,
    verifier: WorkspaceParticipationId,
}

pub(super) enum Assessment {
    Idle(SuccessorStanding),
    /// `WAITING_REOPEN` after a `NOT_SELECTED` round, and what for.
    Waiting(SuccessorWaiting),
    /// No verifier; `kept`: the owner chose to keep the Orchestrator at this
    /// leadership revision, so nobody is asked again.
    VerifierUnavailable {
        kept: bool,
    },
    Due(Due),
}

/// The newest round of the current leadership revision.
struct LastRound {
    selection_id: Uuid,
    round: u64,
    closed_at_ms: Option<i64>,
    inputs: Inputs,
}

fn last_round(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    leadership_revision: u64,
) -> Result<Option<LastRound>, OperationsError> {
    let label = "organization successor round";
    let row = connection
        .query_row(
            LAST_ROUND_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                signed(leadership_revision)?
            ],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    count(row, 1, label),
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            },
        )
        .optional()?;
    row.map(
        |(selection_id, round, closed_at_ms, member_revisions, decided_count)| {
            Ok(LastRound {
                selection_id: decode_uuid(selection_id)?,
                round: round?,
                closed_at_ms,
                inputs: Inputs {
                    member_revisions,
                    decided_count,
                },
            })
        },
    )
    .transpose()
}

/// Whether the owner's last answer at this leadership revision was RETRY
/// to the round `selection_id`.
fn retried(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    leadership_revision: u64,
    selection_id: Uuid,
) -> Result<bool, OperationsError> {
    let row = connection
        .query_row(
            LAST_RESOLUTION_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                signed(leadership_revision)?
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )
        .optional()?;
    let Some((resolution, opening)) = row else {
        return Ok(false);
    };
    Ok(
        OwnerResolution::decode(&resolution)? == OwnerResolution::Retry
            && decode_uuid(opening)? == selection_id,
    )
}

/// Reopen rule after a `NOT_SELECTED` round: changed inputs or
/// `REOPEN_AFTER_MS` after the close. RETRY to that round reopens now.
/// Once the owner kept the Orchestrator at this leadership revision, only
/// changed inputs reopen, for the rest of the revision: changed since the
/// owner's answer for the round it answered, since the last round's open
/// otherwise. `None` when a round may reopen, else what it waits for.
fn reopen_wait(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    leadership_revision: u64,
    last: &LastRound,
    now: Inputs,
    now_ms: i64,
) -> Result<Option<SuccessorWaiting>, OperationsError> {
    let stalled = OwnerDecisionKind::SuccessorSelectionStalled;
    if let Some(kept) = owner::kept(
        connection,
        organization_id,
        team_id,
        stalled,
        leadership_revision,
    )? {
        let baseline = if kept.answered == Some(last.selection_id) {
            kept.inputs
        } else {
            last.inputs
        };
        return Ok((now == baseline).then_some(SuccessorWaiting {
            reason: SuccessorWaitingReason::OrchestratorKept,
            reopen_at_ms: None,
        }));
    }
    if retried(
        connection,
        organization_id,
        team_id,
        leadership_revision,
        last.selection_id,
    )? {
        return Ok(None);
    }
    let closed_at_ms = last
        .closed_at_ms
        .ok_or(OperationsError::Corrupt("organization successor round"))?;
    let reopen_at = closed_at_ms.saturating_add(signed(REOPEN_AFTER_MS)?);
    Ok(
        (now == last.inputs && now_ms < reopen_at).then_some(SuccessorWaiting {
            reason: SuccessorWaitingReason::ReopenTimer,
            reopen_at_ms: Some(reopen_at),
        }),
    )
}

/// The successor standing of a Team and, when a selection is due, what it
/// would freeze. Reads only.
pub(super) fn assess(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<Assessment, OperationsError> {
    let organization = organization_id.into_uuid();
    let Some(team) = team_facts(connection, organization_id, team_id)? else {
        return Err(OperationsError::Corrupt("organization successor team"));
    };
    if !team.active || !team.successor_wanted {
        return Ok(Assessment::Idle(SuccessorStanding::NotApplicable));
    }
    let open = connection
        .query_row(
            OPEN_SELECTION_SQL,
            params![organization.as_bytes(), team_id.as_bytes()],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional()?;
    if open.is_some() {
        return Ok(Assessment::Idle(SuccessorStanding::SelectionOpen));
    }
    // Below the leader line the Orchestrator manages the Team: nothing
    // opens and the owner is not asked until it has grown back.
    if !team_may_have_leader(team.joined_members) {
        return Ok(Assessment::Idle(SuccessorStanding::TeamTooSmall));
    }
    // One governance subject per Team: a selection waits until the recall
    // step has voided the motion its leaderless Team made moot.
    let motion_open: bool = connection.query_row(
        OPEN_MOTION_SQL,
        params![organization.as_bytes(), team_id.as_bytes()],
        |row| row.get(0),
    )?;
    if motion_open {
        return Ok(Assessment::Idle(SuccessorStanding::SelectionDue));
    }
    let stalled = OwnerDecisionKind::SuccessorSelectionStalled;
    if owner::open_decision_id(connection, organization_id, team_id, stalled)?.is_some() {
        // Without a verifier no round can run: that decision replaces the
        // stall, unless the owner already kept the Orchestrator for it.
        if verifier(connection, organization_id, team_id, team.orchestrator)?.is_none()
            && owner::kept(
                connection,
                organization_id,
                team_id,
                OwnerDecisionKind::VerifierUnavailable,
                team.leadership_revision,
            )?
            .is_none()
        {
            return Ok(Assessment::VerifierUnavailable { kept: false });
        }
        return Ok(Assessment::Idle(SuccessorStanding::OwnerDecisionOpen));
    }
    let current = inputs(connection, organization_id, team_id)?;
    let last = last_round(
        connection,
        organization_id,
        team_id,
        team.leadership_revision,
    )?;
    if let Some(last) = &last
        && let Some(waiting) = reopen_wait(
            connection,
            organization_id,
            team_id,
            team.leadership_revision,
            last,
            current,
            now_ms,
        )?
    {
        return Ok(Assessment::Waiting(waiting));
    }
    let members = members(connection, organization_id, team_id, team.excluded)?;
    if !members.iter().any(|member| member.qualification.is_ok()) {
        return Ok(Assessment::Idle(SuccessorStanding::NoQualifiedMember));
    }
    let Some(verifier) = verifier(connection, organization_id, team_id, team.orchestrator)? else {
        let kept = owner::kept(
            connection,
            organization_id,
            team_id,
            OwnerDecisionKind::VerifierUnavailable,
            team.leadership_revision,
        )?;
        return Ok(Assessment::VerifierUnavailable {
            kept: kept.is_some(),
        });
    };
    Ok(Assessment::Due(Due {
        round: last.map_or(1, |last| last.round.saturating_add(1)),
        team,
        inputs: current,
        members,
        verifier,
    }))
}

/// The standing a read reports, and for `WAITING_REOPEN` what it waits
/// for. `OWNER_DECISION_OPEN` only with the decision row OPEN: a missing
/// verifier whose decision the driver has not opened yet is
/// `OWNER_DECISION_DUE`.
pub(in crate::organization::governance) fn standing(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<(SuccessorStanding, Option<SuccessorWaiting>), OperationsError> {
    Ok(
        match assess(connection, organization_id, team_id, now_ms)? {
            Assessment::Idle(standing) => (standing, None),
            Assessment::Waiting(waiting) => (SuccessorStanding::WaitingReopen, Some(waiting)),
            Assessment::VerifierUnavailable { kept: true } => (
                SuccessorStanding::WaitingReopen,
                Some(SuccessorWaiting {
                    reason: SuccessorWaitingReason::OrchestratorKept,
                    reopen_at_ms: None,
                }),
            ),
            Assessment::VerifierUnavailable { kept: false } => {
                let unavailable = OwnerDecisionKind::VerifierUnavailable;
                let opened =
                    owner::open_decision_id(connection, organization_id, team_id, unavailable)?;
                let standing = if opened.is_some() {
                    SuccessorStanding::OwnerDecisionOpen
                } else {
                    SuccessorStanding::OwnerDecisionDue
                };
                (standing, None)
            }
            Assessment::Due(_) => (SuccessorStanding::SelectionDue, None),
        },
    )
}

/// Selection identity: `UUIDv5(team, leadership revision, round)`.
pub(super) fn selection_id(team_id: Uuid, leadership_revision: u64, round: u64) -> Uuid {
    Uuid::new_v5(
        &team_id,
        format!("successor-selection:{leadership_revision}:{round}").as_bytes(),
    )
}

/// Insert the due selection and its qualification snapshot.
pub(super) fn open(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    due: &Due,
    now_ms: i64,
) -> Result<Uuid, OperationsError> {
    let label = "organization successor schedule";
    let organization = organization_id.into_uuid();
    let selection_id = selection_id(team_id, due.team.leadership_revision, due.round);
    let opened = u64::try_from(now_ms).map_err(|_| OperationsError::Bounds(label))?;
    let deadline = |phase: SuccessorPhase| {
        phase
            .deadline_ms(opened)
            .map_err(|_| OperationsError::Bounds(label))
            .and_then(signed)
    };
    tx.execute(
        INSERT_SELECTION_SQL,
        params![
            selection_id.as_bytes(),
            organization.as_bytes(),
            team_id.as_bytes(),
            signed(due.round)?,
            signed(due.team.leadership_revision)?,
            due.team.basis.as_str(),
            due.team.excluded.map(|id| id.into_uuid().into_bytes()),
            due.verifier.into_uuid().as_bytes(),
            due.inputs.member_revisions,
            due.inputs.decided_count,
            now_ms,
            deadline(SuccessorPhase::Statements)?,
            deadline(SuccessorPhase::Verification)?,
        ],
    )?;
    for member in &due.members {
        let work = member.work;
        tx.execute(
            INSERT_MEMBER_SQL,
            params![
                selection_id.as_bytes(),
                member.member.participation_id.into_uuid().as_bytes(),
                organization.as_bytes(),
                member.joined_at_ms,
                i64::from(member.excluded),
                signed(work.accepted_count())?,
                signed(work.high_difficulty_accepted_count())?,
                signed(work.accepted_weight())?,
                signed(work.assigned_weight())?,
                member
                    .qualification
                    .err()
                    .map(|reason| DisqualifiedReason::from_policy(reason).as_str()),
            ],
        )?;
    }
    Ok(selection_id)
}

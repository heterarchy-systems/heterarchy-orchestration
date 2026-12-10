//! The proceedings of an OPEN vote: planning the opinion and ballot turns
//! its phase needs, recording their acts from the raw replies, OPINIONS to
//! BALLOTS, and the settling of its acts at the close (INVALID acts, the
//! tally), each in the caller's one transaction. One implementation serves
//! both subjects (`Subject`): a Team recall and the Orchestrator's vote.
//! What differs is behind four hooks: the electorate (who needs a turn,
//! for which Team), the moot check, the mirror of a ballot act (the team
//! recall's motion ballot), and the close (the leadership change of a team
//! recall; `orchestrator::vote` for the Orchestrator). A legacy operator
//! motion is only closed here, at its deadline, with its original tally.

use heterarchy_orchestration_policy::organization_governance::recall::{
    BallotReply, RecallActCounts, RecallBallotChoice, RecallTally, RecallThresholds,
    parse_ballot_reply, parse_opinion_reply, tally_recall,
};
use uuid::Uuid;

use crate::OperationsError;
use crate::pg_db::{Connection, OptionalExtension, Transaction, params};

use super::super::super::invariant;
use super::super::super::mission::{decode_participation, decode_profile, decode_uuid};
use super::super::super::teams::load_team_view;
use super::super::super::types::{OrganizationError, OrganizationId};
use super::super::GovernanceContext;
use super::super::projection::{MotionRow, count, load_motion};
use super::super::succession::acts::{live_dispatched, turn_text_digest};
use super::super::succession::turns::{
    NewTurn, TurnRow, cancel_waiting, finish, insert_turn, latest, next_attempt, release_settled_at,
};
use super::super::succession::{PendingTurn, TurnRecorded, TurnScope, TurnState, TurnSubjectKind};
use super::super::tally::{Closing, apply_close, decide_legacy, moot};
use super::super::types::{MotionOutcome, MotionParticipant, MotionTally, MotionVoidReason};
use super::signals;
use super::types::{
    RecallActKind, RecallDecision, RecallInvalidCode, RecallPhase, RecallPlan,
    RecallSignalCloseReason,
};

const LABEL: &str = "organization recall";

const OPEN_RECALL_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT m.motion_id,p.phase,p.opinions_deadline_ms,p.ballots_deadline_ms,p.signal_id FROM ops_org_motions AS m LEFT JOIN ops_org_proceedings AS p ON p.motion_id=m.motion_id WHERE m.organization_id=?1 AND m.team_id=?2 AND m.state='OPEN'",
)
.as_str();
const LIVE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT p.phase,p.opinions_deadline_ms,p.ballots_deadline_ms FROM ops_org_proceedings AS p WHERE p.subject_id=?1 AND (EXISTS(SELECT 1 FROM ops_org_motions AS m WHERE m.motion_id=p.motion_id AND m.state='OPEN') OR EXISTS(SELECT 1 FROM ops_org_orchestrator_motions AS om WHERE om.motion_id=p.subject_id AND om.state='OPEN'))",
)
.as_str();
const PROCEEDINGS_ROW_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT phase,opinions_deadline_ms,ballots_deadline_ms,signal_id FROM ops_org_proceedings WHERE subject_id=?1",
)
.as_str();
/// Counted electors and excluded members, still the same JOINED members,
/// without an opinion, with their latest opinion turn.
const OPINION_NEEDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT e.participation_id,p.agent_profile_id,(SELECT g.attempt FROM ops_org_governance_turns AS g WHERE g.subject_kind='RECALL_OPINION' AND g.subject_id=e.motion_id AND g.actor_participation_id=e.participation_id ORDER BY g.attempt DESC LIMIT 1),(SELECT g.state FROM ops_org_governance_turns AS g WHERE g.subject_kind='RECALL_OPINION' AND g.subject_id=e.motion_id AND g.actor_participation_id=e.participation_id ORDER BY g.attempt DESC LIMIT 1),m.team_id FROM ops_org_motion_electorate AS e JOIN ops_org_motions AS m ON m.motion_id=e.motion_id JOIN ops_team_members AS t ON t.workspace_id=m.organization_id AND t.team_id=m.team_id AND t.participation_id=e.participation_id AND t.state='JOINED' AND t.joined_at_ms=e.joined_at_ms JOIN ops_workspace_participations AS p ON p.workspace_id=e.organization_id AND p.participation_id=e.participation_id WHERE e.motion_id=?1 AND (e.eligibility IN('TENURE','FINALIZED_PERFORMANCE') OR EXISTS(SELECT 1 FROM ops_org_proceeding_exclusions AS x WHERE x.subject_id=e.motion_id AND x.participation_id=e.participation_id)) AND NOT EXISTS(SELECT 1 FROM ops_org_proceeding_opinions AS o WHERE o.subject_id=e.motion_id AND o.participation_id=e.participation_id) ORDER BY e.participation_id",
)
.as_str();
/// Counted electors, still the same JOINED members, without a ballot act,
/// with their latest ballot turn.
const BALLOT_NEEDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT e.participation_id,p.agent_profile_id,(SELECT g.attempt FROM ops_org_governance_turns AS g WHERE g.subject_kind='RECALL_BALLOT' AND g.subject_id=e.motion_id AND g.actor_participation_id=e.participation_id ORDER BY g.attempt DESC LIMIT 1),(SELECT g.state FROM ops_org_governance_turns AS g WHERE g.subject_kind='RECALL_BALLOT' AND g.subject_id=e.motion_id AND g.actor_participation_id=e.participation_id ORDER BY g.attempt DESC LIMIT 1),m.team_id FROM ops_org_motion_electorate AS e JOIN ops_org_motions AS m ON m.motion_id=e.motion_id JOIN ops_team_members AS t ON t.workspace_id=m.organization_id AND t.team_id=m.team_id AND t.participation_id=e.participation_id AND t.state='JOINED' AND t.joined_at_ms=e.joined_at_ms JOIN ops_workspace_participations AS p ON p.workspace_id=e.organization_id AND p.participation_id=e.participation_id WHERE e.motion_id=?1 AND e.eligibility IN('TENURE','FINALIZED_PERFORMANCE') AND NOT EXISTS(SELECT 1 FROM ops_org_proceeding_ballot_acts AS a WHERE a.subject_id=e.motion_id AND a.participation_id=e.participation_id) ORDER BY e.participation_id",
)
.as_str();
/// Electors still the ACTIVE leader they were at open, without an
/// opinion, with their latest opinion turn and the Team they lead.
const ORCHESTRATOR_OPINION_NEEDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT e.participation_id,p.agent_profile_id,(SELECT g.attempt FROM ops_org_governance_turns AS g WHERE g.subject_kind='ORCHESTRATOR_OPINION' AND g.subject_id=e.motion_id AND g.actor_participation_id=e.participation_id ORDER BY g.attempt DESC LIMIT 1),(SELECT g.state FROM ops_org_governance_turns AS g WHERE g.subject_kind='ORCHESTRATOR_OPINION' AND g.subject_id=e.motion_id AND g.actor_participation_id=e.participation_id ORDER BY g.attempt DESC LIMIT 1),e.team_id FROM ops_org_orchestrator_electorate AS e JOIN ops_org_team_leadership AS l ON l.organization_id=e.organization_id AND l.team_id=e.team_id AND l.state='ACTIVE' AND l.revision=e.leadership_revision_at_open AND l.leader_participation_id=e.participation_id JOIN ops_workspace_participations AS p ON p.workspace_id=e.organization_id AND p.participation_id=e.participation_id WHERE e.motion_id=?1 AND NOT EXISTS(SELECT 1 FROM ops_org_proceeding_opinions AS o WHERE o.subject_id=e.motion_id AND o.participation_id=e.participation_id) ORDER BY e.participation_id",
)
.as_str();
/// COUNTED electors still the ACTIVE leader they were at open, without a
/// ballot act, with their latest ballot turn and the Team they lead.
const ORCHESTRATOR_BALLOT_NEEDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT e.participation_id,p.agent_profile_id,(SELECT g.attempt FROM ops_org_governance_turns AS g WHERE g.subject_kind='ORCHESTRATOR_BALLOT' AND g.subject_id=e.motion_id AND g.actor_participation_id=e.participation_id ORDER BY g.attempt DESC LIMIT 1),(SELECT g.state FROM ops_org_governance_turns AS g WHERE g.subject_kind='ORCHESTRATOR_BALLOT' AND g.subject_id=e.motion_id AND g.actor_participation_id=e.participation_id ORDER BY g.attempt DESC LIMIT 1),e.team_id FROM ops_org_orchestrator_electorate AS e JOIN ops_org_team_leadership AS l ON l.organization_id=e.organization_id AND l.team_id=e.team_id AND l.state='ACTIVE' AND l.revision=e.leadership_revision_at_open AND l.leader_participation_id=e.participation_id JOIN ops_workspace_participations AS p ON p.workspace_id=e.organization_id AND p.participation_id=e.participation_id WHERE e.motion_id=?1 AND e.standing='COUNTED' AND NOT EXISTS(SELECT 1 FROM ops_org_proceeding_ballot_acts AS a WHERE a.subject_id=e.motion_id AND a.participation_id=e.participation_id) ORDER BY e.participation_id",
)
.as_str();
/// First attempts are claimed before retries.
const PENDING_TURNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt,team_id FROM ops_org_governance_turns WHERE subject_id=?1 AND subject_kind IN(?3,?4) AND state='PENDING' AND (last_released_at_ms IS NULL OR last_released_at_ms<=?2) ORDER BY attempt,created_at_ms,turn_id",
)
.as_str();
const START_BALLOTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_proceedings SET phase='BALLOTS',ballots_started_at_ms=?2 WHERE subject_id=?1 AND phase='OPINIONS'",
)
.as_str();
const INSERT_OPINION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_proceeding_opinions(subject_id,participation_id,organization_id,turn_id,opinion,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6)",
)
.as_str();
const INSERT_ACT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_proceeding_ballot_acts(subject_id,participation_id,organization_id,turn_id,kind,reason,invalid_code,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
)
.as_str();
const INSERT_BALLOT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_motion_ballots(motion_id,voter_participation_id,request_id,sequence,choice,recorded_at_ms) VALUES(?1,?2,?3,(SELECT COALESCE(MAX(b.sequence),0)+1 FROM ops_org_motion_ballots AS b WHERE b.motion_id=?1),?4,?5)",
)
.as_str();
/// Counted electors without a ballot act, and whether they are still the
/// same JOINED member.
const TEAM_ELECTORS_WITHOUT_ACT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT e.participation_id,CASE WHEN t.state='JOINED' AND t.joined_at_ms=e.joined_at_ms THEN 1 ELSE 0 END FROM ops_org_motion_electorate AS e JOIN ops_org_motions AS m ON m.motion_id=e.motion_id LEFT JOIN ops_team_members AS t ON t.workspace_id=m.organization_id AND t.team_id=m.team_id AND t.participation_id=e.participation_id WHERE e.motion_id=?1 AND e.eligibility IN('TENURE','FINALIZED_PERFORMANCE') AND NOT EXISTS(SELECT 1 FROM ops_org_proceeding_ballot_acts AS a WHERE a.subject_id=e.motion_id AND a.participation_id=e.participation_id) ORDER BY e.participation_id",
)
.as_str();
/// COUNTED electors without a ballot act, and whether they are still the
/// ACTIVE leader they were at open.
const ORCHESTRATOR_ELECTORS_WITHOUT_ACT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT e.participation_id,CASE WHEN l.state='ACTIVE' AND l.revision=e.leadership_revision_at_open AND l.leader_participation_id=e.participation_id THEN 1 ELSE 0 END FROM ops_org_orchestrator_electorate AS e JOIN ops_org_team_leadership AS l ON l.organization_id=e.organization_id AND l.team_id=e.team_id WHERE e.motion_id=?1 AND e.standing='COUNTED' AND NOT EXISTS(SELECT 1 FROM ops_org_proceeding_ballot_acts AS a WHERE a.subject_id=e.motion_id AND a.participation_id=e.participation_id) ORDER BY e.participation_id",
)
.as_str();
/// An actor's turns on one subject, newest attempt first, with whether each
/// started.
const TURNS_OF_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT g.state,CASE WHEN g.run_id IS NULL OR EXISTS(SELECT 1 FROM ops_org_governance_turn_sweeps AS w WHERE w.turn_id=g.turn_id) THEN 0 ELSE 1 END FROM ops_org_governance_turns AS g WHERE g.subject_kind=?3 AND g.subject_id=?1 AND g.actor_participation_id=?2 ORDER BY g.attempt DESC",
)
.as_str();
const ACT_COUNTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT kind,COUNT(*) FROM ops_org_proceeding_ballot_acts WHERE subject_id=?1 GROUP BY kind",
)
.as_str();
const SET_NOT_RUN_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_proceedings SET void_cause='NOT_RUN' WHERE subject_id=?1 AND void_cause IS NULL",
)
.as_str();

/// The real schedule of an agent-driven vote.
#[derive(Clone, Copy)]
pub(in crate::organization::governance) struct Proceedings {
    pub(in crate::organization::governance) phase: RecallPhase,
    pub(in crate::organization::governance) opinions_deadline_ms: i64,
    pub(in crate::organization::governance) ballots_deadline_ms: i64,
    pub(in crate::organization::governance) signal_id: Option<Uuid>,
}

/// What the proceedings decide: a Team recall or the Orchestrator's vote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::organization::governance) enum Subject {
    TeamRecall {
        organization_id: OrganizationId,
        team_id: Uuid,
        motion_id: Uuid,
    },
    Orchestrator {
        organization_id: OrganizationId,
        motion_id: Uuid,
    },
}

impl Subject {
    const fn id(self) -> Uuid {
        match self {
            Self::TeamRecall { motion_id, .. } | Self::Orchestrator { motion_id, .. } => motion_id,
        }
    }

    const fn organization_id(self) -> OrganizationId {
        match self {
            Self::TeamRecall {
                organization_id, ..
            }
            | Self::Orchestrator {
                organization_id, ..
            } => organization_id,
        }
    }

    const fn scope(self) -> TurnScope {
        match self {
            Self::TeamRecall { motion_id, .. } => TurnScope::Motion(motion_id),
            Self::Orchestrator { motion_id, .. } => TurnScope::OrchestratorMotion(motion_id),
        }
    }

    const fn opinion_kind(self) -> TurnSubjectKind {
        match self {
            Self::TeamRecall { .. } => TurnSubjectKind::RecallOpinion,
            Self::Orchestrator { .. } => TurnSubjectKind::OrchestratorOpinion,
        }
    }

    const fn ballot_kind(self) -> TurnSubjectKind {
        match self {
            Self::TeamRecall { .. } => TurnSubjectKind::RecallBallot,
            Self::Orchestrator { .. } => TurnSubjectKind::OrchestratorBallot,
        }
    }

    /// Hook 1, the electorate: who still needs a turn of `kind`, each with
    /// the Team its turn carries.
    fn needs_sql(self, kind: TurnSubjectKind) -> &'static str {
        match (self, kind == self.opinion_kind()) {
            (Self::TeamRecall { .. }, true) => OPINION_NEEDS_SQL,
            (Self::TeamRecall { .. }, false) => BALLOT_NEEDS_SQL,
            (Self::Orchestrator { .. }, true) => ORCHESTRATOR_OPINION_NEEDS_SQL,
            (Self::Orchestrator { .. }, false) => ORCHESTRATOR_BALLOT_NEEDS_SQL,
        }
    }

    /// Hook 1, the electorate: counted electors without a ballot act.
    const fn electors_without_act_sql(self) -> &'static str {
        match self {
            Self::TeamRecall { .. } => TEAM_ELECTORS_WITHOUT_ACT_SQL,
            Self::Orchestrator { .. } => ORCHESTRATOR_ELECTORS_WITHOUT_ACT_SQL,
        }
    }

    /// Hook 2, the moot check: a moot subject is closed, never planned.
    fn moot(self, tx: &Transaction<'_>) -> Result<bool, OrganizationError> {
        match self {
            Self::TeamRecall {
                organization_id,
                team_id,
                motion_id,
            } => {
                let team = load_team_view(tx, organization_id, team_id)?
                    .ok_or(OrganizationError::TeamNotFound)?;
                let motion = load_motion(tx, organization_id, team_id, motion_id)?
                    .ok_or(OperationsError::Corrupt(LABEL))?;
                Ok(moot(&team, &motion).is_some())
            }
            // Never moot: an archived Organization has nothing open (the
            // archive command refuses a busy one), and no vote opens while
            // a replacement is PENDING, the only way the seat changes.
            Self::Orchestrator { .. } => Ok(false),
        }
    }

    /// Hook 3, the mirror of a ballot act: a team recall's motion ballot
    /// (request id = turn id); the Orchestrator's vote has none, its close
    /// guard counts the acts.
    fn mirror_ballot(
        self,
        tx: &Transaction<'_>,
        voter: Uuid,
        turn_id: Uuid,
        kind: RecallActKind,
        now_ms: i64,
    ) -> Result<(), OperationsError> {
        if let Self::TeamRecall { motion_id, .. } = self {
            tx.execute(
                INSERT_BALLOT_SQL,
                params![
                    motion_id.as_bytes(),
                    voter.as_bytes(),
                    turn_id.as_bytes(),
                    kind.as_str(),
                    now_ms,
                ],
            )?;
        }
        Ok(())
    }

    /// The subject of a DISPATCHED opinion or ballot turn.
    fn of_turn(row: &TurnRow) -> Result<Self, OperationsError> {
        match row.scope {
            TurnScope::Motion(motion_id) => Ok(Self::TeamRecall {
                organization_id: row.organization_id,
                team_id: row.team_id,
                motion_id,
            }),
            TurnScope::OrchestratorMotion(motion_id) => Ok(Self::Orchestrator {
                organization_id: row.organization_id,
                motion_id,
            }),
            TurnScope::Selection(_) | TurnScope::OrchestratorSelection(_) => {
                Err(OperationsError::Corrupt(LABEL))
            }
        }
    }
}

/// The subject's proceedings; `None` for a legacy motion.
pub(in crate::organization::governance) fn load_proceedings(
    connection: &Connection,
    subject_id: Uuid,
) -> Result<Option<Proceedings>, OperationsError> {
    connection
        .query_row(PROCEEDINGS_ROW_SQL, params![subject_id.as_bytes()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, Option<Vec<u8>>>(3)?,
            ))
        })
        .optional()?
        .map(
            |(phase, opinions_deadline_ms, ballots_deadline_ms, signal)| {
                Ok(Proceedings {
                    phase: RecallPhase::decode(&phase)?,
                    opinions_deadline_ms,
                    ballots_deadline_ms,
                    signal_id: signal.map(decode_uuid).transpose()?,
                })
            },
        )
        .transpose()
}

/// The Team's OPEN motion; `proceedings` is `None` for a legacy one.
struct OpenRecall {
    motion_id: Uuid,
    proceedings: Option<Proceedings>,
}

fn open_recall(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Option<OpenRecall>, OperationsError> {
    let row = connection
        .query_row(
            OPEN_RECALL_SQL,
            params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, Option<Vec<u8>>>(4)?,
                ))
            },
        )
        .optional()?;
    let Some((motion, phase, opinions, ballots, signal)) = row else {
        return Ok(None);
    };
    let proceedings = match (phase, opinions, ballots) {
        (Some(phase), Some(opinions_deadline_ms), Some(ballots_deadline_ms)) => Some(Proceedings {
            phase: RecallPhase::decode(&phase)?,
            opinions_deadline_ms,
            ballots_deadline_ms,
            signal_id: signal.map(decode_uuid).transpose()?,
        }),
        (None, None, None) => None,
        _ => return Err(OperationsError::Corrupt(LABEL)),
    };
    Ok(Some(OpenRecall {
        motion_id: decode_uuid(motion)?,
        proceedings,
    }))
}

/// Whether the vote phase a turn of `kind` needs still runs at `now_ms`.
pub(in crate::organization::governance) fn recall_phase_live(
    connection: &Connection,
    subject_id: Uuid,
    kind: TurnSubjectKind,
    now_ms: i64,
) -> Result<bool, OperationsError> {
    let row = connection
        .query_row(LIVE_SQL, params![subject_id.as_bytes()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })
        .optional()?;
    let Some((phase, opinions_deadline_ms, ballots_deadline_ms)) = row else {
        return Ok(false);
    };
    let phase = RecallPhase::decode(&phase)?;
    Ok(match kind {
        TurnSubjectKind::RecallOpinion | TurnSubjectKind::OrchestratorOpinion => {
            phase == RecallPhase::Opinions && now_ms < opinions_deadline_ms
        }
        TurnSubjectKind::RecallBallot | TurnSubjectKind::OrchestratorBallot => {
            phase == RecallPhase::Ballots && now_ms < ballots_deadline_ms
        }
        TurnSubjectKind::SuccessorStatement
        | TurnSubjectKind::SuccessorVerdict
        | TurnSubjectKind::OrchestratorStatement
        | TurnSubjectKind::OrchestratorVerdict => false,
    })
}

/// The turns of `kind` still needed, each with its actor's Team, and
/// whether one is waiting.
fn needs(
    tx: &Transaction<'_>,
    subject: Subject,
    kind: TurnSubjectKind,
) -> Result<(Vec<(NewTurn, Uuid)>, bool), OperationsError> {
    let mut statement = tx.prepare(subject.needs_sql(kind))?;
    let rows = statement
        .query_map(params![subject.id().as_bytes()], |row| {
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
    let mut needed = Vec::new();
    let mut waiting = false;
    for (participation, profile, attempt, state, team) in rows {
        let latest = latest(attempt, state)?;
        waiting |= matches!(
            latest,
            Some((_, TurnState::Pending | TurnState::Dispatched))
        );
        if let Some(attempt) = next_attempt(kind, latest) {
            needed.push((
                NewTurn {
                    kind,
                    subject_id: subject.id(),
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
    Ok((needed, waiting))
}

fn pending(
    tx: &Transaction<'_>,
    subject: Subject,
    now_ms: i64,
) -> Result<Vec<PendingTurn>, OperationsError> {
    let settled = release_settled_at(now_ms)?;
    let mut statement = tx.prepare(PENDING_TURNS_SQL)?;
    let rows = statement
        .query_map(
            params![
                subject.id().as_bytes(),
                settled,
                subject.opinion_kind().as_str(),
                subject.ballot_kind().as_str()
            ],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                    count(row, 5, LABEL),
                    row.get::<_, Vec<u8>>(6)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(turn, kind, subject_id, actor, profile, attempt, team)| {
            Ok(PendingTurn {
                turn_id: decode_uuid(turn)?,
                organization_id: subject.organization_id(),
                team_id: decode_uuid(team)?,
                scope: subject.scope(),
                subject_kind: TurnSubjectKind::decode(&kind)?,
                subject_id: decode_uuid(subject_id)?,
                actor: MotionParticipant {
                    participation_id: decode_participation(actor)?,
                    profile_id: decode_profile(profile)?,
                },
                attempt: attempt?,
            })
        })
        .collect()
}

/// End the opinions phase: cancel its waiting turns, then BALLOTS.
fn start_ballots(
    tx: &Transaction<'_>,
    subject: Subject,
    now_ms: i64,
) -> Result<Vec<Uuid>, OperationsError> {
    let cancelled = cancel_waiting(tx, subject.scope(), Some(subject.opinion_kind()), now_ms)?;
    if tx.execute(START_BALLOTS_SQL, params![subject.id().as_bytes(), now_ms])? != 1 {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(cancelled)
}

fn insert_needed(
    tx: &Transaction<'_>,
    subject: Subject,
    needed: &[(NewTurn, Uuid)],
    now_ms: i64,
) -> Result<(), OperationsError> {
    for (turn, team_id) in needed {
        insert_turn(
            tx,
            subject.organization_id(),
            *team_id,
            subject.scope(),
            turn,
            now_ms,
        )?;
    }
    Ok(())
}

/// Plan the turns the OPEN subject's phase needs. The opinions phase ends
/// at its deadline or once no opinion turn waits or can still be planned;
/// returns every PENDING turn of the subject not released within the
/// backoff, first attempts first.
pub(in crate::organization::governance) fn plan_subject(
    tx: &Transaction<'_>,
    subject: Subject,
    proceedings: Proceedings,
    now_ms: i64,
) -> Result<RecallPlan, OrganizationError> {
    if subject.moot(tx)? || now_ms >= proceedings.ballots_deadline_ms {
        return Ok(RecallPlan::default());
    }
    let mut phase = proceedings.phase;
    let mut cancelled_runs = Vec::new();
    if phase == RecallPhase::Opinions {
        let (needed, waiting) = needs(tx, subject, subject.opinion_kind())?;
        if now_ms >= proceedings.opinions_deadline_ms || (needed.is_empty() && !waiting) {
            cancelled_runs = start_ballots(tx, subject, now_ms)?;
            phase = RecallPhase::Ballots;
        } else {
            insert_needed(tx, subject, &needed, now_ms)?;
        }
    }
    if phase == RecallPhase::Ballots {
        insert_needed(
            tx,
            subject,
            &needs(tx, subject, subject.ballot_kind())?.0,
            now_ms,
        )?;
    }
    Ok(RecallPlan {
        pending: pending(tx, subject, now_ms)?,
        cancelled_runs,
    })
}

/// Plan the turns the Team's OPEN recall phase needs.
pub(super) fn plan(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<RecallPlan, OrganizationError> {
    let Some(OpenRecall {
        motion_id,
        proceedings: Some(proceedings),
    }) = open_recall(tx, organization_id, team_id)?
    else {
        return Ok(RecallPlan::default());
    };
    let subject = Subject::TeamRecall {
        organization_id,
        team_id,
        motion_id,
    };
    plan_subject(tx, subject, proceedings, now_ms)
}

/// Record an opinion turn's raw reply: COMPLETED with the opinion, or
/// MALFORMED with no act (an opinion turn is not retried after it).
pub(super) fn record_opinion(
    tx: &Transaction<'_>,
    turn: super::super::succession::DispatchedTurn,
    reply: &str,
    now_ms: i64,
) -> Result<TurnRecorded, OrganizationError> {
    let kinds = [
        TurnSubjectKind::RecallOpinion,
        TurnSubjectKind::OrchestratorOpinion,
    ];
    let Some(row) = live_dispatched(tx, turn, &kinds, now_ms)? else {
        return Ok(TurnRecorded::Dropped);
    };
    let digest = turn_text_digest(reply);
    let token = row.token.as_deref().unwrap_or_default();
    let (state, code) = match parse_opinion_reply(reply, token) {
        Ok(opinion) => {
            tx.execute(
                INSERT_OPINION_SQL,
                params![
                    row.subject_id.as_bytes(),
                    row.actor.participation_id.into_uuid().as_bytes(),
                    row.organization_id.into_uuid().as_bytes(),
                    row.turn_id.as_bytes(),
                    opinion,
                    now_ms,
                ],
            )?;
            (TurnState::Completed, None)
        }
        Err(defect) => (TurnState::Malformed, Some(defect.code())),
    };
    finish(
        tx,
        row.turn_id,
        TurnState::Dispatched,
        state,
        Some(&digest),
        code,
        now_ms,
    )?;
    Ok(TurnRecorded::Recorded)
}

const fn act_kind(choice: RecallBallotChoice) -> RecallActKind {
    match choice {
        RecallBallotChoice::Yes => RecallActKind::Yes,
        RecallBallotChoice::No => RecallActKind::No,
        RecallBallotChoice::Abstain => RecallActKind::Abstain,
    }
}

/// Record a ballot turn's raw reply: COMPLETED with the ballot act and its
/// subject's mirror, or MALFORMED with no act (the ballot gets its one
/// retry).
pub(super) fn record_ballot(
    tx: &Transaction<'_>,
    turn: super::super::succession::DispatchedTurn,
    reply: &str,
    now_ms: i64,
) -> Result<TurnRecorded, OrganizationError> {
    let kinds = [
        TurnSubjectKind::RecallBallot,
        TurnSubjectKind::OrchestratorBallot,
    ];
    let Some(row) = live_dispatched(tx, turn, &kinds, now_ms)? else {
        return Ok(TurnRecorded::Dropped);
    };
    let subject = Subject::of_turn(&row)?;
    let digest = turn_text_digest(reply);
    let token = row.token.as_deref().unwrap_or_default();
    let (state, code) = match parse_ballot_reply(reply, token) {
        Ok(BallotReply { choice, reason }) => {
            let kind = act_kind(choice);
            let voter = row.actor.participation_id.into_uuid();
            tx.execute(
                INSERT_ACT_SQL,
                params![
                    row.subject_id.as_bytes(),
                    voter.as_bytes(),
                    row.organization_id.into_uuid().as_bytes(),
                    Some(row.turn_id.into_bytes()),
                    kind.as_str(),
                    reason,
                    None::<String>,
                    now_ms,
                ],
            )?;
            subject.mirror_ballot(tx, voter, row.turn_id, kind, now_ms)?;
            (TurnState::Completed, None)
        }
        Err(defect) => (TurnState::Malformed, Some(defect.code())),
    };
    finish(
        tx,
        row.turn_id,
        TurnState::Dispatched,
        state,
        Some(&digest),
        code,
        now_ms,
    )?;
    Ok(TurnRecorded::Recorded)
}

/// Close-request identity of a system close: `UUIDv5(motion, "recall-close")`.
fn close_id(motion_id: Uuid) -> Uuid {
    Uuid::new_v5(&motion_id, b"recall-close")
}

/// How an actor's turns on one subject ended without an act, from the
/// newest attempt: the last started or skipped attempt decides; `None`
/// when none ever started (the work never ran). A turn started when it has
/// a run that reached an agent-side end; one the boot sweep LOST counts as
/// never started (a restart is no non-answer). The slice 5 rule, shared by
/// every scope that tells `NOT_RUN` from a turn that ran and produced
/// nothing.
pub(in crate::organization::governance) fn non_answer(
    connection: &Connection,
    kind: TurnSubjectKind,
    subject_id: Uuid,
    participation: &[u8],
) -> Result<Option<RecallInvalidCode>, OperationsError> {
    let mut statement = connection.prepare(TURNS_OF_SQL)?;
    let turns = statement
        .query_map(
            params![subject_id.as_bytes(), participation, kind.as_str()],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    for (state, started) in turns {
        let state = TurnState::decode(&state)?;
        match state {
            TurnState::Skipped => return Ok(Some(RecallInvalidCode::ActorSkipped)),
            TurnState::Malformed => return Ok(Some(RecallInvalidCode::MalformedReply)),
            _ if started == 1 => return Ok(Some(RecallInvalidCode::NoReply)),
            _ => {}
        }
    }
    Ok(None)
}

/// Record INVALID for every counted elector without a valid ballot whose
/// ballot turn started at least once or was skipped; an elector who left
/// its seat, or none of whose turns started, has no act.
fn record_invalid(
    tx: &Transaction<'_>,
    subject: Subject,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let mut statement = tx.prepare(subject.electors_without_act_sql())?;
    let electors = statement
        .query_map(params![subject.id().as_bytes()], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    for (participation, still) in electors {
        if still != 1 {
            continue;
        }
        if let Some(code) = non_answer(tx, subject.ballot_kind(), subject.id(), &participation)? {
            tx.execute(
                INSERT_ACT_SQL,
                params![
                    subject.id().as_bytes(),
                    participation,
                    subject.organization_id().into_uuid().as_bytes(),
                    None::<[u8; 16]>,
                    RecallActKind::Invalid.as_str(),
                    None::<String>,
                    code.as_str(),
                    now_ms,
                ],
            )?;
        }
    }
    Ok(())
}

fn act_counts(tx: &Transaction<'_>, subject_id: Uuid) -> Result<RecallActCounts, OperationsError> {
    let mut statement = tx.prepare(ACT_COUNTS_SQL)?;
    let rows = statement
        .query_map(params![subject_id.as_bytes()], |row| {
            Ok((row.get::<_, String>(0)?, count(row, 1, LABEL)))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut counts = RecallActCounts::default();
    for (kind, value) in rows {
        let value = usize::try_from(value?).map_err(|_| OperationsError::Corrupt(LABEL))?;
        match RecallActKind::decode(&kind)? {
            RecallActKind::Yes => counts.yes = value,
            RecallActKind::No => counts.no = value,
            RecallActKind::Abstain => counts.abstain = value,
            RecallActKind::Invalid => counts.invalid = value,
        }
    }
    Ok(counts)
}

/// The settled acts of a due vote.
pub(in crate::organization::governance) struct Settled {
    pub(in crate::organization::governance) tally: RecallTally,
    pub(in crate::organization::governance) acts: RecallActCounts,
    /// Runs of the DISPATCHED turns the close cancelled.
    pub(in crate::organization::governance) cancelled_runs: Vec<Uuid>,
}

/// The shared close of an OPEN, not moot subject: nothing yet while a
/// phase still runs; at the ballots deadline, or once no ballot turn waits
/// or can still be planned, its waiting turns are cancelled, the INVALID
/// acts recorded and its acts tallied against the frozen thresholds. The
/// subject applies the result (hook 4).
pub(in crate::organization::governance) fn settle(
    tx: &Transaction<'_>,
    subject: Subject,
    proceedings: Proceedings,
    thresholds: RecallThresholds,
    now_ms: i64,
) -> Result<Option<Settled>, OrganizationError> {
    let mut cancelled = Vec::new();
    if proceedings.phase == RecallPhase::Opinions {
        if now_ms < proceedings.ballots_deadline_ms {
            return Ok(None);
        }
        cancelled = start_ballots(tx, subject, now_ms)?;
    } else if now_ms < proceedings.ballots_deadline_ms {
        let (needed, waiting) = needs(tx, subject, subject.ballot_kind())?;
        if waiting || !needed.is_empty() {
            return Ok(None);
        }
    }
    cancelled.extend(cancel_waiting(tx, subject.scope(), None, now_ms)?);
    record_invalid(tx, subject, now_ms)?;
    let acts = act_counts(tx, subject.id())?;
    let tally = tally_recall(thresholds, acts).map_err(invariant("organization recall tally"))?;
    Ok(Some(Settled {
        tally,
        acts,
        cancelled_runs: cancelled,
    }))
}

/// Mark the subject's proceedings `NOT_RUN` beside its VOIDED close.
pub(in crate::organization::governance) fn set_not_run(
    tx: &Transaction<'_>,
    subject_id: Uuid,
) -> Result<(), OperationsError> {
    if tx.execute(SET_NOT_RUN_SQL, params![subject_id.as_bytes()])? != 1 {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(())
}

fn thresholds(motion: &MotionRow) -> Result<RecallThresholds, OperationsError> {
    let size = |value: u64| usize::try_from(value).map_err(|_| OperationsError::Corrupt(LABEL));
    Ok(RecallThresholds {
        electorate_count: size(motion.electorate_count)?,
        required_quorum: size(motion.required_quorum)?,
        minimum_yes_votes: size(motion.minimum_yes_votes)?,
    })
}

/// The tally counts of settled acts: absent includes INVALID and the
/// electors with no act.
pub(in crate::organization::governance) fn tally_counts(
    acts: RecallActCounts,
    electorate_count: u64,
) -> Result<MotionTally, OperationsError> {
    let cast = |value: usize| u64::try_from(value).map_err(|_| OperationsError::Corrupt(LABEL));
    let voted = acts.yes + acts.no + acts.abstain;
    Ok(MotionTally {
        yes_count: cast(acts.yes)?,
        no_count: cast(acts.no)?,
        abstain_count: cast(acts.abstain)?,
        absent_count: electorate_count
            .checked_sub(cast(voted)?)
            .ok_or(OperationsError::Corrupt(LABEL))?,
    })
}

/// Close the Team's OPEN recall when it is moot (voided, its signal
/// dismissed), when a legacy motion reached its deadline (its original
/// tally), or when an agent-driven one is settled: tallied, and the
/// leadership change applied, all in this transaction.
pub(super) fn close_due(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<Option<RecallDecision>, OrganizationError> {
    let Some(open) = open_recall(tx, organization_id, team_id)? else {
        return Ok(None);
    };
    let motion_id = open.motion_id;
    let team =
        load_team_view(tx, organization_id, team_id)?.ok_or(OrganizationError::TeamNotFound)?;
    let motion = load_motion(tx, organization_id, team_id, motion_id)?
        .ok_or(OperationsError::Corrupt(LABEL))?;
    let context = GovernanceContext {
        tx,
        organization_id,
        team: &team,
        motion_id,
        request_id: close_id(motion_id),
        now_ms,
    };
    let subject = Subject::TeamRecall {
        organization_id,
        team_id,
        motion_id,
    };
    let decision = |outcome, void_reason, cancelled_runs| RecallDecision {
        motion_id,
        outcome,
        void_reason,
        cancelled_runs,
    };
    let signal_id = open
        .proceedings
        .and_then(|proceedings| proceedings.signal_id);
    if let Some(reason) = moot(&team, &motion) {
        let cancelled = cancel_waiting(tx, subject.scope(), None, now_ms)?;
        apply_close(&context, &motion, &Closing::voided(reason))?;
        if let Some(signal_id) = signal_id {
            let close = if reason == MotionVoidReason::TeamRetired {
                RecallSignalCloseReason::TeamRetired
            } else {
                RecallSignalCloseReason::LeadershipChanged
            };
            signals::dismiss(tx, signal_id, close, now_ms)?;
        }
        return Ok(Some(decision(
            MotionOutcome::Voided,
            Some(reason),
            cancelled,
        )));
    }
    let Some(proceedings) = open.proceedings else {
        if now_ms < motion.deadline_at_ms {
            return Ok(None);
        }
        let closing = decide_legacy(&context, &motion)?;
        apply_close(&context, &motion, &closing)?;
        return Ok(Some(decision(closing.outcome, None, Vec::new())));
    };
    let Some(settled) = settle(tx, subject, proceedings, thresholds(&motion)?, now_ms)? else {
        return Ok(None);
    };
    let (outcome, void_reason) = apply_tally(&context, &motion, &settled, signal_id)?;
    Ok(Some(decision(outcome, void_reason, settled.cancelled_runs)))
}

/// Hook 4 for a team recall: write its close with the leadership change
/// and its signal's next state.
fn apply_tally(
    context: &GovernanceContext<'_, '_>,
    motion: &MotionRow,
    settled: &Settled,
    signal_id: Option<Uuid>,
) -> Result<(MotionOutcome, Option<MotionVoidReason>), OrganizationError> {
    let (tx, motion_id, now_ms) = (context.tx, context.motion_id, context.now_ms);
    let counts = tally_counts(settled.acts, motion.electorate_count)?;
    let closing = match settled.tally {
        RecallTally::NotRun => {
            // The motion row can only hold LEADERSHIP_CHANGED; the
            // proceedings carry the real cause.
            apply_close(
                context,
                motion,
                &Closing::voided(MotionVoidReason::LeadershipChanged),
            )?;
            set_not_run(tx, motion_id)?;
            if let Some(signal_id) = signal_id {
                signals::reopen_after_not_run(tx, signal_id, now_ms)?;
            }
            return Ok((MotionOutcome::Voided, Some(MotionVoidReason::NotRun)));
        }
        RecallTally::Recalled => Closing {
            outcome: MotionOutcome::Recalled,
            void_reason: None,
            tally: Some(counts),
            lockout_until_ms: None,
            transition: Some(motion.incumbent.ok_or(OperationsError::Corrupt(LABEL))?),
        },
        RecallTally::Retained => Closing {
            outcome: MotionOutcome::Retained,
            void_reason: None,
            tally: Some(counts),
            lockout_until_ms: None,
            transition: None,
        },
    };
    apply_close(context, motion, &closing)?;
    if let Some(signal_id) = signal_id {
        let reason = if closing.outcome == MotionOutcome::Recalled {
            RecallSignalCloseReason::Recalled
        } else {
            RecallSignalCloseReason::Retained
        };
        signals::close_opened(tx, signal_id, reason, now_ms)?;
    }
    Ok((closing.outcome, None))
}

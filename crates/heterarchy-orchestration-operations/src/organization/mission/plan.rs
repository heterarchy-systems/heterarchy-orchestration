//! Mission lifecycle and the evaluation plan: create and close a Mission,
//! publish immutable sealed plan versions, and start the head version.

use std::collections::BTreeSet;

use heterarchy_orchestration_policy::organization_governance::succession::MAX_OBLIGATION_STARS;
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, params};
use crate::{OperationsError, WorkspaceParticipationId};

use super::super::types::{
    OrganizationError, OrganizationId, OrganizationTeamLeadershipBasis,
    OrganizationTeamLeadershipState,
};
use super::types::{
    MAX_ACCEPTANCE_CRITERIA_BYTES, MAX_PLAN_CANDIDATES, MAX_PLAN_HORIZON_MS, MAX_PLAN_OBLIGATIONS,
    MissionCloseReason, MissionPlanState, MissionState, OrganizationMissionRejection as Rejection,
    PublishMissionPlan,
};
use super::{
    MissionContext, decode_count, decode_participation, decode_uuid, rejected, require_id,
    validate_text,
};

const SELECT_MISSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT purpose,state,close_reason,revision,created_at_ms,closed_at_ms FROM ops_org_missions WHERE organization_id=?1 AND team_id=?2 AND mission_id=?3",
)
.as_str();
const EXISTS_MISSION_ID_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_missions WHERE mission_id=?1)",
)
.as_str();
const EXISTS_OPEN_MISSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_missions WHERE organization_id=?1 AND team_id=?2 AND state='OPEN')",
)
.as_str();
const INSERT_MISSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_missions(mission_id,organization_id,team_id,purpose,state,close_reason,revision,create_request_id,created_at_ms,closed_at_ms) VALUES(?1,?2,?3,?4,'OPEN',NULL,1,?5,?6,NULL)",
)
.as_str();
const CLOSE_MISSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_missions SET state='CLOSED',close_reason=?2,revision=2,closed_at_ms=MAX(created_at_ms,?3) WHERE mission_id=?1 AND state='OPEN'",
)
.as_str();
const SELECT_PLAN_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT plan_id,state,head_revision,started_at_ms,fact_revision FROM ops_org_mission_plans WHERE mission_id=?1",
)
.as_str();
const EXISTS_PLAN_ID_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_mission_plans WHERE plan_id=?1)",
)
.as_str();
const SELECT_VERSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT t0_commit_at_ms,t1_submission_cutoff_ms,t2_checkpoint_ms,sealed FROM ops_org_mission_plan_versions WHERE plan_id=?1 AND revision=?2",
)
.as_str();
const INSERT_PLAN_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_plans(plan_id,mission_id,organization_id,team_id,state,head_revision,started_at_ms,start_request_id,fact_revision) VALUES(?1,?2,?3,?4,'DRAFT',1,NULL,NULL,0)",
)
.as_str();
const INSERT_VERSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_plan_versions(plan_id,revision,organization_id,mission_id,publish_request_id,t0_commit_at_ms,t1_submission_cutoff_ms,t2_checkpoint_ms,obligation_count,candidate_count,sealed) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,0)",
)
.as_str();
const INSERT_OBLIGATION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_obligations(plan_id,revision,obligation_id,organization_id,assignee_participation_id,weight,acceptance_criteria) VALUES(?1,?2,?3,?4,?5,?6,?7)",
)
.as_str();
const INSERT_CANDIDATE_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_candidates(plan_id,revision,participation_id,organization_id) VALUES(?1,?2,?3,?4)",
)
.as_str();
const SEAL_VERSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_mission_plan_versions SET sealed=1 WHERE plan_id=?1 AND revision=?2 AND sealed=0",
)
.as_str();
const ADVANCE_HEAD_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_mission_plans SET head_revision=head_revision+1 WHERE plan_id=?1 AND state='DRAFT' AND head_revision=?2",
)
.as_str();
const START_PLAN_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_mission_plans SET state='STARTED',started_at_ms=?3,start_request_id=?4,fact_revision=1 WHERE plan_id=?1 AND state='DRAFT' AND head_revision=?2",
)
.as_str();
const SELECT_CANDIDATE_IDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT participation_id FROM ops_org_mission_candidates WHERE plan_id=?1 AND revision=?2 ORDER BY participation_id",
)
.as_str();
const SELECT_ASSIGNEE_IDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT DISTINCT assignee_participation_id FROM ops_org_mission_obligations WHERE plan_id=?1 AND revision=?2",
)
.as_str();

/// One stored Mission row of a known Team.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MissionRow {
    pub(crate) purpose: String,
    pub(crate) state: MissionState,
    pub(crate) close_reason: Option<MissionCloseReason>,
    pub(crate) revision: u64,
    pub(crate) created_at_ms: i64,
    pub(crate) closed_at_ms: Option<i64>,
}

/// The plan header of one Mission. `head_revision` is the started revision
/// once the plan left DRAFT, because publishing after start is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PlanRow {
    pub(crate) plan_id: Uuid,
    pub(crate) state: MissionPlanState,
    pub(crate) head_revision: u64,
    pub(crate) started_at_ms: Option<i64>,
    pub(crate) fact_revision: u64,
}

/// The fixed timeline of one sealed plan version, in Unix milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VersionRow {
    /// T0: server time of the publish.
    pub(crate) t0_commit: i64,
    /// T1: common submission cutoff and due time of every obligation.
    pub(crate) t1_cutoff: i64,
    /// T2: decision checkpoint.
    pub(crate) t2_checkpoint: i64,
}

type RawMissionRow = (String, String, Option<String>, i64, i64, Option<i64>);
type RawPlanRow = (Vec<u8>, String, i64, Option<i64>, i64);

pub(crate) fn load_mission(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    mission_id: Uuid,
) -> Result<Option<MissionRow>, OperationsError> {
    let raw: Option<RawMissionRow> = connection
        .query_row(
            SELECT_MISSION_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                mission_id.as_bytes()
            ],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?;
    raw.map(
        |(purpose, state, close_reason, revision, created_at_ms, closed_at_ms)| {
            Ok(MissionRow {
                purpose,
                state: MissionState::decode(&state)?,
                close_reason: close_reason
                    .as_deref()
                    .map(MissionCloseReason::decode)
                    .transpose()?,
                revision: decode_count(revision, "organization mission revision")?,
                created_at_ms,
                closed_at_ms,
            })
        },
    )
    .transpose()
}

pub(crate) fn load_plan(
    connection: &Connection,
    mission_id: Uuid,
) -> Result<Option<PlanRow>, OperationsError> {
    let raw: Option<RawPlanRow> = connection
        .query_row(SELECT_PLAN_SQL, params![mission_id.as_bytes()], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .optional()?;
    raw.map(
        |(plan_id, state, head_revision, started_at_ms, fact_revision)| {
            Ok(PlanRow {
                plan_id: decode_uuid(plan_id)?,
                state: MissionPlanState::decode(&state)?,
                head_revision: decode_count(head_revision, "organization mission plan head")?,
                started_at_ms,
                fact_revision: decode_count(fact_revision, "organization mission fact revision")?,
            })
        },
    )
    .transpose()
}

/// The sealed head version of a plan; an unsealed or missing head is
/// corrupt because every publish seals before it commits.
pub(crate) fn load_version(
    connection: &Connection,
    plan: &PlanRow,
) -> Result<VersionRow, OperationsError> {
    let (t0, t1, t2, sealed): (i64, i64, i64, i64) = connection
        .query_row(
            SELECT_VERSION_SQL,
            params![plan.plan_id.as_bytes(), signed(plan.head_revision)?],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?
        .ok_or(OperationsError::Corrupt(
            "organization mission plan head version",
        ))?;
    if sealed != 1 {
        return Err(OperationsError::Corrupt(
            "organization mission plan head version unsealed",
        ));
    }
    Ok(VersionRow {
        t0_commit: t0,
        t1_cutoff: t1,
        t2_checkpoint: t2,
    })
}

fn participation_ids(
    connection: &Connection,
    sql: &str,
    plan: &PlanRow,
) -> Result<Vec<WorkspaceParticipationId>, OperationsError> {
    let mut statement = connection.prepare(sql)?;
    let raw = statement
        .query_map(
            params![plan.plan_id.as_bytes(), signed(plan.head_revision)?],
            |row| row.get::<_, Vec<u8>>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    raw.into_iter().map(decode_participation).collect()
}

/// The candidates of the plan's head version, ordered by participation.
pub(crate) fn candidate_ids(
    connection: &Connection,
    plan: &PlanRow,
) -> Result<Vec<WorkspaceParticipationId>, OperationsError> {
    participation_ids(connection, SELECT_CANDIDATE_IDS_SQL, plan)
}

/// The open Mission of the request, or the matching rejection.
pub(super) fn require_open_mission(
    context: &MissionContext<'_, '_>,
) -> Result<MissionRow, OrganizationError> {
    let mission = load_mission(
        context.tx,
        context.organization_id,
        context.team_id(),
        context.mission_id,
    )?
    .ok_or(rejected(Rejection::MissionNotFound))?;
    if mission.state != MissionState::Open {
        return Err(rejected(Rejection::MissionNotOpen));
    }
    Ok(mission)
}

/// The STARTED plan of the open Mission with its head version.
pub(super) fn require_started_plan(
    context: &MissionContext<'_, '_>,
) -> Result<(PlanRow, VersionRow), OrganizationError> {
    require_open_mission(context)?;
    let plan = load_plan(context.tx, context.mission_id)?
        .filter(|plan| plan.state == MissionPlanState::Started)
        .ok_or(rejected(Rejection::PlanNotStarted))?;
    let version = load_version(context.tx, &plan)?;
    Ok((plan, version))
}

fn insert_with_counts(value: usize, label: &'static str) -> Result<i64, OperationsError> {
    i64::try_from(value).map_err(|_| OperationsError::Bounds(label))
}

pub(super) fn create_mission(
    context: &MissionContext<'_, '_>,
    purpose: &str,
) -> Result<u64, OrganizationError> {
    let used: bool = context.tx.query_row(
        EXISTS_MISSION_ID_SQL,
        params![context.mission_id.as_bytes()],
        |row| row.get(0),
    )?;
    if used {
        return Err(rejected(Rejection::IdentityConflict));
    }
    let org_bytes = context.organization_id.into_uuid();
    let team_id = context.team_id();
    let open: bool = context.tx.query_row(
        EXISTS_OPEN_MISSION_SQL,
        params![org_bytes.as_bytes(), team_id.as_bytes()],
        |row| row.get(0),
    )?;
    if open {
        return Err(rejected(Rejection::MissionAlreadyOpen));
    }
    context.tx.execute(
        INSERT_MISSION_SQL,
        params![
            context.mission_id.as_bytes(),
            org_bytes.as_bytes(),
            team_id.as_bytes(),
            purpose,
            context.request_id.as_bytes(),
            context.now_ms,
        ],
    )?;
    Ok(1)
}

/// Close the Mission row; the trigger checks the reason against the plan or
/// Team state.
pub(super) fn close_row(
    context: &MissionContext<'_, '_>,
    reason: MissionCloseReason,
) -> Result<(), OrganizationError> {
    let changed = context.tx.execute(
        CLOSE_MISSION_SQL,
        params![
            context.mission_id.as_bytes(),
            reason.as_str(),
            context.now_ms
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt("organization mission close").into());
    }
    Ok(())
}

/// Explicit close: always for a retired Team; otherwise only before start.
pub(super) fn close_mission(context: &MissionContext<'_, '_>) -> Result<u64, OrganizationError> {
    require_open_mission(context)?;
    let reason = if context.team.team().state() == crate::TeamState::Retired {
        MissionCloseReason::TeamRetired
    } else {
        match load_plan(context.tx, context.mission_id)? {
            None => MissionCloseReason::AbandonedBeforeStart,
            Some(plan) if plan.state == MissionPlanState::Draft => {
                MissionCloseReason::AbandonedBeforeStart
            }
            Some(_) => return Err(rejected(Rejection::PlanAlreadyStarted)),
        }
    };
    close_row(context, reason)?;
    Ok(2)
}

/// Shape, bound and plan-consistency checks of a publish before any read.
pub(super) fn validate_publish(publish: &PublishMissionPlan) -> Result<(), OrganizationError> {
    require_id(publish.plan_id, "plan identity")?;
    if publish.obligations.is_empty() || publish.obligations.len() > MAX_PLAN_OBLIGATIONS {
        return Err(OrganizationError::InvalidInput("plan obligations"));
    }
    if publish.candidate_participation_ids.len() > MAX_PLAN_CANDIDATES {
        return Err(OrganizationError::InvalidInput("plan candidates"));
    }
    if publish.t1_submission_cutoff_ms < 0 || publish.t2_checkpoint_ms < 0 {
        return Err(OrganizationError::InvalidInput("plan timeline"));
    }
    let mut obligation_ids = BTreeSet::new();
    let mut assignees = BTreeSet::new();
    for obligation in &publish.obligations {
        require_id(obligation.obligation_id, "obligation identity")?;
        if !(1..=MAX_OBLIGATION_STARS).contains(&obligation.weight) {
            return Err(OrganizationError::InvalidInput("obligation weight"));
        }
        validate_text(
            &obligation.acceptance_criteria,
            MAX_ACCEPTANCE_CRITERIA_BYTES,
            "obligation acceptance criteria",
        )?;
        if !obligation_ids.insert(obligation.obligation_id) {
            return Err(rejected(Rejection::InvalidPlan("duplicate obligation id")));
        }
        assignees.insert(obligation.assignee_participation_id);
    }
    let mut candidates = BTreeSet::new();
    for candidate in &publish.candidate_participation_ids {
        if !candidates.insert(*candidate) {
            return Err(rejected(Rejection::InvalidPlan("duplicate candidate")));
        }
        if !assignees.contains(candidate) {
            return Err(rejected(Rejection::InvalidPlan(
                "candidate without an obligation",
            )));
        }
    }
    if publish.t2_checkpoint_ms < publish.t1_submission_cutoff_ms {
        return Err(rejected(Rejection::InvalidPlan(
            "decision checkpoint before submission cutoff",
        )));
    }
    Ok(())
}

/// Every assignee and candidate must be a JOINED member of the Team, and a
/// plan with candidates needs the initial (LEADERLESS, CREATED) leadership.
fn check_roster_and_leadership(
    context: &MissionContext<'_, '_>,
    assignees: impl IntoIterator<Item = WorkspaceParticipationId>,
    has_candidates: bool,
) -> Result<(), OrganizationError> {
    let joined: BTreeSet<_> = context
        .team
        .members()
        .iter()
        .map(crate::TeamMemberRecord::participation_id)
        .collect();
    if assignees
        .into_iter()
        .any(|assignee| !joined.contains(&assignee))
    {
        return Err(rejected(Rejection::AssigneeNotJoined));
    }
    let leadership = context.team.leadership();
    if has_candidates
        && (leadership.state() != OrganizationTeamLeadershipState::Leaderless
            || leadership.basis() != OrganizationTeamLeadershipBasis::Created)
    {
        return Err(rejected(Rejection::InitialMeritNotApplicable));
    }
    Ok(())
}

pub(super) fn publish_plan(
    context: &MissionContext<'_, '_>,
    publish: &PublishMissionPlan,
) -> Result<u64, OrganizationError> {
    require_open_mission(context)?;
    let existing = load_plan(context.tx, context.mission_id)?;
    let previous_head = match existing {
        None => {
            if publish.expected_plan_revision != 0 {
                return Err(rejected(Rejection::StalePlanRevision));
            }
            let used: bool = context.tx.query_row(
                EXISTS_PLAN_ID_SQL,
                params![publish.plan_id.as_bytes()],
                |row| row.get(0),
            )?;
            if used {
                return Err(rejected(Rejection::IdentityConflict));
            }
            None
        }
        Some(plan) => {
            if plan.plan_id != publish.plan_id {
                return Err(rejected(Rejection::PlanConflict));
            }
            if plan.state != MissionPlanState::Draft {
                return Err(rejected(Rejection::PlanAlreadyStarted));
            }
            if plan.head_revision != publish.expected_plan_revision {
                return Err(rejected(Rejection::StalePlanRevision));
            }
            Some(plan.head_revision)
        }
    };
    let revision = match previous_head {
        None => 1,
        Some(head) => head.checked_add(1).ok_or(OperationsError::Bounds(
            "organization mission plan revision",
        ))?,
    };
    if publish.t1_submission_cutoff_ms <= context.now_ms {
        return Err(rejected(Rejection::PlanTimelineInvalid));
    }
    if context
        .now_ms
        .checked_add(MAX_PLAN_HORIZON_MS)
        .is_none_or(|horizon| publish.t2_checkpoint_ms > horizon)
    {
        return Err(OrganizationError::InvalidInput("plan checkpoint horizon"));
    }
    check_roster_and_leadership(
        context,
        publish
            .obligations
            .iter()
            .map(|obligation| obligation.assignee_participation_id)
            .chain(publish.candidate_participation_ids.iter().copied()),
        !publish.candidate_participation_ids.is_empty(),
    )?;
    insert_version(context, publish, previous_head, revision)?;
    Ok(revision)
}

fn insert_version(
    context: &MissionContext<'_, '_>,
    publish: &PublishMissionPlan,
    previous_head: Option<u64>,
    revision: u64,
) -> Result<(), OrganizationError> {
    let tx = context.tx;
    let org_bytes = context.organization_id.into_uuid();
    let plan_bytes = publish.plan_id;
    let stored_revision = signed(revision)?;
    if previous_head.is_none() {
        tx.execute(
            INSERT_PLAN_SQL,
            params![
                plan_bytes.as_bytes(),
                context.mission_id.as_bytes(),
                org_bytes.as_bytes(),
                context.team_id().as_bytes(),
            ],
        )?;
    }
    tx.execute(
        INSERT_VERSION_SQL,
        params![
            plan_bytes.as_bytes(),
            stored_revision,
            org_bytes.as_bytes(),
            context.mission_id.as_bytes(),
            context.request_id.as_bytes(),
            context.now_ms,
            publish.t1_submission_cutoff_ms,
            publish.t2_checkpoint_ms,
            insert_with_counts(publish.obligations.len(), "plan obligations")?,
            insert_with_counts(publish.candidate_participation_ids.len(), "plan candidates")?,
        ],
    )?;
    for obligation in &publish.obligations {
        tx.execute(
            INSERT_OBLIGATION_SQL,
            params![
                plan_bytes.as_bytes(),
                stored_revision,
                obligation.obligation_id.as_bytes(),
                org_bytes.as_bytes(),
                obligation.assignee_participation_id.into_uuid().as_bytes(),
                signed(obligation.weight)?,
                obligation.acceptance_criteria.as_str(),
            ],
        )?;
    }
    for candidate in &publish.candidate_participation_ids {
        tx.execute(
            INSERT_CANDIDATE_SQL,
            params![
                plan_bytes.as_bytes(),
                stored_revision,
                candidate.into_uuid().as_bytes(),
                org_bytes.as_bytes(),
            ],
        )?;
    }
    if tx.execute(
        SEAL_VERSION_SQL,
        params![plan_bytes.as_bytes(), stored_revision],
    )? != 1
    {
        return Err(OperationsError::Corrupt("organization mission plan seal").into());
    }
    if let Some(head) = previous_head
        && tx.execute(
            ADVANCE_HEAD_SQL,
            params![plan_bytes.as_bytes(), signed(head)?],
        )? != 1
    {
        return Err(OperationsError::Corrupt("organization mission plan head advance").into());
    }
    Ok(())
}

pub(super) fn start_plan(
    context: &MissionContext<'_, '_>,
    expected_plan_revision: u64,
) -> Result<u64, OrganizationError> {
    require_open_mission(context)?;
    let plan =
        load_plan(context.tx, context.mission_id)?.ok_or(rejected(Rejection::StalePlanRevision))?;
    if plan.state != MissionPlanState::Draft {
        return Err(rejected(Rejection::PlanAlreadyStarted));
    }
    if plan.head_revision != expected_plan_revision {
        return Err(rejected(Rejection::StalePlanRevision));
    }
    let version = load_version(context.tx, &plan)?;
    if context.now_ms < version.t0_commit || context.now_ms >= version.t1_cutoff {
        return Err(rejected(Rejection::PlanStartOutsideWindow));
    }
    let candidates = candidate_ids(context.tx, &plan)?;
    let assignees = participation_ids(context.tx, SELECT_ASSIGNEE_IDS_SQL, &plan)?;
    check_roster_and_leadership(
        context,
        assignees.into_iter().chain(candidates.iter().copied()),
        !candidates.is_empty(),
    )?;
    let changed = context.tx.execute(
        START_PLAN_SQL,
        params![
            plan.plan_id.as_bytes(),
            signed(plan.head_revision)?,
            context.now_ms,
            context.request_id.as_bytes(),
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt("organization mission plan start").into());
    }
    Ok(1)
}

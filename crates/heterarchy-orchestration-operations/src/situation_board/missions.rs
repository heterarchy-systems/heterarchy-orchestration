//! Linked ACTIVE Organization Mission queries for the Situation Board.

use crate::OperationsError;
use crate::organization::OrganizationId;
use crate::organization::mission::{
    MissionCloseReason, MissionDispositionKind, MissionHoldReason, MissionPlanState, MissionState,
};
use crate::pg_db::{Connection, Row, params};

use super::{
    RECENT_CLOSED_MISSIONS_LIMIT, SituationBoardMissionRead, decode_uuid, max_activity,
    non_negative_ts, optional_non_negative_ts, query_limit, require_non_empty,
};

macro_rules! mission_select {
    ($tail:literal) => {
        concat!(
            "SELECT m.mission_id,m.team_id,t.name,m.purpose,m.state,m.close_reason,m.created_at_ms,m.closed_at_ms,p.state,p.started_at_ms,v.t0_commit_at_ms,v.t1_submission_cutoff_ms,v.t2_checkpoint_ms,(SELECT d.kind FROM ops_org_mission_dispositions AS d WHERE d.plan_id=p.plan_id ORDER BY d.sequence DESC LIMIT 1),(SELECT d.hold_reason FROM ops_org_mission_dispositions AS d WHERE d.plan_id=p.plan_id ORDER BY d.sequence DESC LIMIT 1),(SELECT MAX(s.submitted_at_ms) FROM ops_org_mission_submissions AS s WHERE s.plan_id=p.plan_id),(SELECT MAX(mv.recorded_at_ms) FROM ops_org_mission_verdicts AS mv WHERE mv.plan_id=p.plan_id),(SELECT MAX(cr.recorded_at_ms) FROM ops_org_mission_candidate_responses AS cr WHERE cr.plan_id=p.plan_id),(SELECT MAX(ce.recorded_at_ms) FROM ops_org_mission_candidate_evidence AS ce WHERE ce.plan_id=p.plan_id),(SELECT MAX(d.recorded_at_ms) FROM ops_org_mission_dispositions AS d WHERE d.plan_id=p.plan_id) FROM ops_org_missions AS m JOIN ops_teams AS t ON t.workspace_id=m.organization_id AND t.team_id=m.team_id LEFT JOIN ops_org_mission_plans AS p ON p.mission_id=m.mission_id LEFT JOIN ops_org_mission_plan_versions AS v ON v.plan_id=p.plan_id AND v.revision=p.head_revision ",
            $tail
        )
    };
}

const SELECT_OPEN_MISSIONS_SQL: &str = crate::static_sql::StaticSql::dml(mission_select!(
    "WHERE m.organization_id=?1 AND m.state='OPEN' ORDER BY m.created_at_ms ASC,m.mission_id ASC LIMIT ?2"
))
.as_str();

const SELECT_CLOSED_MISSIONS_SQL: &str = crate::static_sql::StaticSql::dml(mission_select!(
    "WHERE m.organization_id=?1 AND m.state='CLOSED' ORDER BY m.closed_at_ms DESC,m.mission_id ASC LIMIT ?2"
))
.as_str();

struct RawMissionRow {
    mission_id: Vec<u8>,
    team_id: Vec<u8>,
    team_name: String,
    purpose: String,
    state: String,
    close_reason: Option<String>,
    created_at_ms: i64,
    closed_at_ms: Option<i64>,
    plan_state: Option<String>,
    plan_started_at_ms: Option<i64>,
    plan_t0_commit_at_ms: Option<i64>,
    t1_submission_cutoff_ms: Option<i64>,
    t2_checkpoint_ms: Option<i64>,
    latest_disposition_kind: Option<String>,
    latest_hold_reason: Option<String>,
    max_submission_ms: Option<i64>,
    max_verdict_ms: Option<i64>,
    max_response_ms: Option<i64>,
    max_evidence_ms: Option<i64>,
    max_disposition_ms: Option<i64>,
}

fn read_raw_row(row: &Row<'_>) -> crate::pg_db::Result<RawMissionRow> {
    Ok(RawMissionRow {
        mission_id: row.get(0)?,
        team_id: row.get(1)?,
        team_name: row.get(2)?,
        purpose: row.get(3)?,
        state: row.get(4)?,
        close_reason: row.get(5)?,
        created_at_ms: row.get(6)?,
        closed_at_ms: row.get(7)?,
        plan_state: row.get(8)?,
        plan_started_at_ms: row.get(9)?,
        plan_t0_commit_at_ms: row.get(10)?,
        t1_submission_cutoff_ms: row.get(11)?,
        t2_checkpoint_ms: row.get(12)?,
        latest_disposition_kind: row.get(13)?,
        latest_hold_reason: row.get(14)?,
        max_submission_ms: row.get(15)?,
        max_verdict_ms: row.get(16)?,
        max_response_ms: row.get(17)?,
        max_evidence_ms: row.get(18)?,
        max_disposition_ms: row.get(19)?,
    })
}

fn decode_row(raw: RawMissionRow) -> Result<SituationBoardMissionRead, OperationsError> {
    let state = MissionState::parse(&raw.state)
        .ok_or(OperationsError::Corrupt("situation board mission state"))?;
    let close_reason = raw
        .close_reason
        .as_deref()
        .map(|val| {
            MissionCloseReason::parse(val).ok_or(OperationsError::Corrupt(
                "situation board mission close_reason",
            ))
        })
        .transpose()?;
    let plan_state = raw
        .plan_state
        .as_deref()
        .map(|val| {
            MissionPlanState::parse(val).ok_or(OperationsError::Corrupt(
                "situation board mission plan state",
            ))
        })
        .transpose()?;
    let latest_disposition_kind = raw
        .latest_disposition_kind
        .as_deref()
        .map(|val| {
            MissionDispositionKind::parse(val).ok_or(OperationsError::Corrupt(
                "situation board mission disposition kind",
            ))
        })
        .transpose()?;
    let latest_hold_reason = raw
        .latest_hold_reason
        .as_deref()
        .map(|val| {
            MissionHoldReason::parse(val).ok_or(OperationsError::Corrupt(
                "situation board mission hold reason",
            ))
        })
        .transpose()?;
    let created_at_ms = non_negative_ts(raw.created_at_ms, "situation board mission created_at")?;
    let closed_at_ms =
        optional_non_negative_ts(raw.closed_at_ms, "situation board mission closed_at")?;
    let plan_started =
        optional_non_negative_ts(raw.plan_started_at_ms, "situation board mission started_at")?;
    let plan_t0_commit = optional_non_negative_ts(
        raw.plan_t0_commit_at_ms,
        "situation board mission t0 commit",
    )?;
    let last_activity_at_ms = max_activity(
        created_at_ms,
        &[
            closed_at_ms,
            plan_started,
            plan_t0_commit,
            optional_non_negative_ts(raw.max_submission_ms, "situation board submission ts")?,
            optional_non_negative_ts(raw.max_verdict_ms, "situation board verdict ts")?,
            optional_non_negative_ts(raw.max_response_ms, "situation board response ts")?,
            optional_non_negative_ts(raw.max_evidence_ms, "situation board evidence ts")?,
            optional_non_negative_ts(raw.max_disposition_ms, "situation board disposition ts")?,
        ],
    );
    Ok(SituationBoardMissionRead {
        mission_id: decode_uuid(raw.mission_id)?,
        team_id: decode_uuid(raw.team_id)?,
        team_name: require_non_empty(raw.team_name, "situation board mission team name")?,
        purpose: require_non_empty(raw.purpose, "situation board mission purpose")?,
        state,
        close_reason,
        created_at_ms,
        closed_at_ms,
        last_activity_at_ms,
        plan_state,
        t1_submission_cutoff_ms: optional_non_negative_ts(
            raw.t1_submission_cutoff_ms,
            "situation board mission t1",
        )?,
        t2_checkpoint_ms: optional_non_negative_ts(
            raw.t2_checkpoint_ms,
            "situation board mission t2",
        )?,
        latest_disposition_kind,
        latest_hold_reason,
    })
}

fn query_missions(
    connection: &Connection,
    sql: &str,
    organization_id: OrganizationId,
    limit: i64,
) -> Result<Vec<SituationBoardMissionRead>, OperationsError> {
    let org = organization_id.into_uuid();
    let mut statement = connection.prepare(sql)?;
    let rows = statement
        .query_map(params![org.as_bytes(), limit], read_raw_row)?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    rows.into_iter().map(decode_row).collect()
}

pub(super) fn load(
    connection: &Connection,
    organization_id: OrganizationId,
    active_limit: i64,
) -> Result<(usize, Vec<SituationBoardMissionRead>), OperationsError> {
    let mut open = query_missions(
        connection,
        SELECT_OPEN_MISSIONS_SQL,
        organization_id,
        active_limit,
    )?;
    let open_count = open.len();
    let closed_limit = query_limit(RECENT_CLOSED_MISSIONS_LIMIT)?;
    let mut closed = query_missions(
        connection,
        SELECT_CLOSED_MISSIONS_SQL,
        organization_id,
        closed_limit,
    )?;
    open.append(&mut closed);
    Ok((open_count, open))
}

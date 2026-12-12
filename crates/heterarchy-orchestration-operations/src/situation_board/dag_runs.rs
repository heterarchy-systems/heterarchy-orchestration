//! Workspace DAG-run queries for the Situation Board.

use forge_domain::WorkspaceId;
use uuid::Uuid;

use crate::OperationsError;
use crate::dag_run::DagRunState;
use crate::pg_db::{Connection, Row, params};

use super::{
    RECENT_TERMINAL_DAG_RUNS_LIMIT, SituationBoardDagRunRead, decode_uuid, max_activity,
    non_negative_count, non_negative_ts, optional_non_negative_ts, optional_uuid, query_limit,
    require_non_empty,
};

macro_rules! dag_run_select {
    ($tail:literal) => {
        concat!(
            "SELECT r.dag_run_id,r.title,r.state,r.converged_commit_oid,r.created_at_ms,r.updated_at_ms,(SELECT MAX(e.created_at_ms) FROM ops_dag_run_events AS e WHERE e.dag_run_id=r.dag_run_id),(SELECT MAX(m.updated_at_ms) FROM ops_dag_run_members AS m WHERE m.dag_run_id=r.dag_run_id),(SELECT MAX(v.recorded_at_ms) FROM ops_dag_run_verdicts AS v WHERE v.dag_run_id=r.dag_run_id),(SELECT COUNT(*) FROM ops_dag_run_members AS m WHERE m.dag_run_id=r.dag_run_id AND m.member_state='WORKING'),(SELECT COUNT(*) FROM ops_dag_run_members AS m WHERE m.dag_run_id=r.dag_run_id AND m.member_state='SUSPENDED_QUOTA'),(SELECT COUNT(*) FROM ops_dag_run_members AS m WHERE m.dag_run_id=r.dag_run_id AND m.member_state='WAITING'),(SELECT COUNT(*) FROM ops_dag_run_members AS m WHERE m.dag_run_id=r.dag_run_id AND m.member_state='WAKE_QUEUED'),os.organization_id,ot.team_id,ot.name,lt.team_id,lt.name FROM ops_dag_runs AS r LEFT JOIN ops_org_dag_run_staffing AS os ON os.dag_run_id=r.dag_run_id LEFT JOIN ops_teams AS ot ON ot.workspace_id=os.organization_id AND ot.team_id=os.team_id LEFT JOIN ops_dag_run_organization_bindings AS lb ON lb.dag_run_id=r.dag_run_id LEFT JOIN ops_teams AS lt ON lt.workspace_id=lb.workspace_id AND lt.team_id=lb.team_id ",
            $tail
        )
    };
}

const SELECT_ACTIVE_DAG_RUNS_SQL: &str = crate::static_sql::StaticSql::dml(dag_run_select!(
    "WHERE r.workspace_id=?1 AND r.state IN('ACTIVE','CONVERGING','CANDIDATE_READY') ORDER BY r.created_at_ms ASC,r.dag_run_id ASC LIMIT ?2"
))
.as_str();

const SELECT_TERMINAL_DAG_RUNS_SQL: &str = crate::static_sql::StaticSql::dml(dag_run_select!(
    "WHERE r.workspace_id=?1 AND r.state IN('SETTLED','ABORTED') ORDER BY r.updated_at_ms DESC,r.dag_run_id ASC LIMIT ?2"
))
.as_str();

struct RawDagRunRow {
    dag_run_id: Vec<u8>,
    title: String,
    state: String,
    converged_commit_oid: Option<String>,
    created_at_ms: i64,
    updated_at_ms: i64,
    max_event_at_ms: Option<i64>,
    max_member_at_ms: Option<i64>,
    max_verdict_at_ms: Option<i64>,
    working_count: i64,
    suspended_quota_count: i64,
    waiting_count: i64,
    wake_queued_count: i64,
    staffed_organization_id: Option<Vec<u8>>,
    org_team_id: Option<Vec<u8>>,
    org_team_name: Option<String>,
    legacy_team_id: Option<Vec<u8>>,
    legacy_team_name: Option<String>,
}

fn read_raw_row(row: &Row<'_>) -> crate::pg_db::Result<RawDagRunRow> {
    Ok(RawDagRunRow {
        dag_run_id: row.get(0)?,
        title: row.get(1)?,
        state: row.get(2)?,
        converged_commit_oid: row.get(3)?,
        created_at_ms: row.get(4)?,
        updated_at_ms: row.get(5)?,
        max_event_at_ms: row.get(6)?,
        max_member_at_ms: row.get(7)?,
        max_verdict_at_ms: row.get(8)?,
        working_count: row.get(9)?,
        suspended_quota_count: row.get(10)?,
        waiting_count: row.get(11)?,
        wake_queued_count: row.get(12)?,
        staffed_organization_id: row.get(13)?,
        org_team_id: row.get(14)?,
        org_team_name: row.get(15)?,
        legacy_team_id: row.get(16)?,
        legacy_team_name: row.get(17)?,
    })
}

fn decode_team_pair(
    raw_id: Option<Vec<u8>>,
    raw_name: Option<String>,
) -> Result<Option<(Uuid, String)>, OperationsError> {
    match (raw_id, raw_name) {
        (Some(bytes), Some(name)) => Ok(Some((
            decode_uuid(bytes)?,
            require_non_empty(name, "situation board dag_run team name")?,
        ))),
        (None, None) => Ok(None),
        (Some(_), None) | (None, Some(_)) => {
            Err(OperationsError::Corrupt("situation board dag_run team"))
        }
    }
}

fn decode_row(raw: RawDagRunRow) -> Result<SituationBoardDagRunRead, OperationsError> {
    let created_at_ms = non_negative_ts(raw.created_at_ms, "situation board dag_run created_at")?;
    let updated_at_ms = non_negative_ts(raw.updated_at_ms, "situation board dag_run updated_at")?;
    let max_event = optional_non_negative_ts(raw.max_event_at_ms, "situation board dag_run event")?;
    let max_member =
        optional_non_negative_ts(raw.max_member_at_ms, "situation board dag_run member")?;
    let max_verdict =
        optional_non_negative_ts(raw.max_verdict_at_ms, "situation board dag_run verdict")?;
    let last_activity_at_ms = max_activity(
        created_at_ms,
        &[Some(updated_at_ms), max_event, max_member, max_verdict],
    );
    let org_team = decode_team_pair(raw.org_team_id, raw.org_team_name)?;
    let legacy_team = decode_team_pair(raw.legacy_team_id, raw.legacy_team_name)?;
    let (team_id, team_name) = match org_team.or(legacy_team) {
        Some((id, name)) => (Some(id), Some(name)),
        None => (None, None),
    };
    Ok(SituationBoardDagRunRead {
        dag_run_id: decode_uuid(raw.dag_run_id)?,
        title: require_non_empty(raw.title, "situation board dag_run title")?,
        state: DagRunState::parse(&raw.state)?,
        converged_commit_oid: raw.converged_commit_oid,
        created_at_ms,
        updated_at_ms,
        last_activity_at_ms,
        working_count: non_negative_count(raw.working_count, "situation board working count")?,
        suspended_quota_count: non_negative_count(
            raw.suspended_quota_count,
            "situation board quota count",
        )?,
        waiting_count: non_negative_count(raw.waiting_count, "situation board waiting count")?,
        wake_queued_count: non_negative_count(raw.wake_queued_count, "situation board wake count")?,
        staffed_organization_id: optional_uuid(raw.staffed_organization_id)?,
        team_id,
        team_name,
    })
}

fn query_runs(
    connection: &Connection,
    sql: &str,
    workspace_id: WorkspaceId,
    limit: i64,
) -> Result<Vec<SituationBoardDagRunRead>, OperationsError> {
    let ws = workspace_id.into_uuid();
    let mut statement = connection.prepare(sql)?;
    let rows = statement
        .query_map(params![ws.as_bytes(), limit], read_raw_row)?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    rows.into_iter().map(decode_row).collect()
}

pub(super) fn load(
    connection: &Connection,
    workspace_id: WorkspaceId,
    active_limit: i64,
) -> Result<(usize, Vec<SituationBoardDagRunRead>), OperationsError> {
    let mut active = query_runs(
        connection,
        SELECT_ACTIVE_DAG_RUNS_SQL,
        workspace_id,
        active_limit,
    )?;
    let active_count = active.len();
    let terminal_limit = query_limit(RECENT_TERMINAL_DAG_RUNS_LIMIT)?;
    let mut terminal = query_runs(
        connection,
        SELECT_TERMINAL_DAG_RUNS_SQL,
        workspace_id,
        terminal_limit,
    )?;
    active.append(&mut terminal);
    Ok((active_count, active))
}

//! Schema registration for native Organization tables.
//!
//! Every table is part of the canonical schema and is also created
//! `IF NOT EXISTS` for existing version-7 catalogs, the same sidecar pattern
//! the DAG-run Organization binding and acceptance tables use.

use crate::OperationsError;
use crate::pg_db::{Connection, OptionalExtension, Transaction};
use crate::static_sql::StaticSql;

macro_rules! org_registry_ddl {
    ($create:literal) => {
        concat!(
            $create,
            " ops_org_registry (organization_id BLOB PRIMARY KEY NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), display_name TEXT NOT NULL CHECK(length(display_name) BETWEEN 1 AND 128 AND length(trim(display_name))>=1), purpose TEXT NOT NULL CHECK(length(purpose)<=2048), state TEXT NOT NULL CHECK(state IN('ACTIVE','ARCHIVED')), orchestrator_participation_id BLOB NOT NULL CHECK(length(orchestrator_participation_id)=16 AND orchestrator_participation_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), create_request_id BLOB NOT NULL UNIQUE CHECK(length(create_request_id)=16 AND create_request_id!=zeroblob(16)), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms>=created_at_ms), FOREIGN KEY(organization_id,orchestrator_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
        )
    };
}

macro_rules! org_requests_ddl {
    ($create:literal) => {
        concat!(
            $create,
            " ops_org_requests (request_id BLOB PRIMARY KEY NOT NULL CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), operation TEXT NOT NULL CHECK(length(operation) BETWEEN 1 AND 48 AND ltrim(operation,'ABCDEFGHIJKLMNOPQRSTUVWXYZ_')=''), payload_digest BLOB NOT NULL CHECK(length(payload_digest)=32 AND payload_digest!=zeroblob(32)), actor_kind TEXT NOT NULL CHECK(actor_kind='OPERATOR'), acting_profile_id BLOB CHECK(acting_profile_id IS NULL OR (length(acting_profile_id)=16 AND acting_profile_id!=zeroblob(16))), result_revision INTEGER NOT NULL CHECK(result_revision>=1), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), CHECK(actor_kind!='OPERATOR' OR acting_profile_id IS NULL))"
        )
    };
}

macro_rules! org_team_settings_ddl {
    ($create:literal) => {
        concat!(
            $create,
            " ops_org_team_settings (organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), max_members INTEGER NOT NULL CHECK(max_members BETWEEN 2 AND 8), revision INTEGER NOT NULL CHECK(revision>=1), PRIMARY KEY(organization_id,team_id), FOREIGN KEY(organization_id,team_id) REFERENCES ops_teams(workspace_id,team_id))"
        )
    };
}

macro_rules! org_team_leadership_ddl {
    ($create:literal) => {
        concat!(
            $create,
            " ops_org_team_leadership (organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), state TEXT NOT NULL CHECK(state IN('LEADERLESS','ACTIVE')), leader_participation_id BLOB CHECK(leader_participation_id IS NULL OR (length(leader_participation_id)=16 AND leader_participation_id!=zeroblob(16))), revision INTEGER NOT NULL CHECK(revision>=1), basis TEXT NOT NULL CHECK(basis IN('CREATED','MERIT_SELECTED','RECALLED','SUCCESSOR','VACATED')), basis_ref BLOB CHECK(basis_ref IS NULL OR (length(basis_ref)=16 AND basis_ref!=zeroblob(16))), updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms>=0), PRIMARY KEY(organization_id,team_id), CHECK((state='LEADERLESS' AND leader_participation_id IS NULL) OR (state='ACTIVE' AND leader_participation_id IS NOT NULL)), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id), FOREIGN KEY(organization_id,leader_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
        )
    };
}

macro_rules! org_dag_run_staffing_ddl {
    ($create:literal) => {
        concat!(
            $create,
            " ops_org_dag_run_staffing (dag_run_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), run_workspace_id BLOB NOT NULL CHECK(length(run_workspace_id)=16 AND run_workspace_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), coordinator_kind TEXT NOT NULL CHECK(coordinator_kind IN('TEAM_LEADER','ORCHESTRATOR')), coordinator_participation_id BLOB NOT NULL CHECK(length(coordinator_participation_id)=16 AND coordinator_participation_id!=zeroblob(16)), team_revision INTEGER NOT NULL CHECK(team_revision>=1), team_leadership_revision INTEGER NOT NULL CHECK(team_leadership_revision>=1), org_revision INTEGER NOT NULL CHECK(org_revision>=1), roster_digest BLOB NOT NULL CHECK(length(roster_digest)=32 AND roster_digest!=zeroblob(32)), bound_at_ms INTEGER NOT NULL CHECK(bound_at_ms>=0), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id), FOREIGN KEY(organization_id,coordinator_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
        )
    };
}

macro_rules! org_dag_run_staffing_members_ddl {
    ($create:literal) => {
        concat!(
            $create,
            " ops_org_dag_run_staffing_members (dag_run_id BLOB NOT NULL REFERENCES ops_org_dag_run_staffing(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), participant_id BLOB NOT NULL CHECK(length(participant_id)=16 AND participant_id!=zeroblob(16)), role_kind TEXT NOT NULL CHECK(role_kind IN('COORDINATOR','WORKER')), PRIMARY KEY(dag_run_id,participation_id), UNIQUE(dag_run_id,participant_id))"
        )
    };
}

const ORG_REGISTRY_SQL: &str = StaticSql::ddl(org_registry_ddl!("CREATE TABLE")).as_str();
const ORG_REGISTRY_IF_NOT_EXISTS_SQL: &str =
    StaticSql::ddl(org_registry_ddl!("CREATE TABLE IF NOT EXISTS")).as_str();
const ORG_REQUESTS_SQL: &str = StaticSql::ddl(org_requests_ddl!("CREATE TABLE")).as_str();
const ORG_REQUESTS_IF_NOT_EXISTS_SQL: &str =
    StaticSql::ddl(org_requests_ddl!("CREATE TABLE IF NOT EXISTS")).as_str();
const ORG_TEAM_SETTINGS_SQL: &str = StaticSql::ddl(org_team_settings_ddl!("CREATE TABLE")).as_str();
const ORG_TEAM_SETTINGS_IF_NOT_EXISTS_SQL: &str =
    StaticSql::ddl(org_team_settings_ddl!("CREATE TABLE IF NOT EXISTS")).as_str();
const ORG_TEAM_LEADERSHIP_SQL: &str =
    StaticSql::ddl(org_team_leadership_ddl!("CREATE TABLE")).as_str();
const ORG_TEAM_LEADERSHIP_IF_NOT_EXISTS_SQL: &str =
    StaticSql::ddl(org_team_leadership_ddl!("CREATE TABLE IF NOT EXISTS")).as_str();
const ORG_DAG_RUN_STAFFING_SQL: &str =
    StaticSql::ddl(org_dag_run_staffing_ddl!("CREATE TABLE")).as_str();
const ORG_DAG_RUN_STAFFING_IF_NOT_EXISTS_SQL: &str =
    StaticSql::ddl(org_dag_run_staffing_ddl!("CREATE TABLE IF NOT EXISTS")).as_str();
const ORG_DAG_RUN_STAFFING_MEMBERS_SQL: &str =
    StaticSql::ddl(org_dag_run_staffing_members_ddl!("CREATE TABLE")).as_str();
const ORG_DAG_RUN_STAFFING_MEMBERS_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    org_dag_run_staffing_members_ddl!("CREATE TABLE IF NOT EXISTS"),
)
.as_str();

/// Canonical Organization tables in foreign-key order. They follow the Team,
/// participation and DAG-run tables they reference.
pub(crate) const fn schema_objects() -> &'static [(&'static str, &'static str, &'static str)] {
    &[
        ("table", "ops_org_registry", ORG_REGISTRY_SQL),
        ("table", "ops_org_requests", ORG_REQUESTS_SQL),
        ("table", "ops_org_team_settings", ORG_TEAM_SETTINGS_SQL),
        ("table", "ops_org_team_leadership", ORG_TEAM_LEADERSHIP_SQL),
        (
            "table",
            "ops_org_dag_run_staffing",
            ORG_DAG_RUN_STAFFING_SQL,
        ),
        (
            "table",
            "ops_org_dag_run_staffing_members",
            ORG_DAG_RUN_STAFFING_MEMBERS_SQL,
        ),
    ]
}

/// Canonical Mission tables, index and triggers. They follow
/// [`schema_objects`], whose tables they reference.
pub(crate) const fn mission_schema_objects() -> &'static [(&'static str, &'static str, &'static str)]
{
    super::mission::schema::schema_objects()
}

/// Canonical governance (recall and successor election) tables, index and
/// triggers. They follow [`mission_schema_objects`], whose tables they
/// reference.
pub(crate) const fn governance_schema_objects()
-> &'static [(&'static str, &'static str, &'static str)] {
    super::governance::schema::schema_objects()
}

pub(crate) fn create_schema(transaction: &Transaction<'_>) -> Result<(), OperationsError> {
    for &(_, _, sql) in schema_objects() {
        transaction.execute_batch(sql)?;
    }
    super::mission::schema::create_schema(transaction)?;
    super::governance::schema::create_schema(transaction)
}

/// Create the Organization, Mission and governance objects in an existing
/// version-7 catalog.
pub(crate) fn ensure_pg_sidecar_tables(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    for sql in [
        ORG_REGISTRY_IF_NOT_EXISTS_SQL,
        ORG_REQUESTS_IF_NOT_EXISTS_SQL,
        ORG_TEAM_SETTINGS_IF_NOT_EXISTS_SQL,
        ORG_TEAM_LEADERSHIP_IF_NOT_EXISTS_SQL,
        ORG_DAG_RUN_STAFFING_IF_NOT_EXISTS_SQL,
        ORG_DAG_RUN_STAFFING_MEMBERS_IF_NOT_EXISTS_SQL,
    ] {
        transaction.execute_batch(sql)?;
    }
    super::mission::schema::ensure_pg_sidecar_objects(transaction)?;
    super::governance::schema::ensure_pg_sidecar_objects(transaction)
}

/// The installed function body of one named trigger in the current schema.
const TRIGGER_SOURCE_SQL: &str = "SELECT p.prosrc FROM pg_catalog.pg_trigger tg JOIN pg_catalog.pg_class c ON c.oid=tg.tgrelid JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace JOIN pg_catalog.pg_proc p ON p.oid=tg.tgfoid WHERE n.nspname=current_schema() AND tg.tgname=$1 AND NOT tg.tgisinternal";
const TRIGGER_BODY_QUOTE: &str = "$ops_trig$";

/// The PL/pgSQL body the translated trigger DDL installs, if the translation
/// has the expected dollar-quoted form.
fn expected_trigger_source(sql: &str) -> Option<String> {
    let translated = crate::pg_db::translate::translate_statement(sql);
    let (_, rest) = translated.split_once(TRIGGER_BODY_QUOTE)?;
    let (body, _) = rest.split_once(TRIGGER_BODY_QUOTE)?;
    Some(body.to_owned())
}

/// The triggers of `objects` that are missing in the current schema or whose
/// installed body differs from the current translated DDL, with that DDL.
/// Re-running the DDL replaces the function and the trigger, so a later body
/// fix reaches an existing database.
pub(super) fn stale_triggers(
    connection: &Connection,
    objects: &'static [(&'static str, &'static str, &'static str)],
) -> Result<Vec<(&'static str, &'static str)>, OperationsError> {
    let mut stale = Vec::new();
    for &(kind, name, sql) in objects {
        if kind != "trigger" {
            continue;
        }
        let installed: Option<String> = connection
            .query_row_raw(TRIGGER_SOURCE_SQL, crate::pg_db::params![name], |row| {
                row.get(0)
            })
            .optional()?;
        let current = expected_trigger_source(sql);
        if installed.is_none() || current.is_none() || installed != current {
            stale.push((name, sql));
        }
    }
    Ok(stale)
}

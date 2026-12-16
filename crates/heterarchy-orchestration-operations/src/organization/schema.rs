//! Schema registration for native Organization tables.
//!
//! Every table is part of the canonical schema and is also created
//! `IF NOT EXISTS` for existing version-7 catalogs, the same sidecar pattern
//! the DAG-run Organization binding and acceptance tables use.

use std::collections::{BTreeMap, BTreeSet};

use crate::OperationsError;
use crate::pg_db::{Connection, Transaction};
use crate::static_sql::StaticSql;

macro_rules! org_registry_ddl {
    ($create:literal) => {
        concat!(
            $create,
            " ops_org_registry (organization_id BLOB PRIMARY KEY NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), display_name TEXT NOT NULL CHECK(length(display_name) BETWEEN 1 AND 128 AND length(trim(display_name))>=1), purpose TEXT NOT NULL CHECK(length(purpose)<=2048), state TEXT NOT NULL CHECK(state IN('ACTIVE','ARCHIVED')), orchestrator_participation_id BLOB NOT NULL CHECK(length(orchestrator_participation_id)=16 AND orchestrator_participation_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), create_request_id BLOB NOT NULL UNIQUE CHECK(length(create_request_id)=16 AND create_request_id!=zeroblob(16)), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms>=created_at_ms), FOREIGN KEY(organization_id,orchestrator_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
        )
    };
}

macro_rules! org_workspace_links_ddl {
    ($create:literal) => {
        concat!(
            $create,
            " ops_org_workspace_links (organization_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), workspace_id BLOB NOT NULL REFERENCES ops_workspace_scope_registry(workspace_id) CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), linked_at_ms INTEGER NOT NULL CHECK(linked_at_ms>=0), CHECK(organization_id!=workspace_id))"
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

macro_rules! org_team_member_personas_ddl {
    ($create:literal) => {
        concat!(
            $create,
            " ops_org_team_member_personas (organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), persona_skill_id TEXT NOT NULL CHECK(length(persona_skill_id) BETWEEN 1 AND 64), PRIMARY KEY(organization_id,team_id,participation_id), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id))"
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
const ORG_WORKSPACE_LINKS_SQL: &str =
    StaticSql::ddl(org_workspace_links_ddl!("CREATE TABLE")).as_str();
const ORG_WORKSPACE_LINKS_IF_NOT_EXISTS_SQL: &str =
    StaticSql::ddl(org_workspace_links_ddl!("CREATE TABLE IF NOT EXISTS")).as_str();
const ORG_WORKSPACE_LINKS_WORKSPACE_IDX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX ops_org_workspace_links_workspace_idx ON ops_org_workspace_links(workspace_id)",
)
.as_str();
const ORG_WORKSPACE_LINKS_WORKSPACE_IDX_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE INDEX IF NOT EXISTS ops_org_workspace_links_workspace_idx ON ops_org_workspace_links(workspace_id)",
)
.as_str();
const ORG_WORKSPACE_LINKS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_workspace_links_insert_guard BEFORE INSERT ON ops_org_workspace_links WHEN NEW.organization_id=NEW.workspace_id OR NOT EXISTS(SELECT 1 FROM ops_workspace_scope_registry s WHERE s.workspace_id=NEW.workspace_id AND s.state='ACTIVE') OR NOT EXISTS(SELECT 1 FROM ops_org_registry r WHERE r.organization_id=NEW.organization_id AND r.state='ACTIVE') OR EXISTS(SELECT 1 FROM ops_org_workspace_links l JOIN ops_org_registry r ON r.organization_id=l.organization_id WHERE l.workspace_id=NEW.workspace_id AND r.state='ACTIVE') BEGIN SELECT RAISE(ABORT,'organization workspace link'); END",
)
.as_str();
const ORG_WORKSPACE_LINKS_IMMUTABLE_UPDATE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_workspace_links_immutable_update BEFORE UPDATE ON ops_org_workspace_links BEGIN SELECT RAISE(ABORT,'immutable ops_org_workspace_links'); END",
)
.as_str();
const ORG_WORKSPACE_LINKS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_workspace_links_immutable_delete BEFORE DELETE ON ops_org_workspace_links BEGIN SELECT RAISE(ABORT,'immutable ops_org_workspace_links'); END",
)
.as_str();
/// `ARCHIVED` is final and immutable columns never move; a state change is
/// `ACTIVE -> ARCHIVED` leaving display name, purpose, seat and revision alone.
const ORG_REGISTRY_STATE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_registry_state_guard BEFORE UPDATE ON ops_org_registry WHEN OLD.state='ARCHIVED' OR NEW.organization_id!=OLD.organization_id OR NEW.create_request_id!=OLD.create_request_id OR NEW.created_at_ms!=OLD.created_at_ms OR (NEW.state!=OLD.state AND (OLD.state!='ACTIVE' OR NEW.state!='ARCHIVED' OR NEW.display_name!=OLD.display_name OR NEW.purpose!=OLD.purpose OR NEW.orchestrator_participation_id!=OLD.orchestrator_participation_id OR NEW.revision!=OLD.revision)) BEGIN SELECT RAISE(ABORT,'organization registry state transition'); END",
)
.as_str();
/// Organization staffing binds only an ACTIVE Organization linked to the run's
/// own Workspace.
const ORG_DAG_RUN_STAFFING_WORKSPACE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_dag_run_staffing_workspace_guard BEFORE INSERT ON ops_org_dag_run_staffing WHEN NOT EXISTS(SELECT 1 FROM ops_org_workspace_links l JOIN ops_org_registry r ON r.organization_id=l.organization_id WHERE l.organization_id=NEW.organization_id AND l.workspace_id=NEW.run_workspace_id AND r.state='ACTIVE') OR NOT EXISTS(SELECT 1 FROM ops_dag_runs dr WHERE dr.dag_run_id=NEW.dag_run_id AND dr.workspace_id=NEW.run_workspace_id) BEGIN SELECT RAISE(ABORT,'organization staffing workspace mismatch'); END",
)
.as_str();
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
const ORG_TEAM_MEMBER_PERSONAS_SQL: &str =
    StaticSql::ddl(org_team_member_personas_ddl!("CREATE TABLE")).as_str();
const ORG_TEAM_MEMBER_PERSONAS_IF_NOT_EXISTS_SQL: &str =
    StaticSql::ddl(org_team_member_personas_ddl!("CREATE TABLE IF NOT EXISTS")).as_str();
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

/// Canonical Organization tables, index and triggers in foreign-key order.
/// They follow the Workspace scope, Team, participation and DAG-run tables
/// they reference.
pub(crate) const fn schema_objects() -> &'static [(&'static str, &'static str, &'static str)] {
    &[
        ("table", "ops_org_registry", ORG_REGISTRY_SQL),
        ("table", "ops_org_workspace_links", ORG_WORKSPACE_LINKS_SQL),
        ("table", "ops_org_requests", ORG_REQUESTS_SQL),
        ("table", "ops_org_team_settings", ORG_TEAM_SETTINGS_SQL),
        ("table", "ops_org_team_leadership", ORG_TEAM_LEADERSHIP_SQL),
        (
            "table",
            "ops_org_team_member_personas",
            ORG_TEAM_MEMBER_PERSONAS_SQL,
        ),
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
        (
            "table",
            "ops_org_collab_sessions",
            crate::organization_collab::schema::COLLAB_SESSIONS_SQL,
        ),
        (
            "table",
            "ops_org_collab_team_runs",
            crate::organization_collab::schema::COLLAB_TEAM_RUNS_SQL,
        ),
        (
            "table",
            "ops_org_collab_packets",
            crate::organization_collab::schema::COLLAB_PACKETS_SQL,
        ),
        (
            "table",
            "ops_org_collab_delegation_receipts",
            crate::organization_collab::schema::COLLAB_DELEGATION_RECEIPTS_SQL,
        ),
        (
            "index",
            "ops_org_collab_sessions_org_idx",
            crate::organization_collab::schema::COLLAB_SESSIONS_ORG_IDX_SQL,
        ),
        (
            "index",
            "ops_org_workspace_links_workspace_idx",
            ORG_WORKSPACE_LINKS_WORKSPACE_IDX_SQL,
        ),
        (
            "trigger",
            "ops_org_workspace_links_insert_guard",
            ORG_WORKSPACE_LINKS_INSERT_GUARD_SQL,
        ),
        (
            "trigger",
            "ops_org_workspace_links_immutable_update",
            ORG_WORKSPACE_LINKS_IMMUTABLE_UPDATE_SQL,
        ),
        (
            "trigger",
            "ops_org_workspace_links_immutable_delete",
            ORG_WORKSPACE_LINKS_IMMUTABLE_DELETE_SQL,
        ),
        (
            "trigger",
            "ops_org_registry_state_guard",
            ORG_REGISTRY_STATE_GUARD_SQL,
        ),
        (
            "trigger",
            "ops_org_dag_run_staffing_workspace_guard",
            ORG_DAG_RUN_STAFFING_WORKSPACE_GUARD_SQL,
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

/// Create the Organization, Mission and governance tables and indexes in an
/// existing version-7 catalog, then re-create every Organization, Mission and
/// governance trigger that is missing or whose installed body differs from the
/// current DDL, after one catalog read for all of them. A second start
/// re-creates nothing. Rows are never rewritten.
pub(crate) fn ensure_pg_sidecar_tables(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    for sql in [
        ORG_REGISTRY_IF_NOT_EXISTS_SQL,
        ORG_WORKSPACE_LINKS_IF_NOT_EXISTS_SQL,
        ORG_REQUESTS_IF_NOT_EXISTS_SQL,
        ORG_TEAM_SETTINGS_IF_NOT_EXISTS_SQL,
        ORG_TEAM_LEADERSHIP_IF_NOT_EXISTS_SQL,
        ORG_TEAM_MEMBER_PERSONAS_IF_NOT_EXISTS_SQL,
        ORG_DAG_RUN_STAFFING_IF_NOT_EXISTS_SQL,
        ORG_DAG_RUN_STAFFING_MEMBERS_IF_NOT_EXISTS_SQL,
        ORG_WORKSPACE_LINKS_WORKSPACE_IDX_IF_NOT_EXISTS_SQL,
    ] {
        transaction.execute_batch(sql)?;
    }
    super::mission::schema::ensure_pg_sidecar_tables(transaction)?;
    super::governance::schema::ensure_pg_sidecar_tables(transaction)?;
    crate::organization_collab::schema::ensure_pg_sidecar_tables(transaction)?;
    let objects = [
        schema_objects(),
        mission_schema_objects(),
        governance_schema_objects(),
    ];
    for (_, sql) in stale_triggers(transaction, &objects)? {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}

/// Installed trigger names and function bodies on the named tables (a comma
/// separated list) of the current schema. The lookup goes through the
/// `(relname, relnamespace)` and `(tgrelid, tgname)` catalog indexes, so its
/// cost does not grow with the other schemas of the database.
const TRIGGER_SOURCES_SQL: &str = "SELECT tg.tgname::text,p.prosrc FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_class c ON c.relnamespace=n.oid JOIN pg_catalog.pg_trigger tg ON tg.tgrelid=c.oid JOIN pg_catalog.pg_proc p ON p.oid=tg.tgfoid WHERE n.nspname=current_schema() AND c.relname=ANY(string_to_array($1,',')::name[]) AND NOT tg.tgisinternal";
const TRIGGER_BODY_QUOTE: &str = "$ops_trig$";

/// The PL/pgSQL body the translated trigger DDL installs, if the translation
/// has the expected dollar-quoted form.
fn expected_trigger_source(sql: &str) -> Option<String> {
    let translated = crate::pg_db::translate::translate_statement(sql);
    let (_, rest) = translated.split_once(TRIGGER_BODY_QUOTE)?;
    let (body, _) = rest.split_once(TRIGGER_BODY_QUOTE)?;
    Some(body.to_owned())
}

/// The table a trigger DDL is declared `ON`.
fn trigger_table(sql: &str) -> Option<&str> {
    let (_, rest) = sql.split_once(" ON ")?;
    rest.split_whitespace().next()
}

/// The triggers of `object_sets` that are missing in the current schema or
/// whose installed body differs from the current translated DDL, with that
/// DDL, read with one catalog query. Re-running the DDL replaces the function
/// and the trigger, so a later body fix reaches an existing database.
pub(in crate::organization) fn stale_triggers(
    connection: &Connection,
    object_sets: &[&'static [(&'static str, &'static str, &'static str)]],
) -> Result<Vec<(&'static str, &'static str)>, OperationsError> {
    let triggers: Vec<(&'static str, &'static str)> = object_sets
        .iter()
        .flat_map(|objects| objects.iter())
        .filter(|(kind, _, _)| *kind == "trigger")
        .map(|&(_, name, sql)| (name, sql))
        .collect();
    let tables: BTreeSet<&str> = triggers
        .iter()
        .filter_map(|(_, sql)| trigger_table(sql))
        .collect();
    let tables = tables.into_iter().collect::<Vec<_>>().join(",");
    let mut installed = BTreeMap::new();
    for row in connection.query_rows_raw(TRIGGER_SOURCES_SQL, crate::pg_db::params![tables])? {
        let name: String = row.get(0)?;
        let source: String = row.get(1)?;
        installed.insert(name, source);
    }
    Ok(triggers
        .into_iter()
        .filter(|(name, sql)| {
            let current = expected_trigger_source(sql);
            current.is_none() || installed.get(*name) != current.as_ref()
        })
        .collect())
}

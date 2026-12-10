//! Canonical compile-time validated PostgreSQL statements for the logical Agent Session catalog.

use crate::static_sql::StaticSql;

pub(super) const SCHEMA_MIGRATIONS_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS orchestration_schema_migrations (
    component TEXT PRIMARY KEY NOT NULL,
    schema_version INTEGER NOT NULL CHECK(schema_version > 0),
    applied_at_ms BIGINT NOT NULL CHECK(applied_at_ms >= 0)
);",
)
.as_str();

pub(super) const SCHEMA_MIGRATIONS_EXISTS_SQL: &str = StaticSql::dml(
    "SELECT to_regclass(format('%I.orchestration_schema_migrations', current_schema())) IS NOT NULL",
)
.as_str();

pub(super) const SELECT_SCHEMA_VERSION_SQL: &str = StaticSql::dml(
    "SELECT schema_version FROM orchestration_schema_migrations WHERE component = $1",
)
.as_str();

pub(super) const UPSERT_SCHEMA_VERSION_SQL: &str = StaticSql::dml(
    "INSERT INTO orchestration_schema_migrations(component, schema_version, applied_at_ms)
VALUES ($1, $2, $3)
ON CONFLICT (component) DO UPDATE
SET schema_version = EXCLUDED.schema_version,
    applied_at_ms = EXCLUDED.applied_at_ms",
)
.as_str();

pub(super) const AGENT_SESSIONS_TABLE_EXISTS_SQL: &str =
    StaticSql::dml("SELECT to_regclass(format('%I.agent_sessions', current_schema())) IS NOT NULL")
        .as_str();

pub(super) const ADVISORY_LOCK_SQL: &str =
    StaticSql::dml("SELECT pg_advisory_xact_lock($1)").as_str();

pub(super) const AGENT_SESSIONS_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_sessions (
    session_id BYTEA PRIMARY KEY NOT NULL CHECK(octet_length(session_id) = 16),
    principal_kind BIGINT NOT NULL CHECK(principal_kind IN (0, 1, 2)),
    principal_id BYTEA NOT NULL CHECK(octet_length(principal_id) = 16),
    request_id BYTEA NOT NULL CHECK(octet_length(request_id) = 16),
    state BIGINT NOT NULL CHECK(state IN (1, 2)),
    created_at_ms BIGINT NOT NULL CHECK(created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK(updated_at_ms >= created_at_ms),
    revision BIGINT NOT NULL CHECK(revision > 0),
    UNIQUE(principal_kind, principal_id, request_id),
    CHECK((principal_kind = 0 AND principal_id = '\\x00000000000000000000000000000000'::bytea) OR principal_kind IN (1, 2))
);",
)
.as_str();

pub(super) const AGENT_SESSIONS_INDEX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX IF NOT EXISTS agent_sessions_state_updated_idx
ON agent_sessions(state, updated_at_ms DESC, session_id);",
)
.as_str();

pub(super) const MIGRATE_V1_TO_V2_SQL: &str = StaticSql::ddl(
    "DROP TRIGGER IF EXISTS agent_sessions_block_home_acceptance_update ON agent_sessions;
DROP TRIGGER IF EXISTS agent_sessions_block_home_acceptance_delete ON agent_sessions;
DROP TRIGGER IF EXISTS home_acceptance_session_pin_transition ON home_acceptance_session_pins;
DROP TRIGGER IF EXISTS home_acceptance_session_pin_no_delete ON home_acceptance_session_pins;
DROP FUNCTION IF EXISTS agent_sessions_block_home_acceptance_update_fn();
DROP FUNCTION IF EXISTS agent_sessions_block_home_acceptance_delete_fn();
DROP FUNCTION IF EXISTS home_acceptance_session_pin_transition_fn();
DROP FUNCTION IF EXISTS home_acceptance_session_pin_no_delete_fn();
DROP TABLE IF EXISTS home_acceptance_session_pins;",
)
.as_str();

pub(super) const SELECT_SESSION_ID_BY_REQUEST_SQL: &str = StaticSql::dml(
    "SELECT session_id
FROM agent_sessions
WHERE principal_kind = $1 AND principal_id = $2 AND request_id = $3",
)
.as_str();

pub(super) const SELECT_SESSION_ID_BY_REQUEST_ANY_PRINCIPAL_SQL: &str =
    StaticSql::dml("SELECT session_id FROM agent_sessions WHERE request_id = $1 LIMIT 1").as_str();

pub(super) const CLOSE_SESSION_SQL: &str = StaticSql::dml(
    "UPDATE agent_sessions
SET state = $1, updated_at_ms = $2, revision = $3
WHERE session_id = $4 AND principal_kind = $5 AND principal_id = $6
  AND revision = $7 AND state = $8",
)
.as_str();

pub(super) const INSERT_SESSION_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_sessions(
    session_id, principal_kind, principal_id, request_id, state,
    created_at_ms, updated_at_ms, revision
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (principal_kind, principal_id, request_id) DO NOTHING",
)
.as_str();

pub(super) const LOAD_SESSION_SQL: &str = StaticSql::dml(
    "SELECT session_id, principal_kind, principal_id, request_id, state,
       created_at_ms, updated_at_ms, revision
FROM agent_sessions WHERE session_id = $1",
)
.as_str();

pub(super) const LOAD_SESSION_FOR_UPDATE_SQL: &str = StaticSql::dml(
    "SELECT session_id, principal_kind, principal_id, request_id, state,
       created_at_ms, updated_at_ms, revision
FROM agent_sessions WHERE session_id = $1 FOR UPDATE",
)
.as_str();

pub(super) const PROBE_SESSION_CATALOG_SQL: &str = StaticSql::dml("SELECT 1::int4").as_str();

pub(super) const SELECT_BACKEND_PID_SQL: &str = StaticSql::dml("SELECT pg_backend_pid()").as_str();

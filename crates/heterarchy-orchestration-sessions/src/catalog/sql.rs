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

pub(super) const HOME_ACCEPTANCE_PINS_TABLE_EXISTS_SQL: &str = StaticSql::dml(
    "SELECT to_regclass(format('%I.home_acceptance_session_pins', current_schema())) IS NOT NULL",
)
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

pub(super) const HOME_ACCEPTANCE_PINS_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS home_acceptance_session_pins (
    acceptance_id BYTEA PRIMARY KEY NOT NULL CHECK(octet_length(acceptance_id) = 16),
    issuer_id BYTEA NOT NULL CHECK(octet_length(issuer_id) = 16),
    session_id BYTEA NOT NULL CHECK(octet_length(session_id) = 16),
    held_session_id BYTEA CHECK(held_session_id IS NULL OR octet_length(held_session_id) = 16)
        REFERENCES agent_sessions(session_id),
    principal_kind BIGINT NOT NULL CHECK(principal_kind IN (0, 1, 2)),
    principal_id BYTEA NOT NULL CHECK(octet_length(principal_id) = 16),
    session_revision BIGINT NOT NULL CHECK(session_revision > 0),
    request_digest BYTEA NOT NULL CHECK(octet_length(request_digest) = 32),
    request_snapshot BYTEA NOT NULL CHECK(octet_length(request_snapshot) BETWEEN 1 AND 320),
    state BIGINT NOT NULL CHECK(state IN (0, 1, 2)),
    created_at_ms BIGINT NOT NULL CHECK(created_at_ms >= 0),
    held_at_ms BIGINT CHECK(held_at_ms IS NULL OR held_at_ms >= 0),
    source_outcome_kind BIGINT CHECK(source_outcome_kind IS NULL OR source_outcome_kind IN (1, 2)),
    source_payload_digest BYTEA CHECK(source_payload_digest IS NULL OR octet_length(source_payload_digest) = 32),
    source_observed_at_ms BIGINT CHECK(source_observed_at_ms IS NULL OR source_observed_at_ms >= 0),
    operations_resolution_digest BYTEA CHECK(operations_resolution_digest IS NULL OR octet_length(operations_resolution_digest) = 32),
    operations_admission_id BYTEA CHECK(operations_admission_id IS NULL OR octet_length(operations_admission_id) = 16),
    operations_admission_digest BYTEA CHECK(operations_admission_digest IS NULL OR octet_length(operations_admission_digest) = 32),
    operations_held_at_ms BIGINT CHECK(operations_held_at_ms IS NULL OR operations_held_at_ms >= 0),
    resolved_at_ms BIGINT CHECK(resolved_at_ms IS NULL OR resolved_at_ms >= created_at_ms),
    CHECK((principal_kind = 0 AND principal_id = '\\x00000000000000000000000000000000'::bytea) OR principal_kind IN (1, 2)),
    CHECK((operations_admission_id IS NULL AND operations_admission_digest IS NULL AND operations_held_at_ms IS NULL)
       OR (operations_admission_id IS NOT NULL AND operations_admission_digest IS NOT NULL AND operations_held_at_ms IS NOT NULL)),
    CHECK(
      (state = 0 AND held_session_id IS NOT NULL AND held_session_id = session_id
        AND held_at_ms IS NOT NULL AND held_at_ms = created_at_ms
        AND source_outcome_kind IS NULL AND source_payload_digest IS NULL AND source_observed_at_ms IS NULL
        AND operations_resolution_digest IS NULL AND operations_admission_id IS NULL
        AND operations_admission_digest IS NULL AND operations_held_at_ms IS NULL AND resolved_at_ms IS NULL)
      OR
      (state = 1 AND held_session_id IS NOT NULL AND held_session_id = session_id
        AND held_at_ms IS NOT NULL AND held_at_ms = created_at_ms
        AND source_outcome_kind = 1 AND source_payload_digest IS NOT NULL AND source_observed_at_ms IS NOT NULL
        AND operations_resolution_digest IS NOT NULL AND operations_admission_id IS NOT NULL
        AND operations_admission_digest IS NOT NULL AND operations_held_at_ms = held_at_ms
        AND resolved_at_ms IS NOT NULL)
      OR
      (state = 2 AND source_outcome_kind = 2 AND source_payload_digest IS NOT NULL
        AND source_observed_at_ms IS NOT NULL AND operations_resolution_digest IS NOT NULL
        AND resolved_at_ms IS NOT NULL
        AND ((held_session_id IS NULL AND held_at_ms IS NULL AND operations_held_at_ms IS NULL)
          OR (held_session_id IS NOT NULL AND held_session_id = session_id
            AND held_at_ms IS NOT NULL AND held_at_ms = created_at_ms
            AND (operations_admission_id IS NULL OR operations_held_at_ms = held_at_ms))))
    )
);",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_ACTIVE_SESSION_INDEX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX IF NOT EXISTS home_acceptance_session_active_idx
ON home_acceptance_session_pins(session_id, acceptance_id) WHERE state = 0;",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_PENDING_ISSUER_INDEX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX IF NOT EXISTS home_acceptance_session_pending_idx
ON home_acceptance_session_pins(issuer_id, acceptance_id) WHERE state = 0;",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_PIN_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION home_acceptance_session_pin_transition_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state <> 0 OR NEW.state NOT IN (1, 2)
      OR NEW.acceptance_id IS DISTINCT FROM OLD.acceptance_id
      OR NEW.issuer_id IS DISTINCT FROM OLD.issuer_id
      OR NEW.session_id IS DISTINCT FROM OLD.session_id
      OR NEW.held_session_id IS DISTINCT FROM OLD.held_session_id
      OR NEW.principal_kind IS DISTINCT FROM OLD.principal_kind
      OR NEW.principal_id IS DISTINCT FROM OLD.principal_id
      OR NEW.session_revision IS DISTINCT FROM OLD.session_revision
      OR NEW.request_digest IS DISTINCT FROM OLD.request_digest
      OR NEW.request_snapshot IS DISTINCT FROM OLD.request_snapshot
      OR NEW.created_at_ms IS DISTINCT FROM OLD.created_at_ms
      OR NEW.held_at_ms IS DISTINCT FROM OLD.held_at_ms
      OR NEW.resolved_at_ms IS NULL THEN
        RAISE EXCEPTION 'Home acceptance Session pin is immutable';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS home_acceptance_session_pin_transition ON home_acceptance_session_pins;
CREATE TRIGGER home_acceptance_session_pin_transition
BEFORE UPDATE ON home_acceptance_session_pins
FOR EACH ROW EXECUTE FUNCTION home_acceptance_session_pin_transition_fn();",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_PIN_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION home_acceptance_session_pin_no_delete_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Home acceptance Session history is permanent';
END;
$$;
DROP TRIGGER IF EXISTS home_acceptance_session_pin_no_delete ON home_acceptance_session_pins;
CREATE TRIGGER home_acceptance_session_pin_no_delete
BEFORE DELETE ON home_acceptance_session_pins
FOR EACH ROW EXECUTE FUNCTION home_acceptance_session_pin_no_delete_fn();",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_SESSION_UPDATE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_sessions_block_home_acceptance_update_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM home_acceptance_session_pins h
              WHERE h.session_id = OLD.session_id AND h.state = 0)
      AND (NEW.session_id IS DISTINCT FROM OLD.session_id
        OR NEW.principal_kind IS DISTINCT FROM OLD.principal_kind
        OR NEW.principal_id IS DISTINCT FROM OLD.principal_id
        OR NEW.request_id IS DISTINCT FROM OLD.request_id
        OR NEW.state IS DISTINCT FROM OLD.state
        OR NEW.revision IS DISTINCT FROM OLD.revision) THEN
        RAISE EXCEPTION 'logical Session has an active Home acceptance';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS agent_sessions_block_home_acceptance_update ON agent_sessions;
CREATE TRIGGER agent_sessions_block_home_acceptance_update
BEFORE UPDATE OF session_id, principal_kind, principal_id, request_id, state, revision ON agent_sessions
FOR EACH ROW EXECUTE FUNCTION agent_sessions_block_home_acceptance_update_fn();",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_SESSION_DELETE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_sessions_block_home_acceptance_delete_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM home_acceptance_session_pins h
              WHERE h.session_id = OLD.session_id AND h.state = 0) THEN
        RAISE EXCEPTION 'logical Session has an active Home acceptance';
    END IF;
    RETURN OLD;
END;
$$;
DROP TRIGGER IF EXISTS agent_sessions_block_home_acceptance_delete ON agent_sessions;
CREATE TRIGGER agent_sessions_block_home_acceptance_delete
BEFORE DELETE ON agent_sessions
FOR EACH ROW EXECUTE FUNCTION agent_sessions_block_home_acceptance_delete_fn();",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_PENDING_IDS_SQL: &str = StaticSql::dml(
    "SELECT acceptance_id FROM home_acceptance_session_pins
WHERE issuer_id = $1 AND state = 0 AND ($2::bytea IS NULL OR acceptance_id > $2::bytea)
ORDER BY acceptance_id LIMIT $3",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_ACTIVE_ID_FOR_SESSION_SQL: &str = StaticSql::dml(
    "SELECT substring(acceptance_id FROM 1 FOR 17)
FROM home_acceptance_session_pins
WHERE session_id = $1 AND state = 0 ORDER BY acceptance_id LIMIT 1",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_INSERT_HELD_SQL: &str = StaticSql::dml(
    "INSERT INTO home_acceptance_session_pins(
    acceptance_id, issuer_id, session_id, held_session_id,
    principal_kind, principal_id, session_revision, request_digest, request_snapshot,
    state, created_at_ms, held_at_ms, source_outcome_kind, source_payload_digest,
    source_observed_at_ms, operations_resolution_digest, operations_admission_id,
    operations_admission_digest, operations_held_at_ms, resolved_at_ms
) VALUES($1, $2, $3, $3, $4, $5, $6, $7, $8, 0, $9, $9, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_INSERT_RESOLVED_ABSENT_SQL: &str = StaticSql::dml(
    "INSERT INTO home_acceptance_session_pins(
    acceptance_id, issuer_id, session_id, held_session_id,
    principal_kind, principal_id, session_revision, request_digest, request_snapshot,
    state, created_at_ms, held_at_ms, source_outcome_kind, source_payload_digest,
    source_observed_at_ms, operations_resolution_digest, operations_admission_id,
    operations_admission_digest, operations_held_at_ms, resolved_at_ms
) VALUES($1, $2, $3, NULL, $4, $5, $6, $7, $8, 2, $9, NULL, 2, $10, $11, $12, $13, $14, $15, $16)",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_UPDATE_RESOLUTION_SQL: &str = StaticSql::dml(
    "UPDATE home_acceptance_session_pins SET
    state = $1, source_outcome_kind = $2, source_payload_digest = $3,
    source_observed_at_ms = $4, operations_resolution_digest = $5,
    operations_admission_id = $6, operations_admission_digest = $7,
    operations_held_at_ms = $8, resolved_at_ms = $9
WHERE acceptance_id = $10 AND state = 0 AND request_digest = $11",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_LOAD_PIN_ROW_SQL: &str = StaticSql::dml(
    "SELECT substring(acceptance_id FROM 1 FOR 17), octet_length(acceptance_id)::bigint,
       substring(issuer_id FROM 1 FOR 17), octet_length(issuer_id)::bigint,
       substring(session_id FROM 1 FOR 17), octet_length(session_id)::bigint,
       substring(held_session_id FROM 1 FOR 17), octet_length(held_session_id)::bigint,
       principal_kind, substring(principal_id FROM 1 FOR 17), octet_length(principal_id)::bigint,
       session_revision, substring(request_digest FROM 1 FOR 33), octet_length(request_digest)::bigint,
       substring(request_snapshot FROM 1 FOR 321), octet_length(request_snapshot)::bigint, state,
       created_at_ms, held_at_ms, source_outcome_kind,
       substring(source_payload_digest FROM 1 FOR 33), octet_length(source_payload_digest)::bigint,
       source_observed_at_ms,
       substring(operations_resolution_digest FROM 1 FOR 33), octet_length(operations_resolution_digest)::bigint,
       substring(operations_admission_id FROM 1 FOR 17), octet_length(operations_admission_id)::bigint,
       substring(operations_admission_digest FROM 1 FOR 33), octet_length(operations_admission_digest)::bigint,
       operations_held_at_ms, resolved_at_ms
FROM home_acceptance_session_pins WHERE acceptance_id = $1",
)
.as_str();

pub(super) const HOME_ACCEPTANCE_DDL_STATEMENTS: [&str; 7] = [
    HOME_ACCEPTANCE_PINS_TABLE_SQL,
    HOME_ACCEPTANCE_ACTIVE_SESSION_INDEX_SQL,
    HOME_ACCEPTANCE_PENDING_ISSUER_INDEX_SQL,
    HOME_ACCEPTANCE_PIN_TRANSITION_SQL,
    HOME_ACCEPTANCE_PIN_DELETE_SQL,
    HOME_ACCEPTANCE_SESSION_UPDATE_GUARD_SQL,
    HOME_ACCEPTANCE_SESSION_DELETE_GUARD_SQL,
];

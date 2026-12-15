//! Canonical compile-time validated PostgreSQL statements for the global Agent Profile catalog.

use crate::static_sql::StaticSql;

pub(super) const SCHEMA_MIGRATIONS_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS orchestration_schema_migrations (
    component TEXT PRIMARY KEY NOT NULL,
    schema_version INTEGER NOT NULL CHECK(schema_version > 0),
    applied_at_ms BIGINT NOT NULL CHECK(applied_at_ms >= 0)
);",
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

pub(super) const ADVISORY_LOCK_SQL: &str =
    StaticSql::dml("SELECT pg_advisory_xact_lock($1)").as_str();

pub(super) const TABLE_EXISTS_SQL: &str =
    StaticSql::dml("SELECT to_regclass(format('%I.%I', current_schema(), $1::text)) IS NOT NULL")
        .as_str();

pub(super) const COUNT_FORBIDDEN_PROFILE_COLUMNS_SQL: &str = StaticSql::dml(
    "SELECT COUNT(*)::bigint
FROM information_schema.columns
WHERE table_schema = current_schema()
  AND table_name = 'agent_profiles'
  AND column_name IN ('workspace_id','team_id','participant_id','session_id','agent_id',
                      'assignment_id','writer_lease_id','vote_id','work_credit')",
)
.as_str();

pub(super) const AGENT_PROFILES_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profiles (
    profile_id BYTEA PRIMARY KEY NOT NULL CHECK(octet_length(profile_id) = 16 AND profile_id <> '\\x00000000000000000000000000000000'::bytea),
    request_id BYTEA NOT NULL UNIQUE CHECK(octet_length(request_id) = 16 AND request_id <> '\\x00000000000000000000000000000000'::bytea),
    stable_name TEXT NOT NULL CHECK(octet_length(stable_name) BETWEEN 1 AND 128),
    display_name TEXT NOT NULL CHECK(octet_length(display_name) BETWEEN 1 AND 128),
    provider_family BIGINT NOT NULL CHECK(provider_family IN (0, 1)),
    preferred_model TEXT CHECK(preferred_model IS NULL OR octet_length(preferred_model) BETWEEN 1 AND 128),
    preferred_reasoning TEXT CHECK(preferred_reasoning IS NULL OR octet_length(preferred_reasoning) BETWEEN 1 AND 128),
    persona_skill_id TEXT CHECK(persona_skill_id IS NULL OR octet_length(persona_skill_id) BETWEEN 1 AND 64),
    lifecycle_state BIGINT NOT NULL CHECK(lifecycle_state IN (1, 2, 3)),
    creation_origin BIGINT NOT NULL CHECK(creation_origin IN (1, 2, 3, 4)),
    created_at_ms BIGINT NOT NULL CHECK(created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK(updated_at_ms >= created_at_ms),
    last_used_at_ms BIGINT CHECK(last_used_at_ms IS NULL OR last_used_at_ms >= created_at_ms),
    revision BIGINT NOT NULL CHECK(revision > 0)
);",
)
.as_str();

pub(super) const AGENT_PROFILE_CAPABILITIES_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profile_capabilities (
    profile_id BYTEA NOT NULL CHECK(octet_length(profile_id) = 16 AND profile_id <> '\\x00000000000000000000000000000000'::bytea),
    capability TEXT NOT NULL CHECK(octet_length(capability) BETWEEN 1 AND 64),
    PRIMARY KEY(profile_id, capability),
    FOREIGN KEY(profile_id) REFERENCES agent_profiles(profile_id)
);",
)
.as_str();

pub(super) const AGENT_PROFILE_LOGICAL_SESSIONS_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profile_logical_sessions (
    request_id BYTEA PRIMARY KEY NOT NULL CHECK(octet_length(request_id) = 16 AND request_id <> '\\x00000000000000000000000000000000'::bytea),
    profile_id BYTEA NOT NULL CHECK(octet_length(profile_id) = 16 AND profile_id <> '\\x00000000000000000000000000000000'::bytea),
    profile_revision BIGINT NOT NULL CHECK(profile_revision > 0),
    session_id BYTEA NOT NULL UNIQUE CHECK(octet_length(session_id) = 16 AND session_id <> '\\x00000000000000000000000000000000'::bytea),
    session_revision BIGINT NOT NULL CHECK(session_revision > 0),
    linked_at_ms BIGINT NOT NULL CHECK(linked_at_ms >= 0),
    FOREIGN KEY(profile_id) REFERENCES agent_profiles(profile_id)
);",
)
.as_str();

pub(super) const AGENT_PROFILE_MUTATION_RECEIPTS_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profile_mutation_receipts (
    request_id BYTEA PRIMARY KEY NOT NULL CHECK(octet_length(request_id) = 16 AND request_id <> '\\x00000000000000000000000000000000'::bytea),
    profile_id BYTEA NOT NULL CHECK(octet_length(profile_id) = 16 AND profile_id <> '\\x00000000000000000000000000000000'::bytea),
    operation_kind BIGINT NOT NULL CHECK(operation_kind BETWEEN 1 AND 4),
    expected_revision BIGINT CHECK(expected_revision IS NULL OR expected_revision > 0),
    creation_request_id BYTEA NOT NULL CHECK(octet_length(creation_request_id) = 16 AND creation_request_id <> '\\x00000000000000000000000000000000'::bytea),
    stable_name TEXT NOT NULL CHECK(octet_length(stable_name) BETWEEN 1 AND 128),
    display_name TEXT NOT NULL CHECK(octet_length(display_name) BETWEEN 1 AND 128),
    provider_family BIGINT NOT NULL CHECK(provider_family IN (0, 1)),
    preferred_model TEXT CHECK(preferred_model IS NULL OR octet_length(preferred_model) BETWEEN 1 AND 128),
    preferred_reasoning TEXT CHECK(preferred_reasoning IS NULL OR octet_length(preferred_reasoning) BETWEEN 1 AND 128),
    persona_skill_id TEXT CHECK(persona_skill_id IS NULL OR octet_length(persona_skill_id) BETWEEN 1 AND 64),
    lifecycle_state BIGINT NOT NULL CHECK(lifecycle_state IN (1, 2, 3)),
    creation_origin BIGINT NOT NULL CHECK(creation_origin IN (1, 2, 3, 4)),
    created_at_ms BIGINT NOT NULL CHECK(created_at_ms >= 0),
    updated_at_ms BIGINT NOT NULL CHECK(updated_at_ms >= created_at_ms),
    last_used_at_ms BIGINT CHECK(last_used_at_ms IS NULL OR last_used_at_ms >= created_at_ms),
    revision BIGINT NOT NULL CHECK(revision > 0),
    FOREIGN KEY(profile_id) REFERENCES agent_profiles(profile_id),
    CHECK((operation_kind = 1 AND expected_revision IS NULL) OR (operation_kind BETWEEN 2 AND 4 AND expected_revision IS NOT NULL))
);",
)
.as_str();

pub(super) const AGENT_PROFILE_MUTATION_CAPABILITIES_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profile_mutation_capabilities (
    request_id BYTEA NOT NULL CHECK(octet_length(request_id) = 16 AND request_id <> '\\x00000000000000000000000000000000'::bytea),
    capability TEXT NOT NULL CHECK(octet_length(capability) BETWEEN 1 AND 64),
    PRIMARY KEY(request_id, capability),
    FOREIGN KEY(request_id) REFERENCES agent_profile_mutation_receipts(request_id)
);",
)
.as_str();

pub(super) const MIGRATE_V1_TO_V2_SQL: &str = StaticSql::ddl(
    "DROP TRIGGER IF EXISTS agent_profiles_home_acceptance_mutation_guard ON agent_profiles;
DROP TRIGGER IF EXISTS agent_profile_capabilities_home_acceptance_insert_guard ON agent_profile_capabilities;
DROP TRIGGER IF EXISTS agent_profile_capabilities_home_acceptance_update_guard ON agent_profile_capabilities;
DROP TRIGGER IF EXISTS agent_profile_capabilities_home_acceptance_delete_guard ON agent_profile_capabilities;
DROP TRIGGER IF EXISTS agent_profile_execution_preferences_home_acceptance_insert_guard ON agent_profile_execution_preferences;
DROP TRIGGER IF EXISTS agent_profile_execution_preferences_home_acceptance_update_guard ON agent_profile_execution_preferences;
DROP TRIGGER IF EXISTS agent_profile_execution_preferences_home_acceptance_delete_guard ON agent_profile_execution_preferences;
DROP TRIGGER IF EXISTS agent_profile_execution_capabilities_home_acceptance_insert_guard ON agent_profile_execution_capabilities;
DROP TRIGGER IF EXISTS agent_profile_execution_capabilities_home_acceptance_update_guard ON agent_profile_execution_capabilities;
DROP TRIGGER IF EXISTS agent_profile_execution_capabilities_home_acceptance_delete_guard ON agent_profile_execution_capabilities;
DROP TRIGGER IF EXISTS agent_profile_home_acceptance_transition_guard ON agent_profile_home_acceptance_pins;
DROP TRIGGER IF EXISTS agent_profile_home_acceptance_no_delete ON agent_profile_home_acceptance_pins;
DROP FUNCTION IF EXISTS agent_profiles_home_acceptance_mutation_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_caps_home_insert_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_caps_home_update_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_caps_home_delete_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_exec_prefs_home_insert_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_exec_prefs_home_update_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_exec_prefs_home_delete_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_exec_caps_home_insert_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_exec_caps_home_update_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_exec_caps_home_delete_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_home_acceptance_transition_guard_fn();
DROP FUNCTION IF EXISTS agent_profile_home_acceptance_no_delete_fn();
DROP TABLE IF EXISTS agent_profile_deletion_runtime_entries;
DROP TABLE IF EXISTS agent_profile_deletion_manifests;
DROP TABLE IF EXISTS agent_profile_deletion_requests;
DROP TABLE IF EXISTS agent_profile_resolution_claims;
DROP TABLE IF EXISTS agent_profile_runtime_sessions;
DROP TABLE IF EXISTS agent_profile_home_acceptance_pins;",
)
.as_str();

pub(super) const MIGRATE_V2_TO_V3_SQL: &str = StaticSql::ddl(
    "ALTER TABLE agent_profiles ADD COLUMN IF NOT EXISTS persona_skill_id TEXT CHECK(persona_skill_id IS NULL OR octet_length(persona_skill_id) BETWEEN 1 AND 64);
ALTER TABLE agent_profile_mutation_receipts ADD COLUMN IF NOT EXISTS persona_skill_id TEXT CHECK(persona_skill_id IS NULL OR octet_length(persona_skill_id) BETWEEN 1 AND 64);",
)
.as_str();

pub(super) const SELECT_PROFILES_FOR_LIST_SQL: &str = StaticSql::dml(
    "SELECT profile_id, request_id, stable_name, display_name, provider_family,
       preferred_model, preferred_reasoning, lifecycle_state, creation_origin,
       created_at_ms, updated_at_ms, last_used_at_ms, revision, persona_skill_id
FROM agent_profiles ORDER BY created_at_ms DESC, profile_id DESC LIMIT $1",
)
.as_str();

pub(super) const SELECT_PROFILES_BY_IDS_SQL: &str = StaticSql::dml(
    "SELECT p.profile_id, p.request_id, p.stable_name, p.display_name, p.provider_family,
       p.preferred_model, p.preferred_reasoning, p.lifecycle_state, p.creation_origin,
       p.created_at_ms, p.updated_at_ms, p.last_used_at_ms, p.revision, p.persona_skill_id
FROM agent_profiles AS p
WHERE p.profile_id = ANY($1::bytea[])",
)
.as_str();

pub(super) const SELECT_PROFILE_CAPABILITIES_BY_IDS_SQL: &str = StaticSql::dml(
    "SELECT c.profile_id, c.capability
FROM agent_profile_capabilities AS c
WHERE c.profile_id = ANY($1::bytea[])
ORDER BY c.profile_id, c.capability",
)
.as_str();

pub(super) const INSERT_LOGICAL_SESSION_LINK_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_profile_logical_sessions(request_id, profile_id, profile_revision, session_id, session_revision, linked_at_ms)
VALUES($1, $2, $3, $4, $5, $6)",
)
.as_str();

pub(super) const SELECT_LOGICAL_SESSION_HISTORY_SQL: &str = StaticSql::dml(
    "SELECT request_id, profile_id, profile_revision, session_id, session_revision, linked_at_ms
FROM agent_profile_logical_sessions
WHERE profile_id = $1 ORDER BY linked_at_ms DESC, request_id DESC LIMIT $2",
)
.as_str();

pub(super) const SELECT_PROFILE_ID_BY_REQUEST_SQL: &str =
    StaticSql::dml("SELECT profile_id FROM agent_profiles WHERE request_id = $1").as_str();

pub(super) const SELECT_LOGICAL_SESSION_LINK_BY_REQUEST_SQL: &str = StaticSql::dml(
    "SELECT request_id, profile_id, profile_revision, session_id, session_revision, linked_at_ms
FROM agent_profile_logical_sessions WHERE request_id = $1",
)
.as_str();

pub(super) const SELECT_LOGICAL_SESSION_LINK_BY_SESSION_SQL: &str = StaticSql::dml(
    "SELECT request_id, profile_id, profile_revision, session_id, session_revision, linked_at_ms
FROM agent_profile_logical_sessions WHERE session_id = $1",
)
.as_str();

pub(super) const SELECT_PROFILE_MUTATION_RECEIPT_SQL: &str = StaticSql::dml(
    "SELECT request_id, profile_id, operation_kind, expected_revision,
       creation_request_id, stable_name, display_name, provider_family,
       preferred_model, preferred_reasoning, lifecycle_state, creation_origin,
       created_at_ms, updated_at_ms, last_used_at_ms, revision, persona_skill_id
FROM agent_profile_mutation_receipts WHERE request_id = $1",
)
.as_str();

pub(super) const SELECT_PROFILE_MUTATION_CAPABILITIES_SQL: &str = StaticSql::dml(
    "SELECT capability FROM agent_profile_mutation_capabilities
WHERE request_id = $1 ORDER BY capability",
)
.as_str();

pub(super) const INSERT_PROFILE_MUTATION_RECEIPT_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_profile_mutation_receipts(
    request_id, profile_id, operation_kind, expected_revision,
    creation_request_id, stable_name, display_name, provider_family,
    preferred_model, preferred_reasoning, lifecycle_state, creation_origin,
    created_at_ms, updated_at_ms, last_used_at_ms, revision, persona_skill_id
) VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)",
)
.as_str();

pub(super) const INSERT_PROFILE_MUTATION_CAPABILITY_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_profile_mutation_capabilities(request_id, capability) VALUES($1, $2)",
)
.as_str();

pub(super) const UPDATE_PROFILE_SQL: &str = StaticSql::dml(
    "UPDATE agent_profiles
SET display_name = $1, preferred_model = $2, preferred_reasoning = $3,
    persona_skill_id = $4, lifecycle_state = $5, updated_at_ms = $6, revision = $7
WHERE profile_id = $8 AND revision = $9",
)
.as_str();

pub(super) const DELETE_PROFILE_CAPABILITIES_SQL: &str =
    StaticSql::dml("DELETE FROM agent_profile_capabilities WHERE profile_id = $1").as_str();

pub(super) const INSERT_PROFILE_CAPABILITY_SQL: &str =
    StaticSql::dml("INSERT INTO agent_profile_capabilities(profile_id, capability) VALUES($1, $2)")
        .as_str();

pub(super) const INSERT_PROFILE_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_profiles(
    profile_id, request_id, stable_name, display_name, provider_family,
    preferred_model, preferred_reasoning, lifecycle_state, creation_origin,
    created_at_ms, updated_at_ms, last_used_at_ms, revision, persona_skill_id
) VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
)
.as_str();

pub(super) const SELECT_PROFILE_BY_ID_SQL: &str = StaticSql::dml(
    "SELECT profile_id, request_id, stable_name, display_name, provider_family,
       preferred_model, preferred_reasoning, lifecycle_state, creation_origin,
       created_at_ms, updated_at_ms, last_used_at_ms, revision, persona_skill_id
FROM agent_profiles WHERE profile_id = $1",
)
.as_str();

pub(super) const SELECT_PROFILE_BY_ID_FOR_UPDATE_SQL: &str = StaticSql::dml(
    "SELECT profile_id, request_id, stable_name, display_name, provider_family,
       preferred_model, preferred_reasoning, lifecycle_state, creation_origin,
       created_at_ms, updated_at_ms, last_used_at_ms, revision, persona_skill_id
FROM agent_profiles WHERE profile_id = $1 FOR UPDATE",
)
.as_str();

pub(super) const SELECT_PROFILE_CAPABILITIES_SQL: &str = StaticSql::dml(
    "SELECT capability FROM agent_profile_capabilities WHERE profile_id = $1 ORDER BY capability",
)
.as_str();

pub(super) const PROBE_PROFILE_CATALOG_SQL: &str = StaticSql::dml("SELECT 1::int4").as_str();

pub(super) const SELECT_BACKEND_PID_SQL: &str = StaticSql::dml("SELECT pg_backend_pid()").as_str();

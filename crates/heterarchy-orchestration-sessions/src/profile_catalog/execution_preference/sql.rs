//! Canonical compile-time validated PostgreSQL statements for Profile CLI execution preferences.

use crate::static_sql::StaticSql;

pub(super) const PREFERENCES_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profile_execution_preferences (
    profile_id BYTEA PRIMARY KEY NOT NULL CHECK(octet_length(profile_id) = 16 AND profile_id <> '\\x00000000000000000000000000000000'::bytea),
    cli_engine BIGINT NOT NULL CHECK(cli_engine IN (1, 2, 3)),
    preferred_model TEXT NOT NULL CHECK(octet_length(preferred_model) BETWEEN 1 AND 128),
    preferred_reasoning TEXT CHECK(preferred_reasoning IS NULL OR octet_length(preferred_reasoning) BETWEEN 1 AND 128),
    role_prompt_digest BYTEA CHECK(role_prompt_digest IS NULL OR (octet_length(role_prompt_digest) = 32 AND role_prompt_digest <> '\\x0000000000000000000000000000000000000000000000000000000000000000'::bytea)),
    FOREIGN KEY(profile_id) REFERENCES agent_profiles(profile_id)
);",
)
.as_str();

pub(super) const CAPABILITIES_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profile_execution_capabilities (
    profile_id BYTEA NOT NULL CHECK(octet_length(profile_id) = 16 AND profile_id <> '\\x00000000000000000000000000000000'::bytea),
    capability TEXT NOT NULL CHECK(octet_length(capability) BETWEEN 1 AND 64),
    PRIMARY KEY(profile_id, capability),
    FOREIGN KEY(profile_id) REFERENCES agent_profile_execution_preferences(profile_id)
);",
)
.as_str();

pub(super) const MUTATION_PREFERENCES_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profile_mutation_execution_preferences (
    request_id BYTEA PRIMARY KEY NOT NULL CHECK(octet_length(request_id) = 16 AND request_id <> '\\x00000000000000000000000000000000'::bytea),
    cli_engine BIGINT NOT NULL CHECK(cli_engine IN (1, 2, 3)),
    preferred_model TEXT NOT NULL CHECK(octet_length(preferred_model) BETWEEN 1 AND 128),
    preferred_reasoning TEXT CHECK(preferred_reasoning IS NULL OR octet_length(preferred_reasoning) BETWEEN 1 AND 128),
    role_prompt_digest BYTEA CHECK(role_prompt_digest IS NULL OR (octet_length(role_prompt_digest) = 32 AND role_prompt_digest <> '\\x0000000000000000000000000000000000000000000000000000000000000000'::bytea)),
    FOREIGN KEY(request_id) REFERENCES agent_profile_mutation_receipts(request_id)
);",
)
.as_str();

pub(super) const MUTATION_CAPABILITIES_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profile_mutation_execution_capabilities (
    request_id BYTEA NOT NULL CHECK(octet_length(request_id) = 16 AND request_id <> '\\x00000000000000000000000000000000'::bytea),
    capability TEXT NOT NULL CHECK(octet_length(capability) BETWEEN 1 AND 64),
    PRIMARY KEY(request_id, capability),
    FOREIGN KEY(request_id) REFERENCES agent_profile_mutation_execution_preferences(request_id)
);",
)
.as_str();

pub(super) const INSERT_PROFILE_PREFERENCE_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_profile_execution_preferences(
    profile_id, cli_engine, preferred_model, preferred_reasoning, role_prompt_digest
) VALUES($1, $2, $3, $4, $5)",
)
.as_str();

pub(super) const INSERT_PROFILE_CAPABILITY_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_profile_execution_capabilities(profile_id, capability)
VALUES($1, $2)",
)
.as_str();

pub(super) const DELETE_PROFILE_CAPABILITIES_SQL: &str =
    StaticSql::dml("DELETE FROM agent_profile_execution_capabilities WHERE profile_id = $1")
        .as_str();

pub(super) const DELETE_PROFILE_PREFERENCE_SQL: &str =
    StaticSql::dml("DELETE FROM agent_profile_execution_preferences WHERE profile_id = $1")
        .as_str();

pub(super) const SELECT_PROFILE_PREFERENCE_SQL: &str = StaticSql::dml(
    "SELECT cli_engine, preferred_model, preferred_reasoning, role_prompt_digest
FROM agent_profile_execution_preferences WHERE profile_id = $1",
)
.as_str();

pub(super) const SELECT_PROFILE_PREFERENCES_BY_IDS_SQL: &str = StaticSql::dml(
    "SELECT p.profile_id, p.cli_engine, p.preferred_model, p.preferred_reasoning, p.role_prompt_digest
FROM agent_profile_execution_preferences AS p
WHERE p.profile_id = ANY($1::bytea[])
ORDER BY p.profile_id",
)
.as_str();

pub(super) const SELECT_PROFILE_EXECUTION_CAPABILITIES_BY_IDS_SQL: &str = StaticSql::dml(
    "SELECT c.profile_id, c.capability
FROM agent_profile_execution_capabilities AS c
WHERE c.profile_id = ANY($1::bytea[])
ORDER BY c.profile_id, c.capability",
)
.as_str();

pub(super) const SELECT_PROFILE_CAPABILITIES_SQL: &str = StaticSql::dml(
    "SELECT capability FROM agent_profile_execution_capabilities
WHERE profile_id = $1 ORDER BY capability",
)
.as_str();

pub(super) const INSERT_MUTATION_PREFERENCE_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_profile_mutation_execution_preferences(
    request_id, cli_engine, preferred_model, preferred_reasoning, role_prompt_digest
) VALUES($1, $2, $3, $4, $5)",
)
.as_str();

pub(super) const INSERT_MUTATION_CAPABILITY_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_profile_mutation_execution_capabilities(request_id, capability)
VALUES($1, $2)",
)
.as_str();

pub(super) const SELECT_MUTATION_PREFERENCE_SQL: &str = StaticSql::dml(
    "SELECT cli_engine, preferred_model, preferred_reasoning, role_prompt_digest
FROM agent_profile_mutation_execution_preferences WHERE request_id = $1",
)
.as_str();

pub(super) const SELECT_MUTATION_CAPABILITIES_SQL: &str = StaticSql::dml(
    "SELECT capability FROM agent_profile_mutation_execution_capabilities
WHERE request_id = $1 ORDER BY capability",
)
.as_str();

pub(super) const DDL_STATEMENTS: [&str; 4] = [
    PREFERENCES_TABLE_SQL,
    CAPABILITIES_TABLE_SQL,
    MUTATION_PREFERENCES_TABLE_SQL,
    MUTATION_CAPABILITIES_TABLE_SQL,
];

pub(super) const TABLE_NAMES: [&str; 4] = [
    "agent_profile_execution_preferences",
    "agent_profile_execution_capabilities",
    "agent_profile_mutation_execution_preferences",
    "agent_profile_mutation_execution_capabilities",
];

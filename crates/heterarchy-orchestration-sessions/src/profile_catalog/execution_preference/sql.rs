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

pub(super) const PREFERENCES_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_exec_prefs_home_insert_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
              WHERE h.profile_id = NEW.profile_id AND h.state = 1) THEN
        RAISE EXCEPTION 'Profile execution preference is pinned by a Home acceptance';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_execution_preferences_home_acceptance_insert_guard ON agent_profile_execution_preferences;
CREATE TRIGGER agent_profile_execution_preferences_home_acceptance_insert_guard
BEFORE INSERT ON agent_profile_execution_preferences
FOR EACH ROW EXECUTE FUNCTION agent_profile_exec_prefs_home_insert_guard_fn();",
)
.as_str();

pub(super) const PREFERENCES_UPDATE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_exec_prefs_home_update_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.profile_id IS DISTINCT FROM OLD.profile_id
        OR NEW.cli_engine IS DISTINCT FROM OLD.cli_engine
        OR NEW.preferred_model IS DISTINCT FROM OLD.preferred_model
        OR NEW.preferred_reasoning IS DISTINCT FROM OLD.preferred_reasoning
        OR NEW.role_prompt_digest IS DISTINCT FROM OLD.role_prompt_digest)
      AND (EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
                  WHERE h.profile_id = OLD.profile_id AND h.state = 1)
        OR EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
                  WHERE h.profile_id = NEW.profile_id AND h.state = 1)) THEN
        RAISE EXCEPTION 'Profile execution preference is pinned by a Home acceptance';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_execution_preferences_home_acceptance_update_guard ON agent_profile_execution_preferences;
CREATE TRIGGER agent_profile_execution_preferences_home_acceptance_update_guard
BEFORE UPDATE ON agent_profile_execution_preferences
FOR EACH ROW EXECUTE FUNCTION agent_profile_exec_prefs_home_update_guard_fn();",
)
.as_str();

pub(super) const PREFERENCES_DELETE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_exec_prefs_home_delete_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
              WHERE h.profile_id = OLD.profile_id AND h.state = 1) THEN
        RAISE EXCEPTION 'Profile execution preference is pinned by a Home acceptance';
    END IF;
    RETURN OLD;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_execution_preferences_home_acceptance_delete_guard ON agent_profile_execution_preferences;
CREATE TRIGGER agent_profile_execution_preferences_home_acceptance_delete_guard
BEFORE DELETE ON agent_profile_execution_preferences
FOR EACH ROW EXECUTE FUNCTION agent_profile_exec_prefs_home_delete_guard_fn();",
)
.as_str();

pub(super) const CAPABILITIES_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_exec_caps_home_insert_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
              WHERE h.profile_id = NEW.profile_id AND h.state = 1) THEN
        RAISE EXCEPTION 'Profile execution capabilities are pinned by a Home acceptance';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_execution_capabilities_home_acceptance_insert_guard ON agent_profile_execution_capabilities;
CREATE TRIGGER agent_profile_execution_capabilities_home_acceptance_insert_guard
BEFORE INSERT ON agent_profile_execution_capabilities
FOR EACH ROW EXECUTE FUNCTION agent_profile_exec_caps_home_insert_guard_fn();",
)
.as_str();

pub(super) const CAPABILITIES_UPDATE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_exec_caps_home_update_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.profile_id IS DISTINCT FROM OLD.profile_id
        OR NEW.capability IS DISTINCT FROM OLD.capability)
      AND (EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
                  WHERE h.profile_id = OLD.profile_id AND h.state = 1)
        OR EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
                  WHERE h.profile_id = NEW.profile_id AND h.state = 1)) THEN
        RAISE EXCEPTION 'Profile execution capabilities are pinned by a Home acceptance';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_execution_capabilities_home_acceptance_update_guard ON agent_profile_execution_capabilities;
CREATE TRIGGER agent_profile_execution_capabilities_home_acceptance_update_guard
BEFORE UPDATE ON agent_profile_execution_capabilities
FOR EACH ROW EXECUTE FUNCTION agent_profile_exec_caps_home_update_guard_fn();",
)
.as_str();

pub(super) const CAPABILITIES_DELETE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_exec_caps_home_delete_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
              WHERE h.profile_id = OLD.profile_id AND h.state = 1) THEN
        RAISE EXCEPTION 'Profile execution capabilities are pinned by a Home acceptance';
    END IF;
    RETURN OLD;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_execution_capabilities_home_acceptance_delete_guard ON agent_profile_execution_capabilities;
CREATE TRIGGER agent_profile_execution_capabilities_home_acceptance_delete_guard
BEFORE DELETE ON agent_profile_execution_capabilities
FOR EACH ROW EXECUTE FUNCTION agent_profile_exec_caps_home_delete_guard_fn();",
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

pub(super) const DDL_STATEMENTS: [&str; 10] = [
    PREFERENCES_TABLE_SQL,
    CAPABILITIES_TABLE_SQL,
    MUTATION_PREFERENCES_TABLE_SQL,
    MUTATION_CAPABILITIES_TABLE_SQL,
    PREFERENCES_INSERT_GUARD_SQL,
    PREFERENCES_UPDATE_GUARD_SQL,
    PREFERENCES_DELETE_GUARD_SQL,
    CAPABILITIES_INSERT_GUARD_SQL,
    CAPABILITIES_UPDATE_GUARD_SQL,
    CAPABILITIES_DELETE_GUARD_SQL,
];

pub(super) const TABLE_NAMES: [&str; 4] = [
    "agent_profile_execution_preferences",
    "agent_profile_execution_capabilities",
    "agent_profile_mutation_execution_preferences",
    "agent_profile_mutation_execution_capabilities",
];

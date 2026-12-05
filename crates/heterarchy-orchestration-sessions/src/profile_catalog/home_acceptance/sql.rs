//! Canonical compile-time validated PostgreSQL statements for Profile Home acceptance pins.

use crate::static_sql::StaticSql;

pub(super) const PINS_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS agent_profile_home_acceptance_pins (
    acceptance_id BYTEA PRIMARY KEY NOT NULL CHECK(octet_length(acceptance_id) = 16 AND acceptance_id <> '\\x00000000000000000000000000000000'::bytea),
    issuer_id BYTEA NOT NULL CHECK(octet_length(issuer_id) = 16 AND issuer_id <> '\\x00000000000000000000000000000000'::bytea),
    request_digest BYTEA NOT NULL CHECK(octet_length(request_digest) = 32 AND request_digest <> '\\x0000000000000000000000000000000000000000000000000000000000000000'::bytea),
    request_snapshot BYTEA NOT NULL CHECK(octet_length(request_snapshot) BETWEEN 1 AND 320),
    state BIGINT NOT NULL CHECK(state IN (1, 2, 3)),
    profile_id BYTEA CHECK(profile_id IS NULL OR (octet_length(profile_id) = 16 AND profile_id <> '\\x00000000000000000000000000000000'::bytea)),
    profile_revision BIGINT CHECK(profile_revision IS NULL OR profile_revision > 0),
    logical_session_request_id BYTEA CHECK(logical_session_request_id IS NULL OR (octet_length(logical_session_request_id) = 16 AND logical_session_request_id <> '\\x00000000000000000000000000000000'::bytea)),
    linked_profile_revision BIGINT CHECK(linked_profile_revision IS NULL OR linked_profile_revision > 0),
    linked_session_revision BIGINT CHECK(linked_session_revision IS NULL OR linked_session_revision > 0),
    acquired_at_ms BIGINT CHECK(acquired_at_ms IS NULL OR acquired_at_ms >= 0),
    source_outcome BIGINT CHECK(source_outcome IS NULL OR source_outcome IN (1, 2)),
    source_payload_digest BYTEA CHECK(source_payload_digest IS NULL OR (octet_length(source_payload_digest) = 32 AND source_payload_digest <> '\\x0000000000000000000000000000000000000000000000000000000000000000'::bytea)),
    source_observed_at_ms BIGINT CHECK(source_observed_at_ms IS NULL OR source_observed_at_ms >= 0),
    operations_resolution_id BYTEA CHECK(operations_resolution_id IS NULL OR (octet_length(operations_resolution_id) = 16 AND operations_resolution_id <> '\\x00000000000000000000000000000000'::bytea)),
    operations_resolution_digest BYTEA CHECK(operations_resolution_digest IS NULL OR (octet_length(operations_resolution_digest) = 32 AND operations_resolution_digest <> '\\x0000000000000000000000000000000000000000000000000000000000000000'::bytea)),
    operations_admission_id BYTEA CHECK(operations_admission_id IS NULL OR (octet_length(operations_admission_id) = 16 AND operations_admission_id <> '\\x00000000000000000000000000000000'::bytea)),
    operations_admission_digest BYTEA CHECK(operations_admission_digest IS NULL OR (octet_length(operations_admission_digest) = 32 AND operations_admission_digest <> '\\x0000000000000000000000000000000000000000000000000000000000000000'::bytea)),
    operations_profile_pin_present BIGINT CHECK(operations_profile_pin_present IS NULL OR operations_profile_pin_present IN (0, 1)),
    created_at_ms BIGINT NOT NULL CHECK(created_at_ms >= 0),
    resolved_at_ms BIGINT CHECK(resolved_at_ms IS NULL OR resolved_at_ms >= created_at_ms),
    FOREIGN KEY(profile_id) REFERENCES agent_profiles(profile_id),
    FOREIGN KEY(logical_session_request_id) REFERENCES agent_profile_logical_sessions(request_id),
    CHECK((profile_id IS NULL AND profile_revision IS NULL AND logical_session_request_id IS NULL AND linked_profile_revision IS NULL AND linked_session_revision IS NULL AND acquired_at_ms IS NULL)
       OR (profile_id IS NOT NULL AND profile_revision IS NOT NULL AND logical_session_request_id IS NOT NULL AND linked_profile_revision IS NOT NULL AND linked_session_revision IS NOT NULL AND acquired_at_ms IS NOT NULL)),
    CHECK((operations_resolution_id IS NULL AND operations_resolution_digest IS NULL)
       OR (operations_resolution_id IS NOT NULL AND operations_resolution_digest IS NOT NULL)),
    CHECK((operations_admission_id IS NULL AND operations_admission_digest IS NULL)
       OR (operations_admission_id IS NOT NULL AND operations_admission_digest IS NOT NULL)),
    CHECK(operations_admission_id IS NULL OR operations_profile_pin_present = 1),
    CHECK(operations_profile_pin_present <> 1 OR profile_id IS NOT NULL),
    CHECK((state = 1 AND source_outcome IS NULL AND source_payload_digest IS NULL AND source_observed_at_ms IS NULL AND operations_resolution_id IS NULL AND operations_admission_id IS NULL AND operations_profile_pin_present IS NULL AND resolved_at_ms IS NULL AND profile_id IS NOT NULL)
       OR (state = 2 AND source_outcome = 1 AND source_payload_digest IS NOT NULL AND source_observed_at_ms IS NOT NULL AND operations_resolution_id IS NOT NULL AND operations_admission_id IS NOT NULL AND operations_profile_pin_present = 1 AND profile_id IS NOT NULL AND resolved_at_ms IS NOT NULL)
       OR (state = 3 AND source_outcome = 2 AND source_payload_digest IS NOT NULL AND source_observed_at_ms IS NOT NULL AND operations_resolution_id IS NOT NULL AND operations_profile_pin_present IN (0, 1) AND resolved_at_ms IS NOT NULL))
);",
)
.as_str();

pub(super) const ACTIVE_PROFILE_INDEX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX IF NOT EXISTS agent_profile_home_acceptance_active_profile_idx
ON agent_profile_home_acceptance_pins(profile_id, acceptance_id) WHERE state = 1;",
)
.as_str();

pub(super) const PENDING_ISSUER_INDEX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX IF NOT EXISTS agent_profile_home_acceptance_pending_issuer_idx
ON agent_profile_home_acceptance_pins(issuer_id, acceptance_id) WHERE state = 1;",
)
.as_str();

pub(super) const PROFILE_MUTATION_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profiles_home_acceptance_mutation_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
              WHERE h.profile_id = OLD.profile_id AND h.state = 1)
      AND (NEW.stable_name IS DISTINCT FROM OLD.stable_name
        OR NEW.display_name IS DISTINCT FROM OLD.display_name
        OR NEW.provider_family IS DISTINCT FROM OLD.provider_family
        OR NEW.preferred_model IS DISTINCT FROM OLD.preferred_model
        OR NEW.preferred_reasoning IS DISTINCT FROM OLD.preferred_reasoning
        OR NEW.lifecycle_state IS DISTINCT FROM OLD.lifecycle_state
        OR NEW.creation_origin IS DISTINCT FROM OLD.creation_origin
        OR NEW.revision IS DISTINCT FROM OLD.revision) THEN
        RAISE EXCEPTION 'Profile is pinned by a Home acceptance';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS agent_profiles_home_acceptance_mutation_guard ON agent_profiles;
CREATE TRIGGER agent_profiles_home_acceptance_mutation_guard
BEFORE UPDATE OF stable_name, display_name, provider_family, preferred_model,
    preferred_reasoning, lifecycle_state, creation_origin, revision ON agent_profiles
FOR EACH ROW EXECUTE FUNCTION agent_profiles_home_acceptance_mutation_guard_fn();",
)
.as_str();

pub(super) const PIN_TRANSITION_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_home_acceptance_transition_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state <> 1 OR NEW.state NOT IN (2, 3)
      OR NEW.acceptance_id IS DISTINCT FROM OLD.acceptance_id
      OR NEW.issuer_id IS DISTINCT FROM OLD.issuer_id
      OR NEW.request_digest IS DISTINCT FROM OLD.request_digest
      OR NEW.request_snapshot IS DISTINCT FROM OLD.request_snapshot
      OR NEW.profile_id IS DISTINCT FROM OLD.profile_id
      OR NEW.profile_revision IS DISTINCT FROM OLD.profile_revision
      OR NEW.logical_session_request_id IS DISTINCT FROM OLD.logical_session_request_id
      OR NEW.linked_profile_revision IS DISTINCT FROM OLD.linked_profile_revision
      OR NEW.linked_session_revision IS DISTINCT FROM OLD.linked_session_revision
      OR NEW.acquired_at_ms IS DISTINCT FROM OLD.acquired_at_ms
      OR NEW.created_at_ms IS DISTINCT FROM OLD.created_at_ms THEN
        RAISE EXCEPTION 'Home Profile pin identity is immutable';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_home_acceptance_transition_guard ON agent_profile_home_acceptance_pins;
CREATE TRIGGER agent_profile_home_acceptance_transition_guard
BEFORE UPDATE ON agent_profile_home_acceptance_pins
FOR EACH ROW EXECUTE FUNCTION agent_profile_home_acceptance_transition_guard_fn();",
)
.as_str();

pub(super) const PIN_DELETE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_home_acceptance_no_delete_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Home Profile pin history is permanent';
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_home_acceptance_no_delete ON agent_profile_home_acceptance_pins;
CREATE TRIGGER agent_profile_home_acceptance_no_delete
BEFORE DELETE ON agent_profile_home_acceptance_pins
FOR EACH ROW EXECUTE FUNCTION agent_profile_home_acceptance_no_delete_fn();",
)
.as_str();

pub(super) const CAPABILITY_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_caps_home_insert_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
              WHERE h.profile_id = NEW.profile_id AND h.state = 1) THEN
        RAISE EXCEPTION 'Profile capabilities are pinned by a Home acceptance';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_capabilities_home_acceptance_insert_guard ON agent_profile_capabilities;
CREATE TRIGGER agent_profile_capabilities_home_acceptance_insert_guard
BEFORE INSERT ON agent_profile_capabilities
FOR EACH ROW EXECUTE FUNCTION agent_profile_caps_home_insert_guard_fn();",
)
.as_str();

pub(super) const CAPABILITY_UPDATE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_caps_home_update_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.profile_id IS DISTINCT FROM OLD.profile_id
        OR NEW.capability IS DISTINCT FROM OLD.capability)
      AND (EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
                  WHERE h.profile_id = OLD.profile_id AND h.state = 1)
        OR EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
                  WHERE h.profile_id = NEW.profile_id AND h.state = 1)) THEN
        RAISE EXCEPTION 'Profile capabilities are pinned by a Home acceptance';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_capabilities_home_acceptance_update_guard ON agent_profile_capabilities;
CREATE TRIGGER agent_profile_capabilities_home_acceptance_update_guard
BEFORE UPDATE ON agent_profile_capabilities
FOR EACH ROW EXECUTE FUNCTION agent_profile_caps_home_update_guard_fn();",
)
.as_str();

pub(super) const CAPABILITY_DELETE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE OR REPLACE FUNCTION agent_profile_caps_home_delete_guard_fn()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins h
              WHERE h.profile_id = OLD.profile_id AND h.state = 1) THEN
        RAISE EXCEPTION 'Profile capabilities are pinned by a Home acceptance';
    END IF;
    RETURN OLD;
END;
$$;
DROP TRIGGER IF EXISTS agent_profile_capabilities_home_acceptance_delete_guard ON agent_profile_capabilities;
CREATE TRIGGER agent_profile_capabilities_home_acceptance_delete_guard
BEFORE DELETE ON agent_profile_capabilities
FOR EACH ROW EXECUTE FUNCTION agent_profile_caps_home_delete_guard_fn();",
)
.as_str();

pub(super) const PINS_TABLE_EXISTS_SQL: &str = StaticSql::dml(
    "SELECT to_regclass(format('%I.agent_profile_home_acceptance_pins', current_schema())) IS NOT NULL",
)
.as_str();

pub(super) const HAS_ACTIVE_PIN_FOR_PROFILE_SQL: &str = StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM agent_profile_home_acceptance_pins WHERE profile_id = $1 AND state = 1)",
)
.as_str();

pub(super) const SELECT_PENDING_IDS_SQL: &str = StaticSql::dml(
    "SELECT substring(acceptance_id FROM 1 FOR 17), octet_length(acceptance_id)::bigint
FROM agent_profile_home_acceptance_pins
WHERE issuer_id = $1 AND state = 1 AND ($2::bytea IS NULL OR acceptance_id > $2::bytea)
ORDER BY acceptance_id LIMIT $3",
)
.as_str();

pub(super) const INSERT_PIN_SQL: &str = StaticSql::dml(
    "INSERT INTO agent_profile_home_acceptance_pins(
    acceptance_id, issuer_id, request_digest, request_snapshot, state,
    profile_id, profile_revision, logical_session_request_id,
    linked_profile_revision, linked_session_revision, acquired_at_ms,
    source_outcome, source_payload_digest, source_observed_at_ms,
    operations_resolution_id, operations_resolution_digest,
    operations_admission_id, operations_admission_digest,
    operations_profile_pin_present, created_at_ms, resolved_at_ms
) VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)",
)
.as_str();

pub(super) const LOAD_PIN_SQL: &str = StaticSql::dml(
    "SELECT substring(acceptance_id FROM 1 FOR 17), octet_length(acceptance_id)::bigint,
       substring(issuer_id FROM 1 FOR 17), octet_length(issuer_id)::bigint,
       substring(request_digest FROM 1 FOR 33), octet_length(request_digest)::bigint,
       substring(request_snapshot FROM 1 FOR 321), octet_length(request_snapshot)::bigint, state,
       substring(profile_id FROM 1 FOR 17), octet_length(profile_id)::bigint, profile_revision,
       substring(logical_session_request_id FROM 1 FOR 17), octet_length(logical_session_request_id)::bigint,
       linked_profile_revision, linked_session_revision, acquired_at_ms,
       source_outcome, substring(source_payload_digest FROM 1 FOR 33), octet_length(source_payload_digest)::bigint,
       source_observed_at_ms, substring(operations_resolution_id FROM 1 FOR 17),
       octet_length(operations_resolution_id)::bigint, substring(operations_resolution_digest FROM 1 FOR 33),
       octet_length(operations_resolution_digest)::bigint, substring(operations_admission_id FROM 1 FOR 17),
       octet_length(operations_admission_id)::bigint, substring(operations_admission_digest FROM 1 FOR 33),
       octet_length(operations_admission_digest)::bigint, operations_profile_pin_present,
       created_at_ms, resolved_at_ms
FROM agent_profile_home_acceptance_pins WHERE acceptance_id = $1",
)
.as_str();

pub(super) const UPDATE_PIN_SQL: &str = StaticSql::dml(
    "UPDATE agent_profile_home_acceptance_pins
SET state = $1, source_outcome = $2, source_payload_digest = $3, source_observed_at_ms = $4,
    operations_resolution_id = $5, operations_resolution_digest = $6,
    operations_admission_id = $7, operations_admission_digest = $8,
    operations_profile_pin_present = $9, resolved_at_ms = $10
WHERE acceptance_id = $11 AND state = $12",
)
.as_str();

pub(super) const DDL_STATEMENTS: [&str; 9] = [
    PINS_TABLE_SQL,
    ACTIVE_PROFILE_INDEX_SQL,
    PENDING_ISSUER_INDEX_SQL,
    PROFILE_MUTATION_GUARD_SQL,
    PIN_TRANSITION_GUARD_SQL,
    PIN_DELETE_GUARD_SQL,
    CAPABILITY_INSERT_GUARD_SQL,
    CAPABILITY_UPDATE_GUARD_SQL,
    CAPABILITY_DELETE_GUARD_SQL,
];

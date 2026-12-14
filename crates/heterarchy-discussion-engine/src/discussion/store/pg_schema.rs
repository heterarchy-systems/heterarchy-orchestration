//! Authoritative PostgreSQL v8 schema initialization and validation for `DiscussionStore`.

use super::DiscussionStoreError;
use super::pg_db::PgConn;
use super::pg_worker::redact_pg_error;

pub(crate) const SCHEMA_COMPONENT: &str = "discussions";
pub(crate) const DISCUSSION_ADVISORY_LOCK_ID: i64 = 0x4844_5343;
pub(crate) const PG_SCHEMA_VERSION: i32 = 8;

pub(crate) const ADVISORY_LOCK_SQL: &str = "SELECT pg_advisory_xact_lock($1)";

const SCHEMA_MIGRATIONS_TABLE_SQL: &str = r"
CREATE TABLE IF NOT EXISTS orchestration_schema_migrations (
    component TEXT PRIMARY KEY NOT NULL,
    schema_version INTEGER NOT NULL CHECK(schema_version > 0),
    applied_at_ms BIGINT NOT NULL CHECK(applied_at_ms >= 0)
);
";

const SELECT_SCHEMA_VERSION_SQL: &str =
    "SELECT schema_version FROM orchestration_schema_migrations WHERE component = $1";

const UPSERT_SCHEMA_VERSION_SQL: &str = r"
INSERT INTO orchestration_schema_migrations (component, schema_version, applied_at_ms)
VALUES ($1, $2, $3)
ON CONFLICT (component) DO UPDATE
SET schema_version = EXCLUDED.schema_version,
    applied_at_ms = EXCLUDED.applied_at_ms
";

const DISCUSSION_SESSIONS_EXISTS_SQL: &str =
    "SELECT to_regclass(format('%I.discussion_sessions', current_schema())) IS NOT NULL";

const REQUIRED_TABLES_PRESENT_SQL: &str = r"
SELECT
    to_regclass(format('%I.discussion_legacy_sqlite_imports', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_prompt_bundles', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_moderator_prompts', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_sessions', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_turns', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_epoch_completions', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_interventions', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_plan_history', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_step_identities', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_step_attempts', current_schema())) IS NOT NULL
    AND to_regclass(format('%I.discussion_assistant_attempts', current_schema())) IS NOT NULL
";

const PG_V8_SCHEMA_DDL: &str = r"
CREATE TABLE IF NOT EXISTS discussion_legacy_sqlite_imports (
    singleton BIGINT PRIMARY KEY CHECK (singleton = 1),
    imported_at_ms BIGINT NOT NULL,
    sessions_count BIGINT NOT NULL,
    turns_count BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS discussion_prompt_bundles (
    bundle_sha256 TEXT PRIMARY KEY,
    bundle_json TEXT NOT NULL,
    created_at_ms BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS discussion_moderator_prompts (
    prompt_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    description TEXT NOT NULL,
    protocol_kind TEXT NOT NULL,
    instructions TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    updated_at_ms BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS discussion_sessions (
    session_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    title TEXT NOT NULL,
    goal TEXT NOT NULL,
    preset_id TEXT NOT NULL,
    harness_version TEXT NOT NULL,
    status TEXT NOT NULL,
    workspace_id TEXT NULL,
    workspace_name TEXT NULL,
    workspace_path TEXT NULL,
    models_json TEXT NOT NULL,
    attached_skills_json TEXT NOT NULL,
    skill_instructions_json TEXT NOT NULL,
    enable_web_search BIGINT NOT NULL,
    round_counter BIGINT NOT NULL,
    max_rounds BIGINT NOT NULL,
    steps_json TEXT NOT NULL,
    active_step_json TEXT NULL,
    unavailable_message TEXT NULL,
    stopped_by_user BIGINT NOT NULL,
    favorite BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    started_at_ms BIGINT NOT NULL,
    step_started_at_ms BIGINT NULL,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    personas_json TEXT NOT NULL DEFAULT '{}',
    parent_session_id TEXT NULL,
    forked_from_turn_seq BIGINT NULL,
    branch_label TEXT NULL,
    quota_exhausted_role TEXT NULL,
    adr_receipt_json TEXT NULL,
    compactions_json TEXT NOT NULL DEFAULT '[]',
    pending_extension_json TEXT NULL,
    last_cap_decision_rounds BIGINT NULL,
    run_generation BIGINT NOT NULL DEFAULT 0,
    spec_revision BIGINT NOT NULL DEFAULT 0,
    spec_json TEXT NULL,
    current_phase TEXT NULL,
    current_baseline_json TEXT NULL,
    budget_json TEXT NULL,
    issues_json TEXT NOT NULL DEFAULT '[]',
    phase_plans_json TEXT NOT NULL DEFAULT '[]',
    resolution_drafts_json TEXT NOT NULL DEFAULT '[]',
    final_stances_json TEXT NOT NULL DEFAULT '[]',
    participant_failures_json TEXT NOT NULL DEFAULT '[]',
    outcome_axes_json TEXT NULL,
    pause_reason TEXT NULL,
    turn_attributions_json TEXT NOT NULL DEFAULT '[]',
    step_attributions_json TEXT NOT NULL DEFAULT '[]',
    prompt_bundle_sha256 TEXT NULL REFERENCES discussion_prompt_bundles(bundle_sha256),
    prompt_bundle_meta_json TEXT NULL,
    assistant_receipts_json TEXT NOT NULL DEFAULT '[]',
    image_paths_json TEXT NOT NULL DEFAULT '[]',
    epoch_archives_json TEXT NOT NULL DEFAULT '[]',
    enable_ui_mockups BIGINT NOT NULL DEFAULT 0,
    intervention_admission_closed BIGINT NOT NULL DEFAULT 0,
    round1_mode TEXT NULL,
    row_seq BIGSERIAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_discussion_sessions_updated
    ON discussion_sessions (updated_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_discussion_sessions_workspace
    ON discussion_sessions (workspace_id, updated_at_ms DESC);

CREATE TABLE IF NOT EXISTS discussion_turns (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    turn_seq BIGINT NOT NULL,
    role TEXT NOT NULL,
    model TEXT NOT NULL,
    text TEXT NOT NULL,
    reasoning_summary TEXT NULL,
    job_id TEXT NOT NULL,
    round_index BIGINT NOT NULL,
    step_label TEXT NULL,
    is_steering BIGINT NOT NULL,
    events_json TEXT NOT NULL,
    created_at_ms BIGINT NOT NULL,
    latency_ms BIGINT NULL,
    step_id TEXT NULL,
    PRIMARY KEY (session_id, turn_seq)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_discussion_turns_confirmed_step
    ON discussion_turns (session_id, step_id)
    WHERE step_id IS NOT NULL AND role != 'human';

CREATE TABLE IF NOT EXISTS discussion_epoch_completions (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    epoch_number BIGINT NOT NULL,
    conclusion_turn_seq BIGINT NOT NULL,
    ended_at_ms BIGINT NOT NULL,
    termination_reason TEXT NOT NULL,
    consensus_outcome TEXT NOT NULL,
    has_concrete_disagreement BIGINT NOT NULL,
    summary_headline TEXT NOT NULL,
    PRIMARY KEY (session_id, epoch_number)
);

CREATE INDEX IF NOT EXISTS idx_discussion_completion_cursor
    ON discussion_epoch_completions (ended_at_ms DESC, session_id DESC, epoch_number DESC);

CREATE TABLE IF NOT EXISTS discussion_interventions (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    seq BIGSERIAL PRIMARY KEY,
    request_id TEXT NOT NULL,
    text TEXT NOT NULL,
    assigned_epoch BIGINT NOT NULL,
    disposition TEXT NOT NULL,
    committed_at_ms BIGINT NOT NULL,
    summary_headline TEXT NOT NULL,
    consumed_at_ms BIGINT NULL,
    consumed_turn_seq BIGINT NULL,
    kind TEXT NOT NULL DEFAULT 'general',
    premise_override_mode TEXT NOT NULL DEFAULT 'after_current_phase',
    lifecycle TEXT NOT NULL DEFAULT 'accepted',
    expected_boundary TEXT NULL,
    request_fingerprint TEXT NULL,
    UNIQUE (session_id, request_id)
);

CREATE INDEX IF NOT EXISTS idx_discussion_interventions_pending
    ON discussion_interventions (session_id, disposition, consumed_at_ms, seq);

CREATE TABLE IF NOT EXISTS discussion_plan_history (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    plan_id TEXT PRIMARY KEY,
    plan_title TEXT NOT NULL,
    plan_prompt TEXT NOT NULL,
    recommended_mode TEXT NOT NULL,
    moderator_model TEXT NOT NULL,
    cited_paths_json TEXT NOT NULL,
    generated_at_ms BIGINT NOT NULL,
    launches_json TEXT NOT NULL DEFAULT '[]',
    dag_blueprint_json TEXT NULL,
    row_seq BIGSERIAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_discussion_plan_history_session
    ON discussion_plan_history (session_id, generated_at_ms DESC);

CREATE TABLE IF NOT EXISTS discussion_step_identities (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    step_id TEXT NOT NULL,
    step_index BIGINT NULL,
    PRIMARY KEY (session_id, step_id),
    UNIQUE (session_id, step_index)
);

CREATE TABLE IF NOT EXISTS discussion_step_attempts (
    session_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    runner_instance_id TEXT NOT NULL,
    run_generation BIGINT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('registered', 'unknown', 'no_dispatch', 'reaped', 'completed')),
    draft_text TEXT NULL,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (session_id, step_id, run_id),
    FOREIGN KEY (session_id, step_id)
        REFERENCES discussion_step_identities(session_id, step_id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_discussion_step_attempts_unresolved
    ON discussion_step_attempts (session_id, step_id)
    WHERE state IN ('registered', 'unknown');

CREATE INDEX IF NOT EXISTS idx_discussion_step_attempts_drafts
    ON discussion_step_attempts (session_id, step_id, updated_at_ms DESC)
    WHERE draft_text IS NOT NULL;

CREATE TABLE IF NOT EXISTS discussion_assistant_attempts (
    reservation_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    run_generation BIGINT NOT NULL,
    phase_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    assistant_index BIGINT NOT NULL,
    run_id TEXT NOT NULL,
    input_sha256 TEXT NOT NULL,
    state TEXT NOT NULL,
    settled BIGINT NOT NULL DEFAULT 0,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_discussion_assistant_attempts_session
    ON discussion_assistant_attempts (session_id, run_generation);
";

/// Initialize a fresh PostgreSQL Discussion schema or validate an existing v8 schema.
pub(crate) fn initialize_or_validate(
    conn: &PgConn,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let applied_at_ms = now_ms.max(0);
    conn.with_client(move |client| {
        let mut tx = client.transaction().map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("schema tx", &error))
        })?;
        tx.execute(ADVISORY_LOCK_SQL, &[&DISCUSSION_ADVISORY_LOCK_ID])
            .map_err(|error| {
                DiscussionStoreError::Postgres(redact_pg_error("schema lock", &error))
            })?;
        tx.batch_execute(SCHEMA_MIGRATIONS_TABLE_SQL)
            .map_err(|error| {
                DiscussionStoreError::Postgres(redact_pg_error("schema migrations ddl", &error))
            })?;

        let existing_version = tx
            .query_opt(SELECT_SCHEMA_VERSION_SQL, &[&SCHEMA_COMPONENT])
            .map_err(|error| {
                DiscussionStoreError::Postgres(redact_pg_error("schema version query", &error))
            })?
            .map(|row| row.get::<_, i32>(0));

        match existing_version {
            None => initialize_fresh_schema(&mut tx, applied_at_ms)?,
            Some(PG_SCHEMA_VERSION) => validate_schema(&mut tx)?,
            Some(_) => return Err(DiscussionStoreError::CorruptDatabase),
        }

        tx.commit().map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("schema commit", &error))
        })?;
        Ok(())
    })
}

fn initialize_fresh_schema(
    tx: &mut postgres::Transaction<'_>,
    applied_at_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let has_sessions: bool = tx
        .query_one(DISCUSSION_SESSIONS_EXISTS_SQL, &[])
        .map_err(|error| DiscussionStoreError::Postgres(redact_pg_error("schema probe", &error)))?
        .get(0);
    if has_sessions {
        return Err(DiscussionStoreError::CorruptDatabase);
    }
    tx.batch_execute(PG_V8_SCHEMA_DDL).map_err(|error| {
        DiscussionStoreError::Postgres(redact_pg_error("discussion ddl", &error))
    })?;
    tx.execute(
        UPSERT_SCHEMA_VERSION_SQL,
        &[&SCHEMA_COMPONENT, &PG_SCHEMA_VERSION, &applied_at_ms],
    )
    .map_err(|error| {
        DiscussionStoreError::Postgres(redact_pg_error("schema version upsert", &error))
    })?;
    Ok(())
}

fn validate_schema(tx: &mut postgres::Transaction<'_>) -> Result<(), DiscussionStoreError> {
    let all_present: bool = tx
        .query_one(REQUIRED_TABLES_PRESENT_SQL, &[])
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("schema validate", &error))
        })?
        .get(0);
    if !all_present {
        return Err(DiscussionStoreError::CorruptDatabase);
    }
    tx.batch_execute(
        "ALTER TABLE discussion_plan_history ADD COLUMN IF NOT EXISTS dag_blueprint_json TEXT NULL;",
    )
    .map_err(|error| {
        DiscussionStoreError::Postgres(redact_pg_error("schema blueprint column", &error))
    })?;
    Ok(())
}

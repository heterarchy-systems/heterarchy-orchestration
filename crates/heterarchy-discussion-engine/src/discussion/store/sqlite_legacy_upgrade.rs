//! Legacy SQLite v1..v7 -> v8 schema upgrade pipeline used exclusively during
//! one-time staged SQLite -> PostgreSQL live data import.

use std::collections::{HashMap, HashSet};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use super::super::wire::{
    DiscussionFrozenPromptBundle, DiscussionRole, DiscussionStepWire,
    DiscussionTurnAttributionWire, compute_prompt_bundle_sha256, sha256_hex,
};
use super::{
    APPLICATION_ID, DiscussionStoreError, SCHEMA_VERSION, StepIdentity,
    StoredPromptBundleContentRef, StoredPromptBundleSessionMetaRef,
    encode_turn_attributions_for_storage, intervention_request_fingerprint_components, role_to_str,
    step_identity_matches, u32_from_i64,
};

const PRAGMA_TABLE_INFO_SESSIONS: &str = "PRAGMA table_info(discussion_sessions)";
const PRAGMA_TABLE_INFO_TURNS: &str = "PRAGMA table_info(discussion_turns)";
const PRAGMA_TABLE_INFO_INTERVENTIONS: &str = "PRAGMA table_info(discussion_interventions)";
const PRAGMA_TABLE_INFO_PLAN_HISTORY: &str = "PRAGMA table_info(discussion_plan_history)";

const V4_SESSION_COLUMNS: &[(&str, &str)] = &[
    (
        "personas_json",
        "ALTER TABLE discussion_sessions ADD COLUMN personas_json TEXT NOT NULL DEFAULT '{}'",
    ),
    (
        "parent_session_id",
        "ALTER TABLE discussion_sessions ADD COLUMN parent_session_id TEXT NULL",
    ),
    (
        "forked_from_turn_seq",
        "ALTER TABLE discussion_sessions ADD COLUMN forked_from_turn_seq INTEGER NULL",
    ),
    (
        "branch_label",
        "ALTER TABLE discussion_sessions ADD COLUMN branch_label TEXT NULL",
    ),
    (
        "quota_exhausted_role",
        "ALTER TABLE discussion_sessions ADD COLUMN quota_exhausted_role TEXT NULL",
    ),
    (
        "adr_receipt_json",
        "ALTER TABLE discussion_sessions ADD COLUMN adr_receipt_json TEXT NULL",
    ),
    (
        "compactions_json",
        "ALTER TABLE discussion_sessions ADD COLUMN compactions_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "pending_extension_json",
        "ALTER TABLE discussion_sessions ADD COLUMN pending_extension_json TEXT NULL",
    ),
    (
        "last_cap_decision_rounds",
        "ALTER TABLE discussion_sessions ADD COLUMN last_cap_decision_rounds INTEGER NULL",
    ),
];

const V6_SESSION_COLUMNS: &[(&str, &str)] = &[
    (
        "spec_revision",
        "ALTER TABLE discussion_sessions ADD COLUMN spec_revision INTEGER NOT NULL DEFAULT 0",
    ),
    (
        "spec_json",
        "ALTER TABLE discussion_sessions ADD COLUMN spec_json TEXT NULL",
    ),
    (
        "current_phase",
        "ALTER TABLE discussion_sessions ADD COLUMN current_phase TEXT NULL",
    ),
    (
        "current_baseline_json",
        "ALTER TABLE discussion_sessions ADD COLUMN current_baseline_json TEXT NULL",
    ),
    (
        "budget_json",
        "ALTER TABLE discussion_sessions ADD COLUMN budget_json TEXT NULL",
    ),
    (
        "issues_json",
        "ALTER TABLE discussion_sessions ADD COLUMN issues_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "phase_plans_json",
        "ALTER TABLE discussion_sessions ADD COLUMN phase_plans_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "resolution_drafts_json",
        "ALTER TABLE discussion_sessions ADD COLUMN resolution_drafts_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "final_stances_json",
        "ALTER TABLE discussion_sessions ADD COLUMN final_stances_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "participant_failures_json",
        "ALTER TABLE discussion_sessions ADD COLUMN participant_failures_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "outcome_axes_json",
        "ALTER TABLE discussion_sessions ADD COLUMN outcome_axes_json TEXT NULL",
    ),
    (
        "epoch_archives_json",
        "ALTER TABLE discussion_sessions ADD COLUMN epoch_archives_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "pause_reason",
        "ALTER TABLE discussion_sessions ADD COLUMN pause_reason TEXT NULL",
    ),
    (
        "turn_attributions_json",
        "ALTER TABLE discussion_sessions ADD COLUMN turn_attributions_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "step_attributions_json",
        "ALTER TABLE discussion_sessions ADD COLUMN step_attributions_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "assistant_receipts_json",
        "ALTER TABLE discussion_sessions ADD COLUMN assistant_receipts_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "image_paths_json",
        "ALTER TABLE discussion_sessions ADD COLUMN image_paths_json TEXT NOT NULL DEFAULT '[]'",
    ),
    (
        "enable_ui_mockups",
        "ALTER TABLE discussion_sessions ADD COLUMN enable_ui_mockups INTEGER NOT NULL DEFAULT 0",
    ),
];

const V6_INTERVENTION_COLUMNS: &[(&str, &str)] = &[
    (
        "kind",
        "ALTER TABLE discussion_interventions ADD COLUMN kind TEXT NOT NULL DEFAULT 'general'",
    ),
    (
        "premise_override_mode",
        "ALTER TABLE discussion_interventions ADD COLUMN premise_override_mode TEXT NOT NULL DEFAULT 'after_current_phase'",
    ),
    (
        "lifecycle",
        "ALTER TABLE discussion_interventions ADD COLUMN lifecycle TEXT NOT NULL DEFAULT 'accepted'",
    ),
    (
        "expected_boundary",
        "ALTER TABLE discussion_interventions ADD COLUMN expected_boundary TEXT NULL",
    ),
];

const V4_TABLES_DDL: &str = r"
CREATE TABLE IF NOT EXISTS discussion_epoch_completions (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    epoch_number INTEGER NOT NULL,
    conclusion_turn_seq INTEGER NOT NULL,
    ended_at_ms INTEGER NOT NULL,
    termination_reason TEXT NOT NULL,
    consensus_outcome TEXT NOT NULL,
    has_concrete_disagreement INTEGER NOT NULL,
    summary_headline TEXT NOT NULL,
    PRIMARY KEY (session_id, epoch_number)
);
CREATE TABLE IF NOT EXISTS discussion_interventions (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id TEXT NOT NULL,
    text TEXT NOT NULL,
    assigned_epoch INTEGER NOT NULL,
    disposition TEXT NOT NULL,
    committed_at_ms INTEGER NOT NULL,
    summary_headline TEXT NOT NULL,
    consumed_at_ms INTEGER NULL,
    consumed_turn_seq INTEGER NULL,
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
    generated_at_ms INTEGER NOT NULL,
    launches_json TEXT NOT NULL DEFAULT '[]',
    dag_blueprint_json TEXT NULL
);
CREATE INDEX IF NOT EXISTS idx_discussion_plan_history_session
    ON discussion_plan_history (session_id, generated_at_ms DESC);
";

const V5_TABLES_DDL: &str = r"
CREATE TABLE IF NOT EXISTS discussion_step_identities (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    step_id TEXT NOT NULL,
    step_index INTEGER NULL,
    PRIMARY KEY (session_id, step_id),
    UNIQUE (session_id, step_index)
);
CREATE TABLE IF NOT EXISTS discussion_step_attempts (
    session_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    runner_instance_id TEXT NOT NULL,
    run_generation INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('registered', 'unknown', 'no_dispatch', 'reaped', 'completed')),
    draft_text TEXT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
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
CREATE UNIQUE INDEX IF NOT EXISTS idx_discussion_turns_confirmed_step
    ON discussion_turns (session_id, step_id)
    WHERE step_id IS NOT NULL AND role != 'human';
";

const V6_TABLES_DDL: &str = r"
CREATE TABLE IF NOT EXISTS discussion_moderator_prompts (
    prompt_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    description TEXT NOT NULL,
    protocol_kind TEXT NOT NULL,
    instructions TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS discussion_assistant_attempts (
    reservation_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    run_generation INTEGER NOT NULL,
    phase_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    assistant_index INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    input_sha256 TEXT NOT NULL,
    state TEXT NOT NULL,
    settled INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_discussion_assistant_attempts_session
    ON discussion_assistant_attempts (session_id, run_generation);
";

const V8_TABLES_DDL: &str = r"
CREATE TABLE IF NOT EXISTS discussion_prompt_bundles (
    bundle_sha256 TEXT PRIMARY KEY,
    bundle_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
";

#[cfg(any(test, feature = "test-support"))]
pub(crate) const SQLITE_FRESH_V8_DDL: &str = r"
CREATE TABLE discussion_prompt_bundles (
    bundle_sha256 TEXT PRIMARY KEY,
    bundle_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE discussion_moderator_prompts (
    prompt_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    description TEXT NOT NULL,
    protocol_kind TEXT NOT NULL,
    instructions TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE TABLE discussion_sessions (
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
    enable_web_search INTEGER NOT NULL,
    round_counter INTEGER NOT NULL,
    max_rounds INTEGER NOT NULL,
    steps_json TEXT NOT NULL,
    active_step_json TEXT NULL,
    unavailable_message TEXT NULL,
    stopped_by_user INTEGER NOT NULL,
    favorite INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    started_at_ms INTEGER NOT NULL,
    step_started_at_ms INTEGER NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    personas_json TEXT NOT NULL DEFAULT '{}',
    parent_session_id TEXT NULL,
    forked_from_turn_seq INTEGER NULL,
    branch_label TEXT NULL,
    quota_exhausted_role TEXT NULL,
    adr_receipt_json TEXT NULL,
    compactions_json TEXT NOT NULL DEFAULT '[]',
    pending_extension_json TEXT NULL,
    last_cap_decision_rounds INTEGER NULL,
    run_generation INTEGER NOT NULL DEFAULT 0,
    spec_revision INTEGER NOT NULL DEFAULT 0,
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
    enable_ui_mockups INTEGER NOT NULL DEFAULT 0,
    intervention_admission_closed INTEGER NOT NULL DEFAULT 0,
    round1_mode TEXT NULL
);
CREATE TABLE discussion_turns (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    turn_seq INTEGER NOT NULL,
    role TEXT NOT NULL,
    model TEXT NOT NULL,
    text TEXT NOT NULL,
    reasoning_summary TEXT NULL,
    job_id TEXT NOT NULL,
    round_index INTEGER NOT NULL,
    step_label TEXT NULL,
    is_steering INTEGER NOT NULL,
    events_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    latency_ms INTEGER NULL,
    step_id TEXT NULL,
    PRIMARY KEY (session_id, turn_seq)
);
CREATE TABLE discussion_epoch_completions (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    epoch_number INTEGER NOT NULL,
    conclusion_turn_seq INTEGER NOT NULL,
    ended_at_ms INTEGER NOT NULL,
    termination_reason TEXT NOT NULL,
    consensus_outcome TEXT NOT NULL,
    has_concrete_disagreement INTEGER NOT NULL,
    summary_headline TEXT NOT NULL,
    PRIMARY KEY (session_id, epoch_number)
);
CREATE TABLE discussion_interventions (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id TEXT NOT NULL,
    text TEXT NOT NULL,
    assigned_epoch INTEGER NOT NULL,
    disposition TEXT NOT NULL,
    committed_at_ms INTEGER NOT NULL,
    summary_headline TEXT NOT NULL,
    consumed_at_ms INTEGER NULL,
    consumed_turn_seq INTEGER NULL,
    kind TEXT NOT NULL DEFAULT 'general',
    premise_override_mode TEXT NOT NULL DEFAULT 'after_current_phase',
    lifecycle TEXT NOT NULL DEFAULT 'accepted',
    expected_boundary TEXT NULL,
    request_fingerprint TEXT NULL,
    UNIQUE (session_id, request_id)
);
CREATE TABLE discussion_plan_history (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    plan_id TEXT PRIMARY KEY,
    plan_title TEXT NOT NULL,
    plan_prompt TEXT NOT NULL,
    recommended_mode TEXT NOT NULL,
    moderator_model TEXT NOT NULL,
    cited_paths_json TEXT NOT NULL,
    generated_at_ms INTEGER NOT NULL,
    launches_json TEXT NOT NULL DEFAULT '[]',
    dag_blueprint_json TEXT NULL
);
CREATE TABLE discussion_step_identities (
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    step_id TEXT NOT NULL,
    step_index INTEGER NULL,
    PRIMARY KEY (session_id, step_id),
    UNIQUE (session_id, step_index)
);
CREATE TABLE discussion_step_attempts (
    session_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    runner_instance_id TEXT NOT NULL,
    run_generation INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('registered', 'unknown', 'no_dispatch', 'reaped', 'completed')),
    draft_text TEXT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (session_id, step_id, run_id),
    FOREIGN KEY (session_id, step_id)
        REFERENCES discussion_step_identities(session_id, step_id) ON DELETE CASCADE
);
CREATE TABLE discussion_assistant_attempts (
    reservation_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
    run_generation INTEGER NOT NULL,
    phase_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    assistant_index INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    input_sha256 TEXT NOT NULL,
    state TEXT NOT NULL,
    settled INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE UNIQUE INDEX idx_discussion_turns_confirmed_step
    ON discussion_turns (session_id, step_id)
    WHERE step_id IS NOT NULL AND role != 'human';
CREATE UNIQUE INDEX idx_discussion_step_attempts_unresolved
    ON discussion_step_attempts (session_id, step_id)
    WHERE state IN ('registered', 'unknown');
PRAGMA application_id = 1212437315;
PRAGMA user_version = 8;
";

/// Validate and upgrade a staged legacy `discussions.sqlite3` copy to v8.
///
/// Returns `Ok(false)` when the file is an uninitialized empty SQLite DB (`(0, 0)` with
/// no user tables), `Ok(true)` when the DB is valid and upgraded to v8, or
/// `Err(DiscussionStoreError::CorruptDatabase)` on corrupt headers, foreign `application_id`,
/// or unsupported/future `user_version`.
pub(crate) fn upgrade_staged_sqlite_to_v8(
    conn: &mut Connection,
    now_ms: i64,
) -> Result<bool, DiscussionStoreError> {
    conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;")
        .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
    let app_id: i32 = conn
        .pragma_query_value(None, "application_id", |row| row.get(0))
        .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
    let user_ver: i32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(|_| DiscussionStoreError::CorruptDatabase)?;

    match (app_id, user_ver) {
        (0, 0) => {
            let user_tables: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
            if user_tables > 0 {
                return Err(DiscussionStoreError::CorruptDatabase);
            }
            Ok(false)
        }
        (APPLICATION_ID, 1..=3) => {
            migrate_to_v4(conn)?;
            ensure_v5_schema(conn)?;
            ensure_v6_schema(conn)?;
            ensure_v7_schema(conn)?;
            ensure_v8_schema(conn, now_ms)?;
            Ok(true)
        }
        (APPLICATION_ID, 4 | 5) => {
            ensure_v5_schema(conn)?;
            ensure_v6_schema(conn)?;
            ensure_v7_schema(conn)?;
            ensure_v8_schema(conn, now_ms)?;
            Ok(true)
        }
        (APPLICATION_ID, 6) => {
            ensure_v6_schema(conn)?;
            ensure_v7_schema(conn)?;
            ensure_v8_schema(conn, now_ms)?;
            Ok(true)
        }
        (APPLICATION_ID, 7) => {
            ensure_v7_schema(conn)?;
            ensure_v8_schema(conn, now_ms)?;
            Ok(true)
        }
        (APPLICATION_ID, SCHEMA_VERSION) => Ok(true),
        _ => Err(DiscussionStoreError::CorruptDatabase),
    }
}

fn migrate_to_v4(conn: &mut Connection) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    for (column, alter_sql) in V4_SESSION_COLUMNS {
        ensure_column_in_tx(&tx, "discussion_sessions", column, alter_sql)?;
    }
    ensure_column_in_tx(
        &tx,
        "discussion_turns",
        "latency_ms",
        "ALTER TABLE discussion_turns ADD COLUMN latency_ms INTEGER NULL",
    )?;
    tx.execute_batch(V4_TABLES_DDL)?;
    tx.pragma_update(None, "user_version", 4)?;
    tx.commit()?;
    Ok(())
}

fn ensure_v5_schema(conn: &mut Connection) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "run_generation",
        "ALTER TABLE discussion_sessions ADD COLUMN run_generation INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_turns",
        "step_id",
        "ALTER TABLE discussion_turns ADD COLUMN step_id TEXT NULL",
    )?;
    tx.execute_batch(V5_TABLES_DDL)?;
    backfill_step_identities_sqlite_in_tx(&tx)?;
    tx.pragma_update(None, "user_version", 5)?;
    tx.commit()?;
    Ok(())
}

fn ensure_v6_schema(conn: &mut Connection) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    for (column, alter_sql) in V6_SESSION_COLUMNS {
        ensure_column_in_tx(&tx, "discussion_sessions", column, alter_sql)?;
    }
    for (column, alter_sql) in V6_INTERVENTION_COLUMNS {
        ensure_column_in_tx(&tx, "discussion_interventions", column, alter_sql)?;
    }
    tx.execute_batch(V6_TABLES_DDL)?;
    tx.pragma_update(None, "user_version", 6)?;
    tx.commit()?;
    Ok(())
}

fn ensure_v7_schema(conn: &mut Connection) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "intervention_admission_closed",
        "ALTER TABLE discussion_sessions ADD COLUMN intervention_admission_closed INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "round1_mode",
        "ALTER TABLE discussion_sessions ADD COLUMN round1_mode TEXT NULL",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_interventions",
        "request_fingerprint",
        "ALTER TABLE discussion_interventions ADD COLUMN request_fingerprint TEXT NULL",
    )?;
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_discussion_completion_cursor ON discussion_epoch_completions (ended_at_ms DESC, session_id DESC, epoch_number DESC);",
    )?;
    backfill_v7_intervention_fingerprints_in_tx(&tx)?;
    tx.pragma_update(None, "user_version", 7)?;
    tx.commit()?;
    Ok(())
}

fn backfill_v7_intervention_fingerprints_in_tx(
    tx: &Transaction<'_>,
) -> Result<(), DiscussionStoreError> {
    let legacy_interventions = {
        let mut stmt = tx.prepare(
            "SELECT i.session_id, i.request_id, i.text, i.kind, i.premise_override_mode FROM discussion_interventions i JOIN discussion_sessions s ON s.session_id = i.session_id WHERE i.request_fingerprint IS NULL AND s.image_paths_json = '[]'",
        )?;
        stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let no_attachments: Vec<String> = Vec::new();
    for (session_id, request_id, text, kind, mode) in legacy_interventions {
        if !matches!(kind.as_str(), "general" | "premise_override")
            || !matches!(
                mode.as_str(),
                "after_current_phase" | "restart_phase_immediately"
            )
        {
            continue;
        }
        let fingerprint = intervention_request_fingerprint_components(
            text.trim(),
            &kind,
            &mode,
            &no_attachments,
        )?;
        tx.execute(
            "UPDATE discussion_interventions SET request_fingerprint = ?1 WHERE session_id = ?2 AND request_id = ?3 AND request_fingerprint IS NULL",
            params![fingerprint, session_id, request_id],
        )?;
    }
    Ok(())
}

fn ensure_v8_schema(conn: &mut Connection, now_ms: i64) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch("DROP TABLE IF EXISTS discussion_private_assistant_briefs;")?;
    tx.execute_batch(V8_TABLES_DDL)?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "prompt_bundle_sha256",
        "ALTER TABLE discussion_sessions ADD COLUMN prompt_bundle_sha256 TEXT NULL REFERENCES discussion_prompt_bundles(bundle_sha256)",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "prompt_bundle_meta_json",
        "ALTER TABLE discussion_sessions ADD COLUMN prompt_bundle_meta_json TEXT NULL",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_plan_history",
        "dag_blueprint_json",
        "ALTER TABLE discussion_plan_history ADD COLUMN dag_blueprint_json TEXT NULL",
    )?;
    migrate_v8_prompt_bundles_in_tx(&tx, now_ms)?;
    strip_v8_turn_attribution_prose_in_tx(&tx)?;
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    tx.commit()?;
    Ok(())
}

fn migrate_v8_prompt_bundles_in_tx(
    tx: &Transaction<'_>,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    if !table_has_column_in_tx(tx, "discussion_sessions", "prompt_bundle_json")? {
        return Ok(());
    }
    let rows: Vec<(String, String, i64)> = {
        let mut stmt = tx.prepare(
            "SELECT session_id, prompt_bundle_json, created_at_ms FROM discussion_sessions WHERE prompt_bundle_json IS NOT NULL",
        )?;
        stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (session_id, raw_json, created_at_ms) in rows {
        let bundle_created_at = if created_at_ms > 0 {
            created_at_ms
        } else {
            now_ms
        };
        if let Ok(bundle) = serde_json::from_str::<DiscussionFrozenPromptBundle>(&raw_json)
            && !bundle.bundle_sha256.trim().is_empty()
            && compute_prompt_bundle_sha256(&bundle) == bundle.bundle_sha256
        {
            let (bundle_sha256, meta_json) =
                store_prompt_bundle_sqlite_in_tx(tx, &bundle, bundle_created_at)?;
            tx.execute(
                "UPDATE discussion_sessions SET prompt_bundle_sha256 = ?1, prompt_bundle_meta_json = ?2 WHERE session_id = ?3",
                params![bundle_sha256, meta_json, session_id],
            )?;
        } else {
            let corrupt_key = format!("corrupt:{}", sha256_hex(&raw_json));
            tx.execute(
                "INSERT OR IGNORE INTO discussion_prompt_bundles (bundle_sha256, bundle_json, created_at_ms) VALUES (?1, ?2, ?3)",
                params![corrupt_key, raw_json, bundle_created_at],
            )?;
            tx.execute(
                "UPDATE discussion_sessions SET prompt_bundle_sha256 = ?1, prompt_bundle_meta_json = NULL WHERE session_id = ?2",
                params![corrupt_key, session_id],
            )?;
        }
    }
    tx.execute_batch("ALTER TABLE discussion_sessions DROP COLUMN prompt_bundle_json;")?;
    Ok(())
}

fn store_prompt_bundle_sqlite_in_tx(
    tx: &Transaction<'_>,
    bundle: &DiscussionFrozenPromptBundle,
    now_ms: i64,
) -> Result<(String, String), DiscussionStoreError> {
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM discussion_prompt_bundles WHERE bundle_sha256 = ?1)",
        params![bundle.bundle_sha256],
        |row| row.get(0),
    )?;
    if !exists {
        let content = StoredPromptBundleContentRef {
            encoding_version: bundle.encoding_version,
            bundle_version: &bundle.bundle_version,
            assembler_version: bundle.assembler_version,
            output_schema_version: bundle.output_schema_version,
            assets: &bundle.assets,
            harness_snapshot: &bundle.harness_snapshot,
            timeouts_snapshot: bundle.timeouts_snapshot,
            bundle_sha256: &bundle.bundle_sha256,
        };
        let content_json = serde_json::to_string(&content)?;
        tx.execute(
            "INSERT INTO discussion_prompt_bundles (bundle_sha256, bundle_json, created_at_ms) VALUES (?1, ?2, ?3)",
            params![bundle.bundle_sha256, content_json, now_ms],
        )?;
    }
    let meta = StoredPromptBundleSessionMetaRef {
        snapshot_id: &bundle.snapshot_id,
        parent_snapshot_id: bundle.parent_snapshot_id.as_deref(),
        bundle_upgraded_on_fork: bundle.bundle_upgraded_on_fork,
        frozen_at_ms: bundle.frozen_at_ms,
    };
    let meta_json = serde_json::to_string(&meta)?;
    Ok((bundle.bundle_sha256.clone(), meta_json))
}

fn strip_v8_turn_attribution_prose_in_tx(tx: &Transaction<'_>) -> Result<(), DiscussionStoreError> {
    let attr_rows: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT session_id, turn_attributions_json FROM discussion_sessions WHERE turn_attributions_json != '[]'",
        )?;
        stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut turns_stmt = tx.prepare(
        "SELECT turn_seq, text FROM discussion_turns WHERE session_id = ?1 ORDER BY turn_seq ASC",
    )?;
    for (session_id, raw_attrs) in attr_rows {
        let Ok(attrs) = serde_json::from_str::<Vec<DiscussionTurnAttributionWire>>(&raw_attrs)
        else {
            continue;
        };
        if !attrs.iter().any(|attr| attr.prose_text.is_some()) {
            continue;
        }
        let turn_text_by_seq: HashMap<u32, String> = {
            let mut map = HashMap::new();
            let mut rows = turns_stmt.query(params![session_id])?;
            while let Some(row) = rows.next()? {
                let seq = u32_from_i64(row.get(0)?)?;
                let text: String = row.get(1)?;
                map.insert(seq, text);
            }
            map
        };
        let encoded = encode_turn_attributions_for_storage(&attrs, &turn_text_by_seq)?;
        if encoded != raw_attrs {
            tx.execute(
                "UPDATE discussion_sessions SET turn_attributions_json = ?1 WHERE session_id = ?2",
                params![encoded, session_id],
            )?;
        }
    }
    Ok(())
}

fn table_has_column_in_tx(
    tx: &Transaction<'_>,
    table: &str,
    column: &str,
) -> Result<bool, DiscussionStoreError> {
    let pragma_sql = match table {
        "discussion_sessions" => PRAGMA_TABLE_INFO_SESSIONS,
        "discussion_turns" => PRAGMA_TABLE_INFO_TURNS,
        "discussion_interventions" => PRAGMA_TABLE_INFO_INTERVENTIONS,
        "discussion_plan_history" => PRAGMA_TABLE_INFO_PLAN_HISTORY,
        _ => return Err(DiscussionStoreError::CorruptDatabase),
    };
    let mut stmt = tx.prepare(pragma_sql)?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn ensure_column_in_tx(
    tx: &Transaction<'_>,
    table: &str,
    column: &str,
    alter_sql: &'static str,
) -> Result<(), DiscussionStoreError> {
    if !table_has_column_in_tx(tx, table, column)? {
        tx.execute(alter_sql, [])?;
    }
    Ok(())
}

fn backfill_step_identities_sqlite_in_tx(tx: &Transaction<'_>) -> Result<(), DiscussionStoreError> {
    let sessions: Vec<(String, String)> = {
        let mut stmt = tx.prepare("SELECT session_id, steps_json FROM discussion_sessions")?;
        stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (session_id, steps_json) in &sessions {
        let steps: Vec<DiscussionStepWire> = serde_json::from_str(steps_json)?;
        sync_step_identities_sqlite_in_tx(tx, session_id, &steps)?;
    }
    for (session_id, steps_json) in sessions {
        let steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
        attribute_legacy_turns_sqlite_in_tx(tx, &session_id, &steps)?;
    }
    Ok(())
}

fn sync_step_identities_sqlite_in_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    steps: &[DiscussionStepWire],
) -> Result<(), DiscussionStoreError> {
    let old_steps: Vec<DiscussionStepWire> = tx
        .query_row(
            "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1",
            params![session_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|raw| serde_json::from_str(&raw))
        .transpose()?
        .unwrap_or_default();
    let old_ids: Vec<(usize, StepIdentity)> = {
        let mut stmt = tx.prepare(
            "SELECT step_index, step_id FROM discussion_step_identities WHERE session_id = ?1 AND step_index IS NOT NULL ORDER BY step_index",
        )?;
        let mut rows = stmt.query(params![session_id])?;
        let mut values = Vec::new();
        while let Some(row) = rows.next()? {
            let index = usize::try_from(row.get::<_, i64>(0)?)
                .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
            values.push((index, StepIdentity(row.get(1)?)));
        }
        values
    };
    let mut used_old = vec![false; old_ids.len()];
    let mut assigned: Vec<Option<StepIdentity>> = vec![None; steps.len()];
    for (new_index, step) in steps.iter().enumerate() {
        let exact = old_ids.iter().enumerate().find_map(|(pos, (old_idx, id))| {
            (!used_old[pos]
                && old_steps
                    .get(*old_idx)
                    .is_some_and(|old| step_identity_matches(old, step)))
            .then_some((pos, id.clone()))
        });
        if let Some((pos, id)) = exact {
            used_old[pos] = true;
            assigned[new_index] = Some(id);
        }
    }
    tx.execute(
        "UPDATE discussion_step_identities SET step_index = -step_index - 1 WHERE session_id = ?1 AND step_index IS NOT NULL",
        params![session_id],
    )?;
    for (index, maybe_id) in assigned.into_iter().enumerate() {
        let id = maybe_id.unwrap_or_else(|| StepIdentity(format!("step-{}", uuid::Uuid::now_v7())));
        tx.execute(
            r"
            INSERT INTO discussion_step_identities (session_id, step_id, step_index)
            VALUES (?1, ?2, ?3)
            ON CONFLICT(session_id, step_id) DO UPDATE SET step_index = excluded.step_index
            ",
            params![
                session_id,
                id.0,
                i64::try_from(index).map_err(|_| DiscussionStoreError::CorruptDatabase)?,
            ],
        )?;
    }
    tx.execute(
        "UPDATE discussion_step_identities SET step_index = NULL WHERE session_id = ?1 AND step_index < 0",
        params![session_id],
    )?;
    Ok(())
}

fn attribute_legacy_turns_sqlite_in_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    steps: &[DiscussionStepWire],
) -> Result<(), DiscussionStoreError> {
    let turns: Vec<(i64, String, i64, Option<String>)> = {
        let mut stmt = tx.prepare(
            "SELECT turn_seq, role, round_index, step_label FROM discussion_turns WHERE session_id = ?1 AND step_id IS NULL AND role != 'human' ORDER BY turn_seq",
        )?;
        stmt.query_map(params![session_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let candidates: Vec<Vec<usize>> = turns
        .iter()
        .map(|(_, role, round, label)| {
            steps
                .iter()
                .enumerate()
                .filter_map(|(index, step)| {
                    (role_to_str(DiscussionRole::from(step.role)) == role
                        && i64::from(step.round) == *round
                        && label.as_deref() == Some(step.short_label.as_str()))
                    .then_some(index)
                })
                .collect()
        })
        .collect();
    let mut candidate_counts = HashMap::<usize, usize>::new();
    for possible in &candidates {
        if let [index] = possible.as_slice() {
            *candidate_counts.entry(*index).or_default() += 1;
        }
    }
    let mut already_attributed: HashSet<String> = {
        let mut stmt = tx.prepare(
            "SELECT step_id FROM discussion_turns WHERE session_id = ?1 AND step_id IS NOT NULL AND role != 'human'",
        )?;
        stmt.query_map(params![session_id], |row| row.get(0))?
            .collect::<Result<HashSet<_>, _>>()?
    };
    for ((turn_seq, _, _, _), possible) in turns.iter().zip(candidates) {
        let [index] = possible.as_slice() else {
            continue;
        };
        if candidate_counts.get(index) != Some(&1) {
            continue;
        }
        let Some((step_id,)) = tx
            .query_row(
                "SELECT step_id FROM discussion_step_identities WHERE session_id = ?1 AND step_index = ?2",
                params![
                    session_id,
                    i64::try_from(*index).map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                ],
                |row| Ok((row.get::<_, String>(0)?,)),
            )
            .optional()?
        else {
            return Err(DiscussionStoreError::CorruptDatabase);
        };
        if already_attributed.contains(&step_id) {
            continue;
        }
        let changed = tx.execute(
            "UPDATE discussion_turns SET step_id = ?1 WHERE session_id = ?2 AND turn_seq = ?3 AND step_id IS NULL",
            params![step_id, session_id, turn_seq],
        )?;
        if changed == 1 {
            already_attributed.insert(step_id);
        }
    }
    Ok(())
}

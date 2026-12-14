//! Automatic, atomic, zero-loss one-time legacy `discussions.sqlite3` -> PostgreSQL importer.
//!
//! When `discussion_legacy_sqlite_imports (singleton = 1)` does not exist yet and
//! `<data_root>/discussions.sqlite3` exists on disk, this module stages a read-only
//! copy (leaving the original SQLite file untouched as backup), runs the legacy
//! v1..v7 -> v8 SQLite upgrade pipeline on the staged copy, validates prompt-bundle
//! SHA-256 digests, copies all 10 tables in FK order inside one PostgreSQL
//! transaction, verifies exact 10-table row-count and prompt-bundle digest parity,
//! and records `discussion_legacy_sqlite_imports (singleton = 1)` atomically.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use postgres::types::ToSql;
use rusqlite::Connection;

use super::super::wire::{DiscussionFrozenPromptBundle, compute_prompt_bundle_sha256, sha256_hex};
use super::pg_db::PgConn;
use super::pg_schema::{ADVISORY_LOCK_SQL, DISCUSSION_ADVISORY_LOCK_ID};
use super::pg_worker::redact_pg_error;
use super::sqlite_legacy_upgrade::upgrade_staged_sqlite_to_v8;
use super::{DB_FILENAME, DiscussionStoreError, StoredPromptBundleContent, ensure_not_symlink};

const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";

const SELECT_IMPORT_MARKER_SQL: &str =
    "SELECT 1 FROM discussion_legacy_sqlite_imports WHERE singleton = 1";
const INSERT_IMPORT_MARKER_SQL: &str = r"
INSERT INTO discussion_legacy_sqlite_imports (singleton, imported_at_ms, sessions_count, turns_count)
VALUES (1, $1, $2, $3)
";

const RESET_INTERVENTIONS_SEQ_SQL: &str = r"
SELECT setval(
    pg_get_serial_sequence('discussion_interventions', 'seq'),
    COALESCE((SELECT MAX(seq) FROM discussion_interventions), 1),
    (SELECT COUNT(*) > 0 FROM discussion_interventions)
)
";

const PG_INSERT_PROMPT_BUNDLE_SQL: &str = r"
INSERT INTO discussion_prompt_bundles (bundle_sha256, bundle_json, created_at_ms)
VALUES ($1, $2, $3)
";

const PG_INSERT_MODERATOR_PROMPT_SQL: &str = r"
INSERT INTO discussion_moderator_prompts (
    prompt_id, display_name, description, protocol_kind, instructions, sha256, updated_at_ms
) VALUES ($1, $2, $3, $4, $5, $6, $7)
";

const PG_INSERT_SESSION_SQL: &str = r"
INSERT INTO discussion_sessions (
    session_id, request_id, title, goal, preset_id, harness_version, status,
    workspace_id, workspace_name, workspace_path, models_json, attached_skills_json,
    skill_instructions_json, enable_web_search, round_counter, max_rounds, steps_json,
    active_step_json, unavailable_message, stopped_by_user, favorite, revision,
    started_at_ms, step_started_at_ms, created_at_ms, updated_at_ms, personas_json,
    parent_session_id, forked_from_turn_seq, branch_label, quota_exhausted_role,
    adr_receipt_json, compactions_json, pending_extension_json, last_cap_decision_rounds,
    run_generation, spec_revision, spec_json, current_phase, current_baseline_json,
    budget_json, issues_json, phase_plans_json, resolution_drafts_json, final_stances_json,
    participant_failures_json, outcome_axes_json, pause_reason, turn_attributions_json,
    step_attributions_json, prompt_bundle_sha256, prompt_bundle_meta_json,
    assistant_receipts_json, image_paths_json, epoch_archives_json, enable_ui_mockups,
    intervention_admission_closed, round1_mode
) VALUES (
    $1, $2, $3, $4, $5, $6, $7,
    $8, $9, $10, $11, $12,
    $13, $14, $15, $16, $17,
    $18, $19, $20, $21, $22,
    $23, $24, $25, $26, $27,
    $28, $29, $30, $31,
    $32, $33, $34, $35,
    $36, $37, $38, $39, $40,
    $41, $42, $43, $44, $45,
    $46, $47, $48, $49,
    $50, $51, $52,
    $53, $54, $55, $56,
    $57, $58
)
";

const PG_INSERT_TURN_SQL: &str = r"
INSERT INTO discussion_turns (
    session_id, turn_seq, role, model, text, reasoning_summary, job_id,
    round_index, step_label, is_steering, events_json, created_at_ms, latency_ms, step_id
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
";

const PG_INSERT_EPOCH_COMPLETION_SQL: &str = r"
INSERT INTO discussion_epoch_completions (
    session_id, epoch_number, conclusion_turn_seq, ended_at_ms, termination_reason,
    consensus_outcome, has_concrete_disagreement, summary_headline
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
";

const PG_INSERT_INTERVENTION_SQL: &str = r"
INSERT INTO discussion_interventions (
    session_id, seq, request_id, text, assigned_epoch, disposition, committed_at_ms,
    summary_headline, consumed_at_ms, consumed_turn_seq, kind, premise_override_mode,
    lifecycle, expected_boundary, request_fingerprint
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
";

const PG_INSERT_PLAN_HISTORY_SQL: &str = r"
INSERT INTO discussion_plan_history (
    session_id, plan_id, plan_title, plan_prompt, recommended_mode,
    moderator_model, cited_paths_json, generated_at_ms, launches_json, dag_blueprint_json
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
";

const PG_INSERT_STEP_IDENTITY_SQL: &str = r"
INSERT INTO discussion_step_identities (session_id, step_id, step_index)
VALUES ($1, $2, $3)
";

const PG_INSERT_STEP_ATTEMPT_SQL: &str = r"
INSERT INTO discussion_step_attempts (
    session_id, step_id, run_id, runner_instance_id, run_generation,
    state, draft_text, created_at_ms, updated_at_ms
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
";

const PG_INSERT_ASSISTANT_ATTEMPT_SQL: &str = r"
INSERT INTO discussion_assistant_attempts (
    reservation_id, session_id, run_generation, phase_id, participant_id, step_id,
    assistant_index, run_id, input_sha256, state, settled, created_at_ms, updated_at_ms
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
";

const PG_PARITY_COUNTS_SQL: &str = r"
SELECT
    (SELECT COUNT(*) FROM discussion_prompt_bundles),
    (SELECT COUNT(*) FROM discussion_moderator_prompts),
    (SELECT COUNT(*) FROM discussion_sessions),
    (SELECT COUNT(*) FROM discussion_turns),
    (SELECT COUNT(*) FROM discussion_epoch_completions),
    (SELECT COUNT(*) FROM discussion_interventions),
    (SELECT COUNT(*) FROM discussion_plan_history),
    (SELECT COUNT(*) FROM discussion_step_identities),
    (SELECT COUNT(*) FROM discussion_step_attempts),
    (SELECT COUNT(*) FROM discussion_assistant_attempts)
";

const PG_SELECT_PROMPT_BUNDLES_SQL: &str =
    "SELECT bundle_sha256, bundle_json FROM discussion_prompt_bundles";

const SQLITE_SELECT_SESSIONS_SQL: &str = r"
SELECT
    session_id, request_id, title, goal, preset_id, harness_version, status,
    workspace_id, workspace_name, workspace_path, models_json, attached_skills_json,
    skill_instructions_json, enable_web_search, round_counter, max_rounds, steps_json,
    active_step_json, unavailable_message, stopped_by_user, favorite, revision,
    started_at_ms, step_started_at_ms, created_at_ms, updated_at_ms, personas_json,
    parent_session_id, forked_from_turn_seq, branch_label, quota_exhausted_role,
    adr_receipt_json, compactions_json, pending_extension_json, last_cap_decision_rounds,
    run_generation, spec_revision, spec_json, current_phase, current_baseline_json,
    budget_json, issues_json, phase_plans_json, resolution_drafts_json, final_stances_json,
    participant_failures_json, outcome_axes_json, pause_reason, turn_attributions_json,
    step_attributions_json, prompt_bundle_sha256, prompt_bundle_meta_json,
    assistant_receipts_json, image_paths_json, epoch_archives_json, enable_ui_mockups,
    intervention_admission_closed, round1_mode
FROM discussion_sessions
ORDER BY rowid ASC
";

struct PromptBundleRow {
    bundle_sha256: String,
    bundle_json: String,
    created_at_ms: i64,
}

struct ModeratorPromptRow {
    prompt_id: String,
    display_name: String,
    description: String,
    protocol_kind: String,
    instructions: String,
    sha256: String,
    updated_at_ms: i64,
}

struct SessionImportRow {
    session_id: String,
    request_id: String,
    title: String,
    goal: String,
    preset_id: String,
    harness_version: String,
    status: String,
    workspace_id: Option<String>,
    workspace_name: Option<String>,
    workspace_path: Option<String>,
    models_json: String,
    attached_skills_json: String,
    skill_instructions_json: String,
    enable_web_search: i64,
    round_counter: i64,
    max_rounds: i64,
    steps_json: String,
    active_step_json: Option<String>,
    unavailable_message: Option<String>,
    stopped_by_user: i64,
    favorite: i64,
    revision: i64,
    started_at_ms: i64,
    step_started_at_ms: Option<i64>,
    created_at_ms: i64,
    updated_at_ms: i64,
    personas_json: String,
    parent_session_id: Option<String>,
    forked_from_turn_seq: Option<i64>,
    branch_label: Option<String>,
    quota_exhausted_role: Option<String>,
    adr_receipt_json: Option<String>,
    compactions_json: String,
    pending_extension_json: Option<String>,
    last_cap_decision_rounds: Option<i64>,
    run_generation: i64,
    spec_revision: i64,
    spec_json: Option<String>,
    current_phase: Option<String>,
    current_baseline_json: Option<String>,
    budget_json: Option<String>,
    issues_json: String,
    phase_plans_json: String,
    resolution_drafts_json: String,
    final_stances_json: String,
    participant_failures_json: String,
    outcome_axes_json: Option<String>,
    pause_reason: Option<String>,
    turn_attributions_json: String,
    step_attributions_json: String,
    prompt_bundle_sha256: Option<String>,
    prompt_bundle_meta_json: Option<String>,
    assistant_receipts_json: String,
    image_paths_json: String,
    epoch_archives_json: String,
    enable_ui_mockups: i64,
    intervention_admission_closed: i64,
    round1_mode: Option<String>,
}

struct TurnImportRow {
    session_id: String,
    turn_seq: i64,
    role: String,
    model: String,
    text: String,
    reasoning_summary: Option<String>,
    job_id: String,
    round_index: i64,
    step_label: Option<String>,
    is_steering: i64,
    events_json: String,
    created_at_ms: i64,
    latency_ms: Option<i64>,
    step_id: Option<String>,
}

struct EpochCompletionImportRow {
    session_id: String,
    epoch_number: i64,
    conclusion_turn_seq: i64,
    ended_at_ms: i64,
    termination_reason: String,
    consensus_outcome: String,
    has_concrete_disagreement: i64,
    summary_headline: String,
}

struct InterventionImportRow {
    session_id: String,
    seq: i64,
    request_id: String,
    text: String,
    assigned_epoch: i64,
    disposition: String,
    committed_at_ms: i64,
    summary_headline: String,
    consumed_at_ms: Option<i64>,
    consumed_turn_seq: Option<i64>,
    kind: String,
    premise_override_mode: String,
    lifecycle: String,
    expected_boundary: Option<String>,
    request_fingerprint: Option<String>,
}

struct PlanHistoryImportRow {
    session_id: String,
    plan_id: String,
    plan_title: String,
    plan_prompt: String,
    recommended_mode: String,
    moderator_model: String,
    cited_paths_json: String,
    generated_at_ms: i64,
    launches_json: String,
    dag_blueprint_json: Option<String>,
}

struct StepIdentityImportRow {
    session_id: String,
    step_id: String,
    step_index: Option<i64>,
}

struct StepAttemptImportRow {
    session_id: String,
    step_id: String,
    run_id: String,
    runner_instance_id: String,
    run_generation: i64,
    state: String,
    draft_text: Option<String>,
    created_at_ms: i64,
    updated_at_ms: i64,
}

struct AssistantAttemptImportRow {
    reservation_id: String,
    session_id: String,
    run_generation: i64,
    phase_id: String,
    participant_id: String,
    step_id: String,
    assistant_index: i64,
    run_id: String,
    input_sha256: String,
    state: String,
    settled: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
}

#[derive(Default)]
struct LegacySqliteSnapshot {
    prompt_bundles: Vec<PromptBundleRow>,
    moderator_prompts: Vec<ModeratorPromptRow>,
    sessions: Vec<SessionImportRow>,
    turns: Vec<TurnImportRow>,
    epoch_completions: Vec<EpochCompletionImportRow>,
    interventions: Vec<InterventionImportRow>,
    plan_history: Vec<PlanHistoryImportRow>,
    step_identities: Vec<StepIdentityImportRow>,
    step_attempts: Vec<StepAttemptImportRow>,
    assistant_attempts: Vec<AssistantAttemptImportRow>,
}

struct StagedSqliteDir {
    dir: PathBuf,
    db_path: PathBuf,
}

impl StagedSqliteDir {
    fn stage_from(source_db: &Path) -> Result<Self, DiscussionStoreError> {
        validate_sqlite_file_header(source_db)?;
        let dir = std::env::temp_dir().join(format!(
            "heterarchy-disc-sqlite-import-{}",
            uuid::Uuid::now_v7()
        ));
        fs::create_dir_all(&dir).map_err(|_| DiscussionStoreError::InvalidPath)?;
        let db_path = dir.join(DB_FILENAME);
        let staged = Self { dir, db_path };
        fs::copy(source_db, &staged.db_path).map_err(|_| DiscussionStoreError::InvalidPath)?;
        stage_optional_sidecar(source_db, &staged.dir, "-wal")?;
        stage_optional_sidecar(source_db, &staged.dir, "-shm")?;
        Ok(staged)
    }
}

impl Drop for StagedSqliteDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn stage_optional_sidecar(
    source_db: &Path,
    stage_dir: &Path,
    suffix: &str,
) -> Result<(), DiscussionStoreError> {
    let mut source_os = source_db.as_os_str().to_os_string();
    source_os.push(suffix);
    let sidecar_src = PathBuf::from(source_os);
    ensure_not_symlink(&sidecar_src)?;
    if sidecar_src.exists() {
        let dest = stage_dir.join(format!("{DB_FILENAME}{suffix}"));
        fs::copy(&sidecar_src, &dest).map_err(|_| DiscussionStoreError::InvalidPath)?;
    }
    Ok(())
}

fn validate_sqlite_file_header(source_db: &Path) -> Result<(), DiscussionStoreError> {
    let meta = fs::metadata(source_db).map_err(|_| DiscussionStoreError::InvalidPath)?;
    if meta.len() == 0 {
        return Ok(());
    }
    if meta.len() < 100 {
        return Err(DiscussionStoreError::CorruptDatabase);
    }
    let mut file = fs::File::open(source_db).map_err(|_| DiscussionStoreError::InvalidPath)?;
    let mut header = [0u8; 16];
    file.read_exact(&mut header)
        .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
    if &header != SQLITE_MAGIC {
        return Err(DiscussionStoreError::CorruptDatabase);
    }
    Ok(())
}

/// Automatically import `<data_root>/discussions.sqlite3` once into PostgreSQL if
/// no import marker exists yet and the legacy SQLite file is present on disk.
pub(crate) fn maybe_import_legacy_sqlite(
    conn: &PgConn,
    data_root: &Path,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let already_imported = conn.with_client(|client| {
        let exists = client
            .query_opt(SELECT_IMPORT_MARKER_SQL, &[])
            .map_err(|error| {
                DiscussionStoreError::Postgres(redact_pg_error("import check", &error))
            })?
            .is_some();
        Ok(exists)
    })?;
    if already_imported {
        return Ok(());
    }

    let db_path = data_root.join(DB_FILENAME);
    ensure_not_symlink(&db_path)?;
    if !db_path.exists() {
        return Ok(());
    }

    let snapshot = load_and_verify_legacy_sqlite(&db_path, now_ms)?;
    commit_snapshot_to_postgres(conn, snapshot, now_ms)
}

fn load_and_verify_legacy_sqlite(
    db_path: &Path,
    now_ms: i64,
) -> Result<LegacySqliteSnapshot, DiscussionStoreError> {
    let staged = StagedSqliteDir::stage_from(db_path)?;
    let mut sqlite_conn =
        Connection::open(&staged.db_path).map_err(|_| DiscussionStoreError::CorruptDatabase)?;
    let has_schema = upgrade_staged_sqlite_to_v8(&mut sqlite_conn, now_ms)?;
    if !has_schema {
        return Ok(LegacySqliteSnapshot::default());
    }
    let snapshot = read_sqlite_snapshot(&sqlite_conn)?;
    verify_prompt_bundle_digests(&snapshot.prompt_bundles)?;
    Ok(snapshot)
}

fn verify_prompt_bundle_digests(bundles: &[PromptBundleRow]) -> Result<(), DiscussionStoreError> {
    for row in bundles {
        if row.bundle_sha256.starts_with("corrupt:") {
            let expected = format!("corrupt:{}", sha256_hex(&row.bundle_json));
            if row.bundle_sha256 != expected {
                return Err(DiscussionStoreError::InvalidPromptBundleDigest);
            }
            continue;
        }
        let parsed = serde_json::from_str::<StoredPromptBundleContent>(&row.bundle_json)
            .map(|content| DiscussionFrozenPromptBundle {
                encoding_version: content.encoding_version,
                snapshot_id: String::new(),
                bundle_version: content.bundle_version,
                assembler_version: content.assembler_version,
                output_schema_version: content.output_schema_version,
                assets: content.assets,
                harness_snapshot: content.harness_snapshot,
                timeouts_snapshot: content.timeouts_snapshot,
                parent_snapshot_id: None,
                bundle_upgraded_on_fork: false,
                frozen_at_ms: 0,
                bundle_sha256: content.bundle_sha256,
            })
            .or_else(|_| serde_json::from_str::<DiscussionFrozenPromptBundle>(&row.bundle_json))
            .map_err(|_| DiscussionStoreError::InvalidPromptBundleDigest)?;
        if parsed.bundle_sha256 != row.bundle_sha256
            || compute_prompt_bundle_sha256(&parsed) != row.bundle_sha256
        {
            return Err(DiscussionStoreError::InvalidPromptBundleDigest);
        }
    }
    Ok(())
}

fn read_sqlite_snapshot(conn: &Connection) -> Result<LegacySqliteSnapshot, DiscussionStoreError> {
    Ok(LegacySqliteSnapshot {
        prompt_bundles: read_prompt_bundles(conn)?,
        moderator_prompts: read_moderator_prompts(conn)?,
        sessions: read_sessions(conn)?,
        turns: read_turns(conn)?,
        epoch_completions: read_epoch_completions(conn)?,
        interventions: read_interventions(conn)?,
        plan_history: read_plan_history(conn)?,
        step_identities: read_step_identities(conn)?,
        step_attempts: read_step_attempts(conn)?,
        assistant_attempts: read_assistant_attempts(conn)?,
    })
}

fn read_prompt_bundles(conn: &Connection) -> Result<Vec<PromptBundleRow>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        "SELECT bundle_sha256, bundle_json, created_at_ms FROM discussion_prompt_bundles ORDER BY created_at_ms ASC, bundle_sha256 ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(PromptBundleRow {
            bundle_sha256: row.get(0)?,
            bundle_json: row.get(1)?,
            created_at_ms: row.get(2)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn read_moderator_prompts(
    conn: &Connection,
) -> Result<Vec<ModeratorPromptRow>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        "SELECT prompt_id, display_name, description, protocol_kind, instructions, sha256, updated_at_ms FROM discussion_moderator_prompts ORDER BY prompt_id ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(ModeratorPromptRow {
            prompt_id: row.get(0)?,
            display_name: row.get(1)?,
            description: row.get(2)?,
            protocol_kind: row.get(3)?,
            instructions: row.get(4)?,
            sha256: row.get(5)?,
            updated_at_ms: row.get(6)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn read_sessions(conn: &Connection) -> Result<Vec<SessionImportRow>, DiscussionStoreError> {
    let mut stmt = conn.prepare(SQLITE_SELECT_SESSIONS_SQL)?;
    let rows = stmt.query_map([], decode_session_import_row)?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn decode_session_import_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionImportRow> {
    Ok(SessionImportRow {
        session_id: row.get(0)?,
        request_id: row.get(1)?,
        title: row.get(2)?,
        goal: row.get(3)?,
        preset_id: row.get(4)?,
        harness_version: row.get(5)?,
        status: row.get(6)?,
        workspace_id: row.get(7)?,
        workspace_name: row.get(8)?,
        workspace_path: row.get(9)?,
        models_json: row.get(10)?,
        attached_skills_json: row.get(11)?,
        skill_instructions_json: row.get(12)?,
        enable_web_search: row.get(13)?,
        round_counter: row.get(14)?,
        max_rounds: row.get(15)?,
        steps_json: row.get(16)?,
        active_step_json: row.get(17)?,
        unavailable_message: row.get(18)?,
        stopped_by_user: row.get(19)?,
        favorite: row.get(20)?,
        revision: row.get(21)?,
        started_at_ms: row.get(22)?,
        step_started_at_ms: row.get(23)?,
        created_at_ms: row.get(24)?,
        updated_at_ms: row.get(25)?,
        personas_json: row.get(26)?,
        parent_session_id: row.get(27)?,
        forked_from_turn_seq: row.get(28)?,
        branch_label: row.get(29)?,
        quota_exhausted_role: row.get(30)?,
        adr_receipt_json: row.get(31)?,
        compactions_json: row.get(32)?,
        pending_extension_json: row.get(33)?,
        last_cap_decision_rounds: row.get(34)?,
        run_generation: row.get(35)?,
        spec_revision: row.get(36)?,
        spec_json: row.get(37)?,
        current_phase: row.get(38)?,
        current_baseline_json: row.get(39)?,
        budget_json: row.get(40)?,
        issues_json: row.get(41)?,
        phase_plans_json: row.get(42)?,
        resolution_drafts_json: row.get(43)?,
        final_stances_json: row.get(44)?,
        participant_failures_json: row.get(45)?,
        outcome_axes_json: row.get(46)?,
        pause_reason: row.get(47)?,
        turn_attributions_json: row.get(48)?,
        step_attributions_json: row.get(49)?,
        prompt_bundle_sha256: row.get(50)?,
        prompt_bundle_meta_json: row.get(51)?,
        assistant_receipts_json: row.get(52)?,
        image_paths_json: row.get(53)?,
        epoch_archives_json: row.get(54)?,
        enable_ui_mockups: row.get(55)?,
        intervention_admission_closed: row.get(56)?,
        round1_mode: row.get(57)?,
    })
}

fn read_turns(conn: &Connection) -> Result<Vec<TurnImportRow>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        "SELECT session_id, turn_seq, role, model, text, reasoning_summary, job_id, round_index, step_label, is_steering, events_json, created_at_ms, latency_ms, step_id FROM discussion_turns ORDER BY session_id ASC, turn_seq ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(TurnImportRow {
            session_id: row.get(0)?,
            turn_seq: row.get(1)?,
            role: row.get(2)?,
            model: row.get(3)?,
            text: row.get(4)?,
            reasoning_summary: row.get(5)?,
            job_id: row.get(6)?,
            round_index: row.get(7)?,
            step_label: row.get(8)?,
            is_steering: row.get(9)?,
            events_json: row.get(10)?,
            created_at_ms: row.get(11)?,
            latency_ms: row.get(12)?,
            step_id: row.get(13)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn read_epoch_completions(
    conn: &Connection,
) -> Result<Vec<EpochCompletionImportRow>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        "SELECT session_id, epoch_number, conclusion_turn_seq, ended_at_ms, termination_reason, consensus_outcome, has_concrete_disagreement, summary_headline FROM discussion_epoch_completions ORDER BY session_id ASC, epoch_number ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(EpochCompletionImportRow {
            session_id: row.get(0)?,
            epoch_number: row.get(1)?,
            conclusion_turn_seq: row.get(2)?,
            ended_at_ms: row.get(3)?,
            termination_reason: row.get(4)?,
            consensus_outcome: row.get(5)?,
            has_concrete_disagreement: row.get(6)?,
            summary_headline: row.get(7)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn read_interventions(
    conn: &Connection,
) -> Result<Vec<InterventionImportRow>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        "SELECT session_id, seq, request_id, text, assigned_epoch, disposition, committed_at_ms, summary_headline, consumed_at_ms, consumed_turn_seq, kind, premise_override_mode, lifecycle, expected_boundary, request_fingerprint FROM discussion_interventions ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(InterventionImportRow {
            session_id: row.get(0)?,
            seq: row.get(1)?,
            request_id: row.get(2)?,
            text: row.get(3)?,
            assigned_epoch: row.get(4)?,
            disposition: row.get(5)?,
            committed_at_ms: row.get(6)?,
            summary_headline: row.get(7)?,
            consumed_at_ms: row.get(8)?,
            consumed_turn_seq: row.get(9)?,
            kind: row.get(10)?,
            premise_override_mode: row.get(11)?,
            lifecycle: row.get(12)?,
            expected_boundary: row.get(13)?,
            request_fingerprint: row.get(14)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn read_plan_history(conn: &Connection) -> Result<Vec<PlanHistoryImportRow>, DiscussionStoreError> {
    let mut info_stmt = conn.prepare("PRAGMA table_info(discussion_plan_history)")?;
    let has_blueprint_col = info_stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<Result<Vec<_>, _>>()?
        .iter()
        .any(|col| col == "dag_blueprint_json");
    let sql = if has_blueprint_col {
        "SELECT session_id, plan_id, plan_title, plan_prompt, recommended_mode, moderator_model, cited_paths_json, generated_at_ms, launches_json, dag_blueprint_json FROM discussion_plan_history ORDER BY rowid ASC"
    } else {
        "SELECT session_id, plan_id, plan_title, plan_prompt, recommended_mode, moderator_model, cited_paths_json, generated_at_ms, launches_json, NULL AS dag_blueprint_json FROM discussion_plan_history ORDER BY rowid ASC"
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map([], |row| {
        Ok(PlanHistoryImportRow {
            session_id: row.get(0)?,
            plan_id: row.get(1)?,
            plan_title: row.get(2)?,
            plan_prompt: row.get(3)?,
            recommended_mode: row.get(4)?,
            moderator_model: row.get(5)?,
            cited_paths_json: row.get(6)?,
            generated_at_ms: row.get(7)?,
            launches_json: row.get(8)?,
            dag_blueprint_json: row.get(9)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn read_step_identities(
    conn: &Connection,
) -> Result<Vec<StepIdentityImportRow>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        "SELECT session_id, step_id, step_index FROM discussion_step_identities ORDER BY session_id ASC, step_id ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(StepIdentityImportRow {
            session_id: row.get(0)?,
            step_id: row.get(1)?,
            step_index: row.get(2)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn read_step_attempts(
    conn: &Connection,
) -> Result<Vec<StepAttemptImportRow>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        "SELECT session_id, step_id, run_id, runner_instance_id, run_generation, state, draft_text, created_at_ms, updated_at_ms FROM discussion_step_attempts ORDER BY session_id ASC, created_at_ms ASC, run_id ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(StepAttemptImportRow {
            session_id: row.get(0)?,
            step_id: row.get(1)?,
            run_id: row.get(2)?,
            runner_instance_id: row.get(3)?,
            run_generation: row.get(4)?,
            state: row.get(5)?,
            draft_text: row.get(6)?,
            created_at_ms: row.get(7)?,
            updated_at_ms: row.get(8)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn read_assistant_attempts(
    conn: &Connection,
) -> Result<Vec<AssistantAttemptImportRow>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        "SELECT reservation_id, session_id, run_generation, phase_id, participant_id, step_id, assistant_index, run_id, input_sha256, state, settled, created_at_ms, updated_at_ms FROM discussion_assistant_attempts ORDER BY reservation_id ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(AssistantAttemptImportRow {
            reservation_id: row.get(0)?,
            session_id: row.get(1)?,
            run_generation: row.get(2)?,
            phase_id: row.get(3)?,
            participant_id: row.get(4)?,
            step_id: row.get(5)?,
            assistant_index: row.get(6)?,
            run_id: row.get(7)?,
            input_sha256: row.get(8)?,
            state: row.get(9)?,
            settled: row.get(10)?,
            created_at_ms: row.get(11)?,
            updated_at_ms: row.get(12)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn commit_snapshot_to_postgres(
    conn: &PgConn,
    snapshot: LegacySqliteSnapshot,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    conn.with_client(move |client| {
        let mut tx = client.transaction().map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import tx", &error))
        })?;
        tx.execute(ADVISORY_LOCK_SQL, &[&DISCUSSION_ADVISORY_LOCK_ID])
            .map_err(|error| {
                DiscussionStoreError::Postgres(redact_pg_error("import lock", &error))
            })?;
        let already = tx
            .query_opt(SELECT_IMPORT_MARKER_SQL, &[])
            .map_err(|error| {
                DiscussionStoreError::Postgres(redact_pg_error("import marker", &error))
            })?
            .is_some();
        if already {
            tx.commit().map_err(|error| {
                DiscussionStoreError::Postgres(redact_pg_error("import commit", &error))
            })?;
            return Ok(());
        }

        insert_all_tables_in_pg_tx(&mut tx, &snapshot)?;
        verify_pg_parity_in_tx(&mut tx, &snapshot)?;

        let sessions_count = i64::try_from(snapshot.sessions.len())
            .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        let turns_count = i64::try_from(snapshot.turns.len())
            .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        tx.execute(
            INSERT_IMPORT_MARKER_SQL,
            &[&now_ms, &sessions_count, &turns_count],
        )
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import marker insert", &error))
        })?;
        tx.commit().map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import commit", &error))
        })?;
        Ok(())
    })
}

fn insert_all_tables_in_pg_tx(
    tx: &mut postgres::Transaction<'_>,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    insert_prompt_and_moderator_rows(tx, snapshot)?;
    insert_session_rows(tx, &snapshot.sessions)?;
    insert_turn_and_epoch_rows(tx, snapshot)?;
    insert_intervention_and_plan_rows(tx, snapshot)?;
    insert_step_and_assistant_rows(tx, snapshot)?;
    Ok(())
}

fn insert_prompt_and_moderator_rows(
    tx: &mut postgres::Transaction<'_>,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    for row in &snapshot.prompt_bundles {
        tx.execute(
            PG_INSERT_PROMPT_BUNDLE_SQL,
            &[&row.bundle_sha256, &row.bundle_json, &row.created_at_ms],
        )
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import prompt_bundles", &error))
        })?;
    }
    for row in &snapshot.moderator_prompts {
        tx.execute(
            PG_INSERT_MODERATOR_PROMPT_SQL,
            &[
                &row.prompt_id,
                &row.display_name,
                &row.description,
                &row.protocol_kind,
                &row.instructions,
                &row.sha256,
                &row.updated_at_ms,
            ],
        )
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import moderator_prompts", &error))
        })?;
    }
    Ok(())
}

fn insert_session_rows(
    tx: &mut postgres::Transaction<'_>,
    sessions: &[SessionImportRow],
) -> Result<(), DiscussionStoreError> {
    for row in sessions {
        let params: [&(dyn ToSql + Sync); 58] = [
            &row.session_id,
            &row.request_id,
            &row.title,
            &row.goal,
            &row.preset_id,
            &row.harness_version,
            &row.status,
            &row.workspace_id,
            &row.workspace_name,
            &row.workspace_path,
            &row.models_json,
            &row.attached_skills_json,
            &row.skill_instructions_json,
            &row.enable_web_search,
            &row.round_counter,
            &row.max_rounds,
            &row.steps_json,
            &row.active_step_json,
            &row.unavailable_message,
            &row.stopped_by_user,
            &row.favorite,
            &row.revision,
            &row.started_at_ms,
            &row.step_started_at_ms,
            &row.created_at_ms,
            &row.updated_at_ms,
            &row.personas_json,
            &row.parent_session_id,
            &row.forked_from_turn_seq,
            &row.branch_label,
            &row.quota_exhausted_role,
            &row.adr_receipt_json,
            &row.compactions_json,
            &row.pending_extension_json,
            &row.last_cap_decision_rounds,
            &row.run_generation,
            &row.spec_revision,
            &row.spec_json,
            &row.current_phase,
            &row.current_baseline_json,
            &row.budget_json,
            &row.issues_json,
            &row.phase_plans_json,
            &row.resolution_drafts_json,
            &row.final_stances_json,
            &row.participant_failures_json,
            &row.outcome_axes_json,
            &row.pause_reason,
            &row.turn_attributions_json,
            &row.step_attributions_json,
            &row.prompt_bundle_sha256,
            &row.prompt_bundle_meta_json,
            &row.assistant_receipts_json,
            &row.image_paths_json,
            &row.epoch_archives_json,
            &row.enable_ui_mockups,
            &row.intervention_admission_closed,
            &row.round1_mode,
        ];
        tx.execute(PG_INSERT_SESSION_SQL, &params)
            .map_err(|error| {
                DiscussionStoreError::Postgres(redact_pg_error("import sessions", &error))
            })?;
    }
    Ok(())
}

fn insert_turn_and_epoch_rows(
    tx: &mut postgres::Transaction<'_>,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    for row in &snapshot.turns {
        tx.execute(
            PG_INSERT_TURN_SQL,
            &[
                &row.session_id,
                &row.turn_seq,
                &row.role,
                &row.model,
                &row.text,
                &row.reasoning_summary,
                &row.job_id,
                &row.round_index,
                &row.step_label,
                &row.is_steering,
                &row.events_json,
                &row.created_at_ms,
                &row.latency_ms,
                &row.step_id,
            ],
        )
        .map_err(|error| DiscussionStoreError::Postgres(redact_pg_error("import turns", &error)))?;
    }
    for row in &snapshot.epoch_completions {
        tx.execute(
            PG_INSERT_EPOCH_COMPLETION_SQL,
            &[
                &row.session_id,
                &row.epoch_number,
                &row.conclusion_turn_seq,
                &row.ended_at_ms,
                &row.termination_reason,
                &row.consensus_outcome,
                &row.has_concrete_disagreement,
                &row.summary_headline,
            ],
        )
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import epoch_completions", &error))
        })?;
    }
    Ok(())
}

fn insert_intervention_and_plan_rows(
    tx: &mut postgres::Transaction<'_>,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    for row in &snapshot.interventions {
        tx.execute(
            PG_INSERT_INTERVENTION_SQL,
            &[
                &row.session_id,
                &row.seq,
                &row.request_id,
                &row.text,
                &row.assigned_epoch,
                &row.disposition,
                &row.committed_at_ms,
                &row.summary_headline,
                &row.consumed_at_ms,
                &row.consumed_turn_seq,
                &row.kind,
                &row.premise_override_mode,
                &row.lifecycle,
                &row.expected_boundary,
                &row.request_fingerprint,
            ],
        )
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import interventions", &error))
        })?;
    }
    tx.query_one(RESET_INTERVENTIONS_SEQ_SQL, &[])
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("reset interventions seq", &error))
        })?;
    for row in &snapshot.plan_history {
        tx.execute(
            PG_INSERT_PLAN_HISTORY_SQL,
            &[
                &row.session_id,
                &row.plan_id,
                &row.plan_title,
                &row.plan_prompt,
                &row.recommended_mode,
                &row.moderator_model,
                &row.cited_paths_json,
                &row.generated_at_ms,
                &row.launches_json,
                &row.dag_blueprint_json,
            ],
        )
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import plan_history", &error))
        })?;
    }
    Ok(())
}

fn insert_step_and_assistant_rows(
    tx: &mut postgres::Transaction<'_>,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    for row in &snapshot.step_identities {
        tx.execute(
            PG_INSERT_STEP_IDENTITY_SQL,
            &[&row.session_id, &row.step_id, &row.step_index],
        )
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import step_identities", &error))
        })?;
    }
    for row in &snapshot.step_attempts {
        tx.execute(
            PG_INSERT_STEP_ATTEMPT_SQL,
            &[
                &row.session_id,
                &row.step_id,
                &row.run_id,
                &row.runner_instance_id,
                &row.run_generation,
                &row.state,
                &row.draft_text,
                &row.created_at_ms,
                &row.updated_at_ms,
            ],
        )
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import step_attempts", &error))
        })?;
    }
    for row in &snapshot.assistant_attempts {
        tx.execute(
            PG_INSERT_ASSISTANT_ATTEMPT_SQL,
            &[
                &row.reservation_id,
                &row.session_id,
                &row.run_generation,
                &row.phase_id,
                &row.participant_id,
                &row.step_id,
                &row.assistant_index,
                &row.run_id,
                &row.input_sha256,
                &row.state,
                &row.settled,
                &row.created_at_ms,
                &row.updated_at_ms,
            ],
        )
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import assistant_attempts", &error))
        })?;
    }
    Ok(())
}

fn verify_pg_parity_in_tx(
    tx: &mut postgres::Transaction<'_>,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    let counts = tx.query_one(PG_PARITY_COUNTS_SQL, &[]).map_err(|error| {
        DiscussionStoreError::Postgres(redact_pg_error("import parity counts", &error))
    })?;
    let expected: [usize; 10] = [
        snapshot.prompt_bundles.len(),
        snapshot.moderator_prompts.len(),
        snapshot.sessions.len(),
        snapshot.turns.len(),
        snapshot.epoch_completions.len(),
        snapshot.interventions.len(),
        snapshot.plan_history.len(),
        snapshot.step_identities.len(),
        snapshot.step_attempts.len(),
        snapshot.assistant_attempts.len(),
    ];
    for (idx, exp) in expected.iter().enumerate() {
        let actual: i64 = counts.get(idx);
        let exp_i64 = i64::try_from(*exp).map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        if actual != exp_i64 {
            return Err(DiscussionStoreError::CorruptDatabase);
        }
    }

    let expected_digests: BTreeMap<&str, String> = snapshot
        .prompt_bundles
        .iter()
        .map(|row| (row.bundle_sha256.as_str(), sha256_hex(&row.bundle_json)))
        .collect();
    let pg_bundles = tx
        .query(PG_SELECT_PROMPT_BUNDLES_SQL, &[])
        .map_err(|error| {
            DiscussionStoreError::Postgres(redact_pg_error("import bundle verify", &error))
        })?;
    if pg_bundles.len() != expected_digests.len() {
        return Err(DiscussionStoreError::InvalidPromptBundleDigest);
    }
    for row in pg_bundles {
        let sha: String = row.get(0);
        let json: String = row.get(1);
        if expected_digests.get(sha.as_str()) != Some(&sha256_hex(&json)) {
            return Err(DiscussionStoreError::InvalidPromptBundleDigest);
        }
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn export_pg_to_legacy_sqlite_and_reset(
    data_root: &Path,
) -> Result<PathBuf, DiscussionStoreError> {
    let schema = super::test_registry::schema_for_data_root(data_root)?;
    let conn = PgConn::connect(schema.database_url(), "pg-discussions-export")?;
    let snapshot = read_pg_snapshot(&conn)?;
    drop(conn);
    super::test_registry::reset_schema_for_data_root(data_root)?;

    let db_path = data_root.join(DB_FILENAME);
    if db_path.exists() {
        fs::remove_file(&db_path).map_err(|_| DiscussionStoreError::InvalidPath)?;
    }
    let mut sqlite = Connection::open(&db_path)?;
    sqlite.execute_batch(super::sqlite_legacy_upgrade::SQLITE_FRESH_V8_DDL)?;
    write_snapshot_to_sqlite(&mut sqlite, &snapshot)?;
    Ok(db_path)
}

#[cfg(any(test, feature = "test-support"))]
fn read_pg_snapshot(conn: &PgConn) -> Result<LegacySqliteSnapshot, DiscussionStoreError> {
    conn.with_client(|client| {
        Ok(LegacySqliteSnapshot {
            prompt_bundles: pg_read_prompt_bundles(client)?,
            moderator_prompts: pg_read_moderator_prompts(client)?,
            sessions: pg_read_sessions(client)?,
            turns: pg_read_turns(client)?,
            epoch_completions: pg_read_epoch_completions(client)?,
            interventions: pg_read_interventions(client)?,
            plan_history: pg_read_plan_history(client)?,
            step_identities: pg_read_step_identities(client)?,
            step_attempts: pg_read_step_attempts(client)?,
            assistant_attempts: pg_read_assistant_attempts(client)?,
        })
    })
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_prompt_bundles(
    client: &mut postgres::Client,
) -> Result<Vec<PromptBundleRow>, DiscussionStoreError> {
    let rows = client
        .query(
            "SELECT bundle_sha256, bundle_json, created_at_ms FROM discussion_prompt_bundles",
            &[],
        )
        .map_err(|e| DiscussionStoreError::Postgres(redact_pg_error("export bundles", &e)))?;
    Ok(rows
        .into_iter()
        .map(|r| PromptBundleRow {
            bundle_sha256: r.get(0),
            bundle_json: r.get(1),
            created_at_ms: r.get(2),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_moderator_prompts(
    client: &mut postgres::Client,
) -> Result<Vec<ModeratorPromptRow>, DiscussionStoreError> {
    let rows = client
        .query(
            "SELECT prompt_id, display_name, description, protocol_kind, instructions, sha256, updated_at_ms FROM discussion_moderator_prompts",
            &[],
        )
        .map_err(|e| DiscussionStoreError::Postgres(redact_pg_error("export mod prompts", &e)))?;
    Ok(rows
        .into_iter()
        .map(|r| ModeratorPromptRow {
            prompt_id: r.get(0),
            display_name: r.get(1),
            description: r.get(2),
            protocol_kind: r.get(3),
            instructions: r.get(4),
            sha256: r.get(5),
            updated_at_ms: r.get(6),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_sessions(
    client: &mut postgres::Client,
) -> Result<Vec<SessionImportRow>, DiscussionStoreError> {
    const SQL: &str = r"
SELECT
    session_id, request_id, title, goal, preset_id, harness_version, status,
    workspace_id, workspace_name, workspace_path, models_json, attached_skills_json,
    skill_instructions_json, enable_web_search, round_counter, max_rounds, steps_json,
    active_step_json, unavailable_message, stopped_by_user, favorite, revision,
    started_at_ms, step_started_at_ms, created_at_ms, updated_at_ms, personas_json,
    parent_session_id, forked_from_turn_seq, branch_label, quota_exhausted_role,
    adr_receipt_json, compactions_json, pending_extension_json, last_cap_decision_rounds,
    run_generation, spec_revision, spec_json, current_phase, current_baseline_json,
    budget_json, issues_json, phase_plans_json, resolution_drafts_json, final_stances_json,
    participant_failures_json, outcome_axes_json, pause_reason, turn_attributions_json,
    step_attributions_json, prompt_bundle_sha256, prompt_bundle_meta_json,
    assistant_receipts_json, image_paths_json, epoch_archives_json, enable_ui_mockups,
    intervention_admission_closed, round1_mode
FROM discussion_sessions
ORDER BY row_seq ASC
";
    let rows = client
        .query(SQL, &[])
        .map_err(|e| DiscussionStoreError::Postgres(redact_pg_error("export sessions", &e)))?;
    Ok(rows
        .into_iter()
        .map(|r| SessionImportRow {
            session_id: r.get(0),
            request_id: r.get(1),
            title: r.get(2),
            goal: r.get(3),
            preset_id: r.get(4),
            harness_version: r.get(5),
            status: r.get(6),
            workspace_id: r.get(7),
            workspace_name: r.get(8),
            workspace_path: r.get(9),
            models_json: r.get(10),
            attached_skills_json: r.get(11),
            skill_instructions_json: r.get(12),
            enable_web_search: r.get(13),
            round_counter: r.get(14),
            max_rounds: r.get(15),
            steps_json: r.get(16),
            active_step_json: r.get(17),
            unavailable_message: r.get(18),
            stopped_by_user: r.get(19),
            favorite: r.get(20),
            revision: r.get(21),
            started_at_ms: r.get(22),
            step_started_at_ms: r.get(23),
            created_at_ms: r.get(24),
            updated_at_ms: r.get(25),
            personas_json: r.get(26),
            parent_session_id: r.get(27),
            forked_from_turn_seq: r.get(28),
            branch_label: r.get(29),
            quota_exhausted_role: r.get(30),
            adr_receipt_json: r.get(31),
            compactions_json: r.get(32),
            pending_extension_json: r.get(33),
            last_cap_decision_rounds: r.get(34),
            run_generation: r.get(35),
            spec_revision: r.get(36),
            spec_json: r.get(37),
            current_phase: r.get(38),
            current_baseline_json: r.get(39),
            budget_json: r.get(40),
            issues_json: r.get(41),
            phase_plans_json: r.get(42),
            resolution_drafts_json: r.get(43),
            final_stances_json: r.get(44),
            participant_failures_json: r.get(45),
            outcome_axes_json: r.get(46),
            pause_reason: r.get(47),
            turn_attributions_json: r.get(48),
            step_attributions_json: r.get(49),
            prompt_bundle_sha256: r.get(50),
            prompt_bundle_meta_json: r.get(51),
            assistant_receipts_json: r.get(52),
            image_paths_json: r.get(53),
            epoch_archives_json: r.get(54),
            enable_ui_mockups: r.get(55),
            intervention_admission_closed: r.get(56),
            round1_mode: r.get(57),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_turns(
    client: &mut postgres::Client,
) -> Result<Vec<TurnImportRow>, DiscussionStoreError> {
    let rows = client
        .query(
            "SELECT session_id, turn_seq, role, model, text, reasoning_summary, job_id, round_index, step_label, is_steering, events_json, created_at_ms, latency_ms, step_id FROM discussion_turns",
            &[],
        )
        .map_err(|e| DiscussionStoreError::Postgres(redact_pg_error("export turns", &e)))?;
    Ok(rows
        .into_iter()
        .map(|r| TurnImportRow {
            session_id: r.get(0),
            turn_seq: r.get(1),
            role: r.get(2),
            model: r.get(3),
            text: r.get(4),
            reasoning_summary: r.get(5),
            job_id: r.get(6),
            round_index: r.get(7),
            step_label: r.get(8),
            is_steering: r.get(9),
            events_json: r.get(10),
            created_at_ms: r.get(11),
            latency_ms: r.get(12),
            step_id: r.get(13),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_epoch_completions(
    client: &mut postgres::Client,
) -> Result<Vec<EpochCompletionImportRow>, DiscussionStoreError> {
    let rows = client
        .query(
            "SELECT session_id, epoch_number, conclusion_turn_seq, ended_at_ms, termination_reason, consensus_outcome, has_concrete_disagreement, summary_headline FROM discussion_epoch_completions",
            &[],
        )
        .map_err(|e| DiscussionStoreError::Postgres(redact_pg_error("export completions", &e)))?;
    Ok(rows
        .into_iter()
        .map(|r| EpochCompletionImportRow {
            session_id: r.get(0),
            epoch_number: r.get(1),
            conclusion_turn_seq: r.get(2),
            ended_at_ms: r.get(3),
            termination_reason: r.get(4),
            consensus_outcome: r.get(5),
            has_concrete_disagreement: r.get(6),
            summary_headline: r.get(7),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_interventions(
    client: &mut postgres::Client,
) -> Result<Vec<InterventionImportRow>, DiscussionStoreError> {
    let rows = client
        .query(
            "SELECT session_id, seq, request_id, text, assigned_epoch, disposition, committed_at_ms, summary_headline, consumed_at_ms, consumed_turn_seq, kind, premise_override_mode, lifecycle, expected_boundary, request_fingerprint FROM discussion_interventions",
            &[],
        )
        .map_err(|e| DiscussionStoreError::Postgres(redact_pg_error("export interventions", &e)))?;
    Ok(rows
        .into_iter()
        .map(|r| InterventionImportRow {
            session_id: r.get(0),
            seq: r.get(1),
            request_id: r.get(2),
            text: r.get(3),
            assigned_epoch: r.get(4),
            disposition: r.get(5),
            committed_at_ms: r.get(6),
            summary_headline: r.get(7),
            consumed_at_ms: r.get(8),
            consumed_turn_seq: r.get(9),
            kind: r.get(10),
            premise_override_mode: r.get(11),
            lifecycle: r.get(12),
            expected_boundary: r.get(13),
            request_fingerprint: r.get(14),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_plan_history(
    client: &mut postgres::Client,
) -> Result<Vec<PlanHistoryImportRow>, DiscussionStoreError> {
    let rows = client
        .query(
            "SELECT session_id, plan_id, plan_title, plan_prompt, recommended_mode, moderator_model, cited_paths_json, generated_at_ms, launches_json, dag_blueprint_json FROM discussion_plan_history ORDER BY row_seq ASC",
            &[],
        )
        .map_err(|e| DiscussionStoreError::Postgres(redact_pg_error("export plan_history", &e)))?;
    Ok(rows
        .into_iter()
        .map(|r| PlanHistoryImportRow {
            session_id: r.get(0),
            plan_id: r.get(1),
            plan_title: r.get(2),
            plan_prompt: r.get(3),
            recommended_mode: r.get(4),
            moderator_model: r.get(5),
            cited_paths_json: r.get(6),
            generated_at_ms: r.get(7),
            launches_json: r.get(8),
            dag_blueprint_json: r.get(9),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_step_identities(
    client: &mut postgres::Client,
) -> Result<Vec<StepIdentityImportRow>, DiscussionStoreError> {
    let rows = client
        .query(
            "SELECT session_id, step_id, step_index FROM discussion_step_identities",
            &[],
        )
        .map_err(|e| {
            DiscussionStoreError::Postgres(redact_pg_error("export step_identities", &e))
        })?;
    Ok(rows
        .into_iter()
        .map(|r| StepIdentityImportRow {
            session_id: r.get(0),
            step_id: r.get(1),
            step_index: r.get(2),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_step_attempts(
    client: &mut postgres::Client,
) -> Result<Vec<StepAttemptImportRow>, DiscussionStoreError> {
    let rows = client
        .query(
            "SELECT session_id, step_id, run_id, runner_instance_id, run_generation, state, draft_text, created_at_ms, updated_at_ms FROM discussion_step_attempts",
            &[],
        )
        .map_err(|e| DiscussionStoreError::Postgres(redact_pg_error("export step_attempts", &e)))?;
    Ok(rows
        .into_iter()
        .map(|r| StepAttemptImportRow {
            session_id: r.get(0),
            step_id: r.get(1),
            run_id: r.get(2),
            runner_instance_id: r.get(3),
            run_generation: r.get(4),
            state: r.get(5),
            draft_text: r.get(6),
            created_at_ms: r.get(7),
            updated_at_ms: r.get(8),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn pg_read_assistant_attempts(
    client: &mut postgres::Client,
) -> Result<Vec<AssistantAttemptImportRow>, DiscussionStoreError> {
    let rows = client
        .query(
            "SELECT reservation_id, session_id, run_generation, phase_id, participant_id, step_id, assistant_index, run_id, input_sha256, state, settled, created_at_ms, updated_at_ms FROM discussion_assistant_attempts",
            &[],
        )
        .map_err(|e| {
            DiscussionStoreError::Postgres(redact_pg_error("export assistant_attempts", &e))
        })?;
    Ok(rows
        .into_iter()
        .map(|r| AssistantAttemptImportRow {
            reservation_id: r.get(0),
            session_id: r.get(1),
            run_generation: r.get(2),
            phase_id: r.get(3),
            participant_id: r.get(4),
            step_id: r.get(5),
            assistant_index: r.get(6),
            run_id: r.get(7),
            input_sha256: r.get(8),
            state: r.get(9),
            settled: r.get(10),
            created_at_ms: r.get(11),
            updated_at_ms: r.get(12),
        })
        .collect())
}

#[cfg(any(test, feature = "test-support"))]
fn write_snapshot_to_sqlite(
    conn: &mut Connection,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction()?;
    write_sqlite_prompt_and_sessions(&tx, snapshot)?;
    write_sqlite_children_part1(&tx, snapshot)?;
    write_sqlite_children_part2(&tx, snapshot)?;
    tx.commit()?;
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
fn write_sqlite_prompt_and_sessions(
    tx: &rusqlite::Transaction<'_>,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    for row in &snapshot.prompt_bundles {
        tx.execute(
            "INSERT INTO discussion_prompt_bundles (bundle_sha256, bundle_json, created_at_ms) VALUES (?1, ?2, ?3)",
            rusqlite::params![row.bundle_sha256, row.bundle_json, row.created_at_ms],
        )?;
    }
    for row in &snapshot.moderator_prompts {
        tx.execute(
            "INSERT INTO discussion_moderator_prompts (prompt_id, display_name, description, protocol_kind, instructions, sha256, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![
                row.prompt_id, row.display_name, row.description, row.protocol_kind,
                row.instructions, row.sha256, row.updated_at_ms,
            ],
        )?;
    }
    for row in &snapshot.sessions {
        tx.execute(
            r"INSERT INTO discussion_sessions (
                session_id, request_id, title, goal, preset_id, harness_version, status,
                workspace_id, workspace_name, workspace_path, models_json, attached_skills_json,
                skill_instructions_json, enable_web_search, round_counter, max_rounds, steps_json,
                active_step_json, unavailable_message, stopped_by_user, favorite, revision,
                started_at_ms, step_started_at_ms, created_at_ms, updated_at_ms, personas_json,
                parent_session_id, forked_from_turn_seq, branch_label, quota_exhausted_role,
                adr_receipt_json, compactions_json, pending_extension_json, last_cap_decision_rounds,
                run_generation, spec_revision, spec_json, current_phase, current_baseline_json,
                budget_json, issues_json, phase_plans_json, resolution_drafts_json, final_stances_json,
                participant_failures_json, outcome_axes_json, pause_reason, turn_attributions_json,
                step_attributions_json, prompt_bundle_sha256, prompt_bundle_meta_json,
                assistant_receipts_json, image_paths_json, epoch_archives_json, enable_ui_mockups,
                intervention_admission_closed, round1_mode
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20,
                ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32, ?33, ?34, ?35, ?36, ?37, ?38,
                ?39, ?40, ?41, ?42, ?43, ?44, ?45, ?46, ?47, ?48, ?49, ?50, ?51, ?52, ?53, ?54, ?55, ?56, ?57, ?58
            )",
            rusqlite::params![
                row.session_id, row.request_id, row.title, row.goal, row.preset_id, row.harness_version,
                row.status, row.workspace_id, row.workspace_name, row.workspace_path, row.models_json,
                row.attached_skills_json, row.skill_instructions_json, row.enable_web_search,
                row.round_counter, row.max_rounds, row.steps_json, row.active_step_json,
                row.unavailable_message, row.stopped_by_user, row.favorite, row.revision,
                row.started_at_ms, row.step_started_at_ms, row.created_at_ms, row.updated_at_ms,
                row.personas_json, row.parent_session_id, row.forked_from_turn_seq, row.branch_label,
                row.quota_exhausted_role, row.adr_receipt_json, row.compactions_json,
                row.pending_extension_json, row.last_cap_decision_rounds, row.run_generation,
                row.spec_revision, row.spec_json, row.current_phase, row.current_baseline_json,
                row.budget_json, row.issues_json, row.phase_plans_json, row.resolution_drafts_json,
                row.final_stances_json, row.participant_failures_json, row.outcome_axes_json,
                row.pause_reason, row.turn_attributions_json, row.step_attributions_json,
                row.prompt_bundle_sha256, row.prompt_bundle_meta_json, row.assistant_receipts_json,
                row.image_paths_json, row.epoch_archives_json, row.enable_ui_mockups,
                row.intervention_admission_closed, row.round1_mode,
            ],
        )?;
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
fn write_sqlite_children_part1(
    tx: &rusqlite::Transaction<'_>,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    for row in &snapshot.turns {
        tx.execute(
            "INSERT INTO discussion_turns (session_id, turn_seq, role, model, text, reasoning_summary, job_id, round_index, step_label, is_steering, events_json, created_at_ms, latency_ms, step_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            rusqlite::params![
                row.session_id, row.turn_seq, row.role, row.model, row.text, row.reasoning_summary,
                row.job_id, row.round_index, row.step_label, row.is_steering, row.events_json,
                row.created_at_ms, row.latency_ms, row.step_id,
            ],
        )?;
    }
    for row in &snapshot.epoch_completions {
        tx.execute(
            "INSERT INTO discussion_epoch_completions (session_id, epoch_number, conclusion_turn_seq, ended_at_ms, termination_reason, consensus_outcome, has_concrete_disagreement, summary_headline) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            rusqlite::params![
                row.session_id, row.epoch_number, row.conclusion_turn_seq, row.ended_at_ms,
                row.termination_reason, row.consensus_outcome, row.has_concrete_disagreement,
                row.summary_headline,
            ],
        )?;
    }
    for row in &snapshot.interventions {
        tx.execute(
            "INSERT INTO discussion_interventions (session_id, seq, request_id, text, assigned_epoch, disposition, committed_at_ms, summary_headline, consumed_at_ms, consumed_turn_seq, kind, premise_override_mode, lifecycle, expected_boundary, request_fingerprint) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            rusqlite::params![
                row.session_id, row.seq, row.request_id, row.text, row.assigned_epoch,
                row.disposition, row.committed_at_ms, row.summary_headline, row.consumed_at_ms,
                row.consumed_turn_seq, row.kind, row.premise_override_mode, row.lifecycle,
                row.expected_boundary, row.request_fingerprint,
            ],
        )?;
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
fn write_sqlite_children_part2(
    tx: &rusqlite::Transaction<'_>,
    snapshot: &LegacySqliteSnapshot,
) -> Result<(), DiscussionStoreError> {
    for row in &snapshot.plan_history {
        tx.execute(
            "INSERT INTO discussion_plan_history (session_id, plan_id, plan_title, plan_prompt, recommended_mode, moderator_model, cited_paths_json, generated_at_ms, launches_json, dag_blueprint_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            rusqlite::params![
                row.session_id, row.plan_id, row.plan_title, row.plan_prompt, row.recommended_mode,
                row.moderator_model, row.cited_paths_json, row.generated_at_ms, row.launches_json,
                row.dag_blueprint_json,
            ],
        )?;
    }
    for row in &snapshot.step_identities {
        tx.execute(
            "INSERT INTO discussion_step_identities (session_id, step_id, step_index) VALUES (?1, ?2, ?3)",
            rusqlite::params![row.session_id, row.step_id, row.step_index],
        )?;
    }
    for row in &snapshot.step_attempts {
        tx.execute(
            "INSERT INTO discussion_step_attempts (session_id, step_id, run_id, runner_instance_id, run_generation, state, draft_text, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            rusqlite::params![
                row.session_id, row.step_id, row.run_id, row.runner_instance_id, row.run_generation,
                row.state, row.draft_text, row.created_at_ms, row.updated_at_ms,
            ],
        )?;
    }
    for row in &snapshot.assistant_attempts {
        tx.execute(
            "INSERT INTO discussion_assistant_attempts (reservation_id, session_id, run_generation, phase_id, participant_id, step_id, assistant_index, run_id, input_sha256, state, settled, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            rusqlite::params![
                row.reservation_id, row.session_id, row.run_generation, row.phase_id,
                row.participant_id, row.step_id, row.assistant_index, row.run_id,
                row.input_sha256, row.state, row.settled, row.created_at_ms, row.updated_at_ms,
            ],
        )?;
    }
    Ok(())
}

//! Contract tests for PostgreSQL schema authority, fail-closed path/corruption checks,
//! and atomic zero-loss one-time SQLite -> PostgreSQL migration.

use std::error::Error;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;
use rusqlite::{Connection as SqliteConnection, params as sqlite_params};
use uuid::Uuid;

use super::sqlite_legacy_upgrade::SQLITE_FRESH_V8_DDL;
use super::{
    DB_FILENAME, DiscussionStore, DiscussionStoreError, DiscussionTestDb,
    UpsertModeratorSystemPromptRequest,
};
use crate::discussion::wire::{DiscussionFrozenPromptBundle, sha256_hex};
use crate::discussion_harness::load_default_preset;
use crate::discussion_pg_params;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> TestResult<Self> {
        let path = std::env::temp_dir().join(format!("{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn rejects_symlinked_data_root_and_symlinked_legacy_sqlite() -> TestResult {
    let base = TempDir::new("disc-pg-symlink-guard")?;
    let real_dir = base.path().join("real");
    fs::create_dir_all(&real_dir)?;
    let link_dir = base.path().join("link-dir");
    symlink(&real_dir, &link_dir)?;

    let schema = TestPostgresSchema::create()?;
    assert!(matches!(
        DiscussionStore::open_with_database_url(
            &link_dir,
            schema.database_url(),
            1_700_000_000_000
        ),
        Err(DiscussionStoreError::InvalidPath)
    ));

    let real_file = base.path().join("external.sqlite3");
    fs::write(&real_file, b"")?;
    symlink(&real_file, real_dir.join(DB_FILENAME))?;
    assert!(matches!(
        DiscussionStore::open_with_database_url(
            &real_dir,
            schema.database_url(),
            1_700_000_000_000
        ),
        Err(DiscussionStoreError::InvalidPath)
    ));
    Ok(())
}

#[test]
fn rejects_corrupt_foreign_and_future_legacy_sqlite_databases() -> TestResult {
    let cases = ["corrupt-bytes", "foreign-app-id", "future-version"];
    for case in cases {
        let dir = TempDir::new(&format!("disc-pg-{case}"))?;
        let db_path = dir.path().join(DB_FILENAME);
        match case {
            "corrupt-bytes" => fs::write(&db_path, b"not-a-valid-sqlite-database-header-at-all")?,
            "foreign-app-id" => {
                let conn = SqliteConnection::open(&db_path)?;
                conn.execute_batch("PRAGMA application_id = 999999; PRAGMA user_version = 8;")?;
            }
            "future-version" => {
                let conn = SqliteConnection::open(&db_path)?;
                conn.execute_batch("PRAGMA application_id = 1212437315; PRAGMA user_version = 9;")?;
            }
            _ => unreachable!(),
        }
        let schema = TestPostgresSchema::create()?;
        assert!(
            matches!(
                DiscussionStore::open_with_database_url(
                    dir.path(),
                    schema.database_url(),
                    1_700_000_000_000
                ),
                Err(DiscussionStoreError::CorruptDatabase)
            ),
            "case {case} must fail with CorruptDatabase"
        );
        let db = DiscussionTestDb::open_url(schema.database_url())?;
        let markers: i64 = db.query_row(
            "SELECT COUNT(*) FROM discussion_legacy_sqlite_imports",
            discussion_pg_params![],
            |row| row.get(0),
        )?;
        assert_eq!(markers, 0);
    }
    Ok(())
}

#[test]
fn rejects_tampered_prompt_bundle_digest_during_sqlite_import_atomically() -> TestResult {
    let dir = TempDir::new("disc-pg-tampered-bundle")?;
    let db_path = dir.path().join(DB_FILENAME);
    let conn = SqliteConnection::open(&db_path)?;
    conn.execute_batch(SQLITE_FRESH_V8_DDL)?;
    conn.execute(
        "INSERT INTO discussion_prompt_bundles (bundle_sha256, bundle_json, created_at_ms) VALUES (?1, ?2, ?3)",
        sqlite_params!["00".repeat(32), "{\"tampered\":true}", 1_700_000_000_000_i64],
    )?;
    drop(conn);

    let schema = TestPostgresSchema::create()?;
    assert!(matches!(
        DiscussionStore::open_with_database_url(
            dir.path(),
            schema.database_url(),
            1_700_000_000_001
        ),
        Err(DiscussionStoreError::InvalidPromptBundleDigest)
    ));
    let db = DiscussionTestDb::open_url(schema.database_url())?;
    let bundles: i64 = db.query_row(
        "SELECT COUNT(*) FROM discussion_prompt_bundles",
        discussion_pg_params![],
        |row| row.get(0),
    )?;
    let markers: i64 = db.query_row(
        "SELECT COUNT(*) FROM discussion_legacy_sqlite_imports",
        discussion_pg_params![],
        |row| row.get(0),
    )?;
    assert_eq!(bundles, 0);
    assert_eq!(markers, 0);
    Ok(())
}

fn seed_all_ten_tables_sqlite(db_path: &Path) -> TestResult<String> {
    let harness = load_default_preset(None)?;
    let bundle =
        DiscussionFrozenPromptBundle::capture_current(&harness, None, false, 1_700_000_000_000);
    let bundle_content_json = serde_json::to_string(&serde_json::json!({
        "encodingVersion": bundle.encoding_version,
        "bundleVersion": bundle.bundle_version,
        "assemblerVersion": bundle.assembler_version,
        "outputSchemaVersion": bundle.output_schema_version,
        "assets": bundle.assets,
        "harnessSnapshot": bundle.harness_snapshot,
        "timeoutsSnapshot": bundle.timeouts_snapshot,
        "bundleSha256": bundle.bundle_sha256,
    }))?;
    let meta_json = serde_json::to_string(&serde_json::json!({
        "snapshotId": bundle.snapshot_id,
        "parentSnapshotId": bundle.parent_snapshot_id,
        "bundleUpgradedOnFork": bundle.bundle_upgraded_on_fork,
        "frozenAtMs": bundle.frozen_at_ms,
    }))?;
    let models_json = r#"{"a":{"id":"gpt-6.1-sol","label":"Sol","provider":"codex","modelId":"gpt-6.1-sol","effect":"high"},"b":{"id":"gemini-4-argon","label":"Argon","provider":"agy","modelId":"gemini-4-argon","effect":"high"},"moderator":{"id":"gpt-6.2-astra","label":"Astra","provider":"codex","modelId":"gpt-6.2-astra","effect":"high"}}"#;
    let single_step: Vec<_> =
        crate::discussion::prompt::build_initial_steps(&harness, "PG cutover parity")
            .into_iter()
            .take(1)
            .collect();
    let steps_json = serde_json::to_string(&single_step)?;

    let conn = SqliteConnection::open(db_path)?;
    conn.execute_batch(SQLITE_FRESH_V8_DDL)?;
    conn.execute(
        "INSERT INTO discussion_prompt_bundles (bundle_sha256, bundle_json, created_at_ms) VALUES (?1, ?2, ?3)",
        sqlite_params![&bundle.bundle_sha256, &bundle_content_json, 1_700_000_000_000_i64],
    )?;
    conn.execute(
        "INSERT INTO discussion_moderator_prompts (prompt_id, display_name, description, protocol_kind, instructions, sha256, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        sqlite_params!["custom-1", "Custom", "desc", "custom", "stay neutral", sha256_hex("stay neutral"), 1_700_000_000_001_i64],
    )?;
    conn.execute(
        r"INSERT INTO discussion_sessions (
            session_id, request_id, title, goal, preset_id, harness_version, status,
            models_json, attached_skills_json, skill_instructions_json, enable_web_search,
            round_counter, max_rounds, steps_json, stopped_by_user, favorite, revision,
            started_at_ms, created_at_ms, updated_at_ms, run_generation,
            prompt_bundle_sha256, prompt_bundle_meta_json
        ) VALUES ('sess-1', 'req-1', 'Title', 'PG cutover parity', ?1, ?2, 'completed', ?3, '[]', '[]', 0, 1, 3, ?4, 0, 1, 5, 100, 100, 200, 1, ?5, ?6)",
        sqlite_params![&harness.active_preset_id, &harness.version, models_json, &steps_json, &bundle.bundle_sha256, &meta_json],
    )?;
    conn.execute(
        "INSERT INTO discussion_turns (session_id, turn_seq, role, model, text, job_id, round_index, step_label, is_steering, events_json, created_at_ms, step_id) VALUES ('sess-1', 1, 'moderator', 'gpt-6.2-astra', 'done', 'job-1', 1, '1R', 0, '[]', 150, 'step-1')",
        [],
    )?;
    conn.execute(
        "INSERT INTO discussion_epoch_completions (session_id, epoch_number, conclusion_turn_seq, ended_at_ms, termination_reason, consensus_outcome, has_concrete_disagreement, summary_headline) VALUES ('sess-1', 1, 1, 200, 'converged', 'explicit_consensus', 0, 'summary')",
        [],
    )?;
    conn.execute(
        "INSERT INTO discussion_interventions (session_id, seq, request_id, text, assigned_epoch, disposition, committed_at_ms, summary_headline) VALUES ('sess-1', 42, 'int-42', 'follow up', 1, 'current_epoch', 180, 'follow up')",
        [],
    )?;
    conn.execute(
        "INSERT INTO discussion_plan_history (session_id, plan_id, plan_title, plan_prompt, recommended_mode, moderator_model, cited_paths_json, generated_at_ms, launches_json) VALUES ('sess-1', 'plan-1', 'Plan', 'Body', 'dag', 'gpt-6.2-astra', '[]', 210, '[]')",
        [],
    )?;
    conn.execute(
        "INSERT INTO discussion_step_identities (session_id, step_id, step_index) VALUES ('sess-1', 'step-1', 0)",
        [],
    )?;
    conn.execute(
        "INSERT INTO discussion_step_attempts (session_id, step_id, run_id, runner_instance_id, run_generation, state, created_at_ms, updated_at_ms) VALUES ('sess-1', 'step-1', 'run-1', 'runner-1', 1, 'completed', 120, 150)",
        [],
    )?;
    conn.execute(
        "INSERT INTO discussion_assistant_attempts (reservation_id, session_id, run_generation, phase_id, participant_id, step_id, assistant_index, run_id, input_sha256, state, settled, created_at_ms, updated_at_ms) VALUES ('res-1', 'sess-1', 1, 'p1', 'seat-1', 'step-1', 0, 'asst-1', 'h1', 'completed', 1, 110, 140)",
        [],
    )?;
    Ok(bundle.bundle_sha256)
}

#[test]
fn atomic_one_time_import_preserves_all_ten_tables_advances_seq_and_is_idempotent() -> TestResult {
    let dir = TempDir::new("disc-pg-full-import")?;
    let db_path = dir.path().join(DB_FILENAME);
    let expected_bundle_sha = seed_all_ten_tables_sqlite(&db_path)?;
    let before_bytes = fs::read(&db_path)?;

    let schema = TestPostgresSchema::create()?;
    let store = DiscussionStore::open_with_database_url(
        dir.path(),
        schema.database_url(),
        1_700_000_000_500,
    )?;
    assert_eq!(
        fs::read(&db_path)?,
        before_bytes,
        "SQLite backup must remain untouched"
    );

    let rec = store
        .get_session("sess-1")?
        .ok_or("missing imported session")?;
    assert_eq!(rec.response.turns.len(), 1);
    assert_eq!(rec.response.plan_history.len(), 1);
    assert_eq!(
        rec.frozen_prompt_bundle().map(|b| b.bundle_sha256.as_str()),
        Some(expected_bundle_sha.as_str())
    );
    let prompts = store.list_moderator_prompts()?;
    assert!(prompts.iter().any(|p| p.prompt_id == "custom-1"));

    let db = DiscussionTestDb::open_url(schema.database_url())?;
    assert_eq!(db.schema_version()?, 8);
    let (sessions_count, turns_count): (i64, i64) = db.query_row(
        "SELECT sessions_count, turns_count FROM discussion_legacy_sqlite_imports WHERE singleton = 1",
        discussion_pg_params![],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!((sessions_count, turns_count), (1, 1));

    // Submitting a new intervention must allocate seq > 42 (setval reset verified).
    let next_seq: i64 = db.query_row(
        "INSERT INTO discussion_interventions (session_id, request_id, text, assigned_epoch, disposition, committed_at_ms, summary_headline) VALUES ('sess-1', 'int-43', 'next', 2, 'next_epoch', 300, 'next') RETURNING seq",
        discussion_pg_params![],
        |row| row.get(0),
    )?;
    assert!(next_seq > 42, "expected seq > 42, got {next_seq}");

    // Mutate SQLite file to garbage and reopen: must run purely on PostgreSQL without reading SQLite.
    drop(store);
    fs::write(&db_path, b"corrupted-after-import")?;
    let mut reopened = DiscussionStore::open_with_database_url(
        dir.path(),
        schema.database_url(),
        1_700_000_000_600,
    )?;
    assert!(reopened.get_session("sess-1")?.is_some());
    reopened.upsert_moderator_prompt(
        &UpsertModeratorSystemPromptRequest {
            prompt_id: Some("custom-2".to_owned()),
            display_name: "Custom 2".to_owned(),
            description: "desc 2".to_owned(),
            protocol_kind: Some("custom".to_owned()),
            instructions: "post-cutover write".to_owned(),
        },
        1_700_000_000_700,
    )?;
    Ok(())
}

#[tokio::test]
async fn discussion_manager_new_with_database_url_targets_explicit_schema() -> TestResult {
    let dir = TempDir::new("disc-pg-manager-url")?;
    let schema = TestPostgresSchema::create()?;
    let manager = crate::discussion::DiscussionManager::new_with_database_url(
        dir.path().to_path_buf(),
        schema.database_url().to_owned(),
    );
    manager.warm_up().await;
    manager
        .upsert_moderator_prompt(UpsertModeratorSystemPromptRequest {
            prompt_id: Some("explicit-url-prompt".to_owned()),
            display_name: "Explicit URL".to_owned(),
            description: "direct pg url test".to_owned(),
            protocol_kind: Some("custom".to_owned()),
            instructions: "bound to explicit schema".to_owned(),
        })
        .await?;

    let db = DiscussionTestDb::open_url(schema.database_url())?;
    let count: i64 = db.query_row(
        "SELECT COUNT(*) FROM discussion_moderator_prompts WHERE prompt_id = 'explicit-url-prompt'",
        discussion_pg_params![],
        |row| row.get(0),
    )?;
    assert_eq!(count, 1);
    Ok(())
}

#[tokio::test]
async fn discussion_worker_reconnects_after_termination_without_interrupting_in_progress_session()
-> TestResult {
    use crate::discussion::wire::DiscussionStatus;

    let dir = TempDir::new("disc-pg-worker-reconnect")?;
    let schema = TestPostgresSchema::create()?;
    let manager = crate::discussion::DiscussionManager::new_with_database_url(
        dir.path().to_path_buf(),
        schema.database_url().to_owned(),
    );
    manager.warm_up().await;

    // Seed an in-progress (`Running`) discussion session after `manager` has already
    // completed its one-time store open + `reconcile_interrupted_sessions`.
    {
        let mut seeder = DiscussionStore::open_with_database_url(
            dir.path(),
            schema.database_url(),
            1_700_000_000_000,
        )?;
        seed_running_session(&mut seeder, "live-running-session")?;
    }

    let observer = DiscussionTestDb::open_url(schema.database_url())?;
    let observer_pid: i32 =
        observer.query_row("SELECT pg_backend_pid()", discussion_pg_params![], |row| {
            row.get(0)
        })?;

    let before = manager.get_session("live-running-session").await?;
    assert_eq!(before.status, DiscussionStatus::Running);

    // Terminate ONLY the discussion worker's backend PID.
    let pid1 = manager.store_backend_pid().await?;
    assert_ne!(pid1, observer_pid);
    assert!(schema.terminate_backend_pid(pid1)?);

    // Unrelated connection in the same schema stays untouched.
    let observer_pid_after: i32 =
        observer.query_row("SELECT pg_backend_pid()", discussion_pg_params![], |row| {
            row.get(0)
        })?;
    assert_eq!(observer_pid_after, observer_pid);

    // First command after termination fails once (zero silent retry).
    assert!(manager.get_session("live-running-session").await.is_err());

    // Next command reconnects in place without re-opening the store or marking the
    // in-progress session interrupted (`Unavailable` / `Partial`).
    let after = manager.get_session("live-running-session").await?;
    assert_eq!(after.status, DiscussionStatus::Running);

    let pid2 = manager.store_backend_pid().await?;
    assert_ne!(pid2, pid1);
    Ok(())
}

/// Seed one in-progress (`Running`) session; a re-run of the store-open
/// `reconcile_interrupted_sessions` would mark it interrupted.
fn seed_running_session(store: &mut DiscussionStore, session_id: &str) -> TestResult {
    use heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider;

    use super::NewSessionRecord;
    use crate::discussion::wire::{
        DiscussionAppliedPersonasWire, DiscussionModelsWire, DiscussionSeatSpecWire,
        DiscussionStepStatus, DiscussionStepWire,
    };
    use crate::discussion_harness::DiscussionParticipantRole;

    let seat = |id: &str, provider| DiscussionSeatSpecWire {
        id: id.to_owned(),
        label: None,
        provider,
        model_id: id.to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
        assistant_count: 0,
        assistant: None,
    };
    let models = DiscussionModelsWire {
        a: seat("model-a", RunnerProvider::Codex),
        moderator: seat("model-moderator", RunnerProvider::Codex),
        b: seat("model-b", RunnerProvider::Agy),
        c: None,
        d: None,
        e: None,
    };
    let steps = vec![DiscussionStepWire {
        step_index: 0,
        round: 1,
        role: DiscussionParticipantRole::A,
        opening: true,
        blind_parallel: true,
        convergence_gate: false,
        is_steering: false,
        short_label: "A 의견".to_owned(),
        title: "A 의견".to_owned(),
        instruction: "A 의견 작성".to_owned(),
        status: DiscussionStepStatus::Running,
    }];
    store.create_session(&NewSessionRecord {
        session_id,
        request_id: &format!("req-{session_id}"),
        title: "Reconnect in-progress guard",
        goal: "Verify PgWorker reconnect does not re-run reconcile_interrupted_sessions",
        preset_id: "standard-debate",
        harness_version: "test",
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &models,
        attached_skills: &[],
        skill_instructions: &[],
        image_paths: &[],
        personas: &DiscussionAppliedPersonasWire::default(),
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 2,
        round1_mode: None,
        steps: &steps,
        now_ms: 1_700_000_000_100,
    })?;
    Ok(())
}

#[test]
fn discussion_commit_on_terminated_connection_rolls_back_and_reconnects_without_reconcile()
-> TestResult {
    use crate::discussion::wire::DiscussionStatus;

    let dir = TempDir::new("disc-pg-tx-terminate")?;
    let schema = TestPostgresSchema::create()?;
    let mut store = DiscussionStore::open_with_database_url(
        dir.path(),
        schema.database_url(),
        1_700_000_000_000,
    )?;
    seed_running_session(&mut store, "tx-boundary-session")?;
    let pid = store.backend_pid()?;

    let tx = store.conn.begin_immediate()?;
    let changed = tx.execute(
        "UPDATE discussion_sessions SET title = ?1 WHERE session_id = ?2",
        discussion_pg_params!["uncommitted-title", "tx-boundary-session"],
    )?;
    assert_eq!(changed, 1);
    assert!(schema.terminate_backend_pid(pid)?);
    assert!(
        tx.commit().is_err(),
        "COMMIT on a terminated connection must fail"
    );

    // Nothing autocommitted: an independent connection sees the pre-transaction row.
    let observer = DiscussionTestDb::open_url(schema.database_url())?;
    let title: String = observer.query_row(
        "SELECT title FROM discussion_sessions WHERE session_id = ?1",
        discussion_pg_params!["tx-boundary-session"],
        |row| row.get(0),
    )?;
    assert_eq!(title, "Reconnect in-progress guard");

    // The next command reconnects without re-running interrupted-session reconcile.
    let after = store
        .get_session("tx-boundary-session")?
        .ok_or("seeded session missing after reconnect")?;
    assert_eq!(after.response.status, DiscussionStatus::Running);
    assert_ne!(store.backend_pid()?, pid);
    Ok(())
}

#[test]
#[ignore = "explicit live-copy dry-run parity proof via HETERARCHY_LIVE_DISC_SQLITE_COPY_DIR"]
fn dry_run_live_sqlite_copy_import_parity() -> TestResult {
    let dir_str = std::env::var("HETERARCHY_LIVE_DISC_SQLITE_COPY_DIR")?;
    let copy_dir = PathBuf::from(dir_str);
    let sqlite_path = copy_dir.join(DB_FILENAME);
    let before_bytes = fs::read(&sqlite_path)?;

    let sqlite_counts = read_sqlite_table_counts(&sqlite_path)?;
    let schema = TestPostgresSchema::create()?;
    let store = DiscussionStore::open_with_database_url(
        &copy_dir,
        schema.database_url(),
        1_800_000_000_000,
    )?;
    assert_eq!(
        fs::read(&sqlite_path)?,
        before_bytes,
        "copied live discussions.sqlite3 must remain byte-for-byte untouched"
    );

    let db = DiscussionTestDb::open_url(schema.database_url())?;
    assert_eq!(db.schema_version()?, 8);
    let pg_counts = read_pg_table_counts(&db)?;
    assert_eq!(pg_counts, sqlite_counts);

    let summaries = store.list_sessions(None)?;
    assert_eq!(i64::try_from(summaries.len())?, sqlite_counts[2].1);
    let mut loaded_turns = 0_i64;
    for summary in &summaries {
        let rec = store
            .get_session(&summary.session_id)?
            .ok_or("missing imported live session")?;
        loaded_turns += i64::try_from(rec.response.turns.len())?;
    }
    assert_eq!(loaded_turns, sqlite_counts[3].1);
    eprintln!("LIVE_IMPORT_PARITY={pg_counts:?}");
    Ok(())
}

fn read_sqlite_table_counts(sqlite_path: &Path) -> TestResult<Vec<(&'static str, i64)>> {
    let conn = SqliteConnection::open(sqlite_path)?;
    let queries = [
        (
            "discussion_prompt_bundles",
            "SELECT COUNT(*) FROM discussion_prompt_bundles",
        ),
        (
            "discussion_moderator_prompts",
            "SELECT COUNT(*) FROM discussion_moderator_prompts",
        ),
        (
            "discussion_sessions",
            "SELECT COUNT(*) FROM discussion_sessions",
        ),
        ("discussion_turns", "SELECT COUNT(*) FROM discussion_turns"),
        (
            "discussion_epoch_completions",
            "SELECT COUNT(*) FROM discussion_epoch_completions",
        ),
        (
            "discussion_interventions",
            "SELECT COUNT(*) FROM discussion_interventions",
        ),
        (
            "discussion_plan_history",
            "SELECT COUNT(*) FROM discussion_plan_history",
        ),
        (
            "discussion_step_identities",
            "SELECT COUNT(*) FROM discussion_step_identities",
        ),
        (
            "discussion_step_attempts",
            "SELECT COUNT(*) FROM discussion_step_attempts",
        ),
        (
            "discussion_assistant_attempts",
            "SELECT COUNT(*) FROM discussion_assistant_attempts",
        ),
    ];
    let mut out = Vec::with_capacity(queries.len());
    for (name, sql) in queries {
        let count: i64 = conn.query_row(sql, [], |row| row.get(0))?;
        out.push((name, count));
    }
    Ok(out)
}

fn read_pg_table_counts(db: &DiscussionTestDb) -> TestResult<Vec<(&'static str, i64)>> {
    let queries = [
        (
            "discussion_prompt_bundles",
            "SELECT COUNT(*) FROM discussion_prompt_bundles",
        ),
        (
            "discussion_moderator_prompts",
            "SELECT COUNT(*) FROM discussion_moderator_prompts",
        ),
        (
            "discussion_sessions",
            "SELECT COUNT(*) FROM discussion_sessions",
        ),
        ("discussion_turns", "SELECT COUNT(*) FROM discussion_turns"),
        (
            "discussion_epoch_completions",
            "SELECT COUNT(*) FROM discussion_epoch_completions",
        ),
        (
            "discussion_interventions",
            "SELECT COUNT(*) FROM discussion_interventions",
        ),
        (
            "discussion_plan_history",
            "SELECT COUNT(*) FROM discussion_plan_history",
        ),
        (
            "discussion_step_identities",
            "SELECT COUNT(*) FROM discussion_step_identities",
        ),
        (
            "discussion_step_attempts",
            "SELECT COUNT(*) FROM discussion_step_attempts",
        ),
        (
            "discussion_assistant_attempts",
            "SELECT COUNT(*) FROM discussion_assistant_attempts",
        ),
    ];
    let mut out = Vec::with_capacity(queries.len());
    for (name, sql) in queries {
        let count: i64 = db.query_row(sql, discussion_pg_params![], |row| row.get(0))?;
        out.push((name, count));
    }
    Ok(out)
}

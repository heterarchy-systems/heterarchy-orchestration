use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;

use heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider;
use rusqlite::{Connection, params};
use uuid::Uuid;

use super::*;
use crate::discussion::wire::{
    DiscussionAppliedPersonasWire, DiscussionAssistantReceiptWire, DiscussionAssistantRunStatus,
    DiscussionRole, DiscussionSeatSpecWire, DiscussionStepStatus, DiscussionStepWire,
    decode_discussion_completion_cursor,
};
use crate::discussion_harness::DiscussionParticipantRole;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> TestResult<Self> {
        let path = std::env::temp_dir().join(format!("{label}-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn models() -> DiscussionModelsWire {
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
    DiscussionModelsWire {
        a: seat("model-a", RunnerProvider::Codex),
        moderator: seat("model-moderator", RunnerProvider::Codex),
        b: seat("model-b", RunnerProvider::Agy),
        c: None,
        d: None,
        e: None,
    }
}

fn steps() -> Vec<DiscussionStepWire> {
    [
        (0, DiscussionParticipantRole::A, "A 의견"),
        (1, DiscussionParticipantRole::B, "B 의견"),
    ]
    .into_iter()
    .map(|(step_index, role, short_label)| DiscussionStepWire {
        step_index,
        round: 1,
        role,
        opening: true,
        blind_parallel: true,
        convergence_gate: false,
        is_steering: false,
        short_label: short_label.to_owned(),
        title: short_label.to_owned(),
        instruction: format!("{short_label} 작성"),
        status: DiscussionStepStatus::Pending,
    })
    .collect()
}

fn create_session(
    store: &mut DiscussionStore,
    session_id: &str,
) -> TestResult<StoredDiscussionRecord> {
    Ok(store.create_session(&NewSessionRecord {
        session_id,
        request_id: "request-1",
        title: "Recovery contract",
        goal: "Resume the latest unfinished step",
        preset_id: "standard-debate",
        harness_version: "test",
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &models(),
        attached_skills: &[],
        skill_instructions: &[],
        image_paths: &[],
        personas: &DiscussionAppliedPersonasWire::default(),
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 2,
        round1_mode: None,
        steps: &steps(),
        now_ms: 1_700_000_000_000,
    })?)
}

#[test]
fn fresh_store_has_v5_generation_and_stable_step_identities() -> TestResult {
    let dir = TempDir::new("discussion-store-v5")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "fresh")?;
    assert_eq!(record.run_generation, 1);
    assert_eq!(record.step_ids.len(), 2);
    assert_ne!(record.step_ids[0], record.step_ids[1]);

    let conn = Connection::open(dir.path().join(DB_FILENAME))?;
    let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    assert_eq!(version, 8);
    Ok(())
}

#[test]
fn v4_upgrade_adds_generation_and_step_identity_tables_without_losing_sessions() -> TestResult {
    let dir = TempDir::new("discussion-store-v4")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    create_session(&mut store, "from-v4")?;
    drop(store);

    let db_path = dir.path().join(DB_FILENAME);
    let conn = Connection::open(&db_path)?;
    conn.execute_batch(
        r"
        DROP TABLE discussion_step_attempts;
        DROP TABLE discussion_step_identities;
        DROP INDEX idx_discussion_turns_confirmed_step;
        ALTER TABLE discussion_turns DROP COLUMN step_id;
        ALTER TABLE discussion_sessions DROP COLUMN run_generation;
        PRAGMA user_version = 4;
        ",
    )?;
    drop(conn);

    let store = DiscussionStore::open(dir.path(), 1_700_000_000_001)?;
    let record = store.get_session("from-v4")?.ok_or("lost v4 session")?;
    assert_eq!(record.step_ids.len(), 2);
    assert_eq!(record.response.status, DiscussionStatus::Unavailable);
    let conn = Connection::open(db_path)?;
    let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    assert_eq!(version, 8);
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn ambiguous_v1_turn_is_preserved_but_cannot_be_attributed_for_resume() -> TestResult {
    let dir = TempDir::new("discussion-store-v1")?;
    let db_path = dir.path().join(DB_FILENAME);
    let conn = Connection::open(&db_path)?;
    conn.execute_batch(
        r"
        CREATE TABLE discussion_sessions (
            session_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, title TEXT NOT NULL,
            goal TEXT NOT NULL, preset_id TEXT NOT NULL, harness_version TEXT NOT NULL,
            status TEXT NOT NULL, workspace_id TEXT NULL, workspace_name TEXT NULL,
            workspace_path TEXT NULL, models_json TEXT NOT NULL, attached_skills_json TEXT NOT NULL,
            skill_instructions_json TEXT NOT NULL, enable_web_search INTEGER NOT NULL,
            round_counter INTEGER NOT NULL, max_rounds INTEGER NOT NULL, steps_json TEXT NOT NULL,
            active_step_json TEXT NULL, unavailable_message TEXT NULL, stopped_by_user INTEGER NOT NULL,
            favorite INTEGER NOT NULL, revision INTEGER NOT NULL, started_at_ms INTEGER NOT NULL,
            step_started_at_ms INTEGER NULL, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL
        );
        CREATE TABLE discussion_turns (
            session_id TEXT NOT NULL, turn_seq INTEGER NOT NULL, role TEXT NOT NULL,
            model TEXT NOT NULL, text TEXT NOT NULL, reasoning_summary TEXT NULL, job_id TEXT NOT NULL,
            round_index INTEGER NOT NULL, step_label TEXT NULL, is_steering INTEGER NOT NULL,
            events_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL,
            PRIMARY KEY (session_id, turn_seq)
        );
        PRAGMA application_id = 1212437315;
        PRAGMA user_version = 1;
        ",
    )?;
    conn.execute(
        r"INSERT INTO discussion_sessions (
            session_id, request_id, title, goal, preset_id, harness_version, status,
            models_json, attached_skills_json, skill_instructions_json, enable_web_search,
            round_counter, max_rounds, steps_json, stopped_by_user, favorite, revision,
            started_at_ms, created_at_ms, updated_at_ms
        ) VALUES ('legacy', 'legacy-request', 'Legacy', 'goal', 'standard-debate', 'v1',
            'partial', ?1, '[]', '[]', 0, 1, 2, ?2, 0, 0, 1, 10, 10, 10)",
        params![
            serde_json::to_string(&models())?,
            serde_json::to_string(&steps())?
        ],
    )?;
    conn.execute(
        "INSERT INTO discussion_turns VALUES ('legacy', 1, 'a', 'model-a', 'kept', NULL, 'job', 1, NULL, 0, '[]', 11)",
        [],
    )?;
    conn.execute(
        r"INSERT INTO discussion_sessions (
            session_id, request_id, title, goal, preset_id, harness_version, status,
            models_json, attached_skills_json, skill_instructions_json, enable_web_search,
            round_counter, max_rounds, steps_json, stopped_by_user, favorite, revision,
            started_at_ms, created_at_ms, updated_at_ms
        ) VALUES ('legacy-clear', 'clear-request', 'Legacy clear', 'goal', 'standard-debate', 'v1',
            'partial', ?1, '[]', '[]', 0, 1, 2, ?2, 0, 0, 1, 10, 10, 10)",
        params![
            serde_json::to_string(&models())?,
            serde_json::to_string(&steps())?
        ],
    )?;
    conn.execute(
        "INSERT INTO discussion_turns VALUES ('legacy-clear', 1, 'a', 'model-a', 'attributable', NULL, 'job-clear', 1, 'A 의견', 0, '[]', 12)",
        [],
    )?;
    drop(conn);

    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = store.get_session("legacy")?.ok_or("missing migrated row")?;
    assert_eq!(record.response.turns.len(), 1);
    assert_eq!(record.response.turns[0].text, "kept");
    assert_eq!(record.turn_step_ids, [None]);
    assert!(matches!(
        store.prepare_resume_latest("legacy", None, |_, _, _, _| Vec::new(), 1_700_000_000_001)?,
        ResumeSessionOutcome::UnattributedLegacyTurns
    ));
    let fork = ForkSessionRecord {
        session_id: "legacy-fork",
        request_id: "legacy-fork-request",
        title: "Legacy fork",
        goal: &record.response.goal,
        preset_id: &record.response.preset_id,
        harness_version: &record.response.harness_version,
        status: DiscussionStatus::Partial,
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &record.response.models,
        attached_skills: &record.response.attached_skills,
        skill_instructions: &record.skill_instructions,
        personas: &record.response.personas,
        parent_session_id: "legacy",
        forked_from_turn_seq: 1,
        branch_label: "legacy branch",
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 2,
        round1_mode: None,
        steps: &[],
        copied_turns: &record.response.turns,
        compactions: &[],
        now_ms: 1_700_000_000_002,
    };
    assert!(matches!(
        store.create_fork_session(&fork),
        Err(DiscussionStoreError::UnattributedLegacyTurns)
    ));
    let attributed = store
        .get_session("legacy-clear")?
        .ok_or("missing attributable row")?;
    assert_eq!(
        attributed.turn_step_ids,
        [Some(attributed.step_ids[0].clone())]
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn resume_cas_uses_latest_steps_and_advances_one_generation() -> TestResult {
    let dir = TempDir::new("discussion-resume-cas")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "resume")?;
    let old_ids = record.step_ids.clone();

    let fence = record.run_fence();
    let failed_a_attempt = AttemptIdentity {
        step_id: record.step_ids[0].clone(),
        run_id: "run-a-first-try".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    assert!(matches!(
        store.register_attempt(&fence, &failed_a_attempt, None, 1_700_000_000_001,)?,
        AttemptMutationOutcome::Applied(_)
    ));
    assert!(matches!(
        store.record_attempt_receipt(
            &fence,
            &failed_a_attempt,
            AttemptReceipt::Reaped,
            1_700_000_000_002,
        )?,
        AttemptMutationOutcome::Applied(_)
    ));
    let attempt = AttemptIdentity {
        step_id: record.step_ids[1].clone(),
        run_id: "run-b".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    assert!(matches!(
        store.register_attempt(&fence, &attempt, None, 1_700_000_000_001)?,
        AttemptMutationOutcome::Applied(_)
    ));
    let turn = NewTurnRecord {
        role: DiscussionRole::B,
        model: "model-b",
        text: "confirmed B",
        reasoning_summary: None,
        job_id: "run-b",
        round_index: 1,
        step_label: Some("B 의견"),
        is_steering: false,
        events: &[],
        latency_ms: Some(1),
        created_at_ms: 1_700_000_000_001,
    };
    assert!(matches!(
        store.commit_step_attempts(
            &fence,
            &[FencedTurnCommit {
                attempt: &attempt,
                turn: turn.clone(),
            }],
            1_700_000_000_001,
        )?,
        AttemptMutationOutcome::Applied(_)
    ));
    assert!(matches!(
        store.commit_step_attempts(
            &fence,
            &[FencedTurnCommit {
                attempt: &attempt,
                turn
            }],
            1_700_000_000_001,
        )?,
        AttemptMutationOutcome::DuplicateConfirmedTurn
    ));
    let ended = store.finish_fenced_run(
        &fence,
        DiscussionStatus::Partial,
        None,
        None,
        false,
        1_700_000_000_002,
    )?;
    assert!(ended.is_some());

    let outcome =
        store.prepare_resume_latest("resume", None, |_, _, _, _| Vec::new(), 1_700_000_000_003)?;
    let ResumeSessionOutcome::Activated {
        record: resumed,
        resume_index,
        fence: resumed_fence,
    } = outcome
    else {
        return Err("resume CAS did not activate".into());
    };
    assert_eq!(resume_index, 0);
    assert_eq!(resumed_fence.generation, fence.generation + 1);
    assert_eq!(resumed.step_ids, old_ids);
    assert_eq!(
        resumed.response.steps[0].status,
        DiscussionStepStatus::Pending
    );
    assert_eq!(
        resumed.response.steps[1].status,
        DiscussionStepStatus::Completed
    );

    assert!(matches!(
        store.prepare_resume_latest("resume", None, |_, _, _, _| Vec::new(), 1_700_000_000_004)?,
        ResumeSessionOutcome::InvalidState
    ));
    Ok(())
}

#[test]
fn concurrent_resume_requests_commit_exactly_one_generation() -> TestResult {
    let dir = TempDir::new("discussion-resume-race")?;
    let mut store_a = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let store_b = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store_a, "resume-race")?;
    store_a.finish_fenced_run(
        &record.run_fence(),
        DiscussionStatus::Partial,
        None,
        None,
        false,
        1_700_000_000_001,
    )?;

    let barrier = Arc::new(Barrier::new(2));
    let barrier_a = Arc::clone(&barrier);
    let first = thread::spawn(move || {
        barrier_a.wait();
        store_a.prepare_resume_latest(
            "resume-race",
            None,
            |_, _, _, _| Vec::new(),
            1_700_000_000_002,
        )
    });
    let barrier_b = Arc::clone(&barrier);
    let second = thread::spawn(move || {
        barrier_b.wait();
        let mut store_b = store_b;
        store_b.prepare_resume_latest(
            "resume-race",
            None,
            |_, _, _, _| Vec::new(),
            1_700_000_000_002,
        )
    });
    let first = first.join().map_err(|_| "first resume thread panicked")??;
    let second = second
        .join()
        .map_err(|_| "second resume thread panicked")??;
    let first_activated = matches!(&first, ResumeSessionOutcome::Activated { .. });
    let second_activated = matches!(&second, ResumeSessionOutcome::Activated { .. });
    let activated = i32::from(first_activated) + i32::from(second_activated);
    assert_eq!(activated, 1);
    assert!(matches!(
        (&first, &second),
        (
            ResumeSessionOutcome::Activated { .. },
            ResumeSessionOutcome::InvalidState
        ) | (
            ResumeSessionOutcome::InvalidState,
            ResumeSessionOutcome::Activated { .. }
        )
    ));
    Ok(())
}

#[test]
fn attempt_draft_is_queryable_but_not_a_confirmed_turn() -> TestResult {
    let dir = TempDir::new("discussion-draft")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "draft")?;
    let fence = record.run_fence();
    let attempt = AttemptIdentity {
        step_id: record.step_ids[0].clone(),
        run_id: "run-a".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    assert!(matches!(
        store.register_attempt(&fence, &attempt, None, 1_700_000_000_001)?,
        AttemptMutationOutcome::Applied(_)
    ));
    let wrong_run = AttemptIdentity {
        run_id: "run-other".to_owned(),
        ..attempt.clone()
    };
    assert!(matches!(
        store.record_attempt_receipt(
            &fence,
            &wrong_run,
            AttemptReceipt::Reaped,
            1_700_000_000_001,
        )?,
        AttemptMutationOutcome::InvalidState
    ));
    assert!(matches!(
        store.persist_attempt_draft(
            &fence,
            &attempt,
            "draft content\napi_key=supersecret",
            1_700_000_000_002,
        )?,
        AttemptMutationOutcome::Applied(_)
    ));
    let ended = store.finish_fenced_run(
        &fence,
        DiscussionStatus::Partial,
        None,
        None,
        false,
        1_700_000_000_003,
    )?;
    assert!(ended.is_some());
    let record = store.get_session("draft")?.ok_or("missing draft session")?;
    assert_eq!(record.response.status, DiscussionStatus::Partial);
    assert!(record.response.turns.is_empty());
    assert_eq!(record.response.live_events.len(), 1);
    let draft = record.response.live_events[0]
        .text_preview
        .as_deref()
        .ok_or("missing persisted draft text")?;
    assert!(draft.starts_with("draft content"));
    assert!(draft.len() <= MAX_DRAFT_BYTES);
    assert!(!draft.contains("supersecret"));
    Ok(())
}

#[test]
fn startup_recovery_preserves_confirmed_turn_draft_and_unresolved_attempt() -> TestResult {
    let dir = TempDir::new("discussion-startup-recovery")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "startup-recovery")?;
    let fence = record.run_fence();
    let attempt_a = AttemptIdentity {
        step_id: record.step_ids[0].clone(),
        run_id: "startup-run-a".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    let attempt_b = AttemptIdentity {
        step_id: record.step_ids[1].clone(),
        run_id: "startup-run-b".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    assert!(matches!(
        store.register_attempt(&fence, &attempt_a, None, 1_700_000_000_001)?,
        AttemptMutationOutcome::Applied(_)
    ));
    assert!(matches!(
        store.persist_attempt_draft(
            &fence,
            &attempt_a,
            "Partial answer from A",
            1_700_000_000_002,
        )?,
        AttemptMutationOutcome::Applied(_)
    ));
    assert!(matches!(
        store.register_attempt(&fence, &attempt_b, None, 1_700_000_000_003)?,
        AttemptMutationOutcome::Applied(_)
    ));
    let turn_b = NewTurnRecord {
        role: DiscussionRole::B,
        model: "model-b",
        text: "confirmed B before restart",
        reasoning_summary: None,
        job_id: "startup-run-b",
        round_index: 1,
        step_label: Some("B 의견"),
        is_steering: false,
        events: &[],
        latency_ms: Some(1),
        created_at_ms: 1_700_000_000_004,
    };
    assert!(matches!(
        store.commit_step_attempts(
            &fence,
            &[FencedTurnCommit {
                attempt: &attempt_b,
                turn: turn_b,
            }],
            1_700_000_000_004,
        )?,
        AttemptMutationOutcome::Applied(_)
    ));
    drop(store);

    let mut recovered = DiscussionStore::open(dir.path(), 1_700_000_000_005)?;
    let record = recovered
        .get_session("startup-recovery")?
        .ok_or("missing recovered session")?;
    assert_eq!(record.response.status, DiscussionStatus::Partial);
    assert_eq!(record.response.turns.len(), 1);
    assert_eq!(record.response.turns[0].text, "confirmed B before restart");
    assert_eq!(record.turn_step_ids, [Some(record.step_ids[1].clone())]);
    assert_eq!(record.response.live_events.len(), 1);
    let draft = record.response.live_events[0]
        .text_preview
        .as_deref()
        .ok_or("missing recovered draft")?;
    assert_eq!(draft, "Partial answer from A");
    assert!(matches!(
        recovered.prepare_resume_latest(
            "startup-recovery",
            None,
            |_, _, _, _| Vec::new(),
            1_700_000_000_006,
        )?,
        ResumeSessionOutcome::UnresolvedAttempt
    ));
    let conn = Connection::open(dir.path().join(DB_FILENAME))?;
    let state: String = conn.query_row(
        "SELECT state FROM discussion_step_attempts WHERE session_id = ?1 AND step_id = ?2 AND run_id = ?3",
        params!["startup-recovery", attempt_a.step_id.0, attempt_a.run_id],
        |row| row.get(0),
    )?;
    assert_eq!(state, "unknown");
    Ok(())
}

#[test]
fn queued_intervention_inserts_steering_before_latest_incomplete_step() -> TestResult {
    let dir = TempDir::new("discussion-steering-order")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "steering")?;
    let old_step_ids = record.step_ids.clone();
    assert!(matches!(
        store.submit_intervention(
            "steering",
            "intervention-1",
            "emphasize operational risk",
            |_, _, _, _| Vec::new(),
            1_700_000_000_001,
        )?,
        InterventionCommitOutcome::QueuedInCurrentEpoch { .. }
    ));
    let result = store.finalize_fenced_session(
        &record.run_fence(),
        "CONCLUDED",
        "CONTINUE_ROUND",
        |round, index, _| DiscussionStepWire {
            step_index: index,
            round,
            role: DiscussionParticipantRole::Moderator,
            opening: false,
            blind_parallel: false,
            convergence_gate: false,
            is_steering: true,
            short_label: "직접 개입".to_owned(),
            title: "개입 검토".to_owned(),
            instruction: "검토하라".to_owned(),
            status: DiscussionStepStatus::Pending,
        },
        |_, _, _, _| Vec::new(),
        1_700_000_000_002,
    )?;
    let StepCommitOutcome::ContinueRunning(record) = result else {
        return Err("queued intervention did not schedule steering".into());
    };
    assert!(record.response.steps[0].is_steering);
    assert_eq!(record.step_ids[1..], old_step_ids[..]);
    assert_eq!(record.response.status, DiscussionStatus::Running);
    assert_eq!(record.response.turns.len(), 1);
    assert_eq!(record.response.turns[0].role, DiscussionRole::Human);
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn intervention_request_id_replays_original_receipt_and_rejects_changed_payload() -> TestResult {
    let dir = TempDir::new("discussion-intervention-idempotency")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    create_session(&mut store, "intervention-idempotency")?;

    let first = store.submit_intervention_v2(
        "intervention-idempotency",
        "same-request",
        "  review this condition  ",
        DiscussionInterventionKind::General,
        DiscussionPremiseOverrideMode::AfterCurrentPhase,
        &[],
        |_, _, _, _| Vec::new(),
        1_700_000_000_001,
    )?;
    let InterventionCommitOutcome::QueuedInCurrentEpoch {
        record: first_record,
    } = first
    else {
        return Err("first intervention was not queued".into());
    };
    let first_receipt = first_record
        .response
        .last_intervention_receipt
        .clone()
        .ok_or("first intervention receipt was missing")?;
    store.conn.execute(
        "UPDATE discussion_interventions SET request_fingerprint = NULL WHERE session_id = ?1 AND request_id = ?2",
        params!["intervention-idempotency", "same-request"],
    )?;
    ensure_v7_schema(&mut store.conn)?;

    store.conn.execute(
        "INSERT INTO discussion_epoch_completions (session_id, epoch_number, conclusion_turn_seq, ended_at_ms, termination_reason, consensus_outcome, has_concrete_disagreement, summary_headline) VALUES (?1, 1, 2, 1_700_000_000_002, 'converged', 'explicit_consensus', 0, 'epoch one')",
        params!["intervention-idempotency"],
    )?;
    store.conn.execute(
        "UPDATE discussion_sessions SET status = 'completed', round_counter = 2 WHERE session_id = ?1",
        params!["intervention-idempotency"],
    )?;

    let replay = store.submit_intervention_v2(
        "intervention-idempotency",
        "same-request",
        "review this condition",
        DiscussionInterventionKind::General,
        DiscussionPremiseOverrideMode::AfterCurrentPhase,
        &[],
        |_, _, _, _| Vec::new(),
        1_700_000_000_003,
    )?;
    let InterventionCommitOutcome::IdempotentReplay { record } = replay else {
        return Err("same normalized request did not replay after epoch close".into());
    };
    assert_eq!(
        record.response.last_intervention_receipt,
        Some(first_receipt)
    );

    for (text, kind, mode, images) in [
        (
            "changed body",
            DiscussionInterventionKind::General,
            DiscussionPremiseOverrideMode::AfterCurrentPhase,
            vec!["/tmp/evidence.png".to_owned()],
        ),
        (
            "review this condition",
            DiscussionInterventionKind::PremiseOverride,
            DiscussionPremiseOverrideMode::AfterCurrentPhase,
            vec!["/tmp/evidence.png".to_owned()],
        ),
        (
            "review this condition",
            DiscussionInterventionKind::General,
            DiscussionPremiseOverrideMode::RestartPhaseImmediately,
            vec!["/tmp/evidence.png".to_owned()],
        ),
        (
            "review this condition",
            DiscussionInterventionKind::General,
            DiscussionPremiseOverrideMode::AfterCurrentPhase,
            vec!["/tmp/other.png".to_owned()],
        ),
    ] {
        assert!(matches!(
            store.submit_intervention_v2(
                "intervention-idempotency",
                "same-request",
                text,
                kind,
                mode,
                &images,
                |_, _, _, _| Vec::new(),
                1_700_000_000_004,
            )?,
            InterventionCommitOutcome::RequestConflict
        ));
    }
    let intervention_count: i64 = store.conn.query_row(
        "SELECT COUNT(*) FROM discussion_interventions WHERE session_id = ?1",
        params!["intervention-idempotency"],
        |row| row.get(0),
    )?;
    assert_eq!(intervention_count, 1);
    Ok(())
}

#[test]
fn completion_history_cursor_pages_past_session_limit_without_duplicates() -> TestResult {
    let dir = TempDir::new("discussion-completion-history-cursor")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    create_session(&mut store, "history-a")?;
    create_session(&mut store, "history-b")?;
    let tx = store.conn.transaction()?;
    for (session_id, turn_seq) in [("history-a", 1), ("history-a", 2), ("history-b", 1)] {
        tx.execute(
            "INSERT INTO discussion_turns (session_id, turn_seq, role, model, text, job_id, round_index, is_steering, events_json, created_at_ms) VALUES (?1, ?2, 'moderator', 'model-moderator', 'final conclusion', ?3, ?4, 0, '[]', 1_700_000_000_099)",
            params![session_id, turn_seq, format!("job-{session_id}-{turn_seq}"), turn_seq],
        )?;
    }
    for (session_id, epoch_number, turn_seq) in [
        ("history-a", 1, 1),
        ("history-a", 2, 2),
        ("history-b", 1, 1),
    ] {
        insert_epoch_completion_in_tx(
            &tx,
            session_id,
            &DiscussionEpochCompletionWire {
                epoch_number,
                conclusion_turn_seq: turn_seq,
                ended_at_ms: 1_700_000_000_100,
                termination_reason: DiscussionTerminationReason::Converged,
                consensus_outcome: DiscussionConsensusOutcome::ExplicitConsensus,
                has_concrete_disagreement: false,
                summary_headline: format!("{session_id} epoch {epoch_number}"),
            },
        )?;
    }
    tx.commit()?;

    let first = store.list_completion_history_page(None, 2)?;
    assert_eq!(
        first
            .items
            .iter()
            .map(|item| (item.session_id.as_str(), item.completion.epoch_number))
            .collect::<Vec<_>>(),
        [("history-b", 1), ("history-a", 2)]
    );
    let raw_cursor = first.next_cursor.ok_or("next cursor was missing")?;
    let cursor = decode_discussion_completion_cursor(&raw_cursor)?;
    let second = store.list_completion_history_page(Some(&cursor), 2)?;
    assert_eq!(
        second
            .items
            .iter()
            .map(|item| (item.session_id.as_str(), item.completion.epoch_number))
            .collect::<Vec<_>>(),
        [("history-a", 1)]
    );
    assert!(second.next_cursor.is_none());
    Ok(())
}

#[test]
fn terminal_intervention_queues_until_manager_activation_increments_generation() -> TestResult {
    let dir = TempDir::new("discussion-intervention-activation")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "intervention-activation")?;
    store.finish_fenced_run(
        &record.run_fence(),
        DiscussionStatus::Partial,
        None,
        None,
        false,
        1_700_000_000_001,
    )?;
    let queued = store.submit_intervention(
        "intervention-activation",
        "next-run-question",
        "add a counterexample",
        |_, _, _, _| Vec::new(),
        1_700_000_000_002,
    )?;
    let InterventionCommitOutcome::ActivationRequired {
        record: waiting,
        resume_index,
    } = queued
    else {
        return Err("terminal intervention activated without a reservation".into());
    };
    assert_eq!(waiting.response.status, DiscussionStatus::Partial);
    assert_eq!(resume_index, 0);

    let activated = store.activate_intervention_followup(
        "intervention-activation",
        waiting.response.revision,
        |round, _new_max, start, _| {
            vec![DiscussionStepWire {
                step_index: start,
                round,
                role: DiscussionParticipantRole::A,
                opening: false,
                blind_parallel: false,
                convergence_gate: false,
                is_steering: false,
                short_label: "후속".to_owned(),
                title: "후속 질문 검토".to_owned(),
                instruction: "검토하라".to_owned(),
                status: DiscussionStepStatus::Pending,
            }]
        },
        1_700_000_000_003,
    )?;
    let RunActivationOutcome::Activated {
        record: running,
        fence,
        resume_index,
    } = activated
    else {
        return Err("reserved intervention did not activate".into());
    };
    assert_eq!(running.response.status, DiscussionStatus::Running);
    assert_eq!(running.run_generation, record.run_generation + 1);
    assert_eq!(fence.generation, running.run_generation);
    assert_eq!(resume_index, 0);
    assert_eq!(running.response.turns.len(), 1);
    assert_eq!(running.response.turns[0].role, DiscussionRole::Human);
    Ok(())
}

#[test]
fn fenced_stale_generation_cannot_change_progress() -> TestResult {
    let dir = TempDir::new("discussion-stale-generation")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "stale")?;
    let old_fence = record.run_fence();
    let ended = store.finish_fenced_run(
        &old_fence,
        DiscussionStatus::Partial,
        None,
        None,
        false,
        1_700_000_000_001,
    )?;
    assert!(ended.is_some());
    let ResumeSessionOutcome::Activated {
        record: resumed, ..
    } = store.prepare_resume_latest("stale", None, |_, _, _, _| Vec::new(), 1_700_000_000_002)?
    else {
        return Err("resume failed".into());
    };
    let stale =
        store.mark_step_running(&old_fence, &record.step_ids[0], None, 1_700_000_000_003)?;
    assert!(matches!(stale, AttemptMutationOutcome::StaleFence));
    let latest = store.get_session("stale")?.ok_or("missing session")?;
    assert_eq!(latest.run_generation, resumed.run_generation);
    Ok(())
}

#[test]
fn attempt_receipt_cannot_mutate_a_row_from_an_older_generation() -> TestResult {
    let dir = TempDir::new("discussion-stale-attempt-receipt")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "stale-attempt-receipt")?;
    let attempt = AttemptIdentity {
        step_id: record.step_ids[0].clone(),
        run_id: "reused-run-id".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    assert!(matches!(
        store.register_attempt(&record.run_fence(), &attempt, None, 1_700_000_000_001)?,
        AttemptMutationOutcome::Applied(_)
    ));

    let conn = Connection::open(dir.path().join(DB_FILENAME))?;
    let changed = conn.execute(
        "UPDATE discussion_sessions SET run_generation = run_generation + 1 WHERE session_id = ?1 AND status = 'running'",
        params!["stale-attempt-receipt"],
    )?;
    assert_eq!(changed, 1);
    drop(conn);

    let current_fence = RunFence {
        session_id: record.response.session_id,
        generation: record.run_generation + 1,
    };
    assert!(matches!(
        store.record_attempt_receipt(
            &current_fence,
            &attempt,
            AttemptReceipt::Reaped,
            1_700_000_000_002,
        )?,
        AttemptMutationOutcome::InvalidState
    ));

    let conn = Connection::open(dir.path().join(DB_FILENAME))?;
    let state: String = conn.query_row(
        "SELECT state FROM discussion_step_attempts WHERE session_id = ?1 AND step_id = ?2 AND run_id = ?3",
        params!["stale-attempt-receipt", attempt.step_id.0, attempt.run_id],
        |row| row.get(0),
    )?;
    assert_eq!(state, "registered");
    Ok(())
}

#[test]
fn recovered_attempt_requires_exact_reaped_receipt_before_resume() -> TestResult {
    let dir = TempDir::new("discussion-attempt-receipt")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "receipt")?;
    let attempt = AttemptIdentity {
        step_id: record.step_ids[0].clone(),
        run_id: "uncertain-run".to_owned(),
        runner_instance_id: "runner-instance-1".to_owned(),
    };
    store.register_attempt(&record.run_fence(), &attempt, None, 1_700_000_000_001)?;
    store.finish_fenced_run(
        &record.run_fence(),
        DiscussionStatus::Unavailable,
        None,
        None,
        false,
        1_700_000_000_002,
    )?;
    assert!(matches!(
        store.prepare_resume_latest("receipt", None, |_, _, _, _| Vec::new(), 1_700_000_000_003)?,
        ResumeSessionOutcome::UnresolvedAttempt
    ));
    assert!(matches!(
        store.record_recovered_attempt_receipt(
            "receipt",
            &AttemptIdentity {
                run_id: "wrong-run".to_owned(),
                ..attempt.clone()
            },
            AttemptReceipt::Reaped,
            1_700_000_000_004,
        )?,
        AttemptMutationOutcome::UnresolvedAttempt
    ));
    assert!(matches!(
        store.record_recovered_attempt_receipt(
            "receipt",
            &attempt,
            AttemptReceipt::Reaped,
            1_700_000_000_005,
        )?,
        AttemptMutationOutcome::Applied(_)
    ));
    assert!(matches!(
        store.prepare_resume_latest("receipt", None, |_, _, _, _| Vec::new(), 1_700_000_000_006)?,
        ResumeSessionOutcome::Activated {
            resume_index: 0,
            ..
        }
    ));
    Ok(())
}

#[test]
fn confirmed_turn_identity_rejects_a_second_ai_turn_for_the_step() -> TestResult {
    let dir = TempDir::new("discussion-turn-unique")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "unique")?;
    let conn = Connection::open(dir.path().join(DB_FILENAME))?;
    conn.execute(
        "INSERT INTO discussion_turns (
            session_id, turn_seq, role, model, text, job_id, round_index, step_label,
            is_steering, events_json, created_at_ms, step_id
        ) VALUES ('unique', 1, 'a', 'model-a', 'first', 'run-a', 1, 'A 의견', 0, '[]', 1, ?1)",
        params![record.step_ids[0].0],
    )?;
    let duplicate = conn.execute(
        "INSERT INTO discussion_turns (
            session_id, turn_seq, role, model, text, job_id, round_index, step_label,
            is_steering, events_json, created_at_ms, step_id
        ) VALUES ('unique', 2, 'a', 'model-a', 'second', 'run-b', 1, 'A 의견', 0, '[]', 2, ?1)",
        params![record.step_ids[0].0],
    );
    assert!(duplicate.is_err());
    Ok(())
}

#[test]
fn reindexing_keeps_existing_step_ids_and_gives_inserted_step_a_new_id() -> TestResult {
    let dir = TempDir::new("discussion-step-reindex")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "reindex")?;
    let fence = record.run_fence();
    store
        .finish_fenced_run(
            &fence,
            DiscussionStatus::Partial,
            None,
            None,
            false,
            1_700_000_000_001,
        )?
        .ok_or("run did not finish")?;
    let current = store.get_session("reindex")?.ok_or("missing session")?;
    let inserted = DiscussionStepWire {
        step_index: 0,
        round: 2,
        role: DiscussionParticipantRole::Moderator,
        opening: false,
        blind_parallel: false,
        convergence_gate: false,
        is_steering: true,
        short_label: "steering".to_owned(),
        title: "Steering".to_owned(),
        instruction: "Apply the new direction".to_owned(),
        status: DiscussionStepStatus::Pending,
    };
    let mut reindexed = vec![inserted.clone()];
    reindexed.extend(current.response.steps.iter().cloned().enumerate().map(
        |(index, mut step)| {
            step.step_index = index + 1;
            step
        },
    ));
    let update = ProgressUpdateParams {
        session_id: "reindex",
        status: DiscussionStatus::Partial,
        round_counter: current.response.round_counter,
        max_rounds: current.response.max_rounds,
        steps: &reindexed,
        active_step: None,
        unavailable_message: None,
        quota_exhausted_role: None,
        stopped_by_user: false,
        step_started_at_ms: None,
        now_ms: 1_700_000_000_002,
    };
    store
        .update_progress(&update)?
        .ok_or("progress update failed")?;
    let updated = store
        .get_session("reindex")?
        .ok_or("missing updated session")?;
    assert_eq!(updated.step_ids[1..], record.step_ids[..]);
    assert_ne!(updated.step_ids[0], record.step_ids[0]);
    Ok(())
}

#[test]
fn fork_uses_copied_turn_step_identity_to_restore_only_confirmed_steps() -> TestResult {
    let dir = TempDir::new("discussion-fork-identity")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let parent = create_session(&mut store, "fork-parent")?;
    let fence = parent.run_fence();
    let attempt = AttemptIdentity {
        step_id: parent.step_ids[1].clone(),
        run_id: "run-b".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    store.register_attempt(&fence, &attempt, None, 1_700_000_000_001)?;
    let turn = NewTurnRecord {
        role: DiscussionRole::B,
        model: "model-b",
        text: "confirmed B only",
        reasoning_summary: None,
        job_id: "run-b",
        round_index: 1,
        step_label: Some("B 의견"),
        is_steering: false,
        events: &[],
        latency_ms: Some(1),
        created_at_ms: 1_700_000_000_002,
    };
    store.commit_step_attempts(
        &fence,
        &[FencedTurnCommit {
            attempt: &attempt,
            turn,
        }],
        1_700_000_000_002,
    )?;
    store.finish_fenced_run(
        &fence,
        DiscussionStatus::Partial,
        None,
        None,
        false,
        1_700_000_000_003,
    )?;
    let parent = store.get_session("fork-parent")?.ok_or("missing parent")?;
    let child = store.create_fork_session(&ForkSessionRecord {
        session_id: "fork-child",
        request_id: "fork-request",
        title: "Branch",
        goal: &parent.response.goal,
        preset_id: &parent.response.preset_id,
        harness_version: &parent.response.harness_version,
        status: DiscussionStatus::Partial,
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &parent.response.models,
        attached_skills: &parent.response.attached_skills,
        skill_instructions: &parent.skill_instructions,
        personas: &parent.response.personas,
        parent_session_id: "fork-parent",
        forked_from_turn_seq: parent.response.turns[0].turn_seq,
        branch_label: "B only",
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 2,
        round1_mode: None,
        steps: &[],
        copied_turns: &parent.response.turns,
        compactions: &[],
        now_ms: 1_700_000_000_004,
    })?;
    assert_eq!(child.response.steps.len(), 2);
    assert_eq!(
        child.response.steps[0].status,
        DiscussionStepStatus::Pending
    );
    assert_eq!(
        child.response.steps[1].status,
        DiscussionStepStatus::Completed
    );
    assert_eq!(child.step_ids, parent.step_ids);
    assert_eq!(child.turn_step_ids, [Some(parent.step_ids[1].clone())]);
    assert_eq!(child.response.status, DiscussionStatus::Partial);
    Ok(())
}

fn fork_skill(
    id: &str,
    participant_id: Option<&str>,
    content: &str,
) -> DiscussionSkillInstructionWire {
    DiscussionSkillInstructionWire {
        id: id.to_owned(),
        name: id.to_owned(),
        content: content.to_owned(),
        participant_id: participant_id.map(str::to_owned),
    }
}

fn frozen_fork_parent(
    store: &mut DiscussionStore,
    skills: &[DiscussionSkillInstructionWire],
) -> TestResult<StoredDiscussionRecord> {
    frozen_fork_parent_with_prompt(store, skills, "inquiry")
}

#[allow(clippy::too_many_lines)]
fn frozen_fork_parent_with_prompt(
    store: &mut DiscussionStore,
    skills: &[DiscussionSkillInstructionWire],
    prompt_id: &str,
) -> TestResult<StoredDiscussionRecord> {
    let mut fixture_steps = steps();
    let mut draft_step = fixture_steps[0].clone();
    draft_step.step_index = 2;
    draft_step.role = DiscussionParticipantRole::Moderator;
    draft_step.short_label = "Draft".to_owned();
    fixture_steps.push(draft_step);
    let parent = store.create_session(&NewSessionRecord {
        session_id: "frozen-parent",
        request_id: "frozen-request",
        title: "Frozen fork",
        goal: "Preserve the selected boundary",
        preset_id: "standard-debate",
        harness_version: "test",
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &models(),
        attached_skills: &[],
        skill_instructions: skills,
        image_paths: &[],
        personas: &DiscussionAppliedPersonasWire::default(),
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 2,
        round1_mode: None,
        steps: &fixture_steps,
        now_ms: 100,
    })?;
    let prompt = store.resolve_moderator_prompt_snapshot(prompt_id)?;
    let mut participants = participants_from_legacy_models(&models(), None, 100);
    let moderator = participants.last_mut().ok_or("missing moderator")?;
    moderator.moderator_system_prompt_id = Some(prompt.id.clone());
    moderator.moderator_system_prompt_snapshot = Some(prompt.clone());
    let mut spec = DiscussionSpecWire {
        spec_revision: 1,
        legacy_triad_upgraded: false,
        protocol_id: prompt.id.clone(),
        moderator_system_prompt: Some(prompt),
        participants,
        reference_scope: None,
        max_concurrency: 3,
        context_preset: super::super::wire::DiscussionContextPreset::Standard,
        frozen_at_ms: 100,
        spec_sha256: String::new(),
    };
    spec.spec_sha256 = compute_spec_sha256(&spec);
    let attrs: Vec<_> = ["seat-1", "seat-2", "moderator"]
        .into_iter()
        .enumerate()
        .map(
            |(step_index, participant_id)| DiscussionStepAttributionWire {
                step_index,
                step_id: parent.step_ids[step_index].0.clone(),
                participant_id: participant_id.to_owned(),
                phase_id: format!("phase-{step_index}"),
                phase_kind: DiscussionPhaseKind::Phase35ResolutionDraft,
                required: true,
                parallel_group: None,
                baseline_id: None,
                assigned_issue_ids: Vec::new(),
            },
        )
        .collect();
    // B finishes before A; the moderator then publishes the selected draft.
    let mut turn_attrs = Vec::new();
    for (turn_seq, step_index) in [(1, 1), (2, 2), (3, 0)] {
        let attempt = AttemptIdentity {
            step_id: parent.step_ids[step_index].clone(),
            run_id: format!("run-{step_index}"),
            runner_instance_id: "runner".to_owned(),
        };
        store.register_attempt(
            &parent.run_fence(),
            &attempt,
            None,
            100 + i64::from(turn_seq),
        )?;
        store.commit_step_attempts(
            &parent.run_fence(),
            &[FencedTurnCommit {
                attempt: &attempt,
                turn: NewTurnRecord {
                    role: fixture_steps[step_index].role.into(),
                    model: "fixture-model",
                    text: "Original attributed text",
                    reasoning_summary: None,
                    job_id: &attempt.run_id,
                    round_index: 1,
                    step_label: Some(&fixture_steps[step_index].short_label),
                    is_steering: false,
                    events: &[],
                    latency_ms: None,
                    created_at_ms: 100 + i64::from(turn_seq),
                },
            }],
            100 + i64::from(turn_seq),
        )?;
        turn_attrs.push(DiscussionTurnAttributionWire {
            turn_seq,
            participant_id: attrs[step_index].participant_id.clone(),
            step_id: Some(attempt.step_id.0),
            phase_id: Some(attrs[step_index].phase_id.clone()),
            baseline_id: None,
            legacy_triad: false,
            envelope_valid: true,
            prose_text: None,
            format_repaired: false,
        });
    }
    let draft = DiscussionResolutionDraftWire {
        issue_id: "issue-1".to_owned(),
        revision: 1,
        statement: "Frozen draft".to_owned(),
        conditions: vec!["Keep dissent".to_owned()],
        cited_turns: vec![1],
        unresolved_points: Vec::new(),
        published_turn_seq: 2,
        published_at_ms: 102,
    };
    let mut future_draft = draft.clone();
    future_draft.revision = 2;
    future_draft.published_turn_seq = 3;
    store.set_initial_multi_party_state(
        "frozen-parent",
        &MultiPartyStatePatch {
            spec: Some(spec),
            step_attributions: Some(attrs),
            turn_attributions: Some(turn_attrs),
            resolution_drafts: Some(vec![draft, future_draft]),
            ..MultiPartyStatePatch::default()
        },
        104,
    )?;
    Ok(store
        .finish_fenced_run(
            &parent.run_fence(),
            DiscussionStatus::Partial,
            None,
            None,
            false,
            105,
        )?
        .ok_or("parent did not finish")?)
}

fn frozen_fork<'a>(parent: &'a StoredDiscussionRecord, child: &'a str) -> ForkSessionRecord<'a> {
    ForkSessionRecord {
        session_id: child,
        request_id: "fork-request",
        title: "Frozen child",
        goal: &parent.response.goal,
        preset_id: &parent.response.preset_id,
        harness_version: &parent.response.harness_version,
        status: DiscussionStatus::Partial,
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &parent.response.models,
        attached_skills: &parent.response.attached_skills,
        skill_instructions: &parent.skill_instructions,
        personas: &parent.response.personas,
        parent_session_id: &parent.response.session_id,
        forked_from_turn_seq: 2,
        branch_label: "Frozen branch",
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 2,
        round1_mode: None,
        steps: &parent.response.steps,
        copied_turns: &parent.response.turns[..2],
        compactions: &[],
        now_ms: 110,
    }
}

fn frozen_fork_request() -> TestResult<super::super::wire::ForkDiscussionRequest> {
    Ok(serde_json::from_value(serde_json::json!({
        "upToTurnSeq": 2, "branchLabel": "Frozen branch"
    }))?)
}

#[test]
fn fork_atomically_inherits_and_replaces_frozen_seat_bodies_without_roster_override() -> TestResult
{
    let dir = TempDir::new("discussion-fork-frozen")?;
    let mut store = DiscussionStore::open(dir.path(), 100)?;
    let skills = vec![
        fork_skill("shared", None, " common frozen body "),
        fork_skill("same-id", Some("seat-1"), "A frozen body"),
        fork_skill("same-id", Some("seat-2"), "B frozen body"),
    ];
    let parent = frozen_fork_parent(&mut store, &skills)?;
    let inherited = store.create_fork_session(&frozen_fork(&parent, "inherited"))?;
    assert_eq!(inherited.response.spec, parent.response.spec);
    assert_eq!(inherited.skill_instructions, skills);
    assert_eq!(
        inherited.response.turn_attributions,
        parent.response.turn_attributions[..2]
    );
    assert_eq!(
        inherited.response.resolution_drafts,
        parent.response.resolution_drafts[..1]
    );
    assert_eq!(
        inherited.response.steps[0].status,
        DiscussionStepStatus::Pending
    );
    assert_eq!(
        inherited.response.step_attributions,
        parent.response.step_attributions
    );
    let mut request = frozen_fork_request()?;
    request.moderator_system_prompt_id = Some("comparison".to_owned());
    request.reference_scope = Some(super::super::wire::DiscussionReferenceScopeWire {
        attached_documents: vec!["new-reference".to_owned()],
        read_only: true,
        ..super::super::wire::DiscussionReferenceScopeWire::default()
    });
    request.skill_instructions = vec![fork_skill("same-id", Some("seat-2"), "new B body")];
    let replaced =
        store.create_fork_session_with_request(&frozen_fork(&parent, "replaced"), &request)?;
    let spec = replaced
        .response
        .spec
        .as_ref()
        .ok_or("missing frozen spec")?;
    assert_eq!(spec.reference_scope, request.reference_scope);
    assert_eq!(
        spec.moderator_system_prompt.as_ref().map(|p| p.id.as_str()),
        Some("comparison")
    );
    assert_eq!(
        spec.moderator()
            .and_then(|p| p.moderator_system_prompt_snapshot.as_ref()),
        spec.moderator_system_prompt.as_ref()
    );
    assert_eq!(spec.spec_sha256, compute_spec_sha256(spec));
    assert_eq!(replaced.skill_instructions[..2], skills[..2]);
    assert_eq!(replaced.skill_instructions[2].content, "new B body");
    drop(store);
    let reopened = DiscussionStore::open(dir.path(), 111)?
        .get_session("replaced")?
        .ok_or("lost child")?;
    assert_eq!(reopened.response.spec, replaced.response.spec);
    assert_eq!(reopened.skill_instructions, replaced.skill_instructions);
    assert_eq!(
        reopened.response.turn_attributions,
        replaced.response.turn_attributions
    );
    assert_eq!(
        reopened.response.resolution_drafts,
        replaced.response.resolution_drafts
    );
    Ok(())
}

#[test]
fn fork_rejects_effective_skill_limit_overflow_without_saving_a_child() -> TestResult {
    for (label, skills, replacement) in [
        (
            "count",
            (0..32)
                .map(|i| fork_skill(&format!("skill-{i}"), None, "body"))
                .collect(),
            fork_skill("extra", None, "body"),
        ),
        (
            "total",
            (0..2)
                .map(|i| fork_skill(&format!("skill-{i}"), None, &"가".repeat(12_000)))
                .collect(),
            fork_skill("extra", None, "x"),
        ),
        (
            "single",
            vec![fork_skill("skill", None, "body")],
            fork_skill("skill", None, &"가".repeat(16_001)),
        ),
    ] {
        let dir = TempDir::new(label)?;
        let mut store = DiscussionStore::open(dir.path(), 100)?;
        let parent = frozen_fork_parent(&mut store, &skills)?;
        // Exact limits are accepted and never silently truncated.
        let inherited = store.create_fork_session(&frozen_fork(&parent, "exact-limit"))?;
        assert_eq!(inherited.skill_instructions, skills);
        let mut request = frozen_fork_request()?;
        request.skill_instructions = vec![replacement];
        assert!(
            store
                .create_fork_session_with_request(&frozen_fork(&parent, "rejected"), &request)
                .is_err(),
            "accepted {label} overflow"
        );
        assert!(store.get_session("rejected")?.is_none());
        assert_eq!(
            store
                .get_session("frozen-parent")?
                .ok_or("lost parent")?
                .skill_instructions,
            skills
        );
    }
    Ok(())
}

#[test]
fn fork_rolls_back_turns_identities_and_session_when_initial_state_write_fails() -> TestResult {
    let dir = TempDir::new("discussion-fork-rollback")?;
    let mut store = DiscussionStore::open(dir.path(), 100)?;
    let parent = frozen_fork_parent(&mut store, &[])?;
    store.conn.execute_batch("CREATE TRIGGER reject_fork_initial_state BEFORE UPDATE OF spec_json ON discussion_sessions WHEN NEW.session_id = 'rejected' BEGIN SELECT RAISE(ABORT, 'initial state rejected'); END;")?;
    let mut fork = frozen_fork(&parent, "rejected");
    fork.status = DiscussionStatus::Running;
    assert!(
        store
            .create_fork_session_with_request(&fork, &frozen_fork_request()?)
            .is_err()
    );
    drop(store);
    let store = DiscussionStore::open(dir.path(), 111)?;
    assert!(store.get_session("rejected")?.is_none());
    for (table, sql) in [
        (
            "discussion_turns",
            "SELECT COUNT(*) FROM discussion_turns WHERE session_id = 'rejected'",
        ),
        (
            "discussion_step_identities",
            "SELECT COUNT(*) FROM discussion_step_identities WHERE session_id = 'rejected'",
        ),
        (
            "discussion_step_attempts",
            "SELECT COUNT(*) FROM discussion_step_attempts WHERE session_id = 'rejected'",
        ),
    ] {
        let count: i64 = store.conn.query_row(sql, [], |r| r.get(0))?;
        assert_eq!(count, 0, "orphaned {table}");
    }
    assert_eq!(
        store
            .get_session("frozen-parent")?
            .ok_or("lost parent")?
            .response
            .spec,
        parent.response.spec
    );
    Ok(())
}

#[test]
fn fork_roster_replacement_preserves_original_attribution_and_rejects_unknown_skill_seats()
-> TestResult {
    let dir = TempDir::new("discussion-fork-roster")?;
    let mut store = DiscussionStore::open(dir.path(), 100)?;
    let parent = frozen_fork_parent(
        &mut store,
        &[
            fork_skill("same-id", Some("seat-1"), "A body"),
            fork_skill("same-id", Some("seat-2"), "B body"),
        ],
    )?;
    let mut request = frozen_fork_request()?;
    let mut roster = parent
        .response
        .spec
        .as_ref()
        .ok_or("missing spec")?
        .participants
        .clone();
    roster[1].participant_id = "seat-3".to_owned();
    request.participants = Some(roster);
    request.skill_instructions = vec![fork_skill("same-id", Some("seat-3"), "C body")];
    let child =
        store.create_fork_session_with_request(&frozen_fork(&parent, "new-roster"), &request)?;
    assert_eq!(
        child.skill_instructions,
        [
            parent.skill_instructions[0].clone(),
            request.skill_instructions[0].clone()
        ]
    );
    assert_eq!(child.response.turn_attributions[0].participant_id, "seat-2");
    assert!(
        child
            .response
            .spec
            .as_ref()
            .ok_or("lost spec")?
            .participant("seat-2")
            .is_none()
    );
    request.skill_instructions[0].participant_id = Some("unknown-seat".to_owned());
    assert!(
        store
            .create_fork_session_with_request(&frozen_fork(&parent, "unknown"), &request)
            .is_err()
    );
    assert!(store.get_session("unknown")?.is_none());
    let mut wrong_workspace = frozen_fork(&parent, "wrong-workspace");
    wrong_workspace.workspace_id = Some("foreign-workspace");
    assert!(store.create_fork_session(&wrong_workspace).is_err());
    assert!(store.get_session("wrong-workspace")?.is_none());
    Ok(())
}

#[test]
fn fork_before_a_paused_model_swap_uses_the_selected_turn_model_history() -> TestResult {
    let dir = TempDir::new("discussion-fork-model-history")?;
    let mut store = DiscussionStore::open(dir.path(), 100)?;
    frozen_fork_parent(&mut store, &[])?;
    let parent = store
        .apply_paused_spec_updates(
            "frozen-parent",
            &[ParticipantModelSwapWire {
                participant_id: "seat-1".to_owned(),
                provider: RunnerProvider::Codex,
                model_id: "later-model".to_owned(),
                effect: "high".to_owned(),
                reason: None,
            }],
            None,
            106,
        )?
        .ok_or("swap failed")?;
    assert_eq!(
        parent
            .response
            .spec
            .as_ref()
            .ok_or("lost spec")?
            .participants[0]
            .model_id,
        "later-model"
    );
    let child = store.create_fork_session(&frozen_fork(&parent, "before-swap"))?;
    let spec = child.response.spec.as_ref().ok_or("missing child spec")?;
    assert_eq!(spec.participants[0].model_id, "model-a");
    assert_eq!(spec.participants[0].model_history.len(), 1);
    assert_eq!(child.response.models.a.model_id, "model-a");
    assert_eq!(spec.spec_sha256, compute_spec_sha256(spec));
    assert_eq!(
        store
            .get_session("frozen-parent")?
            .ok_or("lost parent")?
            .response
            .spec,
        parent.response.spec
    );
    Ok(())
}

#[test]
fn fork_keeps_a_frozen_custom_protocol_when_the_catalog_changes() -> TestResult {
    let dir = TempDir::new("discussion-fork-catalog")?;
    let mut store = DiscussionStore::open(dir.path(), 100)?;
    let mut prompt = UpsertModeratorSystemPromptRequest {
        prompt_id: Some("custom-frozen".to_owned()),
        display_name: "Custom protocol".to_owned(),
        description: String::new(),
        protocol_kind: Some("custom".to_owned()),
        instructions: "Original frozen protocol".to_owned(),
    };
    store.upsert_moderator_prompt(&prompt, 99)?;
    let snapshot = store.resolve_moderator_prompt_snapshot("custom-frozen")?;
    let parent = frozen_fork_parent_with_prompt(&mut store, &[], "custom-frozen")?;
    prompt.instructions = "Later catalog protocol".to_owned();
    store.upsert_moderator_prompt(&prompt, 106)?;
    let mut request = frozen_fork_request()?;
    request.participants = Some(
        parent
            .response
            .spec
            .as_ref()
            .ok_or("missing spec")?
            .participants
            .clone(),
    );
    let inherited =
        store.create_fork_session_with_request(&frozen_fork(&parent, "frozen-custom"), &request)?;
    assert_eq!(
        inherited
            .response
            .spec
            .as_ref()
            .ok_or("missing spec")?
            .moderator_system_prompt,
        Some(snapshot)
    );
    request.moderator_system_prompt_id = Some("custom-frozen".to_owned());
    let replaced = store
        .create_fork_session_with_request(&frozen_fork(&parent, "updated-custom"), &request)?;
    assert_eq!(
        replaced
            .response
            .spec
            .as_ref()
            .and_then(|s| s.moderator_system_prompt.as_ref())
            .map(|s| s.content.as_str()),
        Some("Later catalog protocol")
    );
    Ok(())
}

fn configure_multi_party_running(
    store: &mut DiscussionStore,
    record: &StoredDiscussionRecord,
    now_ms: i64,
) -> TestResult<DiscussionBudgetStateWire> {
    let prompt = store.resolve_moderator_prompt_snapshot("inquiry")?;
    let mut participants = participants_from_legacy_models(&models(), None, now_ms);
    let moderator = participants.last_mut().ok_or("missing moderator")?;
    moderator.moderator_system_prompt_id = Some(prompt.id.clone());
    moderator.moderator_system_prompt_snapshot = Some(prompt.clone());
    let mut spec = DiscussionSpecWire {
        spec_revision: 1,
        legacy_triad_upgraded: false,
        protocol_id: prompt.id.clone(),
        moderator_system_prompt: Some(prompt),
        participants,
        reference_scope: None,
        max_concurrency: 3,
        context_preset: super::super::wire::DiscussionContextPreset::Standard,
        frozen_at_ms: now_ms,
        spec_sha256: String::new(),
    };
    spec.spec_sha256 = compute_spec_sha256(&spec);
    let step_attributions = ["seat-1", "seat-2"]
        .into_iter()
        .enumerate()
        .map(
            |(step_index, participant_id)| DiscussionStepAttributionWire {
                step_index,
                step_id: record.step_ids[step_index].0.clone(),
                participant_id: participant_id.to_owned(),
                phase_id: format!("phase-{step_index}"),
                phase_kind: DiscussionPhaseKind::Phase1Opening,
                required: true,
                parallel_group: None,
                baseline_id: None,
                assigned_issue_ids: Vec::new(),
            },
        )
        .collect();
    let budget =
        DiscussionBudgetStateWire::for_roster(2, 1, None).map_err(|err| format!("{err:?}"))?;
    store.set_initial_multi_party_state(
        &record.response.session_id,
        &MultiPartyStatePatch {
            spec: Some(spec),
            budget: Some(budget.clone()),
            step_attributions: Some(step_attributions),
            ..MultiPartyStatePatch::default()
        },
        now_ms,
    )?;
    Ok(budget)
}

#[test]
fn multi_party_review_barrier_consumes_current_input_and_closes_admission_atomically() -> TestResult
{
    let dir = TempDir::new("discussion-intervention-review-barrier")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "intervention-review-barrier")?;
    configure_multi_party_running(&mut store, &record, 1_700_000_000_001)?;
    let fence = record.run_fence();
    let request = |store: &mut DiscussionStore, request_id: &str| {
        store.submit_intervention_v2(
            "intervention-review-barrier",
            request_id,
            "review the counterexample",
            DiscussionInterventionKind::General,
            DiscussionPremiseOverrideMode::AfterCurrentPhase,
            &[],
            |_, _, _, _| Vec::new(),
            1_700_000_000_002,
        )
    };
    assert!(matches!(
        request(&mut store, "before-review-barrier")?,
        InterventionCommitOutcome::QueuedInCurrentEpoch { .. }
    ));
    assert!(matches!(
        store.consume_interventions_fenced(&fence, 1, "직접 개입", true, 1_700_000_000_003)?,
        Some(AttemptMutationOutcome::Applied(_))
    ));
    assert!(matches!(
        request(&mut store, "after-review-barrier")?,
        InterventionCommitOutcome::InvalidState
    ));
    assert!(matches!(
        request(&mut store, "before-review-barrier")?,
        InterventionCommitOutcome::IdempotentReplay { .. }
    ));
    let (unconsumed, total): (i64, i64) = store.conn.query_row(
        "SELECT SUM(CASE WHEN consumed_at_ms IS NULL THEN 1 ELSE 0 END), COUNT(*) FROM discussion_interventions WHERE session_id = ?1",
        params!["intervention-review-barrier"],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!((unconsumed, total), (0, 1));
    Ok(())
}

fn assistant_receipt_fixture(
    receipt_id: &str,
    step_id: &str,
    status: DiscussionAssistantRunStatus,
    reason_code: Option<&str>,
    budget_settled: bool,
    updated_at_ms: i64,
) -> DiscussionAssistantReceiptWire {
    DiscussionAssistantReceiptWire {
        receipt_id: receipt_id.to_owned(),
        participant_id: "seat-1".to_owned(),
        phase_id: "phase-0".to_owned(),
        step_id: step_id.to_owned(),
        assistant_index: 0,
        assistant_total: 1,
        provider: RunnerProvider::Codex,
        model_id: "model-a".to_owned(),
        status,
        reason_code: reason_code.map(str::to_owned),
        input_sha256: "input-hash".to_owned(),
        budget_settled,
        latency_ms: None,
        updated_at_ms,
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn reconcile_orphan_run_fences_stale_settles_artifacts_and_is_idempotent() -> TestResult {
    let dir = TempDir::new("discussion-reconcile-orphan")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let initial = create_session(&mut store, "orphan-unavailable")?;
    let stale_fence = initial.run_fence();
    store
        .finish_fenced_run(
            &stale_fence,
            DiscussionStatus::Unavailable,
            None,
            None,
            false,
            1_700_000_000_001,
        )?
        .ok_or("initial finish failed")?;
    let ResumeSessionOutcome::Activated {
        record: resumed,
        fence: live_fence,
        ..
    } = store.prepare_resume_latest(
        "orphan-unavailable",
        None,
        |_, _, _, _| Vec::new(),
        1_700_000_000_002,
    )?
    else {
        return Err("resume did not activate".into());
    };
    configure_multi_party_running(&mut store, &resumed, 1_700_000_000_003)?;

    let attempt = AttemptIdentity {
        step_id: resumed.step_ids[0].clone(),
        run_id: "orphan-run-a".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    assert!(matches!(
        store.register_attempt(&live_fence, &attempt, None, 1_700_000_000_004)?,
        AttemptMutationOutcome::Applied(_)
    ));
    let reserved = store.reserve_assistant_call_fenced(
        &live_fence,
        0,
        &AssistantAttemptReservationParams {
            reservation_id: "res-orphan-1",
            phase_id: "phase-0",
            participant_id: "seat-1",
            step_id: &attempt.step_id.0,
            assistant_index: 0,
            run_id: "assistant-run-1",
            input_sha256: "input-hash",
        },
        assistant_receipt_fixture(
            "rcpt-running",
            &attempt.step_id.0,
            DiscussionAssistantRunStatus::Running,
            None,
            false,
            1_700_000_000_005,
        ),
        1_700_000_000_005,
    )?;
    assert_eq!(reserved, AssistantReservationOutcome::Reserved);
    assert!(store.record_assistant_skip_fenced(
        &live_fence,
        assistant_receipt_fixture(
            "rcpt-skipped",
            &attempt.step_id.0,
            DiscussionAssistantRunStatus::Skipped,
            Some("not_needed"),
            true,
            1_700_000_000_006,
        ),
        1_700_000_000_006,
    )?);

    let before = store
        .get_session("orphan-unavailable")?
        .ok_or("missing session before reconcile")?;

    // (a) Stale generation fence must return StaleFence without touching session, attempt, or revision.
    assert!(matches!(
        store.reconcile_orphan_run(&stale_fence, 1_700_000_000_010)?,
        AttemptMutationOutcome::StaleFence
    ));
    let after_stale = store
        .get_session("orphan-unavailable")?
        .ok_or("missing session after stale reconcile")?;
    assert_eq!(after_stale.response.status, DiscussionStatus::Running);
    assert_eq!(after_stale.run_generation, before.run_generation);
    assert_eq!(after_stale.response.revision, before.response.revision);
    assert_eq!(
        after_stale.response.updated_at_ms,
        before.response.updated_at_ms
    );
    assert_eq!(after_stale.response.steps, before.response.steps);
    assert_eq!(
        after_stale.response.assistant_receipts,
        before.response.assistant_receipts
    );
    let step_row_after_stale: (String, i64) = store.conn.query_row(
        "SELECT state, updated_at_ms FROM discussion_step_attempts WHERE session_id = ?1 AND step_id = ?2 AND run_id = ?3",
        params!["orphan-unavailable", attempt.step_id.0, attempt.run_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(
        step_row_after_stale,
        ("registered".to_owned(), 1_700_000_000_004)
    );
    let asst_row_after_stale: (String, i64, i64) = store.conn.query_row(
        "SELECT state, settled, updated_at_ms FROM discussion_assistant_attempts WHERE reservation_id = 'res-orphan-1'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    assert_eq!(
        asst_row_after_stale,
        ("reserved".to_owned(), 0, 1_700_000_000_005)
    );

    // (b) Current fence settles registered -> unknown, status -> Unavailable (no AI turn/draft),
    // advances run_generation and revision by 1, settles assistant attempts, and cleans Running receipts.
    let AttemptMutationOutcome::Applied(reconciled) =
        store.reconcile_orphan_run(&live_fence, 1_700_000_000_020)?
    else {
        return Err("current fence reconcile did not apply".into());
    };
    assert_eq!(reconciled.response.status, DiscussionStatus::Unavailable);
    assert_eq!(reconciled.run_generation, before.run_generation + 1);
    assert_eq!(reconciled.response.revision, before.response.revision + 1);
    let step_row: (String, i64) = store.conn.query_row(
        "SELECT state, updated_at_ms FROM discussion_step_attempts WHERE session_id = ?1 AND step_id = ?2 AND run_id = ?3",
        params!["orphan-unavailable", attempt.step_id.0, attempt.run_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(step_row, ("unknown".to_owned(), 1_700_000_000_020));
    let asst_row: (String, i64, i64) = store.conn.query_row(
        "SELECT state, settled, updated_at_ms FROM discussion_assistant_attempts WHERE reservation_id = 'res-orphan-1'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    assert_eq!(asst_row, ("interrupted".to_owned(), 1, 1_700_000_000_020));
    assert!(
        reconciled
            .response
            .assistant_receipts
            .iter()
            .all(|r| r.status != DiscussionAssistantRunStatus::Running)
    );
    let cleaned_rcpt = reconciled
        .response
        .assistant_receipts
        .iter()
        .find(|r| r.receipt_id == "rcpt-running")
        .ok_or("missing cleaned assistant receipt")?;
    assert_eq!(cleaned_rcpt.status, DiscussionAssistantRunStatus::Failed);
    assert!(cleaned_rcpt.budget_settled);
    assert_eq!(cleaned_rcpt.updated_at_ms, 1_700_000_000_020);
    let skipped_rcpt = reconciled
        .response
        .assistant_receipts
        .iter()
        .find(|r| r.receipt_id == "rcpt-skipped")
        .ok_or("missing skipped assistant receipt")?;
    assert_eq!(skipped_rcpt.status, DiscussionAssistantRunStatus::Skipped);
    assert_eq!(skipped_rcpt.reason_code.as_deref(), Some("not_needed"));

    // (c) Re-invoking with the same fence is idempotent and leaves durable state untouched.
    assert!(matches!(
        store.reconcile_orphan_run(&live_fence, 1_700_000_000_099)?,
        AttemptMutationOutcome::StaleFence
    ));
    let replayed = store
        .get_session("orphan-unavailable")?
        .ok_or("missing session after replay")?;
    assert_eq!(replayed.response.status, reconciled.response.status);
    assert_eq!(replayed.run_generation, reconciled.run_generation);
    assert_eq!(replayed.response.revision, reconciled.response.revision);
    assert_eq!(
        replayed.response.updated_at_ms,
        reconciled.response.updated_at_ms
    );
    assert_eq!(
        replayed.response.assistant_receipts,
        reconciled.response.assistant_receipts
    );
    let step_row_replayed: (String, i64) = store.conn.query_row(
        "SELECT state, updated_at_ms FROM discussion_step_attempts WHERE session_id = ?1 AND step_id = ?2 AND run_id = ?3",
        params!["orphan-unavailable", attempt.step_id.0, attempt.run_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(step_row_replayed, step_row);

    // (b-partial) Draft presence or confirmed AI turn presence each yields Partial (+1 gen, +1 rev).
    let with_draft = create_session(&mut store, "orphan-draft")?;
    let draft_fence = with_draft.run_fence();
    let draft_attempt = AttemptIdentity {
        step_id: with_draft.step_ids[0].clone(),
        run_id: "draft-run".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    store.register_attempt(&draft_fence, &draft_attempt, None, 1_700_000_000_030)?;
    store.persist_attempt_draft(
        &draft_fence,
        &draft_attempt,
        "Streaming partial answer",
        1_700_000_000_031,
    )?;
    let before_draft = store
        .get_session("orphan-draft")?
        .ok_or("missing draft session")?;
    let AttemptMutationOutcome::Applied(reconciled_draft) =
        store.reconcile_orphan_run(&draft_fence, 1_700_000_000_032)?
    else {
        return Err("draft orphan reconcile did not apply".into());
    };
    assert_eq!(reconciled_draft.response.status, DiscussionStatus::Partial);
    assert_eq!(
        reconciled_draft.run_generation,
        before_draft.run_generation + 1
    );
    assert_eq!(
        reconciled_draft.response.revision,
        before_draft.response.revision + 1
    );

    let with_turn = create_session(&mut store, "orphan-ai-turn")?;
    let turn_fence = with_turn.run_fence();
    let turn_attempt_a = AttemptIdentity {
        step_id: with_turn.step_ids[0].clone(),
        run_id: "turn-run-a".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    let orphan_attempt_b = AttemptIdentity {
        step_id: with_turn.step_ids[1].clone(),
        run_id: "turn-run-b".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    store.register_attempt(&turn_fence, &turn_attempt_a, None, 1_700_000_000_040)?;
    store.commit_step_attempts(
        &turn_fence,
        &[FencedTurnCommit {
            attempt: &turn_attempt_a,
            turn: NewTurnRecord {
                role: DiscussionRole::A,
                model: "model-a",
                text: "Confirmed opening turn",
                reasoning_summary: None,
                job_id: "turn-run-a",
                round_index: 1,
                step_label: Some("A 의견"),
                is_steering: false,
                events: &[],
                latency_ms: Some(1),
                created_at_ms: 1_700_000_000_041,
            },
        }],
        1_700_000_000_041,
    )?;
    store.register_attempt(&turn_fence, &orphan_attempt_b, None, 1_700_000_000_042)?;
    let before_turn = store
        .get_session("orphan-ai-turn")?
        .ok_or("missing ai-turn session")?;
    let AttemptMutationOutcome::Applied(reconciled_turn) =
        store.reconcile_orphan_run(&turn_fence, 1_700_000_000_043)?
    else {
        return Err("ai-turn orphan reconcile did not apply".into());
    };
    assert_eq!(reconciled_turn.response.status, DiscussionStatus::Partial);
    assert_eq!(
        reconciled_turn.run_generation,
        before_turn.run_generation + 1
    );
    assert_eq!(
        reconciled_turn.response.revision,
        before_turn.response.revision + 1
    );
    assert_eq!(
        store.list_unknown_attempts("orphan-ai-turn")?,
        vec![orphan_attempt_b]
    );
    Ok(())
}

#[test]
fn complete_multi_party_without_epoch_fenced_settles_registered_attempts_to_unknown() -> TestResult
{
    let dir = TempDir::new("discussion-mp-complete-settles")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "mp-complete")?;
    let fence = record.run_fence();
    let budget = configure_multi_party_running(&mut store, &record, 1_700_000_000_001)?;

    let completed_attempt = AttemptIdentity {
        step_id: record.step_ids[0].clone(),
        run_id: "mp-run-a".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    store.register_attempt(&fence, &completed_attempt, None, 1_700_000_000_002)?;
    store.commit_step_attempts(
        &fence,
        &[FencedTurnCommit {
            attempt: &completed_attempt,
            turn: NewTurnRecord {
                role: DiscussionRole::A,
                model: "model-a",
                text: "Confirmed multi-party turn",
                reasoning_summary: None,
                job_id: "mp-run-a",
                round_index: 1,
                step_label: Some("A 의견"),
                is_steering: false,
                events: &[],
                latency_ms: Some(1),
                created_at_ms: 1_700_000_000_003,
            },
        }],
        1_700_000_000_003,
    )?;

    let lingering_registered = AttemptIdentity {
        step_id: record.step_ids[1].clone(),
        run_id: "mp-run-b".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    assert!(matches!(
        store.register_attempt(&fence, &lingering_registered, None, 1_700_000_000_004)?,
        AttemptMutationOutcome::Applied(_)
    ));

    let AttemptMutationOutcome::Applied(completed) =
        store.complete_multi_party_without_epoch_fenced(&fence, &budget, 1_700_000_000_005)?
    else {
        return Err("complete_multi_party_without_epoch_fenced did not apply".into());
    };
    assert_eq!(completed.response.status, DiscussionStatus::Completed);

    let registered_count: i64 = store.conn.query_row(
        "SELECT COUNT(*) FROM discussion_step_attempts WHERE session_id = 'mp-complete' AND state = 'registered'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(registered_count, 0);

    let settled_state: String = store.conn.query_row(
        "SELECT state FROM discussion_step_attempts WHERE session_id = 'mp-complete' AND step_id = ?1 AND run_id = ?2",
        params![lingering_registered.step_id.0, lingering_registered.run_id],
        |row| row.get(0),
    )?;
    assert_eq!(settled_state, "unknown");
    assert_eq!(
        store.list_unknown_attempts("mp-complete")?,
        vec![lingering_registered]
    );
    Ok(())
}

#[test]
fn record_recovered_attempt_receipt_reaps_completed_session_and_rejects_running() -> TestResult {
    let dir = TempDir::new("discussion-reap-completed")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let record = create_session(&mut store, "reap-completed")?;
    let fence = record.run_fence();
    let budget = configure_multi_party_running(&mut store, &record, 1_700_000_000_001)?;

    let attempt = AttemptIdentity {
        step_id: record.step_ids[0].clone(),
        run_id: "uncertain-completed-run".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    store.register_attempt(&fence, &attempt, None, 1_700_000_000_002)?;

    // Running session must reject recovered receipt attachment with InvalidState.
    let running_before = store
        .get_session("reap-completed")?
        .ok_or("missing running session")?;
    assert!(matches!(
        store.record_recovered_attempt_receipt(
            "reap-completed",
            &attempt,
            AttemptReceipt::Reaped,
            1_700_000_000_003,
        )?,
        AttemptMutationOutcome::InvalidState
    ));
    let running_after = store
        .get_session("reap-completed")?
        .ok_or("missing running session after rejection")?;
    assert_eq!(running_after.response.status, DiscussionStatus::Running);
    assert_eq!(
        running_after.response.revision,
        running_before.response.revision
    );

    // Complete the session so the registered attempt settles to `unknown` on a `completed` row.
    let AttemptMutationOutcome::Applied(completed) =
        store.complete_multi_party_without_epoch_fenced(&fence, &budget, 1_700_000_000_004)?
    else {
        return Err("failed to complete multi-party session".into());
    };
    assert_eq!(completed.response.status, DiscussionStatus::Completed);
    assert_eq!(
        store.list_unknown_attempts("reap-completed")?,
        vec![attempt.clone()]
    );

    let AttemptMutationOutcome::Applied(reaped) = store.record_recovered_attempt_receipt(
        "reap-completed",
        &attempt,
        AttemptReceipt::Reaped,
        1_700_000_000_005,
    )?
    else {
        return Err("reaping unknown attempt on completed session did not apply".into());
    };
    assert_eq!(reaped.response.status, DiscussionStatus::Completed);
    assert_eq!(reaped.response.revision, completed.response.revision + 1);

    let state: String = store.conn.query_row(
        "SELECT state FROM discussion_step_attempts WHERE session_id = 'reap-completed' AND step_id = ?1 AND run_id = ?2",
        params![attempt.step_id.0, attempt.run_id],
        |row| row.get(0),
    )?;
    assert_eq!(state, "reaped");
    assert!(store.list_unknown_attempts("reap-completed")?.is_empty());
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn extension_approval_rejects_unresolved_attempts_without_mutating_session() -> TestResult {
    let dir = TempDir::new("discussion-extension-unresolved")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let extension_steps = vec![
        DiscussionStepWire {
            step_index: 0,
            round: 2,
            role: DiscussionParticipantRole::A,
            opening: false,
            blind_parallel: false,
            convergence_gate: false,
            is_steering: false,
            short_label: "A 의견".to_owned(),
            title: "A 의견".to_owned(),
            instruction: "A 의견 작성".to_owned(),
            status: DiscussionStepStatus::Pending,
        },
        DiscussionStepWire {
            step_index: 1,
            round: 2,
            role: DiscussionParticipantRole::Moderator,
            opening: false,
            blind_parallel: false,
            convergence_gate: true,
            is_steering: false,
            short_label: "종합 정리".to_owned(),
            title: "종합 정리".to_owned(),
            instruction: "정리 작성".to_owned(),
            status: DiscussionStepStatus::Pending,
        },
    ];
    let created = store.create_session(&NewSessionRecord {
        session_id: "extension-unresolved",
        request_id: "request-ext",
        title: "Extension guard",
        goal: "Block approval while unresolved attempts remain",
        preset_id: "standard-debate",
        harness_version: "test",
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &models(),
        attached_skills: &[],
        skill_instructions: &[],
        image_paths: &[],
        personas: &DiscussionAppliedPersonasWire::default(),
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 2,
        max_rounds: 2,
        round1_mode: None,
        steps: &extension_steps,
        now_ms: 1_700_000_000_000,
    })?;
    let fence = created.run_fence();

    let unresolved_a = AttemptIdentity {
        step_id: created.step_ids[0].clone(),
        run_id: "ext-run-a".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    store.register_attempt(&fence, &unresolved_a, None, 1_700_000_000_001)?;
    store.mark_step_failed(&fence, &created.step_ids[0], 1_700_000_000_002)?;

    let mod_attempt = AttemptIdentity {
        step_id: created.step_ids[1].clone(),
        run_id: "ext-run-mod".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    store.register_attempt(&fence, &mod_attempt, None, 1_700_000_000_003)?;
    store.commit_step_attempts(
        &fence,
        &[FencedTurnCommit {
            attempt: &mod_attempt,
            turn: NewTurnRecord {
                role: DiscussionRole::Moderator,
                model: "model-moderator",
                text: "핵심 이견이 남아 추가 라운드가 필요합니다.\n[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]\n[DEBATE_STATUS: CONTINUE_ROUND]",
                reasoning_summary: None,
                job_id: "ext-run-mod",
                round_index: 2,
                step_label: Some("종합 정리"),
                is_steering: false,
                events: &[],
                latency_ms: Some(1),
                created_at_ms: 1_700_000_000_004,
            },
        }],
        1_700_000_000_004,
    )?;

    let StepCommitOutcome::PausedForExtension(paused) = store.finalize_fenced_session(
        &fence,
        "CONCLUDED",
        "CONTINUE_ROUND",
        |round, index, _| DiscussionStepWire {
            step_index: index,
            round,
            role: DiscussionParticipantRole::Moderator,
            opening: false,
            blind_parallel: false,
            convergence_gate: false,
            is_steering: true,
            short_label: "개입".to_owned(),
            title: "개입".to_owned(),
            instruction: "개입".to_owned(),
            status: DiscussionStepStatus::Pending,
        },
        |_, _, _, _| Vec::new(),
        1_700_000_000_005,
    )?
    else {
        return Err("session did not pause for extension".into());
    };
    assert_eq!(paused.response.status, DiscussionStatus::Partial);
    assert!(paused.response.pending_extension.is_some());
    assert_eq!(
        store.list_unknown_attempts("extension-unresolved")?,
        vec![unresolved_a.clone()]
    );

    let extra_steps = |round: u32, _new_max: u32, start_index: usize, _goal: &str| {
        vec![DiscussionStepWire {
            step_index: start_index,
            round,
            role: DiscussionParticipantRole::A,
            opening: false,
            blind_parallel: false,
            convergence_gate: false,
            is_steering: false,
            short_label: "연장 라운드".to_owned(),
            title: "연장 라운드".to_owned(),
            instruction: "추가 논의".to_owned(),
            status: DiscussionStepStatus::Pending,
        }]
    };

    // Case 1: unresolved `unknown` attempt blocks extension approval without mutating state.
    let before_unknown = store
        .get_session("extension-unresolved")?
        .ok_or("missing paused session")?;
    assert!(matches!(
        store.apply_extension_decision(ExtensionDecisionParams {
            session_id: "extension-unresolved",
            approve: true,
            extra_rounds: 1,
            concluded_tag: "CONCLUDED",
            continue_tag: "CONTINUE_ROUND",
            build_extra_steps: extra_steps,
            now_ms: 1_700_000_000_006,
        })?,
        ExtensionDecisionOutcome::UnresolvedAttempt
    ));
    let after_unknown = store
        .get_session("extension-unresolved")?
        .ok_or("missing session after unknown rejection")?;
    assert_eq!(
        after_unknown.response.status,
        before_unknown.response.status
    );
    assert_eq!(after_unknown.run_generation, before_unknown.run_generation);
    assert_eq!(
        after_unknown.response.revision,
        before_unknown.response.revision
    );
    assert_eq!(after_unknown.response.steps, before_unknown.response.steps);
    assert_eq!(after_unknown.step_ids, before_unknown.step_ids);

    // Case 2: unresolved `registered` attempt (defense-in-depth INV-R2 guard) also blocks approval.
    let forced = store.conn.execute(
        "UPDATE discussion_step_attempts SET state = 'registered' WHERE session_id = 'extension-unresolved' AND step_id = ?1 AND run_id = ?2",
        params![unresolved_a.step_id.0, unresolved_a.run_id],
    )?;
    assert_eq!(forced, 1);
    let before_registered = store
        .get_session("extension-unresolved")?
        .ok_or("missing session before registered check")?;
    assert!(matches!(
        store.apply_extension_decision(ExtensionDecisionParams {
            session_id: "extension-unresolved",
            approve: true,
            extra_rounds: 1,
            concluded_tag: "CONCLUDED",
            continue_tag: "CONTINUE_ROUND",
            build_extra_steps: extra_steps,
            now_ms: 1_700_000_000_007,
        })?,
        ExtensionDecisionOutcome::UnresolvedAttempt
    ));
    let after_registered = store
        .get_session("extension-unresolved")?
        .ok_or("missing session after registered rejection")?;
    assert_eq!(
        after_registered.response.status,
        before_registered.response.status
    );
    assert_eq!(
        after_registered.run_generation,
        before_registered.run_generation
    );
    assert_eq!(
        after_registered.response.revision,
        before_registered.response.revision
    );
    assert_eq!(
        after_registered.response.steps,
        before_registered.response.steps
    );
    assert_eq!(after_registered.step_ids, before_registered.step_ids);
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn v7_to_v8_migration_drops_briefs_deduplicates_bundles_and_rehydrates_prose() -> TestResult {
    use super::super::wire::{DiscussionFrozenPromptBundle, StoredPromptBundleState};
    use crate::discussion_harness::load_default_preset;

    let dir = TempDir::new("discussion-store-v7-v8")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let rec_a = create_session(&mut store, "v7-sess-a")?;
    let rec_b = create_session(&mut store, "v7-sess-b")?;
    let rec_corrupt = create_session(&mut store, "v7-sess-corrupt")?;

    let turn_reply =
        "핵심 분석 본문입니다.\n\n```heterarchy-discussion-json\n{\"schemaVersion\":1}\n```";
    let attempt_a = AttemptIdentity {
        step_id: rec_a.step_ids[0].clone(),
        run_id: "run-v7-a".to_owned(),
        runner_instance_id: "runner-1".to_owned(),
    };
    let fence_a = rec_a.run_fence();
    assert!(matches!(
        store.register_attempt(&fence_a, &attempt_a, None, 1_700_000_000_001)?,
        AttemptMutationOutcome::Applied(_)
    ));
    let committed_a = store.commit_step_attempts(
        &fence_a,
        &[FencedTurnCommit {
            attempt: &attempt_a,
            turn: NewTurnRecord {
                role: DiscussionRole::A,
                model: "gpt-6.1-sol",
                text: turn_reply,
                reasoning_summary: None,
                job_id: "run-v7-a",
                round_index: 1,
                step_label: Some("1R A"),
                is_steering: false,
                events: &[],
                latency_ms: Some(12),
                created_at_ms: 1_700_000_000_002,
            },
        }],
        1_700_000_000_002,
    )?;
    let AttemptMutationOutcome::Applied(rec_a) = committed_a else {
        return Err("expected committed turn".into());
    };
    let committed_seq = rec_a
        .response
        .turns
        .last()
        .ok_or("missing committed turn")?
        .turn_seq;

    let harness = load_default_preset(None)?;
    let bundle_a = DiscussionFrozenPromptBundle::capture_current(&harness, None, false, 100);
    let bundle_b = bundle_a.fork_inherited(200);
    assert_eq!(bundle_a.bundle_sha256, bundle_b.bundle_sha256);
    assert_ne!(bundle_a.snapshot_id, bundle_b.snapshot_id);

    let attr_with_prose = vec![DiscussionTurnAttributionWire {
        turn_seq: committed_seq,
        participant_id: "seat-1".to_owned(),
        step_id: Some(rec_a.step_ids[0].0.clone()),
        phase_id: Some("epoch-1:phase_1_opening".to_owned()),
        baseline_id: Some("b-1".to_owned()),
        legacy_triad: false,
        envelope_valid: true,
        prose_text: Some("핵심 분석 본문입니다.".to_owned()),
        format_repaired: false,
    }];

    // Write via v8 store first and confirm proseText is omitted on disk while rehydrated on read.
    store.set_initial_multi_party_state(
        "v7-sess-a",
        &MultiPartyStatePatch {
            turn_attributions: Some(attr_with_prose.clone()),
            prompt_bundle: Some(bundle_a.clone()),
            ..MultiPartyStatePatch::default()
        },
        1_700_000_000_003,
    )?;
    let reloaded_v8 = store
        .get_session("v7-sess-a")?
        .ok_or("missing v8 session")?;
    assert_eq!(
        reloaded_v8.response.turn_attributions[0]
            .prose_text
            .as_deref(),
        Some("핵심 분석 본문입니다.")
    );
    let raw_v8_attrs: String = store.conn.query_row(
        "SELECT turn_attributions_json FROM discussion_sessions WHERE session_id = 'v7-sess-a'",
        [],
        |row| row.get(0),
    )?;
    assert!(
        !raw_v8_attrs.contains("proseText"),
        "v8 storage must not duplicate proseText in turn_attributions_json"
    );
    drop(store);

    // Downgrade the SQLite DB to v7 layout (legacy `prompt_bundle_json`, `discussion_private_assistant_briefs`,
    // and duplicated `proseText` in `turn_attributions_json`) and verify clean v7 -> v8 upgrade.
    let db_path = dir.path().join(DB_FILENAME);
    {
        let conn = Connection::open(&db_path)?;
        conn.execute_batch(
            r"
            CREATE TABLE discussion_private_assistant_briefs (
                reservation_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                run_generation INTEGER NOT NULL,
                phase_id TEXT NOT NULL,
                participant_id TEXT NOT NULL,
                step_id TEXT NOT NULL,
                assistant_index INTEGER NOT NULL,
                input_sha256 TEXT NOT NULL,
                report_text TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL
            );
            INSERT INTO discussion_private_assistant_briefs VALUES (
                'res-legacy', 'v7-sess-a', 1, 'p1', 'seat-1', 'step-1', 1, 'h1', 'secret', 100
            );
            ALTER TABLE discussion_sessions ADD COLUMN prompt_bundle_json TEXT NULL;
            UPDATE discussion_sessions SET prompt_bundle_sha256 = NULL, prompt_bundle_meta_json = NULL;
            DROP TABLE discussion_prompt_bundles;
            ",
        )?;
        conn.execute(
            "UPDATE discussion_sessions SET prompt_bundle_json = ?1, turn_attributions_json = ?2 WHERE session_id = 'v7-sess-a'",
            params![
                serde_json::to_string(&bundle_a)?,
                serde_json::to_string(&attr_with_prose)?,
            ],
        )?;
        conn.execute(
            "UPDATE discussion_sessions SET prompt_bundle_json = ?1 WHERE session_id = 'v7-sess-b'",
            params![serde_json::to_string(&bundle_b)?],
        )?;
        conn.execute(
            "UPDATE discussion_sessions SET prompt_bundle_json = '{\"bad\":true}' WHERE session_id = 'v7-sess-corrupt'",
            [],
        )?;
        conn.pragma_update(None, "user_version", 7)?;
    }

    let migrated = DiscussionStore::open(dir.path(), 1_700_000_000_010)?;
    let verify_conn = Connection::open(&db_path)?;
    let ver: i32 = verify_conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    assert_eq!(ver, 8);
    let briefs_exists: i64 = verify_conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'discussion_private_assistant_briefs'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(briefs_exists, 0);
    let has_legacy_col: i64 = verify_conn.query_row(
        "SELECT COUNT(*) FROM pragma_table_info('discussion_sessions') WHERE name = 'prompt_bundle_json'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(has_legacy_col, 0);
    let dedup_valid_rows: i64 = verify_conn.query_row(
        "SELECT COUNT(*) FROM discussion_prompt_bundles WHERE bundle_sha256 = ?1",
        params![&bundle_a.bundle_sha256],
        |row| row.get(0),
    )?;
    assert_eq!(dedup_valid_rows, 1);
    let migrated_raw_attrs: String = verify_conn.query_row(
        "SELECT turn_attributions_json FROM discussion_sessions WHERE session_id = 'v7-sess-a'",
        [],
        |row| row.get(0),
    )?;
    assert!(!migrated_raw_attrs.contains("proseText"));

    let loaded_a = migrated
        .get_session("v7-sess-a")?
        .ok_or("missing migrated a")?;
    let loaded_b = migrated
        .get_session(&rec_b.response.session_id)?
        .ok_or("missing migrated b")?;
    let loaded_corrupt = migrated
        .get_session(&rec_corrupt.response.session_id)?
        .ok_or("missing migrated corrupt")?;
    assert_eq!(loaded_a.frozen_prompt_bundle(), Some(&bundle_a));
    assert_eq!(loaded_b.frozen_prompt_bundle(), Some(&bundle_b));
    assert!(matches!(
        loaded_corrupt.prompt_bundle_state,
        StoredPromptBundleState::Corrupt(_)
    ));
    assert_eq!(
        loaded_a.response.turn_attributions[0].prose_text.as_deref(),
        Some("핵심 분석 본문입니다.")
    );
    Ok(())
}

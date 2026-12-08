use rusqlite::Connection;
use serde_json::{Value, json};

use super::*;
use crate::discussion::wire::{
    DiscussionAppliedPersonasWire, DiscussionRole, DiscussionStatus, DiscussionStepStatus,
    DiscussionTurnWire,
};

fn multiparty_contract_spec() -> TestResult<super::super::wire::DiscussionSpecWire> {
    Ok(serde_json::from_value(json!({
        "specRevision": 1,
        "protocolId": "inquiry",
        "participants": [
            { "participantId": "seat-a", "displayName": "A", "role": "debater", "provider": "codex", "modelId": "gpt-6.1-sol", "effect": "high" },
            { "participantId": "seat-b", "displayName": "B", "role": "debater", "provider": "codex", "modelId": "gpt-6.1-sol", "effect": "high" },
            { "participantId": "moderator", "displayName": "Moderator", "role": "moderator", "provider": "codex", "modelId": "gpt-6.1-sol", "effect": "high" }
        ],
        "frozenAtMs": 1,
        "specSha256": "frozen"
    }))?)
}

#[test]
#[allow(clippy::too_many_lines)]
fn multiparty_skill_bodies_are_isolated_by_seat_and_session() -> TestResult {
    use super::super::prompt::{
        MultiPartyPromptAssembly, MultiPartyPromptInput, assemble_multi_party_prompt,
    };
    use super::super::wire::{DiscussionInputBaselineWire, DiscussionPhaseKind};

    let spec = multiparty_contract_spec()?;
    let baseline: DiscussionInputBaselineWire = serde_json::from_value(json!({
        "baselineId": "baseline", "epochNumber": 1, "phaseId": "opening",
        "goalSha256": "goal", "isolatedCwd": true, "capturedAtMs": 1
    }))?;
    // Identical skill IDs can resolve to different workspace/seat bodies.
    let skills: Vec<DiscussionSkillInstructionWire> = serde_json::from_value(json!([
        { "id": "shared", "name": "Shared", "content": "COMMON_FROZEN_BODY" },
        { "id": "review", "name": "Review A", "content": "WORKSPACE_A_BODY", "participantId": "seat-a" },
        { "id": "review", "name": "Review B", "content": "WORKSPACE_B_BODY", "participantId": "seat-b" },
        { "id": "moderation", "name": "Moderation", "content": "MODERATOR_ONLY_BODY", "participantId": "moderator" }
    ]))?;
    let foreign_session: Vec<DiscussionSkillInstructionWire> = serde_json::from_value(json!([
        { "id": "shared", "name": "Shared", "content": "FOREIGN_SESSION_BODY" }
    ]))?;
    let harness = load_default_preset(None)?;
    let legacy_steps = super::super::prompt::build_initial_steps(&harness, "Compare alternatives");
    for (participant_id, own_body, excluded) in [
        (
            "seat-a",
            "WORKSPACE_A_BODY",
            ["WORKSPACE_B_BODY", "MODERATOR_ONLY_BODY"],
        ),
        (
            "seat-b",
            "WORKSPACE_B_BODY",
            ["WORKSPACE_A_BODY", "MODERATOR_ONLY_BODY"],
        ),
        (
            "moderator",
            "MODERATOR_ONLY_BODY",
            ["WORKSPACE_A_BODY", "WORKSPACE_B_BODY"],
        ),
    ] {
        let participant = spec.participant(participant_id).ok_or("missing seat")?;
        let build = |skill_instructions| {
            assemble_multi_party_prompt(&MultiPartyPromptInput {
                spec: &spec,
                participant,
                phase: DiscussionPhaseKind::Phase1Opening,
                phase_id: "opening",
                goal: "Compare alternatives",
                baseline: &baseline,
                issues: &[],
                resolution_drafts: &[],
                assigned_questions: &[],
                skill_instructions,
                previous_turns: &[],
                turn_attributions: &[],
                assistant_briefs: &[],
                plan_assignee_cap: None,
                prior_epoch: None,
            })
        };
        let MultiPartyPromptAssembly::Ready { prompt, .. } = build(&skills) else {
            return Err("unexpected context limit".into());
        };
        assert!(prompt.contains("COMMON_FROZEN_BODY"));
        assert!(prompt.contains(own_body));
        assert!(!prompt.contains("FOREIGN_SESSION_BODY"));
        for body in excluded {
            assert!(!prompt.contains(body), "{participant_id} received {body}");
        }
        let mut legacy_step = legacy_steps.first().ok_or("missing legacy step")?.clone();
        legacy_step.role = match participant_id {
            "seat-a" => DiscussionParticipantRole::A,
            "seat-b" => DiscussionParticipantRole::B,
            _ => DiscussionParticipantRole::Moderator,
        };
        let legacy_prompt = assemble_step_prompt(&PromptBuildInput {
            harness: &harness,
            step: &legacy_step,
            goal: "Compare alternatives",
            workspace_name: None,
            workspace_path: None,
            participant_id: Some(participant_id),
            skill_instructions: &skills,
            personas: &DiscussionAppliedPersonasWire::default(),
            moderator_system_prompt: None,
            fallback_persona: None,
            previous_turns: &[],
            compactions: &[],
            assistant_briefs: &[],
            enable_ui_mockups: false,
            context_preset: crate::discussion::wire::DiscussionContextPreset::Standard,
            delegation_max_tasks: None,
            roundtable_debaters: None,
            round_counter: 1,
            max_rounds: 2,
        });
        assert!(legacy_prompt.contains(own_body));
        for body in excluded {
            assert!(!legacy_prompt.contains(body));
        }
        let MultiPartyPromptAssembly::Ready { prompt, .. } = build(&foreign_session) else {
            return Err("unexpected context limit".into());
        };
        assert!(prompt.contains("FOREIGN_SESSION_BODY"));
        assert!(!prompt.contains(own_body));
    }
    Ok(())
}

#[test]
fn multiparty_stance_reference_validation_rejects_unissued_and_conflicting_replies() -> TestResult {
    use super::super::prompt::{
        parse_participant_turn_envelope, parse_resolution_draft_envelope,
        validate_final_stance_references,
    };
    use super::super::wire::DiscussionResolutionDraftWire;
    let draft: DiscussionResolutionDraftWire = serde_json::from_value(json!({
        "issueId": "issue-1", "revision": 1, "statement": "Draft",
        "publishedTurnSeq": 4, "publishedAtMs": 1
    }))?;
    let cases = [
        json!([{ "issueId": "issue-1", "revision": 0, "stance": "support" }]),
        json!([{ "issueId": "issue-1", "revision": 2, "stance": "support" }]),
        json!([{ "issueId": "unknown-issue", "revision": 1, "stance": "support" }]),
        json!([
            { "issueId": "issue-1", "revision": 1, "stance": "oppose" },
            { "issueId": "issue-1", "revision": 1, "stance": "support" }
        ]),
        json!([
            { "issueId": "issue-1", "revision": 1, "stance": "conditional_support", "conditionOrReason": "if A" },
            { "issueId": "issue-1", "revision": 1, "stance": "conditional_support", "conditionOrReason": "if B" }
        ]),
    ];
    for stances in cases {
        let reply = format!(
            "Original prose\n```heterarchy-discussion-json\n{}\n```",
            json!({ "finalStances": stances })
        );
        let valid = parse_participant_turn_envelope(&reply).and_then(|(_, env)| {
            validate_final_stance_references(&env.final_stances, std::slice::from_ref(&draft))
        });
        assert!(valid.is_err(), "accepted invalid stance trailer: {reply}");
    }
    let zero_draft = "```heterarchy-discussion-json\n{\"drafts\":[{\"issueId\":\"issue-1\",\"revision\":0,\"statement\":\"invalid\"}]}\n```";
    assert!(parse_resolution_draft_envelope(zero_draft).is_err());
    Ok(())
}

#[test]
fn multiparty_consensus_requires_published_exact_unambiguous_stances() -> TestResult {
    use super::super::prompt::evaluate_four_axis_outcome;
    use super::super::wire::{
        DiscussionFinalStanceWire, DiscussionIssueConsensusGrade, DiscussionResolutionDraftWire,
        DiscussionStanceKind, ModeratorSynthesisEnvelope,
    };

    let spec = multiparty_contract_spec()?;
    let draft: DiscussionResolutionDraftWire = serde_json::from_value(json!({
        "issueId": "issue-1", "revision": 1, "statement": "Provisional conclusion",
        "publishedTurnSeq": 4, "publishedAtMs": 1
    }))?;
    let a: DiscussionFinalStanceWire = serde_json::from_value(json!({
        "participantId": "seat-a", "issueId": "issue-1", "draftRevision": 1,
        "stance": "support", "turnSeq": 5
    }))?;
    let mut b = a.clone();
    b.participant_id = "seat-b".to_owned();
    let valid = evaluate_four_axis_outcome(
        &spec,
        std::slice::from_ref(&draft),
        &[a.clone(), b.clone()],
        None,
        &[],
        "goal_met",
    );
    assert_eq!(
        valid.issue_outcomes[0].grade,
        DiscussionIssueConsensusGrade::UnanimousConsensus
    );
    let changed_revision: ModeratorSynthesisEnvelope = serde_json::from_value(json!({
        "terminationReason": "goal_met", "issueOutcomes": [{
            "issueId": "issue-1", "revision": 2, "summary": "Unreviewed new conclusion"
        }]
    }))?;
    let changed = evaluate_four_axis_outcome(
        &spec,
        std::slice::from_ref(&draft),
        &[a.clone(), b.clone()],
        Some(&changed_revision),
        &[],
        "goal_met",
    );
    assert_ne!(
        changed.issue_outcomes[0].grade,
        DiscussionIssueConsensusGrade::UnanimousConsensus
    );
    let no_draft =
        evaluate_four_axis_outcome(&spec, &[], &[a.clone(), b.clone()], None, &[], "goal_met");
    assert!(!no_draft.participation_completeness.complete);

    let mut conflict = b.clone();
    conflict.stance = DiscussionStanceKind::Oppose;
    // Input order must never select the last conflicting stance as authoritative support.
    let conflicting = evaluate_four_axis_outcome(
        &spec,
        std::slice::from_ref(&draft),
        &[a.clone(), conflict, b.clone()],
        None,
        &[],
        "goal_met",
    );
    assert_ne!(
        conflicting.issue_outcomes[0].grade,
        DiscussionIssueConsensusGrade::UnanimousConsensus
    );
    assert!(!conflicting.participation_completeness.complete);
    for revision in [0, 2] {
        let mut invalid = b.clone();
        invalid.draft_revision = revision;
        let outcome = evaluate_four_axis_outcome(
            &spec,
            std::slice::from_ref(&draft),
            &[a.clone(), invalid],
            None,
            &[],
            "goal_met",
        );
        assert_ne!(
            outcome.issue_outcomes[0].grade,
            DiscussionIssueConsensusGrade::UnanimousConsensus
        );
        assert!(!outcome.participation_completeness.complete);
        assert_eq!(outcome.participation_completeness.required_total, 2);
    }
    let mut unpublished = draft;
    unpublished.published_turn_seq = 0;
    let outcome = evaluate_four_axis_outcome(&spec, &[unpublished], &[a, b], None, &[], "goal_met");
    assert!(
        outcome
            .issue_outcomes
            .iter()
            .all(|o| o.grade != DiscussionIssueConsensusGrade::UnanimousConsensus)
    );
    assert!(!outcome.participation_completeness.complete);
    Ok(())
}

fn v1_step_json(status: &str) -> String {
    json!([{
        "stepIndex": 0,
        "round": 1,
        "role": "a",
        "opening": true,
        "convergenceGate": false,
        "isSteering": false,
        "shortLabel": "A 의견",
        "title": "제목",
        "instruction": "지침",
        "status": status
    }])
    .to_string()
}

fn create_v1_schema_tables(conn: &Connection) -> TestResult {
    conn.execute_batch(
        r"
        PRAGMA journal_mode = WAL;
        PRAGMA foreign_keys = ON;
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
            updated_at_ms INTEGER NOT NULL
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
            PRIMARY KEY (session_id, turn_seq)
        );
        PRAGMA application_id = 1212437315;
        PRAGMA user_version = 1;
        ",
    )?;
    Ok(())
}

fn seed_v1_schema_and_rows(db_path: &std::path::Path) -> TestResult {
    let conn = Connection::open(db_path)?;
    create_v1_schema_tables(&conn)?;
    let models_json = json!({
        "a": { "id": "gpt-6.2-sol", "label": null, "provider": "codex", "modelId": "gpt-6.2-sol", "effect": "high" },
        "moderator": { "id": "gpt-6.2-astra", "label": null, "provider": "codex", "modelId": "gpt-6.2-astra", "effect": "high" },
        "b": { "id": "gemini-4-hydrogen", "label": null, "provider": "agy", "modelId": "gemini-4-hydrogen", "effect": "high" }
    })
    .to_string();
    let steps_json = v1_step_json("completed");
    let running_steps_json = v1_step_json("running");

    let insert_session = r"
        INSERT INTO discussion_sessions (
            session_id, request_id, title, goal, preset_id, harness_version,
            status, workspace_id, workspace_name, workspace_path,
            models_json, attached_skills_json, skill_instructions_json,
            enable_web_search, round_counter, max_rounds, steps_json,
            active_step_json, unavailable_message, stopped_by_user, favorite,
            revision, started_at_ms, step_started_at_ms, created_at_ms, updated_at_ms
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, NULL, NULL, ?8, '[]', '[]', 1, 1, 4, ?9, NULL, NULL, 0, ?10, ?11, ?12, ?13, ?12, ?14)
    ";
    conn.execute(
        insert_session,
        rusqlite::params![
            "disc-v1-done",
            "req-v1-done",
            "v1 완료 세션",
            "v1 목표",
            "standard-debate",
            "2026.11.1",
            "completed",
            models_json,
            steps_json,
            1_i64,
            3_i64,
            100_i64,
            Option::<i64>::None,
            200_i64,
        ],
    )?;
    conn.execute(
        r"
        INSERT INTO discussion_turns (
            session_id, turn_seq, role, model, text, reasoning_summary,
            job_id, round_index, step_label, is_steering, events_json, created_at_ms
        ) VALUES ('disc-v1-done', 1, 'a', 'gpt-6.2-sol', 'v1 본문 유지', NULL, 'job-v1', 1, 'A 의견', 0, '[]', 150)
        ",
        [],
    )?;
    conn.execute(
        insert_session,
        rusqlite::params![
            "disc-v1-running",
            "req-v1-running",
            "v1 진행중 세션",
            "v1 중단 목표",
            "standard-debate",
            "2026.11.1",
            "running",
            models_json,
            running_steps_json,
            0_i64,
            1_i64,
            300_i64,
            Some(305_i64),
            310_i64,
        ],
    )?;
    Ok(())
}

#[test]
fn schema_v1_migrates_in_place_to_v2_preserving_sessions_turns_and_reconciling_running()
-> TestResult {
    let dir = TempDir::create("discussion-v1-v2-migrate")?;
    let db_path = dir.path().join("discussions.sqlite3");
    seed_v1_schema_and_rows(&db_path)?;

    let store = DiscussionStore::open(dir.path(), 1_700_000_500_000)?;
    let pg = DiscussionStore::test_db_for_data_root(dir.path())?;
    assert_eq!(pg.schema_version()?, 8);
    let backup_conn = Connection::open(&db_path)?;
    let backup_ver: i32 = backup_conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    assert_eq!(backup_ver, 1);

    let done = store
        .get_session("disc-v1-done")?
        .ok_or("missing migrated completed session")?;
    assert_eq!(done.response.status, DiscussionStatus::Completed);
    assert_eq!(done.response.turns.len(), 1);
    assert_eq!(done.response.turns[0].text, "v1 본문 유지");
    assert_eq!(done.response.turns[0].latency_ms, None);
    assert_eq!(
        done.response.personas,
        DiscussionAppliedPersonasWire::default()
    );
    assert_eq!(done.response.parent_session_id, None);
    assert_eq!(done.response.quota_exhausted_role, None);
    assert_eq!(done.response.adr_receipt, None);
    assert_eq!(done.response.compactions.len(), 1);
    assert_eq!(done.response.compactions[0].up_to_turn_seq, 1);

    let reconciled = store
        .get_session("disc-v1-running")?
        .ok_or("missing migrated running session")?;
    assert_eq!(reconciled.response.status, DiscussionStatus::Unavailable);
    assert_eq!(
        reconciled.response.steps[0].status,
        DiscussionStepStatus::Stopped
    );
    Ok(())
}

#[test]
fn moderator_and_human_turns_anchored_during_prompt_compaction() -> TestResult {
    let harness = load_default_preset(None)?;
    let step = DiscussionStepWire {
        step_index: 5,
        round: 3,
        role: DiscussionParticipantRole::A,
        opening: false,
        blind_parallel: false,
        convergence_gate: false,
        is_steering: false,
        short_label: "A 심화".to_owned(),
        title: "심화".to_owned(),
        instruction: "검증하라".to_owned(),
        status: DiscussionStepStatus::Running,
    };

    let mut turns = Vec::new();
    for seq in 1_u32..=11_u32 {
        let (role, body) = match seq {
            1 => (DiscussionRole::A, "TURN_1_ANCHOR_MARKER".to_owned()),
            3 => (
                DiscussionRole::Moderator,
                "MOD_ANCHOR_ROUND_1_MARKER".to_owned(),
            ),
            5 => (
                DiscussionRole::Human,
                "HUMAN_ANCHOR_STEER_MARKER".to_owned(),
            ),
            7 => (
                DiscussionRole::Moderator,
                "MOD_ANCHOR_ROUND_2_MARKER".to_owned(),
            ),
            11 => (DiscussionRole::B, "TURN_11_NEWEST_AB_MARKER".to_owned()),
            _ => (
                if seq % 2 == 0 {
                    DiscussionRole::B
                } else {
                    DiscussionRole::A
                },
                format!("TURN_{seq}_BULK_{}", "가나다라".repeat(8_000)),
            ),
        };
        turns.push(DiscussionTurnWire {
            turn_seq: seq,
            role,
            model: "gpt-6.2-sol".to_owned(),
            text: body,
            reasoning_summary: None,
            job_id: format!("job-{seq}"),
            round_index: 1,
            step_label: Some("단계".to_owned()),
            is_steering: role == DiscussionRole::Human,
            events: Vec::new(),
            latency_ms: Some(10),
            created_at_ms: 1_700_000_000_000,
        });
    }

    let assembled = assemble_step_prompt(&PromptBuildInput {
        harness: &harness,
        step: &step,
        goal: "앵커 보존 테스트",
        workspace_name: None,
        workspace_path: None,
        participant_id: None,
        skill_instructions: &[],
        personas: &DiscussionAppliedPersonasWire::default(),
        moderator_system_prompt: None,
        fallback_persona: None,
        previous_turns: &turns,
        compactions: &[],
        assistant_briefs: &[],
        enable_ui_mockups: false,
        context_preset: crate::discussion::wire::DiscussionContextPreset::Standard,
        delegation_max_tasks: None,
        roundtable_debaters: None,
        round_counter: 3,
        max_rounds: 4,
    });
    assert!(assembled.len() <= MAX_PROMPT_BYTES);
    assert!(assembled.contains("TURN_1_ANCHOR_MARKER"));
    assert!(assembled.contains("MOD_ANCHOR_ROUND_1_MARKER"));
    assert!(assembled.contains("HUMAN_ANCHOR_STEER_MARKER"));
    assert!(assembled.contains("MOD_ANCHOR_ROUND_2_MARKER"));
    assert!(assembled.contains("TURN_11_NEWEST_AB_MARKER"));
    assert!(!assembled.contains("TURN_2_BULK_"));
    assert!(assembled.contains("생략되었습니다"));
    Ok(())
}

#[test]
fn schema_v3_migrates_idempotently_to_v4_on_startup() -> TestResult {
    let dir = TempDir::create("discussion-v3-v4-migrate")?;
    let db_path = dir.path().join("discussions.sqlite3");
    {
        let conn = Connection::open(&db_path)?;
        create_v1_schema_tables(&conn)?;
        conn.execute_batch(
            r"
            ALTER TABLE discussion_sessions ADD COLUMN personas_json TEXT NOT NULL DEFAULT '{}';
            ALTER TABLE discussion_sessions ADD COLUMN parent_session_id TEXT NULL;
            ALTER TABLE discussion_sessions ADD COLUMN forked_from_turn_seq INTEGER NULL;
            ALTER TABLE discussion_sessions ADD COLUMN branch_label TEXT NULL;
            ALTER TABLE discussion_sessions ADD COLUMN quota_exhausted_role TEXT NULL;
            ALTER TABLE discussion_sessions ADD COLUMN adr_receipt_json TEXT NULL;
            ALTER TABLE discussion_sessions ADD COLUMN compactions_json TEXT NOT NULL DEFAULT '[]';
            ALTER TABLE discussion_turns ADD COLUMN latency_ms INTEGER NULL;
            PRAGMA user_version = 3;
            ",
        )?;
    }

    let store = DiscussionStore::open(dir.path(), 1_700_000_600_000)?;
    let pg = DiscussionStore::test_db_for_data_root(dir.path())?;
    assert_eq!(pg.schema_version()?, 8);
    let backup_conn = Connection::open(&db_path)?;
    let backup_ver: i32 = backup_conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    assert_eq!(backup_ver, 3);
    assert!(store.list_sessions(None)?.is_empty());
    Ok(())
}

/// Self-directed cross review (asking a debater about their own claim) is a format error the
/// moderator must repair; a cross-directed, `null`-source or moderator-sourced assignment is valid.
#[test]
fn phase_plan_validation_rejects_only_self_directed_assignments() -> TestResult {
    use std::collections::HashMap;

    use crate::discussion::wire::{
        ModeratorPhasePlanEnvelope, validate_phase_plan_before_dispatch,
    };

    let spec = multiparty_contract_spec()?;
    let authors: HashMap<u32, &str> =
        HashMap::from([(1, "seat-a"), (2, "seat-b"), (3, "moderator")]);
    let validate = |assignment: Value| -> TestResult<Result<(), String>> {
        let plan: ModeratorPhasePlanEnvelope = serde_json::from_value(json!({
            "issues": [{
                "issueId": "issue-1", "title": "Tradeoff", "category": "fact_conflict",
                "description": "d", "status": "active", "priority": 1, "sourceTurnSeqs": [1, 2]
            }],
            "assignments": [assignment]
        }))?;
        Ok(
            validate_phase_plan_before_dispatch(&spec, &plan, 3, &authors)
                .map_err(|err| format!("{err:?}")),
        )
    };

    let rejected = validate(json!({
        "issueId": "issue-1", "sourceTurnSeq": 1, "participantId": "seat-a", "question": "Own claim?"
    }))?;
    assert!(
        rejected
            .as_ref()
            .is_err_and(|e| e.contains("self-directed")),
        "{rejected:?}"
    );
    for valid in [
        json!({ "issueId": "issue-1", "sourceTurnSeq": 1, "participantId": "seat-b", "question": "Rebut A's premise?" }),
        json!({ "issueId": "issue-1", "participantId": "seat-a", "question": "Unsourced?" }),
        json!({ "issueId": "issue-1", "sourceTurnSeq": 3, "participantId": "seat-a", "question": "Moderator framing?" }),
    ] {
        assert_eq!(validate(valid.clone())?, Ok(()), "{valid}");
    }
    Ok(())
}

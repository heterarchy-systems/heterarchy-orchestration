use rusqlite::Connection;
use serde_json::{Value, json};

use super::*;
use crate::discussion::wire::{
    DiscussionAppliedPersonasWire, DiscussionModelsWire, DiscussionRole, DiscussionSeatSpecWire,
    DiscussionStatus, DiscussionStepStatus, DiscussionStepWire, DiscussionTurnWire,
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

fn multiparty_contract_payload() -> TestResult<Value> {
    Ok(json!({
        "requestId": "multiparty-contract", "goal": "Compare policy alternatives",
        "participants": multiparty_contract_spec()?.participants,
        "attachedSkills": ["shared"],
        "skillInstructions": [
            { "id": "shared", "name": "Shared", "content": "COMMON_FROZEN_BODY" },
            { "id": "review", "name": "Review A", "content": "WORKSPACE_A_BODY", "participantId": "seat-a" },
            { "id": "review", "name": "Review B", "content": "WORKSPACE_B_BODY", "participantId": "seat-b" },
            { "id": "moderation", "name": "Moderation", "content": "MODERATOR_ONLY_BODY", "participantId": "moderator" }
        ]
    }))
}

fn multiparty_contract_reply(prompt: &str, invalid_b: bool) -> String {
    let envelope = if prompt.contains("단계: phase_2_issue_structuring") {
        json!({ "issues": [{
            "issueId": "issue-1", "title": "Tradeoff", "category": "missing_evidence",
            "description": "Compare the evidence", "status": "active", "priority": 1,
            "sourceTurnSeqs": [1, 2]
        }], "assignments": [] })
    } else if prompt.contains("단계: phase_3_5_resolution_draft") {
        json!({ "drafts": [{ "issueId": "issue-1", "revision": 1, "statement": "Provisional conclusion", "citedTurns": [1, 2] }] })
    } else if prompt.contains("단계: phase_4_final_stance") {
        let is_b = prompt.contains("participantId: seat-b") || prompt.contains("참가자: seat-b");
        json!({ "finalStances": [{
            "issueId": "issue-1", "revision": if invalid_b && is_b { 2 } else { 1 }, "stance": "support"
        }] })
    } else if prompt.contains("단계: phase_5_synthesis") {
        json!({ "terminationReason": "goal_met", "issueOutcomes": [{
            "issueId": "issue-1", "revision": 1, "summary": "Conclusion",
            "proposedGrade": "unanimous_consensus"
        }] })
    } else {
        json!({ "claims": [], "finalStances": [] })
    };
    format!("Original participant reply\n```heterarchy-discussion-json\n{envelope}\n```")
}

#[tokio::test]
async fn multiparty_failed_final_stance_seat_counts_as_no_response_and_session_completes()
-> TestResult {
    // Regression: a Phase 4 seat whose run failed kept its step `running`, so finalization after
    // Phase 5 never completed the session. The seat must count as NoResponse (AC04) instead.
    let dir = TempDir::create("discussion-multiparty-phase4-failure")?;
    let runner = MockRunnerServer::start(|_, call| {
        let is_b =
            call.prompt.contains("participantId: seat-b") || call.prompt.contains("참가자: seat-b");
        if call.prompt.contains("단계: phase_4_final_stance") && is_b {
            return MockRunnerReply::StreamTextPreviewThenFail {
                text_preview: "partial stance".to_owned(),
                reasoning_summary: String::new(),
                diagnostic: "provider crashed".to_owned(),
            };
        }
        MockRunnerReply::Immediate {
            reply: multiparty_contract_reply(&call.prompt, false),
            emit_live_thinking: false,
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&multiparty_contract_payload()?),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing session")?;
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let finished = get_discussion(addr, &token, sid).await?;
    assert_eq!(
        finished["status"], "completed",
        "{}",
        finished["unavailableMessage"]
    );
    assert_eq!(
        finished["outcomeAxes"]["participationCompleteness"]["complete"],
        false
    );
    let failures = finished["participantFailures"]
        .as_array()
        .ok_or("missing participantFailures")?;
    assert!(
        failures.iter().any(|f| f["participantId"] == "seat-b"),
        "{failures:?}"
    );
    let steps = finished["steps"].as_array().ok_or("missing steps")?;
    assert!(
        steps.iter().all(|s| s["status"] != "running"),
        "no step may stay running after completion"
    );

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_engine_rejects_future_stance_preserves_raw_reply_and_failure() -> TestResult {
    let dir = TempDir::create("discussion-multiparty-invalid-stance")?;
    let runner = MockRunnerServer::start(|_, call| {
        let mut reply = multiparty_contract_reply(&call.prompt, true);
        if call.prompt.contains("[FORMAT REPAIR") {
            reply = reply.replacen("Original participant reply", "Failed repaired reply", 1);
        }
        MockRunnerReply::Immediate {
            reply,
            emit_live_thinking: false,
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&multiparty_contract_payload()?),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing session")?;
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, finished) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_ne!(
        finished["outcomeAxes"]["issueOutcomes"][0]["grade"],
        "unanimous_consensus"
    );
    assert_eq!(
        finished["outcomeAxes"]["participationCompleteness"]["complete"],
        false
    );
    assert_eq!(
        finished["finalStances"]
            .as_array()
            .ok_or("missing stances")?
            .len(),
        1
    );
    assert!(
        finished["participantFailures"]
            .as_array()
            .ok_or("missing failures")?
            .iter()
            .any(|failure| {
                failure["participantId"] == "seat-b"
                    && failure["reasonCode"] == "envelope_parse_failed"
            })
    );
    let b_attr = finished["turnAttributions"]
        .as_array()
        .ok_or("missing attributions")?
        .iter()
        .find(|attr| {
            attr["participantId"] == "seat-b" && attr["phaseId"] == "epoch-1:phase_4_final_stance"
        })
        .ok_or("missing rejected stance attribution")?;
    assert_eq!(b_attr["envelopeValid"], false);
    let raw = finished["turns"]
        .as_array()
        .ok_or("missing turns")?
        .iter()
        .find(|turn| turn["turnSeq"] == b_attr["turnSeq"])
        .ok_or("missing raw turn")?;
    assert!(
        raw["text"]
            .as_str()
            .ok_or("missing raw text")?
            .contains("\"revision\":2")
    );
    assert!(
        raw["text"]
            .as_str()
            .ok_or("missing raw text")?
            .starts_with("Original participant reply")
    );
    assert!(
        !raw["text"]
            .as_str()
            .ok_or("missing raw text")?
            .contains("Failed repaired reply")
    );
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(
            calls
                .iter()
                .filter(
                    |c| c.prompt.contains("[FORMAT REPAIR") && c.prompt.contains("참가자: seat-b")
                )
                .count(),
            1
        );
        for call in calls
            .iter()
            .filter(|c| !c.prompt.contains("[FORMAT REPAIR"))
        {
            assert!(call.prompt.contains("COMMON_FROZEN_BODY"));
            if call.prompt.contains("participantId: seat-a") {
                assert!(call.prompt.contains("WORKSPACE_A_BODY"));
                assert!(!call.prompt.contains("WORKSPACE_B_BODY"));
                assert!(!call.prompt.contains("MODERATOR_ONLY_BODY"));
            }
        }
    }
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_steering_fork_dispatches_only_after_atomic_initialization() -> TestResult {
    let dir = TempDir::create("discussion-multiparty-fork-dispatch")?;
    let db_path = dir.path().join("discussions.sqlite3");
    let dispatch_db = db_path.clone();
    let durability_verified = Arc::new(std::sync::Mutex::new(None::<Result<(), String>>));
    let durability_ref = Arc::clone(&durability_verified);
    let runner = MockRunnerServer::start(move |_, call| {
        if call.prompt.contains("FORK_A_FROZEN_BODY") {
            let outcome = Connection::open(&dispatch_db)
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT spec_json, skill_instructions_json FROM discussion_sessions WHERE parent_session_id IS NOT NULL ORDER BY rowid DESC LIMIT 1",
                        [],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                    )
                })
                .map_err(|err| format!("child context must be durable before dispatch: {err}"))
                .and_then(|(spec, skills)| {
                    if !spec.contains("Fork A")
                        || !skills.contains("FORK_A_FROZEN_BODY")
                        || skills.contains("WORKSPACE_A_BODY")
                    {
                        return Err(format!(
                            "unexpected fork durability snapshot: {spec} / {skills}"
                        ));
                    }
                    Ok(())
                });
            if let Ok(mut guard) = durability_ref.lock() {
                *guard = Some(outcome);
            }
        }
        MockRunnerReply::Immediate { reply: multiparty_contract_reply(&call.prompt, false), emit_live_thinking: false }
    }).await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let payload = multiparty_contract_payload()?;
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing session")?;
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, parent) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    let boundary = parent["turnAttributions"]
        .as_array()
        .ok_or("missing attributions")?
        .iter()
        .filter(|a| a["phaseId"] == "epoch-1:phase_1_opening")
        .filter_map(|a| a["turnSeq"].as_u64())
        .max()
        .ok_or("missing opening boundary")?;
    let mut participants = payload["participants"].clone();
    participants[0]["displayName"] = json!("Fork A");
    let fork_payload = json!({
        "upToTurnSeq": boundary, "branchLabel": "atomic context", "steeringPrompt": "Reconsider this premise",
        "participants": participants,
        "skillInstructions": [{ "id": "review", "name": "Fork Review", "participantId": "seat-a", "content": "FORK_A_FROZEN_BODY" }]
    });
    let calls_before = runner.calls.lock().map_err(|_| "lock poisoned")?.len();
    let conn = Connection::open(&db_path)?;
    conn.execute_batch("CREATE TRIGGER reject_fork_context BEFORE UPDATE OF spec_json ON discussion_sessions WHEN NEW.parent_session_id IS NOT NULL BEGIN SELECT RAISE(ABORT, 'injected fork initialization failure'); END;")?;
    let (failed_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/fork"),
        Some(&token),
        Some(&fork_payload),
    )
    .await?;
    assert!(!failed_status.is_success());
    assert_eq!(
        runner.calls.lock().map_err(|_| "lock poisoned")?.len(),
        calls_before
    );
    let children: i64 = conn.query_row(
        "SELECT COUNT(*) FROM discussion_sessions WHERE parent_session_id = ?1",
        [sid],
        |row| row.get(0),
    )?;
    assert_eq!(children, 0);
    conn.execute_batch("DROP TRIGGER reject_fork_context;")?;
    drop(conn);
    let (fork_status, forked) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/fork"),
        Some(&token),
        Some(&fork_payload),
    )
    .await?;
    assert_eq!(fork_status, StatusCode::CREATED);
    assert_eq!(forked["spec"]["participants"][0]["displayName"], "Fork A");
    let child_id = forked["sessionId"]
        .as_str()
        .ok_or("missing child session")?;
    collect_sse_until_done(addr, &format!("/v1/discussions/{child_id}/stream"), &token).await?;
    let (_, finished_child) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{child_id}"),
        Some(&token),
        None,
    )
    .await?;
    assert_ne!(finished_child["status"], "running");
    assert!(
        finished_child["steps"]
            .as_array()
            .ok_or("missing child steps")?
            .iter()
            .all(|step| step["status"] == "completed")
    );
    assert!(
        runner
            .calls
            .lock()
            .map_err(|_| "lock poisoned")?
            .iter()
            .skip(calls_before)
            .any(|c| c.prompt.contains("FORK_A_FROZEN_BODY"))
    );
    durability_verified
        .lock()
        .map_err(|_| "lock poisoned")?
        .clone()
        .ok_or("expected FORK_A_FROZEN_BODY durability check to run")??;
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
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
    let verify_conn = Connection::open(&db_path)?;
    let ver: i32 = verify_conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    assert_eq!(ver, 8);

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

async fn assert_persona_crud_endpoints(addr: std::net::SocketAddr, token: &str) -> TestResult {
    let (list_status, list_body) =
        http_json(addr, "GET", "/v1/discussion-personas", Some(token), None).await?;
    assert_eq!(list_status, StatusCode::OK);
    let list_arr = list_body["personas"]
        .as_array()
        .ok_or("missing personas array")?;
    assert_eq!(list_arr.len(), 16);
    assert!(
        list_arr
            .iter()
            .any(|item| item["personaId"] == "roundtable-4-perspectives")
    );

    // Built-in cannot be deleted (400).
    let (del_builtin_status, _) = http_json(
        addr,
        "DELETE",
        "/v1/discussion-personas/pragmatic-builder",
        Some(token),
        None,
    )
    .await?;
    assert_eq!(del_builtin_status, StatusCode::BAD_REQUEST);

    // Missing custom persona returns 404.
    let (del_missing_status, _) = http_json(
        addr,
        "DELETE",
        "/v1/discussion-personas/does-not-exist",
        Some(token),
        None,
    )
    .await?;
    assert_eq!(del_missing_status, StatusCode::NOT_FOUND);

    // Create custom persona (201 Created).
    let (post_status, posted) = http_json(
        addr,
        "POST",
        "/v1/discussion-personas",
        Some(token),
        Some(&json!({
            "fileName": "custom-ops.toml",
            "tomlContent": r#"
schema_version = 1
id = "custom-ops"
display_name = "운영 SRE 감사관"
description = "WAL 체크포인트와 채널 해제를 감사합니다."
role_scope = "b"
instructions = "모든 비동기 작업의 백프레셔와 메모리 해제 경로를 확인하라."
"#
        })),
    )
    .await?;
    assert_eq!(post_status, StatusCode::CREATED);
    assert_eq!(posted["personaId"], "custom-ops");
    assert_eq!(posted["builtIn"], false);
    Ok(())
}

#[tokio::test]
async fn personas_http_crud_and_prompt_injection_preserves_harness_guard() -> TestResult {
    let dir = TempDir::create("discussion-personas-http")?;
    let runner = MockRunnerServer::start(|idx, _| MockRunnerReply::Immediate {
        reply: if idx >= 5 {
            "[DEBATE_STATUS: CONCLUDED]\n결론 완료".to_owned()
        } else {
            format!("응답 {idx}")
        },
        emit_live_thinking: false,
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    assert_persona_crud_endpoints(addr, &token).await?;

    // Create session applying triad pack + override B with custom-ops.
    let mut create_body = sample_create_payload("페르소나 주입 테스트");
    create_body["personas"] = json!({
        "triadPersonaId": "triad-adversarial-audit",
        "b": "custom-ops"
    });
    let (create_status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&create_body),
    )
    .await?;
    assert_eq!(create_status, StatusCode::CREATED);
    assert_eq!(created["personas"]["a"]["personaId"], "pragmatic-builder");
    assert_eq!(
        created["personas"]["moderator"]["personaId"],
        "rfc-chief-architect"
    );
    assert_eq!(created["personas"]["b"]["personaId"], "custom-ops");

    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let prompt0 = &calls.first().ok_or("missing call 0")?.prompt;
        let sys_pos = prompt0
            .find("[DISCUSSION HARNESS SYSTEM]")
            .ok_or("missing harness system header")?;
        let persona_pos = prompt0
            .find("[ROLE PERSONA — 참가자 A: 실용주의 시스템 엔지니어]")
            .ok_or("missing persona A block")?;
        assert!(sys_pos < persona_pos);
        assert!(prompt0.contains("읽기 전용"));

        let prompt1 = &calls.get(1).ok_or("missing call 1")?.prompt;
        assert!(prompt1.contains("[ROLE PERSONA — 참가자 B: 운영 SRE 감사관]"));
    }

    let (del_custom_status, del_custom_body) = http_json(
        addr,
        "DELETE",
        "/v1/discussion-personas/custom-ops",
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(del_custom_status, StatusCode::OK);
    assert_eq!(del_custom_body["deleted"], true);

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

fn is_backoff_retry_event(event: &Value) -> bool {
    event["actionKind"] == "lifecycle" && event["actionLabel"] == "일시적 오류 백오프 재시도 중"
}

fn count_unique_retry_lifecycle_events(frames: &[(String, Value)]) -> usize {
    let mut seen = std::collections::BTreeSet::new();
    for (ev, payload) in frames {
        if ev == "snapshot"
            && let Some(step_idx) = payload["activeStep"]["stepIndex"].as_u64()
            && let Some(events) = payload["liveEvents"].as_array()
        {
            for item in events.iter().filter(|item| is_backoff_retry_event(item)) {
                if let Some(seq) = item["sequence"].as_u64() {
                    seen.insert((step_idx, seq));
                }
            }
        } else if ev == "live_event"
            && is_backoff_retry_event(&payload["event"])
            && let (Some(step_idx), Some(seq)) = (
                payload["stepIndex"].as_u64(),
                payload["event"]["sequence"].as_u64(),
            )
        {
            seen.insert((step_idx, seq));
        }
    }
    seen.len()
}

#[tokio::test]
async fn transient_failure_retries_once_with_lifecycle_event_and_records_latency() -> TestResult {
    let dir = TempDir::create("discussion-transient-retry")?;
    let runner = MockRunnerServer::start(|call_idx, _| match call_idx {
        0 => MockRunnerReply::TransientHttp503,
        2 => MockRunnerReply::StreamDropAfterStarted,
        4 => MockRunnerReply::EmptyReplyCompleted,
        8 => MockRunnerReply::Immediate {
            reply: "[DEBATE_STATUS: CONCLUDED]\n정상 결론".to_owned(),
            emit_live_thinking: false,
        },
        _ => MockRunnerReply::Immediate {
            reply: format!("응답 {call_idx}"),
            emit_live_thinking: false,
        },
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload(
            "일시적 503·스트림끊김·빈응답 백오프 1회 재시도",
        )),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    let frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let retry_events = count_unique_retry_lifecycle_events(&frames);
    assert_eq!(retry_events, 3);

    let (_, session) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(session["status"], "completed");
    assert_eq!(session["turns"].as_array().map(Vec::len), Some(6));
    let latency0 = session["turns"][0]["latencyMs"]
        .as_u64()
        .ok_or("missing latencyMs on turn 0")?;
    assert!(latency0 >= 1_000);
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(calls.len(), 9);
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;

    assert_transient_retries_at_most_once_before_failing().await
}

async fn assert_transient_retries_at_most_once_before_failing() -> TestResult {
    let dir = TempDir::create("discussion-transient-cap")?;
    let runner = MockRunnerServer::start(|_, _| MockRunnerReply::EmptyReplyCompleted).await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("1회 재시도 상한 검증")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, failed) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(failed["status"], "unavailable");
    assert_eq!(failed["steps"][0]["status"], "failed");
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(calls.len(), 2);
    }
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

async fn assert_halted_quota_session(
    addr: std::net::SocketAddr,
    token: &str,
    sid: &str,
    runner: &MockRunnerServer,
) -> TestResult {
    let (_, halted) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(token),
        None,
    )
    .await?;
    assert_eq!(halted["status"], "partial");
    assert_eq!(halted["quotaExhaustedRole"], "b");
    let msg = halted["unavailableMessage"]
        .as_str()
        .ok_or("missing unavailableMessage")?;
    assert!(msg.contains("참가자 B"));
    assert!(msg.contains("이어하기"));
    assert_eq!(halted["steps"][0]["status"], "completed");
    assert_eq!(halted["steps"][1]["status"], "failed");
    assert_eq!(halted["turns"].as_array().map(Vec::len), Some(1));
    assert!(
        halted["liveEvents"]
            .as_array()
            .is_some_and(|events| events.iter().any(|ev| {
                ev["eventType"] == "persisted_draft"
                    && ev["textPreview"]
                        .as_str()
                        .is_some_and(|text| text.contains("참가자 B 부분 작성 중"))
            }))
    );
    // Quota error MUST NOT retry (exactly 2 calls: step 0 and step 1).
    let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
    assert_eq!(calls.len(), 2);
    Ok(())
}

#[tokio::test]
async fn quota_exhausted_halts_without_retry_preserves_partial_and_resumes_after_model_swap()
-> TestResult {
    let dir = TempDir::create("discussion-quota-resume")?;
    let runner = MockRunnerServer::start(|call_idx, _| match call_idx {
        0 => MockRunnerReply::Immediate {
            reply: "1차 A 의견 완료".to_owned(),
            emit_live_thinking: false,
        },
        1 => MockRunnerReply::QuotaExhausted {
            text_preview: "참가자 B 부분 작성 중".to_owned(),
            diagnostic: "insufficient_quota: You have 0% usage limit remaining".to_owned(),
        },
        _ => MockRunnerReply::Immediate {
            reply: if call_idx >= 6 {
                "[DEBATE_STATUS: CONCLUDED]\n모델 교체 후 최종 합의 완료".to_owned()
            } else {
                format!("재개 후 응답 {call_idx}")
            },
            emit_live_thinking: false,
        },
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload(
            "쿼터 소진 중단 및 모델 교체 이어하기",
        )),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    assert_halted_quota_session(addr, &token, sid, &runner).await?;

    // Resume with swapped model for seat B.
    let mut swapped_models: DiscussionModelsWire =
        serde_json::from_value(sample_create_payload("x")["models"].clone())?;
    swapped_models.b = DiscussionSeatSpecWire {
        id: "claude-4.5-sonnet".to_owned(),
        label: Some("Sonnet".to_owned()),
        provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Agy,
        model_id: "claude-4.5-sonnet".to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
        assistant_count: 0,
        assistant: None,
    };

    let (resume_status, resumed) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({ "models": swapped_models })),
    )
    .await?;
    assert_eq!(resume_status, StatusCode::OK);
    assert_eq!(resumed["status"], "running");
    assert!(resumed["quotaExhaustedRole"].is_null());

    let _resumed_frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, completed) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(completed["status"], "completed");
    assert_eq!(completed["models"]["b"]["modelId"], "claude-4.5-sonnet");
    assert!(completed["quotaExhaustedRole"].is_null());
    // Step 0 was never duplicated; steps 1..=5 executed after resume.
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(calls.len(), 7);
        assert_eq!(calls[2].model_id, "claude-4.5-sonnet");
    }

    // Resuming an already completed session must fail with 409 Conflict.
    let (conflict_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(conflict_status, StatusCode::CONFLICT);

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn blind_parallel_round_one_runs_concurrently_and_resumes_failed_half_cleanly() -> TestResult
{
    let dir = TempDir::create("discussion-blind-parallel")?;
    let a_started = Arc::new(Notify::new());
    let b_started = Arc::new(Notify::new());
    let release_both = Arc::new(Notify::new());
    let a_started_ref = Arc::clone(&a_started);
    let b_started_ref = Arc::clone(&b_started);
    let release_ref = Arc::clone(&release_both);

    let runner =
        MockRunnerServer::start(
            move |call_idx, call| match (call_idx, call.model_id.as_str()) {
                (0 | 1, "gpt-6.2-sol") => {
                    assert!(!call.prompt.contains("[PREVIOUS TURNS]"));
                    MockRunnerReply::HoldUntilReleased {
                        notify_started: Arc::clone(&a_started_ref),
                        release: Arc::clone(&release_ref),
                        reply: "블라인드 A 독립 발제".to_owned(),
                    }
                }
                (0 | 1, "gemini-4-hydrogen") => {
                    assert!(!call.prompt.contains("[PREVIOUS TURNS]"));
                    MockRunnerReply::HoldUntilReleased {
                        notify_started: Arc::clone(&b_started_ref),
                        release: Arc::clone(&release_ref),
                        reply: "블라인드 B 독립 발제".to_owned(),
                    }
                }
                (5, _) => MockRunnerReply::Immediate {
                    reply: "[DEBATE_STATUS: CONCLUDED]\n블라인드 합의 완료".to_owned(),
                    emit_live_thinking: false,
                },
                _ => MockRunnerReply::Immediate {
                    reply: format!("교차 응답 {call_idx}"),
                    emit_live_thinking: false,
                },
            },
        )
        .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let mut payload = sample_create_payload("1R 블라인드 동시 발제 검증");
    payload["presetId"] = Value::String("blind-parallel-debate".to_owned());
    let (create_status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(create_status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    // Wait until BOTH A and B have started concurrently before either finishes!
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(a_started.notified(), b_started.notified());
    })
    .await?;

    let (_, while_running) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    let active_steps = while_running["activeSteps"]
        .as_array()
        .ok_or("missing activeSteps")?;
    assert_eq!(active_steps.len(), 2);

    release_both.notify_waiters();
    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, completed) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(completed["status"], "completed");
    assert_eq!(completed["turns"].as_array().map(Vec::len), Some(6));
    assert_eq!(completed["turns"][0]["text"], "블라인드 A 독립 발제");
    assert_eq!(completed["turns"][1]["text"], "블라인드 B 독립 발제");
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert!(!calls[0].prompt.contains("[PREVIOUS TURNS]"));
        assert!(!calls[1].prompt.contains("[PREVIOUS TURNS]"));
        assert!(calls[2].prompt.contains("블라인드 A 독립 발제"));
        assert!(calls[2].prompt.contains("블라인드 B 독립 발제"));
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;

    assert_blind_parallel_half_failure_resumes_only_failed_seat().await
}

async fn assert_blind_parallel_half_failure_resumes_only_failed_seat() -> TestResult {
    let dir = TempDir::create("discussion-blind-half-fail")?;
    let runner =
        MockRunnerServer::start(|call_idx, call| match (call_idx, call.model_id.as_str()) {
            (0 | 1, "gpt-6.2-sol") => MockRunnerReply::Immediate {
                reply: "블라인드 A 성공".to_owned(),
                emit_live_thinking: false,
            },
            (0 | 1, "gemini-4-hydrogen") => MockRunnerReply::QuotaExhausted {
                text_preview: String::new(),
                diagnostic: "usage limit reached".to_owned(),
            },
            (2, _) => {
                assert_eq!(call.model_id, "gemini-4-hydrogen");
                assert!(!call.prompt.contains("블라인드 A 성공"));
                MockRunnerReply::Immediate {
                    reply: "재개된 블라인드 B".to_owned(),
                    emit_live_thinking: false,
                }
            }
            (6, _) => MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONCLUDED]\n최종 결론".to_owned(),
                emit_live_thinking: false,
            },
            _ => MockRunnerReply::Immediate {
                reply: format!("후속 {call_idx}"),
                emit_live_thinking: false,
            },
        })
        .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let mut payload = sample_create_payload("블라인드 절반 실패 후 이어하기");
    payload["presetId"] = Value::String("blind-parallel-debate".to_owned());
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let (_, halted) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(halted["status"], "partial");
    assert_eq!(halted["steps"][0]["status"], "completed");
    assert_eq!(halted["steps"][1]["status"], "failed");
    assert_eq!(halted["turns"].as_array().map(Vec::len), Some(1));

    let (res_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(res_status, StatusCode::OK);
    let _resumed =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, done) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(done["status"], "completed");
    assert_eq!(done["turns"].as_array().map(Vec::len), Some(6));
    assert_eq!(done["turns"][0]["text"], "블라인드 A 성공");
    assert_eq!(done["turns"][1]["text"], "재개된 블라인드 B");
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(calls.len(), 7);
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

async fn start_handoff_mock_runner() -> Result<MockRunnerServer, Box<dyn std::error::Error>> {
    MockRunnerServer::start(|call_idx, call| {
        if call.prompt.contains("[OUTPUT CONTRACT]") && call.prompt.contains("planPrompt") {
            return MockRunnerReply::Immediate {
                reply: json!({
                    "planTitle": "캐시 경계 리팩토링 계획",
                    "recommendedMode": "dag",
                    "citedPaths": ["src/discussion/engine.rs#L1-L20"],
                    "planPrompt": "1단계: 채널 정리 구현"
                })
                .to_string(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("[OUTPUT CONTRACT]") && call.prompt.contains("markdownBody") {
            return MockRunnerReply::Immediate {
                reply: json!({
                    "title": "ADR-001: Discussion v2 채널 수명 관리",
                    "suggestedPath": "ADR/orch/adr-001.md",
                    "tags": ["adr", "discussion"],
                    "markdownBody": "# 1. 배경 및 문제 정의\n배경\n# 2. 합의된 아키텍처 결정\n결정\n# 3. 대안 비교 및 잔여 트레이드오프\n대안\n# 4. 검증 근거 및 인용 출처\n근거"
                })
                .to_string(),
                emit_live_thinking: false,
            };
        }
        MockRunnerReply::Immediate {
            reply: if call_idx >= 5 {
                "[DEBATE_STATUS: CONCLUDED]\n최종 결론 [engine.rs](src/discussion/engine.rs#L1-L20)"
                    .to_owned()
            } else {
                format!("턴 {call_idx} [engine.rs](src/discussion/engine.rs#L1-L20)")
            },
            emit_live_thinking: false,
        }
    })
    .await
}

async fn assert_fork_variants(addr: std::net::SocketAddr, token: &str, sid: &str) -> TestResult {
    // Invalid fork upToTurnSeq = 0 rejected with 400.
    let (bad_fork_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/fork"),
        Some(token),
        Some(&json!({ "upToTurnSeq": 0, "branchLabel": "잘못된 포크" })),
    )
    .await?;
    assert_eq!(bad_fork_status, StatusCode::BAD_REQUEST);

    // Static fork up to Turn 3 (no steeringPrompt) -> 201 Created, status = partial.
    let (fork_status, forked) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/fork"),
        Some(token),
        Some(&json!({ "upToTurnSeq": 3, "branchLabel": "캐시 대안" })),
    )
    .await?;
    assert_eq!(fork_status, StatusCode::CREATED);
    assert_eq!(forked["title"], "Branch 캐시 대안");
    assert_eq!(forked["parentSessionId"], sid);
    assert_eq!(forked["forkedFromTurnSeq"], 3);
    assert_eq!(forked["branchLabel"], "캐시 대안");
    assert_eq!(forked["status"], "partial");
    assert_eq!(forked["turns"].as_array().map(Vec::len), Some(3));
    assert_eq!(forked["steps"].as_array().map(Vec::len), Some(3));

    // Steering fork -> 201 Created, status = running -> completes!
    let (steer_fork_status, steer_fork) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/fork"),
        Some(token),
        Some(&json!({
            "upToTurnSeq": 3,
            "branchLabel": "스티어링 분기",
            "steeringPrompt": "락 프리 구조로 비교해주세요."
        })),
    )
    .await?;
    assert_eq!(steer_fork_status, StatusCode::CREATED);
    assert_eq!(steer_fork["status"], "running");
    let steer_sid = steer_fork["sessionId"]
        .as_str()
        .ok_or("missing steer fork sid")?;
    let _steer_frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{steer_sid}/stream"), token).await?;

    // List summary carries fork hierarchy fields.
    let (_, list_resp) = http_json(addr, "GET", "/v1/discussions", Some(token), None).await?;
    let sessions = list_resp["sessions"].as_array().ok_or("missing sessions")?;
    assert_eq!(sessions.len(), 3);
    assert!(sessions.iter().any(|s| {
        s["parentSessionId"] == sid
            && s["forkedFromTurnSeq"] == 3
            && s["branchLabel"] == "캐시 대안"
    }));
    Ok(())
}

async fn assert_handoff_and_adr_receipt(
    addr: std::net::SocketAddr,
    token: &str,
    sid: &str,
) -> TestResult {
    let (handoff_status, handoff) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/plan-handoff"),
        Some(token),
        Some(&json!({ "additionalInstructions": "단계별로 나누세요." })),
    )
    .await?;
    assert_eq!(handoff_status, StatusCode::OK);
    assert_eq!(handoff["planTitle"], "캐시 경계 리팩토링 계획");
    assert_eq!(handoff["recommendedMode"], "dag");
    assert_eq!(handoff["planPrompt"], "1단계: 채널 정리 구현");

    let (adr_status, adr_resp) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/adr-draft"),
        Some(token),
        Some(&json!({ "projectSlug": "orchestration" })),
    )
    .await?;
    assert_eq!(adr_status, StatusCode::OK);
    assert_eq!(adr_resp["title"], "ADR-001: Discussion v2 채널 수명 관리");
    assert_eq!(adr_resp["suggestedPath"], "ADR/orch/adr-001.md");
    assert!(
        adr_resp["approvalToken"]
            .as_str()
            .is_some_and(|tok| tok.starts_with("adr-tok-"))
    );

    let (patch_status, patched) = http_json(
        addr,
        "PATCH",
        &format!("/v1/discussions/{sid}"),
        Some(token),
        Some(&json!({
            "adrReceipt": {
                "noteId": "note-123",
                "path": "ADR/orch/adr-001.md",
                "contentHash": "sha256:abcd",
                "wikilink": "[[adr-001]]",
                "savedAtMs": 1_700_000_999_000_i64
            }
        })),
    )
    .await?;
    assert_eq!(patch_status, StatusCode::OK);
    assert_eq!(patched["adrReceipt"]["noteId"], "note-123");
    assert_eq!(patched["adrReceipt"]["wikilink"], "[[adr-001]]");
    Ok(())
}

#[tokio::test]
async fn fork_adr_receipt_plan_handoff_adr_draft_and_channel_eviction_invariants() -> TestResult {
    let dir = TempDir::create("discussion-fork-handoff-adr")?;
    let runner = start_handoff_mock_runner().await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("포크·핸드오프·ADR 테스트")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    assert_fork_variants(addr, &token, sid).await?;
    assert_handoff_and_adr_receipt(addr, &token, sid).await?;

    // Delete cleans up channels and sweeps idle channels from prior completed sessions.
    let (del_status, _) = http_json(
        addr,
        "DELETE",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(del_status, StatusCode::OK);
    assert_eq!(state.discussion_manager.channel_count(), 0);

    // Also verify a session finishing with 0 subscribers immediately evicts its channel.
    let (_, no_sub) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("구독자 없는 채널 즉시 정리 테스트")),
    )
    .await?;
    let no_sub_id = no_sub["sessionId"].as_str().ok_or("missing no_sub id")?;
    for _ in 0..50 {
        let (_, check) = http_json(
            addr,
            "GET",
            &format!("/v1/discussions/{no_sub_id}"),
            Some(&token),
            None,
        )
        .await?;
        if check["status"] == "completed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(state.discussion_manager.channel_count(), 0);

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

async fn post_raw_response(
    addr: std::net::SocketAddr,
    path: &str,
    bearer: &str,
    body: Option<&str>,
) -> TestResult<(StatusCode, String, String)> {
    let mut stream = TcpStream::connect(addr).await?;
    let body_str = body.unwrap_or("");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {bearer}\r\nAccept: text/event-stream\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body_str.len(),
        body_str
    );
    stream.write_all(req.as_bytes()).await?;
    let raw = tokio::time::timeout(Duration::from_secs(10), async {
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await?;
        Ok::<Vec<u8>, std::io::Error>(buf)
    })
    .await??;
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("missing http header separator")?;
    let head = String::from_utf8(raw[..header_end].to_vec())?;
    let status_code = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or("missing status code")?;
    let content_type = head
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("content-type"))
        .map(|(_, v)| v.trim().to_owned())
        .unwrap_or_default();
    let decoded_body = decode_http_body_bytes(&head, &raw[header_end + 4..])?;
    Ok((
        StatusCode::from_u16(status_code)?,
        content_type,
        decoded_body,
    ))
}

fn decode_http_body_bytes(head: &str, raw_body: &[u8]) -> TestResult<String> {
    let is_chunked = head.lines().any(|line| {
        line.split_once(':').is_some_and(|(k, v)| {
            k.trim().eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
        })
    });
    if !is_chunked {
        return Ok(String::from_utf8(raw_body.to_vec())?);
    }
    let mut out = Vec::new();
    let mut rest = raw_body;
    while let Some(pos) = rest.windows(2).position(|w| w == b"\r\n") {
        let size_line = std::str::from_utf8(&rest[..pos])?;
        let hex = size_line.split(';').next().unwrap_or("").trim();
        let len = usize::from_str_radix(hex, 16)?;
        let after_size = &rest[pos + 2..];
        if len == 0 {
            break;
        }
        if after_size.len() < len + 2 {
            return Err("truncated chunked SSE body".into());
        }
        out.extend_from_slice(&after_size[..len]);
        rest = &after_size[len + 2..];
    }
    Ok(String::from_utf8(out)?)
}

fn parse_sse_frames(body: &str) -> TestResult<Vec<(String, Value)>> {
    let normalized = body.replace("\r\n", "\n");
    let mut frames = Vec::new();
    for block in normalized.split("\n\n") {
        let mut ev_name = None;
        let mut data_parts = Vec::new();
        for line in block.lines() {
            if line.is_empty() || line.starts_with(':') {
                continue;
            }
            if let Some(rest) = line.strip_prefix("event:") {
                ev_name = Some(rest.trim().to_owned());
            } else if let Some(rest) = line.strip_prefix("data:") {
                data_parts.push(rest.strip_prefix(' ').unwrap_or(rest));
            }
        }
        if let Some(name) = ev_name {
            let parsed: Value = serde_json::from_str(&data_parts.join("\n"))?;
            frames.push((name, parsed));
        }
    }
    Ok(frames)
}

#[tokio::test]
async fn plan_handoff_stream_rejects_invalid_requests_before_opening_sse() -> TestResult {
    let dir = TempDir::create("discussion-plan-stream-admission")?;
    let gate_started = Arc::new(Notify::new());
    let gate_release = Arc::new(Notify::new());
    let started_ref = Arc::clone(&gate_started);
    let release_ref = Arc::clone(&gate_release);

    let runner = MockRunnerServer::start(move |call_idx, _| match call_idx {
        0 => MockRunnerReply::HoldUntilReleased {
            notify_started: Arc::clone(&started_ref),
            release: Arc::clone(&release_ref),
            reply: "1턴".to_owned(),
        },
        _ => MockRunnerReply::Immediate {
            reply: "[DEBATE_STATUS: CONCLUDED]\n결론".to_owned(),
            emit_live_thinking: false,
        },
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    // 1. Missing session -> 404 JSON before SSE.
    let (missing_status, missing_ct, missing_raw) = post_raw_response(
        addr,
        "/v1/discussions/does-not-exist/plan-handoff/stream",
        &token,
        None,
    )
    .await?;
    assert_eq!(missing_status, StatusCode::NOT_FOUND);
    assert!(missing_ct.starts_with("application/json"));
    let missing_json: Value = serde_json::from_str(&missing_raw)?;
    assert_eq!(missing_json["code"], "NOT_FOUND");

    // 2. Malformed JSON body -> 400 JSON before SSE.
    let (bad_json_status, bad_json_ct, bad_json_raw) = post_raw_response(
        addr,
        "/v1/discussions/any-session/plan-handoff/stream",
        &token,
        Some("{malformed"),
    )
    .await?;
    assert_eq!(bad_json_status, StatusCode::BAD_REQUEST);
    assert!(bad_json_ct.starts_with("application/json"));
    let bad_json: Value = serde_json::from_str(&bad_json_raw)?;
    assert_eq!(bad_json["code"], "INVALID_INPUT");

    // 3. Running session -> 409 INVALID_DISCUSSION_STATE before SSE.
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("스트림 사전 검증 테스트")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    tokio::time::timeout(Duration::from_secs(3), gate_started.notified()).await?;

    let (running_status, running_ct, running_raw) = post_raw_response(
        addr,
        &format!("/v1/discussions/{sid}/plan-handoff/stream"),
        &token,
        Some("{}"),
    )
    .await?;
    assert_eq!(running_status, StatusCode::CONFLICT);
    assert!(running_ct.starts_with("application/json"));
    let running_json: Value = serde_json::from_str(&running_raw)?;
    assert_eq!(running_json["code"], "INVALID_DISCUSSION_STATE");

    // Stop while 0 AI turns exist -> status = unavailable -> still 409 before SSE.
    let (stop_status, stopped) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/stop"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(stop_status, StatusCode::OK);
    assert_eq!(stopped["status"], "unavailable");
    gate_release.notify_waiters();

    let (unavail_status, unavail_ct, unavail_raw) = post_raw_response(
        addr,
        &format!("/v1/discussions/{sid}/plan-handoff/stream"),
        &token,
        None,
    )
    .await?;
    assert_eq!(unavail_status, StatusCode::CONFLICT);
    assert!(unavail_ct.starts_with("application/json"));
    let unavail_json: Value = serde_json::from_str(&unavail_raw)?;
    assert_eq!(unavail_json["code"], "INVALID_DISCUSSION_STATE");

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;

    // 4. Completed session on backend without runner configured -> 503 RUNNER_UNAVAILABLE before SSE.
    assert_plan_handoff_stream_rejects_unconfigured_runner().await
}

async fn assert_plan_handoff_stream_rejects_unconfigured_runner() -> TestResult {
    let dir = TempDir::create("discussion-plan-stream-no-runner")?;
    let runner = start_handoff_mock_runner().await?;
    let (addr1, token1, state1, token_worker1, shutdown1, server1) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr1,
        "POST",
        "/v1/discussions",
        Some(&token1),
        Some(&sample_create_payload("러너 미설정 사전 거부 테스트")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sid")?;
    let _ =
        collect_sse_until_done(addr1, &format!("/v1/discussions/{sid}/stream"), &token1).await?;
    shutdown1.cancel();
    server1.await??;
    state1.stop_admission();
    state1.drain().await;
    drop(state1);
    drop(token_worker1);

    // Reopen same data_root with runner_addr = None.
    let (addr2, token2, state2, _w2, shutdown2, server2) = start_backend(dir.path(), None).await?;
    let (status, ct, raw) = post_raw_response(
        addr2,
        &format!("/v1/discussions/{sid}/plan-handoff/stream"),
        &token2,
        Some("{}"),
    )
    .await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(ct.starts_with("application/json"));
    let err_json: Value = serde_json::from_str(&raw)?;
    assert_eq!(err_json["code"], "RUNNER_UNAVAILABLE");

    shutdown2.cancel();
    server2.await??;
    state2.stop_admission();
    state2.drain().await;
    Ok(())
}

#[tokio::test]
async fn plan_handoff_stream_emits_started_live_event_done_and_preserves_sync_contract()
-> TestResult {
    let dir = TempDir::create("discussion-plan-stream-live")?;
    let runner = MockRunnerServer::start(|call_idx, call| {
        if call.prompt.contains("[OUTPUT CONTRACT]") && call.prompt.contains("planPrompt") {
            return MockRunnerReply::Immediate {
                reply: json!({
                    "planTitle": "실시간 중재자 계획 수립",
                    "recommendedMode": "dag",
                    "citedPaths": ["src/discussion/engine.rs#L1-L20", "src/discussion/routes.rs#L65-L90"],
                    "planPrompt": "1단계: SSE 스트림 구축\n2단계: 취소 전파 검증"
                })
                .to_string(),
                emit_live_thinking: true,
            };
        }
        MockRunnerReply::Immediate {
            reply: if call_idx >= 5 {
                "[DEBATE_STATUS: CONCLUDED]\n최종 결론 [engine.rs](src/discussion/engine.rs#L1-L20)"
                    .to_owned()
            } else {
                format!("턴 {call_idx} [engine.rs](src/discussion/engine.rs#L1-L20)")
            },
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("라이브 계획 수립 SSE 계약 테스트")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    assert_plan_handoff_sse_sequence(addr, &token, sid).await?;

    // Existing synchronous POST /plan-handoff keeps exact 8-field shape (including persisted planId).
    let (sync_status, sync_body) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/plan-handoff"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(sync_status, StatusCode::OK);
    assert_eq!(sync_body.as_object().map(serde_json::Map::len), Some(8));
    assert!(
        sync_body["planId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

async fn assert_plan_handoff_sse_sequence(
    addr: std::net::SocketAddr,
    token: &str,
    sid: &str,
) -> TestResult {
    let (status, ct, raw) = post_raw_response(
        addr,
        &format!("/v1/discussions/{sid}/plan-handoff/stream"),
        token,
        Some(r#"{"additionalInstructions":"단계별로 검증 게이트를 포함하세요."}"#),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert!(ct.starts_with("text/event-stream"));

    let frames = parse_sse_frames(&raw)?;
    assert_eq!(frames.len(), 3);
    assert_eq!(frames[0].0, "started");
    assert_eq!(frames[1].0, "live_event");
    assert_eq!(frames[2].0, "done");

    let started = &frames[0].1;
    let started_run_id = started["runId"].as_str().ok_or("missing started.runId")?;
    assert!(!started_run_id.is_empty());
    assert_eq!(started["sessionId"], sid);
    assert_eq!(started["moderatorModel"], "gpt-6.2-astra");
    assert_eq!(started["effect"], "high");
    assert_eq!(started["turnCount"], 6);
    assert_eq!(
        started["citedPaths"],
        json!(["src/discussion/engine.rs#L1-L20"])
    );
    assert!(started["promptChars"].as_u64().is_some_and(|n| n > 0));
    assert!(started["startedAtMs"].as_i64().is_some_and(|n| n > 0));

    let live = &frames[1].1;
    assert_eq!(live["sessionId"], sid);
    assert_eq!(live["runId"], started_run_id);
    assert!(live["elapsedMs"].as_u64().is_some());
    assert_eq!(live["event"]["actionKind"], "thinking");
    assert_eq!(live["event"]["actionLabel"], "핵심 쟁점 검토 중");
    assert_eq!(live["event"]["reasoningSummary"], "추론 요약");

    let done = &frames[2].1;
    assert_eq!(done.as_object().map(serde_json::Map::len), Some(8));
    assert!(done["planId"].as_str().is_some_and(|id| !id.is_empty()));
    assert_eq!(done["sessionId"], sid);
    assert_eq!(done["moderatorModel"], "gpt-6.2-astra");
    assert_eq!(done["planTitle"], "실시간 중재자 계획 수립");
    assert_eq!(done["recommendedMode"], "dag");
    assert_eq!(
        done["planPrompt"],
        "1단계: SSE 스트림 구축\n2단계: 취소 전파 검증"
    );
    assert_eq!(
        done["citedPaths"],
        json!([
            "src/discussion/engine.rs#L1-L20",
            "src/discussion/routes.rs#L65-L90"
        ])
    );
    assert!(done["generatedAtMs"].as_i64().is_some_and(|n| n > 0));
    Ok(())
}

#[tokio::test]
async fn plan_handoff_stream_cancels_runner_on_disconnect_and_emits_error_on_failure() -> TestResult
{
    let dir = TempDir::create("discussion-plan-stream-cancel-err")?;
    let hold_started = Arc::new(Notify::new());
    let hold_started_ref = Arc::clone(&hold_started);
    let plan_attempt = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let plan_attempt_ref = Arc::clone(&plan_attempt);

    let runner = MockRunnerServer::start(move |call_idx, call| {
        if call.prompt.contains("[OUTPUT CONTRACT]") && call.prompt.contains("planPrompt") {
            let attempt = plan_attempt_ref.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if attempt == 0 {
                return MockRunnerReply::HoldUntilCancelled {
                    notify_started: Arc::clone(&hold_started_ref),
                };
            }
            return MockRunnerReply::StreamTextPreviewThenFail {
                text_preview: "{\"planTitle\":\"부분 초안\"}".to_owned(),
                reasoning_summary: "실패 전 추론".to_owned(),
                diagnostic: "cli execution timed out".to_owned(),
            };
        }
        MockRunnerReply::Immediate {
            reply: if call_idx >= 5 {
                "[DEBATE_STATUS: CONCLUDED]\n완료".to_owned()
            } else {
                format!("턴 {call_idx}")
            },
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload(
            "스트림 연결 해제 취소 및 실패 이벤트 테스트",
        )),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    assert_disconnect_cancels_runner(addr, &token, sid, &hold_started, &runner).await?;
    assert_failure_emits_sse_error(addr, &token, sid).await?;

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;

    assert_plan_handoff_stream_completed_text_preview_fallback().await
}

async fn assert_disconnect_cancels_runner(
    addr: std::net::SocketAddr,
    token: &str,
    sid: &str,
    hold_started: &Arc<Notify>,
    runner: &MockRunnerServer,
) -> TestResult {
    let mut stream = TcpStream::connect(addr).await?;
    let req = format!(
        "POST /v1/discussions/{sid}/plan-handoff/stream HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nAccept: text/event-stream\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{{}}"
    );
    stream.write_all(req.as_bytes()).await?;

    let mut head_and_first = Vec::new();
    let mut chunk = [0_u8; 1024];
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            head_and_first.extend_from_slice(&chunk[..n]);
            let text = String::from_utf8_lossy(&head_and_first);
            if text.contains("event: started") && text.contains("startedAtMs") {
                break;
            }
        }
        hold_started.notified().await;
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await??;

    drop(stream);

    let mut cancelled = false;
    for _ in 0..50 {
        if let Ok(guard) = runner.cancelled_runs.lock()
            && !guard.is_empty()
        {
            cancelled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        cancelled,
        "expected runner_client.cancel_run after SSE client disconnect"
    );
    Ok(())
}

async fn assert_failure_emits_sse_error(
    addr: std::net::SocketAddr,
    token: &str,
    sid: &str,
) -> TestResult {
    let (err_status, err_ct, err_raw) = post_raw_response(
        addr,
        &format!("/v1/discussions/{sid}/plan-handoff/stream"),
        token,
        Some("{}"),
    )
    .await?;
    assert_eq!(err_status, StatusCode::OK);
    assert!(err_ct.starts_with("text/event-stream"));
    let err_frames = parse_sse_frames(&err_raw)?;
    assert!(err_frames.iter().any(|(ev, _)| ev == "started"));
    assert!(err_frames.iter().any(|(ev, _)| ev == "live_event"));
    assert!(!err_frames.iter().any(|(ev, _)| ev == "done"));
    let error_frame = err_frames
        .iter()
        .find(|(ev, _)| ev == "error")
        .ok_or("missing error SSE frame")?;
    assert_eq!(error_frame.1["sessionId"], sid);
    assert_eq!(error_frame.1["code"], "CLI_TIMEOUT");
    assert_eq!(error_frame.1["message"], "cli execution timed out");
    assert_eq!(error_frame.1["retryable"], false);
    Ok(())
}

async fn assert_plan_handoff_stream_completed_text_preview_fallback() -> TestResult {
    let dir = TempDir::create("discussion-plan-stream-preview-fallback")?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mock_addr = listener.local_addr()?;
    let mock_stop = CancellationToken::new();
    let mock_server = spawn_preview_fallback_mock_server(listener, mock_stop.clone());

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(mock_addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("빈 reply 스트림 프리뷰 폴백 테스트")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let (status, ct, raw) = post_raw_response(
        addr,
        &format!("/v1/discussions/{sid}/plan-handoff/stream"),
        &token,
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert!(ct.starts_with("text/event-stream"));
    let frames = parse_sse_frames(&raw)?;
    let done = frames
        .iter()
        .find(|(ev, _)| ev == "done")
        .ok_or("expected done event from text_preview fallback")?;
    assert_eq!(done.1["planTitle"], "프리뷰 폴백 계획");
    assert_eq!(done.1["recommendedMode"], "swarm");
    assert_eq!(done.1["planPrompt"], "프리뷰에서 복원된 실행 프롬프트");
    assert_eq!(
        done.1["citedPaths"],
        json!(["crates/backend/src/lib.rs#L10"])
    );

    mock_stop.cancel();
    let _ = mock_server.await;
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

fn spawn_preview_fallback_mock_server(
    listener: TcpListener,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut call_num = 0_usize;
        loop {
            tokio::select! {
                () = stop.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((socket, _)) = accepted else { break; };
                    let idx = call_num;
                    call_num += 1;
                    tokio::spawn(serve_preview_fallback_conn(socket, idx));
                }
            }
        }
    })
}

async fn serve_preview_fallback_conn(mut socket: TcpStream, idx: usize) {
    use std::fmt::Write as _;

    let mut buf = Vec::new();
    let mut tmp = [0_u8; 4096];
    let header_end = loop {
        let Ok(n) = socket.read(&mut tmp).await else {
            return;
        };
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]);
    let content_len = head
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while buf.len() < header_end + 4 + content_len {
        let Ok(n) = socket.read(&mut tmp).await else {
            return;
        };
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let Ok(parsed) =
        serde_json::from_slice::<Value>(&buf[header_end + 4..header_end + 4 + content_len])
    else {
        return;
    };
    let run_id = parsed["run_id"].as_str().unwrap_or("run-1").to_owned();
    let is_handoff = parsed["prompt"]
        .as_str()
        .is_some_and(|p| p.contains("planPrompt"));
    let started = json!({
        "run_id": run_id,
        "provider": parsed["provider"],
        "model_id": parsed["model_id"],
        "effect": parsed["effect"],
        "workspace_bound": false,
        "web_search_enabled": false,
    });
    let mut payload = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\nevent: started\ndata: {started}\n\n"
    );
    if is_handoff {
        let preview_json = json!({
            "planTitle": "프리뷰 폴백 계획",
            "recommendedMode": "swarm",
            "citedPaths": ["crates/backend/src/lib.rs#L10"],
            "planPrompt": "프리뷰에서 복원된 실행 프롬프트"
        })
        .to_string();
        let live = json!({
            "sequence": 1,
            "event_type": "item.updated",
            "item_type": "agent_message",
            "status": "ACTIVE",
            "action_kind": "writing",
            "action_label": "초안 구조화 중",
            "detail": null,
            "reasoning_summary": null,
            "text_preview": preview_json,
        });
        let _ = write!(payload, "event: cli_event\ndata: {live}\n\n");
    }
    let reply = if is_handoff {
        Value::Null
    } else if idx >= 5 {
        Value::String("[DEBATE_STATUS: CONCLUDED]\n완료".to_owned())
    } else {
        Value::String(format!("턴 {idx}"))
    };
    let final_ev = json!({
        "run_id": run_id,
        "provider": parsed["provider"],
        "model_id": parsed["model_id"],
        "effect": parsed["effect"],
        "workspace_bound": false,
        "execution_status": "completed",
        "error_code": null,
        "diagnostic": null,
        "exit_code": 0,
        "reply": reply,
        "reasoning_summary": null,
        "events": [],
        "latency_ms": 10,
    });
    let _ = write!(payload, "event: final\ndata: {final_ev}\n\n");
    let _ = socket.write_all(payload.as_bytes()).await;
    let _ = socket.shutdown().await;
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
    let verify_conn = Connection::open(&db_path)?;
    let ver: i32 = verify_conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    assert_eq!(ver, 8);
    assert!(store.list_sessions(None)?.is_empty());
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn commit_order_intervention_holds_epoch_completion_and_next_epoch_followup() -> TestResult {
    let dir = TempDir::create("discussion-commit-order-int")?;
    let mod_started = Arc::new(Notify::new());
    let release_mod = Arc::new(Notify::new());
    let mod_started_ref = Arc::clone(&mod_started);
    let release_mod_ref = Arc::clone(&release_mod);

    let runner = MockRunnerServer::start(move |call_idx, _| match call_idx {
        5 => MockRunnerReply::HoldUntilReleased {
            notify_started: Arc::clone(&mod_started_ref),
            release: Arc::clone(&release_mod_ref),
            reply: "[DEBATE_STATUS: CONCLUDED]\n1차 잠정 결론".to_owned(),
        },
        8 => MockRunnerReply::Immediate {
            reply: "[DEBATE_STATUS: CONCLUDED]\n추가 조건 반영 후 1회차 최종 정리".to_owned(),
            emit_live_thinking: false,
        },
        12 => MockRunnerReply::Immediate {
            reply: "[DEBATE_STATUS: CONCLUDED]\n2회차 후속 최종 정리".to_owned(),
            emit_live_thinking: false,
        },
        _ => MockRunnerReply::Immediate {
            reply: format!("단계 {call_idx} 응답"),
            emit_live_thinking: false,
        },
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let mut create_payload = sample_create_payload("커밋 순서 개입 직렬화");
    create_payload["maxRounds"] = json!(2);
    let (create_status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&create_payload),
    )
    .await?;
    assert_eq!(create_status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing sid")?;

    // Wait until Moderator synthesis step (call_idx 5) is in-flight!
    tokio::time::timeout(Duration::from_secs(3), mod_started.notified()).await?;

    // Commit current_epoch intervention in SQLite BEFORE Moderator commits completion.
    let (int_status, int_body) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({
            "text": "보안 감사 기준도 반드시 포함해주세요.",
            "requestId": "req-current-1"
        })),
    )
    .await?;
    assert_eq!(int_status, StatusCode::OK);
    assert_eq!(int_body["pendingInterventionsCount"], 1);
    assert_eq!(
        int_body["lastInterventionReceipt"]["requestId"],
        "req-current-1"
    );
    assert_eq!(int_body["lastInterventionReceipt"]["assignedEpoch"], 1);
    assert_eq!(
        int_body["lastInterventionReceipt"]["disposition"],
        "current_epoch"
    );
    assert!(
        int_body["lastInterventionReceipt"]["summaryHeadline"]
            .as_str()
            .is_some_and(|s| s.contains("1회차에 저장했습니다"))
    );

    // Idempotent replay of same requestId returns exact stored receipt without duplicating!
    let (replay_status, replay_body) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({
            "text": "보안 감사 기준도 반드시 포함해주세요.",
            "requestId": "req-current-1"
        })),
    )
    .await?;
    assert_eq!(replay_status, StatusCode::OK);
    assert_eq!(replay_body["pendingInterventionsCount"], 1);
    assert_eq!(
        replay_body["lastInterventionReceipt"]["requestId"],
        "req-current-1"
    );

    // Release Moderator: it MUST hold completion, consume intervention into Human turn,
    // and run A -> B -> Moderator review steps before committing Epoch 1!
    release_mod.notify_waiters();
    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let (_, epoch1_done) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(epoch1_done["status"], "completed");
    assert_eq!(epoch1_done["pendingInterventionsCount"], 0);
    // 6 initial + 1 human + 3 review steps (A, B, Moderator) = 10 turns
    assert_eq!(epoch1_done["turns"].as_array().map(Vec::len), Some(10));
    assert_eq!(epoch1_done["turns"][6]["role"], "human");
    assert_eq!(epoch1_done["turns"][6]["isSteering"], true);
    assert_eq!(
        epoch1_done["epochCompletions"].as_array().map(Vec::len),
        Some(1)
    );
    assert_eq!(epoch1_done["latestCompletion"]["epochNumber"], 1);
    assert_eq!(epoch1_done["latestCompletion"]["conclusionTurnSeq"], 10);
    assert_eq!(
        epoch1_done["latestCompletion"]["terminationReason"],
        "converged"
    );
    assert_eq!(
        epoch1_done["latestCompletion"]["consensusOutcome"],
        "explicit_consensus"
    );
    assert_eq!(
        epoch1_done["latestCompletion"]["hasConcreteDisagreement"],
        false
    );
    assert_eq!(
        epoch1_done["latestCompletion"]["summaryHeadline"],
        "토론 종료 — ‘커밋 순서 개입 직렬화’의 1회차 최종 정리가 확정되었습니다."
    );

    // Post-completion intervention lands in next_epoch (Epoch 2)!
    let (next_status, next_body) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({
            "text": "2회차 비용 분석도 이어서 진행해주세요.",
            "requestId": "req-next-2"
        })),
    )
    .await?;
    assert_eq!(next_status, StatusCode::OK);
    assert_eq!(next_body["status"], "running");
    assert_eq!(next_body["lastInterventionReceipt"]["assignedEpoch"], 2);
    assert_eq!(
        next_body["lastInterventionReceipt"]["disposition"],
        "next_epoch"
    );
    assert!(
        next_body["lastInterventionReceipt"]["summaryHeadline"]
            .as_str()
            .is_some_and(|s| s.contains("후속(2회차)에 저장했습니다"))
    );

    let _frames2 =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, epoch2_done) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(epoch2_done["status"], "completed");
    assert_eq!(
        epoch2_done["epochCompletions"].as_array().map(Vec::len),
        Some(2)
    );
    assert_eq!(epoch2_done["latestCompletion"]["epochNumber"], 2);
    assert_eq!(epoch2_done["latestCompletion"]["conclusionTurnSeq"], 15);

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn max_rounds_disagreement_prompts_extension_and_handles_approve_or_decline() -> TestResult {
    let dir = TempDir::create("discussion-extension-decision")?;
    let runner = MockRunnerServer::start(|call_idx, call| {
        if call.prompt.contains("승인 연장") {
            match call_idx {
                5 => {
                    assert!(
                        call.prompt.contains("[DEBATE_STATUS: CONTINUE_ROUND]"),
                        "final synthesis prompt at max_rounds must allow CONTINUE_ROUND"
                    );
                    MockRunnerReply::Immediate {
                        reply: "[DEBATE_STATUS: CONTINUE_ROUND]\n[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]\n## 최종(잠정) 권고안\n- 기본 API 형태 합의\n\n## 남은 이견\n- SQLite WAL vs Redis 캐시 정합성 미해결\n\n## 다음 라운드 표적 검증 질문\n- A/B 각각 WAL 직렬화 근거를 제출하라".to_owned(),
                        emit_live_thinking: false,
                    }
                }
                8 => MockRunnerReply::Immediate {
                    reply: "[DEBATE_STATUS: CONCLUDED]\n## 최종 권고안\n- SQLite IMMEDIATE 직렬화로 확정\n\n## 남은 이견\n없음".to_owned(),
                    emit_live_thinking: false,
                },
                _ => MockRunnerReply::Immediate {
                    reply: format!("연장 테스트 턴 {call_idx}"),
                    emit_live_thinking: false,
                },
            }
        } else {
            match call_idx {
                14 => MockRunnerReply::Immediate {
                    reply: "## 잠정 정리\n- 인터페이스 초안 정리\n\n## 남은 이견\n- 비동기 타임아웃 상한 미합의".to_owned(),
                    emit_live_thinking: false,
                },
                _ => MockRunnerReply::Immediate {
                    reply: format!("거절 테스트 턴 {call_idx}"),
                    emit_live_thinking: false,
                },
            }
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    // 1) Approve flow
    let mut approve_req = sample_create_payload("승인 연장");
    approve_req["maxRounds"] = json!(2);
    let (_, created_app) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&approve_req),
    )
    .await?;
    let sid_app = created_app["sessionId"].as_str().ok_or("missing sid_app")?;
    let frames_app =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid_app}/stream"), &token).await?;
    assert_eq!(
        frames_app
            .iter()
            .rfind(|(e, _)| e == "done")
            .map(|d| d.1["status"].as_str()),
        Some(Some("partial"))
    );
    let (_, paused_app) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid_app}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(paused_app["status"], "partial");
    assert_eq!(paused_app["stoppedByUser"], false);
    assert_eq!(paused_app["pendingExtension"]["epochNumber"], 1);
    assert_eq!(paused_app["pendingExtension"]["suggestedExtraRounds"], 1);
    assert_eq!(
        paused_app["pendingExtension"]["triggerKind"],
        "max_rounds_disagreement"
    );
    assert!(
        paused_app["pendingExtension"]["reason"]
            .as_str()
            .is_some_and(|r| r.contains("SQLite WAL"))
    );
    assert_eq!(
        paused_app["epochCompletions"].as_array().map(Vec::len),
        Some(0)
    );

    let (ext_ok_status, extended) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid_app}/extension-decision"),
        Some(&token),
        Some(&json!({ "approve": true, "extraRounds": 1 })),
    )
    .await?;
    assert_eq!(ext_ok_status, StatusCode::OK);
    assert_eq!(extended["status"], "running");
    assert_eq!(extended["maxRounds"], 3);
    assert!(extended["pendingExtension"].is_null());

    let _frames_ext =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid_app}/stream"), &token).await?;
    let (_, converged_app) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid_app}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(converged_app["status"], "completed");
    assert_eq!(
        converged_app["latestCompletion"]["terminationReason"],
        "converged"
    );
    assert_eq!(
        converged_app["latestCompletion"]["consensusOutcome"],
        "explicit_consensus"
    );
    assert_eq!(
        converged_app["latestCompletion"]["hasConcreteDisagreement"],
        false
    );
    assert_eq!(converged_app["latestCompletion"]["conclusionTurnSeq"], 9);

    // 2) Decline flow
    let mut decline_req = sample_create_payload("거절 확정");
    decline_req["maxRounds"] = json!(2);
    let (_, created_dec) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&decline_req),
    )
    .await?;
    let sid_dec = created_dec["sessionId"].as_str().ok_or("missing sid_dec")?;
    let _ =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid_dec}/stream"), &token).await?;
    let (dec_status, declined) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid_dec}/extension-decision"),
        Some(&token),
        Some(&json!({ "approve": false })),
    )
    .await?;
    assert_eq!(dec_status, StatusCode::OK);
    assert_eq!(declined["status"], "completed");
    assert!(declined["pendingExtension"].is_null());
    assert_eq!(
        declined["latestCompletion"]["terminationReason"],
        "max_rounds_reached"
    );
    assert_eq!(
        declined["latestCompletion"]["consensusOutcome"],
        "remaining_disagreement"
    );
    assert_eq!(
        declined["latestCompletion"]["hasConcreteDisagreement"],
        true
    );
    assert_eq!(declined["latestCompletion"]["conclusionTurnSeq"], 6);
    assert_eq!(
        declined["latestCompletion"]["summaryHeadline"],
        "최대 라운드 종료 — ‘거절 확정’이 최대 라운드에 도달했습니다. 최종 정리에서 합의한 사항과 남은 핵심 이견을 확인하세요."
    );

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn explicit_conclusion_at_max_rounds_completes_without_extension_prompt() -> TestResult {
    // Regression: a Moderator that explicitly concluded while handing remaining disagreement to
    // implementation was overridden by text heuristics and pushed into an extension prompt.
    let dir = TempDir::create("discussion-explicit-conclusion-at-cap")?;
    let runner = MockRunnerServer::start(|call_idx, _call| MockRunnerReply::Immediate {
        reply: if call_idx == 5 {
            "중재자 최종 판정입니다.\n\n[DEBATE_STATUS: CONCLUDED]\n[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]\n\n## 최종 권고안\n- SQLite IMMEDIATE 직렬화\n\n## 남은 이견\n- 캐시 무효화 주기는 구현 단계에서 결정".to_owned()
        } else {
            format!("명시 종결 테스트 턴 {call_idx}")
        },
        emit_live_thinking: false,
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let mut req = sample_create_payload("명시 종결");
    req["maxRounds"] = json!(2);
    let (_, created) = http_json(addr, "POST", "/v1/discussions", Some(&token), Some(&req)).await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, done) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(done["status"], "completed");
    assert!(done["pendingExtension"].is_null());
    assert_eq!(done["latestCompletion"]["terminationReason"], "converged");
    assert_eq!(
        done["latestCompletion"]["consensusOutcome"],
        "remaining_disagreement"
    );
    assert_eq!(done["latestCompletion"]["hasConcreteDisagreement"], true);

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn plan_history_persists_sync_stream_and_patch_launches() -> TestResult {
    let dir = TempDir::create("discussion-plan-history")?;
    let runner = start_handoff_mock_runner().await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("계획 이력 영속화 검증")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sid")?;
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let (sync_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/plan-handoff"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(sync_status, StatusCode::OK);

    let (stream_status, _, _) = post_raw_response(
        addr,
        &format!("/v1/discussions/{sid}/plan-handoff/stream"),
        &token,
        Some("{}"),
    )
    .await?;
    assert_eq!(stream_status, StatusCode::OK);

    let (_, with_plans) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    let plan_history = with_plans["planHistory"]
        .as_array()
        .ok_or("missing planHistory")?;
    assert_eq!(plan_history.len(), 2);
    let newest_plan_id = plan_history[0]["planId"]
        .as_str()
        .ok_or("missing planId")?
        .to_owned();

    let (patch_status, patched) = http_json(
        addr,
        "PATCH",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        Some(&json!({
            "planLaunch": {
                "planId": newest_plan_id,
                "runId": "exec-dag-101",
                "executionMode": "dag",
                "title": "DAG Wave Launch"
            }
        })),
    )
    .await?;
    assert_eq!(patch_status, StatusCode::OK);
    assert_eq!(
        patched["planHistory"][0]["launches"][0]["runId"],
        "exec-dag-101"
    );
    assert_eq!(
        patched["planHistory"][0]["launches"][0]["executionMode"],
        "dag"
    );

    let (_, list_resp) = http_json(addr, "GET", "/v1/discussions", Some(&token), None).await?;
    assert_eq!(list_resp["sessions"][0]["planCount"], 2);

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn plan_handoff_stream_sanitizes_directives_and_store_repairs_legacy_json_plan_history()
-> TestResult {
    let dir = TempDir::create("discussion-plan-directive-repair")?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mock_addr = listener.local_addr()?;
    let mock_stop = CancellationToken::new();
    let mock_server = spawn_directive_handoff_mock_server(listener, mock_stop.clone());

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(mock_addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("지시어 제거 및 레거시 JSON 복구")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    assert_directive_stream_sanitized(addr, &token, sid).await?;
    assert_legacy_plan_history_repaired(dir.path(), addr, &token, sid).await?;

    mock_stop.cancel();
    let _ = mock_server.await;
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

async fn assert_directive_stream_sanitized(
    addr: std::net::SocketAddr,
    token: &str,
    sid: &str,
) -> TestResult {
    let (status, ct, raw) = post_raw_response(
        addr,
        &format!("/v1/discussions/{sid}/plan-handoff/stream"),
        token,
        Some("{}"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert!(ct.starts_with("text/event-stream"));

    let frames = parse_sse_frames(&raw)?;
    let live_frames: Vec<&Value> = frames
        .iter()
        .filter(|(ev, _)| ev == "live_event")
        .map(|(_, data)| data)
        .collect();
    assert_eq!(live_frames.len(), 2);
    assert!(live_frames[0]["event"]["textPreview"].is_null());
    let second_preview = live_frames[1]["event"]["textPreview"]
        .as_str()
        .ok_or("missing sanitized textPreview")?;
    assert!(!second_preview.contains("::browser-complete"));
    assert!(second_preview.contains("\"planTitle\""));

    let done = frames
        .iter()
        .find(|(ev, _)| ev == "done")
        .map(|(_, data)| data)
        .ok_or("missing done SSE frame")?;
    assert_eq!(done["planTitle"], "중재자 브리핑 기반 계획");
    assert_eq!(done["recommendedMode"], "swarm");
    assert_eq!(
        done["citedPaths"],
        json!(["crates/heterarchy-orchestration-backend/src/discussion/handoff.rs#L1"])
    );
    let done_prompt = done["planPrompt"]
        .as_str()
        .ok_or("missing done planPrompt")?;
    assert!(done_prompt.starts_with("## 1. 목표"));
    assert!(!done_prompt.contains("::browser-complete"));
    assert!(!done_prompt.contains("\"planTitle\""));
    Ok(())
}

async fn assert_legacy_plan_history_repaired(
    data_dir: &std::path::Path,
    addr: std::net::SocketAddr,
    token: &str,
    sid: &str,
) -> TestResult {
    let db_path = data_dir.join("discussions.sqlite3");
    let raw_legacy_blob = r###"중재자 스킬을 적용해 합의된 계약과 열린 설계 선택을 구분하겠습니다.

::browser-complete{title="확인한 로컬 열람 제한"}

{
  "planTitle": "레거시 JSON 복구 제목",
  "recommendedMode": "swarm",
  "citedPaths": [
    "crates/heterarchy-orchestration-backend/src/discussion/store.rs#L2669"
  ],
  "planPrompt": "## 1. 목표\n- SQLite readback 복구\n\n## 2. 검증\n- 단위 테스트 통과"
}"###;
    let clean_doc_with_example = "## 1. 구현 가이드\n- 파서는 `\"planTitle\"`과 `\"planPrompt\"` 키를 처리한다.\n```json\n{\"planTitle\": \"예시\", \"planPrompt\": \"## ...\"}\n```\n## 2. 검증\n- cargo test";
    {
        let conn = Connection::open(&db_path)?;
        let insert_sql = r"
            INSERT INTO discussion_plan_history (
                session_id, plan_id, plan_title, plan_prompt, recommended_mode,
                moderator_model, cited_paths_json, generated_at_ms, launches_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, '[]')
            ";
        conn.execute(
            insert_sql,
            rusqlite::params![
                sid,
                "plan-legacy-raw-json",
                "이전 fallback 제목",
                raw_legacy_blob,
                "dag",
                "gpt-6.2-astra",
                "[]",
                1_700_000_999_999_i64,
            ],
        )?;
        conn.execute(
            insert_sql,
            rusqlite::params![
                sid,
                "plan-clean-with-example",
                "정상 마크다운 계획",
                clean_doc_with_example,
                "dag",
                "gpt-6.2-astra",
                "[\"crates/heterarchy-orchestration-backend/src/discussion/handoff.rs\"]",
                1_700_000_999_500_i64,
            ],
        )?;
    }

    let (_, session_first) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(token),
        None,
    )
    .await?;
    let (_, session_second) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(token),
        None,
    )
    .await?;
    assert_eq!(session_first["planHistory"], session_second["planHistory"]);

    let history = session_first["planHistory"]
        .as_array()
        .ok_or("missing repaired planHistory")?;
    assert_eq!(history.len(), 3);
    let legacy = history
        .iter()
        .find(|item| item["planId"] == "plan-legacy-raw-json")
        .ok_or("missing legacy raw JSON row")?;
    assert_eq!(legacy["planTitle"], "레거시 JSON 복구 제목");
    assert_eq!(legacy["recommendedMode"], "swarm");
    assert_eq!(
        legacy["citedPaths"],
        json!(["crates/heterarchy-orchestration-backend/src/discussion/store.rs#L2669"])
    );
    let repaired_prompt = legacy["planPrompt"]
        .as_str()
        .ok_or("missing repaired planPrompt")?;
    assert!(repaired_prompt.starts_with("## 1. 목표\n- SQLite readback 복구"));
    assert!(!repaired_prompt.contains("\"planTitle\""));
    assert!(!repaired_prompt.contains("::browser-complete"));

    let clean = history
        .iter()
        .find(|item| item["planId"] == "plan-clean-with-example")
        .ok_or("missing clean markdown row")?;
    assert_eq!(clean["planTitle"], "정상 마크다운 계획");
    assert_eq!(clean["planPrompt"], clean_doc_with_example);
    Ok(())
}

fn spawn_directive_handoff_mock_server(
    listener: TcpListener,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut call_num = 0_usize;
        loop {
            tokio::select! {
                () = stop.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((socket, _)) = accepted else { break; };
                    let idx = call_num;
                    call_num += 1;
                    tokio::spawn(serve_directive_handoff_conn(socket, idx));
                }
            }
        }
    })
}

async fn read_mock_http_json(socket: &mut TcpStream) -> Option<Value> {
    let mut buf = Vec::new();
    let mut tmp = [0_u8; 4096];
    let header_end = loop {
        let n = socket.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]);
    let content_len = head
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while buf.len() < header_end + 4 + content_len {
        let n = socket.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    serde_json::from_slice::<Value>(&buf[header_end + 4..header_end + 4 + content_len]).ok()
}

async fn serve_directive_handoff_conn(mut socket: TcpStream, idx: usize) {
    use std::fmt::Write as _;

    let Some(parsed) = read_mock_http_json(&mut socket).await else {
        return;
    };
    let run_id = parsed["run_id"].as_str().unwrap_or("run-1").to_owned();
    let is_handoff = parsed["prompt"]
        .as_str()
        .is_some_and(|p| p.contains("planPrompt"));
    let started = json!({
        "run_id": run_id,
        "provider": parsed["provider"],
        "model_id": parsed["model_id"],
        "effect": parsed["effect"],
        "workspace_bound": false,
        "web_search_enabled": false,
    });
    let mut payload = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\nevent: started\ndata: {started}\n\n"
    );
    if is_handoff {
        let live1 = json!({
            "sequence": 1,
            "event_type": "item.updated",
            "item_type": "agent_message",
            "status": "ACTIVE",
            "action_kind": "writing",
            "action_label": "지시어 포함 스트림",
            "detail": null,
            "reasoning_summary": null,
            "text_preview": "::browser-complete{title=\"확인한 로컬 열람 제한\"}",
        });
        let live2 = json!({
            "sequence": 2,
            "event_type": "item.updated",
            "item_type": "agent_message",
            "status": "ACTIVE",
            "action_kind": "writing",
            "action_label": "초안 작성 중",
            "detail": null,
            "reasoning_summary": null,
            "text_preview": "::browser-complete{title=\"최종 검토\"}\n\n{\"planTitle\":\"부분\",\"planPrompt\":\"## 1. 초안\"}",
        });
        let _ = write!(payload, "event: cli_event\ndata: {live1}\n\n");
        let _ = write!(payload, "event: cli_event\ndata: {live2}\n\n");
    }
    let reply = if is_handoff {
        r###"중재자 분석을 완료했습니다.

::browser-complete{title="확인한 로컬 열람 제한"}

```json
{
  "planTitle": "중재자 브리핑 기반 계획",
  "recommendedMode": "swarm",
  "citedPaths": ["crates/heterarchy-orchestration-backend/src/discussion/handoff.rs#L1"],
  "planPrompt": "## 1. 목표\n- 지시어 제거 및 본문 추출"
}
```"###
            .to_owned()
    } else if idx >= 5 {
        "[DEBATE_STATUS: CONCLUDED]\n완료".to_owned()
    } else {
        format!("턴 {idx}")
    };
    let final_ev = json!({
        "run_id": run_id,
        "provider": parsed["provider"],
        "model_id": parsed["model_id"],
        "effect": parsed["effect"],
        "workspace_bound": false,
        "execution_status": "completed",
        "error_code": null,
        "diagnostic": null,
        "exit_code": 0,
        "reply": reply,
        "reasoning_summary": null,
        "events": [],
        "latency_ms": 10,
    });
    let _ = write!(payload, "event: final\ndata: {final_ev}\n\n");
    let _ = socket.write_all(payload.as_bytes()).await;
    let _ = socket.shutdown().await;
}

async fn get_discussion(addr: std::net::SocketAddr, token: &str, sid: &str) -> TestResult<Value> {
    let (status, body) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(token),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    Ok(body)
}

fn phase_attr_count(session: &Value, phase_id: &str) -> TestResult<usize> {
    Ok(session["stepAttributions"]
        .as_array()
        .ok_or("missing step attributions")?
        .iter()
        .filter(|a| a["phaseId"] == phase_id)
        .count())
}

/// Live incident regression: a moderator `PhasePlan` that fails (here: context validation, which
/// must also be repair-eligible) pauses with the surfaced error and persisted accounting, and a
/// session whose Phase 2 turn lost its attribution (pre-fix data) resumes by re-running Phase 2
/// as a new step even though every existing step is `completed`.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_rejected_moderator_plan_surfaces_error_and_resume_reruns_phase_two()
-> TestResult {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = TempDir::create("discussion-multiparty-phase2-resume")?;
    let broken = Arc::new(AtomicBool::new(true));
    let broken_ref = Arc::clone(&broken);
    let runner = MockRunnerServer::start(move |_, call| {
        let is_repair = call.prompt.contains("[FORMAT REPAIR");
        let seat_a_opening = call.prompt.contains("단계: phase_1_opening")
            && (call.prompt.contains("participantId: seat-a")
                || call.prompt.contains("참가자: seat-a"));
        let reply = if seat_a_opening {
            if is_repair {
                "Repaired opening\n```heterarchy-discussion-json\n{\"claims\": []}\n```".to_owned()
            } else {
                "Opening without the structured block".to_owned()
            }
        } else if call.prompt.contains("단계: phase_2_issue_structuring")
            && broken_ref.load(Ordering::SeqCst)
        {
            // Parses, but fails `validate_phase_plan_before_dispatch` (no issues).
            "Moderator plan\n```heterarchy-discussion-json\n{\"issues\": [], \"assignments\": []}\n```"
                .to_owned()
        } else {
            multiparty_contract_reply(&call.prompt, false)
        };
        MockRunnerReply::Immediate {
            reply,
            emit_live_thinking: false,
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&multiparty_contract_payload()?),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"]
        .as_str()
        .ok_or("missing session")?
        .to_owned();
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let paused = get_discussion(addr, &token, &sid).await?;
    assert_eq!(paused["status"], "partial");
    assert_eq!(paused["pauseReason"], "review_required");
    assert!(
        paused["unavailableMessage"]
            .as_str()
            .ok_or("missing pause message")?
            .contains("PhasePlan must declare at least one structured issue"),
        "pause reason must surface the validation error: {}",
        paused["unavailableMessage"]
    );
    // The validation failure was eligible for exactly one bounded repair, and the moderator call
    // plus the repair are durable in the budget (not only in the worker's memory): 2 openings +
    // seat-a repair + moderator + moderator repair.
    assert_eq!(paused["budget"]["formatRepairCallsUsed"], 2);
    assert_eq!(paused["budget"]["generalCallsUsed"], 5);
    // A successful debater repair is stored as the transcript text, so a reload re-parses the
    // exact envelope the live run accepted.
    let a_attr = paused["turnAttributions"]
        .as_array()
        .ok_or("missing turn attributions")?
        .iter()
        .find(|a| a["participantId"] == "seat-a")
        .ok_or("missing seat-a opening attribution")?;
    assert_eq!(a_attr["formatRepaired"], true);
    assert_eq!(a_attr["envelopeValid"], true);
    let a_turn = paused["turns"]
        .as_array()
        .ok_or("missing turns")?
        .iter()
        .find(|t| t["turnSeq"] == a_attr["turnSeq"])
        .ok_or("missing seat-a turn")?;
    assert!(
        a_turn["text"]
            .as_str()
            .ok_or("missing text")?
            .starts_with("Repaired opening")
    );
    let p2_attr = paused["turnAttributions"]
        .as_array()
        .ok_or("missing turn attributions")?
        .iter()
        .find(|a| a["phaseId"] == "epoch-1:phase_2_issue_structuring")
        .ok_or("rejected moderator turn attribution must be persisted at pause")?;
    assert_eq!(p2_attr["envelopeValid"], false);
    assert!(
        paused["steps"]
            .as_array()
            .ok_or("missing steps")?
            .iter()
            .all(|s| s["status"] == "completed")
    );

    // Recreate the live pre-fix state: the moderator turn keeps its step_id but its attribution
    // was never persisted.
    {
        let conn = Connection::open(dir.path().join("discussions.sqlite3"))?;
        let raw: String = conn.query_row(
            "SELECT turn_attributions_json FROM discussion_sessions WHERE session_id = ?1",
            [&sid],
            |row| row.get(0),
        )?;
        let mut attrs: Vec<Value> = serde_json::from_str(&raw)?;
        attrs.retain(|a| a["participantId"] != "moderator");
        conn.execute(
            "UPDATE discussion_sessions SET turn_attributions_json = ?1 WHERE session_id = ?2",
            rusqlite::params![serde_json::to_string(&attrs)?, sid],
        )?;
    }

    broken.store(false, Ordering::SeqCst);
    let (resume_status, resumed) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(resume_status, StatusCode::OK, "{resumed}");
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let finished = get_discussion(addr, &token, &sid).await?;
    assert_ne!(finished["status"], "running");
    assert_ne!(
        finished["status"], "partial",
        "{}",
        finished["unavailableMessage"]
    );
    assert_eq!(
        phase_attr_count(&finished, "epoch-1:phase_2_issue_structuring")?,
        2,
        "Phase 2 must re-run as one new step; the rejected turn stays in the transcript"
    );
    assert_eq!(phase_attr_count(&finished, "epoch-1:phase_1_opening")?, 2);
    assert!(
        finished["steps"]
            .as_array()
            .ok_or("missing steps")?
            .iter()
            .all(|s| s["status"] == "completed")
    );
    assert!(
        !finished["issues"]
            .as_array()
            .ok_or("missing issues")?
            .is_empty()
    );
    assert!(finished["outcomeAxes"].is_object());
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let opening_calls = calls
            .iter()
            .filter(|c| {
                c.prompt.contains("단계: phase_1_opening") && !c.prompt.contains("[FORMAT REPAIR")
            })
            .count();
        assert_eq!(
            opening_calls, 2,
            "completed Phase 1 seats must not be re-asked"
        );
    }
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

/// Phase 3 resume idempotency: after a seat's cross-review envelope is rejected (`needs_response`),
/// resume re-asks only that seat; seats that already answered are not dispatched again.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_cross_review_resume_reasks_only_the_rejected_seat() -> TestResult {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = TempDir::create("discussion-multiparty-phase3-resume")?;
    let broken = Arc::new(AtomicBool::new(true));
    let broken_ref = Arc::clone(&broken);
    let runner = MockRunnerServer::start(move |_, call| {
        let is_b =
            call.prompt.contains("participantId: seat-b") || call.prompt.contains("참가자: seat-b");
        let reply = if call.prompt.contains("[FORMAT REPAIR") && is_b {
            "Still no structured block".to_owned()
        } else if call.prompt.contains("단계: phase_2_issue_structuring") {
            let env = json!({ "issues": [{
                "issueId": "issue-1", "title": "Tradeoff", "category": "missing_evidence",
                "description": "Compare the evidence", "status": "active", "priority": 1,
                "sourceTurnSeqs": [1, 2]
            }], "assignments": [
                { "issueId": "issue-1", "participantId": "seat-a", "question": "Defend A?" },
                { "issueId": "issue-1", "participantId": "seat-b", "question": "Defend B?" }
            ] });
            format!("Plan\n```heterarchy-discussion-json\n{env}\n```")
        } else if call.prompt.contains("단계: phase_3_cross_review") {
            if is_b && broken_ref.load(Ordering::SeqCst) {
                "Cross review without the structured block".to_owned()
            } else {
                let env = json!({ "claims": [], "issueResponses": [{
                    "issueId": "issue-1", "disposition": "maintain", "summary": "Answered directly"
                }] });
                format!("Cross review\n```heterarchy-discussion-json\n{env}\n```")
            }
        } else {
            multiparty_contract_reply(&call.prompt, false)
        };
        MockRunnerReply::Immediate {
            reply,
            emit_live_thinking: false,
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&multiparty_contract_payload()?),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"]
        .as_str()
        .ok_or("missing session")?
        .to_owned();
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let paused = get_discussion(addr, &token, &sid).await?;
    assert_eq!(paused["status"], "partial");
    assert_eq!(paused["pauseReason"], "needs_response");
    assert_eq!(
        phase_attr_count(&paused, "epoch-1:phase_3_cross_review")?,
        2
    );

    broken.store(false, Ordering::SeqCst);
    let (resume_status, resumed) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(resume_status, StatusCode::OK, "{resumed}");
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let finished = get_discussion(addr, &token, &sid).await?;
    assert_ne!(
        finished["status"], "partial",
        "{}",
        finished["unavailableMessage"]
    );
    assert_eq!(
        phase_attr_count(&finished, "epoch-1:phase_3_cross_review")?,
        3
    );
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let cross_review = |seat: &str| {
            calls
                .iter()
                .filter(|c| {
                    c.prompt.contains("단계: phase_3_cross_review")
                        && !c.prompt.contains("[FORMAT REPAIR")
                        && (c.prompt.contains(&format!("participantId: {seat}"))
                            || c.prompt.contains(&format!("참가자: {seat}")))
                })
                .count()
        };
        assert_eq!(
            cross_review("seat-a"),
            1,
            "answered seat must not be re-asked"
        );
        assert_eq!(cross_review("seat-b"), 2);
    }
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

/// Runner double for unknown-attempt recovery: `/healthz` reports `boot_id`, cancel answers
/// `cancelled = true` only for run ids in `active`, and every run request is rejected.
struct RecoveryRunnerMock {
    addr: std::net::SocketAddr,
    active: Arc<Mutex<Vec<String>>>,
    cancel_calls: Arc<Mutex<Vec<String>>>,
    stop: CancellationToken,
}

impl Drop for RecoveryRunnerMock {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn start_recovery_runner_mock(boot_id: &'static str) -> TestResult<RecoveryRunnerMock> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let active = Arc::new(Mutex::new(Vec::<String>::new()));
    let cancel_calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let stop = CancellationToken::new();
    let (active_ref, calls_ref, stop_ref) =
        (Arc::clone(&active), Arc::clone(&cancel_calls), stop.clone());
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                () = stop_ref.cancelled() => break,
                accepted = listener.accept() => accepted,
            };
            let Ok((mut socket, _)) = accepted else { break };
            let active = Arc::clone(&active_ref);
            let calls = Arc::clone(&calls_ref);
            tokio::spawn(async move {
                let Ok((method, path, _)) = read_http_req(&mut socket).await else {
                    return;
                };
                let (status, body) = if method == "GET" && path == "/healthz" {
                    (
                        "200 OK",
                        json!({
                            "status": "ok", "service": "heterarchy-runner", "boot_id": boot_id,
                            "active_runs": 0, "max_concurrent_runs": 4
                        }),
                    )
                } else if let Some(run_id) = path
                    .strip_prefix("/v1/runs/")
                    .and_then(|rest| rest.strip_suffix("/cancel"))
                {
                    if let Ok(mut guard) = calls.lock() {
                        guard.push(run_id.to_owned());
                    }
                    let cancelled = active
                        .lock()
                        .is_ok_and(|guard| guard.iter().any(|id| id == run_id));
                    (
                        "200 OK",
                        json!({ "run_id": run_id, "cancelled": cancelled }),
                    )
                } else {
                    (
                        "400 Bad Request",
                        json!({
                            "code": "TEST_REJECTED", "message": "recovery mock runs no turns"
                        }),
                    )
                };
                let body = body.to_string();
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    Ok(RecoveryRunnerMock {
        addr,
        active,
        cancel_calls,
        stop,
    })
}

/// Seed a `running` legacy session with one registered attempt; the next store open (backend
/// warm-up) reconciles it to `unknown`, exactly like a backend restart mid-turn.
fn seed_session_with_interrupted_attempt(
    dir: &Path,
    session_id: &str,
    run_id: &str,
    runner_instance_id: &str,
) -> TestResult {
    use crate::discussion::store::AttemptIdentity;

    let seat = |id: &str| DiscussionSeatSpecWire {
        id: id.to_owned(),
        label: None,
        provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
        model_id: id.to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
        assistant_count: 0,
        assistant: None,
    };
    let steps: Vec<DiscussionStepWire> = [
        (0, DiscussionParticipantRole::A),
        (1, DiscussionParticipantRole::B),
    ]
    .into_iter()
    .map(|(step_index, role)| DiscussionStepWire {
        step_index,
        round: 1,
        role,
        opening: true,
        blind_parallel: false,
        convergence_gate: false,
        is_steering: false,
        short_label: format!("seat {step_index}"),
        title: format!("seat {step_index}"),
        instruction: "의견을 제시하라".to_owned(),
        status: DiscussionStepStatus::Pending,
    })
    .collect();
    let mut store = DiscussionStore::open(dir, 1_700_000_000_000)?;
    let record = store.create_session(&NewSessionRecord {
        session_id,
        request_id: &format!("req-{session_id}"),
        title: "Unknown attempt recovery",
        goal: "Resume after an unconfirmed runner attempt",
        preset_id: "standard-debate",
        harness_version: "2026.11.1",
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &DiscussionModelsWire {
            a: seat("gpt-6.2-sol"),
            moderator: seat("gpt-6.2-astra"),
            b: seat("gpt-6.2-sol"),
            c: None,
            d: None,
            e: None,
        },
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
        now_ms: 1_700_000_000_000,
    })?;
    let attempt = AttemptIdentity {
        step_id: record.step_ids[0].clone(),
        run_id: run_id.to_owned(),
        runner_instance_id: runner_instance_id.to_owned(),
    };
    store.register_attempt(&record.run_fence(), &attempt, None, 1_700_000_000_001)?;
    Ok(())
}

fn attempt_state(dir: &Path, session_id: &str, run_id: &str) -> TestResult<String> {
    let conn = Connection::open(dir.join("discussions.sqlite3"))?;
    Ok(conn.query_row(
        "SELECT state FROM discussion_step_attempts WHERE session_id = ?1 AND run_id = ?2",
        [session_id, run_id],
        |row| row.get(0),
    )?)
}

/// Unknown attempts no longer block resume forever: an attempt owned by a previous Runner boot is
/// reaped by the pre-resume recovery pass; an attempt the live Runner still reports active keeps
/// resume blocked with the dedicated `UNRESOLVED_ATTEMPT` conflict until the Runner confirms it
/// is gone.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn resume_recovers_unknown_attempts_from_runner_evidence_or_reports_unresolved() -> TestResult
{
    let dir = TempDir::create("discussion-unknown-attempt-recovery")?;
    let runner = start_recovery_runner_mock("BOOT-NOW").await?;
    let current_instance = format!("runner-BOOT-NOW-{}", runner.addr);
    seed_session_with_interrupted_attempt(
        dir.path(),
        "disc-restarted-runner",
        "disc-turn-old-boot",
        &format!("runner-BOOT-BEFORE-{}", runner.addr),
    )?;
    seed_session_with_interrupted_attempt(
        dir.path(),
        "disc-still-active",
        "disc-turn-still-active",
        &current_instance,
    )?;
    runner
        .active
        .lock()
        .map_err(|_| "lock poisoned")?
        .push("disc-turn-still-active".to_owned());
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    assert_eq!(
        attempt_state(dir.path(), "disc-restarted-runner", "disc-turn-old-boot")?,
        "unknown"
    );

    // Owning Runner process restarted: cancel probe confirms the old run is absent before reaping,
    // then resume proceeds.
    let (status, resumed) = http_json(
        addr,
        "POST",
        "/v1/discussions/disc-restarted-runner/resume",
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{resumed}");
    assert_eq!(
        attempt_state(dir.path(), "disc-restarted-runner", "disc-turn-old-boot")?,
        "reaped"
    );
    collect_sse_until_done(addr, "/v1/discussions/disc-restarted-runner/stream", &token).await?;

    // Same Runner still reports the run active after the bounded re-probes: stay blocked.
    let (status, body) = http_json(
        addr,
        "POST",
        "/v1/discussions/disc-still-active/resume",
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "UNRESOLVED_ATTEMPT");
    assert_eq!(
        attempt_state(dir.path(), "disc-still-active", "disc-turn-still-active")?,
        "unknown"
    );
    {
        let calls = runner.cancel_calls.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(
            calls
                .iter()
                .filter(|id| *id == "disc-turn-still-active")
                .count(),
            3
        );
        assert!(calls.iter().any(|id| id == "disc-turn-old-boot"));
    }
    let blocked = get_discussion(addr, &token, "disc-still-active").await?;
    assert_ne!(blocked["status"], "running");

    // Once the Runner reports the run inactive (`cancelled = false`), the same resume succeeds.
    runner.active.lock().map_err(|_| "lock poisoned")?.clear();
    let (status, resumed) = http_json(
        addr,
        "POST",
        "/v1/discussions/disc-still-active/resume",
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{resumed}");
    assert_eq!(
        attempt_state(dir.path(), "disc-still-active", "disc-turn-still-active")?,
        "reaped"
    );
    collect_sse_until_done(addr, "/v1/discussions/disc-still-active/stream", &token).await?;

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

/// Live incident regression: a structurally valid Phase 2 `PhasePlan` that assigns more seats
/// than the optional budget allows is a budget condition, not a format error. It must pause as
/// `budget_waiting` (no format repair spent, top-up size surfaced), keep the validated plan, and
/// after a top-up resume dispatch that plan without re-asking the moderator.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_phase_plan_over_budget_waits_for_top_up_and_resumes_with_kept_plan()
-> TestResult {
    let dir = TempDir::create("discussion-multiparty-plan-over-budget")?;
    let runner = MockRunnerServer::start(|_, call| {
        let reply = if call.prompt.contains("단계: phase_2_issue_structuring") {
            let env = json!({ "issues": [{
                "issueId": "issue-1", "title": "Tradeoff", "category": "missing_evidence",
                "description": "Compare the evidence", "status": "active", "priority": 1,
                "sourceTurnSeqs": [1, 2]
            }], "assignments": [
                { "issueId": "issue-1", "participantId": "seat-a", "question": "Defend A?" },
                { "issueId": "issue-1", "participantId": "seat-b", "question": "Defend B?" }
            ] });
            format!("Plan\n```heterarchy-discussion-json\n{env}\n```")
        } else if call.prompt.contains("단계: phase_3_cross_review") {
            let env = json!({ "claims": [], "issueResponses": [{
                "issueId": "issue-1", "disposition": "maintain", "summary": "Answered directly"
            }] });
            format!("Cross review\n```heterarchy-discussion-json\n{env}\n```")
        } else {
            multiparty_contract_reply(&call.prompt, false)
        };
        MockRunnerReply::Immediate {
            reply,
            emit_live_thinking: false,
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    // N=2, total 8: closing 3, general 5. After Phase 1 (2) and the moderator (1), only 1
    // optional call is left (draft slot protected) while the plan needs 2.
    let mut payload = multiparty_contract_payload()?;
    payload["totalCallBudget"] = json!(8);
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let sid = created["sessionId"]
        .as_str()
        .ok_or("missing session")?
        .to_owned();
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let paused = get_discussion(addr, &token, &sid).await?;
    assert_eq!(paused["status"], "partial");
    assert_eq!(paused["pauseReason"], "budget_waiting");
    assert_eq!(paused["budget"]["budgetExhaustedWaiting"], true);
    assert_eq!(paused["budget"]["requiredExtraCallsMin"], 1);
    assert_eq!(paused["budget"]["formatRepairCallsUsed"], 0);
    assert_eq!(
        paused["budget"]["generalCallsUsed"], 3,
        "the moderator call that produced the plan must stay charged"
    );
    assert!(
        paused["unavailableMessage"]
            .as_str()
            .ok_or("missing pause message")?
            .contains("1회 더 필요"),
        "{}",
        paused["unavailableMessage"]
    );
    let p2_attr = paused["turnAttributions"]
        .as_array()
        .ok_or("missing turn attributions")?
        .iter()
        .find(|a| a["phaseId"] == "epoch-1:phase_2_issue_structuring")
        .ok_or("moderator plan turn attribution must be persisted at pause")?;
    assert_eq!(p2_attr["envelopeValid"], true);
    assert_eq!(
        paused["phasePlans"]
            .as_array()
            .ok_or("missing phase plans")?
            .len(),
        1,
        "the validated plan is kept for resume"
    );
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let p2_prompt = calls
            .iter()
            .find(|c| c.prompt.contains("단계: phase_2_issue_structuring"))
            .ok_or("missing Phase 2 call")?;
        assert!(
            p2_prompt.prompt.contains("최대 1명"),
            "Phase 2 prompt must state the budget cap on distinct assignees"
        );
        assert!(!calls.iter().any(|c| c.prompt.contains("[FORMAT REPAIR")));
    }

    let (resume_status, resumed) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({ "extraCallBudget": 1 })),
    )
    .await?;
    assert_eq!(resume_status, StatusCode::OK, "{resumed}");
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let finished = get_discussion(addr, &token, &sid).await?;
    assert_eq!(
        finished["status"], "completed",
        "{}",
        finished["unavailableMessage"]
    );
    assert_eq!(finished["budget"]["budgetExhaustedWaiting"], false);
    assert_eq!(
        phase_attr_count(&finished, "epoch-1:phase_2_issue_structuring")?,
        1
    );
    assert_eq!(
        phase_attr_count(&finished, "epoch-1:phase_3_cross_review")?,
        2
    );
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let moderator_p2_calls = calls
            .iter()
            .filter(|c| c.prompt.contains("단계: phase_2_issue_structuring"))
            .count();
        assert_eq!(
            moderator_p2_calls, 1,
            "resume must dispatch the kept plan, not re-ask the moderator"
        );
    }
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

/// A seat whose Phase 1 opening failed and later succeeded on resume must not keep its stale
/// failure: the failure list and the participation outcome reflect the recovered seat.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_recovered_seat_failure_is_cleared_on_successful_retry() -> TestResult {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = TempDir::create("discussion-multiparty-stale-failure")?;
    let broken = Arc::new(AtomicBool::new(true));
    let broken_ref = Arc::clone(&broken);
    let runner = MockRunnerServer::start(move |_, call| {
        let seat_b_opening = call.prompt.contains("단계: phase_1_opening")
            && (call.prompt.contains("participantId: seat-b")
                || call.prompt.contains("참가자: seat-b"));
        if seat_b_opening && broken_ref.load(Ordering::SeqCst) {
            return MockRunnerReply::StreamTextPreviewThenFail {
                text_preview: "partial opening".to_owned(),
                reasoning_summary: String::new(),
                diagnostic: "provider crashed".to_owned(),
            };
        }
        MockRunnerReply::Immediate {
            reply: multiparty_contract_reply(&call.prompt, false),
            emit_live_thinking: false,
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&multiparty_contract_payload()?),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"]
        .as_str()
        .ok_or("missing session")?
        .to_owned();
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let paused = get_discussion(addr, &token, &sid).await?;
    assert_eq!(paused["status"], "partial");
    assert_eq!(paused["pauseReason"], "needs_response");
    assert!(
        paused["participantFailures"]
            .as_array()
            .ok_or("missing participantFailures")?
            .iter()
            .any(|f| f["participantId"] == "seat-b" && f["phaseId"] == "epoch-1:phase_1_opening"),
        "{}",
        paused["participantFailures"]
    );

    broken.store(false, Ordering::SeqCst);
    let (resume_status, resumed) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(resume_status, StatusCode::OK, "{resumed}");
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let finished = get_discussion(addr, &token, &sid).await?;
    assert_eq!(
        finished["status"], "completed",
        "{}",
        finished["unavailableMessage"]
    );
    assert_eq!(
        finished["participantFailures"],
        json!([]),
        "a recovered seat must not keep its stale failure"
    );
    assert_eq!(
        finished["outcomeAxes"]["participationCompleteness"]["complete"], true,
        "{}",
        finished["outcomeAxes"]["participationCompleteness"]
    );
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

const REBUTTAL_PHASE_ID: &str = "epoch-1:phase_3_rebuttal";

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

/// `turnSeq` of `seat`'s first (or last) turn rendered in a multi-party prompt transcript.
fn prompt_turn_seq(prompt: &str, seat: &str, last: bool) -> u32 {
    let marker = format!(" — {seat} (model:");
    let found = if last {
        prompt.rfind(&marker)
    } else {
        prompt.find(&marker)
    };
    found
        .and_then(|end| {
            let head = &prompt[..end];
            let start = head.rfind("### Turn ")? + "### Turn ".len();
            head[start..].trim().parse().ok()
        })
        .unwrap_or(1)
}

/// Two debaters critique each other's opening (cross-directed Phase 2 plan) and answer the
/// critique of their own claim in the rebuttal round; everything else answers cleanly.
fn cross_directed_reply(prompt: &str) -> String {
    let me = if prompt.contains("participantId: seat-a") {
        "seat-a"
    } else {
        "seat-b"
    };
    let other = if me == "seat-a" { "seat-b" } else { "seat-a" };
    let envelope = if prompt.contains("단계: phase_2_issue_structuring") {
        json!({ "issues": [{
            "issueId": "issue-1", "title": "Tradeoff", "category": "fact_conflict",
            "description": "Compare the evidence", "status": "active", "priority": 1,
            "sourceTurnSeqs": [1, 2]
        }], "assignments": [
            { "issueId": "issue-1", "sourceTurnSeq": prompt_turn_seq(prompt, "seat-b", false),
              "participantId": "seat-a", "question": "Verify B's numbers",
              "askedByParticipantId": "seat-b" },
            { "issueId": "issue-1", "sourceTurnSeq": prompt_turn_seq(prompt, "seat-a", false),
              "participantId": "seat-b", "question": "Verify A's premise" }
        ] })
    } else if prompt.contains("(epoch-1:phase_3_cross_review)") {
        json!({ "claims": [], "issueResponses": [{
            "issueId": "issue-1", "disposition": "maintain", "summary": "Critique",
            "targetTurnSeq": prompt_turn_seq(prompt, other, false),
            "contestedPoint": format!("{other} premise is unproven")
        }] })
    } else if prompt.contains(&format!("({REBUTTAL_PHASE_ID})")) {
        json!({ "claims": [], "issueResponses": [{
            "issueId": "issue-1", "disposition": "revise", "summary": "Accepted the critique",
            "targetTurnSeq": prompt_turn_seq(prompt, other, true)
        }] })
    } else {
        return multiparty_contract_reply(prompt, false);
    };
    format!("Reply\n```heterarchy-discussion-json\n{envelope}\n```")
}

fn step_indices_of(session: &Value, phase_id: &str) -> TestResult<Vec<u64>> {
    Ok(session["stepAttributions"]
        .as_array()
        .ok_or("missing step attributions")?
        .iter()
        .filter(|a| a["phaseId"] == phase_id)
        .filter_map(|a| a["stepIndex"].as_u64())
        .collect())
}

async fn create_and_run(
    addr: std::net::SocketAddr,
    token: &str,
    total_call_budget: Option<u32>,
) -> TestResult<(String, Value)> {
    let mut payload = multiparty_contract_payload()?;
    if let Some(total) = total_call_budget {
        payload["totalCallBudget"] = json!(total);
    }
    let (status, created) =
        http_json(addr, "POST", "/v1/discussions", Some(token), Some(&payload)).await?;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let sid = created["sessionId"]
        .as_str()
        .ok_or("missing session")?
        .to_owned();
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), token).await?;
    let session = get_discussion(addr, token, &sid).await?;
    Ok((sid, session))
}

async fn resume_and_run(
    addr: std::net::SocketAddr,
    token: &str,
    sid: &str,
    body: &Value,
) -> TestResult<Value> {
    let (status, resumed) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(token),
        Some(body),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{resumed}");
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), token).await?;
    get_discussion(addr, token, sid).await
}

/// Production regression: cross review degenerated into the moderator questioning each debater
/// about their own claim, so nobody ever answered the opponent. Critiques aimed at another
/// debater's turn must produce an engine-derived rebuttal round (asked by the critic) that runs
/// before Phase 3.5, and a `goal_met` outcome must finish as `converged`, not `max_rounds_reached`.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_cross_critiques_produce_rebuttal_round_and_converged_completion() -> TestResult
{
    let dir = TempDir::create("discussion-multiparty-rebuttal")?;
    let runner = MockRunnerServer::start(|_, call| MockRunnerReply::Immediate {
        reply: cross_directed_reply(&call.prompt),
        emit_live_thinking: false,
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_sid, finished) = create_and_run(addr, &token, None).await?;
    assert_eq!(
        finished["status"], "completed",
        "{}",
        finished["unavailableMessage"]
    );
    // Default budget 4N + 6 funds the rebuttal round.
    assert_eq!(finished["budget"]["totalCallLimit"], 14);

    let plans = finished["phasePlans"]
        .as_array()
        .ok_or("missing phase plans")?;
    let cross = plans
        .iter()
        .find(|p| p["phaseId"] == "epoch-1:phase_3_cross_review")
        .ok_or("missing cross review plan")?;
    assert!(
        cross["assignments"]
            .as_array()
            .ok_or("missing assignments")?
            .iter()
            .all(|a| a["askedByParticipantId"] == "moderator"),
        "the engine owns askedByParticipantId: {cross}"
    );
    let rebuttal = plans
        .iter()
        .find(|p| p["phaseId"] == REBUTTAL_PHASE_ID)
        .ok_or("missing rebuttal plan")?;
    let assignments = rebuttal["assignments"]
        .as_array()
        .ok_or("missing rebuttal assignments")?;
    assert_eq!(assignments.len(), 2, "{rebuttal}");
    let attrs = finished["turnAttributions"]
        .as_array()
        .ok_or("missing turn attributions")?;
    for (author, critic) in [("seat-a", "seat-b"), ("seat-b", "seat-a")] {
        let assign = assignments
            .iter()
            .find(|a| a["participantId"] == author)
            .ok_or("missing rebuttal assignment")?;
        assert_eq!(assign["askedByParticipantId"], critic);
        assert_eq!(assign["issueId"], "issue-1");
        assert_eq!(assign["required"], true);
        let source = attrs
            .iter()
            .find(|a| a["turnSeq"] == assign["sourceTurnSeq"])
            .ok_or("rebuttal source turn must be committed")?;
        assert_eq!(source["participantId"], critic);
        assert_eq!(source["phaseId"], "epoch-1:phase_3_cross_review");
    }

    let rebuttal_steps = step_indices_of(&finished, REBUTTAL_PHASE_ID)?;
    let draft_steps = step_indices_of(&finished, "epoch-1:phase_3_5_resolution_draft")?;
    assert_eq!(rebuttal_steps.len(), 2);
    assert!(
        rebuttal_steps.iter().max() < draft_steps.iter().min(),
        "the rebuttal round runs before Phase 3.5: {rebuttal_steps:?} vs {draft_steps:?}"
    );
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let a_rebuttal = calls
            .iter()
            .find(|c| {
                c.prompt.contains(&format!("({REBUTTAL_PHASE_ID})"))
                    && c.prompt.contains("participantId: seat-a")
            })
            .ok_or("missing seat-a rebuttal call")?;
        assert!(
            a_rebuttal.prompt.contains("B(seat-b)")
                && a_rebuttal.prompt.contains("seat-a premise is unproven"),
            "the rebuttal question must quote the critic and its contested point"
        );
    }
    assert!(
        finished["outcomeAxes"]["unresolvedQuestions"]
            .as_array()
            .ok_or("missing unresolved questions")?
            .is_empty(),
        "{}",
        finished["outcomeAxes"]["unresolvedQuestions"]
    );

    let completion = &finished["latestCompletion"];
    assert_eq!(completion["terminationReason"], "converged");
    assert_eq!(completion["consensusOutcome"], "explicit_consensus");
    assert_eq!(completion["hasConcreteDisagreement"], false);
    assert!(
        !completion["summaryHeadline"]
            .as_str()
            .ok_or("missing headline")?
            .contains("최대 라운드"),
        "{completion}"
    );
    assert!(finished["pendingExtension"].is_null());

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

/// An unaffordable rebuttal round is never skipped silently: the run pauses `budget_waiting` for
/// that phase with the exact top-up. Resuming with the top-up runs it; resuming without it
/// declines the round for good and concludes without pausing again.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_unaffordable_rebuttal_asks_for_top_up_and_honours_the_choice() -> TestResult {
    let dir = TempDir::create("discussion-multiparty-rebuttal-budget")?;
    let runner = MockRunnerServer::start(|_, call| MockRunnerReply::Immediate {
        reply: cross_directed_reply(&call.prompt),
        emit_live_thinking: false,
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    // N=2, total 9: closing 3, general 6. Phase 1 (2) + Phase 2 (1) + Phase 3 (2) leave 0
    // optional calls (draft slot protected) while the rebuttal round needs 2.
    for fund in [true, false] {
        let (sid, paused) = create_and_run(addr, &token, Some(9)).await?;
        assert_eq!(paused["status"], "partial");
        assert_eq!(paused["pauseReason"], "budget_waiting");
        assert_eq!(paused["budget"]["waitingPhaseId"], REBUTTAL_PHASE_ID);
        assert_eq!(paused["budget"]["budgetExhaustedWaiting"], true);
        assert_eq!(paused["budget"]["requiredExtraCallsMin"], 2);
        let msg = paused["unavailableMessage"]
            .as_str()
            .ok_or("missing pause message")?;
        assert!(
            msg.contains("2회 더 필요")
                && msg.contains("남은 일반 호출 예산은 0회")
                && msg.contains("추가 없이 재개하면 3단계 재반박 없이 결론 단계로 넘어갑니다"),
            "{msg}"
        );
        assert!(
            step_indices_of(&paused, REBUTTAL_PHASE_ID)?.is_empty(),
            "nothing of the round is dispatched before the user decides"
        );
        assert!(
            paused["phasePlans"]
                .as_array()
                .ok_or("missing phase plans")?
                .iter()
                .any(|p| p["phaseId"] == REBUTTAL_PHASE_ID),
            "the derived rebuttal plan is persisted with the pause"
        );

        let body = if fund {
            json!({ "extraCallBudget": 2 })
        } else {
            json!({})
        };
        let finished = resume_and_run(addr, &token, &sid, &body).await?;
        assert_eq!(
            finished["status"], "completed",
            "{}",
            finished["unavailableMessage"]
        );
        assert!(finished["budget"]["waitingPhaseId"].is_null());
        assert_eq!(finished["budget"]["budgetExhaustedWaiting"], false);
        assert_eq!(
            phase_attr_count(&finished, "epoch-1:phase_3_5_resolution_draft")?,
            1
        );
        let unresolved = finished["outcomeAxes"]["unresolvedQuestions"]
            .as_array()
            .ok_or("missing unresolved questions")?;
        if fund {
            assert_eq!(step_indices_of(&finished, REBUTTAL_PHASE_ID)?.len(), 2);
            assert_eq!(finished["budget"]["topUpDeclinedPhases"], json!([]));
            assert!(unresolved.is_empty(), "{unresolved:?}");
        } else {
            assert!(step_indices_of(&finished, REBUTTAL_PHASE_ID)?.is_empty());
            assert_eq!(
                finished["budget"]["topUpDeclinedPhases"],
                json!([REBUTTAL_PHASE_ID])
            );
            // The critiques were never answered: recorded honestly, not as evasion.
            assert_eq!(unresolved.len(), 2, "{unresolved:?}");
            assert!(
                unresolved
                    .iter()
                    .all(|q| q["reasonCode"] == "budget_insufficient" && q["reaskCount"] == 0),
                "{unresolved:?}"
            );
        }
    }
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Multi-party continuation epochs (follow-ups and interventions)
// ---------------------------------------------------------------------------------------------

const EPOCH2_P2_ID: &str = "epoch-2:phase_2_issue_structuring";

async fn post_intervention(
    addr: std::net::SocketAddr,
    token: &str,
    sid: &str,
    text: &str,
) -> TestResult<Value> {
    let (status, body) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(token),
        Some(&json!({ "text": text })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    Ok(body)
}

/// Total calls spent (`generalCallsUsed + closingCallsUsed`).
fn calls_used(session: &Value) -> u64 {
    session["budget"]["generalCallsUsed"].as_u64().unwrap_or(0)
        + session["budget"]["closingCallsUsed"].as_u64().unwrap_or(0)
}

fn json_len(value: &Value) -> usize {
    value.as_array().map_or(0, Vec::len)
}

fn epoch_numbers(session: &Value) -> Vec<u64> {
    session["epochCompletions"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|c| c["epochNumber"].as_u64())
                .collect()
        })
        .unwrap_or_default()
}

/// Shape every finished continuation epoch must have: epoch-2 phase ids only (no Phase 1, no
/// legacy steps), epoch 1 archived, a second completion row, `2회차 · ` labels.
fn assert_epoch2_completed(session: &Value) -> TestResult {
    assert_eq!(
        session["status"], "completed",
        "{}",
        session["unavailableMessage"]
    );
    assert!(session["pauseReason"].is_null());
    assert_eq!(epoch_numbers(session), vec![1, 2]);
    assert_eq!(session["latestCompletion"]["epochNumber"], 2);
    let archives = session["epochArchives"]
        .as_array()
        .ok_or("missing epochArchives")?;
    assert_eq!(archives.len(), 1, "{archives:?}");
    let epoch1 = &archives[0];
    assert_eq!(epoch1["epochNumber"], 1);
    assert!(epoch1["archivedAtMs"].as_i64().is_some_and(|ms| ms > 0));
    assert!(json_len(&epoch1["issues"]) > 0);
    assert!(json_len(&epoch1["resolutionDrafts"]) > 0);
    assert!(json_len(&epoch1["finalStances"]) > 0);
    assert!(!epoch1["outcomeAxes"].is_null());
    assert!(
        epoch1["phasePlans"]
            .as_array()
            .ok_or("missing archived plans")?
            .iter()
            .all(|p| p["phaseId"]
                .as_str()
                .is_some_and(|id| id.starts_with("epoch-1:")))
    );
    assert!(
        session["phasePlans"]
            .as_array()
            .ok_or("missing plans")?
            .iter()
            .all(|p| p["phaseId"]
                .as_str()
                .is_some_and(|id| id.starts_with("epoch-2:")))
    );
    // Every step is a multi-party step: no legacy follow-up step was appended.
    let steps = session["steps"].as_array().ok_or("missing steps")?;
    let attrs = session["stepAttributions"]
        .as_array()
        .ok_or("missing step attributions")?;
    assert_eq!(steps.len(), attrs.len());
    assert!(steps.iter().all(|s| s["status"] == "completed"));
    assert_eq!(phase_attr_count(session, "epoch-1:phase_1_opening")?, 2);
    assert!(
        attrs
            .iter()
            .all(|a| a["phaseId"] != "epoch-2:phase_1_opening"),
        "a continuation epoch never runs Phase 1"
    );
    for phase in [
        EPOCH2_P2_ID,
        "epoch-2:phase_3_5_resolution_draft",
        "epoch-2:phase_5_synthesis",
    ] {
        assert_eq!(phase_attr_count(session, phase)?, 1, "{phase}");
    }
    assert_eq!(
        phase_attr_count(session, "epoch-2:phase_4_final_stance")?,
        2
    );
    for idx in step_indices_of(session, "epoch-2:phase_4_final_stance")? {
        let step = &steps[usize::try_from(idx)?];
        assert!(
            step["shortLabel"]
                .as_str()
                .is_some_and(|l| l.starts_with("2회차 · "))
                && step["title"]
                    .as_str()
                    .is_some_and(|t| t.starts_with("2회차 · ")),
            "{step}"
        );
    }
    Ok(())
}

/// A follow-up on a completed multi-party session runs a continuation epoch (Phase 2 → 5 under
/// `epoch-2:` ids) instead of appending legacy steps the phase engine can never run.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_followup_after_completion_runs_continuation_epoch() -> TestResult {
    let dir = TempDir::create("discussion-multiparty-followup-epoch")?;
    let runner = MockRunnerServer::start(|_, call| MockRunnerReply::Immediate {
        reply: multiparty_contract_reply(&call.prompt, false),
        emit_live_thinking: false,
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (sid, epoch1) = create_and_run(addr, &token, None).await?;
    assert_eq!(epoch1["status"], "completed");
    assert_eq!(epoch1["epochArchives"], json!([]));
    assert_eq!(calls_used(&epoch1), 7);

    let followup = "후속: 비용 상한을 두면 결론이 달라지는지 검토해 주세요";
    let accepted = post_intervention(addr, &token, &sid, followup).await?;
    assert_eq!(accepted["status"], "running");
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let finished = get_discussion(addr, &token, &sid).await?;
    assert_epoch2_completed(&finished)?;
    // Phase 2 (1) + draft (1) + closing (N + 1 = 3) on top of epoch 1's 7 calls.
    assert_eq!(calls_used(&finished), 12);
    assert_eq!(finished["pendingInterventionsCount"], 0);
    let turns = finished["turns"].as_array().ok_or("missing turns")?;
    let human: Vec<&Value> = turns.iter().filter(|t| t["role"] == "human").collect();
    assert_eq!(human.len(), 1, "consumed exactly once");
    assert_eq!(human[0]["text"], followup);
    assert_eq!(human[0]["stepLabel"], "사용자 후속 질문");
    // The timeline groups turns by round: epoch-2 AI turns must sort after every epoch-1 round.
    let followup_seq = human[0]["turnSeq"].as_u64().ok_or("missing turnSeq")?;
    let epoch2_rounds: Vec<u64> = turns
        .iter()
        .filter(|t| t["role"] != "human" && t["turnSeq"].as_u64() > Some(followup_seq))
        .filter_map(|t| t["roundIndex"].as_u64())
        .collect();
    assert_eq!(epoch2_rounds, [7, 8, 9, 9, 10]);

    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let p2 = calls
            .iter()
            .filter(|c| c.prompt.contains(&format!("({EPOCH2_P2_ID})")))
            .collect::<Vec<_>>();
        assert_eq!(p2.len(), 1);
        let prompt = &p2[0].prompt;
        assert!(
            prompt.contains(followup),
            "follow-up reaches the epoch-2 plan"
        );
        assert!(prompt.contains("human_to_moderator (인증된 사용자 개입)"));
        assert!(prompt.contains("[PREVIOUS EPOCH OUTCOME — TRUSTED ENGINE SUMMARY]"));
        assert!(prompt.contains("[issue-1] Tradeoff — 판정: 만장일치 합의 — Conclusion"));
        assert!(prompt.contains("[CONTINUATION EPOCH RULE]"));
        let p4 = calls
            .iter()
            .filter(|c| c.prompt.contains("(epoch-2:phase_4_final_stance)"))
            .collect::<Vec<_>>();
        assert_eq!(p4.len(), 2);
        assert!(
            p4.iter().all(|c| c.prompt.contains(followup)),
            "the user directive reaches every seat"
        );
        assert!(
            !calls
                .iter()
                .any(|c| c.prompt.contains("(epoch-1:phase_2_issue_structuring)")
                    && c.prompt.contains("[PREVIOUS EPOCH OUTCOME")),
            "epoch 1 has no continuation section"
        );
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

/// A follow-up the budget cannot fund parks `budget_waiting` for the next epoch's Phase 2 with
/// zero calls. Resuming with the top-up runs the continuation epoch; resuming without it ends
/// `completed` on the previous epoch's result (nothing archived, nothing recorded as declined).
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_unfundable_followup_parks_and_honours_the_choice() -> TestResult {
    let dir = TempDir::create("discussion-multiparty-followup-budget")?;
    let runner = MockRunnerServer::start(|_, call| MockRunnerReply::Immediate {
        reply: multiparty_contract_reply(&call.prompt, false),
        emit_live_thinking: false,
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    for fund in [true, false] {
        // N=2, total 9: epoch 1 spends 7, leaving 2 < N + 3 = 5.
        let (sid, epoch1) = create_and_run(addr, &token, Some(9)).await?;
        assert_eq!(epoch1["status"], "completed");
        assert_eq!(calls_used(&epoch1), 7);
        let calls_before = runner.calls.lock().map_err(|_| "lock poisoned")?.len();

        let parked = post_intervention(addr, &token, &sid, "후속 질문입니다").await?;
        assert_eq!(parked["status"], "partial");
        assert_eq!(parked["pauseReason"], "budget_waiting");
        let budget = &parked["budget"];
        assert_eq!(budget["waitingPhaseId"], EPOCH2_P2_ID);
        assert_eq!(budget["budgetExhaustedWaiting"], true);
        // min: shortfall to N + 3; max: shortfall to the full epoch 4N + 4.
        assert_eq!(budget["requiredExtraCallsMin"], 3);
        assert_eq!(budget["requiredExtraCallsMax"], 10);
        assert_eq!(
            parked["unavailableMessage"],
            "후속 2회차를 시작하려면 호출 예산이 최소 3회 더 필요합니다(전체 진행 시 최대 10회). 예산을 추가해 재개하면 후속 회차를 진행하고, 추가 없이 재개하면 후속 회차 없이 이전 회차 결론으로 종료합니다."
        );
        assert_eq!(parked["pendingInterventionsCount"], 0);
        assert_eq!(
            parked["turns"]
                .as_array()
                .ok_or("missing turns")?
                .iter()
                .filter(|t| t["role"] == "human")
                .count(),
            1,
            "the follow-up is kept as a human turn while parked"
        );
        assert_eq!(
            runner.calls.lock().map_err(|_| "lock poisoned")?.len(),
            calls_before,
            "parking dispatches nothing"
        );

        let body = if fund {
            json!({ "extraCallBudget": 3 })
        } else {
            json!({})
        };
        let finished = resume_and_run(addr, &token, &sid, &body).await?;
        assert!(finished["budget"]["waitingPhaseId"].is_null());
        assert_eq!(finished["budget"]["budgetExhaustedWaiting"], false);
        assert_eq!(finished["budget"]["topUpDeclinedPhases"], json!([]));
        if fund {
            assert_epoch2_completed(&finished)?;
            assert_eq!(calls_used(&finished), 12);
        } else {
            assert_eq!(finished["status"], "completed");
            assert!(finished["pauseReason"].is_null());
            assert_eq!(epoch_numbers(&finished), vec![1]);
            assert_eq!(finished["epochArchives"], json!([]));
            assert_eq!(finished["outcomeAxes"], epoch1["outcomeAxes"]);
            assert_eq!(finished["issues"], epoch1["issues"]);
            assert_eq!(phase_attr_count(&finished, EPOCH2_P2_ID)?, 0);
            assert_eq!(calls_used(&finished), 7);
        }
    }
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

/// An intervention queued while a phase runs is consumed at the next phase barrier (it reaches
/// the next dispatched phase); one queued after the last barrier makes the same run continue
/// into a continuation epoch instead of appending legacy steps.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_interventions_are_consumed_at_barriers_and_after_synthesis() -> TestResult {
    let dir = TempDir::create("discussion-multiparty-barriers")?;
    let p2_started = Arc::new(Notify::new());
    let p2_release = Arc::new(Notify::new());
    let p5_started = Arc::new(Notify::new());
    let p5_release = Arc::new(Notify::new());
    let (p2s, p2r, p5s, p5r) = (
        Arc::clone(&p2_started),
        Arc::clone(&p2_release),
        Arc::clone(&p5_started),
        Arc::clone(&p5_release),
    );
    let runner = MockRunnerServer::start(move |_, call| {
        let reply = multiparty_contract_reply(&call.prompt, false);
        if call.prompt.contains("(epoch-1:phase_2_issue_structuring)") {
            return MockRunnerReply::HoldUntilReleased {
                notify_started: Arc::clone(&p2s),
                release: Arc::clone(&p2r),
                reply,
            };
        }
        if call.prompt.contains("(epoch-1:phase_5_synthesis)") {
            return MockRunnerReply::HoldUntilReleased {
                notify_started: Arc::clone(&p5s),
                release: Arc::clone(&p5r),
                reply,
            };
        }
        MockRunnerReply::Immediate {
            reply,
            emit_live_thinking: false,
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&multiparty_contract_payload()?),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"]
        .as_str()
        .ok_or("missing session")?
        .to_owned();

    tokio::time::timeout(Duration::from_secs(5), p2_started.notified()).await?;
    let mid = "중간 개입: 규제 리스크도 반영하세요";
    let queued = post_intervention(addr, &token, &sid, mid).await?;
    assert_eq!(queued["status"], "running");
    assert_eq!(queued["pendingInterventionsCount"], 1);
    p2_release.notify_waiters();

    tokio::time::timeout(Duration::from_secs(5), p5_started.notified()).await?;
    let late = "종합 이후 질문: 도입 일정은 어떻게 되나요";
    let (closed_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({ "text": late })),
    )
    .await?;
    assert_eq!(closed_status, StatusCode::CONFLICT);
    p5_release.notify_waiters();
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let started_epoch2 = post_intervention(addr, &token, &sid, late).await?;
    assert_eq!(started_epoch2["status"], "running");
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let finished = get_discussion(addr, &token, &sid).await?;
    assert_epoch2_completed(&finished)?;

    let turns = finished["turns"].as_array().ok_or("missing turns")?;
    let human_turn = |text: &str| {
        turns
            .iter()
            .find(|t| t["role"] == "human" && t["text"] == text)
            .cloned()
    };
    let mid_turn = human_turn(mid).ok_or("mid-run intervention not consumed")?;
    assert_eq!(mid_turn["stepLabel"], "직접 개입");
    let late_turn = human_turn(late).ok_or("late intervention not consumed")?;
    assert_eq!(late_turn["stepLabel"], "사용자 후속 질문");
    let epoch1_conclusion = finished["epochCompletions"][0]["conclusionTurnSeq"]
        .as_u64()
        .ok_or("missing conclusion")?;
    assert!(mid_turn["turnSeq"].as_u64() < Some(epoch1_conclusion));
    assert!(late_turn["turnSeq"].as_u64() > Some(epoch1_conclusion));

    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let prompt_of = |phase_id: &str| {
            calls
                .iter()
                .find(|c| c.prompt.contains(&format!("({phase_id})")))
                .map(|c| c.prompt.clone())
        };
        let p2_epoch1 = prompt_of("epoch-1:phase_2_issue_structuring").ok_or("missing P2")?;
        assert!(!p2_epoch1.contains(mid), "queued after Phase 2 dispatched");
        let draft_epoch1 = prompt_of("epoch-1:phase_3_5_resolution_draft").ok_or("missing P3.5")?;
        assert!(draft_epoch1.contains(mid), "consumed at the next barrier");
        let p5_epoch1 = prompt_of("epoch-1:phase_5_synthesis").ok_or("missing P5")?;
        assert!(!p5_epoch1.contains(late));
        let p2_epoch2 = prompt_of(EPOCH2_P2_ID).ok_or("missing epoch-2 P2")?;
        assert!(p2_epoch2.contains(late) && p2_epoch2.contains(mid));
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

/// Production recovery: a pre-fix follow-up left a completed epoch-1 session `partial` /
/// `review_required` with the human turn committed and unattributed pending legacy steps at the
/// tail, on a v6 database written before `epoch_archives_json` existed. The column migrates in,
/// the row reads back, and a resume starts epoch 2 with the dangling steps dropped.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiparty_stuck_legacy_followup_shape_recovers_into_epoch2() -> TestResult {
    let dir = TempDir::create("discussion-multiparty-stuck-followup")?;
    let runner = MockRunnerServer::start(|_, call| MockRunnerReply::Immediate {
        reply: multiparty_contract_reply(&call.prompt, false),
        emit_live_thinking: false,
    })
    .await?;
    let sid = {
        let (addr, token, state, _worker, shutdown, server) =
            start_backend(dir.path(), Some(runner.addr)).await?;
        let (sid, epoch1) = create_and_run(addr, &token, None).await?;
        assert_eq!(epoch1["status"], "completed");
        shutdown.cancel();
        server.await??;
        state.stop_admission();
        state.drain().await;
        sid
    };

    let followup = "후속 질문: 소규모 팀에도 적용되나요";
    {
        let conn = Connection::open(dir.path().join("discussions.sqlite3"))?;
        conn.execute_batch(
            "ALTER TABLE discussion_sessions DROP COLUMN epoch_archives_json; PRAGMA user_version = 6;",
        )?;
        let steps_json: String = conn.query_row(
            "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1",
            [&sid],
            |row| row.get(0),
        )?;
        let mut steps: Vec<Value> = serde_json::from_str(&steps_json)?;
        let template = steps.last().cloned().ok_or("missing steps")?;
        let base = steps.len();
        for (offset, role) in ["a", "b", "moderator"].into_iter().enumerate() {
            let mut step = template.clone();
            step["stepIndex"] = json!(base + offset);
            step["round"] = json!(3);
            step["role"] = json!(role);
            step["status"] = json!("pending");
            step["shortLabel"] = json!("후속 응답");
            step["title"] = json!("사용자 후속 질문 응답");
            steps.push(step);
            conn.execute(
                "INSERT INTO discussion_step_identities (session_id, step_id, step_index) VALUES (?1, ?2, ?3)",
                rusqlite::params![sid, format!("legacy-followup-{offset}"), i64::try_from(base + offset)?],
            )?;
        }
        let next_seq: i64 = conn.query_row(
            "SELECT MAX(turn_seq) + 1 FROM discussion_turns WHERE session_id = ?1",
            [&sid],
            |row| row.get(0),
        )?;
        conn.execute(
            r"INSERT INTO discussion_turns (session_id, turn_seq, role, model, text, reasoning_summary,
                job_id, round_index, step_label, is_steering, events_json, created_at_ms, latency_ms, step_id)
              VALUES (?1, ?2, 'human', 'user', ?3, NULL, 'human-stuck', 3, '사용자 후속 질문', 1, '[]', 1, NULL, NULL)",
            rusqlite::params![sid, next_seq, followup],
        )?;
        conn.execute(
            "UPDATE discussion_sessions SET steps_json = ?1, status = 'partial', pause_reason = 'review_required', round_counter = 3, max_rounds = 3 WHERE session_id = ?2",
            rusqlite::params![serde_json::to_string(&steps)?, sid],
        )?;
    }

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let stuck = get_discussion(addr, &token, &sid).await?;
    assert_eq!(stuck["status"], "partial");
    assert_eq!(
        stuck["epochArchives"],
        json!([]),
        "migrated column reads back"
    );
    assert_eq!(
        json_len(&stuck["steps"]),
        json_len(&stuck["stepAttributions"]) + 3
    );

    let finished = resume_and_run(addr, &token, &sid, &json!({})).await?;
    assert_epoch2_completed(&finished)?;
    assert!(
        finished["steps"]
            .as_array()
            .ok_or("missing steps")?
            .iter()
            .all(|s| s["shortLabel"] != "후속 응답"),
        "dangling legacy steps are dropped"
    );
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert!(calls.iter().any(
            |c| c.prompt.contains(&format!("({EPOCH2_P2_ID})")) && c.prompt.contains(followup)
        ));
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

/// Stopping mid-epoch-2 and resuming continues epoch 2: no second archive, completed
/// continuation steps are not re-run.
#[tokio::test]
async fn multiparty_resume_mid_continuation_epoch_does_not_rearchive() -> TestResult {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = TempDir::create("discussion-multiparty-epoch2-resume")?;
    let held = Arc::new(Notify::new());
    let hold_once = Arc::new(AtomicBool::new(true));
    let (started_ref, once_ref) = (Arc::clone(&held), Arc::clone(&hold_once));
    let runner = MockRunnerServer::start(move |_, call| {
        if call.prompt.contains("(epoch-2:phase_3_5_resolution_draft)")
            && once_ref.swap(false, Ordering::SeqCst)
        {
            return MockRunnerReply::HoldUntilCancelled {
                notify_started: Arc::clone(&started_ref),
            };
        }
        MockRunnerReply::Immediate {
            reply: multiparty_contract_reply(&call.prompt, false),
            emit_live_thinking: false,
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (sid, _) = create_and_run(addr, &token, None).await?;
    post_intervention(addr, &token, &sid, "후속 질문").await?;
    tokio::time::timeout(Duration::from_secs(5), held.notified()).await?;
    let (stop_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/stop"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(stop_status, StatusCode::OK);
    collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let stopped = get_discussion(addr, &token, &sid).await?;
    assert_eq!(stopped["status"], "partial");
    assert_eq!(json_len(&stopped["epochArchives"]), 1);
    assert_eq!(epoch_numbers(&stopped), vec![1]);

    let finished = resume_and_run(addr, &token, &sid, &json!({})).await?;
    assert_epoch2_completed(&finished)?;
    let p2_calls = runner
        .calls
        .lock()
        .map_err(|_| "lock poisoned")?
        .iter()
        .filter(|c| c.prompt.contains(&format!("({EPOCH2_P2_ID})")))
        .count();
    assert_eq!(p2_calls, 1, "the completed epoch-2 Phase 2 is not re-run");

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

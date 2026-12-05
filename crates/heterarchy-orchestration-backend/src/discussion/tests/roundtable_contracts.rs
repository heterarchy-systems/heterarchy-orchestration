use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::http::StatusCode;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::discussion::prompt::{
    FactCheckNeed, PromptBuildInput, assemble_step_prompt, build_roundtable_called_round_steps,
    build_roundtable_round1_steps, extract_key_headline, parse_call_seats, parse_fact_check_needed,
    strip_leading_control_markers,
};
use crate::discussion::wire::{
    DiscussionAppliedPersonasWire, DiscussionContextPreset, DiscussionModelsWire,
    DiscussionRound1Mode, DiscussionSeatSpecWire,
};
use crate::discussion_harness::{DiscussionParticipantRole, load_default_preset};

use super::{
    MockRunnerReply, MockRunnerServer, TempDir, TestResult, collect_sse_until_done, http_json,
    sample_create_payload, start_backend,
};

fn seat_json(provider: &str, model_id: &str, label: &str) -> Value {
    json!({
        "id": model_id,
        "label": label,
        "provider": provider,
        "modelId": model_id,
        "effect": "high",
        "attachedSkills": [],
        "assistantCount": 0,
        "assistant": null,
    })
}

fn roundtable_payload(goal: &str, debater_count: usize, round1_mode: Option<&str>) -> Value {
    let mut payload = sample_create_payload(goal);
    payload["models"]["a"] = seat_json("codex", "gpt-6.2-sol", "Seat A");
    payload["models"]["moderator"] = seat_json("codex", "gpt-6.2-astra", "Moderator");
    payload["models"]["b"] = seat_json("agy", "gemini-4-hydrogen", "Seat B");
    if debater_count >= 3 {
        payload["models"]["c"] = seat_json("claude", "claude-opus-5-5", "Seat C");
    }
    if debater_count >= 4 {
        payload["models"]["d"] = seat_json("agy", "gemini-4-argon", "Seat D");
    }
    if debater_count >= 5 {
        payload["models"]["e"] = seat_json("codex", "gpt-6.1-sol", "Seat E");
    }
    if let Some(mode) = round1_mode {
        payload["round1Mode"] = json!(mode);
    }
    payload
}

#[test]
fn roundtable_call_seats_and_fact_check_marker_contracts() {
    let active4 = [
        DiscussionParticipantRole::A,
        DiscussionParticipantRole::B,
        DiscussionParticipantRole::C,
        DiscussionParticipantRole::D,
    ];
    let active3 = [
        DiscussionParticipantRole::A,
        DiscussionParticipantRole::B,
        DiscussionParticipantRole::C,
    ];

    assert_eq!(
        parse_call_seats("[CALL_SEATS: C, A, C]\n본문", &active4),
        vec![DiscussionParticipantRole::A, DiscussionParticipantRole::C]
    );
    assert_eq!(
        parse_call_seats("［CALL_SEATS：D, A］\n전각 마커", &active4),
        vec![DiscussionParticipantRole::A, DiscussionParticipantRole::D]
    );
    assert_eq!(
        parse_call_seats("[CALL_SEATS: ALL]\n전원 호명", &active4),
        active4.to_vec()
    );
    // Inactive-only seat or typo or missing marker or fenced block must Fail-Safe to all active debaters.
    assert_eq!(
        parse_call_seats("[CALL_SEATS: E]\n비활성 좌석만 지목", &active3),
        active3.to_vec()
    );
    assert_eq!(
        parse_call_seats("[CALL_SEATS: A, E]\n일부 활성+비활성 혼합", &active3),
        vec![DiscussionParticipantRole::A]
    );
    assert_eq!(
        parse_call_seats("[CALL_SEATS: UNKNOWN_TYPO]", &active3),
        active3.to_vec()
    );
    assert_eq!(
        parse_call_seats("```\n[CALL_SEATS: A]\n```\n본문만", &active3),
        active3.to_vec()
    );
    assert_eq!(
        parse_call_seats("[CALL_SEATS: NONE]\n누락 안전장치", &active3),
        active3.to_vec()
    );

    // Multi-seat FACT_CHECK_NEEDED parsing preserves 3-party compat and extends to A..=E + ALL.
    let fc_ace = parse_fact_check_needed("[FACT_CHECK_NEEDED: A, C, E]\n본문");
    assert!(fc_ace.targets_role(DiscussionParticipantRole::A));
    assert!(!fc_ace.targets_role(DiscussionParticipantRole::B));
    assert!(fc_ace.targets_role(DiscussionParticipantRole::C));
    assert!(!fc_ace.targets_role(DiscussionParticipantRole::D));
    assert!(fc_ace.targets_role(DiscussionParticipantRole::E));
    assert!(!fc_ace.targets_role(DiscussionParticipantRole::Moderator));

    let fc_all = parse_fact_check_needed("［FACT_CHECK_NEEDED：ALL］");
    assert_eq!(fc_all, FactCheckNeed::All);
    for role in DiscussionParticipantRole::CANONICAL_DEBATERS {
        assert!(fc_all.targets_role(role));
    }
    assert!(!fc_all.targets_role(DiscussionParticipantRole::Moderator));

    // Control marker stripping removes [CALL_SEATS] (halfwidth & fullwidth) from headlines.
    assert_eq!(
        strip_leading_control_markers("[CALL_SEATS: A, C] 핵심 쟁점"),
        "핵심 쟁점"
    );
    assert_eq!(
        extract_key_headline(
            "[DEBATE_STATUS: CONTINUE_ROUND]\n[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]\n［CALL_SEATS：A, C］\n[FACT_CHECK_NEEDED: C]\n핵심 대안 비교 결론",
            96
        )
        .as_deref(),
        Some("핵심 대안 비교 결론")
    );
}

#[test]
fn roundtable_prompts_domain_neutrality_and_empty_workspace_contracts() -> TestResult {
    let active3 = [
        DiscussionParticipantRole::A,
        DiscussionParticipantRole::B,
        DiscussionParticipantRole::C,
    ];

    // Roundtable prompts remain strictly domain-neutral without workspace and include roster + 4 constitutions.
    let harness = load_default_preset(None)?;
    let personas = DiscussionAppliedPersonasWire::default();
    let r1_steps =
        build_roundtable_round1_steps(&active3, DiscussionRound1Mode::Parallel, "공공 정책 비교");
    assert_eq!(r1_steps.len(), 4);
    let r2_steps = build_roundtable_called_round_steps(
        &[DiscussionParticipantRole::A, DiscussionParticipantRole::C],
        &active3,
        2,
        4,
        4,
        false,
    );
    let mod_gate_step = r2_steps.last().ok_or("missing mod gate step")?;

    let forbidden_domain_terms = [
        "grep",
        "node_modules",
        "cargo test",
        "창업",
        "투자 유치",
        "CAC",
        "LTV",
    ];
    for step in [&r1_steps[2], &r1_steps[3], mod_gate_step] {
        let prompt = assemble_step_prompt(&PromptBuildInput {
            harness: &harness,
            step,
            goal: "공공 교통 요금 개편안 비교",
            workspace_name: None,
            workspace_path: None,
            participant_id: None,
            skill_instructions: &[],
            personas: &personas,
            moderator_system_prompt: None,
            fallback_persona: None,
            previous_turns: &[],
            compactions: &[],
            assistant_briefs: &[],
            enable_ui_mockups: false,
            context_preset: DiscussionContextPreset::Standard,
            delegation_max_tasks: None,
            roundtable_debaters: Some(&active3),
            round_counter: step.round,
            max_rounds: 4,
        });
        assert!(prompt.contains("[ROUNDTABLE ROSTER"));
        assert!(prompt.contains("참가자 C"));
        for term in forbidden_domain_terms {
            assert!(
                !prompt.contains(term),
                "roundtable prompt leaked domain term `{term}` for {:?}",
                step.role
            );
        }
        if step.role == DiscussionParticipantRole::Moderator {
            assert!(prompt.contains("기계적 절충(물타기) 금지"));
            assert!(prompt.contains("중재자 본인의 객관적·중립적 검토 포함"));
            assert!(prompt.contains("수정안 종결 전 미호명 좌석 영향 점검"));
            assert!(prompt.contains("소수·잔여 이견 출처 보존"));
        }
    }

    // Empty workspace guard applies to seat C identically to A/B.
    let empty_ws = TempDir::create("rt-empty-ws")?;
    let ws_str = empty_ws.path().to_string_lossy().into_owned();
    let seat_c_prompt = assemble_step_prompt(&PromptBuildInput {
        harness: &harness,
        step: &r1_steps[2],
        goal: "빈 폴더 가드 검증",
        workspace_name: Some("empty-room"),
        workspace_path: Some(&ws_str),
        participant_id: Some("seat-3"),
        skill_instructions: &[],
        personas: &personas,
        moderator_system_prompt: None,
        fallback_persona: None,
        previous_turns: &[],
        compactions: &[],
        assistant_briefs: &[],
        enable_ui_mockups: false,
        context_preset: DiscussionContextPreset::Standard,
        delegation_max_tasks: None,
        roundtable_debaters: Some(&active3),
        round_counter: 1,
        max_rounds: 4,
    });
    assert!(seat_c_prompt.contains("[EMPTY WORKSPACE NOTICE"));
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn roundtable_five_seat_parallel_call_seats_scoped_skills_and_concludes() -> TestResult {
    let dir = TempDir::create("discussion-rt-5seat")?;
    let runner = MockRunnerServer::start(|_idx, call| {
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 1 /") {
            return MockRunnerReply::Immediate {
                reply: "[CALL_SEATS: A, C]\n[FACT_CHECK_NEEDED: A, C]\n1라운드 4자 통합: A와 C의 핵심 충돌을 2라운드에서 검증하라.".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 2 /") {
            return MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONCLUDED]\n[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]\n[CALL_SEATS: NONE]\n[FACT_CHECK_NEEDED: NONE]\n## 최종 권고안\nA·C 교차 검증 반영 최종안.\n\n## 남은 이견\n- 참가자 C: 장기 비용 민감도 전제 추가 검증 필요".to_owned(),
                emit_live_thinking: false,
            };
        }
        let role_tag = if call.prompt.contains("역할: 참가자 A") {
            "A"
        } else if call.prompt.contains("역할: 참가자 B") {
            "B"
        } else if call.prompt.contains("역할: 참가자 C") {
            "C"
        } else {
            "D"
        };
        let round_tag = if call.prompt.contains("라운드: 2 /") {
            "R2"
        } else {
            "R1"
        };
        MockRunnerReply::Immediate {
            reply: format!("{round_tag} {role_tag} 근거 발언"),
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    // Validation boundary: gapped seats (d without c, e without d) and inactive skill seat must fail 400.
    let mut gapped_d = roundtable_payload("구멍 좌석 D", 2, None);
    gapped_d["models"]["d"] = seat_json("agy", "gemini-4-argon", "Seat D");
    let (status_gap_d, _) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&gapped_d),
    )
    .await?;
    assert_eq!(status_gap_d, StatusCode::BAD_REQUEST);

    let mut gapped_e = roundtable_payload("구멍 좌석 E", 3, None);
    gapped_e["models"]["e"] = seat_json("codex", "gpt-6.1-sol", "Seat E");
    let (status_gap_e, _) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&gapped_e),
    )
    .await?;
    assert_eq!(status_gap_e, StatusCode::BAD_REQUEST);

    let mut inactive_skill_triad = roundtable_payload("3인 비활성 스킬 차단", 2, None);
    inactive_skill_triad["skillInstructions"] = json!([
        { "id": "only-c", "name": "C Skill", "content": "C body", "participantId": "c" }
    ]);
    let (status_inactive_skill, _) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&inactive_skill_triad),
    )
    .await?;
    assert_eq!(status_inactive_skill, StatusCode::BAD_REQUEST);

    // 5-seat Roundtable (A, B, C, D + Moderator), default round1Mode = parallel, scoped skills for C ("seat-3") & D ("d" alias).
    let mut payload = roundtable_payload("5인 다자 합동 회의 병렬 및 호명 검증", 4, None);
    payload["maxRounds"] = json!(4);
    payload["personas"] = json!({
        "triadPersonaId": "roundtable-4-perspectives",
        "d": "security-redteam"
    });
    payload["models"]["c"]["attachedSkills"] = json!(["skill-c"]);
    payload["models"]["d"]["attachedSkills"] = json!(["skill-d"]);
    payload["skillInstructions"] = json!([
        { "id": "skill-c", "name": "Skill C", "content": "SECRET_SKILL_FOR_SEAT_C", "participantId": "seat-3" },
        { "id": "skill-d", "name": "Skill D", "content": "SECRET_SKILL_FOR_SEAT_D", "participantId": "d" }
    ]);

    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["round1Mode"], "parallel");
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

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
    assert_eq!(completed["round1Mode"], "parallel");
    assert_eq!(
        completed["personas"]["c"]["personaId"],
        "roundtable-4-perspectives:c"
    );
    assert_eq!(completed["personas"]["d"]["personaId"], "security-redteam");

    // 4 R1 debaters + 1 R1 Mod + 2 called R2 debaters (A, C) + 1 R2 Mod = 8 turns!
    let turns = completed["turns"].as_array().ok_or("missing turns")?;
    assert_eq!(turns.len(), 8);
    let r2_roles: Vec<&str> = turns
        .iter()
        .filter(|t| t["roundIndex"] == 2)
        .filter_map(|t| t["role"].as_str())
        .collect();
    assert_eq!(r2_roles, vec!["a", "c", "moderator"]);

    // Verify blind isolation, scoped skill isolation, and sequential R2 visibility (C sees R2 A).
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(calls.len(), 8);
        let r1_debaters: Vec<_> = calls
            .iter()
            .filter(|c| c.prompt.contains("라운드: 1 /") && !c.prompt.contains("역할: 중재자"))
            .collect();
        assert_eq!(r1_debaters.len(), 4);
        for call in &r1_debaters {
            assert!(!call.prompt.contains("[PREVIOUS TURNS]"));
            assert!(call.prompt.contains("[ROUNDTABLE ROSTER"));
        }
        let c_r1 = r1_debaters
            .iter()
            .find(|c| c.prompt.contains("역할: 참가자 C"))
            .ok_or("missing C R1 call")?;
        assert!(c_r1.prompt.contains("SECRET_SKILL_FOR_SEAT_C"));
        assert!(!c_r1.prompt.contains("SECRET_SKILL_FOR_SEAT_D"));
        let d_r1 = r1_debaters
            .iter()
            .find(|c| c.prompt.contains("역할: 참가자 D"))
            .ok_or("missing D R1 call")?;
        assert!(d_r1.prompt.contains("SECRET_SKILL_FOR_SEAT_D"));
        assert!(!d_r1.prompt.contains("SECRET_SKILL_FOR_SEAT_C"));

        let c_r2 = calls
            .iter()
            .find(|c| c.prompt.contains("역할: 참가자 C") && c.prompt.contains("라운드: 2 /"))
            .ok_or("missing C R2 call")?;
        assert!(c_r2.prompt.contains("R2 A 근거 발언"));
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn roundtable_sequential_round1_and_malformed_call_seats_failsafe_to_all() -> TestResult {
    let dir = TempDir::create("discussion-rt-seq-failsafe")?;
    let runner = MockRunnerServer::start(|_idx, call| {
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 1 /") {
            return MockRunnerReply::Immediate {
                reply: "[CALL_SEATS: ZZZ_INVALID]\n오타 호명 테스트".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 2 /") {
            return MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONCLUDED]\n[CONSENSUS_OUTCOME: EXPLICIT_CONSENSUS]\n[CALL_SEATS: NONE]\n전원 폴백 수렴 결론".to_owned(),
                emit_live_thinking: false,
            };
        }
        let role = if call.prompt.contains("역할: 참가자 A") {
            "A"
        } else if call.prompt.contains("역할: 참가자 B") {
            "B"
        } else {
            "C"
        };
        MockRunnerReply::Immediate {
            reply: format!("SEQ_{role}_BODY"),
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let payload = roundtable_payload("순차 1R 및 CALL_SEATS 폴백", 3, Some("sequential"));
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["round1Mode"], "sequential");
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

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
    assert_eq!(completed["round1Mode"], "sequential");

    // R1: A, B, C, Mod (4) + R2 Fail-Safe ALL: A, B, C, Mod (4) = 8 turns.
    let turns = completed["turns"].as_array().ok_or("missing turns")?;
    let roles: Vec<&str> = turns.iter().filter_map(|t| t["role"].as_str()).collect();
    assert_eq!(
        roles,
        vec!["a", "b", "c", "moderator", "a", "b", "c", "moderator"]
    );

    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        // Sequential R1: C sees both A and B!
        assert!(calls[1].prompt.contains("SEQ_A_BODY"));
        assert!(calls[2].prompt.contains("SEQ_A_BODY"));
        assert!(calls[2].prompt.contains("SEQ_B_BODY"));
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn roundtable_parallel_r1_partial_quota_failure_preserves_completed_and_resumes_only_failed_seat()
-> TestResult {
    let dir = TempDir::create("discussion-rt-partial-quota")?;
    let alpha_r1_calls = Arc::new(AtomicUsize::new(0));
    let beta_r1_calls = Arc::new(AtomicUsize::new(0));
    let delta_r1_calls = Arc::new(AtomicUsize::new(0));
    let alpha_counter = Arc::clone(&alpha_r1_calls);
    let beta_counter = Arc::clone(&beta_r1_calls);
    let delta_counter = Arc::clone(&delta_r1_calls);

    let runner = MockRunnerServer::start(move |_idx, call| {
        if call.model_id == "claude-opus-5-5" {
            return MockRunnerReply::QuotaExhausted {
                text_preview: "부분 초안".to_owned(),
                diagnostic: "HTTP 429 quota exhausted for seat C".to_owned(),
            };
        }
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 1 /") {
            return MockRunnerReply::Immediate {
                reply: "[CALL_SEATS: C, D]\n[FACT_CHECK_NEEDED: NONE]\n재개 후 4자 통합: C와 D를 호명한다.".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 2 /") {
            return MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONCLUDED]\n[CONSENSUS_OUTCOME: EXPLICIT_CONSENSUS]\n[CALL_SEATS: NONE]\n복구 완주 결론".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("라운드: 1 /") {
            if call.prompt.contains("역할: 참가자 A") {
                alpha_counter.fetch_add(1, Ordering::SeqCst);
            } else if call.prompt.contains("역할: 참가자 B") {
                beta_counter.fetch_add(1, Ordering::SeqCst);
            } else if call.prompt.contains("역할: 참가자 D") {
                delta_counter.fetch_add(1, Ordering::SeqCst);
            }
        }
        MockRunnerReply::Immediate {
            reply: format!("OK model={}", call.model_id),
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let payload = roundtable_payload("1R 병렬 부분 실패 복구", 4, Some("parallel"));
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, partial) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(partial["status"], "partial");
    assert_eq!(partial["quotaExhaustedRole"], "c");
    assert_eq!(partial["steps"][0]["status"], "completed");
    assert_eq!(partial["steps"][1]["status"], "completed");
    assert_eq!(partial["steps"][2]["status"], "failed");
    assert_eq!(partial["steps"][3]["status"], "completed");
    assert_eq!(partial["steps"][4]["status"], "stopped");
    let partial_turns = partial["turns"].as_array().ok_or("missing partial turns")?;
    assert_eq!(partial_turns.len(), 3);

    // Fail-closed: Resume must reject seat-count mismatch (5->3 or 5->6) without mutating DB.
    let mut shrunk_models: DiscussionModelsWire =
        serde_json::from_value(payload["models"].clone())?;
    shrunk_models.c = None;
    shrunk_models.d = None;
    let (shrink_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({ "models": shrunk_models })),
    )
    .await?;
    assert_eq!(shrink_status, StatusCode::BAD_REQUEST);

    let mut expanded_models: DiscussionModelsWire =
        serde_json::from_value(payload["models"].clone())?;
    expanded_models.e = Some(DiscussionSeatSpecWire {
        id: "claude-sonnet-5-5".to_owned(),
        label: Some("Seat E Extra".to_owned()),
        provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Claude,
        model_id: "claude-sonnet-5-5".to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
        assistant_count: 0,
        assistant: None,
    });
    let (expand_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({ "models": expanded_models })),
    )
    .await?;
    assert_eq!(expand_status, StatusCode::BAD_REQUEST);

    let (_, untouched) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(untouched["status"], "partial");
    assert_eq!(untouched["quotaExhaustedRole"], "c");
    assert_eq!(untouched["models"]["c"]["modelId"], "claude-opus-5-5");
    assert!(!untouched["models"]["d"].is_null());
    assert!(untouched["models"]["e"].is_null());

    // Swap ONLY seat C's model and Resume.
    let mut swapped_models: DiscussionModelsWire =
        serde_json::from_value(payload["models"].clone())?;
    swapped_models.c = Some(DiscussionSeatSpecWire {
        id: "claude-sonnet-5-5".to_owned(),
        label: Some("Seat C Backup".to_owned()),
        provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Claude,
        model_id: "claude-sonnet-5-5".to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
        assistant_count: 0,
        assistant: None,
    });
    let (resume_status, resumed) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({ "models": swapped_models })),
    )
    .await?;
    assert_eq!(resume_status, StatusCode::OK, "{resumed}");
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
    assert_eq!(completed["models"]["c"]["modelId"], "claude-sonnet-5-5");
    assert!(completed["quotaExhaustedRole"].is_null());

    // A, B, D must each have run EXACTLY ONCE in Round 1 (never re-run on Resume!).
    assert_eq!(alpha_r1_calls.load(Ordering::SeqCst), 1);
    assert_eq!(beta_r1_calls.load(Ordering::SeqCst), 1);
    assert_eq!(delta_r1_calls.load(Ordering::SeqCst), 1);

    // Resumed seat C in Round 1 must still be blind (no [PREVIOUS TURNS]).
    {
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let c_resume_call = calls
            .iter()
            .find(|c| c.model_id == "claude-sonnet-5-5" && c.prompt.contains("라운드: 1 /"))
            .ok_or("missing resumed seat C R1 call")?;
        assert!(!c_resume_call.prompt.contains("[PREVIOUS TURNS]"));
    }

    let r2_roles: Vec<&str> = completed["turns"]
        .as_array()
        .ok_or("missing completed turns")?
        .iter()
        .filter(|t| t["roundIndex"] == 2)
        .filter_map(|t| t["role"].as_str())
        .collect();
    assert_eq!(r2_roles, vec!["c", "d", "moderator"]);

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn roundtable_extension_decision_post_completion_intervention_and_fork_contracts()
-> TestResult {
    let dir = TempDir::create("discussion-rt-ext-int-fork")?;
    let runner = MockRunnerServer::start(|_idx, call| {
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 1 /") {
            return MockRunnerReply::Immediate {
                reply: "[CALL_SEATS: A, B]\n1R 통합".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 2 /") {
            return MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONTINUE_ROUND]\n[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]\n[CALL_SEATS: B, C]\n최대 라운드 도달, B와 C 추가 검증 연장 요청".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 3 /") {
            return MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONCLUDED]\n[CONSENSUS_OUTCOME: EXPLICIT_CONSENSUS]\n[CALL_SEATS: NONE]\n3R 연장 후 최종 확정".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("역할: 중재자")
            && call.prompt.contains("[ROUNDTABLE MODERATOR STEERING & SEAT CALLING]")
        {
            return MockRunnerReply::Immediate {
                reply: "[CALL_SEATS: A, C]\n[FACT_CHECK_NEEDED: NONE]\n후속 질문 반영: A와 C가 답하라.".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("역할: 중재자") {
            return MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONCLUDED]\n[CONSENSUS_OUTCOME: EXPLICIT_CONSENSUS]\n[CALL_SEATS: NONE]\n후속 질문 결론 갱신 완료".to_owned(),
                emit_live_thinking: false,
            };
        }
        MockRunnerReply::Immediate {
            reply: "토론자 응답".to_owned(),
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let mut payload = roundtable_payload("연장·후속개입·포크 검증", 3, Some("parallel"));
    payload["maxRounds"] = json!(2);
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, paused_ext) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(paused_ext["status"], "partial");
    assert!(paused_ext["pendingExtension"].is_object());

    // 1. Approve extension -> Round 3 runs ONLY B, C, Moderator from R2's [CALL_SEATS: B, C].
    let (ext_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/extension-decision"),
        Some(&token),
        Some(&json!({ "approve": true, "extraRounds": 1 })),
    )
    .await?;
    assert_eq!(ext_status, StatusCode::OK);
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, done_ep1) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(done_ep1["status"], "completed");
    let r3_roles: Vec<&str> = done_ep1["turns"]
        .as_array()
        .ok_or("missing turns")?
        .iter()
        .filter(|t| t["roundIndex"] == 3)
        .filter_map(|t| t["role"].as_str())
        .collect();
    assert_eq!(r3_roles, vec!["b", "c", "moderator"]);

    // 2. Post-completion follow-up intervention -> Steering Mod calls [A, C] -> A, C, Mod conclusion update.
    let (int_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({
            "text": "장기 운영 비용 제약도 반영해 재검토해 주세요.",
            "requestId": "rt-followup-1"
        })),
    )
    .await?;
    assert_eq!(int_status, StatusCode::OK);
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, done_ep2) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(done_ep2["status"], "completed");
    let r4_roles: Vec<&str> = done_ep2["turns"]
        .as_array()
        .ok_or("missing ep2 turns")?
        .iter()
        .filter(|t| t["roundIndex"] == 4)
        .filter_map(|t| t["role"].as_str())
        .collect();
    assert_eq!(r4_roles, vec!["human", "moderator", "a", "c", "moderator"]);

    // 3. Fork preserves seat C and round1Mode.
    let (fork_status, forked) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/fork"),
        Some(&token),
        Some(&json!({
            "upToTurnSeq": 4,
            "branchLabel": "rt-fork-check"
        })),
    )
    .await?;
    assert_eq!(fork_status, StatusCode::CREATED, "{forked}");
    assert_eq!(forked["models"]["c"]["modelId"], "claude-opus-5-5");
    assert_eq!(forked["round1Mode"], "parallel");

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn roundtable_mid_round_intervention_injects_moderator_steering_before_remaining_seats()
-> TestResult {
    let dir = TempDir::create("discussion-rt-mid-int")?;
    let r2_a_started = Arc::new(Notify::new());
    let release_r2_a = Arc::new(Notify::new());
    let started_ref = Arc::clone(&r2_a_started);
    let release_ref = Arc::clone(&release_r2_a);

    let runner = MockRunnerServer::start(move |_idx, call| {
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 1 /") {
            return MockRunnerReply::Immediate {
                reply: "[CALL_SEATS: A, C]\n1R 통합".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("역할: 참가자 A") && call.prompt.contains("라운드: 2 /") {
            return MockRunnerReply::HoldUntilReleased {
                notify_started: Arc::clone(&started_ref),
                release: Arc::clone(&release_ref),
                reply: "R2 A 답변".to_owned(),
            };
        }
        if call.prompt.contains("역할: 중재자")
            && call.prompt.contains("[ROUNDTABLE MODERATOR STEERING & SEAT CALLING]")
        {
            return MockRunnerReply::Immediate {
                reply: "[CALL_SEATS: C]\n중간 개입 반영 스티어링 지침".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.prompt.contains("역할: 중재자") && call.prompt.contains("라운드: 2 /") {
            return MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONCLUDED]\n[CONSENSUS_OUTCOME: EXPLICIT_CONSENSUS]\n[CALL_SEATS: NONE]\n중간 개입 반영 최종 결론".to_owned(),
                emit_live_thinking: false,
            };
        }
        MockRunnerReply::Immediate {
            reply: "일반 응답".to_owned(),
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let payload = roundtable_payload("중간 개입 다자 스티어링", 3, Some("parallel"));
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    // Wait until Round 2 seat A starts, inject a mid-round intervention, then release A.
    r2_a_started.notified().await;
    let (int_status, int_body) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({
            "text": "중간 조건: 예산 상한 제약도 함께 검토하세요.",
            "requestId": "rt-mid-int-1"
        })),
    )
    .await?;
    assert_eq!(int_status, StatusCode::OK, "{int_body}");
    release_r2_a.notify_waiters();

    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, completed) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(completed["status"], "completed");

    // Round 2 order: A -> human -> Moderator (steering) -> C -> Moderator (concluded).
    let r2_roles: Vec<&str> = completed["turns"]
        .as_array()
        .ok_or("missing turns")?
        .iter()
        .filter(|t| t["roundIndex"] == 2)
        .filter_map(|t| t["role"].as_str())
        .collect();
    assert_eq!(r2_roles, vec!["a", "human", "moderator", "c", "moderator"]);
    let r2_turns: Vec<&Value> = completed["turns"]
        .as_array()
        .ok_or("missing turns")?
        .iter()
        .filter(|t| t["roundIndex"] == 2)
        .collect();
    assert_eq!(r2_turns[2]["isSteering"], true);

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn triad_resume_rejects_expanding_to_roundtable_models() -> TestResult {
    let dir = TempDir::create("discussion-triad-resume-seat-mismatch")?;
    let runner = MockRunnerServer::start(|_idx, call| {
        if call.prompt.contains("역할: 참가자 A") {
            return MockRunnerReply::QuotaExhausted {
                text_preview: "부분 초안".to_owned(),
                diagnostic: "HTTP 429 quota exhausted for seat A".to_owned(),
            };
        }
        MockRunnerReply::Immediate {
            reply: "정상 응답".to_owned(),
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let triad_payload = json!({
        "goal": "3자 세션 재개 좌석 수 고정 계약 검증",
        "models": {
            "a": seat_json("codex", "gpt-6.2-sol", "high"),
            "moderator": seat_json("codex", "gpt-6.2-astra", "high"),
            "b": seat_json("agy", "gemini-4-hydrogen", "high"),
        },
        "maxRounds": 2,
    });
    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&triad_payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    // Attempt to resume a 3-seat Triad session with 4-seat Roundtable models -> must fail-closed 400.
    let mut expanded_models: DiscussionModelsWire =
        serde_json::from_value(triad_payload["models"].clone())?;
    expanded_models.c = Some(DiscussionSeatSpecWire {
        id: "claude-sonnet-5-5".to_owned(),
        label: Some("Seat C Illegal".to_owned()),
        provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Claude,
        model_id: "claude-sonnet-5-5".to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
        assistant_count: 0,
        assistant: None,
    });
    let (resume_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({ "models": expanded_models })),
    )
    .await?;
    assert_eq!(resume_status, StatusCode::BAD_REQUEST);

    let (_, unchanged) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(unchanged["status"], "partial");
    assert!(unchanged["models"]["c"].is_null());
    assert!(unchanged["round1Mode"].is_null());

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

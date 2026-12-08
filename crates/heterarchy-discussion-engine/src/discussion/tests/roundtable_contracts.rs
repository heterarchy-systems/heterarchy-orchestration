use crate::discussion::prompt::{
    FactCheckNeed, PromptBuildInput, assemble_step_prompt, build_roundtable_called_round_steps,
    build_roundtable_round1_steps, extract_key_headline, parse_call_seats, parse_fact_check_needed,
    strip_leading_control_markers,
};
use crate::discussion::wire::{
    DiscussionAppliedPersonasWire, DiscussionContextPreset, DiscussionRound1Mode,
};
use crate::discussion_harness::{DiscussionParticipantRole, load_default_preset};

use super::{TempDir, TestResult};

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

//! Contracts for the Moderator gate markers, outcome classification, the phase trailer hints and
//! the format-repair excerpt.

use super::*;
use crate::discussion::prompt::{
    AssistantDelegationTask, AssistantScoutPromptInput, DelegationDecision, FactCheckNeed,
    GateDecision, allocate_water_filling_brief_bytes, build_assistant_scout_prompt,
    build_format_repair_prompt, classify_synthesis_outcome, engine_fixed_envelope_wrapper,
    extract_key_headline, parse_delegation_reply, parse_fact_check_needed, parse_gate_decision,
    parse_gate_markers, sanitize_assistant_fact_report, should_continue_round,
    should_open_triad_assistant_gate,
};
use crate::discussion::wire::{
    DiscussionConsensusOutcome, DiscussionContextPreset, DiscussionEvidenceRelation,
    DiscussionEvidenceStatus, DiscussionIssueCategory, DiscussionIssueConsensusGrade,
    DiscussionIssueStatus, DiscussionPhaseKind, DiscussionRole, DiscussionSeatAssistantSpecWire,
    DiscussionSeatSpecWire, DiscussionSkillInstructionWire, DiscussionStanceKind,
    DiscussionTurnWire,
};

const CONCLUDED: &str = "CONCLUDED";
const CONTINUE: &str = "CONTINUE_ROUND";

fn decision(reply: &str) -> GateDecision {
    parse_gate_decision(reply, CONCLUDED, CONTINUE)
}

/// Values listed after `field:` on the `허용 값` line of a phase hint.
fn hinted_values(phase: DiscussionPhaseKind, field: &str) -> TestResult<Vec<String>> {
    let hint = engine_fixed_envelope_wrapper(phase);
    let line = hint
        .lines()
        .find(|line| line.starts_with("허용 값") && line.contains(&format!("{field}: ")))
        .ok_or_else(|| format!("{phase:?} hint has no allowed-values entry for {field}"))?;
    let after = line
        .split_once(&format!("{field}: "))
        .map(|(_, rest)| rest)
        .unwrap_or_default();
    Ok(after
        .split(';')
        .next()
        .unwrap_or_default()
        .split('|')
        .map(|value| value.trim().to_owned())
        .collect())
}

fn assert_hint_matches_enum<E>(
    phase: DiscussionPhaseKind,
    field: &str,
    all_variants: &[E],
) -> TestResult
where
    E: serde::Serialize + serde::de::DeserializeOwned + std::fmt::Debug + PartialEq,
{
    let listed = hinted_values(phase, field)?;
    for value in &listed {
        let parsed: Result<E, _> = serde_json::from_value(json!(value));
        assert!(
            parsed.is_ok(),
            "{phase:?} hint lists `{value}` for {field}, which the wire enum rejects"
        );
    }
    let mut expected: Vec<String> = all_variants
        .iter()
        .map(|variant| serde_json::to_value(variant).map(|v| v.as_str().unwrap_or("").to_owned()))
        .collect::<Result<_, _>>()?;
    let mut listed_sorted = listed;
    expected.sort();
    listed_sorted.sort();
    assert_eq!(
        listed_sorted, expected,
        "{phase:?} hint for {field} must list exactly the enum values the engine accepts"
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn phase_hints_list_exactly_the_wire_enum_values() -> TestResult {
    // Adding a variant breaks these exhaustive matches, forcing the hint list below to be updated.
    fn _guard(
        category: DiscussionIssueCategory,
        status: DiscussionIssueStatus,
        stance: DiscussionStanceKind,
        grade: DiscussionIssueConsensusGrade,
        evidence: DiscussionEvidenceStatus,
        relation: DiscussionEvidenceRelation,
    ) {
        match category {
            DiscussionIssueCategory::FactConflict
            | DiscussionIssueCategory::CausalModelDiff
            | DiscussionIssueCategory::AssumptionScopeDiff
            | DiscussionIssueCategory::ValueCriteriaDiff
            | DiscussionIssueCategory::MissingEvidence => {}
        }
        match status {
            DiscussionIssueStatus::Active
            | DiscussionIssueStatus::Backlog
            | DiscussionIssueStatus::Resolved
            | DiscussionIssueStatus::Deferred
            | DiscussionIssueStatus::Unresolved => {}
        }
        match stance {
            DiscussionStanceKind::Support
            | DiscussionStanceKind::ConditionalSupport
            | DiscussionStanceKind::Oppose
            | DiscussionStanceKind::Abstain
            | DiscussionStanceKind::NoResponse => {}
        }
        match grade {
            DiscussionIssueConsensusGrade::UnanimousConsensus
            | DiscussionIssueConsensusGrade::ConditionalConvergence
            | DiscussionIssueConsensusGrade::RemainingDisagreement
            | DiscussionIssueConsensusGrade::ModeratorSynthesis
            | DiscussionIssueConsensusGrade::InsufficientEvidence => {}
        }
        match evidence {
            DiscussionEvidenceStatus::SourceVerified
            | DiscussionEvidenceStatus::AttachmentCited
            | DiscussionEvidenceStatus::ClaimCompared
            | DiscussionEvidenceStatus::NumericChecked
            | DiscussionEvidenceStatus::Unverified
            | DiscussionEvidenceStatus::NotApplicableValue => {}
        }
        match relation {
            DiscussionEvidenceRelation::Supports
            | DiscussionEvidenceRelation::Contradicts
            | DiscussionEvidenceRelation::Insufficient => {}
        }
    }
    use DiscussionEvidenceStatus as Ev;
    use DiscussionIssueCategory as Cat;
    use DiscussionIssueConsensusGrade as Grade;
    use DiscussionIssueStatus as St;

    let all_evidence = [
        Ev::SourceVerified,
        Ev::AttachmentCited,
        Ev::ClaimCompared,
        Ev::NumericChecked,
        Ev::Unverified,
        Ev::NotApplicableValue,
    ];
    assert_hint_matches_enum(
        DiscussionPhaseKind::Phase2IssueStructuring,
        "issues.category",
        &[
            Cat::FactConflict,
            Cat::CausalModelDiff,
            Cat::AssumptionScopeDiff,
            Cat::ValueCriteriaDiff,
            Cat::MissingEvidence,
        ],
    )?;
    assert_hint_matches_enum(
        DiscussionPhaseKind::Phase2IssueStructuring,
        "issues.status",
        &[
            St::Active,
            St::Backlog,
            St::Resolved,
            St::Deferred,
            St::Unresolved,
        ],
    )?;
    assert_hint_matches_enum(
        DiscussionPhaseKind::Phase1Opening,
        "evidenceRefs.status",
        &all_evidence,
    )?;
    assert_hint_matches_enum(
        DiscussionPhaseKind::Phase1Opening,
        "evidenceRefs.modelRelation",
        &[
            DiscussionEvidenceRelation::Supports,
            DiscussionEvidenceRelation::Contradicts,
            DiscussionEvidenceRelation::Insufficient,
        ],
    )?;
    // `no_response` is assigned by the engine for missing stances; participants must not emit it.
    assert_hint_matches_enum(
        DiscussionPhaseKind::Phase4FinalStance,
        "finalStances.stance",
        &[
            DiscussionStanceKind::Support,
            DiscussionStanceKind::ConditionalSupport,
            DiscussionStanceKind::Oppose,
            DiscussionStanceKind::Abstain,
        ],
    )?;
    assert_hint_matches_enum(
        DiscussionPhaseKind::Phase5Synthesis,
        "issueOutcomes.proposedGrade",
        &[
            Grade::UnanimousConsensus,
            Grade::ConditionalConvergence,
            Grade::RemainingDisagreement,
            Grade::ModeratorSynthesis,
            Grade::InsufficientEvidence,
        ],
    )?;
    assert_hint_matches_enum(
        DiscussionPhaseKind::Phase5Synthesis,
        "issueOutcomes.evidenceStatus",
        &all_evidence,
    )?;
    Ok(())
}

#[test]
fn repair_excerpt_keeps_the_whole_trailer_that_follows_a_long_prose_head() {
    let prose = "가".repeat(4_367);
    let json_body = format!(
        "{{\"issues\":[{{\"issueId\":\"iss-1\",\"title\":\"{}\"}}]}}",
        "나".repeat(9_000)
    );
    let reply = format!("{prose}\n```heterarchy-discussion-json\n{json_body}\n```\n");
    assert!(reply.chars().count() > 13_000);

    let repair = build_format_repair_prompt(
        DiscussionPhaseKind::Phase2IssueStructuring,
        "moderator",
        &reply,
        "unknown variant",
    );
    assert!(
        repair.contains(&json_body),
        "repair model must see the complete JSON body it has to fix"
    );
    assert!(repair.contains("~~~quoted-discussion-json"));
    assert!(
        repair.contains("본문 중간"),
        "omission of the prose middle must be marked"
    );
    // The prose head is bounded; the full prose is not replayed.
    assert!(!repair.contains(&prose));
    assert!(repair.contains(&"가".repeat(4_000)));

    // An oversized trailer keeps its tail and says so.
    let huge = format!(
        "본문\n```heterarchy-discussion-json\n{}TAIL_MARK\n```",
        "x".repeat(30_000)
    );
    let repair = build_format_repair_prompt(
        DiscussionPhaseKind::Phase2IssueStructuring,
        "moderator",
        &huge,
        "parse",
    );
    assert!(repair.contains("TAIL_MARK"));
    assert!(repair.contains("구조화 트레일러 앞부분"));

    // Without a trailer fence the excerpt is just the bounded head.
    let plain = format!("{}ZZ_END", "y".repeat(9_000));
    let repair = build_format_repair_prompt(
        DiscussionPhaseKind::Phase2IssueStructuring,
        "moderator",
        &plain,
        "no block",
    );
    assert!(!repair.contains("ZZ_END"));
    assert!(repair.contains(&"y".repeat(8_000)));
}

#[test]
fn gate_marker_must_be_a_real_marker_line_never_a_body_word() {
    // Missing, typo'd, and body-only mentions never conclude or continue by themselves.
    assert_eq!(
        decision("결론은 concluded 되었다고 본다."),
        GateDecision::Missing
    );
    assert_eq!(
        decision("[DEBATE_STATUS: CONTINUE]\n본문"),
        GateDecision::Missing
    );
    assert_eq!(
        decision("마커는 `[DEBATE_STATUS: CONCLUDED]` 형식으로 적는다."),
        GateDecision::Missing,
        "a marker embedded in a prose sentence is not a marker line"
    );
    // Real shapes: a one-line preface before the marker; decoration; spacing and tag variants.
    assert_eq!(
        decision(
            "중재자 규칙을 적용해, 다음 라운드가 필요합니다.\n\n[DEBATE_STATUS: CONTINUE_ROUND]\n\n## 본문"
        ),
        GateDecision::Continue
    );
    assert_eq!(
        decision("> **[debate_status : continue round]**"),
        GateDecision::Continue
    );
    assert_eq!(
        decision("`[DEBATE_STATUS: Concluded]`"),
        GateDecision::Concluded
    );
    assert_eq!(
        decision("[DEBATE_STATUS: continue-round]"),
        GateDecision::Continue
    );
    // The first recognised marker wins; unknown tags are skipped; fenced samples are ignored.
    assert_eq!(
        decision("[DEBATE_STATUS: CONCLUDED]\n본문\n[DEBATE_STATUS: CONTINUE_ROUND]"),
        GateDecision::Concluded
    );
    assert_eq!(
        decision("[DEBATE_STATUS: MAYBE]\n[DEBATE_STATUS: CONTINUE_ROUND]"),
        GateDecision::Continue
    );
    assert_eq!(
        decision("```\n[DEBATE_STATUS: CONCLUDED]\n```\n[DEBATE_STATUS: CONTINUE_ROUND]"),
        GateDecision::Continue
    );
    assert_eq!(
        parse_gate_markers("[DEBATE_STATUS: CONCLUDED]", CONCLUDED, CONTINUE),
        (false, true)
    );
}

#[test]
fn missing_gate_marker_below_the_cap_continues_instead_of_concluding() {
    let untagged = "합의가 이뤄졌다고 판단합니다. concluded.";
    assert!(should_continue_round(untagged, CONCLUDED, CONTINUE, 2, 4));
    assert!(!should_continue_round(untagged, CONCLUDED, CONTINUE, 4, 4));
    assert!(!should_continue_round(
        "[DEBATE_STATUS: CONCLUDED]\n끝",
        CONCLUDED,
        CONTINUE,
        2,
        4
    ));
    assert!(!should_continue_round(
        "[DEBATE_STATUS: CONTINUE_ROUND]",
        CONCLUDED,
        CONTINUE,
        4,
        4
    ));
}

fn classify(reply: &str) -> (DiscussionConsensusOutcome, bool) {
    let c = classify_synthesis_outcome(reply, CONCLUDED, CONTINUE);
    (c.consensus_outcome, c.has_concrete_disagreement)
}

#[test]
fn explicit_outcome_marker_overrides_text_heuristics() {
    use DiscussionConsensusOutcome::{
        ExplicitConsensus, InsufficientEvidence, RemainingDisagreement,
    };
    // A remaining-disagreement section is ignored when the moderator declared consensus.
    assert_eq!(
        classify(
            "[DEBATE_STATUS: CONCLUDED]\n[CONSENSUS_OUTCOME: EXPLICIT_CONSENSUS]\n## 남은 이견\n- WAL 정책이 미해결"
        ),
        (ExplicitConsensus, false)
    );
    // And a clean body does not hide a declared disagreement.
    assert_eq!(
        classify(
            "[DEBATE_STATUS: CONCLUDED]\n[consensus_outcome: remaining disagreement]\n모두 합의했습니다."
        ),
        (RemainingDisagreement, true)
    );
    assert_eq!(
        classify("[DEBATE_STATUS: CONCLUDED]\n[INSUFFICIENT_EVIDENCE]\n본문"),
        (InsufficientEvidence, false)
    );
    // Marker examples inside fenced code are not declarations.
    assert_eq!(
        classify("```\n[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]\n```\n모두 합의했습니다."),
        (ExplicitConsensus, false)
    );
}

#[test]
fn fallback_classifier_ignores_negated_disagreement_but_keeps_real_ones() {
    use DiscussionConsensusOutcome::{ExplicitConsensus, RemainingDisagreement};
    // Real moderator shape (live 01a220): "no real disagreement" section plus a sentence that
    // says the remaining disagreement was settled by the decisions below.
    let settled = "[DEBATE_STATUS: CONCLUDED]\n\n양측의 남은 이견은 사실 관계가 아니라 **완료 판정을 얼마나 엄격하게 할지**에 관한 것이었고, 아래 결정으로 모두 정리됩니다. 그래서 이번 라운드에서 종결합니다.\n\n## 6. 남은 이견\n\n- **실질적인 이견은 없습니다.** 2라운드에서 양측이 갈렸던 세 쟁점은 모두 수렴했습니다.\n";
    assert_eq!(classify(settled), (ExplicitConsensus, false));

    for negated in [
        "## 남은 이견\n- 이견이 남아 있지 않습니다.",
        "## 남은 이견\n- 없음 (모든 쟁점 합의)",
        "## Remaining disagreement\n- No remaining disagreement.",
        "## 남은 이견\n- **없음**",
    ] {
        assert_eq!(
            classify(&format!("[DEBATE_STATUS: CONCLUDED]\n{negated}")),
            (ExplicitConsensus, false),
            "{negated}"
        );
    }

    // Real moderator shape (live 01a218): concluded, but genuinely hands disagreement off.
    let handed_off = "[DEBATE_STATUS: CONCLUDED]\n\n남은 이견은 \"이점이 있는가\"에 관한 것이 아닙니다. 자동 수리를 하려면 어떤 계약이 먼저 필요한지에 관한 구현 문제입니다.\n\n### 5. 남은 이견 (구현 단계로 이관)\n\n- **Runner 무영속 유지와 무인 자동 수리의 가용성은 서로 맞바꿔야 하는 관계입니다.** 이 선택은 사용자의 결정이 필요합니다.\n- **HUD의 비용이 거의 없다는 주장은 근거가 없습니다.**\n";
    assert_eq!(classify(handed_off), (RemainingDisagreement, true));
    // A "resolved" phrase does not exempt a line that still names an open point.
    assert_eq!(
        classify(
            "[DEBATE_STATUS: CONCLUDED]\n## 남은 이견\n- 캐시 정책은 해소되었으나 WAL 순서는 여전히 미해결"
        ),
        (RemainingDisagreement, true)
    );
}

#[test]
fn gate_instructions_are_single_sourced_and_require_both_markers() -> TestResult {
    for preset in [
        None,
        Some("architecture-critique"),
        Some("blind-parallel-debate"),
    ] {
        let harness = crate::discussion_harness::load_default_preset(preset)?;
        let gate = &harness.convergence_gate;
        for text in [
            &gate.gate_instruction_template,
            &gate.final_synthesis_instruction,
        ] {
            assert!(text.contains("[DEBATE_STATUS: CONCLUDED]"));
            assert!(text.contains("[DEBATE_STATUS: CONTINUE_ROUND]"));
            assert!(text.contains("[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]"));
            assert!(text.contains("[CONSENSUS_OUTCOME: EXPLICIT_CONSENSUS]"));
            assert!(text.contains("[CONSENSUS_OUTCOME: INSUFFICIENT_EVIDENCE]"));
            assert!(text.contains("[FACT_CHECK_NEEDED: NONE]"));
            assert!(text.contains("[FACT_CHECK_NEEDED: A]"));
            assert!(text.contains("[FACT_CHECK_NEEDED: B]"));
            assert!(text.contains("[FACT_CHECK_NEEDED: BOTH]"));
        }
        assert!(!gate.final_synthesis_instruction.contains("효력이 없다"));

        let gate_instructions = harness
            .initial_steps
            .iter()
            .filter(|s| s.convergence_gate)
            .map(|s| &s.instruction)
            .chain(
                harness
                    .adaptive_round_steps
                    .iter()
                    .filter(|s| s.convergence_gate)
                    .map(|s| &s.instruction),
            )
            .chain(
                harness
                    .human_followup_steps
                    .iter()
                    .filter(|s| s.convergence_gate)
                    .map(|s| &s.instruction),
            );
        for instruction in gate_instructions {
            assert!(
                !instruction.contains("DEBATE_STATUS") && !instruction.contains("ROUND 2/4"),
                "step instructions must not duplicate the footer's gate text: {instruction}"
            );
        }
    }
    Ok(())
}

#[test]
fn ui_mockup_prompt_contract_activates_only_when_enabled() -> TestResult {
    let harness = crate::discussion_harness::load_default_preset(None)?;
    let personas = crate::discussion::wire::DiscussionAppliedPersonasWire::default();
    let step_a = DiscussionStepWire {
        step_index: 0,
        round: 1,
        role: DiscussionParticipantRole::A,
        opening: true,
        blind_parallel: false,
        convergence_gate: false,
        is_steering: false,
        short_label: "A 첫 의견".to_owned(),
        title: "참가자 A 제안".to_owned(),
        instruction: "UI 설계를 제안하라.".to_owned(),
        status: DiscussionStepStatus::Pending,
    };
    let step_mod_gate = DiscussionStepWire {
        step_index: 5,
        round: 2,
        role: DiscussionParticipantRole::Moderator,
        opening: false,
        blind_parallel: false,
        convergence_gate: true,
        is_steering: false,
        short_label: "중재 최종 결론".to_owned(),
        title: "중재자 최종 종합".to_owned(),
        instruction: "최종 결론을 정리하라.".to_owned(),
        status: DiscussionStepStatus::Pending,
    };
    let build = |step: &DiscussionStepWire, enabled: bool| {
        assemble_step_prompt(&PromptBuildInput {
            harness: &harness,
            step,
            goal: "대시보드 레이아웃 검토",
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
            enable_ui_mockups: enabled,
            context_preset: DiscussionContextPreset::Standard,
            delegation_max_tasks: None,
            roundtable_debaters: None,
            round_counter: 2,
            max_rounds: 2,
        })
    };

    let debater_on = build(&step_a, true);
    assert!(debater_on.contains("[UI MOCKUP GENERATION CONTRACT — ACTIVE]"));
    assert!(debater_on.contains("```html-mockup"));
    assert!(debater_on.contains("previousTurns"));
    assert!(!debater_on.contains("[UI 시안 최종 종합 필수]"));

    let mod_on = build(&step_mod_gate, true);
    assert!(mod_on.contains("[UI MOCKUP GENERATION CONTRACT — ACTIVE]"));
    assert!(mod_on.contains("최종 권고 UI 시안"));
    assert!(mod_on.contains("[UI 시안 최종 종합 필수]"));

    for off_prompt in [build(&step_a, false), build(&step_mod_gate, false)] {
        assert!(!off_prompt.contains("[UI MOCKUP GENERATION CONTRACT"));
        assert!(!off_prompt.contains("[UI 시안 최종 종합 필수]"));
    }
    Ok(())
}

#[test]
fn fact_check_needed_parses_order_independently_and_strips_from_headlines() {
    assert_eq!(
        parse_fact_check_needed(
            "[FACT_CHECK_NEEDED: A]\n[DEBATE_STATUS: CONTINUE_ROUND]\n[CONSENSUS_OUTCOME: INSUFFICIENT_EVIDENCE]\n본문"
        ),
        FactCheckNeed::A
    );
    assert_eq!(
        parse_fact_check_needed("[DEBATE_STATUS: CONTINUE_ROUND]\n[fact_check_needed: A, B]"),
        FactCheckNeed::Both
    );
    assert_eq!(
        parse_fact_check_needed("［FACT_CHECK_NEEDED：양측］\n본문"),
        FactCheckNeed::Both
    );
    assert_eq!(
        parse_fact_check_needed("[FACT_CHECK_NEEDED: A & B]"),
        FactCheckNeed::Both
    );
    assert_eq!(
        parse_fact_check_needed("[FACT_CHECK_NEEDED: both]"),
        FactCheckNeed::Both
    );
    assert_eq!(
        parse_fact_check_needed("[FACT_CHECK_NEEDED: B]"),
        FactCheckNeed::B
    );
    assert_eq!(
        parse_fact_check_needed("```\n[FACT_CHECK_NEEDED: A]\n```\n[FACT_CHECK_NEEDED: NONE]"),
        FactCheckNeed::None
    );
    assert_eq!(
        parse_fact_check_needed("[FACT_CHECK_NEEDED: UNKNOWN_TOKEN]"),
        FactCheckNeed::None
    );
    assert_eq!(
        parse_fact_check_needed("일반 중재자 요약"),
        FactCheckNeed::None
    );

    let headline = extract_key_headline(
        "[DEBATE_STATUS: CONTINUE_ROUND]\n[CONSENSUS_OUTCOME: INSUFFICIENT_EVIDENCE]\n［FACT_CHECK_NEEDED：BOTH］\n핵심 시장 지표 재검증 필요",
        96,
    );
    assert_eq!(headline.as_deref(), Some("핵심 시장 지표 재검증 필요"));
    let inline_fullwidth = extract_key_headline("［FACT_CHECK_NEEDED：A］ 인라인 헤드라인", 96);
    assert_eq!(inline_fullwidth.as_deref(), Some("인라인 헤드라인"));
}

#[test]
fn workspace_absent_prompts_have_zero_coding_jargon_while_workspace_bound_injects_readonly_rules()
-> TestResult {
    let harness = crate::discussion_harness::load_default_preset(None)?;
    let personas = crate::discussion::wire::DiscussionAppliedPersonasWire::default();
    let initial_steps = crate::discussion::prompt::build_initial_steps(
        &harness,
        "SaaS 엔터프라이즈 요금제 개편 전략 비교",
    );
    let step_a = &initial_steps[0];
    let step_b = &initial_steps[1];
    let step_mod = &initial_steps[5];
    let forbidden_without_workspace = [
        "grep",
        "node_modules",
        "cargo test",
        "make test",
        "코드를 구현하지 말고",
        "파일을 수정하거나",
        "호출 경로",
        "동시성·상태 전이·테스트 커버리지",
        "파일 경로#L시작-L끝",
        "실제 프로젝트 코드",
    ];
    for step in [step_a, step_b, step_mod] {
        let prompt = assemble_step_prompt(&PromptBuildInput {
            harness: &harness,
            step,
            goal: "SaaS 엔터프라이즈 요금제 개편 전략 비교",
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
            delegation_max_tasks: Some(2),
            roundtable_debaters: None,
            round_counter: step.round,
            max_rounds: 4,
        });
        for jargon in forbidden_without_workspace {
            assert!(
                !prompt.contains(jargon),
                "workspace_path=None prompt for {:?} leaked coding jargon `{jargon}`",
                step.role
            );
        }
    }
    let scout_no_ws = build_assistant_scout_prompt(&AssistantScoutPromptInput {
        harness: &harness,
        owner_role: DiscussionParticipantRole::A,
        assistant_index: 1,
        assistant_total: 1,
        focus_slice: "경쟁사 2026년 연매출 공시 수치 확인",
        hint: Some("SEC 10-K"),
        goal: "SaaS 엔터프라이즈 요금제 개편 전략 비교",
        workspace_name: None,
        workspace_path: None,
        skill_instructions: &[],
        context_preset: DiscussionContextPreset::Standard,
        round_counter: 1,
        max_rounds: 4,
    });
    for jargon in forbidden_without_workspace {
        assert!(
            !scout_no_ws.contains(jargon),
            "workspace_path=None scout prompt leaked coding jargon `{jargon}`"
        );
    }

    let bound_debater = assemble_step_prompt(&PromptBuildInput {
        harness: &harness,
        step: step_a,
        goal: "런타임 락 경계 검증",
        workspace_name: Some("heterarchy-orchestration"),
        workspace_path: Some("/tmp/repo"),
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
        roundtable_debaters: None,
        round_counter: 1,
        max_rounds: 4,
    });
    assert!(bound_debater.contains("읽기 전용 프로젝트 경로: /tmp/repo"));
    assert!(bound_debater.contains("[표시 이름](파일 경로#L시작-L끝)"));
    assert!(bound_debater.contains("Scoped Minimal Verification"));
    Ok(())
}

#[test]
fn delegation_parser_handles_none_request_fallback_bom_fences_and_fullwidth() {
    assert_eq!(
        parse_delegation_reply(
            "\u{FEFF}[ASSISTANT_DISPATCH: NONE]\n## 최종 의견\n근거 제시",
            3
        ),
        DelegationDecision::DirectFinalTurn("## 최종 의견\n근거 제시".to_owned())
    );
    assert_eq!(
        parse_delegation_reply(
            "```markdown\n［assistant_dispatch：REQUEST］\nTASK: 2025년 CPI 수치 확인 || HINT: 통계청\nTASK: 기준금리 추이 || HINT: -\nTASK: 초과 과제 || HINT: 무시\n```",
            2
        ),
        DelegationDecision::RequestScouts(vec![
            AssistantDelegationTask {
                task: "2025년 CPI 수치 확인".to_owned(),
                hint: Some("통계청".to_owned()),
            },
            AssistantDelegationTask {
                task: "기준금리 추이".to_owned(),
                hint: None,
            },
        ])
    );
    // No marker + TASK lines -> REQUEST.
    assert_eq!(
        parse_delegation_reply("- TASK: 매출 증가율 확인 || HINT: IR 자료", 3),
        DelegationDecision::RequestScouts(vec![AssistantDelegationTask {
            task: "매출 증가율 확인".to_owned(),
            hint: Some("IR 자료".to_owned()),
        }])
    );
    // No marker + plain prose -> DirectFinalTurn (1 call).
    assert_eq!(
        parse_delegation_reply("외부 조사 없이 바로 답변하는 본문입니다.", 3),
        DelegationDecision::DirectFinalTurn("외부 조사 없이 바로 답변하는 본문입니다.".to_owned())
    );
    // REQUEST with 0 valid tasks or empty NONE -> FallbackToPass2.
    assert_eq!(
        parse_delegation_reply("[ASSISTANT_DISPATCH: REQUEST]\n설명만 적고 TASK 누락", 3),
        DelegationDecision::FallbackToPass2
    );
    assert_eq!(
        parse_delegation_reply("[ASSISTANT_DISPATCH: NONE]\n   ", 3),
        DelegationDecision::FallbackToPass2
    );
}

#[test]
fn sanitize_assistant_fact_report_drops_opinions_and_downgrades_unverified_facts_to_gap() {
    let raw = "\
제 개인 의견으로는 A안이 훨씬 낫습니다.\n\
FACT: 매출은 120억원이다 || SRC: https://example.com/ir-2026\n\
FACT: 내부 파일에 상수가 768KiB다 || SRC: crates/foo/src/lib.rs#L10-L20\n\
FACT: 스킬 기준은 24k 토큰이다 || SRC: skill:budget-guide\n\
FACT: 출처 없는 단정 주장\n\
FACT: SSRF 주소 || SRC: http://127.0.0.1:8080/secret\n\
GAP: 2027년 가이던스는 아직 미공시";

    // No workspace, web search ON, skill `budget-guide` attached:
    // - opinion line dropped
    // - https URL kept as FACT
    // - local file ref downgraded to GAP (workspace_path=None!)
    // - skill:budget-guide kept as FACT
    // - missing SRC & SSRF URL downgraded to GAP
    // - GAP kept
    let web_only = sanitize_assistant_fact_report(raw, false, true, &["budget-guide"]);
    assert!(!web_only.contains("개인 의견"));
    assert!(web_only.contains("FACT: 매출은 120억원이다 || SRC: https://example.com/ir-2026"));
    assert!(web_only.contains("GAP: [출처 미검증] 내부 파일에 상수가 768KiB다"));
    assert!(web_only.contains("FACT: 스킬 기준은 24k 토큰이다 || SRC: skill:budget-guide"));
    assert!(web_only.contains("GAP: [출처 미검증] 출처 없는 단정 주장"));
    assert!(web_only.contains("GAP: [출처 미검증] SSRF 주소"));
    assert!(web_only.contains("GAP: 2027년 가이던스는 아직 미공시"));

    // Workspace ON, web search OFF, no skills:
    // - https URL downgraded to GAP (!enable_web_search!)
    // - bare web domains (example.com, example.com/ir) downgraded to GAP even with workspace ON
    // - local file ref kept as FACT
    // - unknown skill:budget-guide downgraded to GAP
    let ws_raw = format!(
        "{raw}\nFACT: 도메인 출처 || SRC: example.com\nFACT: 경로형 도메인 || SRC: example.com/ir"
    );
    let ws_only = sanitize_assistant_fact_report(&ws_raw, true, false, &[]);
    assert!(ws_only.contains("GAP: [출처 미검증] 매출은 120억원이다"));
    assert!(
        ws_only.contains("FACT: 내부 파일에 상수가 768KiB다 || SRC: crates/foo/src/lib.rs#L10-L20")
    );
    assert!(ws_only.contains("GAP: [출처 미검증] 스킬 기준은 24k 토큰이다"));
    assert!(ws_only.contains("GAP: [출처 미검증] 도메인 출처"));
    assert!(ws_only.contains("GAP: [출처 미검증] 경로형 도메인"));

    // Opinions-only reply emits only a GAP line.
    let opinions_only =
        sanitize_assistant_fact_report("저는 B안을 강력 추천합니다.", true, true, &[]);
    assert!(opinions_only.starts_with("GAP:"));
    assert!(!opinions_only.contains("강력 추천"));
}

#[test]
fn water_filling_brief_budget_enforces_single_and_total_caps() {
    // Standard: total=18,000 B, single_max=10,500 B
    assert_eq!(
        allocate_water_filling_brief_bytes(&[15_000], DiscussionContextPreset::Standard),
        vec![10_500]
    );
    assert_eq!(
        allocate_water_filling_brief_bytes(
            &[2_000, 10_000, 10_000],
            DiscussionContextPreset::Standard
        ),
        vec![2_000, 8_000, 8_000]
    );
    // Deep: total=48,000 B, single_max=27,000 B
    assert_eq!(
        allocate_water_filling_brief_bytes(&[30_000], DiscussionContextPreset::Deep),
        vec![27_000]
    );
    let deep_three =
        allocate_water_filling_brief_bytes(&[6_000, 26_000, 26_000], DiscussionContextPreset::Deep);
    assert_eq!(deep_three, vec![6_000, 21_000, 21_000]);
    assert!(
        deep_three.iter().sum::<usize>()
            <= DiscussionContextPreset::Deep.max_assistant_brief_total_bytes()
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn smart_gate_enforces_capability_rounds_steering_and_fact_check_targeting() {
    let make_step =
        |round: u32, role: DiscussionParticipantRole, is_steering: bool| DiscussionStepWire {
            step_index: 0,
            round,
            role,
            opening: round == 1,
            blind_parallel: false,
            convergence_gate: false,
            is_steering,
            short_label: "step".to_owned(),
            title: "step".to_owned(),
            instruction: "go".to_owned(),
            status: DiscussionStepStatus::Pending,
        };
    let debater_seat = DiscussionSeatSpecWire {
        id: "gpt-6.2-sol".to_owned(),
        label: Some("Sol".to_owned()),
        provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
        model_id: "gpt-6.2-sol".to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
        assistant_count: 2,
        assistant: Some(DiscussionSeatAssistantSpecWire {
            id: "gpt-6-luna".to_owned(),
            label: Some("Luna".to_owned()),
            provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
            model_id: "gpt-6-luna".to_owned(),
            effect: "high".to_owned(),
            attached_skills: Vec::new(),
        }),
    };
    let skill_slice = [DiscussionSkillInstructionWire {
        id: "s1".to_owned(),
        name: "S1".to_owned(),
        content: "facts".to_owned(),
        participant_id: None,
    }];
    // Closed when zero evidence capability (no workspace, no web search, no skills).
    assert!(!should_open_triad_assistant_gate(
        &make_step(1, DiscussionParticipantRole::A, false),
        &debater_seat,
        None,
        false,
        &[],
        &[]
    ));
    // Open in Round 1 and Round 2 when capability exists (e.g. skills only).
    assert!(should_open_triad_assistant_gate(
        &make_step(1, DiscussionParticipantRole::A, false),
        &debater_seat,
        None,
        false,
        &skill_slice,
        &[]
    ));
    assert!(should_open_triad_assistant_gate(
        &make_step(2, DiscussionParticipantRole::B, false),
        &debater_seat,
        None,
        true,
        &[],
        &[]
    ));
    // Closed for Moderator even with capability.
    assert!(!should_open_triad_assistant_gate(
        &make_step(1, DiscussionParticipantRole::Moderator, false),
        &debater_seat,
        Some("/tmp/repo"),
        true,
        &skill_slice,
        &[]
    ));
    // Round 3: opens ONLY for seat targeted by Round 2 Moderator's [FACT_CHECK_NEEDED: A].
    let r2_turns = vec![
        DiscussionTurnWire {
            turn_seq: 1,
            role: DiscussionRole::A,
            model: "sol".to_owned(),
            text: "A2".to_owned(),
            reasoning_summary: None,
            job_id: "j1".to_owned(),
            round_index: 2,
            step_label: None,
            is_steering: false,
            events: Vec::new(),
            latency_ms: None,
            created_at_ms: 1,
        },
        DiscussionTurnWire {
            turn_seq: 2,
            role: DiscussionRole::B,
            model: "argon".to_owned(),
            text: "B2".to_owned(),
            reasoning_summary: None,
            job_id: "j2".to_owned(),
            round_index: 2,
            step_label: None,
            is_steering: false,
            events: Vec::new(),
            latency_ms: None,
            created_at_ms: 2,
        },
        DiscussionTurnWire {
            turn_seq: 3,
            role: DiscussionRole::Moderator,
            model: "astra".to_owned(),
            text: "[DEBATE_STATUS: CONTINUE_ROUND]\n[FACT_CHECK_NEEDED: A]\nA 수치 재확인"
                .to_owned(),
            reasoning_summary: None,
            job_id: "j3".to_owned(),
            round_index: 2,
            step_label: None,
            is_steering: false,
            events: Vec::new(),
            latency_ms: None,
            created_at_ms: 3,
        },
    ];
    assert!(should_open_triad_assistant_gate(
        &make_step(3, DiscussionParticipantRole::A, false),
        &debater_seat,
        None,
        true,
        &[],
        &r2_turns
    ));
    assert!(!should_open_triad_assistant_gate(
        &make_step(3, DiscussionParticipantRole::B, false),
        &debater_seat,
        None,
        true,
        &[],
        &r2_turns
    ));
    // Human intervention since B's last turn re-opens Round 3 gate for B even when FACT_CHECK_NEEDED was A.
    let mut r2_with_human = r2_turns;
    r2_with_human.push(DiscussionTurnWire {
        turn_seq: 4,
        role: DiscussionRole::Human,
        model: "user".to_owned(),
        text: "신규 규제 근거를 확인해 주세요".to_owned(),
        reasoning_summary: None,
        job_id: "j4".to_owned(),
        round_index: 3,
        step_label: None,
        is_steering: true,
        events: Vec::new(),
        latency_ms: None,
        created_at_ms: 4,
    });
    assert!(should_open_triad_assistant_gate(
        &make_step(3, DiscussionParticipantRole::B, false),
        &debater_seat,
        None,
        true,
        &[],
        &r2_with_human
    ));
}

#[test]
#[allow(clippy::too_many_lines)]
fn empty_workspace_directory_injects_skip_notice_and_suppresses_local_only_scout_gate() -> TestResult
{
    use crate::discussion::prompt::{
        PromptBuildInput, assemble_step_prompt, build_initial_steps,
        is_workspace_directory_effectively_empty,
    };
    use crate::discussion::wire::DiscussionAppliedPersonasWire;

    let empty_dir = TempDir::create("discussion-empty-ws")?;
    let ws_str = empty_dir.path().to_string_lossy().into_owned();
    assert!(is_workspace_directory_effectively_empty(&ws_str));

    std::fs::write(empty_dir.path().join(".DS_Store"), b"")?;
    std::fs::create_dir(empty_dir.path().join(".git"))?;
    assert!(is_workspace_directory_effectively_empty(&ws_str));

    let harness = crate::discussion_harness::load_default_preset(None)?;
    let initial_steps = build_initial_steps(&harness, "신규 B2B SaaS 가격 전략 검증");
    let step = &initial_steps[0];
    let debater_seat = DiscussionSeatSpecWire {
        id: "gemini-4-hydrogen".to_owned(),
        label: Some("Hydrogen".to_owned()),
        provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Agy,
        model_id: "gemini-4-hydrogen".to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
        assistant_count: 1,
        assistant: Some(DiscussionSeatAssistantSpecWire {
            id: "gemini-4-argon".to_owned(),
            label: Some("Argon".to_owned()),
            provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Agy,
            model_id: "gemini-4-argon".to_owned(),
            effect: "medium".to_owned(),
            attached_skills: Vec::new(),
        }),
    };

    assert!(!should_open_triad_assistant_gate(
        step,
        &debater_seat,
        Some(&ws_str),
        false,
        &[],
        &[],
    ));
    assert!(should_open_triad_assistant_gate(
        step,
        &debater_seat,
        Some(&ws_str),
        true,
        &[],
        &[],
    ));

    let personas = DiscussionAppliedPersonasWire::default();
    let build_for = |ws: &str| {
        assemble_step_prompt(&PromptBuildInput {
            harness: &harness,
            step,
            goal: "신규 B2B SaaS 가격 전략 검증",
            workspace_name: Some("sky-apk-lib-system"),
            workspace_path: Some(ws),
            participant_id: Some("a"),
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
            roundtable_debaters: None,
            round_counter: 1,
            max_rounds: 4,
        })
    };
    let empty_prompt = build_for(&ws_str);
    assert!(empty_prompt.contains("[EMPTY WORKSPACE NOTICE — 로컬 파일 탐색 생략 필수]"));
    assert!(!empty_prompt.contains("target/dist/node_modules/.git 광범위 grep/find 금지"));

    std::fs::write(empty_dir.path().join("README.md"), "# Spec\n")?;
    assert!(!is_workspace_directory_effectively_empty(&ws_str));
    let populated_prompt = build_for(&ws_str);
    assert!(!populated_prompt.contains("[EMPTY WORKSPACE NOTICE"));
    assert!(populated_prompt.contains("target/dist/node_modules/.git 광범위 grep/find 금지"));
    Ok(())
}

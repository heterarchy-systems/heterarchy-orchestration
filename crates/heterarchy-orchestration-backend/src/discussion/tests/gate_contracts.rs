//! Contracts for the Moderator gate markers, outcome classification, the phase trailer hints and
//! the format-repair excerpt.

use super::*;
use crate::discussion::prompt::{
    GateDecision, build_format_repair_prompt, classify_synthesis_outcome,
    engine_fixed_envelope_wrapper, parse_gate_decision, parse_gate_markers, should_continue_round,
};
use crate::discussion::wire::{
    DiscussionConsensusOutcome, DiscussionEvidenceRelation, DiscussionEvidenceStatus,
    DiscussionIssueCategory, DiscussionIssueConsensusGrade, DiscussionIssueStatus,
    DiscussionPhaseKind, DiscussionStanceKind,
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
            assert!(text.contains("[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]"));
            assert!(text.contains("[CONSENSUS_OUTCOME: EXPLICIT_CONSENSUS]"));
            assert!(text.contains("[CONSENSUS_OUTCOME: INSUFFICIENT_EVIDENCE]"));
        }
        assert!(
            gate.gate_instruction_template
                .contains("[DEBATE_STATUS: CONTINUE_ROUND]")
        );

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

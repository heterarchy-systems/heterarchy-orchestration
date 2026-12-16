//! Autonomous DAG-run planning, specialist model routing, clean turn output
//! extraction, UTF-8 safe event chunking, and Verifier/Coordinator assessment.

pub mod acceptance;
pub mod event_and_assessment;
pub mod model_catalog;
pub mod output_extract;
pub mod prompt_sanitize;
pub mod recruit;

pub use acceptance::{
    CoordinatorAcceptanceDirectives, CriterionLineReport, MAX_CRITERION_LINE_BYTES,
    MAX_CRITERION_LINES_SCANNED, defuse_event_mentions, extract_coordinator_acceptance_directives,
    parse_acceptance_criterion_lines, verifier_criterion_reports,
};
pub use event_and_assessment::{
    CoordinatorSynthesisDisposition, EventChunkError, MAX_EVENT_CHUNK_BYTES, MAX_EVENT_CHUNKS,
    MAX_EVENT_TOTAL_BYTES, MAX_RELAY_BODY_BYTES, MAX_TERMINAL_SUMMARY_BYTES,
    MAX_VERDICT_RATIONALE_BYTES, TerminalEventExtraction, TerminalEventRef,
    VerifierReviewAssessment, clamp_utf8_text, classify_coordinator_synthesis_disposition,
    classify_verifier_assessment, extract_coordinator_redispatch_targets,
    extract_coordinator_terminal_event_run, extract_mentioned_roster_names,
    neutralize_terminal_event_mentions, resolve_authoritative_terminal_projection,
    resolve_terminal_dag_run_disposition, split_event_body_into_chunks, strip_fenced_code,
    strip_leading_done_tag,
};
pub use model_catalog::{
    BUNDLED_MODEL_CATALOG_TOML, BenchmarkModelSpec, CatalogSource,
    DEFAULT_MAX_AUTO_SWITCHES_PER_TURN, DEFAULT_MAX_SWITCH_COOLDOWN_SECONDS,
    DEFAULT_RELATIVE_MODEL_CATALOG_PATH, DEFAULT_SWITCH_COOLDOWN_SECONDS, DagRunProfileSlotSpec,
    DiscussionSeatDefaults, FileKey, MAX_ALLOWED_AUTO_SWITCHES_PER_TURN,
    MAX_ALLOWED_SWITCH_COOLDOWN_SECONDS, MAX_MODEL_CATALOG_BYTES,
    MAX_MODEL_CATALOG_HTTP_ERROR_BYTES, MODEL_CATALOG_PATH_ENV, MODEL_CATALOG_SCHEMA_VERSION,
    ModelAffinityRole, ModelCatalog, ModelCatalogError, ModelCatalogRefreshFailure,
    ModelCatalogStore, ModelRecommendedEffects, ModelRoleAffinity, PickBestAllowedModelParams,
    RecruitedMemberRole, ResolveRecruitedMemberModelParams, ResolvedDagRunProfile,
    ResolvedRecruitedModel, SUPPORTED_RUNNER_EFFORTS, TaskLaneKind, TaskLaneRoleOverrides,
    TaskLaneRoutingSpec, active_model_catalog, canonicalize_benchmark_model_id,
    canonicalize_benchmark_model_id_in, collect_fallback_chain_specs_in, default_benchmark_model,
    default_benchmark_model_in, detect_available_cli_providers, disabled_cli_provider_model_ids,
    find_benchmark_model, find_benchmark_model_in, init_process_model_catalog,
    is_coordinator_model_monoculture, is_coordinator_model_monoculture_in,
    is_coordinator_top_specialist_for_role, is_coordinator_top_specialist_for_role_in,
    is_excluded_benchmark_model_id, is_excluded_benchmark_model_id_in, is_provider_usable,
    is_retired_benchmark_model_id, migrate_retired_benchmark_model_id,
    migrate_retired_benchmark_model_id_in, parse_and_validate_model_catalog,
    pick_best_allowed_model_for_role, pick_best_allowed_model_for_role_in,
    process_model_catalog_is_file_backed, refresh_model_catalog_blocking, resolve_catalog_source,
    resolve_or_create_dag_run_profiles, resolve_recruited_member_model,
    resolve_recruited_member_model_in, resolve_task_lane_model, resolve_task_lane_model_in,
    select_diverse_role_specialist,
};
pub use output_extract::{
    extract_clean_dag_run_turn_output, extract_clean_response_from_cli_events,
    extract_clean_response_from_stream_text,
};
pub use prompt_sanitize::{
    ActiveModelPolicyLabels, MODEL_POLICY_OVERRIDE_MARKER, ResolveModelPolicyLabelsParams,
    SanitizedDagRunPrompt, UnwrappedDagRunPrompt, resolve_active_model_policy_labels,
    resolve_active_model_policy_labels_in, sanitize_excluded_model_prescriptions,
    sanitize_excluded_model_prescriptions_in, strip_cli_directive_lines_outside_fences,
    unescape_double_escaped_markdown, unwrap_and_sanitize_dag_run_prompt,
    unwrap_and_sanitize_dag_run_prompt_in, unwrap_dag_run_plan_prompt,
};
pub use recruit::{
    AutonomousRecruitmentPlan, MISSING_DAG_RECRUIT_FOLLOWUP, MISSING_RECRUIT_FENCE_FOLLOWUP,
    PlanAutonomousRecruitmentParams, RawRecruitMember, RecruitedDagRunMemberSpec,
    SCOPED_VERIFICATION_RULE, append_autonomous_dag_coordinator_brief,
    contains_no_recruitment_needed, count_explicit_worker_slices_in_prose,
    enforce_disjoint_worker_briefs, extract_dag_recruit_payload,
    extract_dedicated_worker_slice_from_prose, has_dag_harness_marker,
    max_settling_authors_for_remaining_slots, plan_autonomous_recruitment,
    plan_autonomous_recruitment_in, required_verifier_quorum_for_authors,
};

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use heterarchy_orchestration_sessions::CliEngine;

    use crate::execution_supervisor::CliJsonStreamEvent;

    use super::*;

    #[test]
    fn model_migration_exclusion_and_monoculture_breaking() {
        assert_eq!(
            migrate_retired_benchmark_model_id("gpt-6-sol", Some(CliEngine::Codex)),
            "gpt-6.1-sol"
        );
        assert_eq!(
            migrate_retired_benchmark_model_id("gpt-5.6-terra", Some(CliEngine::Codex)),
            "gpt-6.1-terra"
        );
        assert_eq!(
            migrate_retired_benchmark_model_id("gemini-3.8-flash-high", Some(CliEngine::Agy)),
            "gemini-4-argon"
        );
        assert_eq!(
            canonicalize_benchmark_model_id("claude-opus-5-5-high", Some(CliEngine::Agy)),
            "agy/claude-opus-5-5"
        );
        assert!(is_excluded_benchmark_model_id(
            "agy/claude-opus-5-5",
            &["claude".to_owned()]
        ));
        assert!(!is_excluded_benchmark_model_id(
            "gpt-6.2-sol",
            &["claude".to_owned()]
        ));

        let available = BTreeSet::from([CliEngine::Codex, CliEngine::Agy, CliEngine::Claude]);
        let plan = plan_autonomous_recruitment(&PlanAutonomousRecruitmentParams {
            coordinator_response: r#"Plan summary.
```dag-recruit
{
  "members": [
    { "rosterName": "worker-1", "role": "worker", "model": "gpt-6.2-astra", "effect": "high", "brief": "OWNED_FILES: `a.rs`, `shared.rs`\nSlice 1" },
    { "rosterName": "worker-2", "role": "worker", "model": "gpt-6.2-astra", "effect": "high", "brief": "OWNED_FILES: `shared.rs`, `b.rs`\nSlice 2" },
    { "rosterName": "verifier-1", "role": "verifier", "model": "gpt-6.2-astra", "effect": "high", "brief": "Verify changes" }
  ]
}
```"#,
            original_prompt: "Refactor runtime",
            max_members: 6,
            excluded_models: &[],
            coordinator_model_id: "gpt-6.2-astra",
            coordinator_provider: CliEngine::Codex,
            coordinator_effect: "high",
            available_providers: &available,
            existing_roster_names: &["coordinator".to_owned()],
            allow_fallback: true,
            task_lane: None,
        });
        assert_eq!(plan.clean_summary, "Plan summary.");
        assert_eq!(plan.members.len(), 3);
        assert_ne!(plan.members[0].model_id, "gpt-6.2-astra");
        assert_ne!(plan.members[0].model_id, plan.members[1].model_id);
        assert_ne!(plan.members[2].provider, CliEngine::Codex);
        assert!(plan.members[0].brief.contains("shared.rs"));
        assert!(!plan.members[1].brief.contains("shared.rs"));
        assert!(plan.members[1].brief.contains("b.rs"));
    }

    #[test]
    fn task_lane_routing_selects_lane_specialist_models_and_effects_respecting_exclusions() {
        let available = BTreeSet::from([CliEngine::Codex, CliEngine::Agy, CliEngine::Claude]);
        let lane_plan = plan_autonomous_recruitment(&PlanAutonomousRecruitmentParams {
            coordinator_response: r#"Lane plan summary.
```dag-recruit
{
  "members": [
    { "rosterName": "researcher-1", "role": "researcher", "model": "", "effect": "", "brief": "Map UI state." },
    { "rosterName": "worker-1", "role": "worker", "model": "", "effect": "", "brief": "OWNED_FILES: `src/view.tsx`\nBuild UI." },
    { "rosterName": "reviewer-1", "role": "reviewer", "model": "", "effect": "", "brief": "Audit UI diff." },
    { "rosterName": "verifier-1", "role": "verifier", "model": "", "effect": "", "brief": "Verify UI checks." },
    { "rosterName": "synthesizer-1", "role": "synthesizer", "model": "", "effect": "", "brief": "Package UI notes." }
  ]
}
```"#,
            original_prompt: "Build UI studio",
            max_members: 8,
            excluded_models: &[],
            coordinator_model_id: "gpt-6.2-astra",
            coordinator_provider: CliEngine::Codex,
            coordinator_effect: "high",
            available_providers: &available,
            existing_roster_names: &["coordinator".to_owned()],
            allow_fallback: true,
            task_lane: Some(TaskLaneKind::VisualUi),
        });
        assert_eq!(lane_plan.members.len(), 5);
        assert_eq!(lane_plan.members[0].role, RecruitedMemberRole::Researcher);
        assert_eq!(lane_plan.members[0].model_id, "gemini-4-carbon");
        assert_eq!(lane_plan.members[0].effect, "high");
        assert_eq!(lane_plan.members[1].role, RecruitedMemberRole::Worker);
        assert_eq!(lane_plan.members[1].model_id, "claude-sonnet-5-5");
        assert_eq!(lane_plan.members[1].effect, "high");
        assert_eq!(lane_plan.members[2].role, RecruitedMemberRole::Reviewer);
        assert_eq!(lane_plan.members[2].model_id, "claude-opus-5-5");
        assert_eq!(lane_plan.members[2].effect, "high");
        assert_eq!(lane_plan.members[3].role, RecruitedMemberRole::Synthesizer);
        assert_eq!(lane_plan.members[3].model_id, "claude-sonnet-5-5");
        assert_eq!(lane_plan.members[3].effect, "high");
        assert!(!lane_plan.members[3].allow_subagents);
        assert_eq!(lane_plan.members[4].role, RecruitedMemberRole::Verifier);
        assert_eq!(lane_plan.members[4].model_id, "gpt-6.1-sol");
        assert_eq!(lane_plan.members[4].effect, "xhigh");

        // Excluding lane worker primary model falls back cleanly along lane fallback chain.
        let excluded_plan = plan_autonomous_recruitment(&PlanAutonomousRecruitmentParams {
            coordinator_response: "### @worker-1\nUpdate `src/view.tsx`",
            original_prompt: "Build UI studio",
            max_members: 4,
            excluded_models: &["claude-sonnet-5-5".to_owned()],
            coordinator_model_id: "gemini-4-neon",
            coordinator_provider: CliEngine::Agy,
            coordinator_effect: "high",
            available_providers: &available,
            existing_roster_names: &["coordinator".to_owned()],
            allow_fallback: true,
            task_lane: Some(TaskLaneKind::VisualUi),
        });
        assert_eq!(excluded_plan.members.len(), 2);
        assert_eq!(excluded_plan.members[0].model_id, "gemini-4-neon");
        assert_eq!(excluded_plan.members[1].model_id, "gpt-6.1-sol");
    }

    #[test]
    fn no_recruitment_needed_suppresses_fallback_and_missing_fence_synthesizes_quorum() {
        let available = BTreeSet::from([CliEngine::Codex, CliEngine::Agy]);
        let readonly = plan_autonomous_recruitment(&PlanAutonomousRecruitmentParams {
            coordinator_response: "Answer ready.\nNO_RECRUITMENT_NEEDED",
            original_prompt: "Explain this file",
            max_members: 4,
            excluded_models: &[],
            coordinator_model_id: "gpt-6.2-astra",
            coordinator_provider: CliEngine::Codex,
            coordinator_effect: "high",
            available_providers: &available,
            existing_roster_names: &["coordinator".to_owned()],
            allow_fallback: true,
            task_lane: None,
        });
        assert!(readonly.members.is_empty());
        assert!(!readonly.used_fallback);

        let fallback = plan_autonomous_recruitment(&PlanAutonomousRecruitmentParams {
            coordinator_response: "### @worker-1\nEdit `src/a.rs`\n### @worker-2\nEdit `src/b.rs`",
            original_prompt: "Implement feature",
            max_members: 4,
            excluded_models: &[],
            coordinator_model_id: "gpt-6.2-astra",
            coordinator_provider: CliEngine::Codex,
            coordinator_effect: "high",
            available_providers: &available,
            existing_roster_names: &["coordinator".to_owned()],
            allow_fallback: true,
            task_lane: None,
        });
        assert!(fallback.used_fallback);
        assert_eq!(fallback.members.len(), 3);
        assert_eq!(fallback.members[0].role, RecruitedMemberRole::Worker);
        assert_eq!(fallback.members[1].role, RecruitedMemberRole::Worker);
        assert_eq!(fallback.members[2].role, RecruitedMemberRole::Verifier);
        assert!(fallback.members[0].brief.contains("src/a.rs"));
        assert!(fallback.members[1].brief.contains("src/b.rs"));
    }

    #[test]
    fn dag_recruit_parses_optional_persona_skill_id_and_fails_closed_on_invalid() {
        let brief = append_autonomous_dag_coordinator_brief("Run analysis", 4);
        assert!(brief.contains("personaSkillId"));

        let available = BTreeSet::from([CliEngine::Codex, CliEngine::Agy]);
        let plan = plan_autonomous_recruitment(&PlanAutonomousRecruitmentParams {
            coordinator_response: r#"Plan summary.
```dag-recruit
{
  "members": [
    {
      "rosterName": "worker-1",
      "role": "worker",
      "model": "gpt-6-luna",
      "effect": "high",
      "personaSkillId": "persona-macro-economist",
      "allowSubagents": false,
      "brief": "OWNED_FILES: src/macro.rs\nOUT_OF_SCOPE: src/risk.rs\nAnalyze macro regime."
    },
    {
      "rosterName": "worker-2",
      "role": "worker",
      "model": "gemini-4-neon",
      "effect": "high",
      "persona_skill_id": "persona-strategy-architect",
      "allowSubagents": false,
      "brief": "OWNED_FILES: src/strategy.rs\nOUT_OF_SCOPE: src/macro.rs\nDraft strategy."
    },
    {
      "rosterName": "verifier-1",
      "role": "verifier",
      "model": "gpt-6.1-sol",
      "effect": "xhigh",
      "personaSkillId": "../etc/passwd",
      "allowSubagents": false,
      "brief": "Verify outputs fail-closed."
    }
  ]
}
```"#,
            original_prompt: "Run macro and strategy review",
            max_members: 5,
            excluded_models: &[],
            coordinator_model_id: "gpt-6.2-astra",
            coordinator_provider: CliEngine::Codex,
            coordinator_effect: "high",
            available_providers: &available,
            existing_roster_names: &["coordinator".to_owned()],
            allow_fallback: false,
            task_lane: None,
        });
        assert_eq!(plan.members.len(), 3);
        assert_eq!(
            plan.members[0].persona_skill_id.as_deref(),
            Some("persona-macro-economist")
        );
        assert_eq!(
            plan.members[1].persona_skill_id.as_deref(),
            Some("persona-strategy-architect")
        );
        // Untrusted invalid path-traversal skill ID fails closed to None.
        assert_eq!(plan.members[2].persona_skill_id, None);
    }

    #[test]
    fn event_chunking_preserves_utf8_boundaries_and_places_wakeup_on_final_chunk()
    -> Result<(), EventChunkError> {
        let body = "가나다라마바사아자차카타파하\n".repeat(1_200);
        assert!(body.len() > MAX_EVENT_CHUNK_BYTES);
        let chunks = split_event_body_into_chunks(
            "@coordinator",
            &body,
            "\n",
            MAX_EVENT_CHUNK_BYTES,
            MAX_EVENT_CHUNKS,
        )?;
        assert!(chunks.len() >= 2 && chunks.len() <= MAX_EVENT_CHUNKS);
        for chunk in &chunks {
            assert!(chunk.len() <= MAX_EVENT_CHUNK_BYTES);
        }
        assert!(!chunks[0].starts_with("@coordinator"));
        assert!(
            chunks
                .last()
                .is_some_and(|last| last.starts_with("@coordinator\n\n[실행 계획 컨텍스트 "))
        );
        Ok(())
    }

    #[test]
    fn output_extraction_strips_thinking_and_subagent_noise() {
        let events = vec![
            CliJsonStreamEvent::SessionInit {
                engine: "codex".to_owned(),
                session_id: "s1".to_owned(),
                model: Some("gpt-6.2-astra".to_owned()),
            },
            CliJsonStreamEvent::Reasoning {
                engine: "codex".to_owned(),
                text: "private thought".to_owned(),
            },
            CliJsonStreamEvent::SubagentResponse {
                engine: "codex".to_owned(),
                subagent_id: "sub-1".to_owned(),
                text: "subagent noise".to_owned(),
            },
            CliJsonStreamEvent::AgentResponse {
                engine: "codex".to_owned(),
                text: "Clean markdown report".to_owned(),
            },
        ];
        assert_eq!(
            extract_clean_response_from_cli_events(&events),
            "Clean markdown report"
        );

        let stream_text = "[INIT:codex] session=s1 model=gpt-6.2-astra\n\
            [THINKING:codex] secret chain\n\
            [SUBAGENT_RESPONSE:codex:sub1] ignored\n\
            [RESPONSE:codex] Line 1\n\
            Line 2\n\
            [RESULT:codex] status=completed thinking_tokens=10";
        assert_eq!(
            extract_clean_response_from_stream_text(stream_text),
            "Line 1\nLine 2"
        );
    }

    #[test]
    fn verifier_and_coordinator_assessment_and_mention_neutralization() {
        let workers = vec!["worker-1".to_owned(), "worker-2".to_owned()];
        let failed = classify_verifier_assessment(
            "@worker-1 [fix-needed] missing boundary check in parser.rs:42",
            &workers,
            "verifier-1",
        );
        assert!(!failed.passed);
        assert_eq!(failed.fix_targets, vec!["worker-1".to_owned()]);

        let passed = classify_verifier_assessment(
            "All invariants hold. VERDICT: ACCEPTED",
            &workers,
            "verifier-1",
        );
        assert!(passed.passed);
        assert!(passed.fix_targets.is_empty());

        let korean_passed = classify_verifier_assessment(
            "**판정**: ACCEPTED\n운용팀이 실거래 재개 보류(HOLD_FOR_APPROVAL) 상신을 정상 기록함을 확인함.",
            &workers,
            "verifier-1",
        );
        assert!(korean_passed.passed);
        assert!(korean_passed.fix_targets.is_empty());

        let korean_hold = classify_verifier_assessment(
            "**최종 판정**: 보류\n2배 비용 스트레스 수치가 누락됨.",
            &workers,
            "verifier-1",
        );
        assert!(!korean_hold.passed);

        assert_eq!(
            classify_coordinator_synthesis_disposition(
                "Summary\n```dag-user-decision\n{\"question\":\"Pick option\"}\n```"
            ),
            CoordinatorSynthesisDisposition::NeedsUserDecision
        );
        assert_eq!(
            classify_coordinator_synthesis_disposition(
                "최종 납품 보류 — verifier evidence missing"
            ),
            CoordinatorSynthesisDisposition::HoldUnresolved
        );
        assert_eq!(
            classify_coordinator_synthesis_disposition("All deliverables verified."),
            CoordinatorSynthesisDisposition::Delivered
        );

        let targets = extract_coordinator_redispatch_targets(
            "@worker-2 OWNED_FILES: `b.rs` 구현을 진행하세요.",
            &workers,
            "coordinator",
            true,
        );
        assert_eq!(targets, vec!["worker-2".to_owned()]);

        let known = BTreeSet::from(["worker-1".to_owned(), "verifier-1".to_owned()]);
        assert_eq!(
            neutralize_terminal_event_mentions(
                "Thanks @worker-1 and @verifier-1 (keep email a@worker-1.com)",
                &known
            ),
            "Thanks `worker-1` and `verifier-1` (keep email a@worker-1.com)"
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn terminal_event_tag_derivation_across_chunks_and_unstarted_fallback()
    -> Result<(), EventChunkError> {
        use heterarchy_orchestration_operations::DagRunState;
        use uuid::Uuid;

        let coord_id = Uuid::now_v7();
        let worker_id = Uuid::now_v7();
        let coord_ids = BTreeSet::from([coord_id]);

        let long_clean_body = format!(
            "All modules look tidy and ready.\n{}",
            "Verified detail line.\n".repeat(900)
        );
        let chunks = split_event_body_into_chunks(
            CoordinatorSynthesisDisposition::HoldUnresolved.terminal_event_tag(),
            &long_clean_body,
            "\n",
            MAX_EVENT_CHUNK_BYTES,
            MAX_EVENT_CHUNKS,
        )?;
        assert!(chunks.len() >= 2);
        let mut events: Vec<TerminalEventRef<'_>> = vec![TerminalEventRef {
            sequence: 1,
            author_member_id: Some(worker_id),
            author_display_name: "worker-1",
            body: "Worker progress update",
        }];
        for (idx, chunk) in chunks.iter().enumerate() {
            events.push(TerminalEventRef {
                sequence: u64::try_from(idx + 2).unwrap_or(2),
                author_member_id: Some(coord_id),
                author_display_name: "coordinator",
                body: chunk.as_str(),
            });
        }
        let extraction = extract_coordinator_terminal_event_run(&events, &coord_ids);
        assert_eq!(
            extraction.as_ref().and_then(|e| e.durable_tag_disposition),
            Some(CoordinatorSynthesisDisposition::HoldUnresolved)
        );
        let (disp, summary) = resolve_authoritative_terminal_projection(
            DagRunState::CandidateReady,
            false,
            None,
            extraction,
        );
        assert_eq!(disp, Some(CoordinatorSynthesisDisposition::HoldUnresolved));
        let summary_text = summary.as_deref().unwrap_or_default();
        assert!(summary_text.starts_with("All modules look tidy"));
        assert!(!summary_text.contains("[실행 계획 컨텍스트"));
        assert!(!summary_text.contains("[hold]"));
        assert!(summary_text.len() <= MAX_TERMINAL_SUMMARY_BYTES);

        let first_tagged = [
            TerminalEventRef {
                sequence: 10,
                author_member_id: Some(coord_id),
                author_display_name: "coordinator",
                body: "[decision-needed]\n[실행 계획 컨텍스트 1/2]\nPart one choice.",
            },
            TerminalEventRef {
                sequence: 11,
                author_member_id: Some(coord_id),
                author_display_name: "coordinator",
                body: "[실행 계획 컨텍스트 2/2]\nPart two tradeoff.",
            },
        ];
        let ext_decision = extract_coordinator_terminal_event_run(&first_tagged, &coord_ids);
        let (disp_decision, summary_decision) = resolve_authoritative_terminal_projection(
            DagRunState::Active,
            false,
            None,
            ext_decision,
        );
        assert_eq!(
            disp_decision,
            Some(CoordinatorSynthesisDisposition::NeedsUserDecision)
        );
        assert_eq!(
            summary_decision.as_deref(),
            Some("Part one choice.\nPart two tradeoff.")
        );

        let (unstarted_disp, unstarted_summary) =
            resolve_authoritative_terminal_projection(DagRunState::Active, true, None, None);
        assert_eq!(unstarted_disp, None);
        assert_eq!(unstarted_summary, None);

        let untagged = [TerminalEventRef {
            sequence: 20,
            author_member_id: Some(coord_id),
            author_display_name: "coordinator",
            body: "@user [FINAL_DELIVERY]\nSummary without durable tag.",
        }];
        let ext_active = extract_coordinator_terminal_event_run(&untagged, &coord_ids);
        let (active_disp, active_sum) = resolve_authoritative_terminal_projection(
            DagRunState::Active,
            false,
            None,
            ext_active.clone(),
        );
        assert_eq!(
            active_disp,
            Some(CoordinatorSynthesisDisposition::HoldUnresolved)
        );
        assert_eq!(active_sum.as_deref(), Some("Summary without durable tag."));
        let (settled_disp, _) = resolve_authoritative_terminal_projection(
            DagRunState::Settled,
            false,
            None,
            ext_active,
        );
        assert_eq!(
            settled_disp,
            Some(CoordinatorSynthesisDisposition::Delivered)
        );

        let oversized = format!("[done]\n{}", "한".repeat(15_000));
        let oversized_events = [TerminalEventRef {
            sequence: 30,
            author_member_id: Some(coord_id),
            author_display_name: "coordinator",
            body: &oversized,
        }];
        let ext_clamped = extract_coordinator_terminal_event_run(&oversized_events, &coord_ids);
        let clamped_text = ext_clamped
            .and_then(|e| e.terminal_summary)
            .unwrap_or_default();
        assert!(clamped_text.len() <= MAX_TERMINAL_SUMMARY_BYTES);
        assert!(clamped_text.ends_with('…'));
        Ok(())
    }

    #[test]
    fn prompt_unwrap_and_excluded_model_sanitizer_contracts() {
        let excluded = vec!["gpt".to_owned()];
        let available = BTreeSet::from([CliEngine::Claude, CliEngine::Agy]);
        let labels = resolve_active_model_policy_labels(&ResolveModelPolicyLabelsParams {
            coordinator_provider: CliEngine::Claude,
            coordinator_model_id: "claude-opus-5-5",
            coordinator_effect: "high",
            explicit_worker_model_id: None,
            explicit_verifier_model_id: None,
            excluded_models: &excluded,
            available_providers: &available,
        });
        assert_eq!(labels.coordinator, "claude-opus-5-5/high");
        assert!(!is_excluded_benchmark_model_id(&labels.worker, &excluded));
        assert!(!is_excluded_benchmark_model_id(&labels.verifier, &excluded));

        let raw_envelope = serde_json::json!({
            "planTitle": "Auth Hardening Plan",
            "planPrompt": "::browser-complete{title=\"done\"}\n## Goal\nUse Main(gpt-6-astra/high) and Sol(gpt-6.2-sol) to audit `std::fs::read`.\n```rust\nlet data = std::fs::read(path)?;\n// keep Main(gpt-6-astra/high) and ::browser-complete{title=\"inside\"}\n```"
        })
        .to_string();

        let first = unwrap_and_sanitize_dag_run_prompt(&raw_envelope, &excluded, &labels);
        assert!(first.unwrapped_from_envelope);
        assert_eq!(first.plan_title.as_deref(), Some("Auth Hardening Plan"));
        assert_eq!(first.replaced_prescriptions, 2);
        assert!(first.prompt.starts_with(MODEL_POLICY_OVERRIDE_MARKER));
        assert!(!first.prompt.contains("::browser-complete{title=\"done\"}"));
        assert!(first.prompt.contains("`std::fs::read`"));
        assert!(first.prompt.contains("let data = std::fs::read(path)?;"));
        assert!(
            first.prompt.contains(
                "// keep Main(gpt-6-astra/high) and ::browser-complete{title=\"inside\"}"
            )
        );
        assert!(first.prompt.contains(&labels.coordinator));
        assert!(first.prompt.contains(&labels.verifier));

        let second = unwrap_and_sanitize_dag_run_prompt(&first.prompt, &excluded, &labels);
        assert_eq!(second.prompt, first.prompt);
        assert_eq!(second.replaced_prescriptions, 0);

        let normal_md = "## Parser Spec\nExample:\n```json\n{\"planPrompt\":\"example\"}\n```\nKeep std::fs::read intact.";
        let preserved = unwrap_and_sanitize_dag_run_prompt(normal_md, &[], &labels);
        assert!(!preserved.unwrapped_from_envelope);
        assert_eq!(preserved.prompt, normal_md);

        let escaped_envelope = "## 1. Plan\\n- Check std::fs::read\\n- Verify gates";
        let unescaped = unwrap_dag_run_plan_prompt(escaped_envelope);
        assert_eq!(
            unescaped.prompt,
            "## 1. Plan\n- Check std::fs::read\n- Verify gates"
        );
    }
}

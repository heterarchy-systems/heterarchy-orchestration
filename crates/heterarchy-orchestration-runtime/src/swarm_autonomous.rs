//! Autonomous Swarm planning, specialist model routing, clean turn output
//! extraction, UTF-8 safe board chunking, and Verifier/Coordinator assessment.

pub mod board_and_assessment;
pub mod model_catalog;
pub mod output_extract;
pub mod prompt_sanitize;
pub mod recruit;

pub use board_and_assessment::{
    BoardChunkError, CoordinatorSynthesisDisposition, MAX_BOARD_CHUNK_BYTES,
    MAX_BOARD_MESSAGE_CHUNKS, MAX_BOARD_TOTAL_BYTES, MAX_RELAY_BODY_BYTES,
    MAX_TERMINAL_SUMMARY_BYTES, MAX_VERDICT_RATIONALE_BYTES, TerminalBoardExtraction,
    TerminalBoardMessageRef, VerifierReviewAssessment, build_verifier_board_wakeup_header,
    build_worker_board_wakeup_header, clamp_utf8_text, classify_coordinator_synthesis_disposition,
    classify_verifier_assessment, extract_coordinator_redispatch_targets,
    extract_coordinator_terminal_board_run, extract_mentioned_roster_names,
    neutralize_terminal_board_mentions, resolve_authoritative_terminal_projection,
    resolve_terminal_swarm_disposition, split_board_body_into_chunks, strip_fenced_code,
    strip_leading_done_tag,
};
pub use model_catalog::{
    BUNDLED_MODEL_CATALOG_TOML, BenchmarkModelSpec, CatalogSource,
    DEFAULT_RELATIVE_MODEL_CATALOG_PATH, DiscussionSeatDefaults, FileKey, MAX_MODEL_CATALOG_BYTES,
    MAX_MODEL_CATALOG_HTTP_ERROR_BYTES, MODEL_CATALOG_PATH_ENV, MODEL_CATALOG_SCHEMA_VERSION,
    ModelAffinityRole, ModelCatalog, ModelCatalogError, ModelCatalogRefreshFailure,
    ModelCatalogStore, ModelRecommendedEffects, ModelRoleAffinity, PickBestAllowedModelParams,
    RecruitedMemberRole, ResolveRecruitedMemberModelParams, ResolvedRecruitedModel,
    ResolvedSwarmProfile, SUPPORTED_RUNNER_EFFORTS, SwarmProfileSlotSpec, active_model_catalog,
    canonicalize_benchmark_model_id, canonicalize_benchmark_model_id_in, default_benchmark_model,
    default_benchmark_model_in, detect_available_cli_providers, find_benchmark_model,
    find_benchmark_model_in, init_process_model_catalog, is_coordinator_model_monoculture,
    is_coordinator_model_monoculture_in, is_coordinator_top_specialist_for_role,
    is_coordinator_top_specialist_for_role_in, is_excluded_benchmark_model_id,
    is_excluded_benchmark_model_id_in, is_provider_usable, is_retired_benchmark_model_id,
    migrate_retired_benchmark_model_id, migrate_retired_benchmark_model_id_in,
    parse_and_validate_model_catalog, pick_best_allowed_model_for_role,
    pick_best_allowed_model_for_role_in, process_model_catalog_is_file_backed,
    refresh_model_catalog_blocking, resolve_catalog_source, resolve_or_create_swarm_profiles,
    resolve_recruited_member_model, resolve_recruited_member_model_in,
    select_diverse_role_specialist,
};
pub use output_extract::{
    extract_clean_response_from_cli_events, extract_clean_response_from_stream_text,
    extract_clean_swarm_turn_output,
};
pub use prompt_sanitize::{
    ActiveModelPolicyLabels, MODEL_POLICY_OVERRIDE_MARKER, ResolveModelPolicyLabelsParams,
    SanitizedSwarmPrompt, UnwrappedSwarmPrompt, resolve_active_model_policy_labels,
    resolve_active_model_policy_labels_in, sanitize_excluded_model_prescriptions,
    sanitize_excluded_model_prescriptions_in, strip_cli_directive_lines_outside_fences,
    unescape_double_escaped_markdown, unwrap_and_sanitize_swarm_prompt,
    unwrap_and_sanitize_swarm_prompt_in, unwrap_swarm_plan_prompt,
};
pub use recruit::{
    AutonomousRecruitmentPlan, MISSING_DAG_RECRUIT_FOLLOWUP, MISSING_RECRUIT_FENCE_FOLLOWUP,
    PlanAutonomousRecruitmentParams, RawRecruitMember, RecruitedSwarmMemberSpec,
    SCOPED_VERIFICATION_RULE, append_autonomous_dag_coordinator_brief,
    contains_no_recruitment_needed, count_explicit_worker_slices_in_prose,
    enforce_disjoint_worker_briefs, extract_dedicated_worker_slice_from_prose,
    extract_swarm_recruit_payload, has_dag_harness_marker,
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
```swarm-recruit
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
        });
        assert_eq!(plan.clean_summary, "Plan summary.");
        assert_eq!(plan.members.len(), 3);
        // Monoculture broken: workers & verifier do NOT all clone gpt-6.2-astra
        assert_ne!(plan.members[0].model_id, "gpt-6.2-astra");
        assert_ne!(plan.members[0].model_id, plan.members[1].model_id);
        // Verifier prefers cross-provider specialist over coordinator's provider (Codex -> Agy/Claude)
        assert_ne!(plan.members[2].provider, CliEngine::Codex);
        // Disjoint OWNED_FILES enforced (`shared.rs` stripped from worker-2)
        assert!(plan.members[0].brief.contains("shared.rs"));
        assert!(!plan.members[1].brief.contains("shared.rs"));
        assert!(plan.members[1].brief.contains("b.rs"));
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
    fn board_chunking_preserves_utf8_boundaries_and_places_wakeup_on_final_chunk()
    -> Result<(), BoardChunkError> {
        let body = "가나다라마바사아자차카타파하\n".repeat(1_200);
        assert!(body.len() > MAX_BOARD_CHUNK_BYTES);
        let chunks = split_board_body_into_chunks(
            "@coordinator",
            &body,
            "\n",
            MAX_BOARD_CHUNK_BYTES,
            MAX_BOARD_MESSAGE_CHUNKS,
        )?;
        assert!(chunks.len() >= 2 && chunks.len() <= MAX_BOARD_MESSAGE_CHUNKS);
        for chunk in &chunks {
            assert!(chunk.len() <= MAX_BOARD_CHUNK_BYTES);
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

        assert_eq!(
            classify_coordinator_synthesis_disposition(
                "Summary\n```swarm-user-decision\n{\"question\":\"Pick option\"}\n```"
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
            neutralize_terminal_board_mentions(
                "Thanks @worker-1 and @verifier-1 (keep email a@worker-1.com)",
                &known
            ),
            "Thanks `worker-1` and `verifier-1` (keep email a@worker-1.com)"
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn terminal_board_tag_derivation_across_chunks_and_unstarted_fallback()
    -> Result<(), BoardChunkError> {
        use heterarchy_orchestration_operations::SwarmRunState;
        use uuid::Uuid;

        let coord_id = Uuid::now_v7();
        let worker_id = Uuid::now_v7();
        let coord_ids = BTreeSet::from([coord_id]);

        // 1) Multi-chunk [hold] emitted by split_board_body_into_chunks: prose looks clean/passing,
        //    so re-classifying prose alone would misreport DELIVERED; durable [hold] MUST win.
        let long_clean_body = format!(
            "All modules look tidy and ready.\n{}",
            "Verified detail line.\n".repeat(900)
        );
        let chunks = split_board_body_into_chunks(
            CoordinatorSynthesisDisposition::HoldUnresolved.terminal_board_tag(),
            &long_clean_body,
            "\n",
            MAX_BOARD_CHUNK_BYTES,
            MAX_BOARD_MESSAGE_CHUNKS,
        )?;
        assert!(chunks.len() >= 2);
        let mut messages: Vec<TerminalBoardMessageRef<'_>> = vec![TerminalBoardMessageRef {
            sequence: 1,
            author_member_id: Some(worker_id),
            author_display_name: "worker-1",
            body: "Worker progress update",
        }];
        for (idx, chunk) in chunks.iter().enumerate() {
            messages.push(TerminalBoardMessageRef {
                sequence: u64::try_from(idx + 2).unwrap_or(2),
                author_member_id: Some(coord_id),
                author_display_name: "coordinator",
                body: chunk.as_str(),
            });
        }
        let extraction = extract_coordinator_terminal_board_run(&messages, &coord_ids);
        assert_eq!(
            extraction.as_ref().and_then(|e| e.durable_tag_disposition),
            Some(CoordinatorSynthesisDisposition::HoldUnresolved)
        );
        let (disp, summary) = resolve_authoritative_terminal_projection(
            SwarmRunState::CandidateReady,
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

        // 2) First-chunk tagged [decision-needed] multi-chunk run.
        let first_tagged = [
            TerminalBoardMessageRef {
                sequence: 10,
                author_member_id: Some(coord_id),
                author_display_name: "coordinator",
                body: "[decision-needed]\n[실행 계획 컨텍스트 1/2]\nPart one choice.",
            },
            TerminalBoardMessageRef {
                sequence: 11,
                author_member_id: Some(coord_id),
                author_display_name: "coordinator",
                body: "[실행 계획 컨텍스트 2/2]\nPart two tradeoff.",
            },
        ];
        let ext_decision = extract_coordinator_terminal_board_run(&first_tagged, &coord_ids);
        let (disp_decision, summary_decision) = resolve_authoritative_terminal_projection(
            SwarmRunState::Active,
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

        // 3) Unstarted Active run with 0 turns and no coordinator post -> (None, None).
        let (unstarted_disp, unstarted_summary) =
            resolve_authoritative_terminal_projection(SwarmRunState::Active, true, None, None);
        assert_eq!(unstarted_disp, None);
        assert_eq!(unstarted_summary, None);

        // 4) Idle Active run after turns with untagged coordinator post -> HoldUnresolved;
        //    Settled run with untagged clean post -> Delivered.
        let untagged = [TerminalBoardMessageRef {
            sequence: 20,
            author_member_id: Some(coord_id),
            author_display_name: "coordinator",
            body: "@user [FINAL_DELIVERY]\nSummary without durable tag.",
        }];
        let ext_active = extract_coordinator_terminal_board_run(&untagged, &coord_ids);
        let (active_disp, active_sum) = resolve_authoritative_terminal_projection(
            SwarmRunState::Active,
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
            SwarmRunState::Settled,
            false,
            None,
            ext_active,
        );
        assert_eq!(
            settled_disp,
            Some(CoordinatorSynthesisDisposition::Delivered)
        );

        // 5) Summary clamping enforces MAX_TERMINAL_SUMMARY_BYTES on UTF-8 boundary.
        let oversized = format!("[done]\n{}", "한".repeat(15_000));
        let oversized_msgs = [TerminalBoardMessageRef {
            sequence: 30,
            author_member_id: Some(coord_id),
            author_display_name: "coordinator",
            body: &oversized,
        }];
        let ext_clamped = extract_coordinator_terminal_board_run(&oversized_msgs, &coord_ids);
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

        let first = unwrap_and_sanitize_swarm_prompt(&raw_envelope, &excluded, &labels);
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

        // Strictly idempotent on second run.
        let second = unwrap_and_sanitize_swarm_prompt(&first.prompt, &excluded, &labels);
        assert_eq!(second.prompt, first.prompt);
        assert_eq!(second.replaced_prescriptions, 0);

        // Normal markdown embedding a JSON example inside a fenced code block must NOT be unwrapped.
        let normal_md = "## Parser Spec\nExample:\n```json\n{\"planPrompt\":\"example\"}\n```\nKeep std::fs::read intact.";
        let preserved = unwrap_and_sanitize_swarm_prompt(normal_md, &[], &labels);
        assert!(!preserved.unwrapped_from_envelope);
        assert_eq!(preserved.prompt, normal_md);

        // Double-escaped literal \n envelope unescapes cleanly.
        let escaped_envelope = "## 1. Plan\\n- Check std::fs::read\\n- Verify gates";
        let unescaped = unwrap_swarm_plan_prompt(escaped_envelope);
        assert_eq!(
            unescaped.prompt,
            "## 1. Plan\n- Check std::fs::read\n- Verify gates"
        );
    }
}

use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::*;
use crate::discussion::blueprint::{
    AutopilotCoverageAnswerInput, AutopilotCoverageAxis, AutopilotCoverageStatus,
    AutopilotPreflightCoverageRequest, BlueprintAcceptanceCriterionWire,
    BlueprintConvergenceLoopSpecWire, BlueprintRecommendedRosterSlotWire, BlueprintRosterProvider,
    BlueprintRosterRole, BlueprintSliceRole, BlueprintSliceWire, BlueprintTaskLane,
    BlueprintValidationError, DagBlueprintHandoffWire, evaluate_autopilot_preflight_coverage,
    normalize_slice_write_path, synthesize_fallback_dag_blueprint, validate_dag_blueprint,
};
use crate::discussion::handoff::build_plan_handoff_response;
use crate::discussion::wire::{
    DiscussionAppliedPersonasWire, DiscussionContextPreset, DiscussionModelsWire,
    DiscussionPlanHandoffResponse, DiscussionSessionResponse, DiscussionStatus,
};

fn sample_session() -> TestResult<DiscussionSessionResponse> {
    let models: DiscussionModelsWire = serde_json::from_value(json!({
        "a": { "id": "gpt-6.2-sol", "provider": "codex", "modelId": "gpt-6.2-sol", "effect": "xhigh" },
        "moderator": { "id": "gpt-6.2-astra", "provider": "codex", "modelId": "gpt-6.2-astra", "effect": "high" },
        "b": { "id": "gemini-4-hydrogen", "provider": "agy", "modelId": "gemini-4-hydrogen", "effect": "high" }
    }))?;
    Ok(DiscussionSessionResponse {
        session_id: "disc-g1-blueprint-test".to_owned(),
        request_id: "req-g1-blueprint-test".to_owned(),
        title: "G1 Blueprint Contract".to_owned(),
        goal: "Compile disjoint parallel DAG slices with read-only review gates".to_owned(),
        preset_id: "standard-debate".to_owned(),
        context_preset: DiscussionContextPreset::Standard,
        harness_version: "v2".to_owned(),
        status: DiscussionStatus::Completed,
        workspace_id: Some("ws-alpha".to_owned()),
        workspace_name: Some("Alpha".to_owned()),
        workspace_path: Some("/tmp/ws-alpha".to_owned()),
        models,
        round1_mode: None,
        personas: DiscussionAppliedPersonasWire::default(),
        attached_skills: Vec::new(),
        image_paths: Vec::new(),
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 2,
        max_rounds: 3,
        steps: Vec::new(),
        active_step: None,
        active_steps: Vec::new(),
        turns: Vec::new(),
        compactions: Vec::new(),
        live_events: Vec::new(),
        unavailable_message: None,
        quota_exhausted_role: None,
        participant_failures: Vec::new(),
        spec_revision: 0,
        spec: None,
        current_phase: None,
        current_baseline: None,
        budget: None,
        issues: Vec::new(),
        phase_plans: Vec::new(),
        resolution_drafts: Vec::new(),
        final_stances: Vec::new(),
        outcome_axes: None,
        pause_reason: None,
        turn_attributions: Vec::new(),
        step_attributions: Vec::new(),
        epoch_archives: Vec::new(),
        assistant_receipts: Vec::new(),
        stopped_by_user: false,
        pending_interventions_count: 0,
        favorite: false,
        parent_session_id: None,
        forked_from_turn_seq: None,
        branch_label: None,
        adr_receipt: None,
        epoch_completions: Vec::new(),
        latest_completion: None,
        pending_extension: None,
        last_intervention_receipt: None,
        plan_history: Vec::new(),
        revision: 1,
        started_at_ms: 100,
        step_started_at_ms: None,
        created_at_ms: 100,
        updated_at_ms: 200,
    })
}

#[test]
fn blueprint_validator_rejects_parallel_overlap_read_only_writes_and_bad_paths() -> TestResult {
    let session = sample_session()?;
    let valid_fallback = synthesize_fallback_dag_blueprint(
        &session,
        "Disjoint plan",
        "Implement changes",
        &[
            "crates/alpha/src/lib.rs#L10-L20".to_owned(),
            "crates/beta/src/mod.rs:42".to_owned(),
        ],
        Some(BlueprintTaskLane::DeepArchitecture),
    );
    validate_dag_blueprint(&valid_fallback)?;
    assert_eq!(
        valid_fallback.task_lane,
        Some(BlueprintTaskLane::DeepArchitecture)
    );
    assert!(valid_fallback.recommended_roster.len() >= 6);

    // Reject same-wave overlapping/nested writeFiles.
    let mut nested_overlap = valid_fallback.clone();
    nested_overlap.slices[2].write_files = vec!["crates/api".to_owned()];
    nested_overlap.slices[3].write_files = vec!["crates/api/handler.rs".to_owned()];
    assert!(matches!(
        validate_dag_blueprint(&nested_overlap),
        Err(BlueprintValidationError::OverlappingParallelWriteFiles { wave_index: 2, .. })
    ));

    // Same write path across DIFFERENT waveIndex values is permitted sequentially.
    let mut sequential = nested_overlap.clone();
    sequential.slices[3].wave_index = 3;
    validate_dag_blueprint(&sequential)?;

    // Reject read-only role declaring writeFiles across all five read-only roles.
    for role in [
        BlueprintSliceRole::Coordinator,
        BlueprintSliceRole::Researcher,
        BlueprintSliceRole::Reviewer,
        BlueprintSliceRole::Verifier,
        BlueprintSliceRole::Synthesizer,
    ] {
        let mut ro = valid_fallback.clone();
        ro.slices.push(BlueprintSliceWire {
            slice_id: format!("ro-{}", role.as_str().to_ascii_lowercase()),
            title: "Read-only slice".to_owned(),
            wave_index: 6,
            role,
            objective: "Should fail when writeFiles present".to_owned(),
            write_files: vec!["crates/alpha/src/lib.rs".to_owned()],
            node_acceptance_criteria: Vec::new(),
        });
        assert!(matches!(
            validate_dag_blueprint(&ro),
            Err(BlueprintValidationError::ReadOnlyRoleWriteFilesForbidden { .. })
        ));
    }

    // Reject non-relative write paths and unknown criterion keys.
    for bad in ["/etc/passwd", "a\\b.rs", "../escape.rs", ".", "foo\nbar.rs"] {
        assert!(matches!(
            normalize_slice_write_path(bad),
            Err(BlueprintValidationError::InvalidWritePath(_))
        ));
    }
    let mut bad_rounds = valid_fallback.clone();
    bad_rounds.convergence_loop = BlueprintConvergenceLoopSpecWire {
        max_rounds: 0,
        require_reviewer_gate: true,
    };
    assert!(matches!(
        validate_dag_blueprint(&bad_rounds),
        Err(BlueprintValidationError::InvalidConvergenceRounds(0))
    ));

    let mut bad_criteria_map = valid_fallback;
    bad_criteria_map.node_acceptance_criteria.insert(
        "nonexistent-slice".to_owned(),
        vec![BlueprintAcceptanceCriterionWire {
            id: "verify-2".to_owned(),
            text: "Must fail unknown slice".to_owned(),
        }],
    );
    assert!(matches!(
        validate_dag_blueprint(&bad_criteria_map),
        Err(BlueprintValidationError::UnknownCriterionSliceId(_))
    ));
    Ok(())
}

#[test]
fn plan_handoff_parses_valid_blueprint_and_falls_back_on_overlapping_slices() -> TestResult {
    let session = sample_session()?;

    let valid_reply = json!({
        "planTitle": "정교한 블루프린트",
        "recommendedMode": "dag",
        "citedPaths": ["crates/a/src/lib.rs", "crates/b/src/lib.rs"],
        "planPrompt": "## 1. 단계\n- 병렬 구현",
        "dagBlueprint": {
            "slices": [
                {
                    "sliceId": "worker-a",
                    "title": "Crate A slice",
                    "waveIndex": 1,
                    "role": "WORKER",
                    "objective": "Modify crate A",
                    "writeFiles": ["crates/a/src/lib.rs"]
                },
                {
                    "sliceId": "worker-b",
                    "title": "Crate B slice",
                    "waveIndex": 1,
                    "role": "WORKER",
                    "objective": "Modify crate B",
                    "writeFiles": ["crates/b/src/lib.rs"]
                },
                {
                    "sliceId": "reviewer-gate",
                    "title": "Review",
                    "waveIndex": 2,
                    "role": "REVIEWER",
                    "objective": "Audit changes",
                    "writeFiles": []
                }
            ],
            "nodeAcceptanceCriteria": {
                "reviewer-gate": [{ "id": "verify-1", "text": "Disjoint audit passes" }]
            },
            "taskLane": "security_audit",
            "convergenceLoop": { "maxRounds": 4, "requireReviewerGate": true }
        }
    })
    .to_string();

    let resp = build_plan_handoff_response(&session, &valid_reply);
    let bp = resp
        .dag_blueprint
        .as_ref()
        .ok_or("expected parsed dagBlueprint")?;
    assert_eq!(bp.slices.len(), 3);
    assert_eq!(bp.task_lane, Some(BlueprintTaskLane::SecurityAudit));
    assert_eq!(bp.convergence_loop.max_rounds, 4);
    validate_dag_blueprint(bp)?;

    // Overlapping/invalid Moderator dagBlueprint triggers deterministic disjoint fallback.
    let overlapping_reply = json!({
        "planTitle": "충돌 블루프린트 폴백",
        "recommendedMode": "dag",
        "citedPaths": ["crates/foo/src/a.rs#L1-L5", "crates/bar/src/b.rs#L9"],
        "planPrompt": "1. 실행 계획",
        "dagBlueprint": {
            "slices": [
                {
                    "sliceId": "w1",
                    "title": "Worker 1",
                    "waveIndex": 2,
                    "role": "WORKER",
                    "objective": "Edit shared dir",
                    "writeFiles": ["crates/shared"]
                },
                {
                    "sliceId": "w2",
                    "title": "Worker 2",
                    "waveIndex": 2,
                    "role": "WORKER",
                    "objective": "Edit nested file",
                    "writeFiles": ["crates/shared/mod.rs"]
                }
            ]
        }
    })
    .to_string();
    let fallback_resp = build_plan_handoff_response(&session, &overlapping_reply);
    let fallback_bp = fallback_resp
        .dag_blueprint
        .as_ref()
        .ok_or("expected fallback dagBlueprint")?;
    validate_dag_blueprint(fallback_bp)?;
    assert!(
        fallback_bp
            .slices
            .iter()
            .any(|s| s.slice_id == "worker-impl-1")
    );
    assert!(
        fallback_bp
            .slices
            .iter()
            .any(|s| s.slice_id == "worker-impl-2")
    );
    assert_eq!(fallback_bp.convergence_loop.max_rounds, 3);
    Ok(())
}

#[test]
fn plan_handoff_parses_bare_blueprint_reply_hydrating_missing_roster_and_rejecting_invalid()
-> TestResult {
    let session = sample_session()?;

    let bare_reply = json!({
        "slices": [
            {
                "sliceId": "bare-worker-1",
                "title": "Bare Worker 1",
                "waveIndex": 1,
                "role": "WORKER",
                "objective": "Implement core handler",
                "writeFiles": ["crates/core/src/handler.rs"]
            },
            {
                "sliceId": "bare-verifier-2",
                "title": "Bare Verifier 2",
                "waveIndex": 2,
                "role": "VERIFIER",
                "objective": "Verify tests",
                "writeFiles": []
            }
        ],
        "nodeAcceptanceCriteria": {
            "bare-verifier-2": [{ "id": "verify-1", "text": "cargo test passes" }]
        },
        "taskLane": "quick_fix",
        "convergenceLoop": { "maxRounds": 2, "requireReviewerGate": false }
    })
    .to_string();

    let bare_resp = build_plan_handoff_response(&session, &bare_reply);
    let bare_bp = bare_resp
        .dag_blueprint
        .as_ref()
        .ok_or("expected parsed bare dagBlueprint")?;
    assert_eq!(bare_bp.slices.len(), 2);
    assert_eq!(bare_bp.slices[0].slice_id, "bare-worker-1");
    assert_eq!(bare_bp.task_lane, Some(BlueprintTaskLane::QuickFix));
    assert_eq!(bare_bp.convergence_loop.max_rounds, 2);
    assert!(!bare_bp.recommended_roster.is_empty());
    validate_dag_blueprint(bare_bp)?;

    // Dual-block reply (legacy plan wrapper without dagBlueprint + separate fenced bare blueprint)
    // still locates and parses the bare blueprint rather than silently falling back.
    let dual_block_reply = format!(
        "{}\n\n```json\n{}\n```",
        json!({
            "planTitle": "이중 블록 계획",
            "recommendedMode": "dag",
            "citedPaths": ["crates/core/src/handler.rs"],
            "planPrompt": "## 구현\n- 핸들러 작성"
        }),
        bare_reply
    );
    let dual_resp = build_plan_handoff_response(&session, &dual_block_reply);
    let dual_bp = dual_resp
        .dag_blueprint
        .as_ref()
        .ok_or("expected bare blueprint from dual block")?;
    assert_eq!(dual_bp.slices[0].slice_id, "bare-worker-1");
    validate_dag_blueprint(dual_bp)?;

    // Invalid bare blueprint (read-only role declaring writeFiles) fails closed to deterministic fallback.
    let invalid_bare_reply = json!({
        "slices": [
            {
                "sliceId": "bad-reviewer",
                "title": "Bad Reviewer",
                "waveIndex": 1,
                "role": "REVIEWER",
                "objective": "Must be read-only",
                "writeFiles": ["crates/core/src/handler.rs"]
            }
        ]
    })
    .to_string();
    let invalid_resp = build_plan_handoff_response(&session, &invalid_bare_reply);
    let invalid_bp = invalid_resp
        .dag_blueprint
        .as_ref()
        .ok_or("expected fallback dagBlueprint")?;
    assert_ne!(invalid_bp.slices[0].slice_id, "bad-reviewer");
    validate_dag_blueprint(invalid_bp)?;
    Ok(())
}

#[test]
fn plan_handoff_legacy_compat_and_store_roundtrip_preserve_dag_blueprint() -> TestResult {
    let session = sample_session()?;
    let reply = json!({
        "planTitle": "스토어 영속화 계획",
        "recommendedMode": "dag",
        "citedPaths": ["crates/a/src/lib.rs"],
        "planPrompt": "## 1. 단계\n- 구현"
    })
    .to_string();
    let resp = build_plan_handoff_response(&session, &reply);
    let bp = resp
        .dag_blueprint
        .as_ref()
        .ok_or("expected synthesized dagBlueprint")?;

    // Legacy 8-field response JSON deserializes backward-compatibly with dagBlueprint omitted.
    let legacy_json = json!({
        "planId": "plan-legacy-1",
        "sessionId": session.session_id,
        "moderatorModel": "gpt-6.2-astra",
        "planTitle": "레거시 계획",
        "planPrompt": "## 기존 형식",
        "recommendedMode": "dag",
        "citedPaths": [],
        "generatedAtMs": 42
    });
    let legacy_decoded: DiscussionPlanHandoffResponse = serde_json::from_value(legacy_json)?;
    assert_eq!(legacy_decoded.dag_blueprint, None);
    let legacy_encoded: Value = serde_json::to_value(&legacy_decoded)?;
    assert!(legacy_encoded.get("dagBlueprint").is_none());

    // Store round-trip persists dagBlueprint without mutating planHistory item schema.
    let dir = TempDir::create("disc-blueprint-store")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    store.create_session(&NewSessionRecord {
        session_id: &session.session_id,
        request_id: &session.request_id,
        title: &session.title,
        goal: &session.goal,
        preset_id: &session.preset_id,
        harness_version: &session.harness_version,
        workspace_id: session.workspace_id.as_deref(),
        workspace_name: session.workspace_name.as_deref(),
        workspace_path: session.workspace_path.as_deref(),
        models: &session.models,
        attached_skills: &session.attached_skills,
        skill_instructions: &Vec::new(),
        image_paths: &Vec::new(),
        personas: &session.personas,
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 3,
        round1_mode: None,
        steps: &Vec::new(),
        now_ms: 1_700_000_000_000,
    })?;
    let stored_record = store
        .record_plan_history(&resp, "plan-g1-001")?
        .ok_or("session should exist")?;
    let history_val = serde_json::to_value(&stored_record.response.plan_history[0])?;
    assert!(
        history_val.get("dagBlueprint").is_none(),
        "Gateway DiscussionPlanHistoryItemSchema rejects unexpected dagBlueprint key"
    );
    let rehydrated = store
        .load_plan_handoff_response(&session.session_id, "plan-g1-001")?
        .ok_or("persisted plan should rehydrate")?;
    assert_eq!(rehydrated.dag_blueprint.as_ref(), Some(bp));

    // Empty recommendedRoster is rejected fail-closed.
    let empty_roster = DagBlueprintHandoffWire {
        slices: valid_reply_slice_fixture(),
        node_acceptance_criteria: BTreeMap::new(),
        recommended_roster: Vec::new(),
        task_lane: None,
        convergence_loop: BlueprintConvergenceLoopSpecWire::default(),
    };
    assert!(matches!(
        validate_dag_blueprint(&empty_roster),
        Err(BlueprintValidationError::InvalidRosterCount(0))
    ));
    let _ = BlueprintRecommendedRosterSlotWire {
        role: BlueprintRosterRole::Worker,
        roster_name: None,
        provider: BlueprintRosterProvider::Codex,
        model_id: "gpt-6.2-sol".to_owned(),
        effect: "high".to_owned(),
        objective: None,
        allow_subagents: false,
        write_files: None,
    };
    Ok(())
}

fn valid_reply_slice_fixture() -> Vec<BlueprintSliceWire> {
    vec![BlueprintSliceWire {
        slice_id: "worker-1".to_owned(),
        title: "Worker slice".to_owned(),
        wave_index: 0,
        role: BlueprintSliceRole::Worker,
        objective: "Implement feature".to_owned(),
        write_files: vec!["src/lib.rs".to_owned()],
        node_acceptance_criteria: Vec::new(),
    }]
}

#[test]
fn preflight_coverage_evaluates_three_axes_interview_bypass_and_rejects_bad_inputs() -> TestResult {
    // 1. Missing all three axes returns needs_interview with 3 focused questions.
    let missing_outcome =
        evaluate_autopilot_preflight_coverage(&AutopilotPreflightCoverageRequest {
            goal_prompt: "시스템 구조를 개선해 주세요".to_owned(),
            explicit_acceptance_criteria: Vec::new(),
            interview_answers: Vec::new(),
            skip_interview: false,
            task_lane: Some(BlueprintTaskLane::DeepArchitecture),
        })?;
    assert_eq!(
        missing_outcome.status,
        AutopilotCoverageStatus::NeedsInterview
    );
    assert!(!missing_outcome.ready_to_launch);
    assert_eq!(missing_outcome.missing_axes.len(), 3);
    assert_eq!(missing_outcome.interview_questions.len(), 3);

    // 2. Answering the uncovered axes closes coverage cleanly and compiles unique bounded criteria.
    let completed = evaluate_autopilot_preflight_coverage(&AutopilotPreflightCoverageRequest {
        goal_prompt: "crates/foo/src/lib.rs 범위를 수정하고 기존 호환성을 보존하라".to_owned(),
        explicit_acceptance_criteria: vec![BlueprintAcceptanceCriterionWire {
            id: "verify-1".to_owned(),
            text: "Explicit existing verify gate".to_owned(),
        }],
        interview_answers: vec![AutopilotCoverageAnswerInput {
            axis: AutopilotCoverageAxis::AcceptanceCriteria,
            answer: "cargo test -p foo passes without warnings".to_owned(),
        }],
        skip_interview: false,
        task_lane: Some(BlueprintTaskLane::QuickFix),
    })?;
    assert_eq!(completed.status, AutopilotCoverageStatus::Complete);
    assert!(completed.ready_to_launch);
    assert!(completed.missing_axes.is_empty());
    assert_eq!(completed.compiled_acceptance_criteria.len(), 2);
    assert_eq!(completed.compiled_acceptance_criteria[0].id, "verify-1");
    assert_eq!(completed.compiled_acceptance_criteria[1].id, "verify-2");

    // 3. Expert bypass produces deterministic verify-1 criterion when axes stay uncovered.
    let skipped = evaluate_autopilot_preflight_coverage(&AutopilotPreflightCoverageRequest {
        goal_prompt: "빠른 스파이크 구현".to_owned(),
        explicit_acceptance_criteria: Vec::new(),
        interview_answers: Vec::new(),
        skip_interview: true,
        task_lane: None,
    })?;
    assert_eq!(skipped.status, AutopilotCoverageStatus::SkippedByExpert);
    assert!(skipped.ready_to_launch);
    assert_eq!(skipped.compiled_acceptance_criteria.len(), 1);
    assert_eq!(skipped.compiled_acceptance_criteria[0].id, "verify-1");

    // 4. Reject control chars in answer and duplicate criterion IDs fail-closed.
    assert!(matches!(
        evaluate_autopilot_preflight_coverage(&AutopilotPreflightCoverageRequest {
            goal_prompt: "valid".to_owned(),
            explicit_acceptance_criteria: Vec::new(),
            interview_answers: vec![AutopilotCoverageAnswerInput {
                axis: AutopilotCoverageAxis::ModificationScope,
                answer: "line1\nline2".to_owned(),
            }],
            skip_interview: false,
            task_lane: None,
        }),
        Err(BlueprintValidationError::InvalidPreflightInput(
            "interviewAnswers.answer"
        ))
    ));
    assert!(matches!(
        evaluate_autopilot_preflight_coverage(&AutopilotPreflightCoverageRequest {
            goal_prompt: "valid".to_owned(),
            explicit_acceptance_criteria: vec![
                BlueprintAcceptanceCriterionWire {
                    id: "dup-1".to_owned(),
                    text: "one".to_owned(),
                },
                BlueprintAcceptanceCriterionWire {
                    id: "dup-1".to_owned(),
                    text: "two".to_owned(),
                },
            ],
            interview_answers: Vec::new(),
            skip_interview: true,
            task_lane: None,
        }),
        Err(BlueprintValidationError::InvalidAcceptanceCriterion(_))
    ));
    Ok(())
}

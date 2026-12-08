use serde_json::json;

use super::*;
use crate::discussion::prompt::{
    AssistantScoutPromptInput, BUNDLED_PROMPT_ASSETS, MultiPartyPromptAssembly,
    MultiPartyPromptInput, assemble_multi_party_prompt, build_assistant_scout_prompt,
};
use crate::discussion::wire::{
    CURRENT_PROMPT_BUNDLE_VERSION, DiscussionAppliedPersonasWire, DiscussionContextPreset,
    DiscussionInputBaselineWire, DiscussionPhaseKind, DiscussionSpecWire,
};
use crate::discussion_harness::load_default_preset;

#[test]
#[allow(clippy::too_many_lines)]
fn ac01_ac02_bundled_markdown_preserves_exact_assembly_and_ignores_cwd_files() -> TestResult {
    // AC02: Even if same-named Markdown files or markdown links exist in an isolated directory,
    // bundled prompt sections are embedded at compile time and never read from disk.
    let isolated = TempDir::create("ac02-isolated-md")?;
    let fake_prompts = isolated.path().join("prompts");
    std::fs::create_dir_all(&fake_prompts)?;
    for asset in BUNDLED_PROMPT_ASSETS {
        assert!(!asset.content.trim().is_empty());
        std::fs::write(
            fake_prompts.join(asset.asset_id),
            "POISONED_DISK_PROMPT [include](./evil.md)",
        )?;
    }

    let harness = load_default_preset(None)?;
    for text in [
        &harness.system.participant_preamble,
        &harness.system.untrusted_turns_guard,
        &harness.system.citation_harness,
        &harness.system.debater_constitution,
        &harness.system.moderator_constitution,
        &harness.system.assistant_constitution,
    ] {
        assert!(!text.contains("POISONED_DISK_PROMPT"));
    }

    // AC01: Legacy debater, moderator, backstage scout, and multiparty assembly preserve
    // role separation, ordering, and byte/char limits after Markdown extraction.
    let step_a = DiscussionStepWire {
        step_index: 0,
        round: 1,
        role: DiscussionParticipantRole::A,
        opening: true,
        blind_parallel: false,
        convergence_gate: false,
        is_steering: false,
        short_label: "A 첫 의견".to_owned(),
        title: "참가자 A 핵심 주장".to_owned(),
        instruction: "핵심 주장을 제시하라.".to_owned(),
        status: DiscussionStepStatus::Pending,
    };
    let step_mod = DiscussionStepWire {
        role: DiscussionParticipantRole::Moderator,
        convergence_gate: true,
        ..step_a.clone()
    };
    let personas = DiscussionAppliedPersonasWire::default();

    let legacy_a = assemble_step_prompt(&PromptBuildInput {
        harness: &harness,
        personas: &personas,
        moderator_system_prompt: None,
        fallback_persona: None,
        step: &step_a,
        participant_id: Some("a"),
        goal: "권한 경계 검토",
        workspace_name: None,
        workspace_path: None,
        skill_instructions: &[],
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
    assert!(legacy_a.contains("[DEBATER DELIBERATION CONSTITUTION]"));
    assert!(legacy_a.contains("[CITATION & EVIDENCE HARNESS]"));
    assert!(!legacy_a.contains("[MODERATOR NEUTRALITY & STEERING CONSTITUTION]"));
    assert!(!legacy_a.contains("단독 중재자(Solo Referee)"));

    let legacy_mod = assemble_step_prompt(&PromptBuildInput {
        harness: &harness,
        personas: &personas,
        moderator_system_prompt: None,
        fallback_persona: None,
        step: &step_mod,
        participant_id: Some("moderator"),
        goal: "권한 경계 검토",
        workspace_name: None,
        workspace_path: None,
        skill_instructions: &[],
        previous_turns: &[],
        compactions: &[],
        assistant_briefs: &[],
        enable_ui_mockups: false,
        context_preset: DiscussionContextPreset::Standard,
        delegation_max_tasks: None,
        roundtable_debaters: None,
        round_counter: 2,
        max_rounds: 4,
    });
    assert!(legacy_mod.contains("[MODERATOR NEUTRALITY & STEERING CONSTITUTION]"));
    assert!(legacy_mod.contains("단독 중재자(Solo Referee)"));
    assert!(!legacy_mod.contains("[DEBATER DELIBERATION CONSTITUTION]"));
    assert!(!legacy_mod.contains("[BACKSTAGE ASSISTANT"));

    // Verify Triad moderator facilitation protocol injection (moderator only) & spec persona fallback.
    let mod_protocol = crate::discussion::wire::DiscussionFrozenInstructionSnapshotWire {
        id: "comparison".to_owned(),
        display_name: "비교 평가 규약".to_owned(),
        content: "MOD_PROTOCOL_BODY_MARKER".to_owned(),
        sha256: "deadbeef".to_owned(),
    };
    let fallback_snap = crate::discussion::wire::DiscussionFrozenInstructionSnapshotWire {
        id: "fallback-persona".to_owned(),
        display_name: "폴백 페르소나".to_owned(),
        content: "FALLBACK_PERSONA_BODY_MARKER".to_owned(),
        sha256: "cafebabe".to_owned(),
    };
    let triad_mod_with_protocol = assemble_step_prompt(&PromptBuildInput {
        harness: &harness,
        personas: &personas,
        moderator_system_prompt: Some(&mod_protocol),
        fallback_persona: Some(&fallback_snap),
        step: &step_mod,
        participant_id: Some("moderator"),
        goal: "권한 경계 검토",
        workspace_name: None,
        workspace_path: None,
        skill_instructions: &[],
        previous_turns: &[],
        compactions: &[],
        assistant_briefs: &[],
        enable_ui_mockups: false,
        context_preset: DiscussionContextPreset::Standard,
        delegation_max_tasks: None,
        roundtable_debaters: None,
        round_counter: 2,
        max_rounds: 4,
    });
    assert!(
        triad_mod_with_protocol
            .contains("[MODERATOR FACILITATION PROTOCOL — 비교 평가 규약 (comparison)]")
    );
    assert!(triad_mod_with_protocol.contains("MOD_PROTOCOL_BODY_MARKER"));
    assert!(triad_mod_with_protocol.contains("FALLBACK_PERSONA_BODY_MARKER"));
    let triad_a_no_protocol = assemble_step_prompt(&PromptBuildInput {
        harness: &harness,
        personas: &personas,
        moderator_system_prompt: Some(&mod_protocol),
        fallback_persona: Some(&fallback_snap),
        step: &step_a,
        participant_id: Some("seat-1"),
        goal: "권한 경계 검토",
        workspace_name: None,
        workspace_path: None,
        skill_instructions: &[],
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
    assert!(!triad_a_no_protocol.contains("[MODERATOR FACILITATION PROTOCOL"));
    assert!(triad_a_no_protocol.contains("FALLBACK_PERSONA_BODY_MARKER"));

    let scout = build_assistant_scout_prompt(&AssistantScoutPromptInput {
        harness: &harness,
        owner_role: DiscussionParticipantRole::A,
        assistant_index: 1,
        assistant_total: 2,
        focus_slice: "핵심 근거 사실 조사",
        hint: Some("공식 문서"),
        goal: "권한 경계 검토",
        workspace_name: None,
        workspace_path: None,
        skill_instructions: &[],
        context_preset: DiscussionContextPreset::Standard,
        round_counter: 1,
        max_rounds: 4,
    });
    assert!(scout.contains("[BACKSTAGE ASSISTANT SCOUT CONSTITUTION]"));
    assert!(scout.contains("[OUTPUT FORMAT — 엄수]"));
    assert!(!scout.contains("[MODERATOR NEUTRALITY & STEERING CONSTITUTION]"));
    assert!(!scout.contains("[DEBATER DELIBERATION CONSTITUTION]"));
    assert_eq!(CURRENT_PROMPT_BUNDLE_VERSION, "2026.12.v2");
    // Backward compatibility: stored 2026.12.v1 frozen prompt bundles still verify cleanly.
    let mut legacy_v1_bundle =
        crate::discussion::wire::DiscussionFrozenPromptBundle::capture_current(
            &harness, None, false, 1,
        );
    legacy_v1_bundle.bundle_version = "2026.12.v1".to_owned();
    legacy_v1_bundle.bundle_sha256 =
        crate::discussion::wire::compute_prompt_bundle_sha256(&legacy_v1_bundle);
    let legacy_v1_json = serde_json::to_string(&legacy_v1_bundle)?;
    assert!(matches!(
        crate::discussion::wire::DiscussionFrozenPromptBundle::parse_and_verify(&legacy_v1_json),
        crate::discussion::wire::StoredPromptBundleState::Verified(b) if b.bundle_version == "2026.12.v1"
    ));

    let spec: DiscussionSpecWire = serde_json::from_value(json!({
        "specRevision": 1,
        "protocolId": "inquiry",
        "participants": [
            { "participantId": "seat-1", "displayName": "Debater 1", "role": "debater", "provider": "codex", "modelId": "gpt-6.1-sol", "effect": "high" },
            { "participantId": "seat-2", "displayName": "Debater 2", "role": "debater", "provider": "codex", "modelId": "gpt-6.1-terra", "effect": "high" },
            { "participantId": "moderator", "displayName": "Moderator", "role": "moderator", "provider": "codex", "modelId": "gpt-6.2-astra", "effect": "high" }
        ],
        "frozenAtMs": 1,
        "specSha256": "frozen"
    }))?;
    let baseline = DiscussionInputBaselineWire {
        baseline_id: "b1".to_owned(),
        epoch_number: 1,
        phase_id: "epoch-1:phase_1_opening".to_owned(),
        goal_sha256: "g1".to_owned(),
        applied_intervention_seqs: Vec::new(),
        isolated_cwd: true,
        workspace_path: None,
        workspace_head_digest: None,
        auto_instruction_hashes: Vec::new(),
        captured_at_ms: 1,
    };

    let mp_debater = assemble_multi_party_prompt(&MultiPartyPromptInput {
        spec: &spec,
        participant: &spec.participants[0],
        phase: DiscussionPhaseKind::Phase1Opening,
        phase_id: "epoch-1:phase_1_opening",
        goal: "권한 경계 검토",
        baseline: &baseline,
        issues: &[],
        resolution_drafts: &[],
        assigned_questions: &[],
        skill_instructions: &[],
        previous_turns: &[],
        turn_attributions: &[],
        assistant_briefs: &[],
        plan_assignee_cap: None,
        prior_epoch: None,
    });
    let MultiPartyPromptAssembly::Ready {
        prompt: debater_p,
        metrics,
    } = mp_debater
    else {
        return Err("expected Ready multiparty debater prompt".into());
    };
    assert!(debater_p.contains("[DEBATER SEAT — Debater 1 (seat-1)]"));
    assert!(!debater_p.contains("[MODERATOR SYSTEM PROMPT"));
    assert!(metrics.prompt_bytes <= MAX_PROMPT_BYTES);

    Ok(())
}

#[cfg(unix)]
#[test]
fn verify_assistant_runner_capability_blocks_symlink_escape_and_missing_dirs() -> TestResult {
    use std::os::unix::fs::symlink;

    use crate::discussion::engine::verify_assistant_runner_capability;
    use crate::discussion::wire::{DiscussionReferenceScopeWire, DiscussionSeatAssistantSpecWire};
    use heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider;

    let dir = TempDir::create("ac05-symlink-confinement")?;
    let ws_root = super::NonSsdWorkspaceDir::create("ac05-symlink-confinement")?;
    let room_ws = ws_root.path().join("room-ws");
    let valid_sub = room_ws.join("crates");
    let outside_dir = ws_root.path().join("outside-secret");
    let ssh_dir = ws_root.path().join(".ssh");
    std::fs::create_dir_all(&valid_sub)?;
    std::fs::create_dir_all(&outside_dir)?;
    std::fs::create_dir_all(&ssh_dir)?;

    let escape_link = room_ws.join("escape-link");
    symlink(&outside_dir, &escape_link)?;
    let ssh_link = room_ws.join("ssh-link");
    symlink(&ssh_dir, &ssh_link)?;

    let codex_scout = DiscussionSeatAssistantSpecWire {
        id: "gpt-6-luna".to_owned(),
        label: Some("Luna".to_owned()),
        provider: RunnerProvider::Codex,
        model_id: "gpt-6-luna".to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
    };

    // Valid existing subdirectory inside room_ws succeeds with canonical path.
    let ok_scope = DiscussionReferenceScopeWire {
        workspace_path: Some(valid_sub.to_string_lossy().into_owned()),
        read_only: true,
        ..DiscussionReferenceScopeWire::default()
    };
    let verified = verify_assistant_runner_capability(
        dir.path(),
        true,
        &codex_scout,
        Some(&room_ws.to_string_lossy()),
        Some(&ok_scope),
        None,
        false,
    )?;
    let canonical_sub = std::fs::canonicalize(&valid_sub)?;
    assert_eq!(
        verified.confined_cwd.as_deref(),
        Some(canonical_sub.to_string_lossy().as_ref())
    );

    // Nonexistent workspace path fails closed.
    let missing_ws = ws_root.path().join("does-not-exist");
    assert_eq!(
        verify_assistant_runner_capability(
            dir.path(),
            true,
            &codex_scout,
            Some(&missing_ws.to_string_lossy()),
            None,
            None,
            false,
        )
        .err()
        .map(|e| e.reason_code),
        Some("scope_denied")
    );

    // Symlink inside room_ws escaping outside room_ws OR into `.ssh` is rejected.
    for link in [&escape_link, &ssh_link] {
        let escaping_scope = DiscussionReferenceScopeWire {
            workspace_path: Some(link.to_string_lossy().into_owned()),
            read_only: true,
            ..DiscussionReferenceScopeWire::default()
        };
        assert_eq!(
            verify_assistant_runner_capability(
                dir.path(),
                true,
                &codex_scout,
                Some(&room_ws.to_string_lossy()),
                Some(&escaping_scope),
                None,
                false,
            )
            .err()
            .map(|e| e.reason_code),
            Some("scope_denied")
        );
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn capture_input_baseline_skips_symlinks_and_oversized_files() -> TestResult {
    use std::os::unix::fs::symlink;

    use crate::discussion::engine::capture_input_baseline;

    let dir = TempDir::create("ac05-baseline-bounded")?;
    let ws_root = super::NonSsdWorkspaceDir::create("ac05-baseline-bounded")?;
    let room_ws = ws_root.path().join("room-ws");
    let outside_dir = ws_root.path().join("outside-secret");
    std::fs::create_dir_all(room_ws.join(".agents"))?;
    std::fs::create_dir_all(&outside_dir)?;

    std::fs::write(room_ws.join("AGENTS.md"), "bounded agents instructions")?;
    let external_secret = outside_dir.join("secret.md");
    std::fs::write(&external_secret, "TOP_SECRET_OUTSIDE_WORKSPACE")?;
    symlink(&external_secret, room_ws.join("GEMINI.md"))?;
    std::fs::write(
        room_ws.join(".agents/README.md"),
        vec![b'x'; 256 * 1024 + 16],
    )?;

    let baseline = capture_input_baseline(
        dir.path(),
        "baseline test",
        1,
        "phase_1",
        &[],
        Some(&room_ws.to_string_lossy()),
        1_700_000_000_000,
    );
    assert_eq!(baseline.auto_instruction_hashes.len(), 1);
    assert!(baseline.auto_instruction_hashes[0].starts_with("AGENTS.md:"));
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn v8_prompt_bundle_digest_rejection_orphan_gc_and_legacy_prose_preservation() -> TestResult {
    use crate::discussion::store::{
        AttemptIdentity, AttemptMutationOutcome, DiscussionStore, DiscussionStoreError,
        FencedTurnCommit, ForkSessionRecord, MultiPartyStatePatch, NewSessionRecord, NewTurnRecord,
    };
    use crate::discussion::wire::{
        DiscussionFrozenPromptBundle, DiscussionModelsWire, DiscussionParticipantFailureWire,
        DiscussionRole, DiscussionStatus, DiscussionTurnAttributionWire,
    };

    let dir = TempDir::create("v8-store-hardening")?;
    let mut store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let harness = load_default_preset(None)?;
    let models: DiscussionModelsWire =
        serde_json::from_value(sample_create_payload("v8 정합성 테스트")["models"].clone())?;
    let steps = crate::discussion::prompt::build_initial_steps(&harness, "v8 정합성 테스트");
    let created = store.create_session(&NewSessionRecord {
        session_id: "v8-parent",
        request_id: "req-v8-parent",
        title: "v8 정합성 테스트",
        goal: "v8 정합성 테스트",
        preset_id: &harness.active_preset_id,
        harness_version: &harness.version,
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &models,
        attached_skills: &[],
        skill_instructions: &[],
        image_paths: &[],
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 3,
        round1_mode: None,
        steps: &steps,
        personas: &DiscussionAppliedPersonasWire::default(),
        now_ms: 1_700_000_000_000,
    })?;

    // 1. Fail-closed bundle_sha256 verification on empty and mismatched digests.
    let valid_bundle = DiscussionFrozenPromptBundle::capture_current(&harness, None, false, 1_000);
    let mut empty_sha_bundle = valid_bundle.clone();
    empty_sha_bundle.bundle_sha256 = "   ".to_owned();
    assert!(matches!(
        store.set_initial_multi_party_state(
            "v8-parent",
            &MultiPartyStatePatch {
                prompt_bundle: Some(empty_sha_bundle),
                ..MultiPartyStatePatch::default()
            },
            1_700_000_000_001,
        ),
        Err(DiscussionStoreError::InvalidPromptBundleDigest)
    ));

    let mut mismatched_bundle = valid_bundle.clone();
    mismatched_bundle.bundle_sha256 = "00".repeat(32);
    assert!(matches!(
        store.set_initial_multi_party_state(
            "v8-parent",
            &MultiPartyStatePatch {
                prompt_bundle: Some(mismatched_bundle),
                ..MultiPartyStatePatch::default()
            },
            1_700_000_000_002,
        ),
        Err(DiscussionStoreError::InvalidPromptBundleDigest)
    ));

    {
        let pg = DiscussionStore::test_db_for_data_root(dir.path())?;
        let count: i64 = pg.query_row(
            "SELECT COUNT(*) FROM discussion_prompt_bundles",
            crate::discussion_pg_params![],
            |row| row.get(0),
        )?;
        assert_eq!(count, 0);
    }

    // Commit three turns:
    // - seq 1: envelope_valid=true with clean trailer (proseText omitted on disk, rehydrated on read)
    // - seq 2: envelope_valid=false with preserved legacy prose_text (must survive patch & fork)
    // - seq 3: envelope_valid=true with prose_text=None and malformed trailing text after trailer fence
    //          (rehydration must strip the fence rather than leaking raw JSON trailer)
    let fence = created.run_fence();
    let raw_turns = [
        (
            0usize,
            DiscussionRole::A,
            "run-v8-1",
            "정상 검증 본문\n\n```heterarchy-discussion-json\n{\"schemaVersion\":1}\n```",
        ),
        (
            1usize,
            DiscussionRole::B,
            "run-v8-2",
            "원문과 다른 레거시 원시 텍스트",
        ),
        (
            2usize,
            DiscussionRole::Moderator,
            "run-v8-3",
            "깨진 꼬리말 앞 본문\n\n```heterarchy-discussion-json\n{\"leakedSecret\":true}\n```\nTRAILING_TEXT",
        ),
    ];
    for (step_idx, role, run_id, text) in raw_turns {
        let attempt = AttemptIdentity {
            step_id: created.step_ids[step_idx].clone(),
            run_id: run_id.to_owned(),
            runner_instance_id: "runner-v8".to_owned(),
        };
        assert!(matches!(
            store.register_attempt(&fence, &attempt, None, 1_700_000_000_010)?,
            AttemptMutationOutcome::Applied(_)
        ));
        assert!(matches!(
            store.commit_step_attempts(
                &fence,
                &[FencedTurnCommit {
                    attempt: &attempt,
                    turn: NewTurnRecord {
                        role,
                        model: "gpt-6.1-sol",
                        text,
                        reasoning_summary: None,
                        job_id: run_id,
                        round_index: 1,
                        step_label: Some("1R"),
                        is_steering: false,
                        events: &[],
                        latency_ms: Some(10),
                        created_at_ms: 1_700_000_000_011,
                    },
                }],
                1_700_000_000_011,
            )?,
            AttemptMutationOutcome::Applied(_)
        ));
    }

    let initial_attrs = vec![
        DiscussionTurnAttributionWire {
            turn_seq: 1,
            participant_id: "seat-1".to_owned(),
            step_id: Some(created.step_ids[0].0.clone()),
            phase_id: Some("epoch-1:phase_1_opening".to_owned()),
            baseline_id: None,
            legacy_triad: false,
            envelope_valid: true,
            prose_text: Some("정상 검증 본문".to_owned()),
            format_repaired: false,
        },
        DiscussionTurnAttributionWire {
            turn_seq: 2,
            participant_id: "seat-2".to_owned(),
            step_id: Some(created.step_ids[1].0.clone()),
            phase_id: Some("epoch-1:phase_1_opening".to_owned()),
            baseline_id: None,
            legacy_triad: true,
            envelope_valid: false,
            prose_text: Some("보존된 레거시 산문".to_owned()),
            format_repaired: false,
        },
        DiscussionTurnAttributionWire {
            turn_seq: 3,
            participant_id: "moderator".to_owned(),
            step_id: Some(created.step_ids[2].0.clone()),
            phase_id: Some("epoch-1:phase_2_issue_structuring".to_owned()),
            baseline_id: None,
            legacy_triad: false,
            envelope_valid: true,
            prose_text: None,
            format_repaired: false,
        },
    ];
    let seeded = store.set_initial_multi_party_state(
        "v8-parent",
        &MultiPartyStatePatch {
            turn_attributions: Some(initial_attrs),
            prompt_bundle: Some(valid_bundle.clone()),
            ..MultiPartyStatePatch::default()
        },
        1_700_000_000_020,
    )?;
    assert_eq!(
        seeded.response.turn_attributions[0].prose_text.as_deref(),
        Some("정상 검증 본문")
    );
    assert_eq!(
        seeded.response.turn_attributions[1].prose_text.as_deref(),
        Some("보존된 레거시 산문")
    );
    let seq3_prose = seeded.response.turn_attributions[2]
        .prose_text
        .as_deref()
        .ok_or("expected rehydrated seq 3 prose")?;
    assert_eq!(seq3_prose, "깨진 꼬리말 앞 본문");
    assert!(!seq3_prose.contains("heterarchy-discussion-json"));
    assert!(!seq3_prose.contains("leakedSecret"));

    // Subsequent multi-party patch + pause must NOT erase `!envelope_valid` prose_text.
    let paused = store
        .record_participant_failures_and_pause(
            &fence,
            &[DiscussionParticipantFailureWire {
                participant_id: "seat-2".to_owned(),
                step_id: created.step_ids[1].0.clone(),
                phase_id: Some("epoch-1:phase_1_opening".to_owned()),
                required: true,
                reason_code: "envelope_parse_failed".to_owned(),
                message: "invalid envelope".to_owned(),
                retryable: true,
                quota_exhausted: false,
                failed_at_ms: 1_700_000_000_025,
            }],
            "review_required",
            "paused for test",
            None,
            Some(&MultiPartyStatePatch {
                turn_attributions: Some(seeded.response.turn_attributions.clone()),
                ..MultiPartyStatePatch::default()
            }),
            1_700_000_000_025,
        )?
        .ok_or("expected paused parent record")?;
    assert_eq!(
        paused.response.turn_attributions[1].prose_text.as_deref(),
        Some("보존된 레거시 산문")
    );

    // Forking the session reuses the bundle (dedup hit) and preserves `!envelope_valid` prose_text.
    let forked = store.create_fork_session(&ForkSessionRecord {
        session_id: "v8-child",
        request_id: "req-v8-child",
        title: "v8 포크 브랜치",
        goal: "v8 정합성 테스트",
        preset_id: &harness.active_preset_id,
        harness_version: &harness.version,
        status: DiscussionStatus::Partial,
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &models,
        attached_skills: &[],
        skill_instructions: &[],
        personas: &DiscussionAppliedPersonasWire::default(),
        parent_session_id: "v8-parent",
        forked_from_turn_seq: 3,
        branch_label: "fork-branch",
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 3,
        round1_mode: None,
        steps: &paused.response.steps,
        copied_turns: &paused.response.turns,
        compactions: &[],
        now_ms: 1_700_000_000_030,
    })?;
    assert_eq!(
        forked.response.turn_attributions[1].prose_text.as_deref(),
        Some("보존된 레거시 산문")
    );

    // Orphan bundle GC: deleting parent keeps shared bundle alive for child; deleting child removes it.
    assert!(store.delete_session("v8-parent")?);
    {
        let pg = DiscussionStore::test_db_for_data_root(dir.path())?;
        let count_after_first_delete: i64 = pg.query_row(
            "SELECT COUNT(*) FROM discussion_prompt_bundles WHERE bundle_sha256 = ?1",
            crate::discussion_pg_params![&valid_bundle.bundle_sha256],
            |row| row.get(0),
        )?;
        assert_eq!(count_after_first_delete, 1);
    }
    assert!(
        store
            .get_session("v8-child")?
            .and_then(|rec| rec.frozen_prompt_bundle().cloned())
            .is_some()
    );

    assert!(store.delete_session("v8-child")?);
    {
        let pg = DiscussionStore::test_db_for_data_root(dir.path())?;
        let count_after_last_delete: i64 = pg.query_row(
            "SELECT COUNT(*) FROM discussion_prompt_bundles WHERE bundle_sha256 = ?1",
            crate::discussion_pg_params![&valid_bundle.bundle_sha256],
            |row| row.get(0),
        )?;
        assert_eq!(count_after_last_delete, 0);
    }
    Ok(())
}

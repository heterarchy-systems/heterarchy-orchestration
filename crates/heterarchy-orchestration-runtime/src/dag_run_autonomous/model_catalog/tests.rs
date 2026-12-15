use std::collections::BTreeSet;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

use heterarchy_orchestration_operations::DagRunRoleKind;
use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;
use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine, ExecutionPreference};
use uuid::Uuid;

use crate::execution_supervisor::{
    CliRunRequest, RunnerApprovalMode, RunnerEnvContext, RunnerProvider,
    prepare_wire_run_request_in,
};
use crate::{AgentProfileCreateCommand, OrchestrationRuntime};

use super::*;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TempDir(PathBuf);

impl TempDir {
    fn create(label: &str) -> TestResult<Self> {
        let path = std::env::temp_dir().join(format!("{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fixture_with_extra_model(version: &str) -> String {
    let mut toml = BUNDLED_MODEL_CATALOG_TOML
        .replace(
            &format!("catalog_version = \"{version}\""),
            "catalog_version = \"test-reload\"",
        )
        .replace(
            "  \"claude-haiku-5-5\",\n]",
            "  \"claude-haiku-5-5\",\n  \"gemini-5-xenon\",\n]",
        );
    toml.push_str(
        r#"

[effects.deep]
title = "Deep"
runner_effort = "xhigh"

[[models]]
id = "gemini-5-xenon"
provider = "agy"
display_name = "Gemini 5 Xenon"
supports_fast_mode = false
strength_label = "차세대 심층 감사"
effects = ["high", "deep"]
default_effect = "deep"

[models.role_affinity]
coordinator = 92
leader_candidate = 94
worker = 88
verifier = 100

[models.recommended_effects]
coordinator = "high"
leader_candidate = "deep"
worker = "high"
verifier = "deep"
"#,
    );
    toml
}

#[test]
fn bundled_models_toml_parses_and_derives_multi_effect_bases() -> TestResult {
    let catalog = parse_and_validate_model_catalog(BUNDLED_MODEL_CATALOG_TOML)?;
    assert_eq!(catalog.schema_version, MODEL_CATALOG_SCHEMA_VERSION);
    assert_eq!(catalog.catalog_version, "2026.12.3");
    for model in &catalog.models {
        assert_eq!(
            model.effects.iter().any(|effect| effect == "max"),
            model.provider == CliEngine::Claude,
            "{} exposes the wrong Max policy",
            model.id
        );
    }
    assert_eq!(catalog.default_model_id, "gpt-6.2-astra");
    assert_eq!(
        catalog.default_discussion_assistant_model_id,
        "gpt-6.1-terra"
    );
    assert_eq!(catalog.discussion_assistant_model_ids.len(), 6);
    assert_eq!(catalog.effect_titles.len(), 9);
    assert_eq!(catalog.effect_runner_efforts.len(), 9);
    assert_eq!(catalog.models.len(), 17);
    assert_eq!(catalog.canonical_multi_effect_base_ids.len(), 10);
    assert!(
        catalog
            .canonical_multi_effect_base_ids
            .contains("agy/claude-opus-5-5")
    );
    assert!(
        catalog
            .canonical_multi_effect_base_ids
            .contains("gemini-4-neon")
    );
    assert!(
        catalog
            .canonical_multi_effect_base_ids
            .contains("claude-fable-5-2")
    );
    assert!(
        !catalog
            .canonical_multi_effect_base_ids
            .contains("gpt-6.2-sol")
    );
    Ok(())
}

#[test]
fn startup_from_source_fails_closed_without_bundled_fallback() -> TestResult {
    let dir = TempDir::create("model-catalog-fail-closed")?;

    let missing_path = dir.path().join("missing-models.toml");
    assert!(matches!(
        ModelCatalogStore::from_source(CatalogSource::EnvPath(missing_path)),
        Err(ModelCatalogError::Io { .. })
    ));

    let bad_syntax_path = dir.path().join("bad-syntax.toml");
    fs::write(
        &bad_syntax_path,
        "schema_version = [broken\nSECRET_LEAK_TOKEN = \"abc\"\n",
    )?;
    let Err(syntax_err) = ModelCatalogStore::from_source(CatalogSource::EnvPath(bad_syntax_path))
    else {
        return Err("expected fail-closed syntax error".into());
    };
    assert!(matches!(syntax_err, ModelCatalogError::InvalidToml { .. }));
    assert!(!syntax_err.to_string().contains("SECRET_LEAK_TOKEN"));

    let bad_schema_path = dir.path().join("bad-schema.toml");
    let invalid_cases = [
        BUNDLED_MODEL_CATALOG_TOML.replace("schema_version = 1", "schema_version = 2"),
        format!("{BUNDLED_MODEL_CATALOG_TOML}\nunexpected_top_field = true\n"),
        BUNDLED_MODEL_CATALOG_TOML.replace("id = \"gpt-6-luna\"", "id = \"gpt-5.6-sol\""),
        BUNDLED_MODEL_CATALOG_TOML.replace("verifier = 100", "verifier = 101"),
        BUNDLED_MODEL_CATALOG_TOML
            .replace("default_effect = \"xhigh\"", "default_effect = \"ghost\""),
        format!(
            "{BUNDLED_MODEL_CATALOG_TOML}\n[effects.bad_effort]\ntitle = \"Bad\"\nrunner_effort = \"turbo\"\n"
        ),
        BUNDLED_MODEL_CATALOG_TOML
            .replace("id = \"gemini-4-argon\"", "id = \"gemini-4-neon-high\""),
        BUNDLED_MODEL_CATALOG_TOML.replace(
            "default_model_id = \"gpt-6.2-astra\"",
            "default_model_id = \"nonexistent-model\"",
        ),
        BUNDLED_MODEL_CATALOG_TOML.replace(
            "default_discussion_assistant_model_id = \"gpt-6.1-terra\"",
            "default_discussion_assistant_model_id = \"gpt-6.2-sol\"",
        ),
        BUNDLED_MODEL_CATALOG_TOML.replace("id = \"gpt-6-luna\"", "id = \"-flag-model\""),
        BUNDLED_MODEL_CATALOG_TOML
            .replace("id = \"agy/claude-opus-5-5\"", "id = \"agy/--danger-flag\""),
        BUNDLED_MODEL_CATALOG_TOML
            .replace("id = \"claude-opus-5-5\"", "id = \"claude/-danger-flag\""),
        BUNDLED_MODEL_CATALOG_TOML.replace("id = \"agy/claude-opus-5-5\"", "id = \"agy/\""),
    ];
    for (idx, broken_toml) in invalid_cases.into_iter().enumerate() {
        fs::write(&bad_schema_path, broken_toml)?;
        let res =
            ModelCatalogStore::from_source(CatalogSource::DiscoveredPath(bad_schema_path.clone()));
        assert!(
            res.is_err(),
            "invalid schema case {idx} must fail closed instead of falling back to bundled"
        );
    }
    Ok(())
}

#[test]
fn hot_reload_keeps_lkg_on_invalid_edit_and_activates_new_model_with_custom_effect() -> TestResult {
    let dir = TempDir::create("model-catalog-hot-reload")?;
    let path = dir.path().join("models.toml");
    fs::write(&path, BUNDLED_MODEL_CATALOG_TOML)?;

    let store = ModelCatalogStore::from_source(CatalogSource::EnvPath(path.clone()))?;
    let initial = store.active();

    // 1. Corrupt file on disk -> refresh fails, redacts raw contents/paths, preserves LKG.
    let broken_body = "schema_version = 1\nnot_a_field = \"RAW_SECRET_PAYLOAD_999\"\n";
    fs::write(&path, broken_body)?;
    let Err(failure) = store.refresh_blocking() else {
        return Err("expected reload failure for invalid TOML".into());
    };
    assert_eq!(failure.lkg_catalog_version, initial.catalog_version);
    let http_msg = failure.redacted_http_message();
    assert!(http_msg.len() <= MAX_MODEL_CATALOG_HTTP_ERROR_BYTES);
    assert!(http_msg.contains(&initial.catalog_version));
    assert!(!http_msg.contains("RAW_SECRET_PAYLOAD_999"));
    assert!(!http_msg.contains(&path.display().to_string()));
    assert_eq!(store.active().models.len(), initial.models.len());

    // Repeating refresh on unchanged broken FileKey returns cached error without altering LKG.
    assert!(store.refresh_blocking().is_err());
    assert_eq!(store.active().models.len(), initial.models.len());

    // 2. Replace with valid expanded TOML + custom `[effects.deep] -> runner_effort = "xhigh"`.
    let updated_toml = fixture_with_extra_model(&initial.catalog_version);
    fs::write(&path, updated_toml)?;
    let reloaded = store
        .refresh_blocking()
        .map_err(|err| format!("expected reload recovery: {}", err.redacted_http_message()))?;
    assert_eq!(reloaded.catalog_version, "test-reload");
    assert_eq!(reloaded.models.len(), initial.models.len() + 1);
    assert_eq!(store.active().catalog_version, "test-reload");
    assert_eq!(reloaded.resolve_runner_effort("deep"), "xhigh");
    assert_eq!(reloaded.resolve_runner_effort("DEEP"), "xhigh");

    // 3. Specialist recruitment selects the new model for Verifier (top cross-provider score)
    //    with its recommended catalog effect `"deep"`.
    let available = BTreeSet::from([CliEngine::Codex, CliEngine::Agy, CliEngine::Claude]);
    let used_models = BTreeSet::from(["gpt-6.2-astra".to_owned()]);
    let used_providers = BTreeSet::from([CliEngine::Codex]);
    let picked = pick_best_allowed_model_for_role_in(
        &reloaded,
        &PickBestAllowedModelParams {
            role: RecruitedMemberRole::Verifier,
            role_ordinal: 1,
            used_model_ids: &used_models,
            used_providers: &used_providers,
            excluded_models: &[],
            available_providers: &available,
            coordinator_model_id: "gpt-6.2-astra",
            coordinator_provider: CliEngine::Codex,
            coordinator_effect: "high",
        },
    );
    assert_eq!(picked.provider, CliEngine::Agy);
    assert_eq!(picked.model_id, "gemini-5-xenon");
    assert_eq!(picked.effect, "deep");

    // 4. Runner wire preparation translates custom `"deep"` -> `"xhigh"` while keeping `"deep"` on
    //    the caller's request / persisted receipt.
    let run_req = CliRunRequest {
        run_id: "run-custom-effect".to_owned(),
        provider: RunnerProvider::Agy,
        binary_override: None,
        model_id: picked.model_id,
        effect: picked.effect,
        workspace_path: None,
        approval_mode: RunnerApprovalMode::ReadOnly,
        enable_web_search: false,
        prompt: "Verify custom catalog effect translation".to_owned(),
        image_paths: Vec::new(),
        timeout_ms: Some(30_000),
        env_context: RunnerEnvContext::default(),
    };
    let wire_req = prepare_wire_run_request_in(&reloaded, &run_req)?;
    assert_eq!(wire_req.effect, "xhigh");
    assert_eq!(run_req.effect, "deep");
    Ok(())
}

#[cfg(unix)]
#[test]
fn rejects_symlink_and_fifo_catalog_paths_without_blocking_and_preserves_lkg() -> TestResult {
    use std::os::unix::fs::symlink;
    use std::process::Command;

    let dir = TempDir::create("model-catalog-special-files")?;
    let real_path = dir.path().join("real-models.toml");
    fs::write(&real_path, BUNDLED_MODEL_CATALOG_TOML)?;

    let link_path = dir.path().join("symlink-models.toml");
    symlink(&real_path, &link_path)?;
    assert!(matches!(
        ModelCatalogStore::from_source(CatalogSource::EnvPath(link_path.clone())),
        Err(ModelCatalogError::Io { .. })
    ));

    let fifo_path = dir.path().join("fifo-models.toml");
    let mkfifo_status = Command::new("mkfifo").arg(&fifo_path).status()?;
    assert!(mkfifo_status.success(), "mkfifo failed in temp dir");
    assert!(matches!(
        ModelCatalogStore::from_source(CatalogSource::EnvPath(fifo_path.clone())),
        Err(ModelCatalogError::Io { .. })
    ));

    let active_path = dir.path().join("models.toml");
    fs::write(&active_path, BUNDLED_MODEL_CATALOG_TOML)?;
    let store = ModelCatalogStore::from_source(CatalogSource::EnvPath(active_path.clone()))?;
    let initial = store.active();

    // Swap active file to symlink -> refresh rejects and preserves LKG.
    fs::remove_file(&active_path)?;
    symlink(&real_path, &active_path)?;
    assert!(store.refresh_blocking().is_err());
    assert_eq!(store.active().catalog_version, initial.catalog_version);

    // Swap active file to FIFO -> refresh rejects immediately without blocking and preserves LKG.
    fs::remove_file(&active_path)?;
    let swap_fifo = Command::new("mkfifo").arg(&active_path).status()?;
    assert!(swap_fifo.success(), "mkfifo swap failed in temp dir");
    assert!(store.refresh_blocking().is_err());
    assert_eq!(store.active().catalog_version, initial.catalog_version);
    Ok(())
}

#[test]
fn six_role_affinities_task_lanes_and_fallback_chain_validation_contracts() -> TestResult {
    let catalog = parse_and_validate_model_catalog(BUNDLED_MODEL_CATALOG_TOML)?;
    assert_eq!(catalog.default_switch_cooldown_seconds, 120);
    assert_eq!(catalog.max_switch_cooldown_seconds, 900);
    assert_eq!(catalog.max_auto_switches_per_turn, 3);

    // Every bundled model exposes 6-role affinities/effects and valid acyclic fallback targets.
    for model in &catalog.models {
        for role in [
            ModelAffinityRole::Coordinator,
            ModelAffinityRole::LeaderCandidate,
            ModelAffinityRole::Worker,
            ModelAffinityRole::Verifier,
            ModelAffinityRole::Researcher,
            ModelAffinityRole::Reviewer,
            ModelAffinityRole::Synthesizer,
        ] {
            assert!(model.role_affinity.score(role) <= 100);
            let rec = model.recommended_effects.for_role(role);
            assert!(
                model.effects.iter().any(|effect| effect == rec),
                "{} recommended effect {rec} for {role:?} missing from effects",
                model.id
            );
        }
        for fallback in &model.fallback_chain {
            assert!(
                catalog
                    .models
                    .iter()
                    .any(|candidate| candidate.id == *fallback),
                "{} references unknown fallback {fallback}",
                model.id
            );
        }
    }

    // All 5 canonical task lanes resolve cleanly and obey governance exclusion + provider failover.
    let all_providers = BTreeSet::from([CliEngine::Codex, CliEngine::Agy, CliEngine::Claude]);
    for lane in [
        TaskLaneKind::DeepArchitecture,
        TaskLaneKind::VisualUi,
        TaskLaneKind::QuickFix,
        TaskLaneKind::SecurityAudit,
        TaskLaneKind::ResearchSynthesis,
    ] {
        assert!(
            catalog.lanes.contains_key(lane.as_str()),
            "bundled catalog missing lane {lane:?}"
        );
        let empty_excluded: &[&str] = &[];
        let picked = resolve_task_lane_model_in(
            &catalog,
            lane,
            ModelAffinityRole::Worker,
            empty_excluded,
            &all_providers,
        )
        .ok_or_else(|| format!("lane {lane:?} failed to resolve worker model"))?;
        assert!(all_providers.contains(&picked.provider));

        // Excluding the primary resolved model forces failover to another non-excluded model.
        let excluded = vec![picked.model_id.clone()];
        let fallback_pick = resolve_task_lane_model_in(
            &catalog,
            lane,
            ModelAffinityRole::Worker,
            &excluded,
            &all_providers,
        )
        .ok_or_else(|| format!("lane {lane:?} failed to fail over when primary excluded"))?;
        assert_ne!(fallback_pick.model_id, picked.model_id);
    }

    // Minimal TOML fixtures omitting researcher/reviewer/synthesizer derive deterministic defaults.
    let minimal =
        parse_and_validate_model_catalog(&fixture_with_extra_model(&catalog.catalog_version))?;
    let extra = minimal
        .models
        .iter()
        .find(|model| model.id == "gemini-5-xenon")
        .ok_or("extra model missing")?;
    assert_eq!(extra.role_affinity.researcher, 92_u8.midpoint(100));
    assert_eq!(extra.role_affinity.reviewer, 100);
    assert_eq!(extra.role_affinity.synthesizer, 92);
    assert_eq!(extra.recommended_effects.researcher, "high");
    assert_eq!(extra.recommended_effects.reviewer, "deep");
    assert_eq!(extra.recommended_effects.synthesizer, "high");
    Ok(())
}

#[test]
fn fallback_chain_validation_rejects_unknown_models_self_loops_and_cycles() {
    // S1 fail-closed validation rejects unknown fallback models, self-loops, 2-cycles, and 3-cycles.
    let unknown_fallback = BUNDLED_MODEL_CATALOG_TOML.replacen(
        "fallback_chain = [",
        "fallback_chain = [\"nonexistent-fallback\", ",
        1,
    );
    assert!(
        parse_and_validate_model_catalog(&unknown_fallback).is_err(),
        "unknown model in fallback_chain must fail closed"
    );

    let self_loop = BUNDLED_MODEL_CATALOG_TOML.replacen(
        "fallback_chain = [",
        "fallback_chain = [\"gpt-6.2-sol\", ",
        1,
    );
    assert!(
        parse_and_validate_model_catalog(&self_loop).is_err(),
        "self-referential fallback_chain must fail closed"
    );

    let two_cycle_toml = r#"
schema_version = 1
catalog_version = "cycle-test"
default_model_id = "model-a"
default_discussion_assistant_model_id = "model-a"
discussion_assistant_model_ids = ["model-a"]

[discussion_seat_defaults]
a = "model-a"
moderator = "model-a"
b = "model-b"

[effects.high]
title = "High"
runner_effort = "high"

[[models]]
id = "model-a"
provider = "codex"
display_name = "Model A"
supports_fast_mode = false
strength_label = "A"
effects = ["high"]
default_effect = "high"
fallback_chain = ["model-b"]

[models.role_affinity]
coordinator = 90
leader_candidate = 90
worker = 90
verifier = 90

[models.recommended_effects]
coordinator = "high"
leader_candidate = "high"
worker = "high"
verifier = "high"

[[models]]
id = "model-b"
provider = "agy"
display_name = "Model B"
supports_fast_mode = false
strength_label = "B"
effects = ["high"]
default_effect = "high"
fallback_chain = ["model-a"]

[models.role_affinity]
coordinator = 85
leader_candidate = 85
worker = 85
verifier = 85

[models.recommended_effects]
coordinator = "high"
leader_candidate = "high"
worker = "high"
verifier = "high"
"#;
    assert!(
        parse_and_validate_model_catalog(two_cycle_toml).is_err(),
        "2-node fallback_chain cycle must fail closed"
    );

    let three_cycle_toml = format!(
        "{}\n[[models]]\nid = \"model-c\"\nprovider = \"claude\"\ndisplay_name = \"Model C\"\nsupports_fast_mode = false\nstrength_label = \"C\"\neffects = [\"high\"]\ndefault_effect = \"high\"\nfallback_chain = [\"model-a\"]\n\n[models.role_affinity]\ncoordinator = 80\nleader_candidate = 80\nworker = 80\nverifier = 80\n\n[models.recommended_effects]\ncoordinator = \"high\"\nleader_candidate = \"high\"\nworker = \"high\"\nverifier = \"high\"\n",
        two_cycle_toml.replace(
            "fallback_chain = [\"model-a\"]",
            "fallback_chain = [\"model-c\"]"
        )
    );
    assert!(
        parse_and_validate_model_catalog(&three_cycle_toml).is_err(),
        "3-node fallback_chain cycle must fail closed"
    );
}

fn seed_active_profile(
    runtime: &OrchestrationRuntime,
    stable_name: &str,
    provider: CliEngine,
    model_id: &str,
    effect: &str,
    persona_skill_id: Option<&str>,
    created_at_ms: i64,
) -> TestResult<AgentProfileId> {
    let pref = ExecutionPreference::new(
        provider,
        model_id.to_owned(),
        Some(effect.to_owned()),
        Vec::new(),
        None,
    )?;
    let summary = runtime.create_agent_profile_with_execution_preference(
        AgentProfileCreateCommand {
            request_id: Uuid::now_v7(),
            stable_name: stable_name.to_owned(),
            display_name: stable_name.to_owned(),
            preferred_model: Some(model_id.to_owned()),
            preferred_reasoning: Some(effect.to_owned()),
            persona_skill_id: persona_skill_id.map(str::to_owned),
            base_capabilities: Vec::new(),
            created_at_ms,
        },
        Some(pref),
    )?;
    Ok(AgentProfileId::from_uuid(summary.profile.profile_id)?)
}

fn open_profile_test_runtime(
    label: &str,
) -> TestResult<(TempDir, TestPostgresSchema, OrchestrationRuntime)> {
    let base = fs::canonicalize(std::env::temp_dir())?;
    let root = base.join(format!("{label}-{}", Uuid::now_v7()));
    fs::create_dir_all(&root)?;
    let pg_schema = TestPostgresSchema::create()?;
    let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?;
    Ok((TempDir(root), pg_schema, runtime))
}

fn slot_spec(
    role_kind: DagRunRoleKind,
    provider: CliEngine,
    model_id: &str,
    effect: &str,
    persona_skill_id: Option<&str>,
) -> DagRunProfileSlotSpec {
    DagRunProfileSlotSpec {
        member_id: Uuid::now_v7(),
        role_kind,
        provider,
        model_id: model_id.to_owned(),
        effect: effect.to_owned(),
        persona_skill_id: persona_skill_id.map(str::to_owned),
    }
}

struct SeededPersonaProfiles {
    generic_agy: AgentProfileId,
    alpha_agy: AgentProfileId,
    beta_agy: AgentProfileId,
    gamma_other_model_agy: AgentProfileId,
    delta_codex: AgentProfileId,
    fallback_agy: AgentProfileId,
}

fn seed_persona_binding_fixture(
    runtime: &OrchestrationRuntime,
) -> TestResult<SeededPersonaProfiles> {
    // Seed generic profile BEFORE specialist profiles so newest-first listing puts specialists ahead.
    Ok(SeededPersonaProfiles {
        generic_agy: seed_active_profile(
            runtime,
            "generic-agy-hydrogen",
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            None,
            1_000,
        )?,
        alpha_agy: seed_active_profile(
            runtime,
            "specialist-alpha",
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("persona-alpha"),
            1_001,
        )?,
        beta_agy: seed_active_profile(
            runtime,
            "specialist-beta",
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("persona-beta"),
            1_002,
        )?,
        gamma_other_model_agy: seed_active_profile(
            runtime,
            "specialist-gamma",
            CliEngine::Agy,
            "gemini-4-argon",
            "high",
            Some("persona-gamma"),
            1_003,
        )?,
        delta_codex: seed_active_profile(
            runtime,
            "specialist-delta-codex",
            CliEngine::Codex,
            "gpt-6.2-astra",
            "high",
            Some("persona-delta"),
            1_004,
        )?,
        fallback_agy: seed_active_profile(
            runtime,
            "specialist-fallback",
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("persona-fallback"),
            1_005,
        )?,
    })
}

#[test]
fn resolve_or_create_dag_run_profiles_binds_distinct_personas_on_shared_model() -> TestResult {
    let (_dir, _pg, runtime) = open_profile_test_runtime("model-catalog-persona-bind")?;
    let seeded = seed_persona_binding_fixture(&runtime)?;
    let slots = [
        slot_spec(
            DagRunRoleKind::Coordinator,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("  persona-alpha  "),
        ),
        slot_spec(
            DagRunRoleKind::Worker,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("persona-beta"),
        ),
        slot_spec(
            DagRunRoleKind::Worker,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("persona-beta"),
        ),
        slot_spec(
            DagRunRoleKind::Researcher,
            CliEngine::Agy,
            "gemini-4-neon",
            "high",
            Some("persona-gamma"),
        ),
        slot_spec(
            DagRunRoleKind::Worker,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("persona-delta"),
        ),
        slot_spec(
            DagRunRoleKind::Worker,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            None,
        ),
    ];

    let resolved = resolve_or_create_dag_run_profiles(&runtime, &slots, &BTreeSet::new(), 2_000)?;
    let get = |idx: usize| -> TestResult<&ResolvedDagRunProfile> {
        resolved
            .get(&slots[idx].member_id)
            .ok_or_else(|| format!("missing slot {idx}").into())
    };

    // Distinct personas on identical (provider, model_id, effect) bind to their own profiles.
    assert_eq!(
        (get(0)?.profile_id, get(0)?.created),
        (seeded.alpha_agy, false)
    );
    assert_eq!(
        (get(1)?.profile_id, get(1)?.created),
        (seeded.beta_agy, false)
    );
    assert_eq!(
        (get(2)?.profile_id, get(2)?.created),
        (seeded.beta_agy, false)
    );
    assert_ne!(get(0)?.profile_id, get(1)?.profile_id);

    // Same-provider persona fallback binds specialist profile while preserving requested model/effect.
    let gamma = get(3)?;
    assert_eq!(
        (gamma.profile_id, gamma.created),
        (seeded.gamma_other_model_agy, false)
    );
    assert_eq!(
        (gamma.model_id.as_str(), gamma.effect.as_str()),
        ("gemini-4-neon", "high")
    );

    // Different provider with matching persona must not cross-bind; auto-created profile persists persona.
    let delta = get(4)?;
    assert!(delta.created);
    assert_ne!(delta.profile_id, seeded.delta_codex);
    let stored_delta = runtime
        .agent_profile(delta.profile_id.into_uuid())?
        .ok_or("missing auto-created delta profile")?;
    assert_eq!(
        stored_delta.persona_skill_id.as_deref(),
        Some("persona-delta")
    );
    assert_eq!(
        stored_delta
            .execution_preference
            .as_ref()
            .map(|pref| pref.cli_engine),
        Some("agy")
    );

    // Generic slot (persona = None) prefers persona-less profile over newer specialist profiles.
    assert_eq!(
        (get(5)?.profile_id, get(5)?.created),
        (seeded.generic_agy, false)
    );
    Ok(())
}

#[test]
fn resolve_or_create_dag_run_profiles_preserves_verifier_non_collision_with_personas() -> TestResult
{
    let (_dir, _pg, runtime) = open_profile_test_runtime("model-catalog-verifier-iso")?;
    let seeded = seed_persona_binding_fixture(&runtime)?;
    let slots = [
        // Author then verifier with the same persona: verifier must not collide.
        slot_spec(
            DagRunRoleKind::Worker,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("persona-alpha"),
        ),
        slot_spec(
            DagRunRoleKind::Verifier,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("persona-alpha"),
        ),
        // Verifier then author with the same persona: author must not collide with verifier.
        slot_spec(
            DagRunRoleKind::Verifier,
            CliEngine::Agy,
            "gemini-4-argon",
            "high",
            Some("persona-gamma"),
        ),
        slot_spec(
            DagRunRoleKind::Worker,
            CliEngine::Agy,
            "gemini-4-argon",
            "high",
            Some("persona-gamma"),
        ),
        // Verifier requesting a prebound specialist profile must not collide.
        slot_spec(
            DagRunRoleKind::Verifier,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            Some("persona-beta"),
        ),
        // Generic verifier with prebound generic profile falls back to an unused active match.
        slot_spec(
            DagRunRoleKind::Verifier,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "extra",
            None,
        ),
    ];

    let prebound_used = BTreeSet::from([seeded.generic_agy, seeded.beta_agy]);
    let resolved = resolve_or_create_dag_run_profiles(&runtime, &slots, &prebound_used, 2_000)?;
    let get = |idx: usize| -> TestResult<&ResolvedDagRunProfile> {
        resolved
            .get(&slots[idx].member_id)
            .ok_or_else(|| format!("missing slot {idx}").into())
    };

    assert_eq!(
        (get(0)?.profile_id, get(0)?.created),
        (seeded.alpha_agy, false)
    );
    assert!(get(1)?.created);
    assert_ne!(get(1)?.profile_id, seeded.alpha_agy);
    let stored_verifier = runtime
        .agent_profile(get(1)?.profile_id.into_uuid())?
        .ok_or("missing verifier profile")?;
    assert_eq!(
        stored_verifier.persona_skill_id.as_deref(),
        Some("persona-alpha")
    );

    assert_eq!(
        (get(2)?.profile_id, get(2)?.created),
        (seeded.gamma_other_model_agy, false)
    );
    assert!(get(3)?.created);
    assert_ne!(get(3)?.profile_id, seeded.gamma_other_model_agy);
    assert!(get(4)?.created);
    assert_ne!(get(4)?.profile_id, seeded.beta_agy);
    assert_eq!(
        (get(5)?.profile_id, get(5)?.created),
        (seeded.fallback_agy, false)
    );
    Ok(())
}

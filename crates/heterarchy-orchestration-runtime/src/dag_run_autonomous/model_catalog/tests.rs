use std::collections::BTreeSet;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

use heterarchy_orchestration_sessions::CliEngine;
use uuid::Uuid;

use crate::execution_supervisor::{
    CliRunRequest, RunnerApprovalMode, RunnerEnvContext, RunnerProvider,
    prepare_wire_run_request_in,
};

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
    assert_eq!(catalog.catalog_version, "2026.12.2");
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

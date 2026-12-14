use std::collections::{BTreeMap, HashSet};
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::http::StatusCode;
use forge_domain::{AuthenticatedPrincipal, DirectTokenId, TimestampMillis};
use heterarchy_orchestration_auth::{
    McpTokenCatalog, McpTokenIssueRequest, McpTokenLabel, McpTokenService, McpTokenWorker,
};
use heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::{
    BUNDLED_MODEL_CATALOG_TOML, CatalogSource, ModelCatalogStore, SUPPORTED_RUNNER_EFFORTS,
};
use heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider;
use heterarchy_orchestration_runtime::{OrchestrationRuntime, access::OperatorPolicy};
use heterarchy_orchestration_sessions::is_retired_model_id;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::auth::BearerAuthorizer;
use crate::discussion::wire::{
    is_allowed_discussion_assistant_model, is_allowed_discussion_assistant_model_in,
};
use crate::discussion_harness::DiscussionTurnTimeouts;
use crate::{BackendState, RealtimeHub, router};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const BAKED_EFFORT_SUFFIXES: &[&str] = &["-low", "-medium", "-high", "-xhigh", "-max", "-extra"];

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

async fn http_get(
    addr: std::net::SocketAddr,
    path: &str,
    bearer: Option<&str>,
) -> TestResult<(StatusCode, String)> {
    let mut stream = TcpStream::connect(addr).await?;
    let auth_header = bearer
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\n{auth_header}Connection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or("malformed HTTP response")?;
    let status_line = head.lines().next().ok_or("missing status line")?;
    let code = status_line
        .split_whitespace()
        .nth(1)
        .ok_or("missing status code")?
        .parse::<u16>()?;
    Ok((StatusCode::from_u16(code)?, body.to_owned()))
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

fn assert_model_spec_invariants(
    model: &BenchmarkModelSpecWire,
    effect_titles: &BTreeMap<String, String>,
    effect_runner_efforts: &BTreeMap<String, String>,
) {
    assert!(!model.id.trim().is_empty());
    assert!(!model.display_name.trim().is_empty());
    assert!(!model.strength_label.trim().is_empty());
    assert!(
        !is_retired_model_id(&model.id),
        "active model catalog must never contain retired id {}",
        model.id
    );
    assert!(!model.effects.is_empty());
    let unique_effects: HashSet<&str> = model.effects.iter().map(String::as_str).collect();
    assert_eq!(unique_effects.len(), model.effects.len());
    assert!(unique_effects.contains(model.default_effect.as_str()));

    for effect in [
        model.recommended_effects.coordinator.as_str(),
        model.recommended_effects.leader_candidate.as_str(),
        model.recommended_effects.worker.as_str(),
        model.recommended_effects.verifier.as_str(),
        model.recommended_effects.researcher.as_str(),
        model.recommended_effects.reviewer.as_str(),
        model.recommended_effects.synthesizer.as_str(),
    ] {
        assert!(
            unique_effects.contains(effect),
            "recommended effect {effect} missing from {} effects",
            model.id
        );
    }
    for effect in &model.effects {
        assert!(
            effect_titles
                .get(effect)
                .is_some_and(|title| !title.trim().is_empty()),
            "missing effectTitles entry for {effect}"
        );
        assert!(
            effect_runner_efforts
                .get(effect)
                .is_some_and(|effort| SUPPORTED_RUNNER_EFFORTS.contains(&effort.as_str())),
            "missing or unsupported effectRunnerEfforts entry for {effect}"
        );
    }
    for score in [
        model.role_affinity.coordinator,
        model.role_affinity.leader_candidate,
        model.role_affinity.worker,
        model.role_affinity.verifier,
        model.role_affinity.researcher,
        model.role_affinity.reviewer,
        model.role_affinity.synthesizer,
    ] {
        assert!(score <= 100);
    }
    if matches!(
        model.provider,
        ModelCatalogProviderWire::Agy | ModelCatalogProviderWire::Claude
    ) && model.effects.len() > 1
    {
        let lower = model.id.to_ascii_lowercase();
        for suffix in BAKED_EFFORT_SUFFIXES {
            assert!(
                !lower.ends_with(suffix),
                "multi-effect {} model must not bake effort suffix {suffix}",
                model.id
            );
        }
    }
}

#[test]
fn canonical_model_catalog_satisfies_contract_invariants_and_rejects_unknown_fields() -> TestResult
{
    let catalog = ModelCatalogHttpResponse::canonical();
    assert_eq!(catalog.schema_version, 1);
    assert!(!catalog.catalog_version.trim().is_empty());
    assert!(!catalog.models.is_empty());
    assert_eq!(
        catalog.effect_titles.keys().collect::<Vec<_>>(),
        catalog.effect_runner_efforts.keys().collect::<Vec<_>>()
    );

    let mut by_id: BTreeMap<&str, &BenchmarkModelSpecWire> = BTreeMap::new();
    for model in &catalog.models {
        assert_model_spec_invariants(
            model,
            &catalog.effect_titles,
            &catalog.effect_runner_efforts,
        );
        assert!(
            by_id.insert(model.id.as_str(), model).is_none(),
            "duplicate model id {}",
            model.id
        );
    }

    assert!(by_id.contains_key(catalog.default_model_id.as_str()));
    assert!(by_id.contains_key(catalog.default_discussion_assistant_model_id.as_str()));
    assert!(
        catalog
            .discussion_assistant_model_ids
            .contains(&catalog.default_discussion_assistant_model_id)
    );
    assert!(by_id.contains_key(catalog.discussion_seat_defaults.a.as_str()));
    assert!(by_id.contains_key(catalog.discussion_seat_defaults.moderator.as_str()));
    assert!(by_id.contains_key(catalog.discussion_seat_defaults.b.as_str()));

    let mut seen_assistants = HashSet::new();
    for assistant_id in &catalog.discussion_assistant_model_ids {
        assert!(seen_assistants.insert(assistant_id.as_str()));
        let Some(spec) = by_id.get(assistant_id.as_str()) else {
            return Err(format!("discussion assistant model {assistant_id} missing").into());
        };
        let runner_provider = match spec.provider {
            ModelCatalogProviderWire::Codex => RunnerProvider::Codex,
            ModelCatalogProviderWire::Agy => RunnerProvider::Agy,
            ModelCatalogProviderWire::Claude => RunnerProvider::Claude,
        };
        assert!(is_allowed_discussion_assistant_model(
            runner_provider,
            assistant_id
        ));
    }
    assert_eq!(seen_assistants.len(), 6);

    let mut with_extra_field = serde_json::to_value(&catalog)?;
    if let Some(obj) = with_extra_field.as_object_mut() {
        obj.insert("unexpectedField".to_owned(), Value::Bool(true));
    }
    assert!(serde_json::from_value::<ModelCatalogHttpResponse>(with_extra_field).is_err());

    // All 5 task lanes and cooldown defaults are projected on the canonical catalog response.
    assert_eq!(catalog.default_switch_cooldown_seconds, 120);
    assert_eq!(catalog.max_switch_cooldown_seconds, 900);
    assert_eq!(catalog.max_auto_switches_per_turn, 3);
    for lane_id in [
        "deep_architecture",
        "visual_ui",
        "quick_fix",
        "security_audit",
        "research_synthesis",
    ] {
        assert!(
            catalog.lanes.contains_key(lane_id),
            "canonical HTTP catalog missing lane {lane_id}"
        );
    }

    // Legacy 4-role wire payload omitting RESEARCHER/REVIEWER/SYNTHESIZER, fallbackChain, and lanes
    // deserializes cleanly with backward-compatible defaults.
    let mut legacy = serde_json::to_value(&catalog)?;
    if let Some(root) = legacy.as_object_mut() {
        root.remove("lanes");
        root.remove("defaultSwitchCooldownSeconds");
        root.remove("maxSwitchCooldownSeconds");
        root.remove("maxAutoSwitchesPerTurn");
        if let Some(models) = root.get_mut("models").and_then(Value::as_array_mut) {
            for model in models {
                if let Some(obj) = model.as_object_mut() {
                    obj.remove("fallbackChain");
                    obj.remove("minSwitchCooldownSeconds");
                    for field in ["roleAffinity", "recommendedEffects"] {
                        if let Some(map) = obj.get_mut(field).and_then(Value::as_object_mut) {
                            map.remove("RESEARCHER");
                            map.remove("REVIEWER");
                            map.remove("SYNTHESIZER");
                        }
                    }
                }
            }
        }
    }
    let parsed_legacy: ModelCatalogHttpResponse = serde_json::from_value(legacy)?;
    assert_eq!(parsed_legacy.models.len(), catalog.models.len());
    assert!(parsed_legacy.lanes.is_empty());
    Ok(())
}

fn assert_initial_http_catalog_payload(
    ok_body: &str,
    expected: &ModelCatalogHttpResponse,
) -> TestResult {
    let parsed: Value = serde_json::from_str(ok_body)?;
    assert_eq!(parsed["schemaVersion"], 1);
    assert_eq!(parsed["catalogVersion"], expected.catalog_version);
    assert_eq!(parsed["defaultModelId"], "gpt-6.2-astra");
    assert_eq!(parsed["defaultDiscussionAssistantModelId"], "gpt-6.1-terra");
    assert_eq!(parsed["discussionSeatDefaults"]["a"], "gpt-6.2-sol");
    assert_eq!(
        parsed["discussionSeatDefaults"]["moderator"],
        "gpt-6.2-astra"
    );
    assert_eq!(parsed["discussionSeatDefaults"]["b"], "gpt-6.1-terra");
    assert_eq!(parsed["effectRunnerEfforts"]["xhigh"], "xhigh");
    assert_eq!(parsed["effectRunnerEfforts"]["extra"], "extra");
    assert_eq!(
        parsed["models"].as_array().map(Vec::len),
        Some(expected.models.len())
    );
    assert_eq!(parsed["models"][0]["id"], "gpt-6.2-sol");
    assert_eq!(parsed["models"][0]["provider"], "codex");
    assert_eq!(parsed["models"][0]["supportsFastMode"], true);
    assert_eq!(parsed["models"][0]["roleAffinity"]["COORDINATOR"], 82);
    assert_eq!(parsed["models"][0]["roleAffinity"]["LEADER_CANDIDATE"], 88);
    assert_eq!(parsed["models"][0]["roleAffinity"]["WORKER"], 76);
    assert_eq!(parsed["models"][0]["roleAffinity"]["VERIFIER"], 100);
    assert_eq!(
        parsed["models"][0]["recommendedEffects"]["LEADER_CANDIDATE"],
        "xhigh"
    );
    let wire: ModelCatalogHttpResponse = serde_json::from_str(ok_body)?;
    assert_eq!(&wire, expected);
    Ok(())
}

#[tokio::test]
async fn http_endpoint_requires_bearer_auth_serves_catalog_and_hot_reloads_with_503_lkg()
-> TestResult {
    let dir = TempDir::create("model-catalog-http")?;
    let catalog_path = dir.path().join("models.toml");
    fs::write(&catalog_path, BUNDLED_MODEL_CATALOG_TOML)?;
    let store = Arc::new(ModelCatalogStore::from_source(CatalogSource::EnvPath(
        catalog_path.clone(),
    ))?);

    let pg_schema = heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
    let database_url =
        heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
    let catalog = McpTokenCatalog::open(&database_url)?;
    let (tokens, _worker) = McpTokenWorker::start(McpTokenService::new([0x43; 32], catalog))?;
    let issued = tokens.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("model-catalog-reader".to_owned())?,
        TimestampMillis::new(1)?,
    ))?;
    let principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
        issued.metadata().id().into_uuid(),
    ));
    let runtime = OrchestrationRuntime::open(dir.path(), pg_schema.database_url())?
        .with_operator_policy(OperatorPolicy::new(vec![principal])?);
    let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()))
        .with_model_catalog_store(Arc::clone(&store));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let app = router(state.clone(), BearerAuthorizer::new(tokens));
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
    });

    let (unauth_status, _) = http_get(addr, "/v1/model-catalog", None).await?;
    assert_eq!(unauth_status, StatusCode::UNAUTHORIZED);

    let token = issued.reveal().as_str();
    let (ok_status, ok_body) = http_get(addr, "/v1/model-catalog", Some(token)).await?;
    assert_eq!(ok_status, StatusCode::OK);
    let initial = store.active();
    assert_initial_http_catalog_payload(
        &ok_body,
        &ModelCatalogHttpResponse::from_catalog(&initial),
    )?;

    // Corrupt models.toml on disk -> GET returns 503 MODEL_CATALOG_UNAVAILABLE while store keeps LKG.
    fs::write(
        &catalog_path,
        "schema_version = 1\ninvalid_field = \"DO_NOT_LEAK_TOKEN\"\n",
    )?;
    let (err_status, err_body) = http_get(addr, "/v1/model-catalog", Some(token)).await?;
    assert_eq!(err_status, StatusCode::SERVICE_UNAVAILABLE);
    let err_json: Value = serde_json::from_str(&err_body)?;
    assert_eq!(err_json["code"], "MODEL_CATALOG_UNAVAILABLE");
    assert_eq!(err_json["retryable"], true);
    let err_message = err_json["message"].as_str().unwrap_or_default();
    assert!(err_message.contains(&initial.catalog_version));
    assert!(!err_message.contains("DO_NOT_LEAK_TOKEN"));
    assert!(!err_message.contains(&catalog_path.display().to_string()));
    assert_eq!(store.active().models.len(), initial.models.len());

    // Repair the catalog with one more model and a custom effect mapped to xhigh.
    fs::write(
        &catalog_path,
        fixture_with_extra_model(&initial.catalog_version),
    )?;
    let (reloaded_status, reloaded_body) = http_get(addr, "/v1/model-catalog", Some(token)).await?;
    assert_eq!(reloaded_status, StatusCode::OK);
    let reloaded_json: Value = serde_json::from_str(&reloaded_body)?;
    assert_eq!(reloaded_json["catalogVersion"], "test-reload");
    assert_eq!(
        reloaded_json["models"].as_array().map(Vec::len),
        Some(initial.models.len() + 1)
    );
    assert_eq!(reloaded_json["effectTitles"]["deep"], "Deep");
    assert_eq!(reloaded_json["effectRunnerEfforts"]["deep"], "xhigh");

    let active_after = store.active();
    assert_eq!(active_after.models.len(), initial.models.len() + 1);
    assert!(is_allowed_discussion_assistant_model_in(
        &active_after,
        RunnerProvider::Agy,
        "gemini-5-xenon"
    ));
    assert_eq!(
        DiscussionTurnTimeouts::default().turn_timeout_for_in(&active_after, "deep", false),
        DiscussionTurnTimeouts::default().turn_timeout_for_in(&active_after, "xhigh", false),
    );

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

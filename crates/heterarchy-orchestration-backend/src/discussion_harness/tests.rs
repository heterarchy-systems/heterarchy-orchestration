use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::http::StatusCode;
use forge_domain::{AuthenticatedPrincipal, DirectTokenId, TimestampMillis};
use heterarchy_orchestration_auth::{
    McpTokenCatalog, McpTokenClient, McpTokenIssueRequest, McpTokenLabel, McpTokenService,
    McpTokenWorker,
};
use heterarchy_orchestration_runtime::{OrchestrationRuntime, access::OperatorPolicy};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::auth::BearerAuthorizer;
use crate::{BackendState, RealtimeHub, router};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TempDir(PathBuf);

impl TempDir {
    fn create(label: &str) -> TestResult<Self> {
        let path = std::env::temp_dir().join(format!("{label}-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn minimal_synthetic_toml(schema_version: u32, max_rounds: u32, gate_template: &str) -> String {
    format!(
        r#"
schema_version = {schema_version}
default_max_rounds = {max_rounds}

[system]
participant_preamble = "sys-preamble"
untrusted_turns_guard = "sys-guard"
citation_harness = "sys-cite"
injected_steering_prefix = "sys-steer"

[convergence_gate]
concluded_tag = "CONCLUDED"
continue_tag = "CONTINUE_ROUND"
gate_instruction_template = "{gate_template}"
final_synthesis_instruction = "final-synth"

[[initial_steps]]
round = 1
role = "a"
opening = true
short_label = "r1-a"
title = "t1-a"
instruction = "i1-a"

[[initial_steps]]
round = 1
role = "b"
short_label = "r1-b"
title = "t1-b"
instruction = "i1-b"

[[initial_steps]]
round = 1
role = "moderator"
short_label = "r1-m"
title = "t1-m"
instruction = "i1-m"

[[initial_steps]]
round = 2
role = "a"
short_label = "r2-a"
title = "t2-a"
instruction = "i2-a"

[[initial_steps]]
round = 2
role = "b"
short_label = "r2-b"
title = "t2-b"
instruction = "i2-b"

[[initial_steps]]
round = 2
role = "moderator"
convergence_gate = true
short_label = "r2-m"
title = "t2-m"
instruction = "i2-m"

[[adaptive_round_steps]]
role = "a"
short_label = "ad-{{round}}-a"
title = "ad-{{round}}-ta"
instruction = "ad-ia"

[[adaptive_round_steps]]
role = "b"
short_label = "ad-{{round}}-b"
title = "ad-{{round}}-tb"
instruction = "ad-ib"

[[adaptive_round_steps]]
role = "moderator"
convergence_gate = true
short_label = "ad-gate"
title = "ad-{{round}}-tm"
final_short_label = "ad-final"
final_title = "ad-final-title"
instruction = "ad-im"

[[human_followup_steps]]
role = "moderator"
short_label = "hf-m1"
title = "hf-tm1"
instruction = "hf-im1"

[[human_followup_steps]]
role = "a"
short_label = "hf-a"
title = "hf-ta"
instruction = "hf-ia"

[[human_followup_steps]]
role = "b"
short_label = "hf-b"
title = "hf-tb"
instruction = "hf-ib"

[[human_followup_steps]]
role = "moderator"
convergence_gate = true
short_label = "hf-m2"
title = "hf-tm2"
instruction = "hf-im2"

[injected_steering_step]
role = "moderator"
short_label = "inj-m"
title = "inj-tm"
instruction = "inj-im"
"#
    )
}

#[test]
fn loads_workspace_discussion_harness_toml_and_validates_structure() -> TestResult {
    let harness = load_default()?;
    assert_eq!(harness.schema_version, 1);
    assert_eq!(harness.default_max_rounds, 4);
    assert_eq!(harness.convergence_gate.concluded_tag, "CONCLUDED");
    assert_eq!(harness.convergence_gate.continue_tag, "CONTINUE_ROUND");
    assert!(
        harness
            .convergence_gate
            .gate_instruction_template
            .contains("{current_round}")
    );
    assert!(
        harness
            .convergence_gate
            .gate_instruction_template
            .contains("{max_rounds}")
    );
    assert_eq!(harness.initial_steps.len(), 6);
    assert!(harness.initial_steps[0].opening);
    assert!(!harness.initial_steps[0].convergence_gate);
    assert!(harness.initial_steps[5].convergence_gate);
    assert_eq!(harness.initial_steps[0].step_index, 0);
    assert_eq!(harness.initial_steps[5].step_index, 5);
    assert_eq!(harness.adaptive_round_steps.len(), 3);
    assert!(
        harness.adaptive_round_steps[0]
            .short_label
            .contains("{round}")
    );
    assert!(
        harness.adaptive_round_steps[1]
            .short_label
            .contains("{round}")
    );
    assert!(harness.adaptive_round_steps[2].convergence_gate);
    assert!(harness.adaptive_round_steps[2].final_short_label.is_some());
    assert!(harness.adaptive_round_steps[2].final_title.is_some());
    assert_eq!(harness.human_followup_steps.len(), 4);
    assert!(harness.human_followup_steps[3].convergence_gate);
    assert_eq!(
        harness.injected_steering_step.role,
        DiscussionParticipantRole::Moderator
    );
    Ok(())
}

#[test]
fn rejects_invalid_schema_versions_placeholders_and_unknown_fields() {
    let valid = minimal_synthetic_toml(
        1,
        4,
        "round {current_round}/{max_rounds} CONCLUDED CONTINUE_ROUND",
    );
    assert!(parse_and_validate(&valid).is_ok());

    let bad_version = minimal_synthetic_toml(
        2,
        4,
        "round {current_round}/{max_rounds} CONCLUDED CONTINUE_ROUND",
    );
    assert_eq!(
        parse_and_validate(&bad_version).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );

    let bad_rounds = minimal_synthetic_toml(
        1,
        1,
        "round {current_round}/{max_rounds} CONCLUDED CONTINUE_ROUND",
    );
    assert_eq!(
        parse_and_validate(&bad_rounds).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );

    let missing_placeholder = minimal_synthetic_toml(1, 4, "CONCLUDED CONTINUE_ROUND");
    assert_eq!(
        parse_and_validate(&missing_placeholder).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );

    let unknown_field = format!("{valid}\nextra_field = true\n");
    assert_eq!(
        parse_and_validate(&unknown_field).err(),
        Some(DiscussionHarnessError::InvalidToml)
    );

    assert_eq!(
        load_from_path(Path::new("")).err(),
        Some(DiscussionHarnessError::InvalidPath)
    );

    let half_blind = valid.replacen(
        "round = 1\nrole = \"a\"\nopening = true",
        "round = 1\nrole = \"a\"\nopening = true\nblind_parallel = true",
        1,
    );
    assert_eq!(
        parse_and_validate(&half_blind).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );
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

#[tokio::test]
async fn http_endpoint_serves_camel_case_discussion_harness_with_auth_and_redacted_errors()
-> TestResult {
    let dir = TempDir::create("discussion-harness-http")?;
    let pg_schema = heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
    let database_url =
        heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
    let catalog = McpTokenCatalog::open(&database_url)?;
    let (tokens, _worker) = McpTokenWorker::start(McpTokenService::new([0x42; 32], catalog))?;
    let issued = tokens.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("harness-reader".to_owned())?,
        TimestampMillis::new(1)?,
    ))?;
    let principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
        issued.metadata().id().into_uuid(),
    ));
    let runtime = OrchestrationRuntime::open(dir.path(), pg_schema.database_url())?
        .with_operator_policy(OperatorPolicy::new(vec![principal])?);
    let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let app = router(state.clone(), BearerAuthorizer::new(tokens.clone()));
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
    });

    let (unauth_status, _) = http_get(addr, "/v1/discussion-harness", None).await?;
    assert_eq!(unauth_status, StatusCode::UNAUTHORIZED);

    let (ok_status, ok_body) = http_get(
        addr,
        "/v1/discussion-harness",
        Some(issued.reveal().as_str()),
    )
    .await?;
    assert_eq!(ok_status, StatusCode::OK);
    let parsed: Value = serde_json::from_str(&ok_body)?;
    assert_eq!(parsed["schemaVersion"], 1);
    assert_eq!(parsed["defaultMaxRounds"], 4);
    assert_canonical_context_budgets(&parsed, &ok_body)?;
    assert!(parsed["system"]["participantPreamble"].is_string());
    assert!(parsed["system"]["untrustedTurnsGuard"].is_string());
    assert!(parsed["system"]["citationHarness"].is_string());
    assert!(parsed["system"]["injectedSteeringPrefix"].is_string());
    assert!(
        parsed["system"]["debaterConstitution"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty())
    );
    assert!(
        parsed["system"]["moderatorConstitution"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty())
    );
    assert!(
        parsed["system"]["assistantConstitution"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty())
    );
    assert_eq!(parsed["convergenceGate"]["concludedTag"], "CONCLUDED");
    assert_eq!(parsed["convergenceGate"]["continueTag"], "CONTINUE_ROUND");
    assert_eq!(parsed["initialSteps"].as_array().map(Vec::len), Some(6));
    assert_eq!(
        parsed["adaptiveRoundSteps"].as_array().map(Vec::len),
        Some(3)
    );
    assert!(
        parsed["adaptiveRoundSteps"][0]
            .as_object()
            .is_some_and(|obj| obj.contains_key("finalShortLabel")
                && obj["finalShortLabel"].is_null()
                && obj.contains_key("finalTitle")
                && obj["finalTitle"].is_null())
    );
    assert_eq!(
        parsed["humanFollowupSteps"].as_array().map(Vec::len),
        Some(4)
    );
    assert_eq!(parsed["injectedSteeringStep"]["role"], "moderator");

    let wire: DiscussionHarnessResponse = serde_json::from_str(&ok_body)?;
    assert_eq!(wire, load_default()?);
    assert_eq!(wire.active_preset_id, "standard-debate");
    assert_eq!(wire.presets.len(), 3);
    assert_preset_endpoints(addr, issued.reveal().as_str()).await?;

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;

    assert_missing_override_fails_closed(dir.path(), state, tokens, issued.reveal().as_str())
        .await?;
    Ok(())
}

fn assert_canonical_context_budgets(parsed: &Value, raw_body: &str) -> TestResult {
    assert_eq!(parsed["contextBudgets"]["standard"]["promptTokens"], 80_000);
    assert_eq!(parsed["contextBudgets"]["standard"]["promptBytes"], 240_000);
    assert_eq!(
        parsed["contextBudgets"]["standard"]["perSeatSkillTokens"],
        24_000
    );
    assert_eq!(
        parsed["contextBudgets"]["standard"]["sessionUniqueSkillTokens"],
        96_000
    );
    assert_eq!(parsed["contextBudgets"]["deep"]["promptTokens"], 200_000);
    assert_eq!(parsed["contextBudgets"]["deep"]["promptBytes"], 600_000);
    assert_eq!(
        parsed["contextBudgets"]["deep"]["perSeatSkillTokens"],
        48_000
    );
    assert_eq!(
        parsed["contextBudgets"]["deep"]["sessionUniqueSkillTokens"],
        160_000
    );
    assert_eq!(parsed["contextBudgets"]["perSkillCapTokens"], 16_000);
    assert_eq!(parsed["contextBudgets"]["maxAttachedSkills"], 32);

    let http_wire: DiscussionHarnessHttpResponse = serde_json::from_str(raw_body)?;
    assert_eq!(
        http_wire.context_budgets,
        DiscussionHarnessContextBudgetsWire::canonical()
    );
    assert_eq!(http_wire.harness, load_default()?);
    Ok(())
}

async fn assert_preset_endpoints(addr: std::net::SocketAddr, token: &str) -> TestResult {
    let (arch_status, arch_body) = http_get(
        addr,
        "/v1/discussion-harness?preset=architecture-critique",
        Some(token),
    )
    .await?;
    assert_eq!(arch_status, StatusCode::OK);
    let arch_wire: DiscussionHarnessResponse = serde_json::from_str(&arch_body)?;
    assert_eq!(arch_wire.active_preset_id, "architecture-critique");
    assert_eq!(arch_wire.default_max_rounds, 3);

    let (blind_status, blind_body) = http_get(
        addr,
        "/v1/discussion-harness?preset=blind-parallel-debate",
        Some(token),
    )
    .await?;
    assert_eq!(blind_status, StatusCode::OK);
    let blind_wire: DiscussionHarnessResponse = serde_json::from_str(&blind_body)?;
    assert_eq!(blind_wire.active_preset_id, "blind-parallel-debate");
    assert_eq!(blind_wire.default_max_rounds, 4);
    assert!(blind_wire.initial_steps[0].blind_parallel);
    assert!(blind_wire.initial_steps[1].blind_parallel);
    assert!(blind_wire.initial_steps[1].opening);
    assert!(!blind_wire.initial_steps[2].blind_parallel);

    let (bad_preset_status, bad_preset_body) = http_get(
        addr,
        "/v1/discussion-harness?preset=nonexistent",
        Some(token),
    )
    .await?;
    assert_eq!(bad_preset_status, StatusCode::BAD_REQUEST);
    let bad_preset_json: Value = serde_json::from_str(&bad_preset_body)?;
    assert_eq!(bad_preset_json["code"], "INVALID_DISCUSSION_PRESET");
    Ok(())
}

async fn assert_missing_override_fails_closed(
    base_dir: &Path,
    state: BackendState,
    tokens: McpTokenClient,
    token: &str,
) -> TestResult {
    let missing_path = base_dir.join("missing-harness.toml");
    let failing_state = state.with_discussion_harness_path(missing_path.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let fail_addr = listener.local_addr()?;
    let fail_shutdown = CancellationToken::new();
    let fail_stop = fail_shutdown.clone();
    let fail_app = router(failing_state.clone(), BearerAuthorizer::new(tokens));
    let fail_server = tokio::spawn(async move {
        axum::serve(listener, fail_app)
            .with_graceful_shutdown(fail_stop.cancelled_owned())
            .await
    });
    let (err_status, err_body) = http_get(fail_addr, "/v1/discussion-harness", Some(token)).await?;
    assert_eq!(err_status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(!err_body.contains(&missing_path.display().to_string()));
    let err_json: Value = serde_json::from_str(&err_body)?;
    assert_eq!(err_json["code"], "DISCUSSION_HARNESS_UNAVAILABLE");

    fail_shutdown.cancel();
    fail_server.await??;
    Ok(())
}

#[test]
fn discussion_harness_validates_tiered_timeouts_and_rejects_inverted_bounds() -> TestResult {
    let loaded = parse_and_validate(BUNDLED_DISCUSSION_HARNESS_TOML)?;
    assert_eq!(
        loaded.timeouts.turn_timeout_for("medium", false),
        std::time::Duration::from_mins(15)
    );
    assert_eq!(
        loaded.timeouts.turn_timeout_for("medium", true),
        std::time::Duration::from_mins(30)
    );
    assert_eq!(
        loaded.timeouts.turn_timeout_for("high", false),
        std::time::Duration::from_mins(30)
    );
    assert_eq!(
        loaded.timeouts.turn_timeout_for("xhigh", false),
        std::time::Duration::from_mins(45)
    );
    let wire_json = serde_json::to_value(&loaded)?;
    assert!(wire_json.get("timeouts").is_none());

    let inverted = BUNDLED_DISCUSSION_HARNESS_TOML.replace(
        "standard_turn_secs = 900\nhigh_turn_secs = 1800",
        "standard_turn_secs = 2000\nhigh_turn_secs = 1800",
    );
    assert_eq!(
        parse_and_validate(&inverted).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );
    Ok(())
}

#[test]
fn discussion_harness_context_budgets_do_not_alter_frozen_prompt_bundle_digest() -> TestResult {
    use crate::discussion::wire::{DiscussionFrozenPromptBundle, compute_prompt_bundle_sha256};

    let harness = parse_and_validate(BUNDLED_DISCUSSION_HARNESS_TOML)?;
    let harness_json = serde_json::to_value(&harness)?;
    assert!(
        harness_json.get("contextBudgets").is_none(),
        "DiscussionHarnessResponse must never serialize contextBudgets into frozen bundles"
    );

    let bundle =
        DiscussionFrozenPromptBundle::capture_current(&harness, None, false, 1_700_000_000_000);
    let legacy_json = serde_json::to_string(&bundle)?;
    assert!(!legacy_json.contains("contextBudgets"));
    let restored: DiscussionFrozenPromptBundle = serde_json::from_str(&legacy_json)?;
    assert_eq!(
        restored.bundle_sha256,
        compute_prompt_bundle_sha256(&restored)
    );

    let http_dto = DiscussionHarnessHttpResponse {
        harness,
        context_budgets: DiscussionHarnessContextBudgetsWire::canonical(),
    };
    let http_json = serde_json::to_value(&http_dto)?;
    assert_eq!(http_json["contextBudgets"]["perSkillCapTokens"], 16_000);
    assert_eq!(http_json["contextBudgets"]["maxAttachedSkills"], 32);
    Ok(())
}

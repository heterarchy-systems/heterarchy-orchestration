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

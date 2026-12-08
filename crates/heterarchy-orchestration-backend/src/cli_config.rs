//! Operator-authenticated CLI configuration and snapshot event readback.

use std::net::SocketAddr;
use std::path::{Component, Path};
use std::time::Duration;

use axum::extract::{Extension, Path as AxumPath, State};
use axum::routing::get;
use axum::{Json, Router};
use forge_domain::AuthenticatedPrincipal;
use heterarchy_orchestration_runtime::RuntimeError;
use heterarchy_orchestration_runtime::execution_supervisor::{
    CliExecutableResolver, FORBIDDEN_SSD_BUILD_PREFIX, RunnerCliConfig, RunnerDaemonClient,
    is_path_under_excluded_root, parse_excluded_build_root_spec,
};

use crate::app_support::LaneError;
use crate::wire::cli_config::{
    CliConfigResponse, CliConfigUpdateRequest, SnapshotCliEventsResponse,
};
use crate::{BackendState, canonical_uuid};

const RUNNER_SYNC_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) fn routes() -> Router<BackendState> {
    Router::new()
        .route(
            "/internal/v1/cli-config",
            get(get_cli_config).put(put_cli_config),
        )
        .route(
            "/internal/v1/execution-snapshots/{snapshot_id}/cli-events",
            get(get_cli_events),
        )
}

async fn get_cli_events(
    State(state): State<BackendState>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    AxumPath(raw_snapshot_id): AxumPath<String>,
) -> Result<Json<SnapshotCliEventsResponse>, LaneError> {
    let snapshot_id = canonical_uuid(&raw_snapshot_id)?;
    let runner = state.process_runner.clone();
    let captured = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let captured = runner
                .read_cli_events(snapshot_id)
                .map_err(|_| RuntimeError::CatalogOwnerPoisoned)?
                .ok_or(RuntimeError::NotFound)?;
            let ledger = runtime
                .get_assignment_execution_snapshot(captured.attempt_key())?
                .ok_or(RuntimeError::NotFound)?;
            if ledger.snapshot_id() != snapshot_id {
                return Err(RuntimeError::NotFound);
            }
            Ok(captured)
        })
        .await?;
    Ok(Json(SnapshotCliEventsResponse::from(captured)))
}

async fn get_cli_config(
    State(state): State<BackendState>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<Json<CliConfigResponse>, LaneError> {
    state
        .run_catalog(move |runtime| runtime.require_operator(principal))
        .await?;
    let resolver = state
        .process_runner
        .current_resolver()
        .map_err(|_| LaneError::InvalidIdentity)?;
    Ok(Json(CliConfigResponse::from_resolver(&resolver)))
}

async fn put_cli_config(
    State(state): State<BackendState>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<CliConfigUpdateRequest>,
) -> Result<Json<CliConfigResponse>, LaneError> {
    state
        .run_catalog(move |runtime| runtime.require_operator(principal))
        .await?;
    let current = state
        .process_runner
        .current_resolver()
        .map_err(|_| LaneError::InvalidIdentity)?;
    let updated = apply_cli_config_update(current, &body)?;
    let applied = state
        .process_runner
        .reconfigure_resolver(updated)
        .map_err(|_| LaneError::InvalidIdentity)?;
    if applied.command_override().is_none()
        && (body.codex_binary.is_some()
            || body.agy_binary.is_some()
            || body.claude_binary.is_some()
            || body.excluded_build_root.is_some())
        && let Some(runner_addr) = state.process_runner.runner_addr()
    {
        sync_runner_cli_config(runner_addr, &applied).await;
    }
    Ok(Json(CliConfigResponse::from_resolver(&applied)))
}

async fn sync_runner_cli_config(runner_addr: SocketAddr, resolver: &CliExecutableResolver) {
    let payload = RunnerCliConfig {
        codex_path: path_if_absolute(resolver.codex_binary()),
        agy_path: path_if_absolute(resolver.agy_binary()),
        claude_path: path_if_absolute(resolver.claude_binary()),
        excluded_build_root: resolver
            .excluded_build_root()
            .map(|path| path.to_string_lossy().into_owned()),
    };
    let client = match RunnerDaemonClient::new(runner_addr)
        .and_then(|client| client.with_control_timeout(RUNNER_SYNC_TIMEOUT))
    {
        Ok(client) => client,
        Err(error) => {
            tracing::warn!(
                %runner_addr,
                %error,
                "skipping heterarchy-runner CLI config sync due to invalid runner address"
            );
            return;
        }
    };
    match client.put_cli_config(&payload).await {
        Ok(_) => {
            tracing::debug!(%runner_addr, "synchronized CLI config to heterarchy-runner");
        }
        Err(error) => {
            tracing::warn!(
                %runner_addr,
                %error,
                "heterarchy-runner CLI config sync failed; retaining orchestration resolver state"
            );
        }
    }
}

fn path_if_absolute(path: &Path) -> Option<String> {
    path.is_absolute()
        .then(|| path.to_string_lossy().into_owned())
}

fn validate_binary_spec(
    raw: &str,
    excluded_build_root: Option<&Path>,
) -> Result<String, LaneError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || raw.chars().any(char::is_control) || trimmed.starts_with('-') {
        return Err(LaneError::InvalidIdentity);
    }
    let path = Path::new(trimmed);
    if path
        .components()
        .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
    {
        return Err(LaneError::InvalidIdentity);
    }
    let lower = trimmed.to_ascii_lowercase();
    let forbidden_lower = FORBIDDEN_SSD_BUILD_PREFIX.to_ascii_lowercase();
    if lower == forbidden_lower
        || lower.starts_with(&format!("{forbidden_lower}/"))
        || is_path_under_excluded_root(path, excluded_build_root)
    {
        return Err(LaneError::InvalidIdentity);
    }
    Ok(trimmed.to_owned())
}

#[cfg(test)]
mod output_http_test;

const CODEX_CODE_MODE_HOST_BINARY: &str = "codex-code-mode-host";
const MACHO_ELF_MAGICS: [[u8; 4]; 6] = [
    [0xCF, 0xFA, 0xED, 0xFE],
    [0xCE, 0xFA, 0xED, 0xFE],
    [0xFE, 0xED, 0xFA, 0xCF],
    [0xFE, 0xED, 0xFA, 0xCE],
    [0xCA, 0xFE, 0xBA, 0xBE],
    *b"\x7fELF",
];

fn looks_like_native_binary(path: &Path) -> bool {
    use std::io::Read as _;

    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut header = [0_u8; 4];
    let Ok(read) = file.read(&mut header) else {
        return false;
    };
    read == 4 && MACHO_ELF_MAGICS.contains(&header)
}

fn is_immutable_launch_executable_bounded(candidate: &Path, stop_at: Option<&Path>) -> bool {
    use std::os::unix::fs::PermissionsExt as _;

    let Ok(canonical) = std::fs::canonicalize(candidate) else {
        return false;
    };
    let Ok(meta) = std::fs::metadata(&canonical) else {
        return false;
    };
    if !meta.is_file() || (meta.permissions().mode() & 0o022) != 0 {
        return false;
    }
    let canonical_stop = stop_at.and_then(|root| std::fs::canonicalize(root).ok());
    for ancestor in canonical.ancestors().skip(1) {
        if canonical_stop
            .as_deref()
            .is_some_and(|stop| ancestor == stop)
        {
            break;
        }
        let Ok(anc_meta) = std::fs::symlink_metadata(ancestor) else {
            return false;
        };
        if !anc_meta.is_dir() || (anc_meta.permissions().mode() & 0o022) != 0 {
            return false;
        }
    }
    true
}

fn is_usable_launch_binary_bounded(
    candidate: &Path,
    tool_name: &str,
    stop_at: Option<&Path>,
) -> bool {
    if !is_immutable_launch_executable_bounded(candidate, stop_at) {
        return false;
    }
    if tool_name != "codex" {
        return true;
    }
    let Ok(canonical) = std::fs::canonicalize(candidate) else {
        return false;
    };
    if !looks_like_native_binary(&canonical) {
        return true;
    }
    let Some(entry_dir) = candidate.parent() else {
        return false;
    };
    let Some(canon_dir) = canonical.parent() else {
        return false;
    };
    is_immutable_launch_executable_bounded(&entry_dir.join(CODEX_CODE_MODE_HOST_BINARY), stop_at)
        && (canon_dir == entry_dir
            || is_immutable_launch_executable_bounded(
                &canon_dir.join(CODEX_CODE_MODE_HOST_BINARY),
                stop_at,
            ))
}

fn prefer_managed_immutable_binary_with_home(
    validated: String,
    tool_name: &str,
    home_dir: Option<&Path>,
    stop_at: Option<&Path>,
) -> String {
    let candidate = Path::new(&validated);
    if !candidate.exists() || is_usable_launch_binary_bounded(candidate, tool_name, stop_at) {
        return validated;
    }
    if let Some(home) = home_dir {
        let managed = home
            .join(".local/share/heterarchy-orchestration/bin")
            .join(tool_name);
        if is_usable_launch_binary_bounded(&managed, tool_name, stop_at) {
            return managed.to_string_lossy().into_owned();
        }
    }
    validated
}

fn prefer_managed_immutable_binary(validated: String, tool_name: &str) -> String {
    let home = std::env::var_os("HOME").map(std::path::PathBuf::from);
    prefer_managed_immutable_binary_with_home(validated, tool_name, home.as_deref(), None)
}

pub(crate) fn apply_cli_config_update(
    mut resolver: CliExecutableResolver,
    body: &CliConfigUpdateRequest,
) -> Result<CliExecutableResolver, LaneError> {
    if body.codex_binary.is_none()
        && body.agy_binary.is_none()
        && body.claude_binary.is_none()
        && body.codex_enabled.is_none()
        && body.agy_enabled.is_none()
        && body.claude_enabled.is_none()
        && body.json_stream.is_none()
        && body.excluded_build_root.is_none()
    {
        return Err(LaneError::InvalidIdentity);
    }
    if let Some(raw_excluded) = &body.excluded_build_root {
        let parsed =
            parse_excluded_build_root_spec(raw_excluded).map_err(|_| LaneError::InvalidIdentity)?;
        resolver = resolver.with_excluded_build_root(parsed);
    }
    if let Some(codex_raw) = &body.codex_binary {
        let validated = prefer_managed_immutable_binary(
            validate_binary_spec(codex_raw, resolver.excluded_build_root())?,
            "codex",
        );
        resolver = resolver.with_codex_binary(validated);
    }
    if let Some(agy_raw) = &body.agy_binary {
        let validated = prefer_managed_immutable_binary(
            validate_binary_spec(agy_raw, resolver.excluded_build_root())?,
            "agy",
        );
        resolver = resolver.with_agy_binary(validated);
    }
    if let Some(claude_raw) = &body.claude_binary {
        let validated = prefer_managed_immutable_binary(
            validate_binary_spec(claude_raw, resolver.excluded_build_root())?,
            "claude",
        );
        resolver = resolver.with_claude_binary(validated);
    }
    if let Some(codex_enabled) = body.codex_enabled {
        resolver = resolver.with_codex_enabled(codex_enabled);
    }
    if let Some(agy_enabled) = body.agy_enabled {
        resolver = resolver.with_agy_enabled(agy_enabled);
    }
    if let Some(claude_enabled) = body.claude_enabled {
        resolver = resolver.with_claude_enabled(claude_enabled);
    }
    if !resolver.codex_enabled() && !resolver.agy_enabled() && !resolver.claude_enabled() {
        return Err(LaneError::Runtime(RuntimeError::InvalidInput));
    }
    if let Some(json_stream) = body.json_stream {
        resolver = resolver.with_json_stream(json_stream);
    }
    Ok(resolver)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::StatusCode, response::IntoResponse};
    use forge_domain::DirectTokenId;
    use heterarchy_orchestration_runtime::{OrchestrationRuntime, access::OperatorPolicy};
    use std::sync::Arc;
    use uuid::Uuid;

    use crate::RealtimeHub;
    use crate::wire::cli_config::{
        CliJsonStreamEvent, parse_agy_stream_json_line, parse_codex_jsonl_line,
    };

    #[tokio::test]
    async fn cli_events_denies_non_operator_and_reports_missing_snapshot()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!("cli-events-auth-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let pg_schema =
            heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
        let operator =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::now_v7()));
        let other = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::now_v7()));
        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?
            .with_operator_policy(OperatorPolicy::new(vec![operator])?);
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
        let snapshot_id = Uuid::now_v7().to_string();
        let denied = get_cli_events(
            State(state.clone()),
            Extension(other),
            AxumPath(snapshot_id.clone()),
        )
        .await
        .into_response();
        let missing = get_cli_events(
            State(state.clone()),
            Extension(operator),
            AxumPath(snapshot_id),
        )
        .await
        .into_response();
        state.stop_admission();
        state.drain().await;
        drop(state);
        std::fs::remove_dir_all(root)?;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    fn bad_cli_update_req(
        codex_binary: Option<&str>,
        claude_binary: Option<&str>,
        excluded_build_root: Option<&str>,
    ) -> CliConfigUpdateRequest {
        CliConfigUpdateRequest {
            codex_binary: codex_binary.map(str::to_owned),
            agy_binary: None,
            claude_binary: claude_binary.map(str::to_owned),
            codex_enabled: None,
            agy_enabled: None,
            claude_enabled: None,
            json_stream: None,
            excluded_build_root: excluded_build_root.map(str::to_owned),
        }
    }

    #[test]
    fn apply_cli_config_update_updates_binaries_and_json_stream_and_rejects_bad_paths()
    -> Result<(), Box<dyn std::error::Error>> {
        let initial = CliExecutableResolver::new();
        assert!(!initial.json_stream());

        let updated = apply_cli_config_update(
            initial.clone(),
            &CliConfigUpdateRequest {
                codex_binary: Some("/usr/local/bin/codex".to_owned()),
                agy_binary: Some("/usr/local/bin/agy".to_owned()),
                claude_binary: Some("/usr/local/bin/claude".to_owned()),
                codex_enabled: None,
                agy_enabled: None,
                claude_enabled: None,
                json_stream: Some(true),
                excluded_build_root: Some("/Volumes/ExternalSSD/RustBuild/".to_owned()),
            },
        )
        .map_err(|_| "expected valid cli config update")?;
        assert_eq!(updated.codex_binary(), Path::new("/usr/local/bin/codex"));
        assert_eq!(updated.agy_binary(), Path::new("/usr/local/bin/agy"));
        assert_eq!(updated.claude_binary(), Path::new("/usr/local/bin/claude"));
        assert!(updated.json_stream());
        assert_eq!(
            updated.excluded_build_root(),
            Some(Path::new("/Volumes/ExternalSSD/RustBuild"))
        );

        let unchanged = apply_cli_config_update(
            updated.clone(),
            &CliConfigUpdateRequest {
                codex_binary: None,
                agy_binary: None,
                claude_binary: None,
                codex_enabled: None,
                agy_enabled: None,
                claude_enabled: None,
                json_stream: Some(false),
                excluded_build_root: None,
            },
        )
        .map_err(|_| "expected unchanged excluded_build_root")?;
        assert_eq!(
            unchanged.excluded_build_root(),
            Some(Path::new("/Volumes/ExternalSSD/RustBuild"))
        );

        let cleared = apply_cli_config_update(unchanged, &bad_cli_update_req(None, None, Some("")))
            .map_err(|_| "expected empty excluded_build_root to clear override")?;
        assert_eq!(cleared.excluded_build_root(), None);

        let resp = CliConfigResponse::from_resolver(&updated);
        assert_eq!(resp.codex_json_flag, "exec --json");
        assert_eq!(
            resp.agy_json_flag,
            "--output-format stream-json --print=<prompt>"
        );
        assert_eq!(
            resp.claude_json_flag,
            "-p --output-format stream-json --verbose"
        );
        assert_eq!(resp.claude_binary, "/usr/local/bin/claude");
        assert_eq!(
            CliConfigResponse::from_resolver(&cleared).claude_json_flag,
            "-p"
        );
        assert_eq!(
            resp.excluded_build_root.as_deref(),
            Some("/Volumes/ExternalSSD/RustBuild")
        );

        for bad in [
            "",
            "-danger",
            "../codex",
            "/usr/local/bin/codex\n--flag",
            "/usr/local/bin/codex\r",
            "/usr/local/bin/codex\0",
            "/Volumes/ExternalSSD/RustBuild/bin/codex",
        ] {
            assert!(
                apply_cli_config_update(
                    updated.clone(),
                    &bad_cli_update_req(Some(bad), None, None)
                )
                .is_err()
            );
            assert!(
                apply_cli_config_update(
                    updated.clone(),
                    &bad_cli_update_req(None, Some(bad), None)
                )
                .is_err()
            );
        }
        for bad_root in ["/", "relative/build", "/Volumes/../bad", "/Volumes/./bad"] {
            assert!(
                apply_cli_config_update(
                    initial.clone(),
                    &bad_cli_update_req(None, None, Some(bad_root)),
                )
                .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn parses_native_agy_deltas_and_filters_private_reasoning_and_user_input()
    -> Result<(), Box<dyn std::error::Error>> {
        let codex_thinking = parse_codex_jsonl_line(
            r#"{"type":"item.completed","item":{"id":"item_1","type":"reasoning","text":"Analyzing East-West settlement invariants"}}"#,
        )?;
        assert_eq!(
            codex_thinking,
            CliJsonStreamEvent::Reasoning {
                engine: "codex".to_owned(),
                text: "Analyzing East-West settlement invariants".to_owned(),
            }
        );
        assert!(
            codex_thinking
                .format_stream_line()
                .contains("[THINKING:codex] Analyzing East-West settlement invariants")
        );

        let agy_init = parse_agy_stream_json_line(
            r#"{"event":"init","conversation_id":"c-1","init":{"model":"gemini-4-hydrogen-xhigh"}}"#,
        )?;
        assert_eq!(
            agy_init,
            CliJsonStreamEvent::SessionInit {
                engine: "agy".to_owned(),
                session_id: "c-1".to_owned(),
                model: Some("gemini-4-hydrogen-xhigh".to_owned()),
            }
        );

        let agy_thinking = parse_agy_stream_json_line(
            r#"{"event":"step_update","step_update":{"conversation_id":"c-1","step_index":1,"step_type":"thinking","state":"ACTIVE","thinking":"private chain of thought","summary":"public progress summary"}}"#,
        )?;
        assert_eq!(
            agy_thinking,
            CliJsonStreamEvent::Reasoning {
                engine: "agy".to_owned(),
                text: "public progress summary".to_owned(),
            }
        );
        assert_eq!(
            parse_agy_stream_json_line(
                r#"{"event":"step_update","step_update":{"step_type":"thinking","thinking":"private chain of thought"}}"#
            ),
            Err("private_cli_reasoning_not_exposed")
        );
        assert_eq!(
            parse_agy_stream_json_line(
                r#"{"event":"step_update","step_update":{"step_type":"user_input","text_delta":"private user prompt"}}"#
            ),
            Err("cli_user_input_not_exposed")
        );

        let agy_response = parse_agy_stream_json_line(
            r#"{"event":"step_update","step_update":{"conversation_id":"c-1","step_index":2,"step_type":"agent_response","text_delta":"reply chunk"}}"#,
        )?;
        assert_eq!(
            agy_response,
            CliJsonStreamEvent::AgentResponse {
                engine: "agy".to_owned(),
                text: "reply chunk".to_owned(),
            }
        );
        let legacy_agy_response = parse_agy_stream_json_line(
            r#"{"event":"step_update","step_update":{"step_type":"agent_response","content":"legacy reply"}}"#,
        )?;
        assert_eq!(
            legacy_agy_response,
            CliJsonStreamEvent::AgentResponse {
                engine: "agy".to_owned(),
                text: "legacy reply".to_owned(),
            }
        );

        let agy_result = parse_agy_stream_json_line(
            r#"{"event":"result","result":{"conversation_id":"c-1","status":"SUCCESS","response":"Done","usage":{"thinking_tokens":512}}}"#,
        )?;
        assert_eq!(
            agy_result,
            CliJsonStreamEvent::Completed {
                engine: "agy".to_owned(),
                status: "SUCCESS".to_owned(),
                response: Some("Done".to_owned()),
                thinking_tokens: 512,
            }
        );
        Ok(())
    }

    type RunnerPayloads = Arc<std::sync::Mutex<Vec<serde_json::Value>>>;

    async fn spawn_mock_runner_sync_server() -> Result<
        (
            SocketAddr,
            RunnerPayloads,
            Arc<std::sync::atomic::AtomicUsize>,
            tokio::task::JoinHandle<()>,
        ),
        Box<dyn std::error::Error>,
    > {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let received_clone = Arc::clone(&received);
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);
        let task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let mut buf = Vec::new();
                let mut chunk = [0_u8; 2048];
                let header_end = loop {
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        break None;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break Some(pos);
                    }
                };
                let Some(pos) = header_end else {
                    continue;
                };
                let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                let content_length = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(k, _)| k.trim().eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                while buf.len() < pos + 4 + content_length {
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let body = &buf[pos + 4..pos + 4 + content_length];
                if let Ok(val) = serde_json::from_slice::<serde_json::Value>(body)
                    && let Ok(mut guard) = received_clone.lock()
                {
                    guard.push(val);
                }
                let reply = String::from_utf8_lossy(body);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    reply.len(),
                    reply
                );
                let _ = socket.write_all(resp.as_bytes()).await;
                let _ = socket.shutdown().await;
            }
        });
        Ok((addr, received, hits, task))
    }

    #[tokio::test]
    async fn put_cli_config_forwards_to_online_runner_and_skips_when_command_override_active()
    -> Result<(), Box<dyn std::error::Error>> {
        use heterarchy_orchestration_runtime::execution_supervisor::{
            CommandOverride, LocalProcessRunner, LocalProcessRunnerConfig,
        };
        use std::sync::atomic::Ordering;

        let root = std::env::temp_dir().join(format!("cli-config-online-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&root)?;
        let pg_schema =
            heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
        let operator =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::now_v7()));
        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?
            .with_operator_policy(OperatorPolicy::new(vec![operator])?);
        let (runner_addr, received, hits, server) = spawn_mock_runner_sync_server().await?;

        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new())).with_process_runner(
            LocalProcessRunner::new(
                LocalProcessRunnerConfig::new().with_runner_addr(Some(runner_addr)),
            ),
        );
        let Json(resp) = put_cli_config(
            State(state.clone()),
            Extension(operator),
            Json(CliConfigUpdateRequest {
                codex_binary: Some("/usr/local/bin/codex".to_owned()),
                agy_binary: Some("/usr/local/bin/agy".to_owned()),
                claude_binary: Some("/usr/local/bin/claude".to_owned()),
                codex_enabled: None,
                agy_enabled: None,
                claude_enabled: None,
                json_stream: Some(true),
                excluded_build_root: Some("/Volumes/ExternalSSD/RustBuild/".to_owned()),
            }),
        )
        .await
        .map_err(|_| "put_cli_config failed against online runner")?;
        assert_eq!(resp.codex_binary, "/usr/local/bin/codex");
        assert_eq!(resp.agy_binary, "/usr/local/bin/agy");
        assert_eq!(resp.claude_binary, "/usr/local/bin/claude");
        assert!(resp.json_stream);
        assert_eq!(
            resp.excluded_build_root.as_deref(),
            Some("/Volumes/ExternalSSD/RustBuild")
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        let synced = received.lock().map_err(|_| "lock poisoned")?.clone();
        assert_eq!(
            synced.as_slice(),
            &[serde_json::json!({
                "codex_path": "/usr/local/bin/codex",
                "agy_path": "/usr/local/bin/agy",
                "claude_path": "/usr/local/bin/claude",
                "excluded_build_root": "/Volumes/ExternalSSD/RustBuild",
            })]
        );

        let override_resolver = CliExecutableResolver::new()
            .with_command_override(CommandOverride::new("/bin/sh", ["-c", "exit 0"]));
        state
            .process_runner
            .reconfigure_resolver(override_resolver)
            .map_err(|_| "reconfigure failed")?;
        let _ = put_cli_config(
            State(state.clone()),
            Extension(operator),
            Json(CliConfigUpdateRequest {
                codex_binary: Some("/usr/bin/true".to_owned()),
                agy_binary: None,
                claude_binary: None,
                codex_enabled: None,
                agy_enabled: None,
                claude_enabled: None,
                json_stream: None,
                excluded_build_root: None,
            }),
        )
        .await
        .map_err(|_| "put_cli_config failed with CommandOverride")?;
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        server.abort();
        state.stop_admission();
        state.drain().await;
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn put_cli_config_remains_resilient_when_runner_is_offline()
    -> Result<(), Box<dyn std::error::Error>> {
        use heterarchy_orchestration_runtime::execution_supervisor::{
            LocalProcessRunner, LocalProcessRunnerConfig,
        };
        use tokio::net::TcpListener;

        let root = std::env::temp_dir().join(format!("cli-config-offline-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&root)?;
        let operator =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::now_v7()));
        let closed_listener = TcpListener::bind("127.0.0.1:0").await?;
        let offline_addr = closed_listener.local_addr()?;
        drop(closed_listener);

        let pg_schema =
            heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?
            .with_operator_policy(OperatorPolicy::new(vec![operator])?);
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new())).with_process_runner(
            LocalProcessRunner::new(
                LocalProcessRunnerConfig::new().with_runner_addr(Some(offline_addr)),
            ),
        );
        let Json(resp) = put_cli_config(
            State(state.clone()),
            Extension(operator),
            Json(CliConfigUpdateRequest {
                codex_binary: Some("/usr/local/bin/codex".to_owned()),
                agy_binary: None,
                claude_binary: None,
                codex_enabled: None,
                agy_enabled: None,
                claude_enabled: None,
                json_stream: None,
                excluded_build_root: None,
            }),
        )
        .await
        .map_err(|_| "put_cli_config should stay resilient when runner is offline")?;
        assert_eq!(resp.codex_binary, "/usr/local/bin/codex");
        state.stop_admission();
        state.drain().await;
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn prefer_managed_immutable_binary_requires_codex_code_mode_host_companion()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt as _;

        let root = std::env::temp_dir().join(format!("cli-config-managed-{}", Uuid::now_v7()));
        let mutable_dir = root.join("mutable");
        let managed_bin = root.join("home/.local/share/heterarchy-orchestration/bin");
        std::fs::create_dir_all(&mutable_dir)?;
        std::fs::create_dir_all(&managed_bin)?;

        let mut dir_775 = std::fs::metadata(&mutable_dir)?.permissions();
        dir_775.set_mode(0o775);
        std::fs::set_permissions(&mutable_dir, dir_775)?;
        for ancestor in [
            managed_bin.as_path(),
            managed_bin.parent().ok_or("missing share")?,
            managed_bin
                .parent()
                .and_then(Path::parent)
                .ok_or("missing .local")?,
            root.join("home").as_path(),
        ] {
            let mut p = std::fs::metadata(ancestor)?.permissions();
            p.set_mode(0o755);
            std::fs::set_permissions(ancestor, p)?;
        }

        let mutable_codex = mutable_dir.join("codex");
        std::fs::write(&mutable_codex, b"#!/bin/sh\necho ok\n")?;
        let mut exec_755 = std::fs::metadata(&mutable_codex)?.permissions();
        exec_755.set_mode(0o755);
        std::fs::set_permissions(&mutable_codex, exec_755.clone())?;

        let managed_codex = managed_bin.join("codex");
        std::fs::write(&managed_codex, [0xCF, 0xFA, 0xED, 0xFE, 0, 0, 0, 0])?;
        std::fs::set_permissions(&managed_codex, exec_755.clone())?;

        let mutable_str = mutable_codex.to_string_lossy().into_owned();
        let home_root = root.join("home");

        // Without codex-code-mode-host alongside native managed codex, do NOT swap to broken binary.
        assert_eq!(
            prefer_managed_immutable_binary_with_home(
                mutable_str.clone(),
                "codex",
                Some(&home_root),
                Some(&root),
            ),
            mutable_str
        );

        // Once codex-code-mode-host is staged with 0o755 permissions, managed codex is selected.
        let companion = managed_bin.join("codex-code-mode-host");
        std::fs::write(&companion, [0xCF, 0xFA, 0xED, 0xFE, 0, 0, 0, 0])?;
        std::fs::set_permissions(&companion, exec_755)?;
        assert_eq!(
            prefer_managed_immutable_binary_with_home(
                mutable_str,
                "codex",
                Some(&home_root),
                Some(&root),
            ),
            managed_codex.to_string_lossy().into_owned()
        );

        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn http_put_cli_config_forwards_over_bearer_authenticated_router()
    -> Result<(), Box<dyn std::error::Error>> {
        use heterarchy_orchestration_runtime::execution_supervisor::{
            LocalProcessRunner, LocalProcessRunnerConfig,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let root = std::env::temp_dir().join(format!("cli-config-http-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&root)?;
        let pg_schema =
            heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
        let database_url =
            heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
        let token_catalog = heterarchy_orchestration_auth::McpTokenCatalog::open(&database_url)?;
        let (tokens, _token_worker) = heterarchy_orchestration_auth::McpTokenWorker::start(
            heterarchy_orchestration_auth::McpTokenService::new([0x53; 32], token_catalog),
        )?;
        let issued = tokens.issue(heterarchy_orchestration_auth::McpTokenIssueRequest::new(
            heterarchy_orchestration_auth::McpTokenLabel::new("cli-config-sync".to_owned())?,
            forge_domain::TimestampMillis::new(1)?,
        ))?;
        let operator = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
            issued.metadata().id().into_uuid(),
        ));
        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?
            .with_operator_policy(OperatorPolicy::new(vec![operator])?);
        let (runner_addr, runner_seen, _hits, runner_task) =
            spawn_mock_runner_sync_server().await?;

        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new())).with_process_runner(
            LocalProcessRunner::new(
                LocalProcessRunnerConfig::new().with_runner_addr(Some(runner_addr)),
            ),
        );
        let backend_listener = TcpListener::bind("127.0.0.1:0").await?;
        let backend_addr = backend_listener.local_addr()?;
        let stop = tokio_util::sync::CancellationToken::new();
        let app = crate::router(state.clone(), crate::auth::BearerAuthorizer::new(tokens));
        let stop_srv = stop.clone();
        let backend_srv = tokio::spawn(async move {
            axum::serve(backend_listener, app)
                .with_graceful_shutdown(stop_srv.cancelled_owned())
                .await
        });

        let payload = serde_json::json!({
            "codexBinary": "/usr/local/bin/codex",
            "agyBinary": "/usr/local/bin/agy",
            "jsonStream": true,
        })
        .to_string();
        let mut conn = tokio::net::TcpStream::connect(backend_addr).await?;
        let req = format!(
            "PUT /internal/v1/cli-config HTTP/1.1\r\nHost: {backend_addr}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            issued.reveal().as_str(),
            payload.len(),
            payload
        );
        conn.write_all(req.as_bytes()).await?;
        let mut raw_http_resp = String::new();
        conn.read_to_string(&mut raw_http_resp).await?;
        assert!(raw_http_resp.starts_with("HTTP/1.1 200"));
        let runner_payloads = runner_seen.lock().map_err(|_| "lock poisoned")?.clone();
        assert_eq!(
            runner_payloads.as_slice(),
            &[serde_json::json!({
                "codex_path": "/usr/local/bin/codex",
                "agy_path": "/usr/local/bin/agy",
            })]
        );

        stop.cancel();
        backend_srv.await??;
        runner_task.abort();
        state.stop_admission();
        state.drain().await;
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn apply_cli_config_update_toggles_engines_and_forbids_disabling_last_engine()
    -> Result<(), Box<dyn std::error::Error>> {
        use heterarchy_orchestration_sessions::CliEngine;

        let initial = CliExecutableResolver::new();
        assert!(initial.is_engine_enabled(CliEngine::Codex));
        assert!(initial.is_engine_enabled(CliEngine::Agy));
        assert!(initial.is_engine_enabled(CliEngine::Claude));

        let disable_codex = apply_cli_config_update(
            initial,
            &CliConfigUpdateRequest {
                codex_binary: None,
                agy_binary: None,
                claude_binary: None,
                codex_enabled: Some(false),
                agy_enabled: None,
                claude_enabled: None,
                json_stream: None,
                excluded_build_root: None,
            },
        )
        .map_err(|_| "disabling codex should succeed when agy and claude remain enabled")?;
        assert!(!disable_codex.is_engine_enabled(CliEngine::Codex));
        assert!(disable_codex.is_engine_enabled(CliEngine::Agy));
        assert!(disable_codex.is_engine_enabled(CliEngine::Claude));

        let resp = CliConfigResponse::from_resolver(&disable_codex);
        assert!(!resp.codex_enabled);
        assert!(resp.agy_enabled);
        assert!(resp.claude_enabled);

        let disable_agy = apply_cli_config_update(
            disable_codex,
            &CliConfigUpdateRequest {
                codex_binary: None,
                agy_binary: None,
                claude_binary: None,
                codex_enabled: None,
                agy_enabled: Some(false),
                claude_enabled: None,
                json_stream: None,
                excluded_build_root: None,
            },
        )
        .map_err(|_| "disabling agy should succeed when claude remains enabled")?;
        assert!(disable_agy.is_engine_enabled(CliEngine::Claude));

        let reject_last = apply_cli_config_update(
            disable_agy,
            &CliConfigUpdateRequest {
                codex_binary: None,
                agy_binary: None,
                claude_binary: None,
                codex_enabled: None,
                agy_enabled: None,
                claude_enabled: Some(false),
                json_stream: None,
                excluded_build_root: None,
            },
        );
        assert!(matches!(
            reject_last,
            Err(LaneError::Runtime(RuntimeError::InvalidInput))
        ));
        Ok(())
    }
}

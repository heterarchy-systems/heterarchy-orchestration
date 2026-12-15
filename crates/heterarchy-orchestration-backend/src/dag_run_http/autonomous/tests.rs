//! Organization-staffed launch through the launch seams: a bind that fails on
//! a freshly created run aborts it, and no replay of that launch answers
//! success while the run has no Organization staffing binding.

use std::error::Error;
use std::net::Ipv4Addr;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use forge_domain::{DirectTokenId, TimestampMillis};
use heterarchy_orchestration_operations::organization::{
    AddOrganizationTeamMemberCommand, CreateOrganizationCommand, CreateOrganizationTeamCommand,
    OrganizationTeamMemberInput, OrganizationTeamView, RemoveOrganizationTeamMemberCommand,
};
use heterarchy_orchestration_operations::{
    BrokerClusterConfig, DagRunState, ScopeRegistrationCommand, WorkspaceProjectScope,
};
use heterarchy_orchestration_runtime::access::OperatorPolicy;
use heterarchy_orchestration_runtime::{AgentProfileCreateCommand, OrchestrationRuntime};
use heterarchy_orchestration_sessions::ExecutionPreference;
use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use super::*;
use crate::realtime::RealtimeHub;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const MODEL: &str = "gemini-4-hydrogen";

/// Single-node Broker stand-in: launch mutations need a confirmed Broker
/// owner, and this grants every owner acquisition at the expected epoch.
struct FakeBroker {
    cluster: BrokerClusterConfig,
    _operations: std::net::TcpListener,
    accept: JoinHandle<()>,
}

impl FakeBroker {
    async fn start() -> TestResult<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let operations = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let cluster = BrokerClusterConfig::from_single_node(
            listener.local_addr()?,
            operations.local_addr()?,
        )?;
        let accept = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(answer_broker_frame(socket));
            }
        });
        Ok(Self {
            cluster,
            _operations: operations,
            accept,
        })
    }
}

impl Drop for FakeBroker {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

async fn answer_broker_frame(socket: TcpStream) {
    let (read_half, mut write_half) = socket.into_split();
    let mut line = String::new();
    if BufReader::new(read_half)
        .read_line(&mut line)
        .await
        .is_err()
    {
        return;
    }
    let Ok(frame) = serde_json::from_str::<Value>(&line) else {
        return;
    };
    let result = match frame["operation"].as_str() {
        Some("acquire_command_session_owner") => {
            json!({ "owner_epoch": frame["expected_owner_epoch"] })
        }
        Some("authority.record") => json!({ "recorded_revision": frame["revision"] }),
        _ => return,
    };
    let reply = json!({
        "version": 3,
        "request_id": frame["request_id"],
        "ok": true,
        "result": result,
    });
    let _ = write_half.write_all(format!("{reply}\n").as_bytes()).await;
    let _ = write_half.shutdown().await;
}

/// Worktrees may not live under the SSD build root, which is where `TMPDIR`
/// points during tests; follow the integration harness convention.
fn worktree_base() -> PathBuf {
    std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
        .map(PathBuf::from)
        .filter(|path| !path.starts_with("/Volumes/256.SSD/RustBuild"))
        .unwrap_or_else(|| PathBuf::from("/tmp"))
}

fn profile(runtime: &OrchestrationRuntime, name: &str) -> TestResult<AgentProfileId> {
    let preference = ExecutionPreference::new(
        CliEngine::Agy,
        MODEL.to_owned(),
        Some("high".to_owned()),
        Vec::new(),
        None,
    )?;
    let summary = runtime.create_agent_profile_with_execution_preference(
        AgentProfileCreateCommand {
            request_id: Uuid::now_v7(),
            stable_name: name.to_owned(),
            display_name: name.to_owned(),
            preferred_model: Some(MODEL.to_owned()),
            preferred_reasoning: Some("high".to_owned()),
            persona_skill_id: None,
            base_capabilities: vec!["code".to_owned()],
            created_at_ms: 1_000,
        },
        Some(preference),
    )?;
    Ok(AgentProfileId::from_uuid(summary.profile.profile_id)?)
}

fn launch_request(
    request_id: Uuid,
    organization: OrganizationId,
    team_id: Uuid,
    worktree: &FsPath,
) -> TestResult<LaunchAutonomousDagRunRequest> {
    Ok(serde_json::from_value(json!({
        "requestId": request_id,
        "prompt": "Implement the Organization Team slice",
        "count": 4,
        "coordinatorProvider": "agy",
        "coordinatorModelId": MODEL,
        "coordinatorEffect": "high",
        "defaultWorktreePath": worktree,
        "approvalMode": "workspace-write",
        "organizationId": organization.into_uuid(),
        "teamId": team_id
    }))?)
}

/// Register the ACTIVE Workspace scope an Organization is linked to.
fn register_workspace_scope(runtime: &OrchestrationRuntime) -> TestResult<WorkspaceId> {
    let workspace_id = Uuid::now_v7();
    let scope = WorkspaceProjectScope::new(
        workspace_id,
        Uuid::now_v7(),
        1,
        1,
        format!("file:///workspace-{workspace_id}"),
    )?;
    runtime.register_workspace_scope(&ScopeRegistrationCommand::new(
        Uuid::now_v7(),
        0,
        scope,
        1_000,
    )?)?;
    Ok(WorkspaceId::from_uuid(workspace_id))
}

/// Route errors are not `std::error::Error`; keep their debug form.
fn api<T>(result: Result<T, ApiError>) -> TestResult<T> {
    result.map_err(|error| format!("route error: {error:?}").into())
}

fn expect_rejected<T>(reply: DagRunReply<T>, status: StatusCode, code: &str) -> TestResult {
    match reply {
        DagRunReply::DomainRejected(actual, body) => {
            assert_eq!((actual, body.code.as_str()), (status, code));
            Ok(())
        }
        DagRunReply::Success(actual, _) => {
            Err(format!("expected {code}, the launch answered success {actual}").into())
        }
    }
}

/// Swap one joined member for another: the Team revision moves while the
/// roster size, and so the launch payload, stays the same.
fn swap_member(
    runtime: &OrchestrationRuntime,
    team: &OrganizationTeamView,
    incoming: AgentProfileId,
) -> TestResult {
    let organization_id = OrganizationId::from_uuid(team.team().workspace_id().into_uuid())?;
    let team_id = team.team().team_id();
    let removed =
        runtime.remove_organization_team_member(&RemoveOrganizationTeamMemberCommand {
            request_id: Uuid::now_v7(),
            organization_id,
            team_id,
            expected_team_revision: team.team().revision(),
            participation_id: team.members()[1].participation_id(),
            observed_at: TimestampMillis::new(3_000)?,
        })??;
    runtime.add_organization_team_member(&AddOrganizationTeamMemberCommand {
        request_id: Uuid::now_v7(),
        organization_id,
        team_id,
        expected_team_revision: removed.team.team().revision(),
        member: OrganizationTeamMemberInput {
            profile_id: incoming,
            role: None,
            persona_skill_id: None,
        },
        observed_at: TimestampMillis::new(3_001)?,
    })??;
    Ok(())
}

#[tokio::test]
async fn failed_organization_bind_aborts_the_run_and_no_replay_answers_success() -> TestResult {
    let root = std::env::temp_dir().join(format!("org-launch-bind-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&root)?;
    let worktree = worktree_base().join(format!("org-launch-bind-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&worktree)?;
    std::fs::write(worktree.join("README.md"), "baseline\n")?;
    let pg_schema = TestPostgresSchema::create()?;
    let broker = FakeBroker::start().await?;
    let principal =
        AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0x0A)));
    let runtime = OrchestrationRuntime::open_with_broker_cluster(
        &root,
        pg_schema.database_url(),
        broker.cluster,
    )?
    .with_operator_policy(OperatorPolicy::new(vec![principal])?);

    let orchestrator = profile(&runtime, "org-launch-orchestrator")?;
    let members = [
        profile(&runtime, "org-launch-member-0")?,
        profile(&runtime, "org-launch-member-1")?,
        profile(&runtime, "org-launch-member-2")?,
    ];
    let organization = OrganizationId::from_uuid(Uuid::now_v7())?;
    let workspace_id = register_workspace_scope(&runtime)?;
    runtime.create_organization(&CreateOrganizationCommand {
        request_id: Uuid::now_v7(),
        organization_id: organization,
        workspace_id,
        display_name: "Platform Org".to_owned(),
        purpose: "Own the platform roadmap".to_owned(),
        orchestrator_profile_id: orchestrator,
        observed_at: TimestampMillis::new(1_000)?,
    })??;
    let team_id = Uuid::now_v7();
    let team = runtime
        .create_organization_team(&CreateOrganizationTeamCommand {
            request_id: Uuid::now_v7(),
            organization_id: organization,
            team_id,
            name: "Core".to_owned(),
            purpose: "Deliver the core slice".to_owned(),
            max_members: 4,
            members: members[..2]
                .iter()
                .map(|profile_id| OrganizationTeamMemberInput {
                    profile_id: *profile_id,
                    role: None,
                    persona_skill_id: None,
                })
                .collect(),
            observed_at: TimestampMillis::new(2_000)?,
        })??
        .team;

    let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
    // The run Workspace is the one the Organization is linked to.
    let request_id = Uuid::now_v7();
    let Ok(validated) = api(validate_launch_request(
        &state,
        workspace_id,
        request_id,
        launch_request(request_id, organization, team_id, &worktree)?,
    )
    .await)?
    else {
        return Err("launch validation rejected the Organization-staffed launch".into());
    };
    assert_eq!(validated.organization_id, Some(organization));

    // The Team changes after staffing was resolved, so the bind is stale.
    swap_member(&state.runtime, &team, members[2])?;
    let Ok(run) = api(create_standalone_launch_run(&state, principal, &validated).await)? else {
        return Err("run creation rejected".into());
    };
    let Err(rejected) = api(bind_launch_team(&state, principal, &validated, &run).await)? else {
        return Err("a stale Organization staffing bind succeeded".into());
    };
    expect_rejected(rejected, StatusCode::CONFLICT, "STALE_TEAM_REVISION")?;
    let stored = state
        .runtime
        .get_dag_run(workspace_id, run.dag_run_id())??
        .ok_or("aborted run missing")?;
    assert_eq!(stored.state(), DagRunState::Aborted);

    // The first retry replays the run durably; a second one would take the
    // in-memory shortcut if the first had recorded it. Neither succeeds.
    for _ in 0..2 {
        let reply = api(launch_autonomous_dag_run(
            State(state.clone()),
            Path(workspace_id.into_uuid().to_string()),
            Extension(principal),
            Json(launch_request(
                request_id,
                organization,
                team_id,
                &worktree,
            )?),
        )
        .await)?;
        expect_rejected(reply, StatusCode::CONFLICT, "ORG_STAFFING_BIND_INCOMPLETE")?;
    }

    state.stop_admission();
    state.drain().await;
    drop(state);
    drop(broker);
    std::fs::remove_dir_all(worktree)?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn manual_agent_slots_reject_write_files_for_read_only_six_roles_and_disable_synthesizer_subagents()
-> TestResult {
    let catalog = active_model_catalog();
    let resolver = CliExecutableResolver::new()
        .with_codex_binary("/usr/local/bin/codex")
        .with_agy_binary("/usr/local/bin/agy")
        .with_claude_binary("/usr/local/bin/claude");

    for role in ["RESEARCHER", "REVIEWER", "SYNTHESIZER"] {
        let slot: LaunchDagRunAgentSlotWire = serde_json::from_value(json!({
            "role": role,
            "provider": "codex",
            "modelId": "gpt-6.2-astra",
            "effect": "high",
            "objective": "Audit architecture",
            "allowSubagents": true,
            "writeFiles": ["src/lib.rs"]
        }))?;
        let outcome = api(parse_manual_agent_slots(&catalog, &resolver, &[slot], &[]))?;
        let Err(reply) = outcome else {
            return Err(format!("expected {role} with writeFiles to be rejected").into());
        };
        expect_rejected(
            reply,
            StatusCode::CONFLICT,
            "READ_ONLY_ROLE_WRITE_FORBIDDEN",
        )?;
    }

    // Valid read-only slots without writeFiles succeed, with Synthesizer forcing allow_subagents = false.
    let valid_slots: Vec<LaunchDagRunAgentSlotWire> = serde_json::from_value(json!([
        {
            "role": "RESEARCHER",
            "provider": "agy",
            "modelId": "gemini-4-neon",
            "effect": "high",
            "objective": "Gather evidence",
            "allowSubagents": true
        },
        {
            "role": "REVIEWER",
            "provider": "codex",
            "modelId": "gpt-6.2-sol",
            "effect": "xhigh",
            "objective": "Audit diff digest",
            "allowSubagents": true
        },
        {
            "role": "SYNTHESIZER",
            "provider": "claude",
            "modelId": "claude-opus-5-5",
            "effect": "high",
            "objective": "Package final summary",
            "allowSubagents": true
        }
    ]))?;
    let Ok((_, parsed)) = api(parse_manual_agent_slots(
        &catalog,
        &resolver,
        &valid_slots,
        &[],
    ))?
    else {
        return Err("expected valid read-only 6-role slots to succeed".into());
    };
    assert_eq!(parsed.len(), 3);
    assert_eq!(parsed[0].role_kind, DagRunRoleKind::Researcher);
    assert!(parsed[0].allow_subagents);
    assert!(parsed[0].write_files.is_empty());
    assert_eq!(parsed[1].role_kind, DagRunRoleKind::Reviewer);
    assert!(parsed[1].allow_subagents);
    assert_eq!(parsed[2].role_kind, DagRunRoleKind::Synthesizer);
    assert!(
        !parsed[2].allow_subagents,
        "Synthesizer must force allow_subagents = false"
    );
    Ok(())
}

#[test]
fn manual_agent_slots_validate_persona_skill_id_and_reject_malformed_ids() -> TestResult {
    let catalog = active_model_catalog();
    let resolver = CliExecutableResolver::new();

    // Malformed personaSkillId must fail closed at slot parsing.
    let bad_slot: LaunchDagRunAgentSlotWire = serde_json::from_value(json!({
        "role": "WORKER",
        "provider": "codex",
        "modelId": "gpt-6-luna",
        "effect": "high",
        "objective": "Implement order endpoint",
        "personaSkillId": "../etc/passwd"
    }))?;
    assert!(parse_manual_agent_slots(&catalog, &resolver, &[bad_slot], &[]).is_err());

    // Valid personaSkillId parses cleanly onto Coordinator and Worker slots, while blank normalizes to None.
    let slots: Vec<LaunchDagRunAgentSlotWire> = serde_json::from_value(json!([
        {
            "role": "COORDINATOR",
            "provider": "codex",
            "modelId": "gpt-6.2-astra",
            "effect": "high",
            "objective": "Coordinate run",
            "personaSkillId": "persona-quant-ceo"
        },
        {
            "role": "WORKER",
            "provider": "agy",
            "modelId": "gemini-4-neon",
            "effect": "high",
            "objective": "OWNED_FILES: `src/api.rs`\nBuild order API",
            "personaSkillId": "persona-macro-economist"
        },
        {
            "role": "VERIFIER",
            "provider": "codex",
            "modelId": "gpt-6.1-sol",
            "effect": "xhigh",
            "objective": "Verify changes",
            "personaSkillId": "   "
        }
    ]))?;
    let Ok((coord, parsed)) = api(parse_manual_agent_slots(&catalog, &resolver, &slots, &[]))?
    else {
        return Err("expected valid manual slots with personaSkillId to succeed".into());
    };
    let coord = coord.ok_or("missing coordinator override")?;
    assert_eq!(coord.persona_skill_id.as_deref(), Some("persona-quant-ceo"));
    assert_eq!(parsed.len(), 2);
    assert_eq!(
        parsed[0].persona_skill_id.as_deref(),
        Some("persona-macro-economist")
    );
    assert_eq!(parsed[0].write_files, vec!["src/api.rs".to_owned()]);
    assert_eq!(parsed[1].persona_skill_id, None);
    Ok(())
}

fn persona_profile(
    runtime: &OrchestrationRuntime,
    name: &str,
    persona_skill_id: &str,
) -> TestResult<AgentProfileId> {
    let preference = ExecutionPreference::new(
        CliEngine::Agy,
        MODEL.to_owned(),
        Some("high".to_owned()),
        Vec::new(),
        None,
    )?;
    let summary = runtime.create_agent_profile_with_execution_preference(
        AgentProfileCreateCommand {
            request_id: Uuid::now_v7(),
            stable_name: name.to_owned(),
            display_name: name.to_owned(),
            preferred_model: Some(MODEL.to_owned()),
            preferred_reasoning: Some("high".to_owned()),
            persona_skill_id: Some(persona_skill_id.to_owned()),
            base_capabilities: vec!["code".to_owned()],
            created_at_ms: 1_000,
        },
        Some(preference),
    )?;
    Ok(AgentProfileId::from_uuid(summary.profile.profile_id)?)
}

#[tokio::test]
async fn manual_launch_bootstrap_binds_distinct_persona_profiles_sharing_model() -> TestResult {
    let root = std::fs::canonicalize(std::env::temp_dir())?
        .join(format!("persona-bind-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&root)?;
    let worktree = worktree_base().join(format!("persona-bind-wt-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&worktree)?;
    let pg_schema = TestPostgresSchema::create()?;
    let broker = FakeBroker::start().await?;
    let principal =
        AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0x0B)));
    let runtime = OrchestrationRuntime::open_with_broker_cluster(
        &root,
        pg_schema.database_url(),
        broker.cluster,
    )?
    .with_operator_policy(OperatorPolicy::new(vec![principal])?);

    let coord_pid = persona_profile(&runtime, "lead-profile", "persona-lead")?;
    let researcher_pid = persona_profile(&runtime, "spec-a-profile", "persona-specialist-a")?;
    let reviewer_pid = persona_profile(&runtime, "spec-b-profile", "persona-specialist-b")?;
    let workspace_id = register_workspace_scope(&runtime)?;
    let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));

    let request_id = Uuid::now_v7();
    let req: LaunchAutonomousDagRunRequest = serde_json::from_value(json!({
        "requestId": request_id,
        "prompt": "Coordinate multi-specialist task",
        "count": 3,
        "coordinatorProvider": "agy",
        "coordinatorModelId": MODEL,
        "coordinatorEffect": "high",
        "defaultWorktreePath": worktree,
        "approvalMode": "read-only",
        "agentSlots": [
            {
                "role": "COORDINATOR",
                "provider": "agy",
                "modelId": MODEL,
                "effect": "high",
                "objective": "Lead coordination",
                "personaSkillId": "persona-lead"
            },
            {
                "role": "RESEARCHER",
                "provider": "agy",
                "modelId": MODEL,
                "effect": "high",
                "objective": "Analyze track A",
                "personaSkillId": "persona-specialist-a"
            },
            {
                "role": "REVIEWER",
                "provider": "agy",
                "modelId": MODEL,
                "effect": "high",
                "objective": "Review track B",
                "personaSkillId": "persona-specialist-b"
            }
        ]
    }))?;

    let Ok(validated) = api(validate_launch_request(&state, workspace_id, request_id, req).await)?
    else {
        return Err("expected valid multi-specialist launch".into());
    };
    assert_eq!(
        validated.coordinator_persona_skill_id.as_deref(),
        Some("persona-lead")
    );
    let Ok(run) = api(create_standalone_launch_run(&state, principal, &validated).await)? else {
        return Err("run creation rejected".into());
    };
    let Ok((driver_members, _)) = api(bootstrap_launch_roster_and_events(
        &state,
        principal,
        &validated,
        &run,
        Uuid::now_v7(),
    )
    .await)?
    else {
        return Err("roster bootstrap rejected".into());
    };
    let bound: Vec<(&str, AgentProfileId)> = driver_members
        .iter()
        .map(|m| (m.roster_name.as_str(), m.profile_id))
        .collect();
    assert_eq!(
        bound,
        vec![
            ("coordinator", coord_pid),
            ("researcher-1", researcher_pid),
            ("reviewer-1", reviewer_pid),
        ]
    );

    state.stop_admission();
    state.drain().await;
    drop(state);
    drop(broker);
    std::fs::remove_dir_all(worktree)?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn launch_mcp_servers_wire_contract_deserializes_and_rejects_invalid_specs() -> TestResult {
    use heterarchy_orchestration_runtime::execution_supervisor::{
        DagRunMcpAccessClass, DagRunMcpTransport,
    };

    // Exact camelCase wire contract matching Gateway's LaunchDagRunMcpServerSchema.
    let valid_req: LaunchAutonomousDagRunRequest = serde_json::from_value(json!({
        "requestId": Uuid::now_v7(),
        "prompt": "Run autonomous DAG with workspace MCPs",
        "count": 3,
        "coordinatorProvider": "agy",
        "coordinatorModelId": MODEL,
        "coordinatorEffect": "high",
        "defaultWorktreePath": "/var/tmp/wt",
        "mcpServers": [
            {
                "serverId": "alexandria",
                "transport": "stdio",
                "command": "/Users/imhaneul/.local/bin/heterarchy-alexandria-mcp",
                "args": ["--mode", "read-only"],
                "url": null,
                "accessClass": "read_only"
            },
            {
                "serverId": "sky-backcraft",
                "transport": "streamable_http",
                "command": null,
                "args": null,
                "url": "http://127.0.0.1:8787/mcp",
                "accessClass": "WRITE_CAPABLE"
            }
        ]
    }))?;
    let parsed = parse_launch_mcp_servers(&valid_req.mcp_servers, None)
        .map_err(|err| format!("expected valid mcpServers: {err}"))?;
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].server_id, "alexandria");
    assert_eq!(parsed[0].access_class, DagRunMcpAccessClass::ReadOnly);
    assert_eq!(
        parsed[0].transport,
        DagRunMcpTransport::Stdio {
            command: "/Users/imhaneul/.local/bin/heterarchy-alexandria-mcp".to_owned(),
            args: vec!["--mode".to_owned(), "read-only".to_owned()],
        }
    );
    assert_eq!(parsed[1].server_id, "sky-backcraft");
    assert_eq!(parsed[1].access_class, DagRunMcpAccessClass::WriteCapable);
    assert_eq!(
        parsed[1].transport,
        DagRunMcpTransport::StreamableHttp {
            url: "http://127.0.0.1:8787/mcp".to_owned(),
        }
    );

    // Omitting mcpServers stays backward compatible and serializes without the key.
    let legacy_req: LaunchAutonomousDagRunRequest = serde_json::from_value(json!({
        "requestId": Uuid::now_v7(),
        "prompt": "Legacy launch without mcpServers",
        "count": 2,
        "coordinatorProvider": "codex",
        "coordinatorModelId": MODEL,
        "coordinatorEffect": "high",
        "defaultWorktreePath": "/var/tmp/wt"
    }))?;
    assert!(legacy_req.mcp_servers.is_empty());
    let serialized = serde_json::to_value(&legacy_req)?;
    assert!(serialized.get("mcpServers").is_none());

    // deny_unknown_fields rejects unexpected keys on LaunchDagRunMcpServerWire.
    assert!(
        serde_json::from_value::<LaunchDagRunMcpServerWire>(json!({
            "serverId": "alexandria",
            "transport": "streamable_http",
            "url": "http://127.0.0.1:8787/mcp",
            "accessClass": "read_only",
            "unexpectedSecret": "nope"
        }))
        .is_err()
    );

    // Fail-closed rejections: SSD command, duplicate ID, >16 servers.
    let ssd_wire = vec![LaunchDagRunMcpServerWire {
        server_id: "bad-ssd".to_owned(),
        transport: "stdio".to_owned(),
        command: Some("/Volumes/256.SSD/RustBuild/bin/mcp".to_owned()),
        args: Vec::new(),
        url: None,
        access_class: "read_only".to_owned(),
    }];
    assert!(parse_launch_mcp_servers(&ssd_wire, None).is_err());

    let dup_wire = vec![
        LaunchDagRunMcpServerWire {
            server_id: "alexandria".to_owned(),
            transport: "streamable_http".to_owned(),
            command: None,
            args: Vec::new(),
            url: Some("http://127.0.0.1:8787/mcp".to_owned()),
            access_class: "read_only".to_owned(),
        },
        LaunchDagRunMcpServerWire {
            server_id: "alexandria".to_owned(),
            transport: "streamable_http".to_owned(),
            command: None,
            args: Vec::new(),
            url: Some("http://127.0.0.1:8788/mcp".to_owned()),
            access_class: "read_only".to_owned(),
        },
    ];
    assert!(parse_launch_mcp_servers(&dup_wire, None).is_err());

    let too_many_wire: Vec<LaunchDagRunMcpServerWire> = (0..17)
        .map(|idx| LaunchDagRunMcpServerWire {
            server_id: format!("srv-{idx}"),
            transport: "streamable_http".to_owned(),
            command: None,
            args: Vec::new(),
            url: Some(format!("http://127.0.0.1:87{idx:02}/mcp")),
            access_class: "read_only".to_owned(),
        })
        .collect();
    assert!(parse_launch_mcp_servers(&too_many_wire, None).is_err());
    Ok(())
}

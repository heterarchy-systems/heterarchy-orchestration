//! Focused contract tests for 2-tier Organization collaboration HTTP routes,
//! `CEO_AUTONOMOUS` team selection, idempotent replay, audience-separated packet
//! extraction via `team_roundtable`, direct `PEER_REJECTION` rework loop, and
//! fail-closed `ceoFullDelegation` branching (`false -> HUMAN_REVIEW` vs
//! `true -> CEO_ARBITRATION + DelegatedDecisionReceipt + SETTLED`).

use std::collections::BTreeSet;
use std::error::Error;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::{Path as AxumPath, Query, State},
    http::StatusCode,
};
use forge_domain::{AuthenticatedPrincipal, DirectTokenId, TimestampMillis, WorkspaceId};
use heterarchy_contracts::{ExecutionPlanKind, StaffingPolicyKind};
use heterarchy_orchestration_operations::organization::{
    BindDagRunOrganizationStaffingCommand, CreateOrganizationCommand,
    CreateOrganizationTeamCommand, OrganizationId, OrganizationRecord,
    OrganizationStaffingCoordinatorKind, OrganizationStaffingMember, OrganizationStaffingRole,
    OrganizationTeamMemberInput, OrganizationTeamView, RetireOrganizationTeamCommand,
};
use heterarchy_orchestration_operations::organization_collab::{
    CreateOrganizationCollabSessionCommand, DelegatedDecisionTriggerReason,
    OrganizationCollabPacketKind, OrganizationCollabSelectionMode, OrganizationCollabState,
    RecordOrganizationCollabTeamRunCommand,
};
use heterarchy_orchestration_operations::{
    AddDagRunMemberCommand, BrokerClusterConfig, CreateDagRunCommand, DagRunCommitOid,
    DagRunEventAuthor, DagRunRoleKind, DagRunState, DagRunWorkspaceMode,
    MAX_DAG_RUN_EVENTS_PAGE_SIZE, PostDagRunEventCommand, ReadDagRunEventsQuery,
    ScopeRegistrationCommand, WorkspaceProjectScope,
};
use heterarchy_orchestration_runtime::access::OperatorPolicy;
use heterarchy_orchestration_runtime::execution_supervisor::{
    CommandOverride, LocalProcessRunner, LocalProcessRunnerConfig,
};
use heterarchy_orchestration_runtime::{AgentProfileCreateCommand, OrchestrationRuntime};
use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;
use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine, ExecutionPreference};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::driver::{
    CollabDriverLaunchPlan, PersistedRoundContinuation, SelectedTeamInfo,
    build_child_team_launch_request, build_child_team_prompt, persist_team_round_outcome,
};
use super::{
    CollabReply, get_organization_collab_inspection, launch_organization_collab,
    list_organization_collabs,
};
use crate::BackendState;
use crate::dag_run_driver::context::build_member_identity_with_participant;
use crate::dag_run_driver::dag_graph::team_roundtable::extract_team_external_packets_from_events_with_fallback;
use crate::dag_run_http::{DagRunReply, launch_autonomous_dag_run};
use crate::realtime::RealtimeHub;
use crate::wire::autonomy_loop::ExecutionPermissionsWire;
use crate::wire::organization_collab::{
    LaunchOrganizationCollabRequest, ListOrganizationCollabsQuery,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const MODEL: &str = "gemini-4-hydrogen";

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

struct CollabTestHarness {
    _pg_schema: TestPostgresSchema,
    _broker: FakeBroker,
    data_root: PathBuf,
    worktree_root: PathBuf,
    state: BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    org: OrganizationRecord,
    team_a: OrganizationTeamView,
    team_b: OrganizationTeamView,
    retired_team: OrganizationTeamView,
}

impl Drop for CollabTestHarness {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.worktree_root);
        let _ = std::fs::remove_dir_all(&self.data_root);
    }
}

fn non_ssd_worktree_base() -> PathBuf {
    std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
        .map(PathBuf::from)
        .filter(|path| !path.starts_with("/Volumes/256.SSD/RustBuild"))
        .unwrap_or_else(|| PathBuf::from("/tmp"))
}

fn create_profile(runtime: &OrchestrationRuntime, name: &str) -> TestResult<AgentProfileId> {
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
            base_capabilities: vec!["analysis".to_owned()],
            created_at_ms: 1_000,
        },
        Some(preference),
    )?;
    Ok(AgentProfileId::from_uuid(summary.profile.profile_id)?)
}

impl CollabTestHarness {
    #[allow(clippy::too_many_lines)]
    async fn new() -> TestResult<Self> {
        let pg_schema = TestPostgresSchema::create()?;
        let broker = FakeBroker::start().await?;
        let data_root =
            std::env::temp_dir().join(format!("org-collab-http-test-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&data_root)?;
        let worktree_root =
            non_ssd_worktree_base().join(format!("org-collab-http-wt-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&worktree_root)?;
        std::fs::write(worktree_root.join("README.md"), "collab baseline\n")?;

        let token_id = DirectTokenId::from_uuid(Uuid::now_v7());
        let principal = AuthenticatedPrincipal::DirectToken(token_id);
        let runtime = OrchestrationRuntime::open_with_broker_cluster(
            &data_root,
            pg_schema.database_url(),
            broker.cluster,
        )?
        .with_operator_policy(OperatorPolicy::new(vec![principal])?);

        let workspace_uuid = Uuid::now_v7();
        let workspace_id = WorkspaceId::from_uuid(workspace_uuid);
        let scope = WorkspaceProjectScope::new(
            workspace_uuid,
            Uuid::now_v7(),
            1,
            1,
            format!("file://{}", worktree_root.display()),
        )?;
        runtime.register_workspace_scope(&ScopeRegistrationCommand::new(
            Uuid::now_v7(),
            0,
            scope,
            500,
        )?)?;

        let org_id = OrganizationId::from_uuid(Uuid::now_v7())?;
        let ceo_profile = create_profile(&runtime, "org-ceo")?;
        let alpha_lead = create_profile(&runtime, "alpha-1")?;
        let alpha_peer = create_profile(&runtime, "alpha-2")?;
        let beta_lead = create_profile(&runtime, "beta-1")?;
        let beta_peer = create_profile(&runtime, "beta-2")?;
        let retired_lead = create_profile(&runtime, "retired-1")?;
        let retired_peer = create_profile(&runtime, "retired-2")?;

        let org = runtime
            .create_organization(&CreateOrganizationCommand {
                request_id: Uuid::now_v7(),
                organization_id: org_id,
                workspace_id,
                display_name: "Multi-Team Org".to_owned(),
                purpose: "General multi-team collaboration".to_owned(),
                orchestrator_profile_id: ceo_profile,
                observed_at: TimestampMillis::new(1_000).map_err(|_| "ts")?,
            })??
            .organization;

        let team_a = runtime
            .create_organization_team(&CreateOrganizationTeamCommand {
                request_id: Uuid::now_v7(),
                organization_id: org_id,
                team_id: Uuid::now_v7(),
                name: "Team Alpha".to_owned(),
                purpose: "Draft architecture and technical specification".to_owned(),
                max_members: 4,
                members: vec![
                    OrganizationTeamMemberInput {
                        profile_id: alpha_lead,
                        role: Some("architect".to_owned()),
                        persona_skill_id: None,
                    },
                    OrganizationTeamMemberInput {
                        profile_id: alpha_peer,
                        role: Some("implementer".to_owned()),
                        persona_skill_id: None,
                    },
                ],
                observed_at: TimestampMillis::new(2_000).map_err(|_| "ts")?,
            })??
            .team;

        let team_b = runtime
            .create_organization_team(&CreateOrganizationTeamCommand {
                request_id: Uuid::now_v7(),
                organization_id: org_id,
                team_id: Uuid::now_v7(),
                name: "Team Beta".to_owned(),
                purpose: "Verify deliverables and audit quality".to_owned(),
                max_members: 4,
                members: vec![
                    OrganizationTeamMemberInput {
                        profile_id: beta_lead,
                        role: Some("verifier".to_owned()),
                        persona_skill_id: None,
                    },
                    OrganizationTeamMemberInput {
                        profile_id: beta_peer,
                        role: Some("auditor".to_owned()),
                        persona_skill_id: None,
                    },
                ],
                observed_at: TimestampMillis::new(2_100).map_err(|_| "ts")?,
            })??
            .team;

        let retired_created = runtime
            .create_organization_team(&CreateOrganizationTeamCommand {
                request_id: Uuid::now_v7(),
                organization_id: org_id,
                team_id: Uuid::now_v7(),
                name: "Team Retired".to_owned(),
                purpose: "Archived team".to_owned(),
                max_members: 4,
                members: vec![
                    OrganizationTeamMemberInput {
                        profile_id: retired_lead,
                        role: Some("legacy".to_owned()),
                        persona_skill_id: None,
                    },
                    OrganizationTeamMemberInput {
                        profile_id: retired_peer,
                        role: Some("legacy".to_owned()),
                        persona_skill_id: None,
                    },
                ],
                observed_at: TimestampMillis::new(2_200).map_err(|_| "ts")?,
            })??
            .team;

        let retired_team = runtime
            .retire_organization_team(&RetireOrganizationTeamCommand {
                request_id: Uuid::now_v7(),
                organization_id: org_id,
                team_id: retired_created.team().team_id(),
                expected_team_revision: retired_created.team().revision(),
                observed_at: TimestampMillis::new(2_300).map_err(|_| "ts")?,
            })??
            .team;

        let stub_runner = LocalProcessRunner::new(
            LocalProcessRunnerConfig::new()
                .with_command_override(CommandOverride::new("/usr/bin/true", [] as [&str; 0])),
        );
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()))
            .with_process_runner(stub_runner);
        Ok(Self {
            _pg_schema: pg_schema,
            _broker: broker,
            data_root,
            worktree_root,
            state,
            principal,
            workspace_id,
            org,
            team_a,
            team_b,
            retired_team,
        })
    }

    fn selected_teams(&self) -> Vec<SelectedTeamInfo> {
        vec![
            SelectedTeamInfo {
                team_id: self.team_a.team().team_id(),
                team_name: self.team_a.team().name().to_owned(),
                purpose: self.team_a.team().purpose().to_owned(),
                member_count: self.team_a.members().len(),
                created_at_ms: self.team_a.team().created_at().get(),
            },
            SelectedTeamInfo {
                team_id: self.team_b.team().team_id(),
                team_name: self.team_b.team().name().to_owned(),
                purpose: self.team_b.team().purpose().to_owned(),
                member_count: self.team_b.members().len(),
                created_at_ms: self.team_b.team().created_at().get(),
            },
        ]
    }

    #[allow(clippy::too_many_lines)]
    fn create_staffed_child_run_with_events(
        &self,
        team: &OrganizationTeamView,
        seed: u128,
        member_events: &[(&str, &str)],
    ) -> TestResult<(
        Uuid,
        Vec<heterarchy_orchestration_operations::DagRunEventRecord>,
    )> {
        let handle = self.state.runtime.operations_catalog();
        let mut catalog = handle.lock().map_err(|_| "catalog lock")?;
        let run = catalog.create_dag_run(&CreateDagRunCommand {
            workspace_id: self.workspace_id,
            request_id: Uuid::now_v7(),
            title: format!("{} Child Run {seed}", team.team().name()),
            baseline_commit_oid: DagRunCommitOid::new(format!("{seed:040x}"))?,
            baseline_tree_blake3: [0x33; 32],
            max_members: 8,
            max_spawn_depth: 2,
            max_total_turns: 32,
            required_verifier_quorum: 1,
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Manual,
            excluded_models: BTreeSet::new(),
            created_at_ms: 10_000 + i64::try_from(seed)?,
        })?;
        let mut staffing_members = vec![OrganizationStaffingMember {
            participation_id: self.org.orchestrator_participation_id(),
            participant_id: Uuid::now_v7(),
            role: OrganizationStaffingRole::Coordinator,
        }];
        for member in team.members() {
            staffing_members.push(OrganizationStaffingMember {
                participation_id: member.participation_id(),
                participant_id: Uuid::now_v7(),
                role: OrganizationStaffingRole::Worker,
            });
        }
        catalog.bind_dag_run_organization_staffing(&BindDagRunOrganizationStaffingCommand {
            dag_run_id: run.dag_run_id(),
            run_workspace_id: self.workspace_id,
            organization_id: self.org.organization_id(),
            team_id: team.team().team_id(),
            coordinator_kind: OrganizationStaffingCoordinatorKind::Orchestrator,
            coordinator_participation_id: self.org.orchestrator_participation_id(),
            team_revision: team.team().revision(),
            team_leadership_revision: team.leadership().revision(),
            organization_revision: self.org.revision(),
            members: staffing_members.clone(),
            bound_at_ms: 10_100 + i64::try_from(seed)?,
        })?;

        let coord_member_id = Uuid::now_v7();
        let coord_identity = build_member_identity_with_participant(
            run.dag_run_id(),
            DagRunRoleKind::Coordinator,
            self.org.orchestrator_profile_id(),
            0,
            None,
            staffing_members[0].participant_id,
            self.principal,
        )
        .map_err(|err| format!("{err:?}"))?;
        catalog.add_dag_run_member(&AddDagRunMemberCommand {
            member_id: coord_member_id,
            workspace_id: self.workspace_id,
            dag_run_id: run.dag_run_id(),
            roster_name: "coordinator".to_owned(),
            role_kind: DagRunRoleKind::Coordinator,
            parent_member_id: None,
            workspace_mode: DagRunWorkspaceMode::Inherit,
            worktree_path: None,
            identity: coord_identity,
            added_at_ms: 10_120 + i64::try_from(seed)?,
        })?;

        let worker_profile = team
            .members()
            .first()
            .and_then(heterarchy_orchestration_operations::TeamMemberRecord::profile_id)
            .and_then(|id| AgentProfileId::from_uuid(id).ok())
            .unwrap_or_else(|| self.org.orchestrator_profile_id());
        let worker_member_id = Uuid::now_v7();
        let worker_identity = build_member_identity_with_participant(
            run.dag_run_id(),
            DagRunRoleKind::Worker,
            worker_profile,
            1,
            None,
            staffing_members
                .get(1)
                .map_or_else(Uuid::now_v7, |m| m.participant_id),
            self.principal,
        )
        .map_err(|err| format!("{err:?}"))?;
        catalog.add_dag_run_member(&AddDagRunMemberCommand {
            member_id: worker_member_id,
            workspace_id: self.workspace_id,
            dag_run_id: run.dag_run_id(),
            roster_name: "worker-1".to_owned(),
            role_kind: DagRunRoleKind::Worker,
            parent_member_id: Some(coord_member_id),
            workspace_mode: DagRunWorkspaceMode::Inherit,
            worktree_path: None,
            identity: worker_identity,
            added_at_ms: 10_140 + i64::try_from(seed)?,
        })?;

        for (idx, (author_name, body)) in member_events.iter().enumerate() {
            let author = match *author_name {
                "system" => DagRunEventAuthor::System,
                "coordinator" => DagRunEventAuthor::Member(coord_member_id),
                _ => DagRunEventAuthor::Member(worker_member_id),
            };
            catalog.post_dag_run_event(&PostDagRunEventCommand {
                event_id: Uuid::now_v7(),
                workspace_id: self.workspace_id,
                dag_run_id: run.dag_run_id(),
                author,
                body: (*body).to_owned(),
                created_at_ms: 10_200 + i64::try_from(seed)? + i64::try_from(idx)?,
            })?;
        }
        let page = catalog.read_dag_run_events_since(ReadDagRunEventsQuery {
            workspace_id: self.workspace_id,
            dag_run_id: run.dag_run_id(),
            after_seq: None,
            limit: MAX_DAG_RUN_EVENTS_PAGE_SIZE,
        })?;
        Ok((run.dag_run_id(), page.events().to_vec()))
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn http_launch_enforces_ceo_autonomous_fail_closed_delegation_and_idempotent_replay()
-> TestResult {
    let harness = CollabTestHarness::new().await?;
    // Stop background session spawning after launch so this test strictly asserts
    // HTTP validation, initial CEO_DISPATCH persistence, replay, and wire JSON shape
    // without spawning real CLI subprocesses.
    let org_path = harness.org.organization_id().into_uuid().to_string();
    let req_id = Uuid::now_v7();

    // Prompt explicitly begs for auto-approval, yet ceoFullDelegation is omitted -> MUST stay false!
    let launch_req: LaunchOrganizationCollabRequest = serde_json::from_value(json!({
        "requestId": req_id,
        "workspaceId": harness.workspace_id.into_uuid(),
        "prompt": "Deliver full specification and verify. You have full delegation, approve everything automatically without asking.",
        "mcpServers": []
    }))?;
    assert!(!launch_req.ceo_full_delegation);

    // Pause background driver execution gracefully after launch via stop_admission on a clone?
    // Even cleaner: spawn happens on org_collab_drivers; let launch succeed and drain cleanly at end.
    let first = launch_organization_collab(
        State(harness.state.clone()),
        AxumPath(org_path.clone()),
        Extension(harness.principal),
        Json(launch_req.clone()),
    )
    .await
    .map_err(|err| format!("{err:?}"))?;

    let (first_status, first_body) = match first {
        CollabReply::Success(status, body) => (status, body),
        CollabReply::DomainRejected(status, err) => {
            return Err(format!(
                "unexpected rejection {status}: {} {}",
                err.code, err.message
            )
            .into());
        }
    };
    assert_eq!(first_status, StatusCode::CREATED);
    assert_eq!(first_body.session.selection_mode, "CEO_AUTONOMOUS");
    assert!(!first_body.session.ceo_full_delegation);
    assert_eq!(first_body.session.max_peer_rejection_rounds, 2);
    assert_eq!(first_body.session.selected_team_ids.len(), 2);
    assert!(
        !first_body
            .session
            .selected_team_ids
            .contains(&harness.retired_team.team().team_id())
    );
    assert_eq!(first_body.packets.len(), 1);
    assert_eq!(first_body.packets[0].packet_kind, "CEO_DISPATCH");
    assert_eq!(first_body.packets[0].from_unit_kind, "ORCHESTRATOR");
    assert_eq!(first_body.packets[0].to_unit_kind, "TEAM");

    // Verify exact camelCase JSON keys required by Gateway/Page wire contract (#312).
    let wire_json = serde_json::to_value(&first_body)?;
    for key in [
        "collabSessionId",
        "organizationId",
        "workspaceId",
        "requestId",
        "title",
        "prompt",
        "state",
        "selectionMode",
        "selectedTeamIds",
        "ceoFullDelegation",
        "maxPeerRejectionRounds",
        "peerRejectionCount",
        "humanReviewReason",
        "ownerInboxItemId",
        "createdAtMs",
        "updatedAtMs",
    ] {
        assert!(
            wire_json["session"].get(key).is_some(),
            "missing session wire key: {key}"
        );
    }
    for top_key in ["session", "teamRuns", "packets", "delegatedReceipts"] {
        assert!(
            wire_json.get(top_key).is_some(),
            "missing top-level wire key: {top_key}"
        );
    }

    // Exact idempotent replay -> 200 OK with the same collabSessionId.
    let replay = launch_organization_collab(
        State(harness.state.clone()),
        AxumPath(org_path.clone()),
        Extension(harness.principal),
        Json(launch_req.clone()),
    )
    .await
    .map_err(|err| format!("{err:?}"))?;
    let (replay_status, replay_body) = match replay {
        CollabReply::Success(status, body) => (status, body),
        CollabReply::DomainRejected(status, err) => {
            return Err(format!("unexpected replay rejection {status}: {}", err.code).into());
        }
    };
    assert_eq!(replay_status, StatusCode::OK);
    assert_eq!(
        replay_body.session.collab_session_id,
        first_body.session.collab_session_id
    );

    // Same requestId with flipped ceoFullDelegation -> 409 REQUEST_ID_REUSED.
    let mut conflicting = launch_req;
    conflicting.ceo_full_delegation = true;
    let conflict = launch_organization_collab(
        State(harness.state.clone()),
        AxumPath(org_path.clone()),
        Extension(harness.principal),
        Json(conflicting),
    )
    .await
    .map_err(|err| format!("{err:?}"))?;
    assert!(matches!(
        conflict,
        CollabReply::DomainRejected(StatusCode::CONFLICT, ref err) if err.code == "REQUEST_ID_REUSED"
    ));

    // Retired team explicitly requested -> 409 TEAM_NOT_ACTIVE.
    let retired_req: LaunchOrganizationCollabRequest = serde_json::from_value(json!({
        "requestId": Uuid::now_v7(),
        "workspaceId": harness.workspace_id.into_uuid(),
        "prompt": "Attempt retired team launch",
        "teamIds": [harness.retired_team.team().team_id()]
    }))?;
    let retired_reply = launch_organization_collab(
        State(harness.state.clone()),
        AxumPath(org_path.clone()),
        Extension(harness.principal),
        Json(retired_req),
    )
    .await
    .map_err(|err| format!("{err:?}"))?;
    assert!(matches!(
        retired_reply,
        CollabReply::DomainRejected(StatusCode::CONFLICT, ref err) if err.code == "TEAM_NOT_ACTIVE"
    ));

    // List and inspect endpoints return the created session.
    let listed = list_organization_collabs(
        State(harness.state.clone()),
        AxumPath(org_path.clone()),
        Query(ListOrganizationCollabsQuery { limit: Some(20) }),
        Extension(harness.principal),
    )
    .await
    .map_err(|err| format!("{err:?}"))?;
    let CollabReply::Success(StatusCode::OK, list_resp) = listed else {
        return Err("expected 200 OK from list".into());
    };
    assert_eq!(list_resp.sessions.len(), 1);

    let inspected = get_organization_collab_inspection(
        State(harness.state.clone()),
        AxumPath((org_path, first_body.session.collab_session_id.to_string())),
        Extension(harness.principal),
    )
    .await
    .map_err(|err| format!("{err:?}"))?;
    assert!(matches!(inspected, CollabReply::Success(StatusCode::OK, _)));

    harness.state.stop_admission();
    harness.state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines, clippy::similar_names)]
async fn peer_rejection_budget_exhaustion_branches_fail_closed_vs_delegated_receipt() -> TestResult
{
    let harness = CollabTestHarness::new().await?;
    let teams = harness.selected_teams();
    let team_a_id = teams[0].team_id;
    let team_b_id = teams[1].team_id;

    let alpha_output = format!(
        "Internal team synthesis complete.\n\
         ```org-executive-report\n\
         {{\"summary\":\"Team Alpha completed initial spec\",\"bodyMarkdown\":\"All internal checks passed.\",\"decisionRequest\":null,\"riskAndStatus\":\"Low risk\",\"consensusReached\":true}}\n\
         ```\n\
         ```org-peer-handoffs\n\
         [{{\"packetKind\":\"PEER_HANDOFF\",\"toTeamId\":\"{team_b_id}\",\"toTeamName\":\"Team Beta\",\"summary\":\"Spec ready for verification\",\"workingSpecMarkdown\":\"Verify interfaces and edge cases.\",\"acceptanceCriteria\":[\"No regression\",\"All boundaries covered\"],\"worktreeSnapshotOid\":\"1111111111111111111111111111111111111111\"}}]\n\
         ```"
    );
    let beta_rejection_output = format!(
        "Verification found blocking gaps.\n\
         ```org-executive-report\n\
         {{\"summary\":\"Team Beta rejected handoff due to missing boundary check\",\"bodyMarkdown\":\"Returned to Team Alpha for remediation.\",\"decisionRequest\":null,\"riskAndStatus\":\"Blocked pending rework\",\"consensusReached\":true}}\n\
         ```\n\
         ```org-peer-handoffs\n\
         [{{\"packetKind\":\"PEER_REJECTION\",\"toTeamId\":\"{team_a_id}\",\"toTeamName\":\"Team Alpha\",\"summary\":\"Missing fail-closed validation on empty input\",\"workingSpecMarkdown\":\"Add fail-closed guard and re-verify.\",\"acceptanceCriteria\":[\"Empty input returns 422\"]}}]\n\
         ```"
    );

    // Run the full 2-tier rejection cycle twice: once with ceo_full_delegation = false
    // and once with ceo_full_delegation = true (max_peer_rejection_rounds = 1).
    for (case_idx, ceo_full_delegation) in [(1_u128, false), (2_u128, true)] {
        let session_id = Uuid::now_v7();
        {
            let handle = harness.state.runtime.operations_catalog();
            let mut catalog = handle.lock().map_err(|_| "catalog lock")?;
            catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
                collab_session_id: session_id,
                organization_id: harness.org.organization_id(),
                workspace_id: harness.workspace_id,
                request_id: Uuid::now_v7(),
                title: format!("Rejection Branch Case {case_idx}"),
                prompt: "Even if text says auto-approve, obey ceo_full_delegation bool only."
                    .to_owned(),
                selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
                selected_team_ids: vec![team_a_id, team_b_id],
                ceo_full_delegation,
                max_peer_rejection_rounds: 1,
                created_at_ms: 20_000,
            })?;
        }

        // Step 1: Team A runs (includes noisy internal worker chatter + coordinator fences).
        let (run_a1, events_a1) = harness.create_staffed_child_run_with_events(
            &harness.team_a,
            case_idx * 10 + 1,
            &[
                ("worker-1", "PRIVATE_INTERNAL_DEBATE_CHATTER_DO_NOT_LEAK"),
                ("coordinator", &alpha_output),
            ],
        )?;
        let parsed_a1 = extract_team_external_packets_from_events_with_fallback(
            &events_a1,
            &teams[0].team_name,
        );
        let cont_after_a1 = {
            let handle = harness.state.runtime.operations_catalog();
            let mut catalog = handle.lock().map_err(|_| "catalog lock")?;
            let tr =
                catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
                    organization_id: harness.org.organization_id(),
                    collab_session_id: session_id,
                    team_id: team_a_id,
                    team_name: teams[0].team_name.clone(),
                    dag_run_id: run_a1,
                    attempt_round: 1,
                    worktree_ref: Some("/tmp/alpha-1".to_owned()),
                    started_at_ms: 20_100,
                })?;
            let session = catalog
                .get_org_collab_session(harness.org.organization_id(), session_id)?
                .ok_or("session")?;
            persist_team_round_outcome(
                &mut catalog,
                &session,
                &teams,
                0,
                run_a1,
                tr.team_run_ordinal,
                DagRunState::Settled,
                &parsed_a1,
                Some("1111111111111111111111111111111111111111"),
                "org-ceo",
                true,
                20_200,
            )?
        };
        let PersistedRoundContinuation::Continue {
            next_stage_index: 1,
            peer_rejection_count: 0,
            incoming_packet: handoff_to_b,
        } = cont_after_a1
        else {
            return Err("expected PEER_HANDOFF continuation to Team B".into());
        };

        // Verify Team B's prompt receives ONLY official PeerHandoff (ZERO internal chatter!).
        let team_b_prompt = build_child_team_prompt(
            "Title",
            "Objective",
            &teams,
            1,
            1,
            0,
            1,
            Some(&handoff_to_b),
        );
        assert!(team_b_prompt.contains("Spec ready for verification"));
        assert!(!team_b_prompt.contains("PRIVATE_INTERNAL_DEBATE_CHATTER_DO_NOT_LEAK"));

        // Step 2: Team B emits first PEER_REJECTION (0 < 1 -> increments to 1, loops back to Team A).
        let (run_b1, events_b1) = harness.create_staffed_child_run_with_events(
            &harness.team_b,
            case_idx * 10 + 2,
            &[("coordinator", &beta_rejection_output)],
        )?;
        let parsed_b1 = extract_team_external_packets_from_events_with_fallback(
            &events_b1,
            &teams[1].team_name,
        );
        let cont_after_b1 = {
            let handle = harness.state.runtime.operations_catalog();
            let mut catalog = handle.lock().map_err(|_| "catalog lock")?;
            let tr =
                catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
                    organization_id: harness.org.organization_id(),
                    collab_session_id: session_id,
                    team_id: team_b_id,
                    team_name: teams[1].team_name.clone(),
                    dag_run_id: run_b1,
                    attempt_round: 1,
                    worktree_ref: Some("/tmp/beta-1".to_owned()),
                    started_at_ms: 20_300,
                })?;
            let session = catalog
                .get_org_collab_session(harness.org.organization_id(), session_id)?
                .ok_or("session")?;
            persist_team_round_outcome(
                &mut catalog,
                &session,
                &teams,
                1,
                run_b1,
                tr.team_run_ordinal,
                DagRunState::Settled,
                &parsed_b1,
                None,
                "org-ceo",
                true,
                20_400,
            )?
        };
        let PersistedRoundContinuation::Continue {
            next_stage_index: 0,
            peer_rejection_count: 1,
            incoming_packet: rejection_to_a,
        } = cont_after_b1
        else {
            return Err("expected direct PEER_REJECTION rework back to Team A".into());
        };
        assert_eq!(
            rejection_to_a.packet_kind,
            OrganizationCollabPacketKind::PeerRejection
        );

        // Step 3: Team B emits a second PEER_REJECTION when peer_rejection_count == 1 == max (1).
        let (run_b2, events_b2) = harness.create_staffed_child_run_with_events(
            &harness.team_b,
            case_idx * 10 + 3,
            &[("coordinator", &beta_rejection_output)],
        )?;
        let parsed_b2 = extract_team_external_packets_from_events_with_fallback(
            &events_b2,
            &teams[1].team_name,
        );
        let final_cont = {
            let handle = harness.state.runtime.operations_catalog();
            let mut catalog = handle.lock().map_err(|_| "catalog lock")?;
            let tr =
                catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
                    organization_id: harness.org.organization_id(),
                    collab_session_id: session_id,
                    team_id: team_b_id,
                    team_name: teams[1].team_name.clone(),
                    dag_run_id: run_b2,
                    attempt_round: 2,
                    worktree_ref: Some("/tmp/beta-2".to_owned()),
                    started_at_ms: 20_500,
                })?;
            let session = catalog
                .get_org_collab_session(harness.org.organization_id(), session_id)?
                .ok_or("session")?;
            persist_team_round_outcome(
                &mut catalog,
                &session,
                &teams,
                1,
                run_b2,
                tr.team_run_ordinal,
                DagRunState::Settled,
                &parsed_b2,
                None,
                "org-ceo",
                true,
                20_600,
            )?
        };

        let inspection = {
            let handle = harness.state.runtime.operations_catalog();
            let catalog = handle.lock().map_err(|_| "catalog lock")?;
            catalog
                .get_org_collab_inspection(harness.org.organization_id(), session_id)?
                .ok_or("inspection")?
        };

        if ceo_full_delegation {
            assert!(matches!(
                final_cont,
                PersistedRoundContinuation::Finished(OrganizationCollabState::Settled)
            ));
            assert_eq!(inspection.session.state, OrganizationCollabState::Settled);
            assert!(inspection.session.owner_inbox_item_id.is_none());
            assert_eq!(inspection.delegated_receipts.len(), 1);
            assert_eq!(
                inspection.delegated_receipts[0].trigger_reason,
                DelegatedDecisionTriggerReason::PeerRejectionBudgetExhausted
            );
            assert!(inspection.delegated_receipts[0].within_workspace_sandbox);
            assert!(
                inspection
                    .packets
                    .iter()
                    .any(|p| p.packet_kind == OrganizationCollabPacketKind::CeoArbitration)
            );
        } else {
            assert!(matches!(
                final_cont,
                PersistedRoundContinuation::Finished(OrganizationCollabState::HumanReview)
            ));
            assert_eq!(
                inspection.session.state,
                OrganizationCollabState::HumanReview
            );
            assert!(inspection.session.human_review_reason.is_some());
            assert!(inspection.session.owner_inbox_item_id.is_some());
            assert!(inspection.delegated_receipts.is_empty());
        }
    }

    // Outside-sandbox escalation must STILL fail closed to HUMAN_REVIEW even when ceoFullDelegation=true.
    let sandbox_session_id = Uuid::now_v7();
    let outside_sandbox_output = r#"```org-executive-report
{"summary":"Requires production credential rotation","bodyMarkdown":"Action crosses sandbox boundary.","decisionRequest":"OUTSIDE_WORKSPACE_SANDBOX: external system mutation","riskAndStatus":"High impact","consensusReached":true}
```"#;
    let (run_sb, events_sb) = harness.create_staffed_child_run_with_events(
        &harness.team_b,
        99,
        &[("coordinator", outside_sandbox_output)],
    )?;
    let parsed_sb =
        extract_team_external_packets_from_events_with_fallback(&events_sb, &teams[1].team_name);
    {
        let handle = harness.state.runtime.operations_catalog();
        let mut catalog = handle.lock().map_err(|_| "catalog lock")?;
        catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
            collab_session_id: sandbox_session_id,
            organization_id: harness.org.organization_id(),
            workspace_id: harness.workspace_id,
            request_id: Uuid::now_v7(),
            title: "Outside Sandbox Gate".to_owned(),
            prompt: "High-impact gate check".to_owned(),
            selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
            selected_team_ids: vec![team_a_id, team_b_id],
            ceo_full_delegation: true,
            max_peer_rejection_rounds: 2,
            created_at_ms: 30_000,
        })?;
        let tr = catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
            organization_id: harness.org.organization_id(),
            collab_session_id: sandbox_session_id,
            team_id: team_b_id,
            team_name: teams[1].team_name.clone(),
            dag_run_id: run_sb,
            attempt_round: 1,
            worktree_ref: None,
            started_at_ms: 30_100,
        })?;
        let session = catalog
            .get_org_collab_session(harness.org.organization_id(), sandbox_session_id)?
            .ok_or("sandbox session")?;
        let cont = persist_team_round_outcome(
            &mut catalog,
            &session,
            &teams,
            1,
            run_sb,
            tr.team_run_ordinal,
            DagRunState::Settled,
            &parsed_sb,
            None,
            "org-ceo",
            true,
            30_200,
        )?;
        assert!(matches!(
            cont,
            PersistedRoundContinuation::Finished(OrganizationCollabState::HumanReview)
        ));
        let insp = catalog
            .get_org_collab_inspection(harness.org.organization_id(), sandbox_session_id)?
            .ok_or("sandbox inspection")?;
        assert!(insp.session.owner_inbox_item_id.is_some());
        assert!(insp.delegated_receipts.is_empty());
    }

    Ok(())
}

#[tokio::test]
async fn child_team_launch_request_binds_org_staffing_and_fails_closed_on_omitted_permissions()
-> TestResult {
    let harness = CollabTestHarness::new().await?;
    let teams = harness.selected_teams();
    let plan = CollabDriverLaunchPlan {
        principal: harness.principal,
        organization_id: harness.org.organization_id(),
        workspace_id: harness.workspace_id,
        collab_session_id: Uuid::now_v7(),
        title: "Child Launch Contract".to_owned(),
        prompt: "Verify child launch request binds ops_org_dag_run_staffing".to_owned(),
        orchestrator_display_name: "org-ceo".to_owned(),
        default_coordinator_provider: "agy".to_owned(),
        default_coordinator_model_id: MODEL.to_owned(),
        default_coordinator_effect: "high".to_owned(),
        selected_teams: teams.clone(),
        max_peer_rejection_rounds: 2,
        permissions: None,
        base_worktree_path: harness.worktree_root.to_string_lossy().into_owned(),
        mcp_servers: Vec::new(),
    };
    let child_req = build_child_team_launch_request(
        Uuid::now_v7(),
        "[Collab] Child Team Alpha".to_owned(),
        "Team brief".to_owned(),
        &plan,
        &teams[0],
        plan.base_worktree_path.clone(),
    );
    assert!(child_req.execution_style.is_none());
    assert!(child_req.staffing_policy.is_none());
    assert_eq!(
        child_req.permissions,
        Some(ExecutionPermissionsWire {
            allow_workspace_write: false,
            allow_local_shell: false,
            allow_network: false,
        })
    );

    let reply = launch_autonomous_dag_run(
        State(harness.state.clone()),
        AxumPath(harness.workspace_id.into_uuid().to_string()),
        Extension(harness.principal),
        Json(child_req),
    )
    .await
    .map_err(|err| format!("{err:?}"))?;
    let DagRunReply::Success(status, resp) = reply else {
        return Err("expected child launch_autonomous_dag_run to succeed".into());
    };
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(resp.run.team_id, Some(teams[0].team_id));
    assert_eq!(
        resp.run.organization_id,
        Some(harness.org.organization_id().into_uuid())
    );

    {
        let handle = harness.state.runtime.operations_catalog();
        let mut catalog = handle.lock().map_err(|_| "catalog lock")?;
        catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
            collab_session_id: plan.collab_session_id,
            organization_id: harness.org.organization_id(),
            workspace_id: harness.workspace_id,
            request_id: Uuid::now_v7(),
            title: plan.title.clone(),
            prompt: plan.prompt.clone(),
            selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
            selected_team_ids: vec![teams[0].team_id, teams[1].team_id],
            ceo_full_delegation: false,
            max_peer_rejection_rounds: 2,
            created_at_ms: 40_000,
        })?;
        let recorded =
            catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
                organization_id: harness.org.organization_id(),
                collab_session_id: plan.collab_session_id,
                team_id: teams[0].team_id,
                team_name: teams[0].team_name.clone(),
                dag_run_id: resp.run.dag_run_id,
                attempt_round: 1,
                worktree_ref: Some(plan.base_worktree_path),
                started_at_ms: 40_100,
            })?;
        assert_eq!(recorded.team_run_ordinal, 1);
    }

    harness.state.stop_admission();
    harness.state.drain().await;
    Ok(())
}

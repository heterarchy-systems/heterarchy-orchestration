//! Native Organization HTTP contract: Organization and Team routes (wire
//! shape, always-present keys, enum casing, failure codes) and a `DagRun`
//! staffed by a profile-only Organization Team in a foreign run Workspace.

#[path = "organization_http/harness.rs"]
mod harness;

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use harness::{TestHost, TestResult, create_test_profile, send_json_request};
use heterarchy_orchestration_operations::organization::{OrganizationId, OrganizationStaffingRole};
use heterarchy_orchestration_runtime::organization::OrganizationTeamDagRunStaffingSnapshot;
use heterarchy_orchestration_sessions::CliEngine;
use hyper::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

const RUN_DEADLINE: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(40);
const MODEL: &str = "gemini-4-hydrogen";

const ORG_DAG_MOCK_CLI_PY: &str = r#"import json
import os
import urllib.request

ws_id = os.environ["HETERARCHY_WORKSPACE_ID"]
run_id = os.environ["HETERARCHY_DAG_RUN_ID"]
member_id = os.environ["HETERARCHY_DAG_MEMBER_ID"]
addr = os.environ["HETERARCHY_ORCHESTRATION_BACKEND_ADDR"]
with open(os.environ["HETERARCHY_ORCHESTRATION_BEARER_FILE"], "r", encoding="utf-8") as fh:
    token = fh.read().strip()

req = urllib.request.Request(
    f"http://{addr}/v1/workspaces/{ws_id}/dag-runs/{run_id}",
    headers={"Authorization": f"Bearer {token}"},
)
with urllib.request.urlopen(req, timeout=5) as resp:
    snap = json.loads(resp.read().decode("utf-8"))

me = next(m for m in snap["members"] if m["memberId"] == member_id)
roster_name = me["rosterName"]
engine = (me.get("executionPreference") or {}).get("cliEngine", "agy")

def emit(text):
    if engine == "codex":
        print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": text}}), flush=True)
        print(json.dumps({"type": "turn.completed", "usage": {"reasoning_tokens": 1}}), flush=True)
    elif engine == "claude":
        print(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}}), flush=True)
        print(json.dumps({"type": "result", "subtype": "success", "result": text}), flush=True)
    else:
        print(json.dumps({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": text}}), flush=True)
        print(json.dumps({"event": "result", "result": {"status": "SUCCESS"}}), flush=True)

if roster_name == "coordinator":
    emit("Orchestrator confirmed the plan for the Organization Team.")
elif roster_name.startswith("worker-"):
    os.makedirs(os.path.join(os.getcwd(), "src"), exist_ok=True)
    with open(os.path.join(os.getcwd(), "src", roster_name.replace("-", "_") + ".rs"), "w", encoding="utf-8") as fh:
        fh.write("pub fn organization_slice() -> bool { true }\n")
    emit("Implemented the Organization Team slice.")
elif roster_name == "verifier-1":
    emit("Independently verified the Organization Team changes. VERDICT: ACCEPTED")
else:
    emit("Done")
"#;

async fn post(host: &TestHost, path: &str, body: &Value) -> TestResult<(StatusCode, Value)> {
    send_json_request(host.address, "POST", path, &host.bearer, Some(body)).await
}

async fn get(host: &TestHost, path: &str) -> TestResult<(StatusCode, Value)> {
    send_json_request(host.address, "GET", path, &host.bearer, None).await
}

fn assert_rejected(status: StatusCode, body: &Value, expected: StatusCode, code: &str) {
    assert_eq!(status, expected, "unexpected body: {body}");
    assert_eq!(body["code"], json!(code), "unexpected body: {body}");
    assert_eq!(body["retryable"], json!(false));
}

fn profiles(host: &TestHost, label: &str, count: usize) -> TestResult<Vec<Uuid>> {
    (0..count)
        .map(|index| {
            create_test_profile(
                &host.runtime,
                &format!("{label}-{index}"),
                &format!("{label} agent {index}"),
                CliEngine::Agy,
                MODEL,
            )
        })
        .collect()
}

async fn create_organization(
    host: &TestHost,
    organization_id: Uuid,
    orchestrator: Uuid,
) -> TestResult<Value> {
    let (status, body) = post(
        host,
        "/internal/v1/organizations/create",
        &json!({
            "requestId": Uuid::now_v7(),
            "organizationId": organization_id,
            "displayName": "Platform Org",
            "purpose": "Own the platform roadmap",
            "orchestratorProfileId": orchestrator
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {body}");
    Ok(body)
}

fn team_body(team_id: Uuid, members: &[(Uuid, Option<&str>)]) -> Value {
    json!({
        "requestId": Uuid::now_v7(),
        "teamId": team_id,
        "name": "Core",
        "purpose": "Deliver the core slice",
        "maxMembers": 4,
        "members": members
            .iter()
            .map(|(profile, role)| json!({ "profileId": profile, "role": role }))
            .collect::<Vec<_>>()
    })
}

async fn assert_organization_create_contract(
    host: &TestHost,
    organization_id: Uuid,
    orchestrator: Uuid,
) -> TestResult {
    let create_body = json!({
        "requestId": Uuid::now_v7(),
        "organizationId": organization_id,
        "displayName": "Platform Org",
        "purpose": "",
        "orchestratorProfileId": orchestrator
    });
    let (status, created) = post(host, "/internal/v1/organizations/create", &create_body).await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {created}");
    println!("OrganizationCreateResponse example: {created}");
    let organization = &created["organization"];
    assert_eq!(created["replayed"], json!(false));
    assert_eq!(organization["state"], json!("ACTIVE"));
    assert_eq!(organization["revision"], json!(1));
    assert_eq!(
        organization["orchestrator"]["profileId"],
        json!(orchestrator)
    );
    assert!(organization["orchestrator"]["participationId"].is_string());
    assert_eq!(
        organization["orchestrator"]["displayName"],
        json!("orch agent 0")
    );

    let (status, replay) = post(host, "/internal/v1/organizations/create", &create_body).await?;
    assert!(status.is_success());
    assert_eq!(replay["replayed"], json!(true));
    assert_eq!(replay["organization"], *organization);

    let mut reused = create_body.clone();
    reused["displayName"] = json!("Renamed");
    let (status, body) = post(host, "/internal/v1/organizations/create", &reused).await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "REQUEST_ID_REUSED");

    let mut occupied = create_body.clone();
    occupied["requestId"] = json!(Uuid::now_v7());
    let (status, body) = post(host, "/internal/v1/organizations/create", &occupied).await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "ORGANIZATION_SCOPE_CONFLICT",
    );

    let mut unknown_profile = create_body.clone();
    unknown_profile["requestId"] = json!(Uuid::now_v7());
    unknown_profile["organizationId"] = json!(Uuid::now_v7());
    unknown_profile["orchestratorProfileId"] = json!(Uuid::now_v7());
    let (status, body) = post(host, "/internal/v1/organizations/create", &unknown_profile).await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "PROFILE_NOT_FOUND");

    let mut malformed = create_body;
    malformed["organizationId"] = json!("NOT-A-UUID");
    let (status, body) = post(host, "/internal/v1/organizations/create", &malformed).await?;
    assert_rejected(status, &body, StatusCode::BAD_REQUEST, "INVALID_IDENTITY");

    let (status, listed) = get(host, "/internal/v1/organizations").await?;
    assert_eq!(status, StatusCode::OK);
    let listed = listed["organizations"]
        .as_array()
        .ok_or("missing organizations")?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0], *organization);
    Ok(())
}

fn assert_team_wire(team: &Value, organization_id: Uuid, joined: usize) {
    assert_eq!(team["team"]["workspaceId"], json!(organization_id));
    assert_eq!(team["team"]["state"], json!("active"));
    assert_eq!(team["maxMembers"], json!(4));
    let leadership = &team["leadership"];
    assert_eq!(leadership["state"], json!("LEADERLESS"));
    assert!(leadership["leaderParticipationId"].is_null());
    assert!(leadership["leaderProfileId"].is_null());
    let members = team["members"].as_array().map_or(&[][..], Vec::as_slice);
    assert_eq!(members.len(), joined);
    assert!(
        members
            .iter()
            .all(|member| member["state"] == json!("joined")
                && member.get("role").is_some()
                && member.get("leftAtMs").is_some())
    );
}

#[allow(clippy::too_many_lines)]
async fn assert_team_routes_contract(
    host: &TestHost,
    organization_id: Uuid,
    orchestrator: Uuid,
    members: &[Uuid],
) -> TestResult {
    let teams_path = format!("/internal/v1/organizations/{organization_id}/teams/create");
    let team_id = Uuid::now_v7();

    let (status, body) = post(
        host,
        &teams_path,
        &team_body(team_id, &[(members[0], None)]),
    )
    .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "TEAM_MIN_MEMBERS",
    );
    let (status, body) = post(
        host,
        &teams_path,
        &team_body(team_id, &[(members[0], None), (orchestrator, None)]),
    )
    .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "ORCHESTRATOR_TEAM_MEMBERSHIP_FORBIDDEN",
    );
    let (status, body) = post(
        host,
        &teams_path,
        &team_body(team_id, &[(members[0], None), (Uuid::now_v7(), None)]),
    )
    .await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "PROFILE_NOT_FOUND");
    let (status, body) = post(
        host,
        &format!("/internal/v1/organizations/{}/teams/create", Uuid::now_v7()),
        &team_body(team_id, &[(members[0], None), (members[1], None)]),
    )
    .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::NOT_FOUND,
        "ORGANIZATION_NOT_FOUND",
    );

    let (status, created) = post(
        host,
        &teams_path,
        &team_body(
            team_id,
            &[(members[0], None), (members[1], Some("reviewer"))],
        ),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {created}");
    println!("OrganizationTeamResponse (create) example: {created}");
    assert_eq!(created["replayed"], json!(false));
    assert_team_wire(&created["team"], organization_id, 2);
    assert_eq!(
        created["capacity"],
        json!({ "teamsUsed": 1, "teamsLimit": 4, "agentsUsed": 3, "agentsLimit": 12, "teamMembersLimit": 8 })
    );

    let (status, body) = post(
        host,
        &teams_path,
        &team_body(Uuid::now_v7(), &[(members[1], None), (members[2], None)]),
    )
    .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "HOME_TEAM_CONFLICT");

    let team_path = format!("/internal/v1/organizations/{organization_id}/teams/{team_id}");
    let revision = created["team"]["team"]["revision"]
        .as_u64()
        .ok_or("missing team revision")?;
    let add = |expected: u64| {
        json!({
            "requestId": Uuid::now_v7(),
            "expectedTeamRevision": expected,
            "profileId": members[2],
            "role": null
        })
    };
    let (status, body) = post(
        host,
        &format!("{team_path}/members/add"),
        &add(revision + 7),
    )
    .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "STALE_TEAM_REVISION");
    let (status, added) = post(host, &format!("{team_path}/members/add"), &add(revision)).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {added}");
    assert_team_wire(&added["team"], organization_id, 3);

    let removed_participation = added["team"]["members"][0]["participationId"].clone();
    let remove = |expected: &Value| {
        json!({
            "requestId": Uuid::now_v7(),
            "expectedTeamRevision": expected,
            "participationId": removed_participation
        })
    };
    let (status, removed) = post(
        host,
        &format!("{team_path}/members/remove"),
        &remove(&added["team"]["team"]["revision"]),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {removed}");
    assert_team_wire(&removed["team"], organization_id, 2);
    let (status, body) = post(
        host,
        &format!("{team_path}/members/remove"),
        &remove(&removed["team"]["team"]["revision"]),
    )
    .await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "NOT_FOUND");

    let (status, ledger) = get(
        host,
        &format!("/internal/v1/organizations/{organization_id}/ledger"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {ledger}");
    println!("OrganizationLedgerResponse example: {ledger}");
    assert_eq!(ledger["teams"].as_array().map(Vec::len), Some(1));
    assert_eq!(ledger["teams"][0], removed["team"]);
    assert_eq!(ledger["capacity"]["agentsUsed"], json!(3));

    let (status, retired) = post(
        host,
        &format!("{team_path}/retire"),
        &json!({
            "requestId": Uuid::now_v7(),
            "expectedTeamRevision": removed["team"]["team"]["revision"]
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {retired}");
    assert_eq!(retired["team"]["team"]["state"], json!("retired"));
    assert_eq!(retired["team"]["members"], json!([]));
    assert_eq!(retired["capacity"]["teamsUsed"], json!(1));
    let (status, body) = post(
        host,
        &format!("{team_path}/members/add"),
        &add(retired["team"]["team"]["revision"]
            .as_u64()
            .ok_or("revision")?),
    )
    .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "TEAM_NOT_ACTIVE");
    Ok(())
}

#[tokio::test]
async fn organization_routes_project_contract_shapes_and_failure_codes() -> TestResult {
    let host = TestHost::start("organization-routes", ORG_DAG_MOCK_CLI_PY).await?;
    let orchestrator = profiles(&host, "orch", 1)?[0];
    let members = profiles(&host, "member", 3)?;
    let organization_id = Uuid::now_v7();

    assert_organization_create_contract(&host, organization_id, orchestrator).await?;
    assert_team_routes_contract(&host, organization_id, orchestrator, &members).await?;

    // A model excluded only by the Organization's own policy blocks admission.
    let restricted = Uuid::now_v7();
    create_organization(&host, restricted, orchestrator).await?;
    let (status, body) = send_json_request(
        host.address,
        "PUT",
        &format!("/internal/v1/workspaces/{restricted}/model-policy"),
        &host.bearer,
        Some(&json!({ "requestId": Uuid::now_v7(), "expectedRevision": 0, "excludedModels": [MODEL] })),
    )
    .await?;
    assert!(status.is_success(), "unexpected body: {body}");
    let (status, body) = post(
        &host,
        &format!("/internal/v1/organizations/{restricted}/teams/create"),
        &team_body(Uuid::now_v7(), &[(members[0], None), (members[1], None)]),
    )
    .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "ORG_TEAM_MODEL_FORBIDDEN",
    );

    host.shutdown().await
}

async fn wait_for_settled(
    host: &TestHost,
    workspace_id: Uuid,
    dag_run_id: Uuid,
) -> TestResult<Value> {
    let path = format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}");
    let deadline = Instant::now() + RUN_DEADLINE;
    loop {
        let (status, snapshot) = get(host, &path).await?;
        assert_eq!(status, StatusCode::OK);
        if snapshot["run"]["state"].as_str() == Some("SETTLED") {
            return Ok(snapshot);
        }
        if Instant::now() >= deadline {
            return Err(format!("DAG run did not settle in time; last snapshot={snapshot}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

fn launch_body(
    worktree: &str,
    request_id: Uuid,
    team_id: Uuid,
    organization_id: Option<Uuid>,
) -> Value {
    let mut body = json!({
        "requestId": request_id,
        "prompt": "Implement the Organization Team slice",
        "count": 4,
        "coordinatorProvider": "agy",
        "coordinatorModelId": MODEL,
        "coordinatorEffect": "high",
        "defaultWorktreePath": worktree,
        "approvalMode": "workspace-write",
        "teamId": team_id
    });
    if let Some(organization_id) = organization_id {
        body["organizationId"] = json!(organization_id);
    }
    body
}

fn assert_org_staffed_roster(launched: &Value, orchestrator: Uuid, members: &[Uuid]) -> TestResult {
    let roster = launched["members"].as_array().ok_or("missing members")?;
    let coordinator = roster
        .iter()
        .find(|member| member["roleKind"] == "COORDINATOR")
        .ok_or("missing coordinator")?;
    // LEADERLESS Team: the Orchestrator coordinates as an external non-member.
    assert_eq!(coordinator["identity"]["profileId"], json!(orchestrator));
    let worker_profiles: BTreeSet<String> = roster
        .iter()
        .filter(|member| member["roleKind"] == "WORKER")
        .filter_map(|member| member["identity"]["profileId"].as_str().map(str::to_owned))
        .collect();
    let expected: BTreeSet<String> = members.iter().map(Uuid::to_string).collect();
    // Profile-only members have no Session mapping and are all staffed.
    assert_eq!(worker_profiles, expected);
    let participants: BTreeSet<&str> = roster
        .iter()
        .filter_map(|member| member["identity"]["participantId"].as_str())
        .collect();
    assert_eq!(participants.len(), roster.len());
    Ok(())
}

#[tokio::test]
async fn organization_team_staffs_dag_run_in_foreign_workspace_without_work_credit() -> TestResult {
    let host = TestHost::start("organization-dag", ORG_DAG_MOCK_CLI_PY).await?;
    let orchestrator = profiles(&host, "orch", 1)?[0];
    let members = profiles(&host, "member", 2)?;
    let organization_id = Uuid::now_v7();
    create_organization(&host, organization_id, orchestrator).await?;
    let team_id = Uuid::now_v7();
    let (status, body) = post(
        &host,
        &format!("/internal/v1/organizations/{organization_id}/teams/create"),
        &team_body(team_id, &[(members[0], None), (members[1], None)]),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {body}");

    let run_workspace = Uuid::now_v7();
    let launch_path = format!("/v1/workspaces/{run_workspace}/dag-runs/launch");
    let worktree = host.worktree.to_string_lossy().into_owned();

    let mut without_team = launch_body(&worktree, Uuid::now_v7(), team_id, Some(organization_id));
    without_team
        .as_object_mut()
        .ok_or("launch body")?
        .remove("teamId");
    let (status, body) = post(&host, &launch_path, &without_team).await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "INVALID_INPUT",
    );

    // A run Workspace that is itself a different Organization is rejected.
    let other_organization = Uuid::now_v7();
    create_organization(&host, other_organization, orchestrator).await?;
    let (status, body) = post(
        &host,
        &format!("/v1/workspaces/{other_organization}/dag-runs/launch"),
        &launch_body(&worktree, Uuid::now_v7(), team_id, Some(organization_id)),
    )
    .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "ORGANIZATION_SCOPE_CONFLICT",
    );

    let request_id = Uuid::now_v7();
    let body = launch_body(&worktree, request_id, team_id, Some(organization_id));
    let (status, launched) = post(&host, &launch_path, &body).await?;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "unexpected launch response: {launched}"
    );
    assert_eq!(launched["run"]["teamId"], json!(team_id));
    assert_eq!(launched["run"]["organizationId"], json!(organization_id));
    assert_org_staffed_roster(&launched, orchestrator, &members)?;

    let dag_run_id: Uuid = launched["run"]["dagRunId"]
        .as_str()
        .ok_or("missing dagRunId")?
        .parse()?;
    let settled = wait_for_settled(&host, run_workspace, dag_run_id).await?;
    assert_eq!(settled["run"]["organizationId"], json!(organization_id));

    let (status, listed) = get(&host, &format!("/v1/workspaces/{run_workspace}/dag-runs")).await?;
    assert_eq!(status, StatusCode::OK);
    let listed_run = listed["runs"]
        .as_array()
        .and_then(|runs| runs.iter().find(|run| run["dagRunId"] == json!(dag_run_id)))
        .ok_or("missing listed run")?;
    assert_eq!(listed_run["organizationId"], json!(organization_id));

    let (status, replayed) = post(&host, &launch_path, &body).await?;
    assert_eq!(status, StatusCode::OK, "unexpected replay: {replayed}");
    assert_eq!(replayed["replayed"], json!(true));
    assert_eq!(replayed["run"]["organizationId"], json!(organization_id));

    // Synthesized run participants are not registered in the run Workspace,
    // so settlement awards no WorkCredit there in this slice.
    let (status, scores) = get(
        &host,
        &format!("/internal/v1/workspaces/{run_workspace}/work-credits/scores"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected scores: {scores}");
    assert_eq!(scores["totalCredits"], json!(0));

    host.shutdown().await
}

fn participants_with_role(roster: &[Value], role: &str) -> BTreeSet<String> {
    roster
        .iter()
        .filter(|member| member["roleKind"] == role)
        .filter_map(|member| {
            member["identity"]["participantId"]
                .as_str()
                .map(str::to_owned)
        })
        .collect()
}

/// The roster of an Organization-staffed run is its Team: request slots are
/// rejected before anything is created, and an AUTO launch still seeds every
/// joined member, records exactly that roster in the staffing binding and
/// admits nobody else.
#[tokio::test]
async fn organization_staffed_launch_roster_is_exactly_the_team() -> TestResult {
    let host = TestHost::start("organization-roster", ORG_DAG_MOCK_CLI_PY).await?;
    let orchestrator = profiles(&host, "orch", 1)?[0];
    let members = profiles(&host, "member", 3)?;
    let organization_id = Uuid::now_v7();
    create_organization(&host, organization_id, orchestrator).await?;
    let team_id = Uuid::now_v7();
    let (status, body) = post(
        &host,
        &format!("/internal/v1/organizations/{organization_id}/teams/create"),
        &team_body(
            team_id,
            &[(members[0], None), (members[1], None), (members[2], None)],
        ),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {body}");

    let run_workspace = Uuid::now_v7();
    let launch_path = format!("/v1/workspaces/{run_workspace}/dag-runs/launch");
    let runs_path = format!("/v1/workspaces/{run_workspace}/dag-runs");
    let worktree = host.worktree.to_string_lossy().into_owned();

    let mut with_slots = launch_body(&worktree, Uuid::now_v7(), team_id, Some(organization_id));
    with_slots["agentSlots"] =
        json!([{ "role": "worker", "provider": "agy", "modelId": MODEL, "effect": "high" }]);
    let (status, body) = post(&host, &launch_path, &with_slots).await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "INVALID_INPUT",
    );
    let (status, listed) = get(&host, &runs_path).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["runs"], json!([]), "a rejected launch created a run");

    let request_id = Uuid::now_v7();
    let mut auto = launch_body(&worktree, request_id, team_id, Some(organization_id));
    auto["staffingPolicy"] = json!("AUTO");
    let (status, launched) = post(&host, &launch_path, &auto).await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected launch: {launched}");
    assert_org_staffed_roster(&launched, orchestrator, &members)?;
    // The Team policy is persisted, so neither the launch nor a resume recruits.
    assert_eq!(launched["run"]["staffingPolicy"], json!("MANUAL"));
    let roster = launched["members"].as_array().ok_or("missing members")?;
    // Coordinator, one Worker per joined member, and the independent Verifier.
    assert_eq!(roster.len(), members.len() + 2);
    assert_eq!(participants_with_role(roster, "VERIFIER").len(), 1);
    assert_eq!(launched["run"]["maxMembers"], json!(roster.len()));

    // The staffing binding records the roster resolved for this request; its
    // participants are exactly the run's Coordinator and Workers.
    let organization = OrganizationId::from_uuid(organization_id)?;
    let OrganizationTeamDagRunStaffingSnapshot::Ready(staffing) = host
        .runtime
        .resolve_organization_team_dag_run_staffing(organization, team_id, request_id)?
    else {
        return Err("organization team staffing not ready".into());
    };
    let bound = |role: OrganizationStaffingRole| -> BTreeSet<String> {
        staffing
            .roster
            .iter()
            .filter(|member| member.role == role)
            .map(|member| member.participant_id.to_string())
            .collect()
    };
    assert_eq!(
        bound(OrganizationStaffingRole::Coordinator),
        participants_with_role(roster, "COORDINATOR")
    );
    assert_eq!(
        bound(OrganizationStaffingRole::Worker),
        participants_with_role(roster, "WORKER")
    );

    let dag_run_id: Uuid = launched["run"]["dagRunId"]
        .as_str()
        .ok_or("missing dagRunId")?
        .parse()?;
    let settled = wait_for_settled(&host, run_workspace, dag_run_id).await?;
    assert_eq!(
        settled["members"].as_array().map(Vec::len),
        Some(roster.len()),
        "a member joined the run beyond its Team roster: {settled}"
    );

    host.shutdown().await
}

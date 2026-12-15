//! Native Organization HTTP contract: Organization and Team routes (wire
//! shape, always-present keys, enum casing, failure codes), the Workspace
//! read and archive of project-first, and a `DagRun` staffed by a
//! profile-only Organization Team in the Workspace it is linked to.

#[path = "organization_http/harness.rs"]
#[expect(
    dead_code,
    reason = "shared harness; this file does not issue non-operator tokens"
)]
mod harness;

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use forge_domain::WorkspaceId;
use harness::{
    TestHost, TestResult, create_test_profile, register_test_workspace_scope, send_json_request,
};
use heterarchy_orchestration_operations::organization::{OrganizationId, OrganizationStaffingRole};
use heterarchy_orchestration_runtime::organization::OrganizationTeamDagRunStaffingSnapshot;
use heterarchy_orchestration_sessions::CliEngine;
use hyper::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

const RUN_DEADLINE: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(40);
const MODEL: &str = "gemini-4-hydrogen";

/// Closed `Organization` keys of the gateway `OrganizationSchema`.
const ORGANIZATION_KEYS: [&str; 9] = [
    "organizationId",
    "displayName",
    "purpose",
    "state",
    "revision",
    "orchestrator",
    "createdAtMs",
    "updatedAtMs",
    "workspaceId",
];
const ORCHESTRATOR_KEYS: [&str; 3] = ["profileId", "participationId", "displayName"];
const IDLE_ACTIVITY: [(&str, u64); 4] = [
    ("runningRuns", 0),
    ("openMissions", 0),
    ("openGovernance", 0),
    ("dispatchedTurns", 0),
];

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
    assert_keys(body, &["code", "message", "retryable"]);
}

fn assert_keys(value: &Value, keys: &[&str]) {
    let object = value.as_object().map(serde_json::Map::len);
    assert_eq!(object, Some(keys.len()), "unexpected keys: {value}");
    for key in keys {
        assert!(value.get(*key).is_some(), "missing {key}: {value}");
    }
}

/// Exactly the gateway's closed `Organization` shape.
fn assert_organization_wire(organization: &Value) {
    assert_keys(organization, &ORGANIZATION_KEYS);
    assert_keys(&organization["orchestrator"], &ORCHESTRATOR_KEYS);
}

fn activity(counts: [(&str, u64); 4]) -> Value {
    Value::Object(
        counts
            .into_iter()
            .map(|(key, count)| (key.to_owned(), json!(count)))
            .collect(),
    )
}

/// `base` under a fresh `requestId` with `changes` applied.
fn variant(base: &Value, changes: &[(&str, Value)]) -> Value {
    let mut body = base.clone();
    body["requestId"] = json!(Uuid::now_v7());
    for (key, value) in changes {
        body[*key] = value.clone();
    }
    body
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

fn create_body(organization_id: Uuid, orchestrator: Uuid, workspace_id: Uuid) -> Value {
    json!({
        "requestId": Uuid::now_v7(),
        "organizationId": organization_id,
        "displayName": "Platform Org",
        "purpose": "Own the platform roadmap",
        "orchestratorProfileId": orchestrator,
        "workspaceId": workspace_id
    })
}

/// Create an Organization in a freshly registered Workspace scope and return
/// that Workspace with the create request.
async fn create_organization_with(
    host: &TestHost,
    organization_id: Uuid,
    orchestrator: Uuid,
) -> TestResult<(Uuid, Value)> {
    let workspace_id = register_test_workspace_scope(&host.runtime)?;
    let request = create_body(organization_id, orchestrator, workspace_id);
    let (status, body) = post(host, "/internal/v1/organizations/create", &request).await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {body}");
    Ok((workspace_id, request))
}

async fn create_organization(
    host: &TestHost,
    organization_id: Uuid,
    orchestrator: Uuid,
) -> TestResult<Uuid> {
    Ok(
        create_organization_with(host, organization_id, orchestrator)
            .await?
            .0,
    )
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

#[allow(clippy::too_many_lines)]
async fn assert_organization_create_contract(
    host: &TestHost,
    organization_id: Uuid,
    orchestrator: Uuid,
) -> TestResult {
    const CREATE: &str = "/internal/v1/organizations/create";
    let workspace_id = register_test_workspace_scope(&host.runtime)?;
    let create_body = json!({
        "requestId": Uuid::now_v7(),
        "organizationId": organization_id,
        "displayName": "Platform Org",
        "purpose": "",
        "orchestratorProfileId": orchestrator,
        "workspaceId": workspace_id
    });

    // `workspaceId` is required.
    let mut missing = variant(&create_body, &[]);
    missing
        .as_object_mut()
        .ok_or("create body")?
        .remove("workspaceId");
    let (status, body) = post(host, CREATE, &missing).await?;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "unexpected body: {body}"
    );
    let uppercase = variant(
        &create_body,
        &[(
            "workspaceId",
            json!(workspace_id.to_string().to_uppercase()),
        )],
    );
    let (status, body) = post(host, CREATE, &uppercase).await?;
    assert_rejected(status, &body, StatusCode::BAD_REQUEST, "INVALID_IDENTITY");

    // Check order: id use, then workspace checks, then the profile.
    let unregistered = variant(
        &create_body,
        &[
            ("workspaceId", json!(Uuid::now_v7())),
            ("orchestratorProfileId", json!(Uuid::now_v7())),
        ],
    );
    let (status, body) = post(host, CREATE, &unregistered).await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "WORKSPACE_SCOPE_NOT_ACTIVE",
    );
    let self_scoped = variant(&create_body, &[("organizationId", json!(workspace_id))]);
    let (status, body) = post(host, CREATE, &self_scoped).await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "ORGANIZATION_SCOPE_CONFLICT",
    );

    let (status, created) = post(host, CREATE, &create_body).await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {created}");
    assert_keys(&created, &["organization", "replayed"]);
    let organization = &created["organization"];
    assert_organization_wire(organization);
    assert_eq!(organization["workspaceId"], json!(workspace_id));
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

    let (status, replay) = post(host, CREATE, &create_body).await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {replay}");
    assert_eq!(replay["replayed"], json!(true));
    assert_eq!(replay["organization"], *organization);

    // The request digest covers `workspaceId` as well as the other fields.
    for (key, value) in [
        ("displayName", json!("Renamed")),
        ("workspaceId", json!(Uuid::now_v7())),
    ] {
        let mut reused = create_body.clone();
        reused[key] = value;
        let (status, body) = post(host, CREATE, &reused).await?;
        assert_rejected(status, &body, StatusCode::CONFLICT, "REQUEST_ID_REUSED");
    }

    // An id already in use outranks an unregistered workspace.
    let occupied = variant(&create_body, &[("workspaceId", json!(Uuid::now_v7()))]);
    let (status, body) = post(host, CREATE, &occupied).await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "ORGANIZATION_SCOPE_CONFLICT",
    );
    // An occupied workspace outranks an unknown profile.
    let occupied_workspace = variant(
        &create_body,
        &[
            ("organizationId", json!(Uuid::now_v7())),
            ("orchestratorProfileId", json!(Uuid::now_v7())),
        ],
    );
    let (status, body) = post(host, CREATE, &occupied_workspace).await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "WORKSPACE_HAS_ORGANIZATION",
    );

    let unknown_profile = variant(
        &create_body,
        &[
            ("organizationId", json!(Uuid::now_v7())),
            ("orchestratorProfileId", json!(Uuid::now_v7())),
            (
                "workspaceId",
                json!(register_test_workspace_scope(&host.runtime)?),
            ),
        ],
    );
    let (status, body) = post(host, CREATE, &unknown_profile).await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "PROFILE_NOT_FOUND");

    let malformed = variant(&create_body, &[("organizationId", json!("NOT-A-UUID"))]);
    let (status, body) = post(host, CREATE, &malformed).await?;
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
    assert_eq!(created["replayed"], json!(false));
    assert_team_wire(&created["team"], organization_id, 2);
    assert_eq!(
        created["capacity"],
        json!({ "teamsUsed": 1, "teamsLimit": 4, "agentsUsed": 3, "agentsLimit": 20, "teamMembersLimit": 8 })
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

#[tokio::test]
async fn organization_capacity_allows_four_teams_fourteen_agents_and_rejects_twenty_first()
-> TestResult {
    let host = TestHost::start("organization-cap-20", ORG_DAG_MOCK_CLI_PY).await?;
    let orchestrator = profiles(&host, "cap-orch", 1)?[0];
    let members = profiles(&host, "cap-member", 20)?;
    let organization_id = Uuid::now_v7();
    create_organization(&host, organization_id, orchestrator).await?;
    let teams_path = format!("/internal/v1/organizations/{organization_id}/teams/create");

    let team_specs = [
        ("Research", &members[0..4]),
        ("Validation", &members[4..7]),
        ("Risk", &members[7..10]),
        ("Execution", &members[10..13]),
    ];
    let mut created_teams = Vec::with_capacity(team_specs.len());
    for (name, slice) in team_specs {
        let team_id = Uuid::now_v7();
        let mut req = team_body(
            team_id,
            &slice.iter().map(|&id| (id, None)).collect::<Vec<_>>(),
        );
        req["name"] = json!(name);
        req["maxMembers"] = json!(8);
        let (status, created) = post(&host, &teams_path, &req).await?;
        assert_eq!(status, StatusCode::CREATED, "unexpected body: {created}");
        let rev = created["team"]["team"]["revision"]
            .as_u64()
            .ok_or("missing team revision")?;
        created_teams.push((team_id, rev));
    }

    let ledger_path = format!("/internal/v1/organizations/{organization_id}/ledger");
    let (status, ledger) = get(&host, &ledger_path).await?;
    assert_eq!(status, StatusCode::OK, "unexpected ledger: {ledger}");
    assert_eq!(
        ledger["capacity"],
        json!({ "teamsUsed": 4, "teamsLimit": 4, "agentsUsed": 14, "agentsLimit": 20, "teamMembersLimit": 8 })
    );

    // Fill the remaining 6 seats (14 -> 20) across the first team (4 -> 8) and second team (3 -> 5).
    let additions = [
        (0usize, members[13]),
        (0usize, members[14]),
        (0usize, members[15]),
        (0usize, members[16]),
        (1usize, members[17]),
        (1usize, members[18]),
    ];
    for (team_idx, profile_id) in additions {
        let (team_id, expected_rev) = created_teams[team_idx];
        let add_path =
            format!("/internal/v1/organizations/{organization_id}/teams/{team_id}/members/add");
        let (status, added) = post(
            &host,
            &add_path,
            &json!({
                "requestId": Uuid::now_v7(),
                "expectedTeamRevision": expected_rev,
                "profileId": profile_id,
                "role": null
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "unexpected add response: {added}");
        created_teams[team_idx].1 = added["team"]["team"]["revision"]
            .as_u64()
            .ok_or("missing updated team revision")?;
    }

    let (status, full_ledger) = get(&host, &ledger_path).await?;
    assert_eq!(status, StatusCode::OK, "unexpected ledger: {full_ledger}");
    assert_eq!(
        full_ledger["capacity"],
        json!({ "teamsUsed": 4, "teamsLimit": 4, "agentsUsed": 20, "agentsLimit": 20, "teamMembersLimit": 8 })
    );

    // The 21st unique logical agent must be rejected fail-closed with ORG_AGENT_CAP_REACHED.
    let (team_id, expected_rev) = created_teams[1];
    let add_path =
        format!("/internal/v1/organizations/{organization_id}/teams/{team_id}/members/add");
    let (status, rejected) = post(
        &host,
        &add_path,
        &json!({
            "requestId": Uuid::now_v7(),
            "expectedTeamRevision": expected_rev,
            "profileId": members[19],
            "role": null
        }),
    )
    .await?;
    assert_rejected(
        status,
        &rejected,
        StatusCode::CONFLICT,
        "ORG_AGENT_CAP_REACHED",
    );

    let (status, unchanged_ledger) = get(&host, &ledger_path).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(unchanged_ledger["capacity"]["agentsUsed"], json!(20));
    host.shutdown().await
}

fn workspace_read_path(workspace_id: impl std::fmt::Display) -> String {
    format!("/internal/v1/workspaces/{workspace_id}/organization")
}

/// A pre-project-first Organization: registered, ACTIVE and never linked.
fn seed_unlinked_organization(
    host: &TestHost,
    organization_id: Uuid,
    orchestrator: Uuid,
) -> TestResult {
    let bytes = |id: Uuid| format!("'\\x{}'::bytea", id.simple());
    let (organization, participation) = (bytes(organization_id), bytes(Uuid::now_v7()));
    host.pg_schema.exec_sql(&format!(
        "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) VALUES({organization},{},{participation},1000,1);
         INSERT INTO ops_org_registry(organization_id,display_name,purpose,state,orchestrator_participation_id,revision,create_request_id,created_at_ms,updated_at_ms) VALUES({organization},'Legacy Org','Pre-P1','ACTIVE',{participation},1,{},1000,1000);",
        bytes(orchestrator),
        bytes(Uuid::now_v7()),
    ))?;
    Ok(())
}

/// B2 answers 200 for every Workspace and names only its ACTIVE linked
/// Organization with the four activity counts.
async fn assert_workspace_read_contract(
    host: &TestHost,
    orchestrator: Uuid,
    members: &[Uuid],
) -> TestResult {
    for workspace_id in [
        Uuid::now_v7(),
        register_test_workspace_scope(&host.runtime)?,
    ] {
        let (status, read) = get(host, &workspace_read_path(workspace_id)).await?;
        assert_eq!(status, StatusCode::OK, "unexpected body: {read}");
        assert_eq!(
            read,
            json!({ "workspaceId": workspace_id, "organization": null, "activity": null })
        );
    }
    let (status, body) = get(host, &workspace_read_path("NOT-A-UUID")).await?;
    assert_rejected(status, &body, StatusCode::BAD_REQUEST, "INVALID_IDENTITY");

    let organization_id = Uuid::now_v7();
    let workspace_id = create_organization(host, organization_id, orchestrator).await?;
    let (status, read) = get(host, &workspace_read_path(workspace_id)).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {read}");
    assert_keys(&read, &["workspaceId", "organization", "activity"]);
    assert_eq!(read["workspaceId"], json!(workspace_id));
    assert_organization_wire(&read["organization"]);
    assert_eq!(
        read["organization"]["organizationId"],
        json!(organization_id)
    );
    assert_eq!(read["organization"]["workspaceId"], json!(workspace_id));
    assert_eq!(read["organization"]["state"], json!("ACTIVE"));
    assert_eq!(read["activity"], activity(IDLE_ACTIVITY));

    // An OPEN Mission makes the Organization busy: the read counts it and
    // archive refuses.
    let team_id = Uuid::now_v7();
    let (status, body) = post(
        host,
        &format!("/internal/v1/organizations/{organization_id}/teams/create"),
        &team_body(team_id, &[(members[0], None), (members[1], None)]),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {body}");
    let (status, body) = post(
        host,
        &format!("/internal/v1/organizations/{organization_id}/teams/{team_id}/missions/create"),
        &json!({ "requestId": Uuid::now_v7(), "missionId": Uuid::now_v7(), "purpose": "Deliver the core capability" }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {body}");
    let (status, read) = get(host, &workspace_read_path(workspace_id)).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {read}");
    let mut busy = IDLE_ACTIVITY;
    busy[1].1 = 1;
    assert_eq!(read["activity"], activity(busy));
    let (status, body) = post(
        host,
        &format!("/internal/v1/organizations/{organization_id}/archive"),
        &json!({ "requestId": Uuid::now_v7() }),
    )
    .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "ORGANIZATION_BUSY");
    let (status, read) = get(host, &workspace_read_path(workspace_id)).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(read["organization"]["state"], json!("ACTIVE"));
    Ok(())
}

/// B3 archives an idle Organization without moving its revision, replays,
/// refuses a second archive, and frees the Workspace for a new Organization;
/// the archived Organization keeps serving reads and refuses mutations.
#[allow(clippy::too_many_lines)]
async fn assert_archive_contract(
    host: &TestHost,
    orchestrator: Uuid,
    members: &[Uuid],
) -> TestResult {
    let organization_id = Uuid::now_v7();
    let (workspace_id, create_request) =
        create_organization_with(host, organization_id, orchestrator).await?;
    let (_, read) = get(host, &workspace_read_path(workspace_id)).await?;
    let before = read["organization"].clone();
    let archive_path = format!("/internal/v1/organizations/{organization_id}/archive");

    let (status, body) = post(
        host,
        &format!("/internal/v1/organizations/{}/archive", Uuid::now_v7()),
        &json!({ "requestId": Uuid::now_v7() }),
    )
    .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::NOT_FOUND,
        "ORGANIZATION_NOT_FOUND",
    );
    for (path, request) in [
        (
            "/internal/v1/organizations/NOT-A-UUID/archive".to_owned(),
            json!(Uuid::now_v7()),
        ),
        (archive_path.clone(), json!("NOT-A-UUID")),
    ] {
        let (status, body) = post(host, &path, &json!({ "requestId": request })).await?;
        assert_rejected(status, &body, StatusCode::BAD_REQUEST, "INVALID_IDENTITY");
    }

    let archive_body = json!({ "requestId": Uuid::now_v7() });
    let (status, archived) = post(host, &archive_path, &archive_body).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {archived}");
    assert_keys(&archived, &["organization", "replayed"]);
    assert_eq!(archived["replayed"], json!(false));
    let organization = &archived["organization"];
    assert_organization_wire(organization);
    assert_eq!(organization["state"], json!("ARCHIVED"));
    // Archive changes the state only: the seat revision and link stay.
    for unchanged in [
        "organizationId",
        "revision",
        "orchestrator",
        "createdAtMs",
        "workspaceId",
    ] {
        assert_eq!(
            organization[unchanged], before[unchanged],
            "{unchanged} moved"
        );
    }

    let (status, replay) = post(host, &archive_path, &archive_body).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {replay}");
    assert_eq!(replay["replayed"], json!(true));
    assert_eq!(replay["organization"], *organization);
    let (status, body) = post(host, &archive_path, &json!({ "requestId": Uuid::now_v7() })).await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "ORGANIZATION_ARCHIVED");

    // Reads keep serving the archived Organization; mutations refuse it.
    let (status, read) = get(host, &workspace_read_path(workspace_id)).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        read,
        json!({ "workspaceId": workspace_id, "organization": null, "activity": null })
    );
    let (status, ledger) = get(
        host,
        &format!("/internal/v1/organizations/{organization_id}/ledger"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {ledger}");
    assert_eq!(ledger["organization"], *organization);
    let (status, body) = post(
        host,
        &format!("/internal/v1/organizations/{organization_id}/teams/create"),
        &team_body(Uuid::now_v7(), &[(members[0], None), (members[1], None)]),
    )
    .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::NOT_FOUND,
        "ORGANIZATION_NOT_FOUND",
    );

    // The Workspace takes a fresh ACTIVE Organization; the archived one stays.
    let replacement = Uuid::now_v7();
    let (status, body) = post(
        host,
        "/internal/v1/organizations/create",
        &json!({
            "requestId": Uuid::now_v7(),
            "organizationId": replacement,
            "displayName": "Replacement Org",
            "purpose": "Live again in the same project",
            "orchestratorProfileId": orchestrator,
            "workspaceId": workspace_id
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {body}");
    let (_, read) = get(host, &workspace_read_path(workspace_id)).await?;
    assert_eq!(read["organization"]["organizationId"], json!(replacement));

    // The original create still replays, answering the archived Organization.
    let (status, replay) = post(host, "/internal/v1/organizations/create", &create_request).await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {replay}");
    assert_eq!(replay["replayed"], json!(true));
    assert_eq!(replay["organization"], *organization);
    Ok(())
}

/// A pre-project-first Organization carries `workspaceId: null`, keeps its
/// reads and accepts archive as its only mutation (the store tests prove it
/// refuses the others).
async fn assert_unlinked_organization_contract(host: &TestHost, orchestrator: Uuid) -> TestResult {
    let unlinked = Uuid::now_v7();
    seed_unlinked_organization(host, unlinked, orchestrator)?;
    let (status, listed) = get(host, "/internal/v1/organizations").await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {listed}");
    let listed = listed["organizations"]
        .as_array()
        .ok_or("missing organizations")?;
    let legacy = listed
        .iter()
        .find(|organization| organization["organizationId"] == json!(unlinked))
        .ok_or("unlinked Organization missing from the list")?;
    assert_organization_wire(legacy);
    assert!(legacy["workspaceId"].is_null(), "unexpected: {legacy}");
    assert!(
        listed
            .iter()
            .filter(|organization| organization["organizationId"] != json!(unlinked))
            .all(|organization| organization["workspaceId"].is_string()),
        "a linked Organization lost its workspaceId"
    );

    let (status, ledger) = get(
        host,
        &format!("/internal/v1/organizations/{unlinked}/ledger"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {ledger}");
    assert_eq!(ledger["organization"], *legacy);

    let (status, archived) = post(
        host,
        &format!("/internal/v1/organizations/{unlinked}/archive"),
        &json!({ "requestId": Uuid::now_v7() }),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {archived}");
    assert_eq!(archived["organization"]["state"], json!("ARCHIVED"));
    assert!(archived["organization"]["workspaceId"].is_null());
    Ok(())
}

#[tokio::test]
async fn workspace_read_archive_and_unlinked_organizations_answer_the_project_first_contract()
-> TestResult {
    let host = TestHost::start("organization-project-first", ORG_DAG_MOCK_CLI_PY).await?;
    let orchestrator = profiles(&host, "orch", 1)?[0];
    let members = profiles(&host, "member", 2)?;
    assert_workspace_read_contract(&host, orchestrator, &members).await?;
    assert_archive_contract(&host, orchestrator, &members).await?;
    assert_unlinked_organization_contract(&host, orchestrator).await?;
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

/// An unknown, an unlinked (pre-P1) and an ARCHIVED Organization are not
/// found, whatever the Workspace, and leave no run behind (wire B4).
async fn assert_launch_refuses_organizations_without_authority(
    host: &TestHost,
    run_workspace: Uuid,
    team_id: Uuid,
    orchestrator: Uuid,
) -> TestResult {
    let worktree = host.worktree.to_string_lossy().into_owned();
    let unlinked = Uuid::now_v7();
    seed_unlinked_organization(host, unlinked, orchestrator)?;
    let archived = Uuid::now_v7();
    let archived_workspace = create_organization(host, archived, orchestrator).await?;
    let (status, body) = post(
        host,
        &format!("/internal/v1/organizations/{archived}/archive"),
        &json!({ "requestId": Uuid::now_v7() }),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {body}");

    for (workspace, organization) in [
        (run_workspace, Uuid::now_v7()),
        (run_workspace, unlinked),
        (archived_workspace, archived),
    ] {
        let (status, body) = post(
            host,
            &format!("/v1/workspaces/{workspace}/dag-runs/launch"),
            &launch_body(&worktree, Uuid::now_v7(), team_id, Some(organization)),
        )
        .await?;
        assert_rejected(
            status,
            &body,
            StatusCode::NOT_FOUND,
            "ORGANIZATION_NOT_FOUND",
        );
        let (status, listed) = get(host, &format!("/v1/workspaces/{workspace}/dag-runs")).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listed["runs"], json!([]), "a refused launch left a run");
    }
    Ok(())
}

#[tokio::test]
async fn organization_team_staffs_dag_run_in_its_linked_workspace_without_work_credit() -> TestResult
{
    let host = TestHost::start("organization-dag", ORG_DAG_MOCK_CLI_PY).await?;
    let orchestrator = profiles(&host, "orch", 1)?[0];
    let members = profiles(&host, "member", 2)?;
    let organization_id = Uuid::now_v7();
    let run_workspace = create_organization(&host, organization_id, orchestrator).await?;
    let team_id = Uuid::now_v7();
    let (status, body) = post(
        &host,
        &format!("/internal/v1/organizations/{organization_id}/teams/create"),
        &team_body(team_id, &[(members[0], None), (members[1], None)]),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {body}");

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

    // An ACTIVE Organization linked to another Workspace is refused before
    // any run exists, so nothing (not even an ABORTED run) is left behind.
    let other_workspace = create_organization(&host, Uuid::now_v7(), orchestrator).await?;
    let mismatched = launch_body(&worktree, Uuid::now_v7(), team_id, Some(organization_id));
    let (status, body) = post(
        &host,
        &format!("/v1/workspaces/{other_workspace}/dag-runs/launch"),
        &mismatched,
    )
    .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "ORGANIZATION_PROJECT_MISMATCH",
    );
    let (status, listed) =
        get(&host, &format!("/v1/workspaces/{other_workspace}/dag-runs")).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["runs"], json!([]), "a mismatched launch left a run");
    assert_launch_refuses_organizations_without_authority(
        &host,
        run_workspace,
        team_id,
        orchestrator,
    )
    .await?;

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
    let listed_runs = listed["runs"].as_array().ok_or("missing runs")?;
    // The refused launches into this Workspace created nothing.
    assert_eq!(listed_runs.len(), 1, "unexpected runs: {listed}");
    let listed_run = listed_runs
        .iter()
        .find(|run| run["dagRunId"] == json!(dag_run_id))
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
    let run_workspace = create_organization(&host, organization_id, orchestrator).await?;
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
    let OrganizationTeamDagRunStaffingSnapshot::Ready(staffing) =
        host.runtime.resolve_organization_team_dag_run_staffing(
            organization,
            WorkspaceId::from_uuid(run_workspace),
            team_id,
            request_id,
        )?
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

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn organization_team_member_persona_override_and_profile_fallback_over_http() -> TestResult {
    let host = TestHost::start("org-persona-wire", ORG_DAG_MOCK_CLI_PY).await?;

    // Create 3 profiles over HTTP: one orchestrator (no persona), two members with default personas.
    let (status, orch_body) = post(
        &host,
        "/internal/v1/agent-profiles",
        &json!({
            "requestId": Uuid::now_v7(),
            "stableName": "org-persona-orch",
            "displayName": "Org Persona Orchestrator",
            "preferredModel": MODEL,
            "preferredReasoning": "high",
            "baseCapabilities": ["orchestration"]
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {orch_body}");
    assert_eq!(
        orch_body["profile"].get("personaSkillId"),
        Some(&Value::Null),
        "personaSkillId must always be serialized (null when unset)"
    );
    let orchestrator: Uuid = orch_body["profile"]["profileId"]
        .as_str()
        .ok_or("missing orchestrator profileId")?
        .parse()?;

    let (status, bad_profile_body) = post(
        &host,
        "/internal/v1/agent-profiles",
        &json!({
            "requestId": Uuid::now_v7(),
            "stableName": "bad-persona",
            "displayName": "Bad Persona",
            "preferredModel": MODEL,
            "preferredReasoning": "high",
            "personaSkillId": "../escape",
            "baseCapabilities": []
        }),
    )
    .await?;
    assert!(
        matches!(
            status,
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
        ),
        "expected 400/422 for invalid profile personaSkillId, got {status}: {bad_profile_body}"
    );

    let (status, p1_body) = post(
        &host,
        "/internal/v1/agent-profiles",
        &json!({
            "requestId": Uuid::now_v7(),
            "stableName": "org-persona-p1",
            "displayName": "Member One",
            "preferredModel": MODEL,
            "preferredReasoning": "high",
            "personaSkillId": "persona-profile-default",
            "baseCapabilities": ["code"]
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {p1_body}");
    assert_eq!(
        p1_body["profile"]["personaSkillId"],
        json!("persona-profile-default")
    );
    let p1: Uuid = p1_body["profile"]["profileId"]
        .as_str()
        .ok_or("missing p1 profileId")?
        .parse()?;

    let (status, p2_body) = post(
        &host,
        "/internal/v1/agent-profiles",
        &json!({
            "requestId": Uuid::now_v7(),
            "stableName": "org-persona-p2",
            "displayName": "Member Two",
            "preferredModel": MODEL,
            "preferredReasoning": "high",
            "personaSkillId": "persona-profile-secondary",
            "baseCapabilities": ["code"]
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {p2_body}");
    let p2: Uuid = p2_body["profile"]["profileId"]
        .as_str()
        .ok_or("missing p2 profileId")?
        .parse()?;

    // Update profile 1 configuration via PUT and verify personaSkillId updates cleanly.
    let (status, updated_p1) = send_json_request(
        host.address,
        "PUT",
        &format!("/internal/v1/agent-profiles/{p1}/configuration"),
        &host.bearer,
        Some(&json!({
            "requestId": Uuid::now_v7(),
            "expectedRevision": 1,
            "displayName": "Member One Updated",
            "preferredModel": MODEL,
            "preferredReasoning": "high",
            "personaSkillId": "persona-profile-updated",
            "baseCapabilities": ["code"]
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {updated_p1}");
    assert_eq!(
        updated_p1["profile"]["personaSkillId"],
        json!("persona-profile-updated")
    );

    let organization_id = Uuid::now_v7();
    let workspace_id = create_organization(&host, organization_id, orchestrator).await?;
    let team_id = Uuid::now_v7();
    let teams_path = format!("/internal/v1/organizations/{organization_id}/teams/create");

    // Member 1 inherits profile persona; Member 2 overrides it at the team level.
    let (status, team_body) = post(
        &host,
        &teams_path,
        &json!({
            "requestId": Uuid::now_v7(),
            "teamId": team_id,
            "name": "Persona Squad",
            "purpose": "Verify override vs fallback",
            "maxMembers": 4,
            "members": [
                { "profileId": p1, "role": "Order API Developer" },
                { "profileId": p2, "role": "Microservice Architect", "personaSkillId": "persona-team-override" }
            ]
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {team_body}");
    let members = team_body["team"]["members"]
        .as_array()
        .ok_or("missing team members")?;
    let m1 = members
        .iter()
        .find(|m| m["profileId"] == json!(p1))
        .ok_or("missing m1")?;
    let m2 = members
        .iter()
        .find(|m| m["profileId"] == json!(p2))
        .ok_or("missing m2")?;
    assert_eq!(m1["personaSkillId"], json!("persona-profile-updated"));
    assert_eq!(m2["personaSkillId"], json!("persona-team-override"));

    // Verify staffing snapshot threads override.or(profile) onto TeamDagRunMemberCandidate.
    let OrganizationTeamDagRunStaffingSnapshot::Ready(staffing) =
        host.runtime.resolve_organization_team_dag_run_staffing(
            OrganizationId::from_uuid(organization_id)?,
            WorkspaceId::from_uuid(workspace_id),
            team_id,
            Uuid::now_v7(),
        )?
    else {
        return Err("expected Ready organization staffing snapshot".into());
    };
    let c1 = staffing
        .context
        .active_members
        .iter()
        .find(|c| {
            c.profile_id
                .map(heterarchy_orchestration_sessions::AgentProfileId::into_uuid)
                == Some(p1)
        })
        .ok_or("missing candidate 1")?;
    let c2 = staffing
        .context
        .active_members
        .iter()
        .find(|c| {
            c.profile_id
                .map(heterarchy_orchestration_sessions::AgentProfileId::into_uuid)
                == Some(p2)
        })
        .ok_or("missing candidate 2")?;
    assert_eq!(
        c1.persona_skill_id.as_deref(),
        Some("persona-profile-updated")
    );
    assert_eq!(
        c2.persona_skill_id.as_deref(),
        Some("persona-team-override")
    );

    // Reject malformed personaSkillId on add_member with 422 INVALID_INPUT.
    let extra = create_test_profile(&host.runtime, "extra-p", "Extra", CliEngine::Agy, MODEL)?;
    let add_path =
        format!("/internal/v1/organizations/{organization_id}/teams/{team_id}/members/add");
    let (status, err_body) = post(
        &host,
        &add_path,
        &json!({
            "requestId": Uuid::now_v7(),
            "expectedTeamRevision": 1,
            "profileId": extra,
            "role": "reviewer",
            "personaSkillId": "UpperCase/Bad"
        }),
    )
    .await?;
    assert_rejected(
        status,
        &err_body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "INVALID_INPUT",
    );

    host.shutdown().await
}

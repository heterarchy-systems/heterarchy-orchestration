//! Organization Mission HTTP contract (organization slice 2): the wire shape
//! of every Mission route (always-present keys, UPPERCASE enums, integer
//! weights), the failure codes, and one full merit loop over HTTP that
//! selects the first Team leader at the decision checkpoint.

#[path = "organization_http/harness.rs"]
#[expect(
    dead_code,
    reason = "shared harness; this file does not need the worktree"
)]
mod harness;

use std::collections::BTreeMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use harness::{
    TestHost, TestResult, create_test_profile, register_test_workspace_scope, send_json_request,
};
use heterarchy_orchestration_sessions::CliEngine;
use hyper::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

const MODEL: &str = "gemini-4-hydrogen";
const NOOP_CLI_PY: &str = "print('noop')\n";
const CLOCK_DEADLINE: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(100);

const MISSION_KEYS: [&str; 10] = [
    "missionId",
    "organizationId",
    "teamId",
    "purpose",
    "state",
    "closeReason",
    "revision",
    "createdAtMs",
    "closedAtMs",
    "plan",
];
const PLAN_KEYS: [&str; 12] = [
    "planId",
    "state",
    "revision",
    "t0CommitAtMs",
    "t1SubmissionCutoffMs",
    "t2CheckpointMs",
    "startedAtMs",
    "factRevision",
    "candidates",
    "obligations",
    "ledger",
    "dispositions",
];
const LEADERSHIP_KEYS: [&str; 6] = [
    "state",
    "leaderParticipationId",
    "leaderProfileId",
    "revision",
    "basis",
    "updatedAtMs",
];
const DISPOSITION_KEYS: [&str; 16] = [
    "dispositionId",
    "sequence",
    "kind",
    "factRevision",
    "leadershipRevisionBefore",
    "leadershipRevisionAfter",
    "meritOutcome",
    "selectedParticipationId",
    "holdReason",
    "holdCandidateParticipationId",
    "leaderlessReason",
    "tiedCandidateParticipationIds",
    "revalidated",
    "reason",
    "members",
    "recordedAtMs",
];

fn now_ms() -> TestResult<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

fn assert_keys(value: &Value, keys: &[&str]) {
    let object = value.as_object().map(serde_json::Map::len);
    assert_eq!(object, Some(keys.len()), "unexpected keys: {value}");
    for key in keys {
        assert!(value.get(*key).is_some(), "missing {key}: {value}");
    }
}

fn assert_rejected(status: StatusCode, body: &Value, expected: StatusCode, code: &str) {
    assert_eq!(status, expected, "unexpected body: {body}");
    assert_eq!(body["code"], json!(code), "unexpected body: {body}");
    assert_eq!(body["retryable"], json!(false));
}

/// One Organization with Teams over existing Agent Profiles.
struct Org {
    host: TestHost,
    id: Uuid,
    orchestrator: Value,
    /// Participation id by profile index.
    members: BTreeMap<usize, Value>,
}

impl Org {
    async fn start(label: &str, teams: &[(Uuid, &[usize])]) -> TestResult<Self> {
        let host = TestHost::start(label, NOOP_CLI_PY).await?;
        let profile = |name: &str| {
            create_test_profile(
                &host.runtime,
                name,
                &format!("{name} agent"),
                CliEngine::Agy,
                MODEL,
            )
        };
        let orchestrator = profile("orchestrator")?;
        let count = teams
            .iter()
            .map(|(_, members)| members.len())
            .sum::<usize>();
        let profiles = (0..count)
            .map(|index| profile(&format!("member-{index}")))
            .collect::<TestResult<Vec<_>>>()?;
        let id = Uuid::now_v7();
        let workspace_id = register_test_workspace_scope(&host.runtime)?;
        let (status, created) = Self::send(
            &host,
            "POST",
            "/internal/v1/organizations/create",
            Some(&json!({
                "requestId": Uuid::now_v7(),
                "organizationId": id,
                "displayName": "Merit Org",
                "purpose": "Select leaders by merit",
                "orchestratorProfileId": orchestrator,
                "workspaceId": workspace_id
            })),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED, "unexpected body: {created}");
        let mut members = BTreeMap::new();
        for (team_id, indexes) in teams {
            let (status, team) = Self::send(
                &host,
                "POST",
                &format!("/internal/v1/organizations/{id}/teams/create"),
                Some(&json!({
                    "requestId": Uuid::now_v7(),
                    "teamId": team_id,
                    "name": "Core",
                    "purpose": "Deliver the core slice",
                    "maxMembers": 4,
                    "members": indexes
                        .iter()
                        .map(|index| json!({ "profileId": profiles[*index], "role": null }))
                        .collect::<Vec<_>>()
                })),
            )
            .await?;
            assert_eq!(status, StatusCode::CREATED, "unexpected body: {team}");
            for member in team["team"]["members"].as_array().ok_or("members")? {
                let index = profiles
                    .iter()
                    .position(|profile| json!(profile) == member["profileId"])
                    .ok_or("member profile")?;
                members.insert(index, member["participationId"].clone());
            }
        }
        Ok(Self {
            orchestrator: created["organization"]["orchestrator"]["participationId"].clone(),
            host,
            id,
            members,
        })
    }

    async fn send(
        host: &TestHost,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> TestResult<(StatusCode, Value)> {
        send_json_request(host.address, method, path, &host.bearer, body).await
    }

    fn missions(&self, team: Uuid) -> String {
        format!(
            "/internal/v1/organizations/{}/teams/{team}/missions",
            self.id
        )
    }

    fn member(&self, index: usize) -> TestResult<Value> {
        Ok(self.members.get(&index).ok_or("member")?.clone())
    }

    async fn post(&self, path: &str, body: &Value) -> TestResult<(StatusCode, Value)> {
        Self::send(&self.host, "POST", path, Some(body)).await
    }

    async fn get(&self, path: &str) -> TestResult<(StatusCode, Value)> {
        Self::send(&self.host, "GET", path, None).await
    }

    /// POST that must succeed with the Mission response shape.
    async fn ok(&self, path: &str, body: &Value) -> TestResult<Value> {
        let (status, response) = self.post(path, body).await?;
        assert!(status.is_success(), "{path}: {response}");
        assert_keys(&response, &["mission", "leadership", "replayed"]);
        assert_keys(&response["mission"], &MISSION_KEYS);
        assert_keys(&response["leadership"], &LEADERSHIP_KEYS);
        if !response["mission"]["plan"].is_null() {
            assert_keys(&response["mission"]["plan"], &PLAN_KEYS);
        }
        Ok(response)
    }

    /// Repeat a fresh command until the server clock passes a gate.
    async fn after_gate(
        &self,
        path: &str,
        gate: &str,
        body: impl Fn() -> Value,
    ) -> TestResult<Value> {
        let deadline = Instant::now() + CLOCK_DEADLINE;
        loop {
            let (status, response) = self.post(path, &body()).await?;
            if response["code"] != json!(gate) {
                assert!(status.is_success(), "{path}: {response}");
                return Ok(response);
            }
            if Instant::now() > deadline {
                return Err(format!("{gate} did not pass before the deadline").into());
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }
}

fn publish_body(
    plan_id: Uuid,
    expected: u64,
    t1: i64,
    candidates: &[Value],
    obligations: &[(Uuid, Value, u64)],
) -> Value {
    json!({
        "requestId": Uuid::now_v7(),
        "planId": plan_id,
        "expectedPlanRevision": expected,
        "t1SubmissionCutoffMs": t1,
        "t2CheckpointMs": t1 + 500,
        "candidateParticipationIds": candidates,
        "obligations": obligations
            .iter()
            .map(|(id, assignee, weight)| json!({
                "obligationId": id,
                "assigneeParticipationId": assignee,
                "weight": weight,
                "acceptanceCriteria": "The capability passes its acceptance tests"
            }))
            .collect::<Vec<_>>()
    })
}

fn verdict_body(
    obligation: Uuid,
    expected: u64,
    verdict: &str,
    submission: Option<Uuid>,
    verifier: &Value,
) -> Value {
    json!({
        "requestId": Uuid::now_v7(),
        "verdictId": Uuid::now_v7(),
        "obligationId": obligation,
        "expectedVerdictSequence": expected,
        "verdict": verdict,
        "submissionId": submission,
        "verifierParticipationId": verifier,
        "rationale": "Checked against the acceptance criteria"
    })
}

fn evidence_body(kind: &str, submission: Option<Uuid>) -> Value {
    json!({
        "requestId": Uuid::now_v7(),
        "evidenceId": Uuid::now_v7(),
        "kind": kind,
        "summary": "Reviewed the delivered capability",
        "submissionId": submission,
        "dagRunId": null
    })
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn mission_routes_answer_contract_shapes_and_failure_codes() -> TestResult {
    let team = Uuid::now_v7();
    let org = Org::start("organization-missions", &[(team, &[0, 1, 2])]).await?;
    let base = org.missions(team);

    let (status, listed) = org.get(&base).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {listed}");
    assert_keys(&listed, &["teamId", "leadership", "missions"]);
    assert_keys(&listed["leadership"], &LEADERSHIP_KEYS);
    assert_eq!(listed["missions"], json!([]));
    let (status, body) = org.get(&org.missions(Uuid::now_v7())).await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "NOT_FOUND");
    let (status, body) = org
        .get(&format!(
            "/internal/v1/organizations/{}/teams/{team}/missions",
            Uuid::now_v7()
        ))
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::NOT_FOUND,
        "ORGANIZATION_NOT_FOUND",
    );

    // Create and abandon a draft.
    let create = |mission: Uuid| json!({ "requestId": Uuid::now_v7(), "missionId": mission, "purpose": "Deliver the core capability" });
    let (status, body) = org
        .post(
            &format!("{base}/create"),
            &json!({ "requestId": Uuid::now_v7(), "missionId": "NOT-A-UUID", "purpose": "x" }),
        )
        .await?;
    assert_rejected(status, &body, StatusCode::BAD_REQUEST, "INVALID_IDENTITY");
    let (status, body) = org
        .post(
            &format!("{base}/create"),
            &json!({ "requestId": Uuid::now_v7(), "missionId": Uuid::now_v7(), "purpose": "   " }),
        )
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "INVALID_INPUT",
    );
    let draft = Uuid::now_v7();
    let draft_body = create(draft);
    let (status, created) = org.post(&format!("{base}/create"), &draft_body).await?;
    assert_eq!(status, StatusCode::CREATED, "unexpected body: {created}");
    assert_keys(&created["mission"], &MISSION_KEYS);
    assert_eq!(created["mission"]["state"], json!("OPEN"));
    assert!(created["mission"]["plan"].is_null());
    assert!(created["mission"]["closeReason"].is_null());
    assert_eq!(created["leadership"]["basis"], json!("CREATED"));
    let (status, replay) = org.post(&format!("{base}/create"), &draft_body).await?;
    assert!(status.is_success());
    assert_eq!(replay["replayed"], json!(true));
    let mut reused = draft_body.clone();
    reused["purpose"] = json!("Another purpose");
    let (status, body) = org.post(&format!("{base}/create"), &reused).await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "REQUEST_ID_REUSED");
    let (status, body) = org
        .post(&format!("{base}/create"), &create(Uuid::now_v7()))
        .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "MISSION_ALREADY_OPEN");
    let closed = org
        .ok(
            &format!("{base}/{draft}/close"),
            &json!({ "requestId": Uuid::now_v7() }),
        )
        .await?;
    assert_eq!(closed["mission"]["state"], json!("CLOSED"));
    assert_eq!(
        closed["mission"]["closeReason"],
        json!("ABANDONED_BEFORE_START")
    );
    let (status, body) = org.get(&format!("{base}/{}", Uuid::now_v7())).await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "MISSION_NOT_FOUND");

    // Publish and start a plan.
    let mission = Uuid::now_v7();
    let path = format!("{base}/{mission}");
    org.post(&format!("{base}/create"), &create(mission))
        .await?;
    let (m0, m1) = (org.member(0)?, org.member(1)?);
    let (o0, o1) = (Uuid::now_v7(), Uuid::now_v7());
    let plan_id = Uuid::now_v7();
    let t1 = now_ms()? + 600_000;
    let obligations = [(o0, m0.clone(), 3), (o1, m1.clone(), 1)];
    let (status, body) = org
        .post(
            &format!("{path}/plan/publish"),
            &publish_body(plan_id, 0, t1, &[org.member(2)?], &obligations),
        )
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "INVALID_PLAN",
    );
    let (status, body) = org
        .post(
            &format!("{path}/plan/publish"),
            &publish_body(plan_id, 0, 1_000, &[], &obligations),
        )
        .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "PLAN_TIMELINE_INVALID");
    let published = org
        .ok(
            &format!("{path}/plan/publish"),
            &publish_body(plan_id, 0, t1, std::slice::from_ref(&m0), &obligations),
        )
        .await?;
    let plan = &published["mission"]["plan"];
    assert_eq!(plan["state"], json!("DRAFT"));
    assert_eq!(plan["factRevision"], json!(0));
    assert!(plan["startedAtMs"].is_null());
    assert_eq!(plan["ledger"], json!([]));
    assert_eq!(plan["obligations"][0]["status"], json!("PENDING"));
    assert_eq!(plan["obligations"][0]["dueAtMs"], json!(t1));
    assert_eq!(
        plan["candidates"][0]["effectiveResponse"],
        json!("NO_RESPONSE")
    );
    assert!(plan["candidates"][0]["recordedResponse"].is_null());
    let start =
        |expected: u64| json!({ "requestId": Uuid::now_v7(), "expectedPlanRevision": expected });
    let (status, body) = org.post(&format!("{path}/plan/start"), &start(2)).await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "STALE_PLAN_REVISION");
    let started = org.ok(&format!("{path}/plan/start"), &start(1)).await?;
    assert_eq!(started["mission"]["plan"]["state"], json!("STARTED"));
    assert_eq!(started["mission"]["plan"]["factRevision"], json!(1));
    let (status, body) = org
        .post(
            &format!("{path}/close"),
            &json!({ "requestId": Uuid::now_v7() }),
        )
        .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "PLAN_ALREADY_STARTED");

    // Facts.
    let submission = Uuid::now_v7();
    let submit = |obligation: Uuid, id: Uuid| json!({ "requestId": Uuid::now_v7(), "submissionId": id, "obligationId": obligation, "summary": "Delivered", "dagRunId": null });
    let (status, body) = org
        .post(
            &format!("{path}/submissions/record"),
            &submit(Uuid::now_v7(), Uuid::now_v7()),
        )
        .await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "OBLIGATION_NOT_FOUND");
    let submitted = org
        .ok(
            &format!("{path}/submissions/record"),
            &submit(o0, submission),
        )
        .await?;
    let recorded = &submitted["mission"]["plan"]["obligations"][0]["submissions"][0];
    assert_keys(
        recorded,
        &[
            "submissionId",
            "summary",
            "dagRunId",
            "submittedAtMs",
            "late",
        ],
    );
    assert_eq!(recorded["late"], json!(false));

    let verdicts = format!("{path}/verdicts/record");
    let (status, body) = org
        .post(
            &verdicts,
            &verdict_body(o0, 0, "MAYBE", None, &org.orchestrator),
        )
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "INVALID_INPUT",
    );
    let (status, body) = org
        .post(
            &verdicts,
            &verdict_body(o0, 0, "ACCEPTED", Some(submission), &m0),
        )
        .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "VERIFIER_IS_ASSIGNEE");
    let (status, body) = org
        .post(
            &verdicts,
            &verdict_body(o1, 0, "CONFIRMED_UNFULFILLED", None, &org.orchestrator),
        )
        .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "VERDICT_BEFORE_CUTOFF");
    let (status, body) = org
        .post(
            &verdicts,
            &verdict_body(o1, 0, "ACCEPTED", Some(submission), &org.orchestrator),
        )
        .await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "SUBMISSION_NOT_FOUND");
    let accepted = org
        .ok(
            &verdicts,
            &verdict_body(o0, 0, "ACCEPTED", Some(submission), &org.orchestrator),
        )
        .await?;
    let obligation = &accepted["mission"]["plan"]["obligations"][0];
    assert_eq!(obligation["status"], json!("ACCEPTED"));
    assert_eq!(obligation["verdictSequence"], json!(1));
    assert_keys(
        &obligation["verdicts"][0],
        &[
            "verdictId",
            "sequence",
            "verdict",
            "submissionId",
            "verifierParticipationId",
            "verifierProfileId",
            "rationale",
            "recordedAtMs",
        ],
    );
    let (status, body) = org
        .post(
            &verdicts,
            &verdict_body(o0, 0, "ACCEPTED", Some(submission), &org.orchestrator),
        )
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "STALE_VERDICT_SEQUENCE",
    );

    let candidate = |index: &Value, tail: &str| {
        format!(
            "{path}/candidates/{}/{tail}",
            index.as_str().unwrap_or_default()
        )
    };
    let respond = |response: &str| json!({ "requestId": Uuid::now_v7(), "response": response });
    let (status, body) = org
        .post(&candidate(&m0, "responses/record"), &respond("MAYBE"))
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "INVALID_INPUT",
    );
    let (status, body) = org
        .post(&candidate(&m1, "responses/record"), &respond("ACCEPTED"))
        .await?;
    assert_rejected(status, &body, StatusCode::CONFLICT, "NOT_A_CANDIDATE");
    let responded = org
        .ok(&candidate(&m0, "responses/record"), &respond("ACCEPTED"))
        .await?;
    assert_eq!(
        responded["mission"]["plan"]["candidates"][0]["recordedResponse"],
        json!("ACCEPTED")
    );
    let (status, body) = org
        .post(
            &candidate(&m0, "evidence/record"),
            &evidence_body("OPINION", None),
        )
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "INVALID_INPUT",
    );
    let evidenced = org
        .ok(
            &candidate(&m0, "evidence/record"),
            &evidence_body("SUBSTANTIVE_WORK", Some(submission)),
        )
        .await?;
    let evidence = &evidenced["mission"]["plan"]["candidates"][0]["evidence"][0];
    assert_keys(
        evidence,
        &[
            "evidenceId",
            "kind",
            "summary",
            "submissionId",
            "dagRunId",
            "recordedAtMs",
        ],
    );
    assert_eq!(evidence["kind"], json!("SUBSTANTIVE_WORK"));

    let fact_revision = evidenced["mission"]["plan"]["factRevision"].clone();
    let (status, body) = org
        .post(
            &format!("{path}/dispositions/evaluate"),
            &json!({ "requestId": Uuid::now_v7(), "dispositionId": Uuid::now_v7(), "expectedFactRevision": fact_revision, "expectedLeadershipRevision": 1, "revalidatedEligibleCandidateIds": null }),
        )
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "CHECKPOINT_NOT_REACHED",
    );
    let (status, body) = org
        .post(
            &format!("{path}/dispositions/replan"),
            &json!({ "requestId": Uuid::now_v7(), "dispositionId": Uuid::now_v7(), "expectedFactRevision": fact_revision, "reason": "Scope changed" }),
        )
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "CHECKPOINT_NOT_REACHED",
    );

    let (status, read) = org.get(&path).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {read}");
    assert_keys(&read, &["mission"]);
    assert_eq!(read["mission"], evidenced["mission"]);
    let ledger = read["mission"]["plan"]["ledger"]
        .as_array()
        .ok_or("ledger")?;
    assert_eq!(ledger.len(), 3);
    for row in ledger {
        assert_keys(
            row,
            &[
                "participationId",
                "profileId",
                "joined",
                "candidate",
                "performance",
            ],
        );
        assert_keys(
            &row["performance"],
            &[
                "acceptedWeight",
                "obligationWeight",
                "pendingWeight",
                "state",
            ],
        );
        assert!(row["performance"]["acceptedWeight"].is_u64());
    }
    println!("OrganizationMissionReadResponse (started plan) example: {read}");

    let (status, listed) = org.get(&base).await?;
    assert_eq!(status, StatusCode::OK);
    let summaries = listed["missions"].as_array().ok_or("missions")?;
    assert_eq!(summaries.len(), 2);
    assert_keys(
        &summaries[0],
        &[
            "missionId",
            "purpose",
            "state",
            "closeReason",
            "createdAtMs",
            "closedAtMs",
            "planState",
            "latestDispositionKind",
            "meritOutcome",
        ],
    );
    assert_eq!(summaries[0]["planState"], json!("STARTED"));
    assert!(summaries[1]["planState"].is_null());
    org.host.shutdown().await
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn mission_full_loop_selects_the_first_leader_at_the_checkpoint() -> TestResult {
    let (team, other) = (Uuid::now_v7(), Uuid::now_v7());
    let org = Org::start(
        "organization-merit-loop",
        &[(team, &[0, 1, 2]), (other, &[3, 4])],
    )
    .await?;
    let (m0, m1, m3) = (org.member(0)?, org.member(1)?, org.member(3)?);
    let (o0, o1, o3) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    let t1 = now_ms()? + 3_000;

    // Team 1 runs the merit loop; Team 2 replans a performance-only plan.
    let path = format!("{}/{}", org.missions(team), Uuid::now_v7());
    let other_path = format!("{}/{}", org.missions(other), Uuid::now_v7());
    for (target, candidates, obligations) in [
        (
            &path,
            vec![m0.clone(), m1.clone()],
            vec![(o0, m0.clone(), 2), (o1, m1.clone(), 1)],
        ),
        (&other_path, vec![], vec![(o3, m3.clone(), 1)]),
    ] {
        let (base, mission) = target.rsplit_once('/').ok_or("path")?;
        let (status, body) = org
            .post(&format!("{base}/create"), &json!({ "requestId": Uuid::now_v7(), "missionId": mission, "purpose": "Deliver and decide" }))
            .await?;
        assert_eq!(status, StatusCode::CREATED, "unexpected body: {body}");
        org.ok(
            &format!("{target}/plan/publish"),
            &publish_body(Uuid::now_v7(), 0, t1, &candidates, &obligations),
        )
        .await?;
        org.ok(
            &format!("{target}/plan/start"),
            &json!({ "requestId": Uuid::now_v7(), "expectedPlanRevision": 1 }),
        )
        .await?;
    }

    let submission = Uuid::now_v7();
    org.ok(
        &format!("{path}/submissions/record"),
        &json!({ "requestId": Uuid::now_v7(), "submissionId": submission, "obligationId": o0, "summary": "Delivered", "dagRunId": null }),
    )
    .await?;
    org.ok(
        &format!("{path}/verdicts/record"),
        &verdict_body(o0, 0, "ACCEPTED", Some(submission), &org.orchestrator),
    )
    .await?;
    for (member, submission) in [(&m0, Some(submission)), (&m1, None)] {
        let candidate = format!(
            "{path}/candidates/{}",
            member.as_str().ok_or("participation")?
        );
        org.ok(
            &format!("{candidate}/responses/record"),
            &json!({ "requestId": Uuid::now_v7(), "response": "ACCEPTED" }),
        )
        .await?;
        org.ok(
            &format!("{candidate}/evidence/record"),
            &evidence_body("SUBSTANTIVE_WORK", submission),
        )
        .await?;
        org.ok(
            &format!("{candidate}/evidence/record"),
            &evidence_body("QUALIFICATION", None),
        )
        .await?;
    }

    // After T1 the missing obligation is confirmed unfulfilled.
    let confirmed = org
        .after_gate(
            &format!("{path}/verdicts/record"),
            "VERDICT_BEFORE_CUTOFF",
            || verdict_body(o1, 0, "CONFIRMED_UNFULFILLED", None, &org.orchestrator),
        )
        .await?;
    let fact_revision = confirmed["mission"]["plan"]["factRevision"].clone();
    let evaluate = json!({
        "requestId": Uuid::now_v7(),
        "dispositionId": Uuid::now_v7(),
        "expectedFactRevision": fact_revision,
        "expectedLeadershipRevision": 1,
        "revalidatedEligibleCandidateIds": null
    });
    let selected = org
        .after_gate(
            &format!("{path}/dispositions/evaluate"),
            "CHECKPOINT_NOT_REACHED",
            || {
                let mut body = evaluate.clone();
                body["requestId"] = json!(Uuid::now_v7());
                body["dispositionId"] = json!(Uuid::now_v7());
                body
            },
        )
        .await?;
    println!("OrganizationMissionResponse (evaluate, SELECTED) example: {selected}");
    assert_keys(&selected, &["mission", "leadership", "replayed"]);
    let leadership = &selected["leadership"];
    assert_eq!(leadership["state"], json!("ACTIVE"));
    assert_eq!(leadership["basis"], json!("MERIT_SELECTED"));
    assert_eq!(leadership["revision"], json!(2));
    assert_eq!(leadership["leaderParticipationId"], m0);
    let mission = &selected["mission"];
    assert_eq!(mission["state"], json!("CLOSED"));
    assert_eq!(mission["closeReason"], json!("PLAN_DECIDED"));
    assert_eq!(mission["plan"]["state"], json!("DECIDED"));
    let disposition = &mission["plan"]["dispositions"][0];
    assert_keys(disposition, &DISPOSITION_KEYS);
    assert_eq!(disposition["kind"], json!("DECIDED"));
    assert_eq!(disposition["meritOutcome"], json!("SELECTED"));
    assert_eq!(disposition["selectedParticipationId"], m0);
    assert_eq!(disposition["leadershipRevisionBefore"], json!(1));
    assert_eq!(disposition["leadershipRevisionAfter"], json!(2));
    assert_eq!(disposition["tiedCandidateParticipationIds"], json!([]));
    assert_eq!(disposition["revalidated"], json!(false));
    assert!(disposition["reason"].is_null());
    let members = disposition["members"].as_array().ok_or("members")?;
    assert_eq!(members.len(), 3);
    for member in members {
        assert_keys(
            member,
            &[
                "participationId",
                "candidate",
                "effectiveResponse",
                "substantiveWorkEvidenceId",
                "qualificationEvidenceId",
                "tied",
                "performance",
            ],
        );
    }
    let winner = members
        .iter()
        .find(|member| member["participationId"] == m0)
        .ok_or("winner")?;
    assert_eq!(
        winner["performance"],
        json!({ "acceptedWeight": 2, "obligationWeight": 2, "pendingWeight": 0, "state": "FINAL" })
    );

    // The slice 1 ledger shows the merit-selected leader.
    let (status, ledger) = org
        .get(&format!("/internal/v1/organizations/{}/ledger", org.id))
        .await?;
    assert_eq!(status, StatusCode::OK);
    let team_row = ledger["teams"]
        .as_array()
        .ok_or("teams")?
        .iter()
        .find(|row| row["team"]["teamId"] == json!(team))
        .ok_or("team")?;
    assert_eq!(team_row["leadership"], *leadership);
    let (status, listed) = org.get(&org.missions(team)).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        listed["missions"][0]["latestDispositionKind"],
        json!("DECIDED")
    );
    assert_eq!(listed["missions"][0]["meritOutcome"], json!("SELECTED"));

    let replan = org
        .after_gate(&format!("{other_path}/dispositions/replan"), "CHECKPOINT_NOT_REACHED", || {
            json!({ "requestId": Uuid::now_v7(), "dispositionId": Uuid::now_v7(), "expectedFactRevision": 1, "reason": "Scope changed" })
        })
        .await?;
    let replanned = &replan["mission"];
    assert_eq!(replanned["closeReason"], json!("PLAN_REPLANNED"));
    assert_eq!(replanned["plan"]["state"], json!("REPLANNED"));
    let disposition = &replanned["plan"]["dispositions"][0];
    assert_keys(disposition, &DISPOSITION_KEYS);
    assert_eq!(disposition["kind"], json!("REPLAN"));
    assert_eq!(disposition["reason"], json!("Scope changed"));
    assert_eq!(disposition["members"], json!([]));
    assert_eq!(replan["leadership"]["basis"], json!("CREATED"));
    org.host.shutdown().await
}

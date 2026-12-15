//! Organization governance HTTP contract: the wire shape of every governance
//! route and the main failure codes, the owner's recall request, and the
//! successor standing the system-run selection reads. No route opens, runs
//! or decides a recall or a successor selection by itself: `advance` only
//! runs the due steps (see `recall` and `succession`). The host runs no
//! governance ticker, so every step is one a test drives.
//!
//! The routes take no clock override. The Organization, its Team, the merit
//! seat and one closed Mission are recorded hours in the past through the
//! clock parameter of the Runtime facade.

#[path = "organization_http/harness.rs"]
#[expect(
    dead_code,
    reason = "shared harness; this file does not need the worktree"
)]
mod harness;
#[path = "organization_governance_http/open_decisions.rs"]
mod open_decisions;
#[path = "organization_governance_http/orchestrator.rs"]
mod orchestrator;
#[path = "organization_governance_http/recall.rs"]
mod recall;
#[path = "organization_governance_http/succession.rs"]
mod succession;

use std::net::SocketAddr;
use std::time::{SystemTime, UNIX_EPOCH};

use forge_domain::TimestampMillis;
use harness::{
    TestHost, TestResult, create_test_profile, register_test_workspace_scope, send_json_request,
};
use heterarchy_orchestration_operations::organization::mission::{
    EvaluateMissionDisposition, MissionCandidateResponse, MissionEvidenceKind,
    MissionObligationInput, MissionVerdictInput, OrganizationMissionCommand,
    OrganizationMissionReceipt, OrganizationMissionRequest, PublishMissionPlan,
    RecordMissionCandidateEvidence, RecordMissionSubmission, RecordMissionVerdict,
};
use heterarchy_orchestration_operations::organization::{
    CreateOrganizationCommand, CreateOrganizationTeamCommand, OrganizationId,
    OrganizationTeamMemberInput, RemoveOrganizationTeamMemberCommand,
};
use heterarchy_orchestration_operations::{OperationsError, WorkspaceParticipationId};
use heterarchy_orchestration_runtime::OrchestrationRuntime;
use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine};
use hyper::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

const MODEL: &str = "gemini-4-hydrogen";
const NOOP_CLI_PY: &str = "print('noop')\n";

const MOTION_KEYS: [&str; 32] = [
    "motionId",
    "organizationId",
    "teamId",
    "kind",
    "state",
    "revision",
    "leadershipRevisionAtOpen",
    "leadershipRevisionAfter",
    "incumbentParticipationId",
    "incumbentProfileId",
    "nomineeParticipationId",
    "nomineeProfileId",
    "registeredMemberCount",
    "incumbentIncluded",
    "electorateCount",
    "requiredQuorum",
    "minimumYesVotes",
    "openedAtMs",
    "deadlineAtMs",
    "closedAtMs",
    "outcome",
    "voidReason",
    "lockoutUntilMs",
    "tally",
    "roster",
    "ballots",
    "proceedings",
    "opinions",
    "ballotActs",
    "exclusions",
    "turns",
    "invalidCount",
];
const ROSTER_KEYS: [&str; 9] = [
    "participationId",
    "profileId",
    "joinedAtMs",
    "joined",
    "position",
    "eligibility",
    "performanceDispositionId",
    "acceptedWeight",
    "obligationWeight",
];
const BALLOT_KEYS: [&str; 5] = [
    "voterParticipationId",
    "voterProfileId",
    "sequence",
    "choice",
    "recordedAtMs",
];
const SUMMARY_KEYS: [&str; 9] = [
    "motionId",
    "kind",
    "state",
    "outcome",
    "voidReason",
    "openedAtMs",
    "deadlineAtMs",
    "closedAtMs",
    "lockoutUntilMs",
];
const GOVERNANCE_KEYS: [&str; 9] = [
    "openMotion",
    "recallLockedUntilMs",
    "openSelection",
    "ownerDecision",
    "successorStanding",
    "successorWaiting",
    "successorPolicy",
    "ownerReview",
    "pendingSignals",
];
const LEADERSHIP_KEYS: [&str; 6] = [
    "state",
    "leaderParticipationId",
    "leaderProfileId",
    "revision",
    "basis",
    "updatedAtMs",
];
const TEAM_OWNER_DECISION_KEYS: [&str; 9] = [
    "decisionId",
    "kind",
    "state",
    "leadershipRevisionAtOpen",
    "openingSelectionId",
    "openedAtMs",
    "resolution",
    "closedAtMs",
    "allowedResolutions",
];

fn now_ms() -> TestResult<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

fn clock(ms: i64) -> impl FnOnce() -> Result<TimestampMillis, OperationsError> {
    move || TimestampMillis::new(ms).map_err(|_| OperationsError::Bounds("test clock"))
}

fn assert_keys(value: &Value, keys: &[&str]) {
    let object = value.as_object().map(serde_json::Map::len);
    assert_eq!(object, Some(keys.len()), "unexpected keys: {value}");
    for key in keys {
        assert!(value.get(*key).is_some(), "missing {key}: {value}");
    }
}

fn assert_motion(motion: &Value) {
    assert_keys(motion, &MOTION_KEYS);
    for entry in motion["roster"].as_array().into_iter().flatten() {
        assert_keys(entry, &ROSTER_KEYS);
    }
    for ballot in motion["ballots"].as_array().into_iter().flatten() {
        assert_keys(ballot, &BALLOT_KEYS);
    }
}

fn assert_rejected(status: StatusCode, body: &Value, expected: StatusCode, code: &str) {
    assert_eq!(status, expected, "unexpected body: {body}");
    assert_eq!(body["code"], json!(code), "unexpected body: {body}");
    assert_eq!(body["retryable"], json!(false));
}

/// One Organization and one Team of four whose members joined three hours
/// ago, with member 0 seated through the merit loop, all via the facade.
struct Governed {
    host: TestHost,
    organization: OrganizationId,
    team: Uuid,
    orchestrator: WorkspaceParticipationId,
    orchestrator_profile: AgentProfileId,
    members: Vec<WorkspaceParticipationId>,
    member_profiles: Vec<AgentProfileId>,
    team_revision: u64,
}

/// A member's execution preference; `None` creates a profile without one.
type Preference = Option<(CliEngine, &'static str)>;
const AGY: Preference = Some((CliEngine::Agy, MODEL));

fn governed_profile(
    runtime: &OrchestrationRuntime,
    name: &str,
    preference: Preference,
) -> TestResult<AgentProfileId> {
    let id = if let Some((engine, model)) = preference {
        create_test_profile(runtime, name, &format!("{name} agent"), engine, model)?
    } else {
        let command = heterarchy_orchestration_runtime::AgentProfileCreateCommand {
            request_id: Uuid::now_v7(),
            stable_name: name.to_owned(),
            display_name: format!("{name} agent"),
            preferred_model: None,
            preferred_reasoning: None,
            persona_skill_id: None,
            base_capabilities: vec!["code".to_owned()],
            created_at_ms: 1_000,
        };
        runtime
            .create_agent_profile_with_execution_preference(command, None)?
            .profile
            .profile_id
    };
    Ok(AgentProfileId::from_uuid(id)?)
}

/// Team `name` of `profiles` formed at `at`: its id, its members in
/// profile order and its revision.
fn form_team(
    runtime: &OrchestrationRuntime,
    organization: OrganizationId,
    name: &str,
    profiles: &[AgentProfileId],
    at: i64,
) -> TestResult<(Uuid, Vec<WorkspaceParticipationId>, u64)> {
    let team = Uuid::now_v7();
    let formed = runtime.create_organization_team(&CreateOrganizationTeamCommand {
        request_id: Uuid::now_v7(),
        organization_id: organization,
        team_id: team,
        name: name.to_owned(),
        purpose: "Deliver the core slice".to_owned(),
        max_members: 4,
        members: profiles
            .iter()
            .map(|profile_id| OrganizationTeamMemberInput {
                profile_id: *profile_id,
                role: None,
                persona_skill_id: None,
            })
            .collect(),
        observed_at: TimestampMillis::new(at)?,
    })??;
    let members = profiles
        .iter()
        .map(|profile_id| {
            formed
                .team
                .members()
                .iter()
                .find(|member| member.profile_id() == Some(profile_id.into_uuid()))
                .map(heterarchy_orchestration_operations::TeamMemberRecord::participation_id)
                .ok_or_else(|| "member".into())
        })
        .collect::<TestResult<Vec<_>>>()?;
    Ok((team, members, formed.team.team().revision()))
}

impl Governed {
    async fn start(runner: Option<SocketAddr>) -> TestResult<Self> {
        Self::start_with(runner, [AGY; 4]).await
    }

    async fn start_with(
        runner: Option<SocketAddr>,
        preferences: [Preference; 4],
    ) -> TestResult<Self> {
        let host =
            TestHost::start_with_runner("organization-governance", NOOP_CLI_PY, runner, false)
                .await?;
        let base = now_ms()? - 3 * 3_600_000;
        let organization = OrganizationId::from_uuid(Uuid::now_v7())?;
        let orchestrator_profile = governed_profile(&host.runtime, "orchestrator", AGY)?;
        let workspace_id = register_test_workspace_scope(&host.runtime)?;
        let created = host
            .runtime
            .create_organization(&CreateOrganizationCommand {
                request_id: Uuid::now_v7(),
                organization_id: organization,
                workspace_id: forge_domain::WorkspaceId::from_uuid(workspace_id),
                display_name: "Governed Org".to_owned(),
                purpose: "Recall and elect leaders".to_owned(),
                orchestrator_profile_id: orchestrator_profile,
                observed_at: TimestampMillis::new(base)?,
            })??;
        let profiles = preferences
            .iter()
            .enumerate()
            .map(|(index, preference)| {
                governed_profile(&host.runtime, &format!("member-{index}"), *preference)
            })
            .collect::<TestResult<Vec<_>>>()?;
        let (team, members, team_revision) =
            form_team(&host.runtime, organization, "Core", &profiles, base)?;
        let governed = Self {
            orchestrator: created.organization.orchestrator_participation_id(),
            orchestrator_profile,
            host,
            organization,
            team,
            members,
            member_profiles: profiles,
            team_revision,
        };
        governed.seat(base)?;
        Ok(governed)
    }

    fn runtime(&self) -> &OrchestrationRuntime {
        &self.host.runtime
    }

    fn mission(
        &self,
        mission_id: Uuid,
        command: OrganizationMissionCommand,
        at_ms: i64,
    ) -> TestResult<OrganizationMissionReceipt> {
        let request = OrganizationMissionRequest {
            request_id: Uuid::now_v7(),
            organization_id: self.organization,
            team_id: self.team,
            mission_id,
            command,
        };
        Ok(self
            .runtime()
            .execute_organization_mission(&request, clock(at_ms))??)
    }

    /// Create, publish, start and deliver one accepted obligation of
    /// `assignee` at `base`; `candidate` also makes it the merit candidate.
    fn deliver(
        &self,
        base: i64,
        assignee: WorkspaceParticipationId,
        candidate: bool,
    ) -> TestResult<(Uuid, OrganizationMissionReceipt)> {
        let mission = Uuid::now_v7();
        let (obligation, submission) = (Uuid::now_v7(), Uuid::now_v7());
        let purpose = "Deliver the first capability".to_owned();
        self.mission(
            mission,
            OrganizationMissionCommand::Create { purpose },
            base,
        )?;
        let plan = PublishMissionPlan {
            plan_id: Uuid::now_v7(),
            expected_plan_revision: 0,
            t1_submission_cutoff_ms: base + 20_000,
            t2_checkpoint_ms: base + 30_000,
            candidate_participation_ids: if candidate { vec![assignee] } else { vec![] },
            obligations: vec![MissionObligationInput {
                obligation_id: obligation,
                assignee_participation_id: assignee,
                weight: 1,
                acceptance_criteria: "The capability is verified".to_owned(),
            }],
        };
        self.mission(mission, OrganizationMissionCommand::PublishPlan(plan), base)?;
        let start = OrganizationMissionCommand::StartPlan {
            expected_plan_revision: 1,
        };
        self.mission(mission, start, base + 1_000)?;
        let submit = RecordMissionSubmission {
            submission_id: submission,
            obligation_id: obligation,
            summary: "Delivered".to_owned(),
            dag_run_id: None,
        };
        self.mission(
            mission,
            OrganizationMissionCommand::RecordSubmission(submit),
            base + 1_000,
        )?;
        let verdict = RecordMissionVerdict {
            verdict_id: Uuid::now_v7(),
            obligation_id: obligation,
            expected_verdict_sequence: 0,
            verdict: MissionVerdictInput::Accepted {
                submission_id: submission,
            },
            verifier_participation_id: self.orchestrator,
            rationale: "Meets the criteria".to_owned(),
        };
        let delivered = self.mission(
            mission,
            OrganizationMissionCommand::RecordVerdict(verdict),
            base + 1_000,
        )?;
        Ok((mission, delivered))
    }

    fn evaluate(
        &self,
        mission: Uuid,
        ready: OrganizationMissionReceipt,
        leadership_revision: u64,
        at_ms: i64,
    ) -> TestResult<OrganizationMissionReceipt> {
        let evaluate = EvaluateMissionDisposition {
            disposition_id: Uuid::now_v7(),
            expected_fact_revision: ready.mission.plan.ok_or("plan")?.fact_revision,
            expected_leadership_revision: leadership_revision,
            revalidated_eligible_candidate_ids: None,
        };
        self.mission(
            mission,
            OrganizationMissionCommand::EvaluateDisposition(evaluate),
            at_ms,
        )
    }

    /// Seat member 0 as the first leader at `base + 30 s`, then close one
    /// Mission that member 1 fulfilled (cumulative 1/1).
    fn seat(&self, base: i64) -> TestResult {
        let leader = self.members[0];
        let (mission, _) = self.deliver(base, leader, true)?;
        for kind in [
            MissionEvidenceKind::SubstantiveWork,
            MissionEvidenceKind::Qualification,
        ] {
            let evidence = RecordMissionCandidateEvidence {
                participation_id: leader,
                evidence_id: Uuid::now_v7(),
                kind,
                summary: "Reviewed the design".to_owned(),
                submission_id: None,
                dag_run_id: None,
            };
            self.mission(
                mission,
                OrganizationMissionCommand::RecordCandidateEvidence(evidence),
                base + 1_000,
            )?;
        }
        let respond = OrganizationMissionCommand::RecordCandidateResponse {
            participation_id: leader,
            response: MissionCandidateResponse::Accepted,
        };
        let ready = self.mission(mission, respond, base + 1_000)?;
        let seated = self.evaluate(mission, ready, 1, base + 30_000)?;
        assert_eq!(seated.leadership.revision(), 2);
        let (work, delivered) = self.deliver(base + 60_000, self.members[1], false)?;
        self.evaluate(work, delivered, 2, base + 90_000)?;
        Ok(())
    }

    fn path(&self, suffix: &str) -> String {
        format!(
            "/internal/v1/organizations/{}/teams/{}/governance{suffix}",
            self.organization.into_uuid(),
            self.team
        )
    }

    fn member(&self, index: usize) -> Value {
        json!(self.members[index].into_uuid())
    }

    async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> TestResult<(StatusCode, Value)> {
        send_json_request(self.host.address, method, path, &self.host.bearer, body).await
    }

    /// `POST …/advance`: run the due steps now; checks the response shape.
    async fn advance(&self) -> TestResult<Value> {
        let path = self.path("/advance");
        let body = json!({ "requestId": Uuid::now_v7() });
        let (status, advanced) = self.send("POST", &path, Some(&body)).await?;
        assert_eq!(status, StatusCode::OK, "{advanced}");
        assert_keys(&advanced, &["advance", "governance"]);
        assert_keys(
            &advanced["advance"],
            &[
                "requestId",
                "leaderReleased",
                "opened",
                "launchedTurnIds",
                "skippedTurnIds",
                "decided",
            ],
        );
        assert_eq!(advanced["advance"]["requestId"], body["requestId"]);
        for (key, keys) in [("opened", ["kind", "id"]), ("decided", ["kind", "outcome"])] {
            if !advanced["advance"][key].is_null() {
                assert_keys(&advanced["advance"][key], &keys);
            }
        }
        assert_keys(&advanced["governance"]["governance"], &GOVERNANCE_KEYS);
        Ok(advanced)
    }

    /// POST that must succeed with the governance response shape.
    async fn ok(&self, path: &str, body: &Value, expected: StatusCode) -> TestResult<Value> {
        let (status, response) = self.send("POST", path, Some(body)).await?;
        assert_eq!(status, expected, "{path}: {response}");
        assert_keys(&response, &["motion", "leadership", "replayed"]);
        assert_motion(&response["motion"]);
        assert_keys(&response["leadership"], &LEADERSHIP_KEYS);
        Ok(response)
    }

    /// POST that must fail with one status and code.
    async fn refuse(
        &self,
        path: &str,
        body: &Value,
        expected: StatusCode,
        code: &str,
    ) -> TestResult {
        let (status, response) = self.send("POST", path, Some(body)).await?;
        assert_rejected(status, &response, expected, code);
        Ok(())
    }
}

/// The Team Leader (member 0) leaves the Team a minute ago: the Team of
/// three is LEADERLESS (VACATED) and the successor driver takes over. A
/// recall is now performed by agents and never closed over HTTP.
async fn leader_leaves(governed: &Governed) -> TestResult {
    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {team}");
    assert_keys(
        &team,
        &[
            "teamId",
            "leadership",
            "governance",
            "motions",
            "selections",
        ],
    );
    assert_keys(&team["governance"], &GOVERNANCE_KEYS);
    assert_eq!(team["leadership"]["basis"], json!("MERIT_SELECTED"));
    assert_eq!(team["governance"]["openMotion"], Value::Null);
    assert_eq!(team["governance"]["openSelection"], Value::Null);
    assert_eq!(team["governance"]["ownerDecision"], Value::Null);
    assert_eq!(
        team["governance"]["successorStanding"],
        json!("NOT_APPLICABLE")
    );
    assert_eq!(team["motions"], json!([]));
    assert_eq!(team["selections"], json!([]));

    governed
        .refuse(
            &governed.path("/recalls/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 0,
                "grounds": null
            }),
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_INPUT",
        )
        .await?;

    governed.runtime().remove_organization_team_member(
        &RemoveOrganizationTeamMemberCommand {
            request_id: Uuid::now_v7(),
            organization_id: governed.organization,
            team_id: governed.team,
            expected_team_revision: governed.team_revision,
            participation_id: governed.members[0],
            observed_at: TimestampMillis::new(now_ms()? - 60_000)?,
        },
    )??;
    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {team}");
    assert_eq!(team["leadership"]["state"], json!("LEADERLESS"));
    assert_eq!(team["leadership"]["basis"], json!("VACATED"));

    governed
        .refuse(
            &governed.path("/recalls/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 3,
                "grounds": null
            }),
            StatusCode::CONFLICT,
            "RECALL_NOT_APPLICABLE",
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn governance_routes_walk_recall_and_read_the_successor_standing() -> TestResult {
    let governed = Governed::start(None).await?;
    leader_leaves(&governed).await?;

    // Member 1's only work is one 1-star obligation: nobody qualifies, so
    // the system opens no selection and asks nobody.
    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {team}");
    assert_keys(&team["governance"], &GOVERNANCE_KEYS);
    assert_eq!(team["leadership"]["state"], json!("LEADERLESS"));
    assert_eq!(
        team["governance"]["successorStanding"],
        json!("NO_QUALIFIED_MEMBER")
    );
    assert_eq!(team["governance"]["openSelection"], Value::Null);
    assert_eq!(team["governance"]["ownerDecision"], Value::Null);
    assert_eq!(team["governance"]["successorWaiting"], Value::Null);
    assert_eq!(
        team["governance"]["successorPolicy"],
        json!({
            "minAccepted": 5,
            "minHighDifficultyAccepted": 2,
            "highDifficultyStars": 4,
            "minRatePercent": 30,
            "maxStars": 5,
            "minMembersForLeader": 3,
        })
    );
    assert_eq!(team["selections"], json!([]));
    assert_eq!(team["motions"], json!([]));

    let missing = governed.path(&format!("/successor-selections/{}", Uuid::now_v7()));
    let (status, body) = governed.send("GET", &missing, None).await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "SELECTION_NOT_FOUND");
    // The operator routes that opened, stated, judged or decided are gone,
    // and so is the successor-only advance (`advance` replaced it).
    let body = json!({ "requestId": Uuid::now_v7() });
    for suffix in [
        "/successor-selections/open".to_owned(),
        format!("/successor-selections/{}/decide", Uuid::now_v7()),
        "/successor-elections/open".to_owned(),
        "/successor-selections/advance".to_owned(),
    ] {
        let (status, _) = governed
            .send("POST", &governed.path(&suffix), Some(&body))
            .await?;
        assert!(
            matches!(
                status,
                StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
            ),
            "{suffix}: {status}"
        );
    }
    governed.host.shutdown().await
}

/// The only leadership change the system makes by itself: a led Team of
/// three that loses a member has its leader released by the next
/// `advance`, which then runs the rest of the step and opens nothing.
#[tokio::test]
async fn advance_releases_the_leader_of_a_team_that_falls_below_three() -> TestResult {
    let governed = Governed::start(None).await?;
    let remove = |index: usize, expected_team_revision: u64| -> TestResult<u64> {
        let receipt = governed.runtime().remove_organization_team_member(
            &RemoveOrganizationTeamMemberCommand {
                request_id: Uuid::now_v7(),
                organization_id: governed.organization,
                team_id: governed.team,
                expected_team_revision,
                participation_id: governed.members[index],
                observed_at: TimestampMillis::new(now_ms()? - 60_000)?,
            },
        )??;
        Ok(receipt.team.team().revision())
    };
    let leader = governed.member(0);
    let revision = remove(3, governed.team_revision)?;
    let kept = governed.advance().await?;
    assert_eq!(kept["advance"]["leaderReleased"], json!(false), "{kept}");
    assert_eq!(kept["governance"]["leadership"]["state"], json!("ACTIVE"));
    assert_eq!(
        kept["governance"]["leadership"]["leaderParticipationId"],
        leader
    );

    remove(2, revision)?;
    let released = governed.advance().await?;
    let advance = &released["advance"];
    assert_eq!(advance["leaderReleased"], json!(true), "{released}");
    // The step went on past the release in the same call and found
    // nothing to open, launch or decide for a Team of two.
    assert_eq!(advance["opened"], Value::Null);
    assert_eq!(advance["launchedTurnIds"], json!([]));
    assert_eq!(advance["skippedTurnIds"], json!([]));
    assert_eq!(advance["decided"], Value::Null);
    let team = &released["governance"];
    assert_keys(&team["leadership"], &LEADERSHIP_KEYS);
    assert_eq!(team["leadership"]["state"], json!("LEADERLESS"));
    assert_eq!(team["leadership"]["basis"], json!("VACATED"));
    assert_eq!(team["leadership"]["leaderParticipationId"], Value::Null);
    assert_eq!(
        team["governance"]["successorStanding"],
        json!("TEAM_TOO_SMALL")
    );
    assert_eq!(team["governance"]["openSelection"], Value::Null);
    assert_eq!(team["governance"]["ownerDecision"], Value::Null);
    assert_eq!(team["selections"], json!([]));

    let again = governed.advance().await?;
    assert_eq!(
        again["advance"],
        json!({
            "requestId": again["advance"]["requestId"],
            "leaderReleased": false,
            "opened": null,
            "launchedTurnIds": [],
            "skippedTurnIds": [],
            "decided": null,
        })
    );
    assert_eq!(again["governance"]["leadership"], team["leadership"]);
    governed.host.shutdown().await
}

/// The owner asks the Team to vote over HTTP: one motion at a time; the
/// ballot and close routes are gone.
#[tokio::test]
async fn recall_routes_open_one_motion_and_record_no_operator_ballot() -> TestResult {
    let governed = Governed::start(None).await?;
    let recall = |revision: u64| {
        json!({
            "requestId": Uuid::now_v7(),
            "motionId": Uuid::now_v7(),
            "expectedLeadershipRevision": revision,
            "grounds": null
        })
    };
    // The `grounds` key is required, even as `null`.
    let (status, _) = governed
        .send(
            "POST",
            &governed.path("/recalls/open"),
            Some(&json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 2
            })),
        )
        .await?;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let opened = governed
        .ok(
            &governed.path("/recalls/open"),
            &recall(2),
            StatusCode::CREATED,
        )
        .await?;
    assert_eq!(
        opened["motion"]["incumbentParticipationId"],
        governed.member(0)
    );
    governed
        .refuse(
            &governed.path("/recalls/open"),
            &recall(2),
            StatusCode::CONFLICT,
            "MOTION_ALREADY_OPEN",
        )
        .await?;
    let motion = Uuid::parse_str(opened["motion"]["motionId"].as_str().ok_or("motion")?)?;
    let body = json!({ "requestId": Uuid::now_v7() });
    for suffix in [
        format!("/motions/{motion}/ballots/record"),
        format!("/motions/{motion}/close"),
    ] {
        let (status, _) = governed
            .send("POST", &governed.path(&suffix), Some(&body))
            .await?;
        assert!(
            matches!(
                status,
                StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
            ),
            "{suffix}: {status}"
        );
    }
    let (status, read) = governed
        .send("GET", &governed.path(&format!("/motions/{motion}")), None)
        .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {read}");
    assert_motion(&read["motion"]);
    let (status, body) = governed
        .send(
            "GET",
            &governed.path(&format!("/motions/{}", Uuid::now_v7())),
            None,
        )
        .await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "MOTION_NOT_FOUND");
    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK);
    assert_keys(&team["governance"]["openMotion"], &SUMMARY_KEYS);
    governed.host.shutdown().await
}

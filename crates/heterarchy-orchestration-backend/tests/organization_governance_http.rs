//! Organization governance HTTP contract (organization slice 3): the wire
//! shape of every governance route and the main failure codes, walking
//! recall -> RECALLED -> successor election -> ELECTED.
//!
//! The decision window is 5 minutes of the trusted server clock, and the
//! routes take no clock override. The test reaches deadlines through the
//! existing clock parameter of the Runtime facade instead: the Organization,
//! its Team and the merit seat are recorded hours in the past, the recall is
//! opened and voted 6 minutes in the past so that the HTTP close finds its
//! deadline passed, and the election opened over HTTP is tallied through the
//! facade at its deadline after the HTTP close was refused before it.

#[path = "organization_http/harness.rs"]
#[expect(
    dead_code,
    reason = "shared harness; this file does not need the worktree"
)]
mod harness;

use std::time::{SystemTime, UNIX_EPOCH};

use forge_domain::TimestampMillis;
use harness::{TestHost, TestResult, create_test_profile, send_json_request};
use heterarchy_orchestration_operations::organization::governance::{
    BallotChoice, MotionOutcome, OrganizationGovernanceCommand, OrganizationGovernanceRequest,
};
use heterarchy_orchestration_operations::organization::mission::{
    EvaluateMissionDisposition, MissionCandidateResponse, MissionEvidenceKind,
    MissionObligationInput, MissionVerdictInput, OrganizationMissionCommand,
    OrganizationMissionReceipt, OrganizationMissionRequest, PublishMissionPlan,
    RecordMissionCandidateEvidence, RecordMissionSubmission, RecordMissionVerdict,
};
use heterarchy_orchestration_operations::organization::{
    CreateOrganizationCommand, CreateOrganizationTeamCommand, OrganizationId,
    OrganizationTeamMemberInput,
};
use heterarchy_orchestration_operations::{OperationsError, WorkspaceParticipationId};
use heterarchy_orchestration_runtime::OrchestrationRuntime;
use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine};
use hyper::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

const MODEL: &str = "gemini-4-hydrogen";
const NOOP_CLI_PY: &str = "print('noop')\n";
const WINDOW_MS: i64 = 300_000;

const MOTION_KEYS: [&str; 26] = [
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
const LEADERSHIP_KEYS: [&str; 6] = [
    "state",
    "leaderParticipationId",
    "leaderProfileId",
    "revision",
    "basis",
    "updatedAtMs",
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
    members: Vec<WorkspaceParticipationId>,
}

impl Governed {
    async fn start() -> TestResult<Self> {
        let host = TestHost::start("organization-governance", NOOP_CLI_PY).await?;
        let base = now_ms()? - 3 * 3_600_000;
        let profile = |name: &str| -> TestResult<AgentProfileId> {
            let id = create_test_profile(
                &host.runtime,
                name,
                &format!("{name} agent"),
                CliEngine::Agy,
                MODEL,
            )?;
            Ok(AgentProfileId::from_uuid(id)?)
        };
        let organization = OrganizationId::from_uuid(Uuid::now_v7())?;
        let created = host
            .runtime
            .create_organization(&CreateOrganizationCommand {
                request_id: Uuid::now_v7(),
                organization_id: organization,
                display_name: "Governed Org".to_owned(),
                purpose: "Recall and elect leaders".to_owned(),
                orchestrator_profile_id: profile("orchestrator")?,
                observed_at: TimestampMillis::new(base)?,
            })??;
        let profiles = (0..4)
            .map(|index| profile(&format!("member-{index}")))
            .collect::<TestResult<Vec<_>>>()?;
        let team = Uuid::now_v7();
        let formed = host
            .runtime
            .create_organization_team(&CreateOrganizationTeamCommand {
                request_id: Uuid::now_v7(),
                organization_id: organization,
                team_id: team,
                name: "Core".to_owned(),
                purpose: "Deliver the core slice".to_owned(),
                max_members: 4,
                members: profiles
                    .iter()
                    .map(|profile_id| OrganizationTeamMemberInput {
                        profile_id: *profile_id,
                        role: None,
                    })
                    .collect(),
                observed_at: TimestampMillis::new(base)?,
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
        let governed = Self {
            orchestrator: created.organization.orchestrator_participation_id(),
            host,
            organization,
            team,
            members,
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

    /// Seat member 0 as the first leader at `base + 30 s`.
    fn seat(&self, base: i64) -> TestResult {
        let mission = Uuid::now_v7();
        let (obligation, submission) = (Uuid::now_v7(), Uuid::now_v7());
        let leader = self.members[0];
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
            candidate_participation_ids: vec![leader],
            obligations: vec![MissionObligationInput {
                obligation_id: obligation,
                assignee_participation_id: leader,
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
        self.mission(
            mission,
            OrganizationMissionCommand::RecordVerdict(verdict),
            base + 1_000,
        )?;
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
        let evaluate = EvaluateMissionDisposition {
            disposition_id: Uuid::now_v7(),
            expected_fact_revision: ready.mission.plan.ok_or("plan")?.fact_revision,
            expected_leadership_revision: 1,
            revalidated_eligible_candidate_ids: None,
        };
        let seated = self.mission(
            mission,
            OrganizationMissionCommand::EvaluateDisposition(evaluate),
            base + 30_000,
        )?;
        assert_eq!(seated.leadership.revision(), 2);
        Ok(())
    }

    /// One governance command through the facade at an injected time.
    fn govern(
        &self,
        motion_id: Uuid,
        command: OrganizationGovernanceCommand,
        at_ms: i64,
    ) -> TestResult<MotionOutcome> {
        let request = OrganizationGovernanceRequest {
            request_id: Uuid::now_v7(),
            organization_id: self.organization,
            team_id: self.team,
            motion_id,
            command,
        };
        let receipt = self
            .runtime()
            .execute_organization_governance(&request, clock(at_ms))??;
        Ok(receipt.motion.outcome.unwrap_or(MotionOutcome::Voided))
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

    async fn ballot(
        &self,
        motion: Uuid,
        voter: &Value,
        choice: &str,
    ) -> TestResult<(StatusCode, Value)> {
        self.send(
            "POST",
            &self.path(&format!("/motions/{motion}/ballots/record")),
            Some(&json!({
                "requestId": Uuid::now_v7(),
                "voterParticipationId": voter,
                "choice": choice
            })),
        )
        .await
    }
}

/// Recall opened and voted 6 minutes in the past, closed over HTTP.
async fn recall_to_recalled(governed: &Governed) -> TestResult {
    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {team}");
    assert_keys(&team, &["teamId", "leadership", "governance", "motions"]);
    assert_keys(&team["governance"], &["openMotion", "recallLockedUntilMs"]);
    assert_eq!(team["leadership"]["basis"], json!("MERIT_SELECTED"));
    assert_eq!(team["governance"]["openMotion"], Value::Null);
    assert_eq!(team["motions"], json!([]));

    governed
        .refuse(
            &governed.path("/successor-elections/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 2,
                "nomineeParticipationId": governed.member(1)
            }),
            StatusCode::CONFLICT,
            "ELECTION_NOT_APPLICABLE",
        )
        .await?;
    governed
        .refuse(
            &governed.path("/recalls/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 0
            }),
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_INPUT",
        )
        .await?;

    let recall = Uuid::now_v7();
    let opened_at = now_ms()? - WINDOW_MS - 60_000;
    governed.govern(
        recall,
        OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision: 2,
        },
        opened_at,
    )?;
    for voter in &governed.members[1..] {
        governed.govern(
            recall,
            OrganizationGovernanceCommand::RecordBallot {
                voter_participation_id: *voter,
                choice: BallotChoice::Yes,
            },
            opened_at,
        )?;
    }
    let close = governed.path(&format!("/motions/{recall}/close"));
    governed
        .refuse(
            &close,
            &json!({ "requestId": Uuid::now_v7(), "expectedLeadershipRevision": 1 }),
            StatusCode::CONFLICT,
            "STALE_LEADERSHIP_REVISION",
        )
        .await?;
    let closed = governed
        .ok(
            &close,
            &json!({ "requestId": Uuid::now_v7(), "expectedLeadershipRevision": 2 }),
            StatusCode::OK,
        )
        .await?;
    let motion = &closed["motion"];
    assert_eq!(motion["kind"], json!("RECALL"));
    assert_eq!(motion["state"], json!("CLOSED"));
    assert_eq!(motion["outcome"], json!("RECALLED"));
    assert_eq!(motion["incumbentIncluded"], json!(true));
    assert_eq!(motion["leadershipRevisionAfter"], json!(3));
    assert_eq!(
        motion["tally"],
        json!({ "yesCount": 3, "noCount": 0, "abstainCount": 0, "absentCount": 1 })
    );
    assert_eq!(closed["leadership"]["state"], json!("LEADERLESS"));
    assert_eq!(closed["leadership"]["basis"], json!("RECALLED"));

    governed
        .refuse(
            &governed.path("/recalls/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 3
            }),
            StatusCode::CONFLICT,
            "RECALL_NOT_APPLICABLE",
        )
        .await?;
    Ok(())
}

/// Election opened and voted over HTTP; tallied at its deadline.
async fn election_to_elected(governed: &Governed) -> TestResult<Uuid> {
    let election = Uuid::now_v7();
    let opened = governed
        .ok(
            &governed.path("/successor-elections/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": election,
                "expectedLeadershipRevision": 3,
                "nomineeParticipationId": governed.member(1)
            }),
            StatusCode::CREATED,
        )
        .await?;
    let motion = &opened["motion"];
    assert_eq!(motion["kind"], json!("SUCCESSOR_ELECTION"));
    assert_eq!(motion["state"], json!("OPEN"));
    assert_eq!(motion["tally"], Value::Null);
    assert_eq!(motion["electorateCount"], json!(4));
    assert_eq!(motion["nomineeParticipationId"], governed.member(1));
    let deadline = motion["deadlineAtMs"].as_i64().ok_or("deadline")?;

    for index in 0..3 {
        let (status, body) = governed
            .ballot(election, &governed.member(index), "YES")
            .await?;
        assert_eq!(status, StatusCode::OK, "unexpected body: {body}");
        assert_motion(&body["motion"]);
    }
    let (status, body) = governed.ballot(election, &governed.member(0), "NO").await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "BALLOT_ALREADY_RECORDED",
    );
    let (status, body) = governed
        .ballot(election, &json!(governed.orchestrator.into_uuid()), "YES")
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "VOTER_NOT_IN_ELECTORATE",
    );
    let (status, body) = governed
        .ballot(election, &governed.member(3), "MAYBE")
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::UNPROCESSABLE_ENTITY,
        "INVALID_INPUT",
    );
    governed
        .refuse(
            &governed.path("/recalls/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 3
            }),
            StatusCode::CONFLICT,
            "RECALL_NOT_APPLICABLE",
        )
        .await?;
    let close = governed.path(&format!("/motions/{election}/close"));
    governed
        .refuse(
            &close,
            &json!({ "requestId": Uuid::now_v7(), "expectedLeadershipRevision": 3 }),
            StatusCode::CONFLICT,
            "MOTION_DEADLINE_NOT_REACHED",
        )
        .await?;

    let outcome = governed.govern(
        election,
        OrganizationGovernanceCommand::Close {
            expected_leadership_revision: 3,
        },
        deadline,
    )?;
    assert_eq!(outcome, MotionOutcome::Elected);
    Ok(election)
}

#[tokio::test]
async fn governance_routes_walk_recall_and_successor_election() -> TestResult {
    let governed = Governed::start().await?;
    recall_to_recalled(&governed).await?;
    let election = election_to_elected(&governed).await?;

    let (status, read) = governed
        .send("GET", &governed.path(&format!("/motions/{election}")), None)
        .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {read}");
    assert_keys(&read, &["motion"]);
    assert_motion(&read["motion"]);
    assert_eq!(read["motion"]["outcome"], json!("ELECTED"));
    assert_eq!(
        read["motion"]["tally"],
        json!({ "yesCount": 3, "noCount": 0, "abstainCount": 0, "absentCount": 1 })
    );
    let (status, body) = governed
        .send(
            "GET",
            &governed.path(&format!("/motions/{}", Uuid::now_v7())),
            None,
        )
        .await?;
    assert_rejected(status, &body, StatusCode::NOT_FOUND, "MOTION_NOT_FOUND");

    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {team}");
    assert_eq!(team["leadership"]["state"], json!("ACTIVE"));
    assert_eq!(team["leadership"]["basis"], json!("SUCCESSOR"));
    assert_eq!(
        team["leadership"]["leaderParticipationId"],
        governed.member(1)
    );
    let motions = team["motions"].as_array().ok_or("motions")?;
    assert_eq!(motions.len(), 2);
    for summary in motions {
        assert_keys(summary, &SUMMARY_KEYS);
    }
    assert_eq!(motions[0]["kind"], json!("SUCCESSOR_ELECTION"));
    assert_eq!(motions[1]["outcome"], json!("RECALLED"));

    // The successor can be recalled; one motion at a time.
    let opened = governed
        .ok(
            &governed.path("/recalls/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 4
            }),
            StatusCode::CREATED,
        )
        .await?;
    assert_eq!(
        opened["motion"]["incumbentParticipationId"],
        governed.member(1)
    );
    governed
        .refuse(
            &governed.path("/recalls/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 4
            }),
            StatusCode::CONFLICT,
            "MOTION_ALREADY_OPEN",
        )
        .await?;
    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK);
    assert_keys(&team["governance"]["openMotion"], &SUMMARY_KEYS);
    governed.host.shutdown().await
}

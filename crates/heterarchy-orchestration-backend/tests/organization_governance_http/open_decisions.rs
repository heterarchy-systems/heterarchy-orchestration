//! Contract and authority boundary tests for `B6`:
//! `GET /internal/v1/organizations/owner-decisions/open`.

use std::collections::{BTreeMap, BTreeSet};

use forge_domain::{TimestampMillis, WorkspaceId};
use heterarchy_orchestration_operations::WorkspaceParticipationId;
use heterarchy_orchestration_operations::organization::governance::{
    OpenOrchestratorRecallRequest, OrchestratorSubjectKind, OwnerDecisionKind, PendingTurn,
    TurnSubjectKind,
};
use heterarchy_orchestration_operations::organization::mission::{
    EvaluateMissionDisposition, MissionCandidateResponse, MissionEvidenceKind,
    MissionObligationInput, MissionVerdictInput, OrganizationMissionCommand,
    OrganizationMissionRequest, PublishMissionPlan, RecordMissionCandidateEvidence,
    RecordMissionSubmission, RecordMissionVerdict,
};
use heterarchy_orchestration_operations::organization::{
    CreateOrganizationCommand, OrganizationId, RemoveOrganizationTeamMemberCommand,
};
use heterarchy_orchestration_runtime::OrchestrationRuntime;
use heterarchy_orchestration_runtime::execution_supervisor::{
    LocalProcessRunner, LocalProcessRunnerConfig,
};
use heterarchy_orchestration_runtime::organization::succession::{
    GovernanceDriverStep, GovernanceOpened, GovernanceTurnLaunch, TurnRunResult,
};
use heterarchy_orchestration_runtime::organization::{
    OrchestratorAdvanced, OrchestratorDriverStep,
};
use heterarchy_orchestration_sessions::AgentProfileId;
use hyper::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

use super::harness::{TestHost, TestResult, register_test_workspace_scope, send_json_request};
use super::orchestrator::assert_decision as assert_orchestrator_decision;
use super::recall::{REVIEW_KEYS, assert_signal};
use super::{
    AGY, TEAM_OWNER_DECISION_KEYS, assert_keys, assert_rejected, clock, form_team,
    governed_profile, now_ms,
};

const B6_PATH: &str = "/internal/v1/organizations/owner-decisions/open";
const HOUR_MS: i64 = 3_600_000;
/// How far the fixture clock moves while a driver has nothing due.
const DRIVER_TICK_MS: i64 = 5 * 60 * 1_000;
const MAX_DRIVER_STEPS: usize = 200;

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
const ORCHESTRATOR_ACTOR_KEYS: [&str; 3] = ["profileId", "participationId", "displayName"];
const LEADER_ACTOR_KEYS: [&str; 3] = ["participationId", "profileId", "displayName"];
const ITEM_KEYS: [&str; 7] = [
    "organization",
    "teamId",
    "teamName",
    "teamDecision",
    "review",
    "leader",
    "orchestratorDecision",
];

fn ts(ms: i64) -> TestResult<TimestampMillis> {
    Ok(TimestampMillis::new(ms)?)
}

fn pg_bytea(id: Uuid) -> String {
    format!("'\\x{}'::bytea", id.simple())
}

fn assert_organization_wire(org: &Value) {
    assert_keys(org, &ORGANIZATION_KEYS);
    assert_keys(&org["orchestrator"], &ORCHESTRATOR_ACTOR_KEYS);
    assert_eq!(org["state"], json!("ACTIVE"));
    assert!(org["workspaceId"].is_string(), "{org}");
    assert_ne!(org["workspaceId"], org["organizationId"], "{org}");
}

/// The frozen per-kind tables (wire `§3.1`, slice 6), spelled out rather
/// than read back from the implementation under test.
fn expected_allowed(kind: &str) -> TestResult<Value> {
    Ok(match kind {
        "SUCCESSOR_SELECTION_STALLED" => json!(["RETRY", "KEEP_ORCHESTRATOR"]),
        "VERIFIER_UNAVAILABLE" => json!(["REINSTATE_VERIFIER", "KEEP_ORCHESTRATOR"]),
        "RECALL_REVIEW" | "ORCHESTRATOR_REVIEW" => json!(["KEEP", "REPLACE"]),
        "ORCHESTRATOR_APPOINTMENT" => json!(["APPOINT", "KEEP_CURRENT"]),
        "ORCHESTRATOR_SELECTION_STALLED" => json!(["RETRY", "KEEP_CURRENT"]),
        other => return Err(format!("unknown decision kind {other}").into()),
    })
}

struct OrgFixture {
    label: String,
    org: OrganizationId,
    orchestrator: WorkspaceParticipationId,
    workspace_id: Uuid,
    orchestrator_profile: AgentProfileId,
}

impl OrgFixture {
    fn create(host: &TestHost, label: &str, base: i64) -> TestResult<Self> {
        let orchestrator_profile = governed_profile(&host.runtime, &format!("{label}-orch"), AGY)?;
        let workspace_id = register_test_workspace_scope(&host.runtime)?;
        let org = OrganizationId::from_uuid(Uuid::now_v7())?;
        let created = host
            .runtime
            .create_organization(&CreateOrganizationCommand {
                request_id: Uuid::now_v7(),
                organization_id: org,
                workspace_id: WorkspaceId::from_uuid(workspace_id),
                display_name: format!("{label} Org"),
                purpose: format!("Purpose for {label}"),
                orchestrator_profile_id: orchestrator_profile,
                observed_at: ts(base)?,
            })??;
        Ok(Self {
            label: label.to_owned(),
            org,
            orchestrator: created.organization.orchestrator_participation_id(),
            workspace_id,
            orchestrator_profile,
        })
    }

    fn add_team(
        &self,
        host: &TestHost,
        name: &str,
        count: usize,
        base: i64,
    ) -> TestResult<TeamFixture> {
        let profiles = (0..count)
            .map(|idx| governed_profile(&host.runtime, &format!("{name}-m{idx}"), AGY))
            .collect::<TestResult<Vec<_>>>()?;
        let (team_id, members, revision) =
            form_team(&host.runtime, self.org, name, &profiles, base)?;
        Ok(TeamFixture {
            org: self.org,
            orchestrator: self.orchestrator,
            team_id,
            members,
            profiles,
            revision,
        })
    }

    /// Team `name` of `count` formed at `base`, member 0 seated an hour
    /// later and, with `qualified`, that member qualified an hour after;
    /// returns the citation of the qualifying work.
    fn led_team(
        &self,
        host: &TestHost,
        name: &str,
        count: usize,
        qualified: Option<usize>,
        base: i64,
    ) -> TestResult<(TeamFixture, Option<(Uuid, Uuid)>)> {
        let team = self.add_team(host, name, count, base)?;
        team.seat_leader(&host.runtime, base + HOUR_MS)?;
        let citation = qualified
            .map(|member| team.qualify_member(&host.runtime, member, base + 2 * HOUR_MS))
            .transpose()?;
        Ok((team, citation))
    }
}

struct TeamFixture {
    org: OrganizationId,
    orchestrator: WorkspaceParticipationId,
    team_id: Uuid,
    members: Vec<WorkspaceParticipationId>,
    profiles: Vec<AgentProfileId>,
    revision: u64,
}

impl TeamFixture {
    fn mission(
        &self,
        runtime: &OrchestrationRuntime,
        mission_id: Uuid,
        command: OrganizationMissionCommand,
        at_ms: i64,
    ) -> TestResult {
        let request = OrganizationMissionRequest {
            request_id: Uuid::now_v7(),
            organization_id: self.org,
            team_id: self.team_id,
            mission_id,
            command,
        };
        let _ = runtime.execute_organization_mission(&request, clock(at_ms))??;
        Ok(())
    }

    fn submit_and_accept(
        &self,
        runtime: &OrchestrationRuntime,
        mission_id: Uuid,
        obligations: &[(Uuid, u64)],
        at_ms: i64,
    ) -> TestResult {
        for (obligation_id, _) in obligations {
            let submission_id = Uuid::now_v7();
            self.mission(
                runtime,
                mission_id,
                OrganizationMissionCommand::RecordSubmission(RecordMissionSubmission {
                    submission_id,
                    obligation_id: *obligation_id,
                    summary: "Done".to_owned(),
                    dag_run_id: None,
                }),
                at_ms,
            )?;
            self.mission(
                runtime,
                mission_id,
                OrganizationMissionCommand::RecordVerdict(RecordMissionVerdict {
                    verdict_id: Uuid::now_v7(),
                    obligation_id: *obligation_id,
                    expected_verdict_sequence: 0,
                    verdict: MissionVerdictInput::Accepted { submission_id },
                    verifier_participation_id: self.orchestrator,
                    rationale: "Accepted".to_owned(),
                }),
                at_ms,
            )?;
        }
        Ok(())
    }

    fn accept_candidacy(
        &self,
        runtime: &OrchestrationRuntime,
        mission_id: Uuid,
        assignee: WorkspaceParticipationId,
        at_ms: i64,
    ) -> TestResult {
        for kind in [
            MissionEvidenceKind::SubstantiveWork,
            MissionEvidenceKind::Qualification,
        ] {
            self.mission(
                runtime,
                mission_id,
                OrganizationMissionCommand::RecordCandidateEvidence(
                    RecordMissionCandidateEvidence {
                        participation_id: assignee,
                        evidence_id: Uuid::now_v7(),
                        kind,
                        summary: "Evidence recorded".to_owned(),
                        submission_id: None,
                        dag_run_id: None,
                    },
                ),
                at_ms,
            )?;
        }
        self.mission(
            runtime,
            mission_id,
            OrganizationMissionCommand::RecordCandidateResponse {
                participation_id: assignee,
                response: MissionCandidateResponse::Accepted,
            },
            at_ms,
        )
    }

    fn deliver_and_evaluate(
        &self,
        runtime: &OrchestrationRuntime,
        assignee: WorkspaceParticipationId,
        candidate: bool,
        leadership_revision: u64,
        obligations: &[(Uuid, u64)],
        at_ms: i64,
    ) -> TestResult<Uuid> {
        let mission_id = Uuid::now_v7();
        self.mission(
            runtime,
            mission_id,
            OrganizationMissionCommand::Create {
                purpose: "Deliver mission capability".to_owned(),
            },
            at_ms,
        )?;
        let plan = PublishMissionPlan {
            plan_id: Uuid::now_v7(),
            expected_plan_revision: 0,
            t1_submission_cutoff_ms: at_ms + 20_000,
            t2_checkpoint_ms: at_ms + 30_000,
            candidate_participation_ids: if candidate { vec![assignee] } else { vec![] },
            obligations: obligations
                .iter()
                .map(|(id, weight)| MissionObligationInput {
                    obligation_id: *id,
                    assignee_participation_id: assignee,
                    weight: *weight,
                    acceptance_criteria: "Verified delivery".to_owned(),
                })
                .collect(),
        };
        self.mission(
            runtime,
            mission_id,
            OrganizationMissionCommand::PublishPlan(plan),
            at_ms,
        )?;
        self.mission(
            runtime,
            mission_id,
            OrganizationMissionCommand::StartPlan {
                expected_plan_revision: 1,
            },
            at_ms + 1_000,
        )?;
        self.submit_and_accept(runtime, mission_id, obligations, at_ms + 1_000)?;
        if candidate {
            self.accept_candidacy(runtime, mission_id, assignee, at_ms + 1_000)?;
        }
        let view = runtime.organization_mission(self.org, self.team_id, mission_id)??;
        let fact_revision = view.plan.ok_or("missing plan")?.fact_revision;
        self.mission(
            runtime,
            mission_id,
            OrganizationMissionCommand::EvaluateDisposition(EvaluateMissionDisposition {
                disposition_id: Uuid::now_v7(),
                expected_fact_revision: fact_revision,
                expected_leadership_revision: leadership_revision,
                revalidated_eligible_candidate_ids: None,
            }),
            at_ms + 30_000,
        )?;
        Ok(mission_id)
    }

    /// Seat member 0 as the initial leader at `at_ms + 30_000`.
    fn seat_leader(&self, runtime: &OrchestrationRuntime, at_ms: i64) -> TestResult {
        self.deliver_and_evaluate(
            runtime,
            self.members[0],
            true,
            1,
            &[(Uuid::now_v7(), 1)],
            at_ms,
        )?;
        Ok(())
    }

    /// Give `member_idx` full successor qualification, returning `(mission_id, obligation_id)`.
    fn qualify_member(
        &self,
        runtime: &OrchestrationRuntime,
        member_idx: usize,
        at_ms: i64,
    ) -> TestResult<(Uuid, Uuid)> {
        let o1 = Uuid::now_v7();
        let o2 = Uuid::now_v7();
        self.deliver_and_evaluate(
            runtime,
            self.members[member_idx],
            false,
            2,
            &[(o1, 5), (o2, 5)],
            at_ms,
        )?;
        let o3 = Uuid::now_v7();
        let small_mission = self.deliver_and_evaluate(
            runtime,
            self.members[member_idx],
            false,
            2,
            &[(o3, 1), (Uuid::now_v7(), 1), (Uuid::now_v7(), 1)],
            at_ms + 60_000,
        )?;
        Ok((small_mission, o3))
    }

    fn record_poor_mission(
        &self,
        runtime: &OrchestrationRuntime,
        obligations: usize,
        leadership_revision: u64,
        evaluated_at_ms: i64,
    ) -> TestResult {
        let start = evaluated_at_ms - 120_000;
        let mission_id = Uuid::now_v7();
        self.mission(
            runtime,
            mission_id,
            OrganizationMissionCommand::Create {
                purpose: "Poor direct/leader mission".to_owned(),
            },
            start,
        )?;
        let ids: Vec<Uuid> = (0..obligations).map(|_| Uuid::now_v7()).collect();
        let plan = PublishMissionPlan {
            plan_id: Uuid::now_v7(),
            expected_plan_revision: 0,
            t1_submission_cutoff_ms: start + 10_000,
            t2_checkpoint_ms: start + 20_000,
            candidate_participation_ids: vec![],
            obligations: ids
                .iter()
                .map(|id| MissionObligationInput {
                    obligation_id: *id,
                    assignee_participation_id: self.members[0],
                    weight: 1,
                    acceptance_criteria: "Must pass".to_owned(),
                })
                .collect(),
        };
        self.mission(
            runtime,
            mission_id,
            OrganizationMissionCommand::PublishPlan(plan),
            start,
        )?;
        self.mission(
            runtime,
            mission_id,
            OrganizationMissionCommand::StartPlan {
                expected_plan_revision: 1,
            },
            start,
        )?;
        for id in ids {
            self.mission(
                runtime,
                mission_id,
                OrganizationMissionCommand::RecordVerdict(RecordMissionVerdict {
                    verdict_id: Uuid::now_v7(),
                    obligation_id: id,
                    expected_verdict_sequence: 0,
                    verdict: MissionVerdictInput::ConfirmedUnfulfilled,
                    verifier_participation_id: self.orchestrator,
                    rationale: "Unfulfilled".to_owned(),
                }),
                start + 11_000,
            )?;
        }
        let view = runtime.organization_mission(self.org, self.team_id, mission_id)??;
        let fact_revision = view.plan.ok_or("missing plan")?.fact_revision;
        self.mission(
            runtime,
            mission_id,
            OrganizationMissionCommand::EvaluateDisposition(EvaluateMissionDisposition {
                disposition_id: Uuid::now_v7(),
                expected_fact_revision: fact_revision,
                expected_leadership_revision: leadership_revision,
                revalidated_eligible_candidate_ids: None,
            }),
            evaluated_at_ms,
        )?;
        Ok(())
    }

    fn remove_member(
        &mut self,
        runtime: &OrchestrationRuntime,
        idx: usize,
        at_ms: i64,
    ) -> TestResult {
        let receipt =
            runtime.remove_organization_team_member(&RemoveOrganizationTeamMemberCommand {
                request_id: Uuid::now_v7(),
                organization_id: self.org,
                team_id: self.team_id,
                expected_team_revision: self.revision,
                participation_id: self.members[idx],
                observed_at: ts(at_ms)?,
            })??;
        self.revision = receipt.team.team().revision();
        Ok(())
    }
}

fn statement_json(token: &str, stand: bool, citation: Option<(Uuid, Uuid)>) -> TestResult<String> {
    let body = if stand {
        let (mission_id, obligation_id) = citation.ok_or("missing statement citation")?;
        json!({
            "token": token,
            "stand": true,
            "sections": {
                "goal": "Deliver the capability cleanly.",
                "plan": "Execute milestones in order.",
                "risks": "Watch verification deadlines.",
                "handover": "Share open obligations list.",
            },
            "citations": [mission_id.to_string(), obligation_id.to_string()],
        })
    } else {
        json!({
            "token": token,
            "stand": false,
            "declineReason": "Not ready to lead right now.",
        })
    };
    Ok(format!("```json\n{body}\n```"))
}

/// A fixture agent's reply to one governance turn: successor candidates
/// decline, recall electors keep the leader, the Orchestrator's electors
/// replace it, and a leader with a citation stands for the seat.
fn reply(kind: TurnSubjectKind, token: &str, citation: Option<(Uuid, Uuid)>) -> TestResult<String> {
    Ok(match kind {
        TurnSubjectKind::SuccessorStatement => statement_json(token, false, None)?,
        TurnSubjectKind::OrchestratorStatement => {
            statement_json(token, citation.is_some(), citation)?
        }
        TurnSubjectKind::RecallOpinion | TurnSubjectKind::OrchestratorOpinion => {
            format!("```json\n{{\"token\":\"{token}\",\"opinion\":\"Reviewed the record.\"}}\n```")
        }
        TurnSubjectKind::RecallBallot => format!("BALLOT #{token}: no - Retain the leader for now"),
        TurnSubjectKind::OrchestratorBallot => {
            format!("BALLOT #{token}: yes - Replace the orchestrator")
        }
        other => return Err(format!("unexpected turn kind: {other:?}").into()),
    })
}

fn answer(
    runtime: &OrchestrationRuntime,
    runner: &LocalProcessRunner,
    pending: &[PendingTurn],
    citations: &BTreeMap<WorkspaceParticipationId, (Uuid, Uuid)>,
    at_ms: i64,
) -> TestResult {
    for turn in pending {
        let GovernanceTurnLaunch::Launch(prepared) =
            runtime.prepare_governance_turn(turn, runner, ts(at_ms)?)??
        else {
            return Err(format!("expected a launch for {:?}", turn.subject_kind).into());
        };
        let citation = citations
            .get(&prepared.turn.actor().participation_id)
            .copied();
        let reply = reply(turn.subject_kind, prepared.turn.token(), citation)?;
        runtime.record_governance_turn(
            prepared.turn,
            TurnRunResult::Reply(reply),
            ts(at_ms)?,
        )??;
    }
    Ok(())
}

/// Step one Team's governance from `at_ms`, answering every launched turn
/// and moving the clock on while nothing is due, until `done`; returns the
/// time of that step.
fn drive_team(
    runtime: &OrchestrationRuntime,
    runner: &LocalProcessRunner,
    team: &TeamFixture,
    mut at_ms: i64,
    done: impl Fn(&GovernanceDriverStep) -> TestResult<bool>,
) -> TestResult<i64> {
    for _ in 0..MAX_DRIVER_STEPS {
        let step = runtime
            .governance_driver_step(team.org, team.team_id, ts(at_ms)?)??
            .step;
        if done(&step)? {
            return Ok(at_ms);
        }
        match step {
            GovernanceDriverStep::Launch(turns) => {
                answer(runtime, runner, &turns, &BTreeMap::new(), at_ms)?;
            }
            GovernanceDriverStep::Idle => at_ms += DRIVER_TICK_MS,
            _ => {}
        }
    }
    Err("team governance did not settle".into())
}

/// The owner asks to replace the Orchestrator; step its governance until
/// an owner decision opens.
fn replace_orchestrator(
    runtime: &OrchestrationRuntime,
    runner: &LocalProcessRunner,
    org: OrganizationId,
    citations: &BTreeMap<WorkspaceParticipationId, (Uuid, Uuid)>,
    mut at_ms: i64,
) -> TestResult {
    let vote = runtime.open_orchestrator_recall(
        &OpenOrchestratorRecallRequest {
            request_id: Uuid::now_v7(),
            organization_id: org,
            expected_seat_revision: 1,
            grounds: Some("Replace the orchestrator".to_owned()),
        },
        clock(at_ms),
    )??;
    assert_eq!(vote.opened.kind, OrchestratorSubjectKind::Motion);
    for _ in 0..MAX_DRIVER_STEPS {
        match runtime.orchestrator_driver_step(org, ts(at_ms)?)??.step {
            OrchestratorDriverStep::Advanced(OrchestratorAdvanced {
                opened: Some(opened),
                ..
            }) if opened.kind == OrchestratorSubjectKind::OwnerDecision => return Ok(()),
            OrchestratorDriverStep::Launch(turns) => {
                answer(runtime, runner, &turns, citations, at_ms)?;
            }
            OrchestratorDriverStep::Idle => at_ms += DRIVER_TICK_MS,
            OrchestratorDriverStep::Advanced(_) => {}
        }
    }
    Err("orchestrator governance did not settle".into())
}

fn owner_decision_opened(step: &GovernanceDriverStep) -> bool {
    matches!(
        step,
        GovernanceDriverStep::Opened(GovernanceOpened::OwnerDecision { .. })
    )
}

/// Retire the Orchestrator's profile so no verifier is left, then the
/// leader leaves: the step at `at_ms` opens `VERIFIER_UNAVAILABLE`.
fn open_verifier_unavailable(
    runtime: &OrchestrationRuntime,
    org: &OrgFixture,
    team: &mut TeamFixture,
    at_ms: i64,
) -> TestResult {
    runtime.retire_agent_profile(org.orchestrator_profile.into_uuid(), 1, at_ms - 2_000)?;
    team.remove_member(runtime, 0, at_ms - 1_000)?;
    // The successor step opens it and reports the standing, not an opening.
    runtime.governance_driver_step(team.org, team.team_id, ts(at_ms)?)??;
    let governance = runtime.organization_team_governance(team.org, team.team_id, ts(at_ms)?)??;
    let kind = governance.owner_decision.map(|decision| decision.kind);
    assert_eq!(kind, Some(OwnerDecisionKind::VerifierUnavailable));
    Ok(())
}

async fn read_open(host: &TestHost) -> TestResult<Vec<Value>> {
    let (status, body) =
        send_json_request(host.address, "GET", B6_PATH, &host.bearer, None).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_keys(&body, &["decisions"]);
    Ok(body["decisions"].as_array().ok_or("decisions")?.clone())
}

async fn resolve(host: &TestHost, path: String, body: Value) -> TestResult {
    let (status, resolved) =
        send_json_request(host.address, "POST", &path, &host.bearer, Some(&body)).await?;
    assert_eq!(status, StatusCode::OK, "{resolved}");
    Ok(())
}

#[tokio::test]
async fn b6_excludes_unlinked_and_archived_organizations() -> TestResult {
    let host =
        TestHost::start_with_runner("b6-unlinked-archived", "print('noop')\n", None, false).await?;
    let base = now_ms()? - 24 * HOUR_MS;

    // A pre-P1 ACTIVE Organization without a workspace link holding an OPEN
    // team decision and an OPEN Orchestrator decision.
    let unlinked_org = Uuid::now_v7();
    let unlinked_orch_prof = governed_profile(&host.runtime, "unlinked-orch", AGY)?;
    let unlinked_orch_part = Uuid::now_v7();
    let unlinked_team = Uuid::now_v7();
    host.pg_schema.exec_sql(&format!(
        "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) VALUES({org},{prof},{part},1000,1);
         INSERT INTO ops_org_registry(organization_id,display_name,purpose,state,orchestrator_participation_id,revision,create_request_id,created_at_ms,updated_at_ms) VALUES({org},'Legacy Org','Pre-P1','ACTIVE',{part},1,{req1},1000,1000);
         INSERT INTO ops_teams(team_id,workspace_id,name,purpose,state,revision,created_by_key,created_by_display_name,created_at_ms,updated_at_ms,formed_at_ms) VALUES({team},{org},'Legacy Team','Legacy','ACTIVE',1,'operator','Local operator',1000,1000,1000);
         INSERT INTO ops_org_team_settings(organization_id,team_id,max_members,revision) VALUES({org},{team},4,1);
         INSERT INTO ops_org_team_leadership(organization_id,team_id,state,leader_participation_id,revision,basis,basis_ref,updated_at_ms) VALUES({org},{team},'LEADERLESS',NULL,1,'CREATED',NULL,1000);
         INSERT INTO ops_org_owner_decisions(decision_id,organization_id,team_id,kind,sequence,state,leadership_revision_at_open,opening_selection_id,opened_at_ms) VALUES({td},{org},{team},'VERIFIER_UNAVAILABLE',1,'OPEN',1,NULL,1500);
         INSERT INTO ops_org_orchestrator_decisions(decision_id,organization_id,kind,cause,sequence,state,seat_revision,opened_at_ms) VALUES({od},{org},'ORCHESTRATOR_REVIEW','TOO_FEW_LEADERS',1,'OPEN',1,1600);",
        org = pg_bytea(unlinked_org),
        prof = pg_bytea(unlinked_orch_prof.into_uuid()),
        part = pg_bytea(unlinked_orch_part),
        req1 = pg_bytea(Uuid::now_v7()),
        team = pg_bytea(unlinked_team),
        td = pg_bytea(Uuid::now_v7()),
        od = pg_bytea(Uuid::now_v7()),
    ))?;

    let linked = OrgFixture::create(&host, "linked", base)?;
    let (mut team, _) = linked.led_team(&host, "Alpha", 4, Some(1), base)?;
    open_verifier_unavailable(&host.runtime, &linked, &mut team, base + 3 * HOUR_MS)?;
    let decisions = read_open(&host).await?;
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0]["organization"]["organizationId"],
        json!(linked.org.into_uuid())
    );

    // Archiving waits for the decision, so an ARCHIVED Organization never
    // has one OPEN.
    let archive = format!(
        "/internal/v1/organizations/{}/archive",
        linked.org.into_uuid()
    );
    let archive_body = json!({ "requestId": Uuid::now_v7() });
    let (status, busy) = send_json_request(
        host.address,
        "POST",
        &archive,
        &host.bearer,
        Some(&archive_body),
    )
    .await?;
    assert_rejected(status, &busy, StatusCode::CONFLICT, "ORGANIZATION_BUSY");
    let decision_id = decisions[0]["teamDecision"]["decisionId"]
        .as_str()
        .ok_or("decisionId")?;
    resolve(
        &host,
        format!(
            "/internal/v1/organizations/{}/teams/{}/governance/owner-decisions/{decision_id}/resolve",
            linked.org.into_uuid(),
            team.team_id
        ),
        json!({ "requestId": Uuid::now_v7(), "resolution": "KEEP_ORCHESTRATOR" }),
    )
    .await?;
    let archive_body = json!({ "requestId": Uuid::now_v7() });
    let (status, archived) = send_json_request(
        host.address,
        "POST",
        &archive,
        &host.bearer,
        Some(&archive_body),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert_eq!(read_open(&host).await?, Vec::<Value>::new());

    host.shutdown().await
}

/// Checks one item against wire `§5.2` and returns its sort key and kind.
fn verify_item(item: &Value) -> TestResult<((i64, String), String)> {
    assert_keys(item, &ITEM_KEYS);
    assert_organization_wire(&item["organization"]);
    let team_scoped = !item["teamDecision"].is_null();
    assert_ne!(
        team_scoped,
        !item["orchestratorDecision"].is_null(),
        "{item}"
    );
    let decision = if team_scoped {
        let decision = &item["teamDecision"];
        assert_keys(decision, &TEAM_OWNER_DECISION_KEYS);
        assert!(item["teamId"].is_string(), "{item}");
        assert!(
            item["teamName"]
                .as_str()
                .is_some_and(|name| !name.is_empty()),
            "{item}"
        );
        if decision["kind"] == json!("RECALL_REVIEW") {
            assert_keys(&item["review"], &REVIEW_KEYS);
            assert_signal(&item["review"]["signal"]);
            assert_keys(&item["leader"], &LEADER_ACTOR_KEYS);
            assert_eq!(item["review"]["decisionId"], decision["decisionId"]);
            assert_eq!(
                item["review"]["leadershipRevision"],
                decision["leadershipRevisionAtOpen"]
            );
            assert_eq!(
                item["leader"]["participationId"],
                item["review"]["leaderParticipationId"]
            );
        } else {
            assert!(
                item["review"].is_null() && item["leader"].is_null(),
                "{item}"
            );
        }
        decision
    } else {
        for key in ["teamId", "teamName", "review", "leader"] {
            assert!(item[key].is_null(), "{item}");
        }
        assert_orchestrator_decision(&item["orchestratorDecision"]);
        &item["orchestratorDecision"]
    };
    assert_eq!(decision["state"], json!("OPEN"), "{item}");
    let kind = decision["kind"].as_str().ok_or("kind")?.to_owned();
    assert_eq!(decision["allowedResolutions"], expected_allowed(&kind)?);
    let key = (
        decision["openedAtMs"].as_i64().ok_or("openedAtMs")?,
        decision["decisionId"]
            .as_str()
            .ok_or("decisionId")?
            .to_owned(),
    );
    Ok((key, kind))
}

/// The effective decision id of an item.
fn decision_id(item: &Value) -> &Value {
    if item["teamDecision"].is_null() {
        &item["orchestratorDecision"]["decisionId"]
    } else {
        &item["teamDecision"]["decisionId"]
    }
}

struct AllSixFixture {
    verifier: OrgFixture,
    verifier_team: TeamFixture,
    stall: OrgFixture,
    recall: OrgFixture,
    recall_team: TeamFixture,
    review: OrgFixture,
    appoint: OrgFixture,
    appoint_a: TeamFixture,
    appoint_b: TeamFixture,
    unstaffed: OrgFixture,
    tie: i64,
}

fn seed_all_six_open_decisions(host: &TestHost, base: i64) -> TestResult<AllSixFixture> {
    let runtime = &host.runtime;
    let runner = LocalProcessRunner::new(LocalProcessRunnerConfig::new());

    // One Organization per subject, so that no subject waits on another.
    let verifier = OrgFixture::create(host, "verifier", base)?;
    let (mut verifier_team, _) = verifier.led_team(host, "Verifier", 4, Some(1), base)?;
    let stall = OrgFixture::create(host, "stall", base)?;
    let (mut stall_team, _) = stall.led_team(host, "Stall", 4, Some(1), base)?;
    let recall = OrgFixture::create(host, "recall", base)?;
    let (mut recall_team, _) = recall.led_team(host, "Recall", 4, None, base)?;
    let review = OrgFixture::create(host, "review", base)?;
    review.led_team(host, "Review", 3, None, base)?;
    let appoint = OrgFixture::create(host, "appoint", base)?;
    let (appoint_a, cite_a) = appoint.led_team(host, "AppointA", 3, Some(0), base)?;
    let (appoint_b, cite_b) = appoint.led_team(host, "AppointB", 3, Some(0), base)?;
    let unstaffed = OrgFixture::create(host, "unstaffed", base)?;
    unstaffed.led_team(host, "UnstaffedA", 3, None, base)?;
    unstaffed.led_team(host, "UnstaffedB", 3, None, base)?;
    // The signal epoch starts before any poor result.
    runtime.scan_recall_signals(ts(base + 3 * HOUR_MS)?)??;

    // SUCCESSOR_SELECTION_STALLED: the leader leaves and the qualified
    // member declines three rounds running.
    stall_team.remove_member(runtime, 0, base + 4 * HOUR_MS)?;
    let stalled = |_: &GovernanceDriverStep| -> TestResult<bool> {
        let now = ts(now_ms()?)?;
        let governance =
            runtime.organization_team_governance(stall.org, stall_team.team_id, now)??;
        Ok(governance.owner_decision.is_some())
    };
    drive_team(runtime, &runner, &stall_team, base + 4 * HOUR_MS, stalled)?;

    // RECALL_REVIEW: a recall retains the leader; another poor result goes
    // to the owner.
    recall_team.record_poor_mission(runtime, 3, 2, base + 5 * HOUR_MS)?;
    runtime.scan_recall_signals(ts(base + 5 * HOUR_MS)?)??;
    let decided =
        |step: &GovernanceDriverStep| Ok(matches!(step, GovernanceDriverStep::Decided(_)));
    let retained = drive_team(runtime, &runner, &recall_team, base + 5 * HOUR_MS, decided)?;
    let again = retained + HOUR_MS;
    recall_team.record_poor_mission(runtime, 2, 2, again)?;
    runtime.scan_recall_signals(ts(again)?)??;
    let escalated = |step: &GovernanceDriverStep| Ok(owner_decision_opened(step));
    drive_team(runtime, &runner, &recall_team, again, escalated)?;

    // ORCHESTRATOR_APPOINTMENT: every leader stands, so none can verify.
    let citations = BTreeMap::from([
        (appoint_a.members[0], cite_a.ok_or("citation")?),
        (appoint_b.members[0], cite_b.ok_or("citation")?),
    ]);
    replace_orchestrator(
        runtime,
        &runner,
        appoint.org,
        &citations,
        base + 6 * HOUR_MS,
    )?;
    // ORCHESTRATOR_SELECTION_STALLED: no leader qualifies to stand.
    replace_orchestrator(
        runtime,
        &runner,
        unstaffed.org,
        &BTreeMap::new(),
        base + 6 * HOUR_MS,
    )?;

    // VERIFIER_UNAVAILABLE and ORCHESTRATOR_REVIEW open at the same instant;
    // the decision id breaks the tie.
    let tie = base + 10 * HOUR_MS;
    open_verifier_unavailable(runtime, &verifier, &mut verifier_team, tie)?;
    let opened_review = runtime.open_orchestrator_recall(
        &OpenOrchestratorRecallRequest {
            request_id: Uuid::now_v7(),
            organization_id: review.org,
            expected_seat_revision: 1,
            grounds: Some("Review the orchestrator".to_owned()),
        },
        clock(tie),
    )??;
    assert_eq!(
        opened_review.opened.kind,
        OrchestratorSubjectKind::OwnerDecision
    );
    // The recalled leader leaves before the read: the review stays OPEN
    // until the next driver step, still naming its leader.
    recall_team.remove_member(runtime, 0, tie + 1_000)?;

    Ok(AllSixFixture {
        verifier,
        verifier_team,
        stall,
        recall,
        recall_team,
        review,
        appoint,
        appoint_a,
        appoint_b,
        unstaffed,
        tie,
    })
}

fn assert_all_six_open_items(items: &[Value], fixture: &AllSixFixture) -> TestResult {
    assert_eq!(items.len(), 6, "{items:?}");
    let mut keys = Vec::new();
    let mut kinds = BTreeSet::new();
    for item in items {
        let (key, kind) = verify_item(item)?;
        let expected = match kind.as_str() {
            "VERIFIER_UNAVAILABLE" => &fixture.verifier,
            "SUCCESSOR_SELECTION_STALLED" => &fixture.stall,
            "RECALL_REVIEW" => &fixture.recall,
            "ORCHESTRATOR_REVIEW" => &fixture.review,
            "ORCHESTRATOR_APPOINTMENT" => &fixture.appoint,
            _ => &fixture.unstaffed,
        };
        let organization = &item["organization"];
        assert_eq!(
            organization["organizationId"],
            json!(expected.org.into_uuid())
        );
        assert_eq!(organization["workspaceId"], json!(expected.workspace_id));
        assert_eq!(
            organization["displayName"],
            json!(format!("{} Org", expected.label))
        );
        assert_eq!(
            organization["orchestrator"]["profileId"],
            json!(expected.orchestrator_profile.into_uuid())
        );
        if kind == "RECALL_REVIEW" {
            assert_eq!(
                item["leader"],
                json!({
                    "participationId": fixture.recall_team.members[0].into_uuid(),
                    "profileId": fixture.recall_team.profiles[0].into_uuid(),
                    "displayName": "Recall-m0 agent",
                })
            );
        }
        if key.0 == fixture.tie {
            assert!(
                kind == "VERIFIER_UNAVAILABLE" || kind == "ORCHESTRATOR_REVIEW",
                "{item}"
            );
        }
        keys.push(key);
        kinds.insert(kind);
    }
    assert_eq!(kinds.len(), 6, "{kinds:?}");
    assert_eq!(
        keys.iter().filter(|key| key.0 == fixture.tie).count(),
        2,
        "{keys:?}"
    );
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]), "{keys:?}");
    Ok(())
}

#[tokio::test]
async fn b6_lists_every_open_kind_oldest_first_and_drops_closed_ones() -> TestResult {
    let host = TestHost::start_with_runner("b6-all-kinds", "print('noop')\n", None, false).await?;
    let runtime = &host.runtime;
    let base = now_ms()? - 48 * HOUR_MS;
    let mut fixture = seed_all_six_open_decisions(&host, base)?;

    let items = read_open(&host).await?;
    assert_all_six_open_items(&items, &fixture)?;

    // Resolving or superseding an OPEN decision of either scope removes it
    // at once.
    let id_of = |kind: &str| -> TestResult<Value> {
        let item = items
            .iter()
            .find(|item| {
                item["teamDecision"]["kind"] == json!(kind)
                    || item["orchestratorDecision"]["kind"] == json!(kind)
            })
            .ok_or("kind")?;
        Ok(decision_id(item).clone())
    };
    let closed = [
        id_of("VERIFIER_UNAVAILABLE")?,
        id_of("ORCHESTRATOR_REVIEW")?,
        id_of("RECALL_REVIEW")?,
        id_of("ORCHESTRATOR_APPOINTMENT")?,
    ];
    resolve(
        &host,
        format!(
            "/internal/v1/organizations/{}/teams/{}/governance/owner-decisions/{}/resolve",
            fixture.verifier.org.into_uuid(),
            fixture.verifier_team.team_id,
            closed[0].as_str().ok_or("id")?
        ),
        json!({ "requestId": Uuid::now_v7(), "resolution": "KEEP_ORCHESTRATOR" }),
    )
    .await?;
    resolve(
        &host,
        format!(
            "/internal/v1/organizations/{}/governance/owner-decisions/{}/resolve",
            fixture.review.org.into_uuid(),
            closed[1].as_str().ok_or("id")?
        ),
        json!({ "requestId": Uuid::now_v7(), "resolution": "KEEP", "participationId": null }),
    )
    .await?;
    // The recall review no longer holds once its leader left.
    runtime.governance_driver_step(
        fixture.recall.org,
        fixture.recall_team.team_id,
        ts(fixture.tie + 2_000)?,
    )??;
    // An appointment none of whose candidates still leads is superseded.
    fixture
        .appoint_a
        .remove_member(runtime, 0, fixture.tie + 3_000)?;
    fixture
        .appoint_b
        .remove_member(runtime, 0, fixture.tie + 3_000)?;
    runtime.orchestrator_driver_step(fixture.appoint.org, ts(fixture.tie + 4_000)?)??;

    let remaining = read_open(&host).await?;
    for item in &remaining {
        verify_item(item)?;
        assert!(!closed.contains(decision_id(item)), "{item}");
    }
    for kind in [
        "SUCCESSOR_SELECTION_STALLED",
        "ORCHESTRATOR_SELECTION_STALLED",
    ] {
        let id = id_of(kind)?;
        assert!(
            remaining.iter().any(|item| *decision_id(item) == id),
            "{kind}"
        );
    }

    host.shutdown().await
}

#[tokio::test]
async fn b6_refuses_non_operators_and_fails_closed_above_256_decisions() -> TestResult {
    let host =
        TestHost::start_with_runner("b6-bounds-auth", "print('noop')\n", None, false).await?;
    let base = now_ms()? - 24 * HOUR_MS;

    let non_operator = host.issue_non_operator_bearer("viewer")?;
    let (status, body) =
        send_json_request(host.address, "GET", B6_PATH, &non_operator, None).await?;
    assert_rejected(status, &body, StatusCode::FORBIDDEN, "FORBIDDEN");

    // 256 OPEN decisions, one per Team of one linked ACTIVE Organization,
    // are served whole; the 257th fails the read closed.
    let org = OrgFixture::create(&host, "bound", base)?;
    let org_hex = pg_bytea(org.org.into_uuid());
    let open_decision = |opened_at: i64| -> TestResult<String> {
        let team = pg_bytea(Uuid::now_v7());
        Ok(format!(
            "INSERT INTO ops_teams(team_id,workspace_id,name,purpose,state,revision,created_by_key,created_by_display_name,created_at_ms,updated_at_ms,formed_at_ms) VALUES({team},{org_hex},'Team {opened_at}','Bound check','ACTIVE',1,'operator','Local operator',1000,1000,1000);
             INSERT INTO ops_org_team_settings(organization_id,team_id,max_members,revision) VALUES({org_hex},{team},4,1);
             INSERT INTO ops_org_team_leadership(organization_id,team_id,state,leader_participation_id,revision,basis,basis_ref,updated_at_ms) VALUES({org_hex},{team},'LEADERLESS',NULL,1,'CREATED',NULL,1000);
             INSERT INTO ops_org_owner_decisions(decision_id,organization_id,team_id,kind,sequence,state,leadership_revision_at_open,opening_selection_id,opened_at_ms) VALUES({decision},{org_hex},{team},'VERIFIER_UNAVAILABLE',1,'OPEN',1,NULL,{opened_at});",
            decision = pg_bytea(Uuid::now_v7()),
        ))
    };
    let seed = (2_000..2_256)
        .map(open_decision)
        .collect::<TestResult<Vec<_>>>()?
        .join("\n");
    host.pg_schema.exec_sql(&seed)?;
    let (status, body) =
        send_json_request(host.address, "GET", B6_PATH, &host.bearer, None).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["decisions"].as_array().map(Vec::len), Some(256));

    host.pg_schema.exec_sql(&open_decision(3_000)?)?;
    let (status, body) =
        send_json_request(host.address, "GET", B6_PATH, &host.bearer, None).await?;
    assert_rejected(status, &body, StatusCode::BAD_REQUEST, "INVALID_INPUT");

    host.shutdown().await
}

#[tokio::test]
async fn b6_fails_closed_on_open_recall_review_without_review_row() -> TestResult {
    let host =
        TestHost::start_with_runner("b6-corrupt-review", "print('noop')\n", None, false).await?;
    let base = now_ms()? - 24 * HOUR_MS;
    let org = OrgFixture::create(&host, "corrupt", base)?;
    let team = org.add_team(&host, "CorruptTeam", 3, base)?;
    team.seat_leader(&host.runtime, base + 1_000)?;

    // Leadership is ACTIVE at revision 2; trigger allows inserting an OPEN RECALL_REVIEW row,
    // omitting the required ops_org_recall_reviews side row. B6 must fail closed (503).
    host.pg_schema.exec_sql(&format!(
        "INSERT INTO ops_org_owner_decisions(decision_id,organization_id,team_id,kind,sequence,state,leadership_revision_at_open,opening_selection_id,opened_at_ms) VALUES({decision},{org},{team},'RECALL_REVIEW',1,'OPEN',2,NULL,5000);",
        decision = pg_bytea(Uuid::now_v7()),
        org = pg_bytea(org.org.into_uuid()),
        team = pg_bytea(team.team_id),
    ))?;

    let (status, body) =
        send_json_request(host.address, "GET", B6_PATH, &host.bearer, None).await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], json!("ORCHESTRATION_UNAVAILABLE"), "{body}");
    assert_eq!(body["retryable"], json!(true), "{body}");

    host.shutdown().await
}

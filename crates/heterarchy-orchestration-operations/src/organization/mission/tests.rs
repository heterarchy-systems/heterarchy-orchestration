//! Contract tests of organization slice 2: the Mission merit loop, with an
//! injected clock.

use std::error::Error;

use forge_domain::TimestampMillis;
use uuid::Uuid;

use super::super::tests::{
    TempCatalog, TestResult, at, bind_cmd, create_org, create_run, profile, retire_cmd, team_cmd,
};
use super::super::types::{
    OrganizationError, OrganizationRecord, OrganizationTeamLeadershipBasis,
    OrganizationTeamLeadershipState, OrganizationTeamView, RemoveOrganizationTeamMemberCommand,
};
use super::*;
use crate::pg_db::params;
use crate::{
    MissionCreateCommand, MissionEvaluationAuthority, MissionId, OperationalActor,
    OperationsCatalog, OperationsError, WorkspaceParticipationId,
};

type Outcome = Result<OrganizationMissionReceipt, OrganizationError>;

pub(in crate::organization) const CREATED_AT: i64 = 10_000;
pub(in crate::organization) const STARTED_AT: i64 = 11_000;
pub(in crate::organization) const T1: i64 = 20_000;
pub(in crate::organization) const AFTER_T1: i64 = 21_000;
pub(in crate::organization) const T2: i64 = 30_000;

pub(in crate::organization) fn mission_id(seed: u128) -> Uuid {
    Uuid::from_u128(0xC_0000 + seed)
}
pub(in crate::organization) fn plan_id(seed: u128) -> Uuid {
    Uuid::from_u128(0xD_0000 + seed)
}
pub(in crate::organization) fn obligation_id(seed: u128) -> Uuid {
    Uuid::from_u128(0xB_0000 + seed)
}
pub(in crate::organization) fn submission_id(seed: u128) -> Uuid {
    Uuid::from_u128(0xE_0000 + seed)
}

const fn rejection(outcome: &Outcome) -> Option<OrganizationMissionRejection> {
    match outcome {
        Err(OrganizationError::Mission(rejection)) => Some(*rejection),
        _ => None,
    }
}

pub(in crate::organization) fn plan_of(
    receipt: &OrganizationMissionReceipt,
) -> Result<&MissionPlanView, Box<dyn Error>> {
    receipt.mission.plan.as_ref().ok_or_else(|| "plan".into())
}

pub(in crate::organization) fn latest(
    receipt: &OrganizationMissionReceipt,
) -> Result<&MissionDispositionView, Box<dyn Error>> {
    plan_of(receipt)?
        .dispositions
        .last()
        .ok_or_else(|| "disposition".into())
}

/// One Organization with Team 1 of members 1, 2 and 3 (cap 6).
pub(in crate::organization) struct Fixture {
    _guard: TempCatalog,
    pub(in crate::organization) catalog: OperationsCatalog,
    pub(in crate::organization) organization: OrganizationRecord,
    pub(in crate::organization) team: OrganizationTeamView,
    pub(in crate::organization) next_request: u128,
}

impl Fixture {
    pub(in crate::organization) fn open() -> Result<Self, Box<dyn Error>> {
        Self::open_with(6, &[1, 2, 3])
    }

    /// Team 1 of the given member seeds and cap, formed at 2 000 ms.
    pub(in crate::organization) fn open_with(
        max_members: u8,
        members: &[u128],
    ) -> Result<Self, Box<dyn Error>> {
        let (guard, mut catalog) = TempCatalog::open()?;
        let organization = create_org(&mut catalog, 1)?;
        let team = catalog
            .create_organization_team(&team_cmd(
                organization.organization_id(),
                1,
                max_members,
                members,
            )?)?
            .team;
        Ok(Self {
            _guard: guard,
            catalog,
            organization,
            team,
            next_request: 0x100_0000,
        })
    }

    pub(in crate::organization) fn member(
        &self,
        seed: u128,
    ) -> Result<WorkspaceParticipationId, Box<dyn Error>> {
        let profile = profile(seed)?.into_uuid();
        self.team
            .members()
            .iter()
            .find(|member| member.profile_id() == Some(profile))
            .map(crate::TeamMemberRecord::participation_id)
            .ok_or_else(|| "member".into())
    }

    pub(in crate::organization) fn orchestrator(&self) -> WorkspaceParticipationId {
        self.organization.orchestrator_participation_id()
    }

    pub(in crate::organization) fn request(
        &mut self,
        mission: Uuid,
        command: OrganizationMissionCommand,
    ) -> OrganizationMissionRequest {
        self.next_request += 1;
        OrganizationMissionRequest {
            request_id: Uuid::from_u128(self.next_request),
            organization_id: self.organization.organization_id(),
            team_id: self.team.team().team_id(),
            mission_id: mission,
            command,
        }
    }

    pub(in crate::organization) fn send(
        &mut self,
        request: &OrganizationMissionRequest,
        now_ms: i64,
    ) -> Outcome {
        self.catalog.execute_organization_mission(request, move || {
            TimestampMillis::new(now_ms).map_err(|_| OperationsError::Bounds("test clock"))
        })
    }

    pub(in crate::organization) fn run(
        &mut self,
        mission: Uuid,
        command: OrganizationMissionCommand,
        now_ms: i64,
    ) -> Outcome {
        let request = self.request(mission, command);
        self.send(&request, now_ms)
    }

    pub(in crate::organization) fn view(
        &self,
        mission: Uuid,
    ) -> Result<OrganizationMissionView, OrganizationError> {
        self.catalog.organization_mission(
            self.organization.organization_id(),
            self.team.team().team_id(),
            mission,
        )
    }

    pub(in crate::organization) fn create(&mut self, mission: u128) -> Outcome {
        self.run(
            mission_id(mission),
            OrganizationMissionCommand::Create {
                purpose: "Deliver the first capability".to_owned(),
            },
            CREATED_AT,
        )
    }

    /// Plan `plan` of `mission`: `(obligation, assignee, weight)` triples and
    /// candidate member seeds.
    pub(in crate::organization) fn plan(
        &self,
        plan: u128,
        expected_plan_revision: u64,
        obligations: &[(u128, u128, u64)],
        candidates: &[u128],
    ) -> Result<PublishMissionPlan, Box<dyn Error>> {
        Ok(PublishMissionPlan {
            plan_id: plan_id(plan),
            expected_plan_revision,
            t1_submission_cutoff_ms: T1,
            t2_checkpoint_ms: T2,
            candidate_participation_ids: candidates
                .iter()
                .map(|seed| self.member(*seed))
                .collect::<Result<_, _>>()?,
            obligations: obligations
                .iter()
                .map(|(obligation, assignee, weight)| {
                    Ok(MissionObligationInput {
                        obligation_id: obligation_id(*obligation),
                        assignee_participation_id: self.member(*assignee)?,
                        weight: *weight,
                        acceptance_criteria: format!("Obligation {obligation} is verified"),
                    })
                })
                .collect::<Result<_, Box<dyn Error>>>()?,
        })
    }

    pub(in crate::organization) fn publish(
        &mut self,
        mission: u128,
        publish: PublishMissionPlan,
    ) -> Outcome {
        self.run(
            mission_id(mission),
            OrganizationMissionCommand::PublishPlan(publish),
            CREATED_AT,
        )
    }

    pub(in crate::organization) fn start(
        &mut self,
        mission: u128,
        revision: u64,
        now_ms: i64,
    ) -> Outcome {
        self.run(
            mission_id(mission),
            OrganizationMissionCommand::StartPlan {
                expected_plan_revision: revision,
            },
            now_ms,
        )
    }

    /// Create, publish revision 1 and start `mission`.
    pub(in crate::organization) fn started(
        &mut self,
        mission: u128,
        obligations: &[(u128, u128, u64)],
        candidates: &[u128],
    ) -> Result<OrganizationMissionReceipt, Box<dyn Error>> {
        self.create(mission)?;
        let plan = self.plan(mission, 0, obligations, candidates)?;
        self.publish(mission, plan)?;
        Ok(self.start(mission, 1, STARTED_AT)?)
    }

    pub(in crate::organization) fn submit(
        &mut self,
        mission: u128,
        submission: u128,
        obligation: u128,
        now_ms: i64,
    ) -> Outcome {
        self.run(
            mission_id(mission),
            OrganizationMissionCommand::RecordSubmission(RecordMissionSubmission {
                submission_id: submission_id(submission),
                obligation_id: obligation_id(obligation),
                summary: format!("Submission {submission}"),
                dag_run_id: None,
            }),
            now_ms,
        )
    }

    pub(in crate::organization) fn verdict(
        &mut self,
        mission: u128,
        obligation: u128,
        expected: u64,
        verdict: MissionVerdictInput,
        verifier: WorkspaceParticipationId,
        now_ms: i64,
    ) -> Outcome {
        self.next_request += 1;
        let verdict_id = Uuid::from_u128(0xF_0000 + self.next_request);
        self.run(
            mission_id(mission),
            OrganizationMissionCommand::RecordVerdict(RecordMissionVerdict {
                verdict_id,
                obligation_id: obligation_id(obligation),
                expected_verdict_sequence: expected,
                verdict,
                verifier_participation_id: verifier,
                rationale: "Checked against the acceptance criteria".to_owned(),
            }),
            now_ms,
        )
    }

    /// Submit on time and have the Orchestrator accept it.
    pub(in crate::organization) fn accepted(&mut self, mission: u128, obligation: u128) -> Outcome {
        self.submit(mission, obligation, obligation, STARTED_AT)?;
        let verifier = self.orchestrator();
        self.verdict(
            mission,
            obligation,
            0,
            MissionVerdictInput::Accepted {
                submission_id: submission_id(obligation),
            },
            verifier,
            STARTED_AT,
        )
    }

    pub(in crate::organization) fn unfulfilled(
        &mut self,
        mission: u128,
        obligation: u128,
    ) -> Outcome {
        let verifier = self.orchestrator();
        self.verdict(
            mission,
            obligation,
            0,
            MissionVerdictInput::ConfirmedUnfulfilled,
            verifier,
            AFTER_T1,
        )
    }

    pub(in crate::organization) fn respond(
        &mut self,
        mission: u128,
        member: u128,
        response: MissionCandidateResponse,
    ) -> Outcome {
        let participation_id = self
            .member(member)
            .map_err(|_| OrganizationError::MemberNotFound)?;
        self.run(
            mission_id(mission),
            OrganizationMissionCommand::RecordCandidateResponse {
                participation_id,
                response,
            },
            STARTED_AT,
        )
    }

    pub(in crate::organization) fn evidence(
        &mut self,
        mission: u128,
        member: u128,
        kind: MissionEvidenceKind,
    ) -> Outcome {
        let participation_id = self
            .member(member)
            .map_err(|_| OrganizationError::MemberNotFound)?;
        self.next_request += 1;
        let evidence_id = Uuid::from_u128(0x11_0000 + self.next_request);
        self.run(
            mission_id(mission),
            OrganizationMissionCommand::RecordCandidateEvidence(RecordMissionCandidateEvidence {
                participation_id,
                evidence_id,
                kind,
                summary: "Reviewed the design of the capability".to_owned(),
                submission_id: None,
                dag_run_id: None,
            }),
            STARTED_AT,
        )
    }

    /// Both evidence kinds for every listed candidate.
    pub(in crate::organization) fn qualify(
        &mut self,
        mission: u128,
        members: &[u128],
    ) -> TestResult {
        for member in members {
            self.evidence(mission, *member, MissionEvidenceKind::SubstantiveWork)?;
            self.evidence(mission, *member, MissionEvidenceKind::Qualification)?;
        }
        Ok(())
    }

    pub(in crate::organization) fn evaluate_with(
        &mut self,
        mission: u128,
        fact_revision: u64,
        leadership_revision: u64,
        revalidated: Option<Vec<WorkspaceParticipationId>>,
        now_ms: i64,
    ) -> Outcome {
        self.next_request += 1;
        let disposition_id = Uuid::from_u128(0x12_0000 + self.next_request);
        self.run(
            mission_id(mission),
            OrganizationMissionCommand::EvaluateDisposition(EvaluateMissionDisposition {
                disposition_id,
                expected_fact_revision: fact_revision,
                expected_leadership_revision: leadership_revision,
                revalidated_eligible_candidate_ids: revalidated,
            }),
            now_ms,
        )
    }

    /// Evaluate at T2 against the current fact and leadership revisions.
    pub(in crate::organization) fn evaluate(
        &mut self,
        mission: u128,
        revalidated: Option<Vec<WorkspaceParticipationId>>,
    ) -> Result<OrganizationMissionReceipt, Box<dyn Error>> {
        let current = self.view(mission_id(mission))?;
        let fact_revision = current.plan.as_ref().ok_or("plan")?.fact_revision;
        let leadership = self.leadership()?.revision();
        Ok(self.evaluate_with(mission, fact_revision, leadership, revalidated, T2)?)
    }

    pub(in crate::organization) fn leadership(
        &self,
    ) -> Result<super::super::types::OrganizationTeamLeadership, Box<dyn Error>> {
        Ok(self
            .catalog
            .organization_team_missions(
                self.organization.organization_id(),
                self.team.team().team_id(),
            )?
            .leadership)
    }

    pub(in crate::organization) fn remove(&mut self, member: u128) -> TestResult {
        let participation_id = self.member(member)?;
        self.next_request += 1;
        let current = self.catalog.organization_team_staffing_snapshot(
            self.organization.organization_id(),
            self.team.team().team_id(),
        )?;
        let super::super::OrganizationTeamStaffingRead::Ready(snapshot) = current else {
            return Err("team snapshot".into());
        };
        self.catalog
            .remove_organization_team_member(&RemoveOrganizationTeamMemberCommand {
                request_id: Uuid::from_u128(self.next_request),
                organization_id: self.organization.organization_id(),
                team_id: self.team.team().team_id(),
                expected_team_revision: snapshot.team.team().revision(),
                participation_id,
                observed_at: at(STARTED_AT)?,
            })?;
        Ok(())
    }
}

#[test]
fn replay_after_cutoffs_returns_current_state_and_rejects_reused_ids() -> TestResult {
    let mut fx = Fixture::open()?;
    fx.create(1)?;
    let plan = fx.plan(1, 0, &[(1, 1, 1)], &[])?;
    fx.publish(1, plan)?;
    let start = fx.request(
        mission_id(1),
        OrganizationMissionCommand::StartPlan {
            expected_plan_revision: 1,
        },
    );
    fx.send(&start, STARTED_AT)?;
    let submission = fx.request(
        mission_id(1),
        OrganizationMissionCommand::RecordSubmission(RecordMissionSubmission {
            submission_id: submission_id(1),
            obligation_id: obligation_id(1),
            summary: "Delivered".to_owned(),
            dag_run_id: None,
        }),
    );
    fx.send(&submission, STARTED_AT)?;
    let verifier = fx.orchestrator();
    fx.verdict(
        1,
        1,
        0,
        MissionVerdictInput::Accepted {
            submission_id: submission_id(1),
        },
        verifier,
        STARTED_AT,
    )?;
    let evaluate = fx.request(
        mission_id(1),
        OrganizationMissionCommand::EvaluateDisposition(EvaluateMissionDisposition {
            disposition_id: Uuid::from_u128(0x12_0001),
            expected_fact_revision: 3,
            expected_leadership_revision: 1,
            revalidated_eligible_candidate_ids: None,
        }),
    );
    let decided = fx.send(&evaluate, T2)?;
    assert_eq!(decided.mission.state, MissionState::Closed);

    // Retries after T1/T2 and after the plan closed skip every gate and
    // return the current state.
    for request in [&start, &submission, &evaluate] {
        let replay = fx.send(request, T2 + 50_000)?;
        assert!(replay.replayed);
        assert_eq!(replay.mission, decided.mission);
    }

    let mut changed = submission.clone();
    if let OrganizationMissionCommand::RecordSubmission(body) = &mut changed.command {
        body.summary = "Different".to_owned();
    }
    assert!(matches!(
        fx.send(&changed, T2),
        Err(OrganizationError::RequestIdReused)
    ));
    let across = OrganizationMissionRequest {
        command: OrganizationMissionCommand::Close,
        ..submission
    };
    assert!(matches!(
        fx.send(&across, T2),
        Err(OrganizationError::RequestIdReused)
    ));
    Ok(())
}

#[test]
fn one_open_mission_per_team_and_close_only_before_start_or_on_retirement() -> TestResult {
    let mut fx = Fixture::open()?;
    fx.started(1, &[(1, 1, 1)], &[])?;
    assert_eq!(
        rejection(&fx.create(2)),
        Some(OrganizationMissionRejection::MissionAlreadyOpen)
    );
    assert_eq!(
        rejection(&fx.run(mission_id(1), OrganizationMissionCommand::Close, STARTED_AT)),
        Some(OrganizationMissionRejection::PlanAlreadyStarted)
    );

    fx.accepted(1, 1)?;
    let decided = fx.evaluate(1, None)?;
    assert_eq!(latest(&decided)?.kind, MissionDispositionKind::Decided);
    assert_eq!(latest(&decided)?.merit_outcome, None);
    assert_eq!(
        decided.mission.close_reason,
        Some(MissionCloseReason::PlanDecided)
    );

    // A new Mission after the decision; a draft is abandoned explicitly.
    fx.create(2)?;
    let closed = fx.run(mission_id(2), OrganizationMissionCommand::Close, CREATED_AT)?;
    assert_eq!(
        closed.mission.close_reason,
        Some(MissionCloseReason::AbandonedBeforeStart)
    );

    // A started plan closes only once its Team is retired.
    fx.started(3, &[(1, 1, 1)], &[])?;
    let snapshot = fx.catalog.organization_team_staffing_snapshot(
        fx.organization.organization_id(),
        fx.team.team().team_id(),
    )?;
    let super::super::OrganizationTeamStaffingRead::Ready(snapshot) = snapshot else {
        return Err("team snapshot".into());
    };
    fx.catalog
        .retire_organization_team(&retire_cmd(&snapshot.team, 1)?)?;
    assert!(matches!(
        fx.submit(3, 1, 1, STARTED_AT),
        Err(OrganizationError::TeamNotActive)
    ));
    let retired = fx.run(mission_id(3), OrganizationMissionCommand::Close, STARTED_AT)?;
    assert_eq!(
        retired.mission.close_reason,
        Some(MissionCloseReason::TeamRetired)
    );

    let list = fx
        .catalog
        .organization_team_missions(fx.organization.organization_id(), fx.team.team().team_id())?;
    assert_eq!(
        list.missions
            .iter()
            .map(|summary| summary.mission_id)
            .collect::<Vec<_>>(),
        vec![mission_id(3), mission_id(2), mission_id(1)]
    );
    assert_eq!(
        list.missions[2].latest_disposition_kind,
        Some(MissionDispositionKind::Decided)
    );
    Ok(())
}

#[test]
fn publish_checks_candidates_roster_and_initial_leadership_and_versions_by_revision() -> TestResult
{
    let mut fx = Fixture::open()?;
    fx.create(1)?;
    let unassigned = fx.plan(1, 0, &[(1, 1, 1)], &[2])?;
    assert_eq!(
        rejection(&fx.publish(1, unassigned)),
        Some(OrganizationMissionRejection::InvalidPlan(
            "candidate without an obligation"
        ))
    );
    let mut outsider = fx.plan(1, 0, &[(1, 1, 1)], &[])?;
    outsider.obligations[0].assignee_participation_id = fx.orchestrator();
    assert_eq!(
        rejection(&fx.publish(1, outsider)),
        Some(OrganizationMissionRejection::AssigneeNotJoined)
    );
    // Control characters inflate when JSON-escaped; tab and newline stay.
    let mut escaped = fx.plan(1, 0, &[(1, 1, 1)], &[])?;
    escaped.obligations[0].acceptance_criteria = "Passes\u{1b}[2J".to_owned();
    assert!(matches!(
        fx.publish(1, escaped),
        Err(OrganizationError::InvalidInput(_))
    ));
    // A checkpoint beyond 366 days of the server clock is a unit error.
    let mut distant = fx.plan(1, 0, &[(1, 1, 1)], &[])?;
    distant.t2_checkpoint_ms = CREATED_AT + MAX_PLAN_HORIZON_MS + 1;
    assert!(matches!(
        fx.publish(1, distant),
        Err(OrganizationError::InvalidInput("plan checkpoint horizon"))
    ));
    // Weight is the difficulty in stars: 1..=5.
    let too_hard = fx.plan(1, 0, &[(1, 1, 6)], &[])?;
    assert!(matches!(
        fx.publish(1, too_hard),
        Err(OrganizationError::InvalidInput("obligation weight"))
    ));

    // Revisions are immutable; obligation ids may repeat across revisions.
    let first = fx.plan(1, 0, &[(1, 1, 1)], &[1])?;
    assert_eq!(plan_of(&fx.publish(1, first.clone())?)?.revision, 1);
    assert_eq!(
        rejection(&fx.publish(1, first)),
        Some(OrganizationMissionRejection::StalePlanRevision)
    );
    let second = fx.plan(1, 1, &[(1, 1, 2), (2, 2, 1)], &[1, 2])?;
    let republished = fx.publish(1, second)?;
    assert_eq!(plan_of(&republished)?.revision, 2);
    assert_eq!(plan_of(&republished)?.obligations.len(), 2);

    // Candidates need the initial LEADERLESS/CREATED leadership; a
    // performance-only plan does not. A merit leader who is then removed
    // leaves the Team VACATED, which only the successor election refills.
    let mut vacated = Fixture::open()?;
    ready_for_selection(&mut vacated)?;
    vacated.evaluate(1, None)?;
    vacated.remove(1)?;
    assert_eq!(
        vacated.leadership()?.basis(),
        OrganizationTeamLeadershipBasis::Vacated
    );
    vacated.create(2)?;
    let with_candidates = vacated.plan(9, 0, &[(9, 2, 1)], &[2])?;
    assert_eq!(
        rejection(&vacated.publish(2, with_candidates)),
        Some(OrganizationMissionRejection::InitialMeritNotApplicable)
    );
    let performance_only = vacated.plan(9, 0, &[(9, 2, 1)], &[])?;
    assert_eq!(plan_of(&vacated.publish(2, performance_only)?)?.revision, 1);
    Ok(())
}

#[test]
fn start_is_bounded_by_t1_and_facts_need_a_started_plan() -> TestResult {
    let mut fx = Fixture::open()?;
    fx.create(1)?;
    assert_eq!(
        rejection(&fx.start(1, 1, STARTED_AT)),
        Some(OrganizationMissionRejection::StalePlanRevision)
    );
    let plan = fx.plan(1, 0, &[(1, 1, 1)], &[1])?;
    fx.publish(1, plan)?;
    assert_eq!(
        rejection(&fx.submit(1, 1, 1, STARTED_AT)),
        Some(OrganizationMissionRejection::PlanNotStarted)
    );
    assert_eq!(
        rejection(&fx.respond(1, 1, MissionCandidateResponse::Accepted)),
        Some(OrganizationMissionRejection::PlanNotStarted)
    );
    assert_eq!(
        rejection(&fx.evaluate_with(1, 1, 1, None, T2)),
        Some(OrganizationMissionRejection::PlanNotStarted)
    );
    assert_eq!(
        rejection(&fx.start(1, 1, T1)),
        Some(OrganizationMissionRejection::PlanStartOutsideWindow)
    );
    let started = fx.start(1, 1, T1 - 1)?;
    assert_eq!(plan_of(&started)?.state, MissionPlanState::Started);
    assert_eq!(plan_of(&started)?.fact_revision, 1);
    Ok(())
}

#[test]
fn late_submission_is_marked_never_accepted_and_stays_pending() -> TestResult {
    let mut fx = Fixture::open()?;
    fx.started(1, &[(1, 1, 1)], &[])?;
    let verifier = fx.orchestrator();
    assert_eq!(
        rejection(&fx.verdict(
            1,
            1,
            0,
            MissionVerdictInput::ConfirmedUnfulfilled,
            verifier,
            T1
        )),
        Some(OrganizationMissionRejection::VerdictBeforeCutoff)
    );
    let late = fx.submit(1, 1, 1, AFTER_T1)?;
    assert!(plan_of(&late)?.obligations[0].submissions[0].late);
    assert_eq!(
        rejection(&fx.verdict(
            1,
            1,
            0,
            MissionVerdictInput::Accepted {
                submission_id: submission_id(1)
            },
            verifier,
            AFTER_T1
        )),
        Some(OrganizationMissionRejection::LateSubmissionNotAcceptable)
    );

    let after_t2 = fx.view(mission_id(1))?;
    let plan = after_t2.plan.as_ref().ok_or("plan")?;
    assert_eq!(plan.obligations[0].status, ObligationStatus::Pending);
    let assignee = fx.member(1)?;
    let row = plan
        .ledger
        .iter()
        .find(|row| row.participation_id == assignee)
        .ok_or("ledger row")?;
    assert_eq!(row.performance.state, MissionPerformanceState::Pending);
    assert_eq!(row.performance.pending_weight, 1);
    let review = fx.evaluate(1, None)?;
    assert_eq!(latest(&review)?.kind, MissionDispositionKind::PendingReview);
    Ok(())
}

#[test]
fn verdicts_are_independent_sequenced_cite_their_obligation_and_facts_are_immutable() -> TestResult
{
    let mut fx = Fixture::open()?;
    fx.started(1, &[(1, 1, 1), (2, 2, 1)], &[1, 2])?;
    fx.submit(1, 1, 1, STARTED_AT)?;
    fx.submit(1, 2, 2, STARTED_AT)?;
    let cite_own = MissionVerdictInput::Accepted {
        submission_id: submission_id(1),
    };
    let assignee = fx.member(1)?;
    assert_eq!(
        rejection(&fx.verdict(1, 1, 0, cite_own, assignee, STARTED_AT)),
        Some(OrganizationMissionRejection::VerifierIsAssignee)
    );
    let candidate = fx.member(2)?;
    assert_eq!(
        rejection(&fx.verdict(1, 1, 0, cite_own, candidate, STARTED_AT)),
        Some(OrganizationMissionRejection::VerifierNotEligible)
    );
    let verifier = fx.member(3)?;
    let cite_other = MissionVerdictInput::Accepted {
        submission_id: submission_id(2),
    };
    assert_eq!(
        rejection(&fx.verdict(1, 1, 0, cite_other, verifier, STARTED_AT)),
        Some(OrganizationMissionRejection::SubmissionNotFound)
    );
    fx.verdict(1, 1, 0, cite_own, verifier, STARTED_AT)?;
    assert_eq!(
        rejection(&fx.verdict(1, 1, 0, cite_own, verifier, STARTED_AT)),
        Some(OrganizationMissionRejection::StaleVerdictSequence)
    );
    let superseded = fx.verdict(
        1,
        1,
        1,
        MissionVerdictInput::ConfirmedUnfulfilled,
        verifier,
        AFTER_T1,
    )?;
    let obligation = &plan_of(&superseded)?.obligations[0];
    assert_eq!(obligation.verdict_sequence, 2);
    assert_eq!(obligation.status, ObligationStatus::ConfirmedUnfulfilled);

    for statement in [
        "UPDATE ops_org_mission_submissions SET summary='rewritten'",
        "DELETE FROM ops_org_mission_submissions",
        "UPDATE ops_org_mission_verdicts SET rationale='rewritten'",
        "DELETE FROM ops_org_mission_verdicts",
    ] {
        assert!(
            fx.catalog.connection.execute(statement, []).is_err(),
            "{statement}"
        );
    }
    Ok(())
}

#[test]
fn evaluation_waits_for_the_decision_checkpoint() -> TestResult {
    let mut fx = Fixture::open()?;
    let started = fx.started(1, &[(1, 1, 1)], &[])?;
    let fact_revision = plan_of(&started)?.fact_revision;
    assert_eq!(
        rejection(&fx.evaluate_with(1, fact_revision, 1, None, T2 - 1)),
        Some(OrganizationMissionRejection::CheckpointNotReached)
    );
    assert_eq!(
        rejection(&fx.run(
            mission_id(1),
            OrganizationMissionCommand::Replan(ReplanMission {
                disposition_id: Uuid::from_u128(0x12_0000),
                expected_fact_revision: fact_revision,
                reason: "Scope changed".to_owned(),
            }),
            T2 - 1
        )),
        Some(OrganizationMissionRejection::CheckpointNotReached)
    );
    Ok(())
}

#[test]
fn pending_verdict_reviews_without_effect_then_selects_after_the_verdict() -> TestResult {
    let mut fx = Fixture::open()?;
    fx.started(1, &[(1, 1, 1), (2, 2, 1)], &[1])?;
    fx.accepted(1, 1)?;
    fx.qualify(1, &[1])?;
    fx.respond(1, 1, MissionCandidateResponse::Accepted)?;

    // Member 2's obligation has no verdict: nothing fails by time.
    let review = fx.evaluate(1, None)?;
    let disposition = latest(&review)?;
    assert_eq!(disposition.kind, MissionDispositionKind::PendingReview);
    assert_eq!(disposition.merit_outcome, None);
    assert_eq!(review.mission.state, MissionState::Open);
    assert_eq!(review.leadership.revision(), 1);
    assert_eq!(
        review.leadership.state(),
        OrganizationTeamLeadershipState::Leaderless
    );

    fx.unfulfilled(1, 2)?;
    let decided = fx.evaluate(1, None)?;
    let disposition = latest(&decided)?;
    assert_eq!(disposition.sequence, 2);
    assert_eq!(
        disposition.merit_outcome,
        Some(MissionMeritOutcome::Selected)
    );
    assert_eq!(disposition.selected_participation_id, Some(fx.member(1)?));
    Ok(())
}

#[test]
fn holds_name_missing_evidence_no_response_and_an_unavailable_top_candidate() -> TestResult {
    // Four members, so the Team stays at the leader line when one leaves.
    let mut fx = Fixture::open_with(6, &[1, 2, 3, 4])?;
    fx.started(1, &[(1, 1, 1), (2, 2, 1)], &[1, 2])?;
    fx.accepted(1, 1)?;
    fx.unfulfilled(1, 2)?;
    fx.evidence(1, 1, MissionEvidenceKind::SubstantiveWork)?;
    fx.qualify(1, &[2])?;

    let hold = fx.evaluate(1, None)?;
    let disposition = latest(&hold)?;
    assert_eq!(disposition.kind, MissionDispositionKind::Hold);
    assert_eq!(
        disposition.hold_reason,
        Some(MissionHoldReason::MissingQualificationEvidence)
    );
    assert_eq!(
        disposition.hold_candidate_participation_id,
        Some(fx.member(1)?)
    );

    fx.evidence(1, 1, MissionEvidenceKind::Qualification)?;
    let hold = fx.evaluate(1, None)?;
    assert_eq!(
        latest(&hold)?.hold_reason,
        Some(MissionHoldReason::TopCandidateNoResponse)
    );

    // An accepted top candidate who leaves the Team is unavailable.
    fx.respond(1, 1, MissionCandidateResponse::Accepted)?;
    let top = fx.member(1)?;
    fx.remove(1)?;
    let hold = fx.evaluate(1, None)?;
    assert_eq!(
        latest(&hold)?.hold_reason,
        Some(MissionHoldReason::TopCandidateUnavailable)
    );
    let candidate = plan_of(&hold)?
        .candidates
        .iter()
        .find(|candidate| candidate.participation_id == top)
        .ok_or("candidate")?;
    assert!(!candidate.joined);
    assert_eq!(
        candidate.recorded_response,
        Some(MissionCandidateResponse::Accepted)
    );
    assert_eq!(
        candidate.effective_response,
        EffectiveCandidateResponse::Unavailable
    );
    assert_eq!(hold.mission.state, MissionState::Open);
    Ok(())
}

#[test]
fn a_declined_top_candidate_needs_the_exact_revalidated_set() -> TestResult {
    let mut fx = Fixture::open()?;
    fx.started(1, &[(1, 1, 1), (2, 2, 1)], &[1, 2])?;
    fx.accepted(1, 1)?;
    fx.unfulfilled(1, 2)?;
    fx.qualify(1, &[1, 2])?;
    fx.respond(1, 1, MissionCandidateResponse::Declined)?;
    fx.respond(1, 2, MissionCandidateResponse::Accepted)?;

    let hold = fx.evaluate(1, None)?;
    assert_eq!(
        latest(&hold)?.hold_reason,
        Some(MissionHoldReason::RevalidationRequired)
    );
    let declined = fx.member(1)?;
    let fact_revision = plan_of(&hold)?.fact_revision;
    assert_eq!(
        rejection(&fx.evaluate_with(1, fact_revision, 1, Some(vec![declined]), T2)),
        Some(OrganizationMissionRejection::RevalidationSetMismatch)
    );
    let after_wrong = fx.view(mission_id(1))?;
    assert_eq!(
        after_wrong.plan.as_ref().ok_or("plan")?.dispositions.len(),
        1
    );

    let runner_up = fx.member(2)?;
    let selected = fx.evaluate(1, Some(vec![runner_up]))?;
    let disposition = latest(&selected)?;
    assert!(disposition.revalidated);
    assert_eq!(disposition.selected_participation_id, Some(runner_up));
    assert_eq!(
        selected
            .leadership
            .leader()
            .map(|leader| leader.participation_id),
        Some(runner_up)
    );
    Ok(())
}

#[test]
fn an_exact_ratio_tie_decides_leaderless_without_touching_leadership() -> TestResult {
    let mut fx = Fixture::open()?;
    fx.started(1, &[(1, 1, 2), (2, 1, 2), (3, 2, 1), (4, 2, 1)], &[1, 2])?;
    fx.accepted(1, 1)?;
    fx.unfulfilled(1, 2)?;
    fx.accepted(1, 3)?;
    fx.unfulfilled(1, 4)?;
    fx.qualify(1, &[1, 2])?;
    fx.respond(1, 1, MissionCandidateResponse::Accepted)?;
    fx.respond(1, 2, MissionCandidateResponse::Accepted)?;

    let decided = fx.evaluate(1, None)?;
    let disposition = latest(&decided)?;
    assert_eq!(disposition.kind, MissionDispositionKind::Decided);
    assert_eq!(
        disposition.merit_outcome,
        Some(MissionMeritOutcome::Leaderless)
    );
    assert_eq!(
        disposition.leaderless_reason,
        Some(MissionLeaderlessReason::ExactTie)
    );
    assert_eq!(disposition.tied_candidate_participation_ids, {
        let mut tied = vec![fx.member(1)?, fx.member(2)?];
        tied.sort();
        tied
    });
    assert_eq!(disposition.leadership_revision_after, None);
    assert_eq!(decided.leadership.revision(), 1);
    assert_eq!(decided.mission.state, MissionState::Closed);
    let ledger = &plan_of(&decided)?.ledger;
    let totals: Vec<_> = ledger
        .iter()
        .map(|row| {
            (
                row.performance.accepted_weight,
                row.performance.obligation_weight,
            )
        })
        .collect();
    assert!(totals.contains(&(2, 4)) && totals.contains(&(1, 2)));
    Ok(())
}

#[test]
fn holds_cannot_take_the_last_disposition_slot_reserved_for_a_terminal_one() -> TestResult {
    let mut fx = Fixture::open()?;
    // No candidate evidence: every evaluation holds.
    fx.started(1, &[(1, 1, 1)], &[1])?;
    fx.accepted(1, 1)?;
    for _ in 1..MAX_DISPOSITIONS_PER_PLAN {
        let hold = fx.evaluate(1, None)?;
        assert_eq!(latest(&hold)?.kind, MissionDispositionKind::Hold);
    }
    let current = fx.view(mission_id(1))?;
    let fact_revision = current.plan.as_ref().ok_or("plan")?.fact_revision;
    assert_eq!(
        rejection(&fx.evaluate_with(1, fact_revision, 1, None, T2)),
        Some(OrganizationMissionRejection::RecordLimitReached)
    );
    let replanned = fx.run(
        mission_id(1),
        OrganizationMissionCommand::Replan(ReplanMission {
            disposition_id: Uuid::from_u128(0x12_FFFF),
            expected_fact_revision: fact_revision,
            reason: "Evidence never arrived".to_owned(),
        }),
        T2,
    )?;
    let disposition = latest(&replanned)?;
    assert_eq!(disposition.kind, MissionDispositionKind::Replan);
    assert_eq!(
        disposition.sequence,
        u64::try_from(MAX_DISPOSITIONS_PER_PLAN)?
    );
    assert_eq!(replanned.mission.state, MissionState::Closed);
    Ok(())
}

/// Mission 1: member 1 (1/1) beats member 2 (0/1), both accepted and
/// qualified; returns the fact revision ready for evaluation.
fn ready_for_selection(fx: &mut Fixture) -> Result<u64, Box<dyn Error>> {
    fx.started(1, &[(1, 1, 1), (2, 2, 1)], &[1, 2])?;
    fx.accepted(1, 1)?;
    fx.unfulfilled(1, 2)?;
    fx.qualify(1, &[1, 2])?;
    fx.respond(1, 1, MissionCandidateResponse::Accepted)?;
    let ready = fx.respond(1, 2, MissionCandidateResponse::Accepted)?;
    Ok(plan_of(&ready)?.fact_revision)
}

#[test]
fn selection_commits_leadership_plan_and_mission_together_or_not_at_all() -> TestResult {
    let mut fx = Fixture::open()?;
    let fact_revision = ready_for_selection(&mut fx)?;

    let disposition_id = Uuid::from_u128(0x12_0ABC);
    let mut evaluate = fx.request(
        mission_id(1),
        OrganizationMissionCommand::EvaluateDisposition(EvaluateMissionDisposition {
            disposition_id,
            expected_fact_revision: fact_revision,
            expected_leadership_revision: 2,
            revalidated_eligible_candidate_ids: None,
        }),
    );
    assert_eq!(
        rejection(&fx.send(&evaluate, T2)),
        Some(OrganizationMissionRejection::StaleLeadershipRevision)
    );
    if let OrganizationMissionCommand::EvaluateDisposition(body) = &mut evaluate.command {
        body.expected_leadership_revision = 1;
        body.expected_fact_revision = fact_revision - 1;
    }
    assert_eq!(
        rejection(&fx.send(&evaluate, T2)),
        Some(OrganizationMissionRejection::StaleFactRevision)
    );
    // Neither rejection left a disposition, a receipt or a state change.
    assert!(
        !fx.catalog
            .organization_request_recorded(evaluate.request_id)?
    );
    let untouched = fx.view(mission_id(1))?;
    assert_eq!(untouched.state, MissionState::Open);
    assert!(
        untouched
            .plan
            .as_ref()
            .ok_or("plan")?
            .dispositions
            .is_empty()
    );
    assert_eq!(fx.leadership()?.revision(), 1);

    if let OrganizationMissionCommand::EvaluateDisposition(body) = &mut evaluate.command {
        body.expected_fact_revision = fact_revision;
    }
    let selected = fx.send(&evaluate, T2)?;
    let winner = fx.member(1)?;
    let disposition = latest(&selected)?;
    assert_eq!(
        disposition.merit_outcome,
        Some(MissionMeritOutcome::Selected)
    );
    assert_eq!(disposition.leadership_revision_before, 1);
    assert_eq!(disposition.leadership_revision_after, Some(2));
    assert_eq!(
        selected.leadership.state(),
        OrganizationTeamLeadershipState::Active
    );
    assert_eq!(
        selected.leadership.basis(),
        OrganizationTeamLeadershipBasis::MeritSelected
    );
    assert_eq!(
        selected
            .leadership
            .leader()
            .map(|leader| leader.participation_id),
        Some(winner)
    );
    assert_eq!(selected.leadership.revision(), 2);
    assert_eq!(plan_of(&selected)?.state, MissionPlanState::Decided);
    assert_eq!(
        selected.mission.close_reason,
        Some(MissionCloseReason::PlanDecided)
    );
    // Assignees are FINAL (the input of later voter eligibility); the joined
    // member without an obligation is NOT_EVALUABLE with zeros.
    let states: Vec<_> = disposition
        .members
        .iter()
        .map(|member| {
            (
                member.participation_id,
                member.candidate,
                member.performance,
            )
        })
        .collect();
    assert_eq!(states.len(), 3);
    for (participation, candidate, performance) in states {
        if participation == fx.member(3)? {
            assert!(!candidate);
            assert_eq!(performance.state, MissionPerformanceState::NotEvaluable);
            assert_eq!(performance.obligation_weight, 0);
        } else {
            assert!(candidate);
            assert_eq!(performance.state, MissionPerformanceState::Final);
        }
    }
    Ok(())
}

#[test]
fn merit_selected_leadership_needs_its_recorded_disposition() -> TestResult {
    let mut fx = Fixture::open()?;
    let seat = |fx: &Fixture, leader: WorkspaceParticipationId, basis_ref: Uuid| {
        fx.catalog.connection.execute(
            "UPDATE ops_org_team_leadership SET state='ACTIVE',leader_participation_id=?3,revision=revision+1,basis='MERIT_SELECTED',basis_ref=?4 WHERE organization_id=?1 AND team_id=?2",
            params![
                fx.organization.organization_id().into_uuid().as_bytes(),
                fx.team.team().team_id().as_bytes(),
                leader.into_uuid().as_bytes(),
                basis_ref.as_bytes()
            ],
        )
    };
    let member = fx.member(1)?;
    assert!(seat(&fx, member, Uuid::from_u128(0x12_9999)).is_err());

    // A real HOLD disposition is not a selection either.
    fx.started(1, &[(1, 1, 1)], &[1])?;
    fx.accepted(1, 1)?;
    let hold = fx.evaluate(1, None)?;
    let hold_id = latest(&hold)?.disposition_id;
    assert!(seat(&fx, member, hold_id).is_err());
    assert_eq!(
        fx.leadership()?.basis(),
        OrganizationTeamLeadershipBasis::Created
    );
    Ok(())
}

#[test]
fn a_removed_merit_leader_vacates_while_the_decision_stays_readable() -> TestResult {
    let mut fx = Fixture::open()?;
    ready_for_selection(&mut fx)?;
    let winner = fx.member(1)?;
    let selected = fx.evaluate(1, None)?;
    let decision = latest(&selected)?.clone();
    assert_eq!(decision.selected_participation_id, Some(winner));
    fx.remove(1)?;

    let leadership = fx.leadership()?;
    assert_eq!(
        leadership.state(),
        OrganizationTeamLeadershipState::Leaderless
    );
    assert_eq!(leadership.basis(), OrganizationTeamLeadershipBasis::Vacated);
    assert_eq!(leadership.revision(), 3);
    let after = fx.view(mission_id(1))?;
    let plan = after.plan.as_ref().ok_or("plan")?;
    assert_eq!(plan.dispositions.last(), Some(&decision));
    let row = plan
        .ledger
        .iter()
        .find(|row| row.participation_id == winner)
        .ok_or("ledger row of the removed leader")?;
    assert!(!row.joined);
    assert_eq!(row.performance.state, MissionPerformanceState::Final);
    Ok(())
}

#[test]
fn submission_dag_run_must_be_staffed_by_the_same_team() -> TestResult {
    let mut fx = Fixture::open()?;
    let org = fx.organization.organization_id();
    let other = fx
        .catalog
        .create_organization_team(&team_cmd(org, 2, 4, &[4, 5])?)?
        .team;
    let run_workspace = fx
        .organization
        .workspace_id()
        .ok_or("organization workspace")?;
    let foreign_run = create_run(&mut fx.catalog, run_workspace, 1)?;
    fx.catalog.bind_dag_run_organization_staffing(&bind_cmd(
        foreign_run,
        run_workspace,
        &fx.organization,
        &other,
    ))?;
    let own_run = create_run(&mut fx.catalog, run_workspace, 2)?;
    let team = fx.team.clone();
    fx.catalog.bind_dag_run_organization_staffing(&bind_cmd(
        own_run,
        run_workspace,
        &fx.organization,
        &team,
    ))?;

    fx.started(1, &[(1, 1, 1)], &[])?;
    let with_run = |run: Uuid, seed: u128| {
        OrganizationMissionCommand::RecordSubmission(RecordMissionSubmission {
            submission_id: submission_id(seed),
            obligation_id: obligation_id(1),
            summary: "Delivered by a run".to_owned(),
            dag_run_id: Some(run),
        })
    };
    assert_eq!(
        rejection(&fx.run(mission_id(1), with_run(foreign_run, 1), STARTED_AT)),
        Some(OrganizationMissionRejection::DagRunReferenceInvalid)
    );
    let recorded = fx.run(mission_id(1), with_run(own_run, 2), STARTED_AT)?;
    assert_eq!(
        plan_of(&recorded)?.obligations[0].submissions[0].dag_run_id,
        Some(own_run)
    );
    Ok(())
}

#[test]
fn legacy_mission_creation_still_rejects_a_native_organization() -> TestResult {
    let mut fx = Fixture::open()?;
    let org = fx.organization.organization_id();
    let legacy = MissionCreateCommand::new(
        Uuid::from_u128(0x13_0001),
        MissionId::from_uuid(mission_id(1))?,
        org.scope(),
        fx.team.team().team_id(),
        "Legacy mission".to_owned(),
        CREATED_AT,
        MissionEvaluationAuthority::new(OperationalActor::LocalOperator, None)?,
    )?;
    assert!(matches!(
        fx.catalog.create_mission(&legacy),
        Err(OperationsError::Conflict(_))
    ));
    // The native path is unaffected.
    fx.create(1)?;
    Ok(())
}

#[test]
fn sidecar_restores_a_drifted_trigger_body_and_leaves_current_ones_alone() -> TestResult {
    let fx = Fixture::open()?;
    let stale_triggers = |fx: &Fixture| {
        super::super::schema::stale_triggers(
            &fx.catalog.connection,
            &[super::schema::schema_objects()],
        )
    };
    assert!(stale_triggers(&fx)?.is_empty());

    // Simulate a database that still carries an older guard body.
    let guard = "ops_org_team_leadership_merit_guard";
    let function: String = fx.catalog.connection.query_row_raw(
        "SELECT p.oid::regprocedure::text FROM pg_catalog.pg_trigger tg JOIN pg_catalog.pg_class c ON c.oid=tg.tgrelid JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace JOIN pg_catalog.pg_proc p ON p.oid=tg.tgfoid WHERE n.nspname=current_schema() AND tg.tgname=$1",
        params![guard],
        |row| row.get(0),
    )?;
    fx.catalog.connection.execute_batch_raw(&format!(
        "CREATE OR REPLACE FUNCTION {function} RETURNS TRIGGER LANGUAGE plpgsql AS $old$ BEGIN RETURN NEW; END; $old$"
    ))?;
    let stale = stale_triggers(&fx)?;
    assert_eq!(
        stale.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        vec![guard]
    );

    let transaction = fx.catalog.connection.unchecked_transaction()?;
    super::super::schema::ensure_pg_sidecar_tables(&transaction)?;
    transaction.commit()?;
    assert!(stale_triggers(&fx)?.is_empty());

    // The restored guard rejects a seat without its disposition again.
    let member = fx.member(1)?;
    let seated = fx.catalog.connection.execute(
        "UPDATE ops_org_team_leadership SET state='ACTIVE',leader_participation_id=?3,revision=revision+1,basis='MERIT_SELECTED',basis_ref=?3 WHERE organization_id=?1 AND team_id=?2",
        params![
            fx.organization.organization_id().into_uuid().as_bytes(),
            fx.team.team().team_id().as_bytes(),
            member.into_uuid().as_bytes()
        ],
    );
    assert!(seated.is_err());
    Ok(())
}

//! Organization Missions: the merit loop of one Organization Team.
//!
//! A Mission carries one evaluation plan published before work starts:
//! personal obligations with weights and acceptance criteria, a common
//! submission cutoff T1, a decision checkpoint T2 and optional leader
//! candidates. Facts (submissions, independent verdicts, candidate responses
//! and evidence) append to the started plan; a disposition at T2 records the
//! per-member performance and may select the Team's first leader through the
//! pure policy functions, never re-implementing their arithmetic.
//!
//! Every mutation is one immediate transaction. The request receipt is looked
//! up first, so an exact replay returns the current state without re-running
//! any time or state gate; the clock is sampled once, after the lock.

mod evaluation;
mod facts;
mod plan;
mod projection;
pub(super) mod schema;
#[cfg(test)]
pub(super) mod tests;
mod types;

use std::collections::BTreeMap;

use forge_domain::TimestampMillis;
use heterarchy_orchestration_policy::performance::PerformanceEvaluation;
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::pg_db::{Connection, Transaction, TransactionBehavior};
use crate::{OperationsCatalog, OperationsError, TeamState, WorkspaceParticipationId};

use super::authority::{governance_authority, require_profile_authority};
use super::requests::{
    OrganizationOperation, PayloadDigest, RequestLookup, lookup_request, record_request,
};
use super::teams::load_team_view;
use super::types::{OrganizationError, OrganizationId, OrganizationTeamView};

pub use types::{
    EffectiveCandidateResponse, EvaluateMissionDisposition, MAX_ACCEPTANCE_CRITERIA_BYTES,
    MAX_DISPOSITIONS_PER_PLAN, MAX_EVIDENCE_PER_CANDIDATE_KIND, MAX_MISSION_TEXT_BYTES,
    MAX_MISSIONS_PER_READ, MAX_PLAN_CANDIDATES, MAX_PLAN_HORIZON_MS, MAX_PLAN_OBLIGATIONS,
    MAX_RESPONSES_PER_CANDIDATE, MAX_SUBMISSIONS_PER_OBLIGATION, MAX_VERDICTS_PER_OBLIGATION,
    MissionCandidateResponse, MissionCandidateView, MissionCloseReason, MissionDispositionKind,
    MissionDispositionMember, MissionDispositionView, MissionEvidenceKind, MissionEvidenceView,
    MissionHoldReason, MissionLeaderlessReason, MissionMemberPerformance, MissionMeritOutcome,
    MissionObligationInput, MissionObligationView, MissionPerformance, MissionPerformanceState,
    MissionPlanState, MissionPlanView, MissionState, MissionSubmissionView, MissionVerdict,
    MissionVerdictInput, MissionVerdictView, ObligationStatus, OrganizationMissionCommand,
    OrganizationMissionReceipt, OrganizationMissionRejection, OrganizationMissionRequest,
    OrganizationMissionSummary, OrganizationMissionView, OrganizationTeamMissions,
    PublishMissionPlan, RecordMissionCandidateEvidence, RecordMissionSubmission,
    RecordMissionVerdict, ReplanMission,
};

/// State shared by every fresh Mission mutation after the receipt lookup.
struct MissionContext<'a, 'tx> {
    tx: &'a Transaction<'tx>,
    organization_id: OrganizationId,
    team: &'a OrganizationTeamView,
    mission_id: Uuid,
    request_id: Uuid,
    /// The one clock sample of this mutation, taken after the lock.
    now_ms: i64,
}

impl MissionContext<'_, '_> {
    fn team_id(&self) -> Uuid {
        self.team.team().team_id()
    }
}

const fn rejected(rejection: OrganizationMissionRejection) -> OrganizationError {
    OrganizationError::Mission(rejection)
}

/// A verifier is the Organization's Orchestrator or a JOINED member of any
/// of its Teams.
pub(super) const VERIFIER_ELIGIBLE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_registry WHERE organization_id=?1 AND orchestrator_participation_id=?2) OR EXISTS(SELECT 1 FROM ops_team_members WHERE workspace_id=?1 AND participation_id=?2 AND state='JOINED')",
)
.as_str();

pub(super) fn decode_uuid(raw: Vec<u8>) -> Result<Uuid, OperationsError> {
    Ok(Uuid::from_bytes(crate::wire::id(raw)?))
}

pub(super) fn decode_participation(
    raw: Vec<u8>,
) -> Result<WorkspaceParticipationId, OperationsError> {
    WorkspaceParticipationId::from_uuid(decode_uuid(raw)?)
        .map_err(|_| OperationsError::Corrupt("organization mission participation"))
}

pub(super) fn decode_profile(raw: Vec<u8>) -> Result<AgentProfileId, OperationsError> {
    AgentProfileId::from_uuid(decode_uuid(raw)?)
        .map_err(|_| OperationsError::Corrupt("organization mission profile"))
}

pub(super) fn decode_count(value: i64, label: &'static str) -> Result<u64, OperationsError> {
    u64::try_from(value).map_err(|_| OperationsError::Corrupt(label))
}

impl OperationsCatalog {
    /// Execute or replay one local-operator Mission mutation.
    ///
    /// `now` is sampled once after the transaction lock and only for a fresh
    /// request; an exact replay returns the current state without gates.
    ///
    /// # Errors
    /// Closed Organization and Mission rejections, request-id reuse, and
    /// storage failures; an invariant breach fails closed as `Corrupt`.
    pub fn execute_organization_mission(
        &mut self,
        request: &OrganizationMissionRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<OrganizationMissionReceipt, OrganizationError> {
        execute(&mut self.connection, request, now)
    }

    /// The newest Missions of one Organization Team, retired Teams included.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, corrupt rows and storage
    /// failures.
    pub fn organization_team_missions(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
    ) -> Result<OrganizationTeamMissions, OrganizationError> {
        let transaction = self.connection.unchecked_transaction()?;
        require_registered(&transaction, organization_id)?;
        let team = load_team_view(&transaction, organization_id, team_id)?
            .ok_or(OrganizationError::TeamNotFound)?;
        let missions = projection::list_missions(&transaction, organization_id, team_id)?;
        super::commit_read(transaction)?;
        Ok(OrganizationTeamMissions {
            team_id,
            leadership: *team.leadership(),
            missions,
        })
    }

    /// One Mission of one Organization Team with its plan, facts, ledger and
    /// dispositions.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, `MissionNotFound`, corrupt
    /// rows and storage failures.
    pub fn organization_mission(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
        mission_id: Uuid,
    ) -> Result<OrganizationMissionView, OrganizationError> {
        let transaction = self.connection.unchecked_transaction()?;
        require_registered(&transaction, organization_id)?;
        let team = load_team_view(&transaction, organization_id, team_id)?
            .ok_or(OrganizationError::TeamNotFound)?;
        let mission = projection::mission_view(&transaction, organization_id, &team, mission_id)?
            .ok_or(rejected(OrganizationMissionRejection::MissionNotFound))?;
        super::commit_read(transaction)?;
        Ok(mission)
    }
}

/// Per-assignee performance of the plan of `mission_id`, recomputed from its
/// stored facts through the one slice-2 mapping.
pub(super) fn plan_performances(
    connection: &Connection,
    mission_id: Uuid,
) -> Result<BTreeMap<WorkspaceParticipationId, PerformanceEvaluation>, OperationsError> {
    let plan = plan::load_plan(connection, mission_id)?
        .ok_or(OperationsError::Corrupt("organization mission plan"))?;
    evaluation::assignee_performances(&facts::load_plan_facts(connection, plan)?)
}

/// Reads accept a registered Organization in any state, like the ledger.
pub(super) fn require_registered(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<(), OrganizationError> {
    // Fails closed when the registry row coexists with legacy governance.
    governance_authority(connection, organization_id.scope())?;
    super::registry::load_organization(connection, organization_id)?
        .ok_or(OrganizationError::OrganizationNotFound)?;
    Ok(())
}

const fn operation(command: &OrganizationMissionCommand) -> OrganizationOperation {
    match command {
        OrganizationMissionCommand::Create { .. } => OrganizationOperation::CreateMission,
        OrganizationMissionCommand::Close => OrganizationOperation::CloseMission,
        OrganizationMissionCommand::PublishPlan(_) => OrganizationOperation::PublishPlan,
        OrganizationMissionCommand::StartPlan { .. } => OrganizationOperation::StartPlan,
        OrganizationMissionCommand::RecordSubmission(_) => OrganizationOperation::RecordSubmission,
        OrganizationMissionCommand::RecordVerdict(_) => OrganizationOperation::RecordVerdict,
        OrganizationMissionCommand::RecordCandidateResponse { .. } => {
            OrganizationOperation::RecordCandidateResponse
        }
        OrganizationMissionCommand::RecordCandidateEvidence(_) => {
            OrganizationOperation::RecordCandidateEvidence
        }
        OrganizationMissionCommand::EvaluateDisposition(_) => {
            OrganizationOperation::EvaluateDisposition
        }
        OrganizationMissionCommand::Replan(_) => OrganizationOperation::Replan,
    }
}

/// Bounded non-blank UTF-8 text without control characters other than tab
/// and newline: they are not storable (NUL) or inflate up to sixfold when
/// JSON-escaped.
pub(super) fn validate_text(
    value: &str,
    max_bytes: usize,
    label: &'static str,
) -> Result<(), OrganizationError> {
    if value.is_empty()
        || value.len() > max_bytes
        || value.trim().is_empty()
        || value
            .chars()
            .any(|character| character.is_ascii_control() && !matches!(character, '\t' | '\n'))
    {
        return Err(OrganizationError::InvalidInput(label));
    }
    Ok(())
}

pub(super) fn require_id(value: Uuid, label: &'static str) -> Result<(), OrganizationError> {
    if value.is_nil() {
        return Err(OrganizationError::InvalidInput(label));
    }
    Ok(())
}

/// Shape and bound checks before any durable read.
fn validate(request: &OrganizationMissionRequest) -> Result<(), OrganizationError> {
    require_id(request.request_id, "request identity")?;
    require_id(request.team_id, "team identity")?;
    require_id(request.mission_id, "mission identity")?;
    match &request.command {
        OrganizationMissionCommand::Create { purpose } => {
            validate_text(purpose, MAX_MISSION_TEXT_BYTES, "mission purpose")
        }
        OrganizationMissionCommand::Close
        | OrganizationMissionCommand::RecordCandidateResponse { .. } => Ok(()),
        OrganizationMissionCommand::PublishPlan(publish) => plan::validate_publish(publish),
        OrganizationMissionCommand::StartPlan {
            expected_plan_revision,
        } => {
            if *expected_plan_revision == 0 {
                return Err(OrganizationError::InvalidInput("expected plan revision"));
            }
            Ok(())
        }
        OrganizationMissionCommand::RecordSubmission(submission) => {
            require_id(submission.submission_id, "submission identity")?;
            require_id(submission.obligation_id, "obligation identity")?;
            if submission.dag_run_id.is_some_and(|id| id.is_nil()) {
                return Err(OrganizationError::InvalidInput("dag run identity"));
            }
            validate_text(
                &submission.summary,
                MAX_MISSION_TEXT_BYTES,
                "submission summary",
            )
        }
        OrganizationMissionCommand::RecordVerdict(verdict) => {
            require_id(verdict.verdict_id, "verdict identity")?;
            require_id(verdict.obligation_id, "obligation identity")?;
            if let MissionVerdictInput::Accepted { submission_id } = verdict.verdict {
                require_id(submission_id, "submission identity")?;
            }
            validate_text(
                &verdict.rationale,
                MAX_MISSION_TEXT_BYTES,
                "verdict rationale",
            )
        }
        OrganizationMissionCommand::RecordCandidateEvidence(evidence) => {
            require_id(evidence.evidence_id, "evidence identity")?;
            if evidence.submission_id.is_some_and(|id| id.is_nil())
                || evidence.dag_run_id.is_some_and(|id| id.is_nil())
            {
                return Err(OrganizationError::InvalidInput("evidence reference"));
            }
            validate_text(
                &evidence.summary,
                MAX_MISSION_TEXT_BYTES,
                "evidence summary",
            )
        }
        OrganizationMissionCommand::EvaluateDisposition(evaluate) => {
            evaluation::validate_evaluate(evaluate)
        }
        OrganizationMissionCommand::Replan(replan) => {
            require_id(replan.disposition_id, "disposition identity")?;
            if replan.expected_fact_revision == 0 {
                return Err(OrganizationError::InvalidInput("expected fact revision"));
            }
            validate_text(&replan.reason, MAX_MISSION_TEXT_BYTES, "replan reason")
        }
    }
}

fn length(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn optional_id(digest: &mut PayloadDigest, value: Option<Uuid>) {
    match value {
        Some(id) => digest.number(1).id(id),
        None => digest.number(0),
    };
}

/// Canonical payload digest. Lists are digested in request order.
fn digest(request: &OrganizationMissionRequest) -> [u8; 32] {
    let mut digest = PayloadDigest::new(operation(&request.command), request.organization_id);
    digest.id(request.team_id).id(request.mission_id);
    match &request.command {
        OrganizationMissionCommand::Create { purpose } => {
            digest.text(purpose);
        }
        OrganizationMissionCommand::Close => {}
        OrganizationMissionCommand::PublishPlan(publish) => {
            digest
                .id(publish.plan_id)
                .number(publish.expected_plan_revision)
                .signed(publish.t1_submission_cutoff_ms)
                .signed(publish.t2_checkpoint_ms)
                .number(length(publish.candidate_participation_ids.len()));
            for candidate in &publish.candidate_participation_ids {
                digest.id(candidate.into_uuid());
            }
            digest.number(length(publish.obligations.len()));
            for obligation in &publish.obligations {
                digest
                    .id(obligation.obligation_id)
                    .id(obligation.assignee_participation_id.into_uuid())
                    .number(obligation.weight)
                    .text(&obligation.acceptance_criteria);
            }
        }
        OrganizationMissionCommand::StartPlan {
            expected_plan_revision,
        } => {
            digest.number(*expected_plan_revision);
        }
        OrganizationMissionCommand::RecordSubmission(submission) => {
            digest
                .id(submission.submission_id)
                .id(submission.obligation_id)
                .text(&submission.summary);
            optional_id(&mut digest, submission.dag_run_id);
        }
        OrganizationMissionCommand::RecordVerdict(verdict) => {
            digest
                .id(verdict.verdict_id)
                .id(verdict.obligation_id)
                .number(verdict.expected_verdict_sequence);
            match verdict.verdict {
                MissionVerdictInput::Accepted { submission_id } => {
                    digest
                        .text(MissionVerdict::Accepted.as_str())
                        .id(submission_id);
                }
                MissionVerdictInput::ConfirmedUnfulfilled => {
                    digest.text(MissionVerdict::ConfirmedUnfulfilled.as_str());
                }
            }
            digest
                .id(verdict.verifier_participation_id.into_uuid())
                .text(&verdict.rationale);
        }
        OrganizationMissionCommand::RecordCandidateResponse {
            participation_id,
            response,
        } => {
            digest
                .id(participation_id.into_uuid())
                .text(response.as_str());
        }
        OrganizationMissionCommand::RecordCandidateEvidence(evidence) => {
            digest
                .id(evidence.participation_id.into_uuid())
                .id(evidence.evidence_id)
                .text(evidence.kind.as_str())
                .text(&evidence.summary);
            optional_id(&mut digest, evidence.submission_id);
            optional_id(&mut digest, evidence.dag_run_id);
        }
        OrganizationMissionCommand::EvaluateDisposition(evaluate) => {
            digest
                .id(evaluate.disposition_id)
                .number(evaluate.expected_fact_revision)
                .number(evaluate.expected_leadership_revision);
            match &evaluate.revalidated_eligible_candidate_ids {
                Some(ids) => {
                    digest.number(1).number(length(ids.len()));
                    for id in ids {
                        digest.id(id.into_uuid());
                    }
                }
                None => {
                    digest.number(0);
                }
            }
        }
        OrganizationMissionCommand::Replan(replan) => {
            digest
                .id(replan.disposition_id)
                .number(replan.expected_fact_revision)
                .text(&replan.reason);
        }
    }
    digest.finish()
}

fn execute(
    connection: &mut Connection,
    request: &OrganizationMissionRequest,
    now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
) -> Result<OrganizationMissionReceipt, OrganizationError> {
    validate(request)?;
    let operation = operation(&request.command);
    let digest = digest(request);
    let organization_id = request.organization_id;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_profile_authority(&transaction, organization_id)?;
    if lookup_request(
        &transaction,
        request.request_id,
        operation,
        organization_id,
        &digest,
    )? == RequestLookup::Replay
    {
        let replay = receipt(&transaction, request, true)?;
        super::commit_read(transaction)?;
        return Ok(replay);
    }
    let now_ms = now()?.get();
    let team = load_team_view(&transaction, organization_id, request.team_id)?
        .ok_or(OrganizationError::TeamNotFound)?;
    if team.team().state() != TeamState::Active
        && !matches!(request.command, OrganizationMissionCommand::Close)
    {
        return Err(OrganizationError::TeamNotActive);
    }
    let context = MissionContext {
        tx: &transaction,
        organization_id,
        team: &team,
        mission_id: request.mission_id,
        request_id: request.request_id,
        now_ms,
    };
    let result_revision = match &request.command {
        OrganizationMissionCommand::Create { purpose } => plan::create_mission(&context, purpose)?,
        OrganizationMissionCommand::Close => plan::close_mission(&context)?,
        OrganizationMissionCommand::PublishPlan(publish) => plan::publish_plan(&context, publish)?,
        OrganizationMissionCommand::StartPlan {
            expected_plan_revision,
        } => plan::start_plan(&context, *expected_plan_revision)?,
        OrganizationMissionCommand::RecordSubmission(submission) => {
            facts::record_submission(&context, submission)?
        }
        OrganizationMissionCommand::RecordVerdict(verdict) => {
            facts::record_verdict(&context, verdict)?
        }
        OrganizationMissionCommand::RecordCandidateResponse {
            participation_id,
            response,
        } => facts::record_candidate_response(&context, *participation_id, *response)?,
        OrganizationMissionCommand::RecordCandidateEvidence(evidence) => {
            facts::record_candidate_evidence(&context, evidence)?
        }
        OrganizationMissionCommand::EvaluateDisposition(evaluate) => {
            evaluation::evaluate_disposition(&context, evaluate)?
        }
        OrganizationMissionCommand::Replan(replan) => evaluation::replan(&context, replan)?,
    };
    record_request(
        &transaction,
        request.request_id,
        operation,
        organization_id,
        &digest,
        result_revision,
        now_ms,
    )?;
    let fresh = receipt(&transaction, request, false)?;
    super::commit_mutation(transaction, organization_id, request.request_id)?;
    Ok(fresh)
}

/// The Mission and leadership as stored now, read in the caller's
/// transaction.
fn receipt(
    transaction: &Transaction<'_>,
    request: &OrganizationMissionRequest,
    replayed: bool,
) -> Result<OrganizationMissionReceipt, OrganizationError> {
    let team = load_team_view(transaction, request.organization_id, request.team_id)?.ok_or(
        OperationsError::Corrupt("organization mission team readback"),
    )?;
    let mission = projection::mission_view(
        transaction,
        request.organization_id,
        &team,
        request.mission_id,
    )?
    .ok_or(OperationsError::Corrupt("organization mission readback"))?;
    Ok(OrganizationMissionReceipt {
        mission,
        leadership: *team.leadership(),
        replayed,
    })
}

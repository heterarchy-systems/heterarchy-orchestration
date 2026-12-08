//! Append-only facts of a started plan: submissions, independent verdicts,
//! candidate responses and candidate evidence, and the one consistent read
//! of a plan's stored facts used by the evaluation and the projection.

use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, params};
use crate::{OperationsError, TeamMemberRecord, WorkspaceParticipationId};

use super::super::types::OrganizationError;
use super::plan::{PlanRow, VersionRow, candidate_ids, load_version, require_started_plan};
use super::types::{
    MAX_EVIDENCE_PER_CANDIDATE_KIND, MAX_RESPONSES_PER_CANDIDATE, MAX_SUBMISSIONS_PER_OBLIGATION,
    MAX_VERDICTS_PER_OBLIGATION, MissionCandidateResponse, MissionEvidenceKind, MissionVerdict,
    MissionVerdictInput, OrganizationMissionRejection as Rejection, RecordMissionCandidateEvidence,
    RecordMissionSubmission, RecordMissionVerdict,
};
use super::{
    MissionContext, decode_count, decode_participation, decode_profile, decode_uuid, rejected,
};

const SELECT_OBLIGATIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT o.obligation_id,o.assignee_participation_id,p.agent_profile_id,o.weight,o.acceptance_criteria FROM ops_org_mission_obligations AS o JOIN ops_workspace_participations AS p ON p.workspace_id=o.organization_id AND p.participation_id=o.assignee_participation_id WHERE o.plan_id=?1 AND o.revision=?2 ORDER BY o.obligation_id",
)
.as_str();
const SELECT_SUBMISSIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT submission_id,obligation_id,summary,dag_run_id,submitted_at_ms FROM ops_org_mission_submissions WHERE plan_id=?1 AND revision=?2 ORDER BY fact_revision",
)
.as_str();
const SELECT_VERDICTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT v.verdict_id,v.obligation_id,v.sequence,v.verdict,v.submission_id,v.verifier_participation_id,p.agent_profile_id,v.rationale,v.recorded_at_ms FROM ops_org_mission_verdicts AS v JOIN ops_workspace_participations AS p ON p.workspace_id=v.organization_id AND p.participation_id=v.verifier_participation_id WHERE v.plan_id=?1 AND v.revision=?2 ORDER BY v.obligation_id,v.sequence",
)
.as_str();
const SELECT_CANDIDATES_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT c.participation_id,p.agent_profile_id FROM ops_org_mission_candidates AS c JOIN ops_workspace_participations AS p ON p.workspace_id=c.organization_id AND p.participation_id=c.participation_id WHERE c.plan_id=?1 AND c.revision=?2 ORDER BY c.participation_id",
)
.as_str();
const SELECT_RESPONSES_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT participation_id,response FROM ops_org_mission_candidate_responses WHERE plan_id=?1 AND revision=?2 ORDER BY participation_id,sequence",
)
.as_str();
const SELECT_EVIDENCE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT evidence_id,participation_id,kind,summary,submission_id,dag_run_id,recorded_at_ms FROM ops_org_mission_candidate_evidence WHERE plan_id=?1 AND revision=?2 ORDER BY fact_revision",
)
.as_str();

const SELECT_OBLIGATION_ASSIGNEE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT assignee_participation_id FROM ops_org_mission_obligations WHERE plan_id=?1 AND revision=?2 AND obligation_id=?3",
)
.as_str();
const EXISTS_SUBMISSION_ID_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_mission_submissions WHERE submission_id=?1)",
)
.as_str();
const EXISTS_VERDICT_ID_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_mission_verdicts WHERE verdict_id=?1)",
)
.as_str();
const EXISTS_EVIDENCE_ID_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_mission_candidate_evidence WHERE evidence_id=?1)",
)
.as_str();
const EXISTS_TEAM_STAFFED_RUN_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_dag_run_staffing WHERE dag_run_id=?1 AND organization_id=?2 AND team_id=?3)",
)
.as_str();
const COUNT_SUBMISSIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_mission_submissions WHERE plan_id=?1 AND obligation_id=?2",
)
.as_str();
const VERDICT_SEQUENCE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COALESCE(MAX(sequence),0),COUNT(*) FROM ops_org_mission_verdicts WHERE plan_id=?1 AND obligation_id=?2",
)
.as_str();
const VERIFIER_ELIGIBLE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_registry WHERE organization_id=?1 AND orchestrator_participation_id=?2) OR EXISTS(SELECT 1 FROM ops_team_members WHERE workspace_id=?1 AND participation_id=?2 AND state='JOINED')",
)
.as_str();
const SELECT_CITED_SUBMISSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT submitted_at_ms FROM ops_org_mission_submissions WHERE submission_id=?1 AND plan_id=?2 AND obligation_id=?3",
)
.as_str();
const EXISTS_CANDIDATE_SUBMISSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_mission_submissions AS s JOIN ops_org_mission_obligations AS o ON o.plan_id=s.plan_id AND o.revision=s.revision AND o.obligation_id=s.obligation_id WHERE s.submission_id=?1 AND s.plan_id=?2 AND o.assignee_participation_id=?3)",
)
.as_str();
const RESPONSE_SEQUENCE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COALESCE(MAX(sequence),0) FROM ops_org_mission_candidate_responses WHERE plan_id=?1 AND participation_id=?2",
)
.as_str();
const COUNT_EVIDENCE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_mission_candidate_evidence WHERE plan_id=?1 AND participation_id=?2 AND kind=?3",
)
.as_str();
const INSERT_SUBMISSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_submissions(submission_id,request_id,plan_id,revision,obligation_id,summary,dag_run_id,submitted_at_ms,fact_revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
)
.as_str();
const INSERT_VERDICT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_verdicts(verdict_id,request_id,plan_id,revision,obligation_id,sequence,verdict,submission_id,organization_id,verifier_participation_id,rationale,recorded_at_ms,fact_revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
)
.as_str();
const INSERT_RESPONSE_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_candidate_responses(plan_id,revision,participation_id,sequence,request_id,response,recorded_at_ms,fact_revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
)
.as_str();
const INSERT_EVIDENCE_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_candidate_evidence(evidence_id,request_id,plan_id,revision,participation_id,kind,summary,submission_id,dag_run_id,recorded_at_ms,fact_revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
)
.as_str();
const BUMP_FACT_REVISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_mission_plans SET fact_revision=fact_revision+1 WHERE plan_id=?1 AND state='STARTED' AND fact_revision=?2",
)
.as_str();

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SubmissionFact {
    pub(crate) submission_id: Uuid,
    pub(crate) summary: String,
    pub(crate) dag_run_id: Option<Uuid>,
    pub(crate) submitted_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VerdictFact {
    pub(crate) verdict_id: Uuid,
    pub(crate) sequence: u64,
    pub(crate) verdict: MissionVerdict,
    pub(crate) submission_id: Option<Uuid>,
    pub(crate) verifier_participation_id: WorkspaceParticipationId,
    pub(crate) verifier_profile_id: AgentProfileId,
    pub(crate) rationale: String,
    pub(crate) recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObligationFacts {
    pub(crate) obligation_id: Uuid,
    pub(crate) assignee_participation_id: WorkspaceParticipationId,
    pub(crate) assignee_profile_id: AgentProfileId,
    pub(crate) weight: u64,
    pub(crate) acceptance_criteria: String,
    /// Recording order.
    pub(crate) submissions: Vec<SubmissionFact>,
    /// Sequence order; the last one is current.
    pub(crate) verdicts: Vec<VerdictFact>,
}

impl ObligationFacts {
    pub(crate) fn current_verdict(&self) -> Option<&VerdictFact> {
        self.verdicts.last()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EvidenceFact {
    pub(crate) evidence_id: Uuid,
    pub(crate) kind: MissionEvidenceKind,
    pub(crate) summary: String,
    pub(crate) submission_id: Option<Uuid>,
    pub(crate) dag_run_id: Option<Uuid>,
    pub(crate) recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CandidateFacts {
    pub(crate) participation_id: WorkspaceParticipationId,
    pub(crate) profile_id: AgentProfileId,
    /// Latest recorded response wins.
    pub(crate) recorded_response: Option<MissionCandidateResponse>,
    /// Recording order.
    pub(crate) evidence: Vec<EvidenceFact>,
}

impl CandidateFacts {
    /// The earliest evidence row of one kind is the merit reference.
    pub(crate) fn first_evidence(&self, kind: MissionEvidenceKind) -> Option<&EvidenceFact> {
        self.evidence.iter().find(|evidence| evidence.kind == kind)
    }
}

/// Every stored fact of one plan at its head revision, read in one
/// transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlanFacts {
    pub(crate) plan: PlanRow,
    pub(crate) version: VersionRow,
    /// Ordered by obligation identity.
    pub(crate) obligations: Vec<ObligationFacts>,
    /// Ordered by participation identity.
    pub(crate) candidates: Vec<CandidateFacts>,
}

impl PlanFacts {
    pub(crate) fn is_candidate(&self, participation_id: WorkspaceParticipationId) -> bool {
        self.candidates
            .iter()
            .any(|candidate| candidate.participation_id == participation_id)
    }
}

fn optional_uuid(raw: Option<Vec<u8>>) -> Result<Option<Uuid>, OperationsError> {
    raw.map(decode_uuid).transpose()
}

type RawObligation = (Vec<u8>, Vec<u8>, Vec<u8>, i64, String);
type RawSubmission = (Vec<u8>, Vec<u8>, String, Option<Vec<u8>>, i64);
type RawVerdict = (
    Vec<u8>,
    Vec<u8>,
    i64,
    String,
    Option<Vec<u8>>,
    Vec<u8>,
    Vec<u8>,
    String,
    i64,
);
type RawEvidence = (
    Vec<u8>,
    Vec<u8>,
    String,
    String,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    i64,
);

/// Read every fact of `plan` at its head revision.
pub(crate) fn load_plan_facts(
    connection: &Connection,
    plan: PlanRow,
) -> Result<PlanFacts, OperationsError> {
    let version = load_version(connection, &plan)?;
    let revision = signed(plan.head_revision)?;
    let obligations = load_obligation_facts(connection, plan.plan_id, revision)?;
    let candidates = load_candidate_facts(connection, plan.plan_id, revision)?;
    Ok(PlanFacts {
        plan,
        version,
        obligations,
        candidates,
    })
}

/// The obligation a stored fact row belongs to; plans hold at most 64.
fn owning_obligation<'a>(
    obligations: &'a mut [ObligationFacts],
    raw: Vec<u8>,
    label: &'static str,
) -> Result<&'a mut ObligationFacts, OperationsError> {
    let obligation_id = decode_uuid(raw)?;
    obligations
        .iter_mut()
        .find(|obligation| obligation.obligation_id == obligation_id)
        .ok_or(OperationsError::Corrupt(label))
}

/// Obligations in identity order with their submissions and verdicts.
fn load_obligation_facts(
    connection: &Connection,
    plan_id: Uuid,
    revision: i64,
) -> Result<Vec<ObligationFacts>, OperationsError> {
    let mut statement = connection.prepare(SELECT_OBLIGATIONS_SQL)?;
    let raw_obligations = statement
        .query_map(params![plan_id.as_bytes(), revision], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?
        .collect::<Result<Vec<RawObligation>, _>>()?;
    drop(statement);
    let mut obligations = raw_obligations
        .into_iter()
        .map(|(id, assignee, profile, weight, criteria)| {
            Ok(ObligationFacts {
                obligation_id: decode_uuid(id)?,
                assignee_participation_id: decode_participation(assignee)?,
                assignee_profile_id: decode_profile(profile)?,
                weight: decode_count(weight, "organization mission obligation weight")?,
                acceptance_criteria: criteria,
                submissions: Vec::new(),
                verdicts: Vec::new(),
            })
        })
        .collect::<Result<Vec<_>, OperationsError>>()?;

    let mut statement = connection.prepare(SELECT_SUBMISSIONS_SQL)?;
    let raw_submissions = statement
        .query_map(params![plan_id.as_bytes(), revision], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?
        .collect::<Result<Vec<RawSubmission>, _>>()?;
    drop(statement);
    for (id, obligation, summary, dag_run, submitted_at_ms) in raw_submissions {
        owning_obligation(
            &mut obligations,
            obligation,
            "organization mission submission obligation",
        )?
        .submissions
        .push(SubmissionFact {
            submission_id: decode_uuid(id)?,
            summary,
            dag_run_id: optional_uuid(dag_run)?,
            submitted_at_ms,
        });
    }
    attach_verdicts(connection, plan_id, revision, &mut obligations)?;
    Ok(obligations)
}

fn attach_verdicts(
    connection: &Connection,
    plan_id: Uuid,
    revision: i64,
    obligations: &mut [ObligationFacts],
) -> Result<(), OperationsError> {
    let mut statement = connection.prepare(SELECT_VERDICTS_SQL)?;
    let raw_verdicts = statement
        .query_map(params![plan_id.as_bytes(), revision], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
                row.get(8)?,
            ))
        })?
        .collect::<Result<Vec<RawVerdict>, _>>()?;
    drop(statement);
    for (id, obligation, sequence, verdict, submission, verifier, profile, rationale, at) in
        raw_verdicts
    {
        owning_obligation(
            obligations,
            obligation,
            "organization mission verdict obligation",
        )?
        .verdicts
        .push(VerdictFact {
            verdict_id: decode_uuid(id)?,
            sequence: decode_count(sequence, "organization mission verdict sequence")?,
            verdict: MissionVerdict::decode(&verdict)?,
            submission_id: optional_uuid(submission)?,
            verifier_participation_id: decode_participation(verifier)?,
            verifier_profile_id: decode_profile(profile)?,
            rationale,
            recorded_at_ms: at,
        });
    }
    Ok(())
}

fn load_candidate_facts(
    connection: &Connection,
    plan_id: Uuid,
    revision: i64,
) -> Result<Vec<CandidateFacts>, OperationsError> {
    let mut statement = connection.prepare(SELECT_CANDIDATES_SQL)?;
    let raw = statement
        .query_map(params![plan_id.as_bytes(), revision], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut candidates = raw
        .into_iter()
        .map(|(participation, profile)| {
            Ok(CandidateFacts {
                participation_id: decode_participation(participation)?,
                profile_id: decode_profile(profile)?,
                recorded_response: None,
                evidence: Vec::new(),
            })
        })
        .collect::<Result<Vec<_>, OperationsError>>()?;

    let mut statement = connection.prepare(SELECT_RESPONSES_SQL)?;
    let responses = statement
        .query_map(params![plan_id.as_bytes(), revision], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    for (participation, response) in responses {
        let participation = decode_participation(participation)?;
        let candidate = candidates
            .iter_mut()
            .find(|candidate| candidate.participation_id == participation)
            .ok_or(OperationsError::Corrupt(
                "organization mission response candidate",
            ))?;
        candidate.recorded_response = Some(MissionCandidateResponse::decode(&response)?);
    }

    let mut statement = connection.prepare(SELECT_EVIDENCE_SQL)?;
    let evidence = statement
        .query_map(params![plan_id.as_bytes(), revision], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
            ))
        })?
        .collect::<Result<Vec<RawEvidence>, _>>()?;
    drop(statement);
    for (id, participation, kind, summary, submission, dag_run, at) in evidence {
        let participation = decode_participation(participation)?;
        let candidate = candidates
            .iter_mut()
            .find(|candidate| candidate.participation_id == participation)
            .ok_or(OperationsError::Corrupt(
                "organization mission evidence candidate",
            ))?;
        candidate.evidence.push(EvidenceFact {
            evidence_id: decode_uuid(id)?,
            kind: MissionEvidenceKind::decode(&kind)?,
            summary,
            submission_id: optional_uuid(submission)?,
            dag_run_id: optional_uuid(dag_run)?,
            recorded_at_ms: at,
        });
    }
    Ok(candidates)
}

fn is_joined(context: &MissionContext<'_, '_>, participation: WorkspaceParticipationId) -> bool {
    context
        .team
        .members()
        .iter()
        .map(TeamMemberRecord::participation_id)
        .any(|member| member == participation)
}

fn count(value: i64) -> Result<usize, OperationsError> {
    usize::try_from(value).map_err(|_| OperationsError::Corrupt("organization mission count"))
}

fn exists(context: &MissionContext<'_, '_>, sql: &str, id: Uuid) -> Result<bool, OperationsError> {
    Ok(context
        .tx
        .query_row(sql, params![id.as_bytes()], |row| row.get(0))?)
}

fn load_assignee(
    context: &MissionContext<'_, '_>,
    plan: &PlanRow,
    obligation_id: Uuid,
) -> Result<WorkspaceParticipationId, OrganizationError> {
    let raw: Option<Vec<u8>> = context
        .tx
        .query_row(
            SELECT_OBLIGATION_ASSIGNEE_SQL,
            params![
                plan.plan_id.as_bytes(),
                signed(plan.head_revision)?,
                obligation_id.as_bytes()
            ],
            |row| row.get(0),
        )
        .optional()?;
    let raw = raw.ok_or(rejected(Rejection::ObligationNotFound))?;
    Ok(decode_participation(raw)?)
}

fn check_dag_run(
    context: &MissionContext<'_, '_>,
    dag_run_id: Option<Uuid>,
) -> Result<(), OrganizationError> {
    let Some(dag_run_id) = dag_run_id else {
        return Ok(());
    };
    let staffed: bool = context.tx.query_row(
        EXISTS_TEAM_STAFFED_RUN_SQL,
        params![
            dag_run_id.as_bytes(),
            context.organization_id.into_uuid().as_bytes(),
            context.team_id().as_bytes()
        ],
        |row| row.get(0),
    )?;
    if staffed {
        Ok(())
    } else {
        Err(rejected(Rejection::DagRunReferenceInvalid))
    }
}

/// The fact revision a new fact records; the plan advances to it.
fn next_fact_revision(plan: &PlanRow) -> Result<u64, OperationsError> {
    plan.fact_revision
        .checked_add(1)
        .ok_or(OperationsError::Bounds(
            "organization mission fact revision",
        ))
}

fn advance_fact_revision(
    context: &MissionContext<'_, '_>,
    plan: &PlanRow,
) -> Result<(), OrganizationError> {
    let changed = context.tx.execute(
        BUMP_FACT_REVISION_SQL,
        params![plan.plan_id.as_bytes(), signed(plan.fact_revision)?],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt("organization mission fact revision").into());
    }
    Ok(())
}

pub(super) fn record_submission(
    context: &MissionContext<'_, '_>,
    submission: &RecordMissionSubmission,
) -> Result<u64, OrganizationError> {
    let (plan, _) = require_started_plan(context)?;
    let assignee = load_assignee(context, &plan, submission.obligation_id)?;
    if !is_joined(context, assignee) {
        return Err(rejected(Rejection::AssigneeNotJoined));
    }
    if exists(context, EXISTS_SUBMISSION_ID_SQL, submission.submission_id)? {
        return Err(rejected(Rejection::IdentityConflict));
    }
    check_dag_run(context, submission.dag_run_id)?;
    let submitted: i64 = context.tx.query_row(
        COUNT_SUBMISSIONS_SQL,
        params![plan.plan_id.as_bytes(), submission.obligation_id.as_bytes()],
        |row| row.get(0),
    )?;
    if count(submitted)? >= MAX_SUBMISSIONS_PER_OBLIGATION {
        return Err(rejected(Rejection::RecordLimitReached));
    }
    // A wall clock behind the start never moves a submission before it.
    let submitted_at_ms = plan
        .started_at_ms
        .map_or(context.now_ms, |started| started.max(context.now_ms));
    let fact_revision = next_fact_revision(&plan)?;
    context.tx.execute(
        INSERT_SUBMISSION_SQL,
        params![
            submission.submission_id.as_bytes(),
            context.request_id.as_bytes(),
            plan.plan_id.as_bytes(),
            signed(plan.head_revision)?,
            submission.obligation_id.as_bytes(),
            submission.summary.as_str(),
            submission.dag_run_id.as_ref().map(Uuid::as_bytes),
            submitted_at_ms,
            signed(fact_revision)?,
        ],
    )?;
    advance_fact_revision(context, &plan)?;
    Ok(fact_revision)
}

pub(super) fn record_verdict(
    context: &MissionContext<'_, '_>,
    verdict: &RecordMissionVerdict,
) -> Result<u64, OrganizationError> {
    let (plan, version) = require_started_plan(context)?;
    let assignee = load_assignee(context, &plan, verdict.obligation_id)?;
    if exists(context, EXISTS_VERDICT_ID_SQL, verdict.verdict_id)? {
        return Err(rejected(Rejection::IdentityConflict));
    }
    let (current, recorded): (i64, i64) = context.tx.query_row(
        VERDICT_SEQUENCE_SQL,
        params![plan.plan_id.as_bytes(), verdict.obligation_id.as_bytes()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let current = decode_count(current, "organization mission verdict sequence")?;
    if current != verdict.expected_verdict_sequence {
        return Err(rejected(Rejection::StaleVerdictSequence));
    }
    if count(recorded)? >= MAX_VERDICTS_PER_OBLIGATION {
        return Err(rejected(Rejection::RecordLimitReached));
    }
    let verifier = verdict.verifier_participation_id;
    if verifier == assignee {
        return Err(rejected(Rejection::VerifierIsAssignee));
    }
    let eligible: bool = context.tx.query_row(
        VERIFIER_ELIGIBLE_SQL,
        params![
            context.organization_id.into_uuid().as_bytes(),
            verifier.into_uuid().as_bytes()
        ],
        |row| row.get(0),
    )?;
    if !eligible || candidate_ids(context.tx, &plan)?.contains(&verifier) {
        return Err(rejected(Rejection::VerifierNotEligible));
    }
    let (label, submission_id) = match verdict.verdict {
        MissionVerdictInput::Accepted { submission_id } => {
            let submitted_at: Option<i64> = context
                .tx
                .query_row(
                    SELECT_CITED_SUBMISSION_SQL,
                    params![
                        submission_id.as_bytes(),
                        plan.plan_id.as_bytes(),
                        verdict.obligation_id.as_bytes()
                    ],
                    |row| row.get(0),
                )
                .optional()?;
            let submitted_at = submitted_at.ok_or(rejected(Rejection::SubmissionNotFound))?;
            if submitted_at > version.t1_cutoff {
                return Err(rejected(Rejection::LateSubmissionNotAcceptable));
            }
            (MissionVerdict::Accepted, Some(submission_id))
        }
        MissionVerdictInput::ConfirmedUnfulfilled => {
            if context.now_ms <= version.t1_cutoff {
                return Err(rejected(Rejection::VerdictBeforeCutoff));
            }
            (MissionVerdict::ConfirmedUnfulfilled, None)
        }
    };
    let sequence = current.checked_add(1).ok_or(OperationsError::Bounds(
        "organization mission verdict sequence",
    ))?;
    let fact_revision = next_fact_revision(&plan)?;
    context.tx.execute(
        INSERT_VERDICT_SQL,
        params![
            verdict.verdict_id.as_bytes(),
            context.request_id.as_bytes(),
            plan.plan_id.as_bytes(),
            signed(plan.head_revision)?,
            verdict.obligation_id.as_bytes(),
            signed(sequence)?,
            label.as_str(),
            submission_id.as_ref().map(Uuid::as_bytes),
            context.organization_id.into_uuid().as_bytes(),
            verifier.into_uuid().as_bytes(),
            verdict.rationale.as_str(),
            context.now_ms,
            signed(fact_revision)?,
        ],
    )?;
    advance_fact_revision(context, &plan)?;
    Ok(fact_revision)
}

fn require_candidate(
    context: &MissionContext<'_, '_>,
    plan: &PlanRow,
    participation_id: WorkspaceParticipationId,
) -> Result<(), OrganizationError> {
    if candidate_ids(context.tx, plan)?.contains(&participation_id) {
        Ok(())
    } else {
        Err(rejected(Rejection::NotACandidate))
    }
}

pub(super) fn record_candidate_response(
    context: &MissionContext<'_, '_>,
    participation_id: WorkspaceParticipationId,
    response: MissionCandidateResponse,
) -> Result<u64, OrganizationError> {
    let (plan, _) = require_started_plan(context)?;
    require_candidate(context, &plan, participation_id)?;
    let current: i64 = context.tx.query_row(
        RESPONSE_SEQUENCE_SQL,
        params![
            plan.plan_id.as_bytes(),
            participation_id.into_uuid().as_bytes()
        ],
        |row| row.get(0),
    )?;
    let current = decode_count(current, "organization mission response sequence")?;
    if usize::try_from(current).unwrap_or(usize::MAX) >= MAX_RESPONSES_PER_CANDIDATE {
        return Err(rejected(Rejection::RecordLimitReached));
    }
    let fact_revision = next_fact_revision(&plan)?;
    context.tx.execute(
        INSERT_RESPONSE_SQL,
        params![
            plan.plan_id.as_bytes(),
            signed(plan.head_revision)?,
            participation_id.into_uuid().as_bytes(),
            signed(current.saturating_add(1))?,
            context.request_id.as_bytes(),
            response.as_str(),
            context.now_ms,
            signed(fact_revision)?,
        ],
    )?;
    advance_fact_revision(context, &plan)?;
    Ok(fact_revision)
}

pub(super) fn record_candidate_evidence(
    context: &MissionContext<'_, '_>,
    evidence: &RecordMissionCandidateEvidence,
) -> Result<u64, OrganizationError> {
    let (plan, _) = require_started_plan(context)?;
    require_candidate(context, &plan, evidence.participation_id)?;
    if exists(context, EXISTS_EVIDENCE_ID_SQL, evidence.evidence_id)? {
        return Err(rejected(Rejection::IdentityConflict));
    }
    if let Some(submission_id) = evidence.submission_id {
        let owned: bool = context.tx.query_row(
            EXISTS_CANDIDATE_SUBMISSION_SQL,
            params![
                submission_id.as_bytes(),
                plan.plan_id.as_bytes(),
                evidence.participation_id.into_uuid().as_bytes()
            ],
            |row| row.get(0),
        )?;
        if !owned {
            return Err(rejected(Rejection::SubmissionNotFound));
        }
    }
    check_dag_run(context, evidence.dag_run_id)?;
    let recorded: i64 = context.tx.query_row(
        COUNT_EVIDENCE_SQL,
        params![
            plan.plan_id.as_bytes(),
            evidence.participation_id.into_uuid().as_bytes(),
            evidence.kind.as_str()
        ],
        |row| row.get(0),
    )?;
    if count(recorded)? >= MAX_EVIDENCE_PER_CANDIDATE_KIND {
        return Err(rejected(Rejection::RecordLimitReached));
    }
    let fact_revision = next_fact_revision(&plan)?;
    context.tx.execute(
        INSERT_EVIDENCE_SQL,
        params![
            evidence.evidence_id.as_bytes(),
            context.request_id.as_bytes(),
            plan.plan_id.as_bytes(),
            signed(plan.head_revision)?,
            evidence.participation_id.into_uuid().as_bytes(),
            evidence.kind.as_str(),
            evidence.summary.as_str(),
            evidence.submission_id.as_ref().map(Uuid::as_bytes),
            evidence.dag_run_id.as_ref().map(Uuid::as_bytes),
            context.now_ms,
            signed(fact_revision)?,
        ],
    )?;
    advance_fact_revision(context, &plan)?;
    Ok(fact_revision)
}

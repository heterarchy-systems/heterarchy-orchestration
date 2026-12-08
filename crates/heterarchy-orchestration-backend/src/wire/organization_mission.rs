//! Organization Mission HTTP wire shapes (organization slice 2).
//!
//! Every response key is always serialized: nullable values as explicit
//! `null`, empty lists as `[]`. Organization-owned enums are UPPERCASE
//! labels, weights are integers. Request bodies reject unknown fields;
//! identities are canonical lowercase UUID strings.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::organization::OrganizationTeamLeadershipWire;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionCreateRequest {
    pub request_id: String,
    pub mission_id: String,
    pub purpose: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionCloseRequest {
    pub request_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionObligationRequest {
    pub obligation_id: String,
    pub assignee_participation_id: String,
    pub weight: u64,
    pub acceptance_criteria: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionPlanPublishRequest {
    pub request_id: String,
    pub plan_id: String,
    pub expected_plan_revision: u64,
    pub t1_submission_cutoff_ms: i64,
    pub t2_checkpoint_ms: i64,
    pub candidate_participation_ids: Vec<String>,
    pub obligations: Vec<OrganizationMissionObligationRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionPlanStartRequest {
    pub request_id: String,
    pub expected_plan_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionSubmissionRequest {
    pub request_id: String,
    pub submission_id: String,
    pub obligation_id: String,
    pub summary: String,
    pub dag_run_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionVerdictRequest {
    pub request_id: String,
    pub verdict_id: String,
    pub obligation_id: String,
    pub expected_verdict_sequence: u64,
    /// `ACCEPTED` | `CONFIRMED_UNFULFILLED`.
    pub verdict: String,
    /// Required iff `verdict` is `ACCEPTED`.
    pub submission_id: Option<String>,
    pub verifier_participation_id: String,
    pub rationale: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionCandidateResponseRequest {
    pub request_id: String,
    /// `ACCEPTED` | `DECLINED` | `UNAVAILABLE`.
    pub response: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionCandidateEvidenceRequest {
    pub request_id: String,
    pub evidence_id: String,
    /// `SUBSTANTIVE_WORK` | `QUALIFICATION`.
    pub kind: String,
    pub summary: String,
    pub submission_id: Option<String>,
    pub dag_run_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionEvaluateRequest {
    pub request_id: String,
    pub disposition_id: String,
    pub expected_fact_revision: u64,
    pub expected_leadership_revision: u64,
    /// `null` (no revalidation) differs from `[]` (explicitly none eligible).
    pub revalidated_eligible_candidate_ids: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionReplanRequest {
    pub request_id: String,
    pub disposition_id: String,
    pub expected_fact_revision: u64,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionSubmissionWire {
    pub submission_id: Uuid,
    pub summary: String,
    pub dag_run_id: Option<Uuid>,
    pub submitted_at_ms: i64,
    pub late: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionVerdictWire {
    pub verdict_id: Uuid,
    pub sequence: u64,
    pub verdict: String,
    pub submission_id: Option<Uuid>,
    pub verifier_participation_id: Uuid,
    pub verifier_profile_id: Uuid,
    pub rationale: String,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionObligationWire {
    pub obligation_id: Uuid,
    pub assignee_participation_id: Uuid,
    pub assignee_profile_id: Uuid,
    pub weight: u64,
    pub acceptance_criteria: String,
    /// Always T1.
    pub due_at_ms: i64,
    /// `PENDING` | `ACCEPTED` | `CONFIRMED_UNFULFILLED`.
    pub status: String,
    /// `0` when no verdict exists.
    pub verdict_sequence: u64,
    pub submissions: Vec<OrganizationMissionSubmissionWire>,
    pub verdicts: Vec<OrganizationMissionVerdictWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionEvidenceWire {
    pub evidence_id: Uuid,
    pub kind: String,
    pub summary: String,
    pub submission_id: Option<Uuid>,
    pub dag_run_id: Option<Uuid>,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionCandidateWire {
    pub participation_id: Uuid,
    pub profile_id: Uuid,
    pub joined: bool,
    pub recorded_response: Option<String>,
    /// `UNAVAILABLE` once the candidate is no longer JOINED.
    pub effective_response: String,
    pub evidence: Vec<OrganizationMissionEvidenceWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionPerformanceWire {
    pub accepted_weight: u64,
    pub obligation_weight: u64,
    pub pending_weight: u64,
    /// `NOT_EVALUABLE` | `PENDING` | `FINAL`.
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionMemberPerformanceWire {
    pub participation_id: Uuid,
    pub profile_id: Uuid,
    pub joined: bool,
    pub candidate: bool,
    pub performance: OrganizationMissionPerformanceWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionDispositionMemberWire {
    pub participation_id: Uuid,
    pub candidate: bool,
    pub effective_response: Option<String>,
    pub substantive_work_evidence_id: Option<Uuid>,
    pub qualification_evidence_id: Option<Uuid>,
    pub tied: bool,
    pub performance: OrganizationMissionPerformanceWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionDispositionWire {
    pub disposition_id: Uuid,
    pub sequence: u64,
    /// `PENDING_REVIEW` | `HOLD` | `DECIDED` | `REPLAN`.
    pub kind: String,
    pub fact_revision: u64,
    pub leadership_revision_before: u64,
    pub leadership_revision_after: Option<u64>,
    pub merit_outcome: Option<String>,
    pub selected_participation_id: Option<Uuid>,
    pub hold_reason: Option<String>,
    pub hold_candidate_participation_id: Option<Uuid>,
    pub leaderless_reason: Option<String>,
    pub tied_candidate_participation_ids: Vec<Uuid>,
    pub revalidated: bool,
    /// `REPLAN` only.
    pub reason: Option<String>,
    /// `[]` for `REPLAN`.
    pub members: Vec<OrganizationMissionDispositionMemberWire>,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionPlanWire {
    pub plan_id: Uuid,
    /// `DRAFT` | `STARTED` | `DECIDED` | `REPLANNED`.
    pub state: String,
    pub revision: u64,
    pub t0_commit_at_ms: i64,
    pub t1_submission_cutoff_ms: i64,
    pub t2_checkpoint_ms: i64,
    pub started_at_ms: Option<i64>,
    /// `0` until started.
    pub fact_revision: u64,
    pub candidates: Vec<OrganizationMissionCandidateWire>,
    pub obligations: Vec<OrganizationMissionObligationWire>,
    /// `[]` while `DRAFT`.
    pub ledger: Vec<OrganizationMissionMemberPerformanceWire>,
    /// Sequence order.
    pub dispositions: Vec<OrganizationMissionDispositionWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionWire {
    pub mission_id: Uuid,
    pub organization_id: Uuid,
    pub team_id: Uuid,
    pub purpose: String,
    /// `OPEN` | `CLOSED`.
    pub state: String,
    pub close_reason: Option<String>,
    pub revision: u64,
    pub created_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub plan: Option<OrganizationMissionPlanWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionSummaryWire {
    pub mission_id: Uuid,
    pub purpose: String,
    pub state: String,
    pub close_reason: Option<String>,
    pub created_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub plan_state: Option<String>,
    pub latest_disposition_kind: Option<String>,
    pub merit_outcome: Option<String>,
}

/// Every Mission POST answers with this body.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionResponse {
    pub mission: OrganizationMissionWire,
    /// The slice 1 Team leadership, read in the same transaction.
    pub leadership: OrganizationTeamLeadershipWire,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMissionReadResponse {
    pub mission: OrganizationMissionWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamMissionsResponse {
    pub team_id: Uuid,
    pub leadership: OrganizationTeamLeadershipWire,
    /// Newest first, at most 32.
    pub missions: Vec<OrganizationMissionSummaryWire>,
}

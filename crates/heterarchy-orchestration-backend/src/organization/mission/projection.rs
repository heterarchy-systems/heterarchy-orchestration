//! Organization Mission read models to wire shapes. Pure mapping: every
//! value comes from the one Operations read of the request.

use heterarchy_orchestration_operations::organization::mission::{
    MissionCandidateView, MissionDispositionMember, MissionDispositionView, MissionEvidenceView,
    MissionMemberPerformance, MissionObligationView, MissionPerformance, MissionPlanView,
    MissionSubmissionView, MissionVerdictView, OrganizationMissionReceipt,
    OrganizationMissionSummary, OrganizationMissionView, OrganizationTeamMissions,
};

use heterarchy_orchestration_operations::WorkspaceParticipationId;

use super::super::projection::leadership_wire;
use crate::wire::organization_mission::{
    OrganizationMissionCandidateWire, OrganizationMissionDispositionMemberWire,
    OrganizationMissionDispositionWire, OrganizationMissionEvidenceWire,
    OrganizationMissionMemberPerformanceWire, OrganizationMissionObligationWire,
    OrganizationMissionPerformanceWire, OrganizationMissionPlanWire, OrganizationMissionResponse,
    OrganizationMissionSubmissionWire, OrganizationMissionSummaryWire,
    OrganizationMissionVerdictWire, OrganizationMissionWire, OrganizationTeamMissionsResponse,
};

fn label(value: &'static str) -> String {
    value.to_owned()
}

fn performance_wire(performance: MissionPerformance) -> OrganizationMissionPerformanceWire {
    OrganizationMissionPerformanceWire {
        accepted_weight: performance.accepted_weight,
        obligation_weight: performance.obligation_weight,
        pending_weight: performance.pending_weight,
        state: label(performance.state.as_str()),
    }
}

fn submission_wire(submission: &MissionSubmissionView) -> OrganizationMissionSubmissionWire {
    OrganizationMissionSubmissionWire {
        submission_id: submission.submission_id,
        summary: submission.summary.clone(),
        dag_run_id: submission.dag_run_id,
        submitted_at_ms: submission.submitted_at_ms,
        late: submission.late,
    }
}

fn verdict_wire(verdict: &MissionVerdictView) -> OrganizationMissionVerdictWire {
    OrganizationMissionVerdictWire {
        verdict_id: verdict.verdict_id,
        sequence: verdict.sequence,
        verdict: label(verdict.verdict.as_str()),
        submission_id: verdict.submission_id,
        verifier_participation_id: verdict.verifier_participation_id.into_uuid(),
        verifier_profile_id: verdict.verifier_profile_id.into_uuid(),
        rationale: verdict.rationale.clone(),
        recorded_at_ms: verdict.recorded_at_ms,
    }
}

fn obligation_wire(obligation: &MissionObligationView) -> OrganizationMissionObligationWire {
    OrganizationMissionObligationWire {
        obligation_id: obligation.obligation_id,
        assignee_participation_id: obligation.assignee_participation_id.into_uuid(),
        assignee_profile_id: obligation.assignee_profile_id.into_uuid(),
        weight: obligation.weight,
        acceptance_criteria: obligation.acceptance_criteria.clone(),
        due_at_ms: obligation.due_at_ms,
        status: label(obligation.status.as_str()),
        verdict_sequence: obligation.verdict_sequence,
        submissions: obligation.submissions.iter().map(submission_wire).collect(),
        verdicts: obligation.verdicts.iter().map(verdict_wire).collect(),
    }
}

fn evidence_wire(evidence: &MissionEvidenceView) -> OrganizationMissionEvidenceWire {
    OrganizationMissionEvidenceWire {
        evidence_id: evidence.evidence_id,
        kind: label(evidence.kind.as_str()),
        summary: evidence.summary.clone(),
        submission_id: evidence.submission_id,
        dag_run_id: evidence.dag_run_id,
        recorded_at_ms: evidence.recorded_at_ms,
    }
}

fn candidate_wire(candidate: &MissionCandidateView) -> OrganizationMissionCandidateWire {
    OrganizationMissionCandidateWire {
        participation_id: candidate.participation_id.into_uuid(),
        profile_id: candidate.profile_id.into_uuid(),
        joined: candidate.joined,
        recorded_response: candidate
            .recorded_response
            .map(|response| label(response.as_str())),
        effective_response: label(candidate.effective_response.as_str()),
        evidence: candidate.evidence.iter().map(evidence_wire).collect(),
    }
}

fn member_performance_wire(
    member: &MissionMemberPerformance,
) -> OrganizationMissionMemberPerformanceWire {
    OrganizationMissionMemberPerformanceWire {
        participation_id: member.participation_id.into_uuid(),
        profile_id: member.profile_id.into_uuid(),
        joined: member.joined,
        candidate: member.candidate,
        performance: performance_wire(member.performance),
    }
}

fn disposition_member_wire(
    member: &MissionDispositionMember,
) -> OrganizationMissionDispositionMemberWire {
    OrganizationMissionDispositionMemberWire {
        participation_id: member.participation_id.into_uuid(),
        candidate: member.candidate,
        effective_response: member
            .effective_response
            .map(|response| label(response.as_str())),
        substantive_work_evidence_id: member.substantive_work_evidence_id,
        qualification_evidence_id: member.qualification_evidence_id,
        tied: member.tied,
        performance: performance_wire(member.performance),
    }
}

fn disposition_wire(disposition: &MissionDispositionView) -> OrganizationMissionDispositionWire {
    OrganizationMissionDispositionWire {
        disposition_id: disposition.disposition_id,
        sequence: disposition.sequence,
        kind: label(disposition.kind.as_str()),
        fact_revision: disposition.fact_revision,
        leadership_revision_before: disposition.leadership_revision_before,
        leadership_revision_after: disposition.leadership_revision_after,
        merit_outcome: disposition
            .merit_outcome
            .map(|outcome| label(outcome.as_str())),
        selected_participation_id: disposition
            .selected_participation_id
            .map(WorkspaceParticipationId::into_uuid),
        hold_reason: disposition.hold_reason.map(|reason| label(reason.as_str())),
        hold_candidate_participation_id: disposition
            .hold_candidate_participation_id
            .map(WorkspaceParticipationId::into_uuid),
        leaderless_reason: disposition
            .leaderless_reason
            .map(|reason| label(reason.as_str())),
        tied_candidate_participation_ids: disposition
            .tied_candidate_participation_ids
            .iter()
            .copied()
            .map(WorkspaceParticipationId::into_uuid)
            .collect(),
        revalidated: disposition.revalidated,
        reason: disposition.reason.clone(),
        members: disposition
            .members
            .iter()
            .map(disposition_member_wire)
            .collect(),
        recorded_at_ms: disposition.recorded_at_ms,
    }
}

fn plan_wire(plan: &MissionPlanView) -> OrganizationMissionPlanWire {
    OrganizationMissionPlanWire {
        plan_id: plan.plan_id,
        state: label(plan.state.as_str()),
        revision: plan.revision,
        t0_commit_at_ms: plan.t0_commit_at_ms,
        t1_submission_cutoff_ms: plan.t1_submission_cutoff_ms,
        t2_checkpoint_ms: plan.t2_checkpoint_ms,
        started_at_ms: plan.started_at_ms,
        fact_revision: plan.fact_revision,
        candidates: plan.candidates.iter().map(candidate_wire).collect(),
        obligations: plan.obligations.iter().map(obligation_wire).collect(),
        ledger: plan.ledger.iter().map(member_performance_wire).collect(),
        dispositions: plan.dispositions.iter().map(disposition_wire).collect(),
    }
}

pub(super) fn mission_wire(mission: &OrganizationMissionView) -> OrganizationMissionWire {
    OrganizationMissionWire {
        mission_id: mission.mission_id,
        organization_id: mission.organization_id.into_uuid(),
        team_id: mission.team_id,
        purpose: mission.purpose.clone(),
        state: label(mission.state.as_str()),
        close_reason: mission.close_reason.map(|reason| label(reason.as_str())),
        revision: mission.revision,
        created_at_ms: mission.created_at_ms,
        closed_at_ms: mission.closed_at_ms,
        plan: mission.plan.as_ref().map(plan_wire),
    }
}

pub(super) fn mission_response(
    receipt: &OrganizationMissionReceipt,
) -> OrganizationMissionResponse {
    OrganizationMissionResponse {
        mission: mission_wire(&receipt.mission),
        leadership: leadership_wire(&receipt.leadership),
        replayed: receipt.replayed,
    }
}

fn summary_wire(summary: &OrganizationMissionSummary) -> OrganizationMissionSummaryWire {
    OrganizationMissionSummaryWire {
        mission_id: summary.mission_id,
        purpose: summary.purpose.clone(),
        state: label(summary.state.as_str()),
        close_reason: summary.close_reason.map(|reason| label(reason.as_str())),
        created_at_ms: summary.created_at_ms,
        closed_at_ms: summary.closed_at_ms,
        plan_state: summary.plan_state.map(|state| label(state.as_str())),
        latest_disposition_kind: summary
            .latest_disposition_kind
            .map(|kind| label(kind.as_str())),
        merit_outcome: summary.merit_outcome.map(|outcome| label(outcome.as_str())),
    }
}

pub(super) fn team_missions_response(
    missions: &OrganizationTeamMissions,
) -> OrganizationTeamMissionsResponse {
    OrganizationTeamMissionsResponse {
        team_id: missions.team_id,
        leadership: leadership_wire(&missions.leadership),
        missions: missions.missions.iter().map(summary_wire).collect(),
    }
}

//! Organization governance read models to wire shapes. Pure mapping: every
//! value comes from the one Operations read of the request.

use heterarchy_orchestration_operations::organization::governance::{
    MotionBallotView, MotionRosterEntry, OrganizationGovernanceReceipt, OrganizationMotionSummary,
    OrganizationMotionView, OrganizationTeamGovernance,
};

use super::super::projection::leadership_wire;
use crate::wire::organization_governance::{
    OrganizationGovernanceResponse, OrganizationMotionBallotWire,
    OrganizationMotionRosterEntryWire, OrganizationMotionSummaryWire, OrganizationMotionTallyWire,
    OrganizationMotionWire, OrganizationTeamGovernanceResponse, OrganizationTeamGovernanceWire,
};

fn label(value: &'static str) -> String {
    value.to_owned()
}

fn roster_wire(entry: &MotionRosterEntry) -> OrganizationMotionRosterEntryWire {
    OrganizationMotionRosterEntryWire {
        participation_id: entry.participation_id.into_uuid(),
        profile_id: entry.profile_id.into_uuid(),
        joined_at_ms: entry.joined_at_ms,
        joined: entry.joined,
        position: label(entry.position.as_str()),
        eligibility: label(entry.eligibility.as_str()),
        performance_disposition_id: entry.performance.map(|source| source.disposition_id),
        accepted_weight: entry.performance.map(|source| source.accepted_weight),
        obligation_weight: entry.performance.map(|source| source.obligation_weight),
    }
}

fn ballot_wire(ballot: &MotionBallotView) -> OrganizationMotionBallotWire {
    OrganizationMotionBallotWire {
        voter_participation_id: ballot.voter_participation_id.into_uuid(),
        voter_profile_id: ballot.voter_profile_id.into_uuid(),
        sequence: ballot.sequence,
        choice: label(ballot.choice.as_str()),
        recorded_at_ms: ballot.recorded_at_ms,
    }
}

pub(super) fn motion_wire(motion: &OrganizationMotionView) -> OrganizationMotionWire {
    OrganizationMotionWire {
        motion_id: motion.motion_id,
        organization_id: motion.organization_id.into_uuid(),
        team_id: motion.team_id,
        kind: label(motion.kind.as_str()),
        state: label(motion.state.as_str()),
        revision: motion.revision,
        leadership_revision_at_open: motion.leadership_revision_at_open,
        leadership_revision_after: motion.leadership_revision_after,
        incumbent_participation_id: motion
            .incumbent
            .map(|incumbent| incumbent.participation_id.into_uuid()),
        incumbent_profile_id: motion
            .incumbent
            .map(|incumbent| incumbent.profile_id.into_uuid()),
        nominee_participation_id: motion
            .nominee
            .map(|nominee| nominee.participation_id.into_uuid()),
        nominee_profile_id: motion.nominee.map(|nominee| nominee.profile_id.into_uuid()),
        registered_member_count: motion.registered_member_count,
        incumbent_included: motion.incumbent_included,
        electorate_count: motion.electorate_count,
        required_quorum: motion.required_quorum,
        minimum_yes_votes: motion.minimum_yes_votes,
        opened_at_ms: motion.opened_at_ms,
        deadline_at_ms: motion.deadline_at_ms,
        closed_at_ms: motion.closed_at_ms,
        outcome: motion.outcome.map(|outcome| label(outcome.as_str())),
        void_reason: motion.void_reason.map(|reason| label(reason.as_str())),
        lockout_until_ms: motion.lockout_until_ms,
        tally: motion.tally.map(|tally| OrganizationMotionTallyWire {
            yes_count: tally.yes_count,
            no_count: tally.no_count,
            abstain_count: tally.abstain_count,
            absent_count: tally.absent_count,
        }),
        roster: motion.roster.iter().map(roster_wire).collect(),
        ballots: motion.ballots.iter().map(ballot_wire).collect(),
    }
}

fn summary_wire(summary: &OrganizationMotionSummary) -> OrganizationMotionSummaryWire {
    OrganizationMotionSummaryWire {
        motion_id: summary.motion_id,
        kind: label(summary.kind.as_str()),
        state: label(summary.state.as_str()),
        outcome: summary.outcome.map(|outcome| label(outcome.as_str())),
        void_reason: summary.void_reason.map(|reason| label(reason.as_str())),
        opened_at_ms: summary.opened_at_ms,
        deadline_at_ms: summary.deadline_at_ms,
        closed_at_ms: summary.closed_at_ms,
        lockout_until_ms: summary.lockout_until_ms,
    }
}

pub(super) fn governance_response(
    receipt: &OrganizationGovernanceReceipt,
) -> OrganizationGovernanceResponse {
    OrganizationGovernanceResponse {
        motion: motion_wire(&receipt.motion),
        leadership: leadership_wire(&receipt.leadership),
        replayed: receipt.replayed,
    }
}

pub(super) fn team_governance_response(
    governance: &OrganizationTeamGovernance,
) -> OrganizationTeamGovernanceResponse {
    OrganizationTeamGovernanceResponse {
        team_id: governance.team_id,
        leadership: leadership_wire(&governance.leadership),
        governance: OrganizationTeamGovernanceWire {
            open_motion: governance.open_motion.as_ref().map(summary_wire),
            recall_locked_until_ms: governance.recall_locked_until_ms,
        },
        motions: governance.motions.iter().map(summary_wire).collect(),
    }
}

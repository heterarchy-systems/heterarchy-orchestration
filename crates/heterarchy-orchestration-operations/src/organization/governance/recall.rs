//! Recall of a Team Leader performed by the Team's agents and opened by
//! system signals (or the owner's request): the signal scan and step, the
//! proceedings (opinion and ballot turns, the close and tally), the owner's
//! recall review, and the release of a leader whose Team fell below the
//! leader line. Every store function is one immediate transaction with the
//! clock sampled once after the lock; no transaction outlives a runner
//! call. System identities are `UUIDv5` and never enter the request log.

pub(super) mod proceedings;
pub(super) mod projection;
pub(super) mod review;
pub(super) mod schema;
pub(super) mod signals;
#[cfg(test)]
mod tests;
mod types;

use forge_domain::TimestampMillis;
use heterarchy_orchestration_policy::organization_governance::succession::team_may_have_leader;
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Transaction, params};
use crate::{OperationsCatalog, OperationsError, TeamState};

use super::super::teams::load_team_view;
use super::super::types::{OrganizationError, OrganizationId};
use super::succession::{DispatchedTurn, TurnRecorded, step};

pub(super) use proceedings::recall_phase_live;
pub use types::{
    LeaderRelease, PoorMissionResultFacts, RecallActKind, RecallBallotActView, RecallDecision,
    RecallExclusionReason, RecallExclusionView, RecallInvalidCode, RecallOpinionView, RecallOrigin,
    RecallPhase, RecallPlan, RecallProceedingsView, RecallReviewCause, RecallReviewView,
    RecallSignalCloseReason, RecallSignalKind, RecallSignalState, RecallSignalStep,
    RecallSignalView, RecallVoidCause,
};

/// Release the ACTIVE leader at `?3`'s revision as VACATED.
const RELEASE_LEADER_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision+1,basis='VACATED',basis_ref=NULL,updated_at_ms=?4 WHERE organization_id=?1 AND team_id=?2 AND state='ACTIVE' AND revision=?3",
)
.as_str();

/// Driver step 0: an ACTIVE Team led by a member with fewer JOINED members
/// than the leader line loses its leader (VACATED); in the same
/// transaction its OPEN recall is voided by the moot rule, its PENDING
/// signals are dismissed and its OPEN recall review is superseded. The
/// released leader stays a member.
fn release_undersized(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<Option<LeaderRelease>, OrganizationError> {
    let team =
        load_team_view(tx, organization_id, team_id)?.ok_or(OrganizationError::TeamNotFound)?;
    let leadership = team.leadership();
    let Some(leader) = leadership.leader() else {
        return Ok(None);
    };
    let joined = u64::try_from(team.members().len()).unwrap_or(u64::MAX);
    if team.team().state() != TeamState::Active || team_may_have_leader(joined) {
        return Ok(None);
    }
    let changed = tx.execute(
        RELEASE_LEADER_SQL,
        params![
            organization_id.into_uuid().as_bytes(),
            team_id.as_bytes(),
            signed(leadership.revision())?,
            now_ms.max(leadership.updated_at_ms()),
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt("organization team leadership release").into());
    }
    let cancelled_runs = proceedings::close_due(tx, organization_id, team_id, now_ms)?
        .map(|decision| decision.cancelled_runs)
        .unwrap_or_default();
    let reason = RecallSignalCloseReason::LeadershipChanged;
    signals::dismiss_pending(tx, organization_id, team_id, reason, now_ms)?;
    review::supersede_open(tx, organization_id, team_id, reason, now_ms)?;
    Ok(Some(LeaderRelease {
        released: leader.participation_id,
        cancelled_runs,
    }))
}

impl OperationsCatalog {
    /// Driver step 0 for one Team: release a leader whose ACTIVE Team has
    /// fewer JOINED members than the leader line.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, corrupt rows and storage
    /// failures.
    pub fn release_undersized_team_leader(
        &mut self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<Option<LeaderRelease>, OrganizationError> {
        step(
            &mut self.connection,
            Some(organization_id),
            now,
            |tx, now_ms| release_undersized(tx, organization_id, team_id, now_ms),
        )
    }

    /// Driver scan: write the signal epoch of every Organization that has
    /// none, then record a PENDING signal for every poor mission result
    /// decided since the epoch; returns how many it recorded. Idempotent.
    ///
    /// # Errors
    /// Corrupt rows and storage failures.
    pub fn scan_recall_signals(
        &mut self,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<u64, OrganizationError> {
        step(&mut self.connection, None, now, |tx, now_ms| {
            Ok(signals::scan(tx, now_ms)?)
        })
    }

    /// Driver step: dismiss and cover the Team's PENDING signals that a
    /// rule settles, then open a recall for, wait on or escalate the
    /// oldest one due when nothing is OPEN for the Team.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, corrupt rows and storage
    /// failures.
    pub fn recall_signal_step(
        &mut self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<RecallSignalStep, OrganizationError> {
        step(
            &mut self.connection,
            Some(organization_id),
            now,
            |tx, now_ms| signals::step(tx, organization_id, team_id, now_ms),
        )
    }

    /// Driver step: close the Team's OPEN recall when moot, when a legacy
    /// motion reached its deadline, or when an agent-driven one has
    /// nothing left to wait for or reached its real deadline. The decision
    /// carries the runs of the DISPATCHED turns it cancelled.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, corrupt rows and storage
    /// failures.
    pub fn close_due_recall(
        &mut self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<Option<RecallDecision>, OrganizationError> {
        step(
            &mut self.connection,
            Some(organization_id),
            now,
            |tx, now_ms| proceedings::close_due(tx, organization_id, team_id, now_ms),
        )
    }

    /// Driver step: plan the turns the Team's OPEN recall phase needs;
    /// returns every PENDING turn of it that may be claimed now (first
    /// attempts first) and the runs the end of the opinions phase
    /// cancelled.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, corrupt rows and storage
    /// failures.
    pub fn plan_recall_turns(
        &mut self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<RecallPlan, OrganizationError> {
        step(
            &mut self.connection,
            Some(organization_id),
            now,
            |tx, now_ms| proceedings::plan(tx, organization_id, team_id, now_ms),
        )
    }

    /// Driver step: record an opinion turn's raw reply with its opinion.
    ///
    /// # Errors
    /// A turn of another kind, corrupt rows and storage failures.
    pub fn record_recall_opinion_result(
        &mut self,
        turn: DispatchedTurn,
        reply: &str,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<TurnRecorded, OrganizationError> {
        step(&mut self.connection, None, now, |tx, now_ms| {
            proceedings::record_opinion(tx, turn, reply, now_ms)
        })
    }

    /// Driver step: record a ballot turn's raw reply with its ballot act.
    ///
    /// # Errors
    /// A turn of another kind, corrupt rows and storage failures.
    pub fn record_recall_ballot_result(
        &mut self,
        turn: DispatchedTurn,
        reply: &str,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<TurnRecorded, OrganizationError> {
        step(&mut self.connection, None, now, |tx, now_ms| {
            proceedings::record_ballot(tx, turn, reply, now_ms)
        })
    }
}

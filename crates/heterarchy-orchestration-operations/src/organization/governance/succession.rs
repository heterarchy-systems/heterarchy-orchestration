//! Merit-based successor selection of a recalled or vacated Team, run by
//! the system, never by an operator command.
//!
//! The driver calls these store functions between runner calls; each is one
//! immediate transaction with one clock sample after the lock:
//! `open_due_successor_selection` opens a due selection (qualification and
//! verifier frozen at open, `UUIDv5(team, leadership revision, round)`);
//! `plan_successor_turns` plans the governance turns the current phase
//! needs; `claim_governance_turn` dispatches one with a fresh token and
//! hands out the only `DispatchedTurn`, or `skip_governance_turn` skips one
//! that cannot run; the runner runs it with no transaction open;
//! `record_successor_statement_result` or `record_successor_verdict_result`
//! consumes the handle with the raw reply, which the store checks against
//! the token, parses and records with the act, or
//! `record_governance_turn_failure` consumes it with the failure;
//! `decide_due_successor_selection` decides at the deadline or once nothing
//! is left to wait for; `sweep_lost_governance_turns` marks the turns a
//! restart lost. Statements and judgments are guarded by the DISPATCHED
//! turn that names their actor and subject, and count only once that turn
//! COMPLETED. The owner answers an owner decision through
//! `resolve_owner_decision`, the only operator request here.

mod acts;
mod decide;
pub(super) mod open;
mod owner;
pub(super) mod projection;
pub(super) mod schema;
mod selection;
#[cfg(test)]
mod tests;
mod turns;
mod types;
mod work;

use forge_domain::TimestampMillis;
use uuid::Uuid;

use crate::pg_db::{Connection, Transaction, TransactionBehavior};
use crate::{OperationsCatalog, OperationsError};

use super::super::authority::require_profile_authority;
use super::super::mission::require_registered;
use super::super::teams::load_team_view;
use super::super::types::{OrganizationError, OrganizationId};
use super::types::OrganizationGovernanceRejection;

pub use types::{
    ClaimOutcome, Criterion, DispatchedTurn, DisqualifiedReason, Judgment, MAX_SELECTIONS_PER_READ,
    MemberStanding, OrganizationOwnerDecisionView, OrganizationSuccessorSelectionSummary,
    OrganizationSuccessorSelectionView, OwnerDecisionKind, OwnerDecisionReceipt,
    OwnerDecisionState, OwnerResolution, PendingTurn, ResolveOwnerDecisionRequest,
    SelectionNotSelectedReason, SelectionOutcome, SelectionPhase, SelectionState,
    SelectionVoidReason, StatementInvalidReason, StatementState, StatementUnderReview,
    SuccessorJudgmentView, SuccessorSelectionMember, SuccessorStanding,
    SuccessorStatementSectionsView, SuccessorStatementView, SuccessorStep, SuccessorTurnView,
    TurnDispatch, TurnFailure, TurnRecorded, TurnState, TurnSubjectKind,
};

pub(super) use open::standing as successor_standing;

const fn rejected(rejection: OrganizationGovernanceRejection) -> OrganizationError {
    OrganizationError::Governance(rejection)
}

/// One system step: an immediate transaction, the clock sampled once after
/// the lock, committed on success.
fn step<T>(
    connection: &mut Connection,
    organization_id: Option<OrganizationId>,
    now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    body: impl FnOnce(&Transaction<'_>, i64) -> Result<T, OrganizationError>,
) -> Result<T, OrganizationError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some(organization_id) = organization_id {
        require_profile_authority(&transaction, organization_id)?;
    }
    let now_ms = now()?.get();
    let value = body(&transaction, now_ms)?;
    super::super::commit_read(transaction)?;
    Ok(value)
}

/// Open the selection due for a Team, or the owner decision when no
/// verifier is available; supersede every OPEN owner decision whose
/// condition no longer holds.
fn open_due(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<SuccessorStep, OrganizationError> {
    load_team_view(tx, organization_id, team_id)?.ok_or(OrganizationError::TeamNotFound)?;
    let unavailable = OwnerDecisionKind::VerifierUnavailable;
    Ok(match open::assess(tx, organization_id, team_id, now_ms)? {
        open::Assessment::Idle(SuccessorStanding::NotApplicable) => {
            owner::supersede(tx, organization_id, team_id, None, now_ms)?;
            SuccessorStep::Idle(SuccessorStanding::NotApplicable)
        }
        open::Assessment::Idle(SuccessorStanding::NoQualifiedMember) => {
            owner::supersede(tx, organization_id, team_id, Some(unavailable), now_ms)?;
            SuccessorStep::Idle(SuccessorStanding::NoQualifiedMember)
        }
        open::Assessment::Idle(standing) => SuccessorStep::Idle(standing),
        open::Assessment::VerifierUnavailable { kept: true } => {
            SuccessorStep::Idle(SuccessorStanding::WaitingReopen)
        }
        open::Assessment::VerifierUnavailable { kept: false } => {
            let team = work::team_facts(tx, organization_id, team_id)?
                .ok_or(OperationsError::Corrupt("organization successor team"))?;
            owner::open(
                tx,
                organization_id,
                team_id,
                unavailable,
                team.leadership_revision,
                None,
                now_ms,
            )?;
            SuccessorStep::Idle(SuccessorStanding::OwnerDecisionOpen)
        }
        open::Assessment::Due(due) => {
            owner::supersede(tx, organization_id, team_id, Some(unavailable), now_ms)?;
            SuccessorStep::Opened {
                selection_id: open::open(tx, organization_id, team_id, &due, now_ms)?,
            }
        }
    })
}

impl OperationsCatalog {
    /// Driver step: open the successor selection due for a Team.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, corrupt rows and storage
    /// failures.
    pub fn open_due_successor_selection(
        &mut self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<SuccessorStep, OrganizationError> {
        step(
            &mut self.connection,
            Some(organization_id),
            now,
            |tx, now_ms| open_due(tx, organization_id, team_id, now_ms),
        )
    }

    /// Driver step: plan the turns the OPEN selection's phase needs and
    /// return every PENDING turn of it.
    ///
    /// # Errors
    /// `OrganizationNotFound`, corrupt rows and storage failures.
    pub fn plan_successor_turns(
        &mut self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<Vec<PendingTurn>, OrganizationError> {
        step(
            &mut self.connection,
            Some(organization_id),
            now,
            |tx, now_ms| Ok(turns::plan(tx, organization_id, team_id, now_ms)?),
        )
    }

    /// Driver step: dispatch one PENDING turn before its runner call, with
    /// a fresh token. A repeated claim by the same run returns the same
    /// handle; a claim by another run of a DISPATCHED turn is refused. The
    /// runtime keeps this crate-private to the driver.
    ///
    /// # Errors
    /// An invalid dispatch, a turn dispatched to another run, corrupt rows
    /// and storage failures.
    pub fn claim_governance_turn(
        &mut self,
        turn_id: Uuid,
        dispatch: &TurnDispatch,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<ClaimOutcome, OrganizationError> {
        step(&mut self.connection, None, now, |tx, now_ms| {
            turns::claim(tx, turn_id, dispatch, now_ms)
        })
    }

    /// Driver step: skip a PENDING turn nothing can be launched for.
    ///
    /// # Errors
    /// An invalid failure code, a DISPATCHED turn, corrupt rows and storage
    /// failures.
    pub fn skip_governance_turn(
        &mut self,
        turn_id: Uuid,
        code: &str,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<TurnRecorded, OrganizationError> {
        step(&mut self.connection, None, now, |tx, now_ms| {
            turns::skip(tx, turn_id, code, now_ms)
        })
    }

    /// Driver step: record a statement turn's raw reply with its act.
    ///
    /// # Errors
    /// A turn of another kind, corrupt rows and storage failures.
    pub fn record_successor_statement_result(
        &mut self,
        turn: DispatchedTurn,
        reply: &str,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<TurnRecorded, OrganizationError> {
        step(&mut self.connection, None, now, |tx, now_ms| {
            acts::record_statement(tx, turn, reply, now_ms)
        })
    }

    /// Driver step: record a verifier turn's raw reply with its judgments.
    ///
    /// # Errors
    /// A turn of another kind, corrupt rows and storage failures.
    pub fn record_successor_verdict_result(
        &mut self,
        turn: DispatchedTurn,
        reply: &str,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<TurnRecorded, OrganizationError> {
        step(&mut self.connection, None, now, |tx, now_ms| {
            acts::record_verdict(tx, turn, reply, now_ms)
        })
    }

    /// Driver step: record a failed runner call of a dispatched turn.
    ///
    /// # Errors
    /// An invalid failure code, a skip of a dispatched turn, corrupt rows
    /// and storage failures.
    pub fn record_governance_turn_failure(
        &mut self,
        turn: DispatchedTurn,
        failure: &TurnFailure,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<TurnRecorded, OrganizationError> {
        step(&mut self.connection, None, now, |tx, now_ms| {
            acts::record_failure(tx, turn, failure, now_ms)
        })
    }

    /// Driver step: decide the Team's OPEN selection when moot or due.
    ///
    /// # Errors
    /// `OrganizationNotFound`, corrupt rows and storage failures.
    pub fn decide_due_successor_selection(
        &mut self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<Option<SelectionOutcome>, OrganizationError> {
        step(
            &mut self.connection,
            Some(organization_id),
            now,
            |tx, now_ms| Ok(decide::decide(tx, organization_id, team_id, now_ms)?),
        )
    }

    /// Boot step: every DISPATCHED governance turn is LOST; returns the
    /// `(turn, run)` pairs.
    ///
    /// # Errors
    /// Corrupt rows and storage failures.
    pub fn sweep_lost_governance_turns(
        &mut self,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<Vec<(Uuid, Uuid)>, OrganizationError> {
        step(&mut self.connection, None, now, |tx, now_ms| {
            Ok(turns::sweep_lost(tx, now_ms)?)
        })
    }

    /// Owner request: answer an OPEN owner decision whose condition still
    /// holds, with a resolution its kind allows.
    ///
    /// # Errors
    /// Closed Organization, `OwnerDecisionNotFound`, `OwnerDecisionNotOpen`
    /// (also when the decision no longer applies), `OwnerDecisionNotResolvable`
    /// (a resolution of another kind), request-id reuse and storage failures.
    pub fn resolve_owner_decision(
        &mut self,
        request: &ResolveOwnerDecisionRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<OwnerDecisionReceipt, OrganizationError> {
        owner::resolve(&mut self.connection, request, now)
    }

    /// One successor selection with its members, statements, judgments and
    /// turns.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, `SelectionNotFound`, corrupt
    /// rows and storage failures.
    pub fn organization_successor_selection(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
        selection_id: Uuid,
    ) -> Result<OrganizationSuccessorSelectionView, OrganizationError> {
        let transaction = self.connection.unchecked_transaction()?;
        require_registered(&transaction, organization_id)?;
        load_team_view(&transaction, organization_id, team_id)?
            .ok_or(OrganizationError::TeamNotFound)?;
        let selection =
            projection::selection_view(&transaction, organization_id, team_id, selection_id)?
                .ok_or(rejected(OrganizationGovernanceRejection::SelectionNotFound))?;
        super::super::commit_read(transaction)?;
        Ok(selection)
    }
}

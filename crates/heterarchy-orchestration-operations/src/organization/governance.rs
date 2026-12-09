//! Team governance: recall of an active Team Leader, and the merit-based
//! successor selection of a recalled or vacated Team (`succession`).
//!
//! A recall motion freezes its roster, eligibility, electorate, quorum and minimum
//! yes votes at open through the pure policy functions
//! (`team_voter_eligibility`, `n4_recall_incumbent_may_be_included`,
//! `tally_election`, `classify_recall_disposition`); this module never
//! re-derives their arithmetic. Ballots are immutable. A close at or after
//! the deadline tallies the frozen electorate and applies the leadership
//! transition in the same transaction as the motion row and the receipt, or
//! voids a moot motion at any time.
//!
//! Every mutation is one immediate transaction under the schema write lock.
//! The request receipt is looked up first, so an exact replay returns the
//! current state without re-running any time or state gate; the clock is
//! sampled once, after the lock.

/// Canonical and sidecar DDL of one table.
macro_rules! governance_table {
    ($canonical:ident, $sidecar:ident, $body:literal) => {
        const $canonical: &str = StaticSql::ddl(concat!("CREATE TABLE ", $body)).as_str();
        const $sidecar: &str =
            StaticSql::ddl(concat!("CREATE TABLE IF NOT EXISTS ", $body)).as_str();
    };
}

/// Canonical and sidecar DDL of one index.
macro_rules! governance_index {
    ($canonical:ident, $sidecar:ident, $kind:literal, $body:literal) => {
        const $canonical: &str = StaticSql::ddl(concat!("CREATE ", $kind, " ", $body)).as_str();
        const $sidecar: &str =
            StaticSql::ddl(concat!("CREATE ", $kind, " IF NOT EXISTS ", $body)).as_str();
    };
}

/// Append-only rows: one immutable-update and one immutable-delete trigger.
macro_rules! immutable_triggers {
    ($update:ident, $delete:ident, $table:literal) => {
        const $update: &str = StaticSql::ddl(concat!(
            "CREATE TRIGGER ",
            $table,
            "_immutable_update BEFORE UPDATE ON ",
            $table,
            " BEGIN SELECT RAISE(ABORT,'immutable ",
            $table,
            "'); END"
        ))
        .as_str();
        const $delete: &str = StaticSql::ddl(concat!(
            "CREATE TRIGGER ",
            $table,
            "_immutable_delete BEFORE DELETE ON ",
            $table,
            " BEGIN SELECT RAISE(ABORT,'immutable ",
            $table,
            "'); END"
        ))
        .as_str();
    };
}

mod ballots;
mod motions;
mod projection;
pub(super) mod schema;
mod succession;
mod tally;
#[cfg(test)]
mod tests;
mod types;

use forge_domain::TimestampMillis;
use uuid::Uuid;

use crate::pg_db::{Connection, Transaction, TransactionBehavior};
use crate::{OperationsCatalog, OperationsError, TeamState};

use super::authority::require_profile_authority;
use super::mission::{require_id, require_registered};
use super::requests::{
    OrganizationOperation, PayloadDigest, RequestLookup, lookup_request, record_request,
};
use super::teams::load_team_view;
use super::types::{OrganizationError, OrganizationId, OrganizationTeamView};

/// The successor qualification thresholds, for reads that show them.
pub use heterarchy_orchestration_policy::organization_governance::succession as successor_policy;
pub use succession::{
    ClaimOutcome, Criterion, DispatchedTurn, DisqualifiedReason, Judgment, MAX_SELECTIONS_PER_READ,
    MemberStanding, OrganizationOwnerDecisionView, OrganizationSuccessorSelectionSummary,
    OrganizationSuccessorSelectionView, OwnerDecisionKind, OwnerDecisionReceipt,
    OwnerDecisionState, OwnerResolution, PendingTurn, ResolveOwnerDecisionRequest,
    SelectionDecision, SelectionNotSelectedReason, SelectionOutcome, SelectionPhase,
    SelectionState, SelectionVoidReason, StatementInvalidReason, StatementState,
    StatementUnderReview, SuccessorJudgmentView, SuccessorPlan, SuccessorSelectionMember,
    SuccessorStanding, SuccessorStatementSectionsView, SuccessorStatementView, SuccessorStep,
    SuccessorTurnView, SuccessorWaiting, SuccessorWaitingReason, TurnDispatch, TurnFailure,
    TurnRecorded, TurnState, TurnSubjectKind, governance_prompt_digest,
};
pub use types::{
    BallotChoice, MAX_MOTIONS_PER_READ, MotionBallotView, MotionEligibility, MotionKind,
    MotionOutcome, MotionParticipant, MotionPerformanceSource, MotionPosition, MotionRosterEntry,
    MotionState, MotionTally, MotionVoidReason, OrganizationGovernanceCommand,
    OrganizationGovernanceReceipt, OrganizationGovernanceRejection, OrganizationGovernanceRequest,
    OrganizationMotionSummary, OrganizationMotionView, OrganizationTeamGovernance,
};

/// State shared by every fresh governance mutation after the receipt lookup.
struct GovernanceContext<'a, 'tx> {
    tx: &'a Transaction<'tx>,
    organization_id: OrganizationId,
    team: &'a OrganizationTeamView,
    motion_id: Uuid,
    request_id: Uuid,
    /// The one clock sample of this mutation, taken after the lock.
    now_ms: i64,
}

impl GovernanceContext<'_, '_> {
    fn team_id(&self) -> Uuid {
        self.team.team().team_id()
    }
}

const fn rejected(rejection: OrganizationGovernanceRejection) -> OrganizationError {
    OrganizationError::Governance(rejection)
}

impl OperationsCatalog {
    /// Execute or replay one local-operator governance command.
    ///
    /// `now` is sampled once after the transaction lock and only for a fresh
    /// request; an exact replay returns the current state without gates.
    ///
    /// # Errors
    /// Closed Organization and governance rejections, request-id reuse, and
    /// storage failures; an invariant breach fails closed as `Corrupt`.
    pub fn execute_organization_governance(
        &mut self,
        request: &OrganizationGovernanceRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<OrganizationGovernanceReceipt, OrganizationError> {
        execute(&mut self.connection, request, now)
    }

    /// The governance state of one Organization Team, retired Teams
    /// included. `now` decides whether a recall lockout is still in force.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, corrupt rows and storage
    /// failures.
    pub fn organization_team_governance(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: TimestampMillis,
    ) -> Result<OrganizationTeamGovernance, OrganizationError> {
        let transaction = self.connection.unchecked_transaction()?;
        require_registered(&transaction, organization_id)?;
        let team = load_team_view(&transaction, organization_id, team_id)?
            .ok_or(OrganizationError::TeamNotFound)?;
        let governance = projection::team_governance(
            &transaction,
            organization_id,
            *team.leadership(),
            team_id,
            now.get(),
        )?;
        super::commit_read(transaction)?;
        Ok(governance)
    }

    /// One motion of one Organization Team with its frozen roster and
    /// ballots.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `TeamNotFound`, `MotionNotFound`, corrupt rows
    /// and storage failures.
    pub fn organization_motion(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
        motion_id: Uuid,
    ) -> Result<OrganizationMotionView, OrganizationError> {
        let transaction = self.connection.unchecked_transaction()?;
        require_registered(&transaction, organization_id)?;
        load_team_view(&transaction, organization_id, team_id)?
            .ok_or(OrganizationError::TeamNotFound)?;
        let motion = projection::motion_view(&transaction, organization_id, team_id, motion_id)?
            .ok_or(rejected(OrganizationGovernanceRejection::MotionNotFound))?;
        super::commit_read(transaction)?;
        Ok(motion)
    }
}

const fn operation(command: &OrganizationGovernanceCommand) -> OrganizationOperation {
    match command {
        OrganizationGovernanceCommand::OpenRecall { .. } => OrganizationOperation::OpenRecall,
        OrganizationGovernanceCommand::RecordBallot { .. } => OrganizationOperation::RecordBallot,
        OrganizationGovernanceCommand::Close { .. } => OrganizationOperation::CloseMotion,
    }
}

/// Shape checks before any durable read.
fn validate(request: &OrganizationGovernanceRequest) -> Result<(), OrganizationError> {
    require_id(request.request_id, "request identity")?;
    require_id(request.team_id, "team identity")?;
    require_id(request.motion_id, "motion identity")?;
    match request.command {
        OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision,
        }
        | OrganizationGovernanceCommand::Close {
            expected_leadership_revision,
        } if expected_leadership_revision == 0 => Err(OrganizationError::InvalidInput(
            "expected leadership revision",
        )),
        _ => Ok(()),
    }
}

/// Canonical payload digest.
fn digest(request: &OrganizationGovernanceRequest) -> [u8; 32] {
    let mut digest = PayloadDigest::new(operation(&request.command), request.organization_id);
    digest.id(request.team_id).id(request.motion_id);
    match request.command {
        OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision,
        }
        | OrganizationGovernanceCommand::Close {
            expected_leadership_revision,
        } => {
            digest.number(expected_leadership_revision);
        }
        OrganizationGovernanceCommand::RecordBallot {
            voter_participation_id,
            choice,
        } => {
            digest
                .id(voter_participation_id.into_uuid())
                .text(choice.as_str());
        }
    }
    digest.finish()
}

fn execute(
    connection: &mut Connection,
    request: &OrganizationGovernanceRequest,
    now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
) -> Result<OrganizationGovernanceReceipt, OrganizationError> {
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
    // A retired Team can still close (void) its open motion: nothing wedges.
    if team.team().state() != TeamState::Active
        && !matches!(request.command, OrganizationGovernanceCommand::Close { .. })
    {
        return Err(OrganizationError::TeamNotActive);
    }
    let context = GovernanceContext {
        tx: &transaction,
        organization_id,
        team: &team,
        motion_id: request.motion_id,
        request_id: request.request_id,
        now_ms,
    };
    let result_revision = match request.command {
        OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision,
        } => motions::open_recall(&context, expected_leadership_revision)?,
        OrganizationGovernanceCommand::RecordBallot {
            voter_participation_id,
            choice,
        } => ballots::record_ballot(&context, voter_participation_id, choice)?,
        OrganizationGovernanceCommand::Close {
            expected_leadership_revision,
        } => tally::close_motion(&context, expected_leadership_revision)?,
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

/// The motion and leadership as stored now, read in the caller's
/// transaction.
fn receipt(
    transaction: &Transaction<'_>,
    request: &OrganizationGovernanceRequest,
    replayed: bool,
) -> Result<OrganizationGovernanceReceipt, OrganizationError> {
    let team = load_team_view(transaction, request.organization_id, request.team_id)?.ok_or(
        OperationsError::Corrupt("organization governance team readback"),
    )?;
    let motion = projection::motion_view(
        transaction,
        request.organization_id,
        request.team_id,
        request.motion_id,
    )?
    .ok_or(OperationsError::Corrupt("organization motion readback"))?;
    Ok(OrganizationGovernanceReceipt {
        motion,
        leadership: *team.leadership(),
        replayed,
    })
}

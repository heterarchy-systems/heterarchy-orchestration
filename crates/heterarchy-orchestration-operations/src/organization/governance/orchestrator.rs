//! Replacement of the Organization's Orchestrator. A signal (a poor result
//! of a Team it managed directly, or the loss of its verifier standing) or
//! the owner's request opens the leaders' vote, or the owner's review when
//! the seat was retained or fewer than two leaders count. A vote closed
//! REPLACE or the owner's REPLACE opens the replacement; its rounds select
//! a leader on merit, verified by a leader who does not stand, and seat it
//! in one transaction (`seating`). One Organization-level subject (vote,
//! round or owner decision) is OPEN at a time, enforced by insert guards.
//!
//! Every step is one immediate transaction under the schema write lock,
//! the clock sampled once after it.

mod decisions;
pub(super) mod projection;
pub(super) mod schema;
mod seat;
mod seating;
pub(super) mod selection;
pub(super) mod signals;
#[cfg(test)]
mod tests;
mod types;
pub(super) mod vote;

use forge_domain::TimestampMillis;
use heterarchy_orchestration_policy::organization_governance::orchestrator::{
    OrchestratorGround, OrchestratorOpening, orchestrator_opening,
};
use heterarchy_orchestration_policy::organization_governance::recall::MAX_OWNER_GROUNDS_CHARS;
use heterarchy_orchestration_policy::organization_governance::succession::bounded_text;
use uuid::Uuid;

use crate::pg_db::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use crate::{OperationsCatalog, OperationsError};

use super::super::authority::require_profile_authority;
use super::super::invariant;
use super::super::mission::{decode_uuid, require_id, require_registered};
use super::super::requests::{
    OrganizationOperation, PayloadDigest, RequestLookup, lookup_request, record_request,
};
use super::super::types::{OrganizationError, OrganizationId};
use super::rejected;
use super::succession::{SuccessorPlan, step};
use super::types::OrganizationGovernanceRejection as Rejection;
use decisions::NewDecision;
use seat::Seat;

pub use types::{
    AppointmentCandidate, Candidacy, ElectorStanding, ElectorView, EndedSeatView, FixedRole,
    MAX_ORCHESTRATOR_HISTORY, MemberEligibility, MemberResult, MistakeFact,
    OpenOrchestratorRecallRequest, OrchestratorAppointmentFacts, OrchestratorDecided,
    OrchestratorDecisionCause, OrchestratorDecisionKind, OrchestratorDecisionReceipt,
    OrchestratorDecisionSummary, OrchestratorDecisionView, OrchestratorHistory,
    OrchestratorLeaderView, OrchestratorMotionOutcome, OrchestratorMotionSummary,
    OrchestratorMotionView, OrchestratorNotSelectedReason, OrchestratorOpened,
    OrchestratorPolicyView, OrchestratorProceedingsView, OrchestratorRecallReceipt,
    OrchestratorResolution, OrchestratorReviewFacts, OrchestratorSeatView, OrchestratorSeated,
    OrchestratorSelectionMember, OrchestratorSelectionSummary, OrchestratorSelectionView,
    OrchestratorSignalCloseReason, OrchestratorSignalFacts, OrchestratorSignalKind,
    OrchestratorSignalState, OrchestratorSignalView, OrchestratorStalledFacts,
    OrchestratorStanding, OrchestratorStep, OrchestratorSubjectKind, OrchestratorVoidReason,
    OrganizationOrchestratorGovernance, PoorDirectResultFacts, ReplacementCauseKind,
    ReplacementClosedByKind, ReplacementState, ReplacementView, ResolveOrchestratorDecisionRequest,
    RetentionSource, RetentionView, SeatBasis, VerifierMistakeView, VerifierPool,
};

const LABEL: &str = "organization orchestrator";

/// Organizations the driver visits: ACTIVE ones with an Organization-level
/// vote, round or decision OPEN, a PENDING signal or a PENDING replacement
/// (an archived Organization has nothing open: the archive command refuses
/// a busy one and dismisses its PENDING signals).
const DUE_ORGANIZATIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT r.organization_id FROM ops_org_registry AS r JOIN ops_org_workspace_links AS wl ON wl.organization_id=r.organization_id WHERE r.organization_id>?1 AND r.state='ACTIVE' AND (EXISTS(SELECT 1 FROM ops_org_orchestrator_motions AS m WHERE m.organization_id=r.organization_id AND m.state='OPEN') OR EXISTS(SELECT 1 FROM ops_org_orchestrator_selections AS s WHERE s.organization_id=r.organization_id AND s.state='OPEN') OR EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions AS d WHERE d.organization_id=r.organization_id AND d.state='OPEN') OR EXISTS(SELECT 1 FROM ops_org_orchestrator_signals AS g WHERE g.organization_id=r.organization_id AND g.state='PENDING') OR EXISTS(SELECT 1 FROM ops_org_orchestrator_replacements AS x WHERE x.organization_id=r.organization_id AND x.state='PENDING')) ORDER BY r.organization_id LIMIT ?2",
)
.as_str();
const MOTION_EXISTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_org_orchestrator_motions WHERE motion_id=?1",
)
.as_str();

/// The verifier baseline of the Organization's current seat, for the
/// team selections' verifier standing.
pub(in crate::organization::governance) fn verifier_baseline(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<i64, OperationsError> {
    let seat = seat::current(connection, organization_id).map_err(|error| match error {
        OrganizationError::Operations(error) => error,
        _ => OperationsError::Corrupt(LABEL),
    })?;
    seat::baseline(connection, &seat)
}

/// The identity of the review an owner request opens.
fn request_review_id(organization_id: OrganizationId, request_id: Uuid) -> Uuid {
    Uuid::new_v5(
        &organization_id.into_uuid(),
        format!("orchestrator-review:request:{request_id}").as_bytes(),
    )
}

fn validate(request: &OpenOrchestratorRecallRequest) -> Result<(), OrganizationError> {
    require_id(request.request_id, "request identity")?;
    if request.expected_seat_revision == 0 {
        return Err(OrganizationError::InvalidInput("expected seat revision"));
    }
    if request
        .grounds
        .as_deref()
        .is_some_and(|grounds| !bounded_text(grounds, MAX_OWNER_GROUNDS_CHARS))
    {
        return Err(OrganizationError::InvalidInput("recall grounds"));
    }
    Ok(())
}

fn digest(request: &OpenOrchestratorRecallRequest) -> [u8; 32] {
    let mut digest = PayloadDigest::new(
        OrganizationOperation::OpenOrchestratorRecall,
        request.organization_id,
    );
    digest
        .number(request.expected_seat_revision)
        .text(request.grounds.as_deref().map_or("", str::trim));
    digest.finish()
}

/// What an owner request opened, from the identities it determines.
fn opened_by_request(
    connection: &Connection,
    request: &OpenOrchestratorRecallRequest,
) -> Result<OrchestratorOpened, OperationsError> {
    let motion_id = vote::motion_id(
        connection,
        request.organization_id,
        vote::Ground::Owner {
            request_id: request.request_id,
            grounds: None,
        },
    )?;
    let voted = connection
        .query_row(MOTION_EXISTS_SQL, params![motion_id.as_bytes()], |_| Ok(()))
        .optional()?
        .is_some();
    Ok(if voted {
        OrchestratorOpened {
            kind: OrchestratorSubjectKind::Motion,
            id: motion_id,
        }
    } else {
        OrchestratorOpened {
            kind: OrchestratorSubjectKind::OwnerDecision,
            id: request_review_id(request.organization_id, request.request_id),
        }
    })
}

fn governance_now(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<OrganizationOrchestratorGovernance, OrganizationError> {
    let seat = seat::current(connection, organization_id)?;
    Ok(projection::governance(connection, &seat)?)
}

/// The owner's request: the vote with two COUNTED leaders, the owner's
/// review with fewer, refused with none. It never looks at retention.
fn open_by_request(
    tx: &Transaction<'_>,
    seat: &Seat,
    request: &OpenOrchestratorRecallRequest,
    now_ms: i64,
) -> Result<OrchestratorOpened, OrganizationError> {
    if request.expected_seat_revision != seat.revision {
        return Err(rejected(Rejection::StaleSeatRevision));
    }
    if seat::pending_replacement(tx, seat.organization_id)?.is_some() {
        return Err(rejected(Rejection::ReplacementPending));
    }
    if signals::anything_open(tx, seat.organization_id)? {
        return Err(rejected(Rejection::OrchestratorGovernanceOpen));
    }
    let leaders = seat::leaders(tx, seat.organization_id)?;
    let counted = leaders.iter().filter(|leader| !leader.unresponsive).count();
    let grounds = request.grounds.as_deref().map(str::trim);
    match orchestrator_opening(OrchestratorGround::OwnerRequest, leaders.len(), counted)
        .map_err(invariant(LABEL))?
    {
        OrchestratorOpening::Vote(thresholds) => {
            let ground = vote::Ground::Owner {
                request_id: request.request_id,
                grounds,
            };
            let id = vote::open(tx, seat, ground, &leaders, thresholds, now_ms)?;
            Ok(OrchestratorOpened {
                kind: OrchestratorSubjectKind::Motion,
                id,
            })
        }
        OrchestratorOpening::Review(cause) => {
            let id = decisions::open(
                tx,
                seat.organization_id,
                &NewDecision {
                    decision_id: Some(request_review_id(seat.organization_id, request.request_id)),
                    kind: OrchestratorDecisionKind::Review,
                    cause: signals::review_cause(cause),
                    seat_revision: seat.revision,
                    replacement_id: None,
                    signal_id: None,
                    owner_grounds: grounds,
                    prior: None,
                    selection_id: None,
                    failed_rounds: None,
                },
                now_ms,
            )?;
            Ok(OrchestratorOpened {
                kind: OrchestratorSubjectKind::OwnerDecision,
                id,
            })
        }
        OrchestratorOpening::NoTeamLeader => Err(rejected(Rejection::NoTeamLeader)),
        OrchestratorOpening::Nothing => Err(OperationsError::Corrupt(LABEL).into()),
    }
}

/// One Organization-level step: close the vote due, else decide the round
/// due; else supersede a decision that no longer applies, then settle the
/// PENDING signals and act on the one due, else open the round due.
fn advance(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    now_ms: i64,
) -> Result<OrchestratorStep, OrganizationError> {
    let seat = seat::current(tx, organization_id)?;
    if let Some(closed) = vote::close_due(tx, &seat, now_ms)? {
        return Ok(OrchestratorStep {
            opened: closed.opened,
            decided: Some(closed.decided),
            seated: None,
            cancelled_runs: closed.cancelled_runs,
        });
    }
    if let Some(round) = selection::decide_due(tx, &seat, now_ms)? {
        return Ok(OrchestratorStep {
            opened: round.opened,
            decided: round.decided,
            seated: round.seated,
            cancelled_runs: round.cancelled_runs,
        });
    }
    decisions::supersede_stale(tx, &seat, now_ms)?;
    let mut opened = signals::step(tx, &seat, now_ms)?;
    if opened.is_none() {
        opened = selection::open_due(tx, &seat, now_ms)?;
    }
    Ok(OrchestratorStep {
        opened,
        ..OrchestratorStep::default()
    })
}

impl OperationsCatalog {
    /// The Organization's Orchestrator governance from one consistent read.
    ///
    /// # Errors
    /// `OrganizationNotFound`, corrupt rows and storage failures.
    pub fn organization_orchestrator_governance(
        &self,
        organization_id: OrganizationId,
    ) -> Result<OrganizationOrchestratorGovernance, OrganizationError> {
        let transaction = self.connection.unchecked_transaction()?;
        require_registered(&transaction, organization_id)?;
        let governance = governance_now(&transaction, organization_id)?;
        super::super::commit_read(transaction)?;
        Ok(governance)
    }

    /// One Orchestrator vote of the Organization.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `MotionNotFound`, corrupt rows and storage
    /// failures.
    pub fn organization_orchestrator_motion(
        &self,
        organization_id: OrganizationId,
        motion_id: Uuid,
    ) -> Result<OrchestratorMotionView, OrganizationError> {
        let transaction = self.connection.unchecked_transaction()?;
        require_registered(&transaction, organization_id)?;
        let motion = projection::motion_view(&transaction, organization_id, motion_id)?
            .ok_or(rejected(Rejection::MotionNotFound))?;
        super::super::commit_read(transaction)?;
        Ok(motion)
    }

    /// One selection round of the Organization.
    ///
    /// # Errors
    /// `OrganizationNotFound`, `SelectionNotFound`, corrupt rows and
    /// storage failures.
    pub fn organization_orchestrator_selection(
        &self,
        organization_id: OrganizationId,
        selection_id: Uuid,
    ) -> Result<OrchestratorSelectionView, OrganizationError> {
        let transaction = self.connection.unchecked_transaction()?;
        require_registered(&transaction, organization_id)?;
        let selection = projection::selection_view(&transaction, organization_id, selection_id)?
            .ok_or(rejected(Rejection::SelectionNotFound))?;
        super::super::commit_read(transaction)?;
        Ok(selection)
    }

    /// The owner's request for a vote on the Orchestrator; an exact replay
    /// returns what it opened and the governance now, without gates.
    ///
    /// # Errors
    /// Invalid input, `OrganizationNotFound`, `RequestIdReused`,
    /// `StaleSeatRevision`, `ReplacementPending`,
    /// `OrchestratorGovernanceOpen`, `NoTeamLeader`, corrupt rows and
    /// storage failures.
    pub fn open_orchestrator_recall(
        &mut self,
        request: &OpenOrchestratorRecallRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<OrchestratorRecallReceipt, OrganizationError> {
        validate(request)?;
        let operation = OrganizationOperation::OpenOrchestratorRecall;
        let digest = digest(request);
        let organization_id = request.organization_id;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_profile_authority(&transaction, organization_id)?;
        if lookup_request(
            &transaction,
            request.request_id,
            operation,
            organization_id,
            &digest,
        )? == RequestLookup::Replay
        {
            let receipt = OrchestratorRecallReceipt {
                opened: opened_by_request(&transaction, request)?,
                governance: Box::new(governance_now(&transaction, organization_id)?),
                replayed: true,
            };
            super::super::commit_read(transaction)?;
            return Ok(receipt);
        }
        let now_ms = now()?.get();
        let seat = seat::current(&transaction, organization_id)?;
        let opened = open_by_request(&transaction, &seat, request, now_ms)?;
        record_request(
            &transaction,
            request.request_id,
            operation,
            organization_id,
            &digest,
            seat.revision,
            now_ms,
        )?;
        let receipt = OrchestratorRecallReceipt {
            opened,
            governance: Box::new(governance_now(&transaction, organization_id)?),
            replayed: false,
        };
        super::super::commit_mutation(transaction, organization_id, request.request_id)?;
        Ok(receipt)
    }

    /// The owner's answer to the OPEN Orchestrator decision.
    ///
    /// # Errors
    /// Invalid input, `RequestIdReused`, `OwnerDecisionNotFound`,
    /// `OwnerDecisionNotOpen`, `OwnerDecisionNotResolvable`,
    /// `NotAListedCandidate`, `StaleOption`, corrupt rows and storage
    /// failures.
    pub fn resolve_orchestrator_decision(
        &mut self,
        request: &ResolveOrchestratorDecisionRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<OrchestratorDecisionReceipt, OrganizationError> {
        decisions::resolve(&mut self.connection, request, now)
    }

    /// Driver step for one Organization: close the vote or decide the round
    /// due, or open what a signal or the PENDING replacement asks for.
    ///
    /// # Errors
    /// `OrganizationNotFound`, corrupt rows and storage failures.
    pub fn orchestrator_step(
        &mut self,
        organization_id: OrganizationId,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<OrchestratorStep, OrganizationError> {
        step(
            &mut self.connection,
            Some(organization_id),
            now,
            |tx, now_ms| advance(tx, organization_id, now_ms),
        )
    }

    /// Driver step: plan the turns the OPEN vote's or round's phase needs;
    /// returns every PENDING turn of it that may be claimed now.
    ///
    /// # Errors
    /// `OrganizationNotFound`, corrupt rows and storage failures.
    pub fn plan_orchestrator_turns(
        &mut self,
        organization_id: OrganizationId,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> Result<SuccessorPlan, OrganizationError> {
        step(
            &mut self.connection,
            Some(organization_id),
            now,
            |tx, now_ms| {
                if let Some(plan) = vote::plan(tx, organization_id, now_ms)? {
                    return Ok(plan);
                }
                Ok(selection::plan(tx, organization_id, now_ms)?.unwrap_or_default())
            },
        )
    }

    /// One page of the Organizations the Orchestrator driver visits, in
    /// identity order after `after`, at most `limit`.
    ///
    /// # Errors
    /// Corrupt rows and storage failures.
    pub fn orchestrator_driver_organizations(
        &self,
        after: Option<OrganizationId>,
        limit: u32,
    ) -> Result<Vec<OrganizationId>, OperationsError> {
        let after = after.map_or(Uuid::nil(), OrganizationId::into_uuid);
        let mut statement = self.connection.prepare(DUE_ORGANIZATIONS_SQL)?;
        let rows = statement
            .query_map(params![after.as_bytes(), i64::from(limit)], |row| {
                row.get::<_, Vec<u8>>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|organization| {
                OrganizationId::from_uuid(decode_uuid(organization)?)
                    .map_err(|_| OperationsError::Corrupt(LABEL))
            })
            .collect()
    }
}

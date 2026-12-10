//! Durable owner decisions: opened and superseded by the system steps,
//! resolved only by the owner through an operator request, and only while
//! their condition still holds.

use forge_domain::TimestampMillis;
use uuid::Uuid;

use crate::OperationsError;
use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use super::super::super::authority::require_profile_authority;
use super::super::super::mission::require_id;
use super::super::super::requests::{
    OrganizationOperation, PayloadDigest, RequestLookup, lookup_request, record_request,
};
use super::super::super::teams::load_team_view;
use super::super::super::types::{OrganizationError, OrganizationId};
use super::super::recall::review;
use super::super::types::OrganizationGovernanceRejection as Rejection;
use super::open::standing;
use super::projection::owner_decision;
use super::rejected;
use super::types::{
    OrganizationOwnerDecisionView, OwnerDecisionKind, OwnerDecisionReceipt, OwnerDecisionState,
    ResolveOwnerDecisionRequest, SuccessorStanding,
};
use super::work::{Inputs, inputs};

const OPEN_DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT decision_id FROM ops_org_owner_decisions WHERE organization_id=?1 AND team_id=?2 AND kind=?3 AND state='OPEN'",
)
.as_str();
const ANY_OPEN_DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_org_owner_decisions WHERE organization_id=?1 AND team_id=?2 AND state='OPEN'",
)
.as_str();
const NEXT_SEQUENCE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COALESCE(MAX(sequence),0)+1 FROM ops_org_owner_decisions WHERE organization_id=?1 AND team_id=?2 AND kind=?3",
)
.as_str();
const INSERT_DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_owner_decisions(decision_id,organization_id,team_id,kind,sequence,state,leadership_revision_at_open,opening_selection_id,opened_at_ms) VALUES(?1,?2,?3,?4,?5,'OPEN',?6,?7,?8)",
)
.as_str();
const SUPERSEDE_KIND_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_owner_decisions SET state='SUPERSEDED',closed_at_ms=MAX(opened_at_ms,?4) WHERE organization_id=?1 AND team_id=?2 AND state='OPEN' AND kind=?3",
)
.as_str();
const KEPT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT opening_selection_id,inputs_member_revisions_at_close,inputs_decided_count_at_close FROM ops_org_owner_decisions WHERE organization_id=?1 AND team_id=?2 AND kind=?3 AND state='RESOLVED' AND resolution='KEEP_ORCHESTRATOR' AND leadership_revision_at_open=?4 ORDER BY sequence DESC LIMIT 1",
)
.as_str();
const REINSTATED_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT MAX(closed_at_ms) FROM ops_org_owner_decisions WHERE organization_id=?1 AND kind='VERIFIER_UNAVAILABLE' AND state='RESOLVED' AND resolution='REINSTATE_VERIFIER' AND closed_at_ms>=?2",
)
.as_str();
const RESOLVE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_owner_decisions SET state='RESOLVED',resolution=?2,resolve_request_id=?3,closed_at_ms=MAX(opened_at_ms,?4),inputs_member_revisions_at_close=?5,inputs_decided_count_at_close=?6 WHERE decision_id=?1 AND state='OPEN'",
)
.as_str();

pub(in crate::organization::governance) fn open_decision_id(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    kind: OwnerDecisionKind,
) -> Result<Option<Uuid>, OperationsError> {
    connection
        .query_row(
            OPEN_DECISION_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                kind.as_str()
            ],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional()?
        .map(super::super::super::mission::decode_uuid)
        .transpose()
}

/// The owner's `KEEP_ORCHESTRATOR` answer to a decision of `kind` at this
/// leadership revision: the round it answered and the inputs then.
pub(super) struct Kept {
    pub(super) answered: Option<Uuid>,
    pub(super) inputs: Inputs,
}

pub(super) fn kept(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    kind: OwnerDecisionKind,
    leadership_revision: u64,
) -> Result<Option<Kept>, OperationsError> {
    let row = connection
        .query_row(
            KEPT_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                kind.as_str(),
                signed(leadership_revision)?
            ],
            |row| {
                Ok((
                    row.get::<_, Option<Vec<u8>>>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?;
    row.map(|(answered, member_revisions, decided_count)| {
        Ok(Kept {
            answered: answered
                .map(super::super::super::mission::decode_uuid)
                .transpose()?,
            inputs: Inputs {
                member_revisions,
                decided_count,
            },
        })
    })
    .transpose()
}

/// When the owner last reinstated the Orchestrator as verifier anywhere in
/// the Organization since `seat_start_ms`: a reinstatement belongs to the
/// seat it was given in.
pub(in crate::organization::governance) fn reinstated_at(
    connection: &Connection,
    organization_id: OrganizationId,
    seat_start_ms: i64,
) -> Result<Option<i64>, OperationsError> {
    Ok(connection.query_row(
        REINSTATED_SQL,
        params![organization_id.into_uuid().as_bytes(), seat_start_ms],
        |row| row.get(0),
    )?)
}

/// Open one decision of `kind` unless the Team already has an OPEN
/// decision of any kind: at most one is OPEN per Team, and a caller that
/// must replace one supersedes it first. Its identity follows from the
/// Team, the kind and its sequence.
pub(in crate::organization::governance) fn open(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    kind: OwnerDecisionKind,
    leadership_revision: u64,
    opening_selection_id: Option<Uuid>,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let organization = organization_id.into_uuid();
    let any_open = tx
        .query_row(
            ANY_OPEN_DECISION_SQL,
            params![organization.as_bytes(), team_id.as_bytes()],
            |_| Ok(()),
        )
        .optional()?;
    if any_open.is_some() {
        return Ok(());
    }
    let sequence: i64 = tx.query_row(
        NEXT_SEQUENCE_SQL,
        params![organization.as_bytes(), team_id.as_bytes(), kind.as_str()],
        |row| row.get(0),
    )?;
    let decision_id = Uuid::new_v5(
        &team_id,
        format!("owner-decision:{}:{sequence}", kind.as_str()).as_bytes(),
    );
    tx.execute(
        INSERT_DECISION_SQL,
        params![
            decision_id.as_bytes(),
            organization.as_bytes(),
            team_id.as_bytes(),
            kind.as_str(),
            sequence,
            signed(leadership_revision)?,
            opening_selection_id.map(Uuid::into_bytes),
            now_ms,
        ],
    )?;
    Ok(())
}

/// Supersede the OPEN decisions of the Team of the given kinds; a step
/// only ever supersedes the kinds whose condition it owns.
pub(in crate::organization::governance) fn supersede(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    kinds: &[OwnerDecisionKind],
    now_ms: i64,
) -> Result<(), OperationsError> {
    let organization = organization_id.into_uuid();
    for kind in kinds {
        tx.execute(
            SUPERSEDE_KIND_SQL,
            params![
                organization.as_bytes(),
                team_id.as_bytes(),
                kind.as_str(),
                now_ms
            ],
        )?;
    }
    Ok(())
}

fn digest(request: &ResolveOwnerDecisionRequest) -> [u8; 32] {
    let mut digest = PayloadDigest::new(
        OrganizationOperation::ResolveOwnerDecision,
        request.organization_id,
    );
    digest
        .id(request.team_id)
        .id(request.decision_id)
        .text(request.resolution.as_str());
    digest.finish()
}

fn receipt(
    tx: &Transaction<'_>,
    request: &ResolveOwnerDecisionRequest,
    replayed: bool,
) -> Result<OwnerDecisionReceipt, OrganizationError> {
    let decision = owner_decision(
        tx,
        request.organization_id,
        request.team_id,
        request.decision_id,
    )?
    .ok_or(rejected(Rejection::OwnerDecisionNotFound))?;
    Ok(OwnerDecisionReceipt { decision, replayed })
}

/// An OPEN decision whose condition still holds, answered with a
/// resolution its kind allows. A decision that would change nothing is no
/// longer open to the owner; the next driver step supersedes it.
fn require_resolvable(
    tx: &Transaction<'_>,
    request: &ResolveOwnerDecisionRequest,
    decision: &OrganizationOwnerDecisionView,
    now_ms: i64,
) -> Result<(), OrganizationError> {
    let holds = match decision.kind {
        OwnerDecisionKind::RecallReview => {
            let team = load_team_view(tx, request.organization_id, request.team_id)?
                .ok_or(OrganizationError::TeamNotFound)?;
            review::holds(tx, &team, request.decision_id)?
        }
        OwnerDecisionKind::SuccessorSelectionStalled | OwnerDecisionKind::VerifierUnavailable => {
            standing(tx, request.organization_id, request.team_id, now_ms)?.0
                == SuccessorStanding::OwnerDecisionOpen
        }
    };
    if decision.state != OwnerDecisionState::Open || !holds {
        return Err(rejected(Rejection::OwnerDecisionNotOpen));
    }
    if !request.resolution.answers(decision.kind) {
        return Err(rejected(Rejection::OwnerDecisionNotResolvable));
    }
    Ok(())
}

/// Resolve an OPEN owner decision; an exact replay returns the current
/// state without gates.
pub(super) fn resolve(
    connection: &mut Connection,
    request: &ResolveOwnerDecisionRequest,
    now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
) -> Result<OwnerDecisionReceipt, OrganizationError> {
    require_id(request.request_id, "request identity")?;
    require_id(request.team_id, "team identity")?;
    require_id(request.decision_id, "owner decision identity")?;
    let operation = OrganizationOperation::ResolveOwnerDecision;
    let digest = digest(request);
    let organization_id = request.organization_id;
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_profile_authority(&tx, organization_id)?;
    if lookup_request(&tx, request.request_id, operation, organization_id, &digest)?
        == RequestLookup::Replay
    {
        let replay = receipt(&tx, request, true)?;
        super::super::super::commit_read(tx)?;
        return Ok(replay);
    }
    let now_ms = now()?.get();
    let decision = receipt(&tx, request, false)?.decision;
    require_resolvable(&tx, request, &decision, now_ms)?;
    let current = inputs(&tx, organization_id, request.team_id)?;
    let changed = tx.execute(
        RESOLVE_SQL,
        params![
            request.decision_id.as_bytes(),
            request.resolution.as_str(),
            request.request_id.as_bytes(),
            now_ms,
            current.member_revisions,
            current.decided_count,
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt("organization owner decision resolve").into());
    }
    if decision.kind == OwnerDecisionKind::RecallReview {
        review::apply_resolution(
            &tx,
            organization_id,
            request.team_id,
            request.decision_id,
            request.resolution,
            now_ms,
        )?;
    }
    record_request(
        &tx,
        request.request_id,
        operation,
        organization_id,
        &digest,
        1,
        now_ms,
    )?;
    let fresh = receipt(&tx, request, false)?;
    super::super::super::commit_mutation(tx, organization_id, request.request_id)?;
    Ok(fresh)
}

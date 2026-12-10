//! The owner's Orchestrator decisions: opened and superseded by the
//! Organization-level steps, resolved only by the owner while their
//! condition holds. A review is answered KEEP or REPLACE, an appointment
//! APPOINT (a listed candidate that is still a valid option) or
//! `KEEP_CURRENT`, a stall RETRY or `KEEP_CURRENT`. Nothing is ever resolved
//! by default.

use forge_domain::TimestampMillis;
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use crate::{OperationsError, WorkspaceParticipationId};

use super::super::super::authority::require_profile_authority;
use super::super::super::mission::{decode_participation, decode_profile, decode_uuid, require_id};
use super::super::super::requests::{
    OrganizationOperation, PayloadDigest, RequestLookup, lookup_request, record_request,
};
use super::super::super::types::{OrganizationError, OrganizationId};
use super::super::projection::count;
use super::super::types::{MotionParticipant, OrganizationGovernanceRejection as Rejection};
use super::seat::{self, Seat};
use super::types::{
    OrchestratorDecisionCause, OrchestratorDecisionKind, OrchestratorDecisionReceipt,
    OrchestratorResolution, OrchestratorSignalCloseReason, ReplacementCauseKind,
    ResolveOrchestratorDecisionRequest, RetentionSource, RetentionView,
};
use super::{projection, rejected, seating, selection, signals};

const LABEL: &str = "organization orchestrator decision";

const NEXT_SEQUENCE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COALESCE(MAX(sequence),0)+1 FROM ops_org_orchestrator_decisions WHERE organization_id=?1",
)
.as_str();
const INSERT_DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_decisions(decision_id,organization_id,kind,cause,sequence,state,seat_revision,replacement_id,signal_id,owner_grounds,prior_motion_id,prior_decision_id,selection_id,failed_rounds,opened_at_ms) VALUES(?1,?2,?3,?4,?5,'OPEN',?6,?7,?8,?9,?10,?11,?12,?13,?14)",
)
.as_str();
const SUPERSEDE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_decisions SET state='SUPERSEDED',closed_at_ms=MAX(opened_at_ms,?2) WHERE decision_id=?1 AND state='OPEN'",
)
.as_str();
const RESOLVE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_decisions SET state='RESOLVED',resolution=?2,resolve_request_id=?3,appointed_participation_id=?4,closed_at_ms=MAX(opened_at_ms,?5) WHERE decision_id=?1 AND state='OPEN'",
)
.as_str();
const OPEN_DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT decision_id,kind FROM ops_org_orchestrator_decisions WHERE organization_id=?1 AND state='OPEN'",
)
.as_str();
const DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT kind,state,seat_revision,replacement_id,signal_id,selection_id FROM ops_org_orchestrator_decisions WHERE organization_id=?1 AND decision_id=?2",
)
.as_str();
/// The candidates an appointment lists: the ranked members of its round.
const LISTED_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT sm.participation_id,p.agent_profile_id,sm.team_id,sm.leadership_revision_at_open FROM ops_org_orchestrator_selection_members AS sm JOIN ops_workspace_participations AS p ON p.workspace_id=sm.organization_id AND p.participation_id=sm.participation_id WHERE sm.selection_id=?1 AND sm.rank IS NOT NULL ORDER BY sm.rank,sm.participation_id",
)
.as_str();
const REGISTRY_REVISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT revision FROM ops_org_registry WHERE organization_id=?1",
)
.as_str();

/// The retention a retained-before review names.
#[derive(Debug, Clone, Copy)]
pub(super) enum Prior {
    Motion(Uuid),
    Decision(Uuid),
}

impl Prior {
    pub(super) const fn of(retention: RetentionView) -> Self {
        match retention.source {
            RetentionSource::SignalVote => Self::Motion(retention.id),
            RetentionSource::OwnerKeep | RetentionSource::OwnerKeepCurrent => {
                Self::Decision(retention.id)
            }
        }
    }
}

/// A decision to open, with exactly the facts its kind carries.
pub(super) struct NewDecision<'a> {
    /// A fixed identity (an owner request's review); otherwise it follows
    /// from the Organization's decision sequence.
    pub(super) decision_id: Option<Uuid>,
    pub(super) kind: OrchestratorDecisionKind,
    pub(super) cause: OrchestratorDecisionCause,
    pub(super) seat_revision: u64,
    pub(super) replacement_id: Option<Uuid>,
    pub(super) signal_id: Option<Uuid>,
    pub(super) owner_grounds: Option<&'a str>,
    pub(super) prior: Option<Prior>,
    pub(super) selection_id: Option<Uuid>,
    pub(super) failed_rounds: Option<u64>,
}

/// Open one decision; the insert guard keeps it the only OPEN subject.
pub(super) fn open(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    decision: &NewDecision<'_>,
    now_ms: i64,
) -> Result<Uuid, OperationsError> {
    let organization = organization_id.into_uuid();
    let sequence: i64 =
        tx.query_row(NEXT_SEQUENCE_SQL, params![organization.as_bytes()], |row| {
            row.get(0)
        })?;
    let decision_id = decision.decision_id.unwrap_or_else(|| {
        Uuid::new_v5(
            &organization,
            format!("orchestrator-decision:{sequence}").as_bytes(),
        )
    });
    let (prior_motion, prior_decision) = match decision.prior {
        Some(Prior::Motion(id)) => (Some(id), None),
        Some(Prior::Decision(id)) => (None, Some(id)),
        None => (None, None),
    };
    tx.execute(
        INSERT_DECISION_SQL,
        params![
            decision_id.as_bytes(),
            organization.as_bytes(),
            decision.kind.as_str(),
            decision.cause.as_str(),
            sequence,
            signed(decision.seat_revision)?,
            decision.replacement_id.map(Uuid::into_bytes),
            decision.signal_id.map(Uuid::into_bytes),
            decision.owner_grounds,
            prior_motion.map(Uuid::into_bytes),
            prior_decision.map(Uuid::into_bytes),
            decision.selection_id.map(Uuid::into_bytes),
            decision.failed_rounds.map(signed).transpose()?,
            now_ms,
        ],
    )?;
    Ok(decision_id)
}

pub(super) fn supersede(
    tx: &Transaction<'_>,
    decision_id: Uuid,
    now_ms: i64,
) -> Result<(), OperationsError> {
    if tx.execute(SUPERSEDE_SQL, params![decision_id.as_bytes(), now_ms])? != 1 {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(())
}

/// The OPEN decision of the Organization and its kind.
pub(super) fn open_decision(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Option<(Uuid, OrchestratorDecisionKind)>, OperationsError> {
    let row = connection
        .query_row(
            OPEN_DECISION_SQL,
            params![organization_id.into_uuid().as_bytes()],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    row.map(|(id, kind)| Ok((decode_uuid(id)?, OrchestratorDecisionKind::decode(&kind)?)))
        .transpose()
}

/// One listed candidate of an appointment.
pub(super) struct Listed {
    pub(super) actor: MotionParticipant,
    pub(super) team_id: Uuid,
    pub(super) leadership_revision: u64,
}

pub(super) fn listed(
    connection: &Connection,
    selection_id: Uuid,
) -> Result<Vec<Listed>, OperationsError> {
    let mut statement = connection.prepare(LISTED_SQL)?;
    let rows = statement
        .query_map(params![selection_id.as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                count(row, 3, LABEL),
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(participation, profile, team, revision)| {
            Ok(Listed {
                actor: MotionParticipant {
                    participation_id: decode_participation(participation)?,
                    profile_id: decode_profile(profile)?,
                },
                team_id: decode_uuid(team)?,
                leadership_revision: revision?,
            })
        })
        .collect()
}

/// Supersede the OPEN decision that no longer applies: an appointment
/// none of whose listed candidates is still a valid option (a new round
/// opens after it).
/// Returns whether one was superseded.
pub(super) fn supersede_stale(
    tx: &Transaction<'_>,
    seat: &Seat,
    now_ms: i64,
) -> Result<bool, OperationsError> {
    let Some((decision_id, kind)) = open_decision(tx, seat.organization_id)? else {
        return Ok(false);
    };
    let stale = if kind == OrchestratorDecisionKind::Appointment {
        let row =
            load(tx, seat.organization_id, decision_id)?.ok_or(OperationsError::Corrupt(LABEL))?;
        let selection_id = row.selection_id.ok_or(OperationsError::Corrupt(LABEL))?;
        let mut any = false;
        for candidate in listed(tx, selection_id)? {
            any |= seat::valid_option(
                tx,
                seat.organization_id,
                candidate.team_id,
                candidate.leadership_revision,
                candidate.actor,
            )?;
        }
        !any
    } else {
        false
    };
    if stale {
        supersede(tx, decision_id, now_ms)?;
    }
    Ok(stale)
}

/// The stored facts resolving needs.
struct DecisionRow {
    kind: OrchestratorDecisionKind,
    open: bool,
    seat_revision: u64,
    replacement_id: Option<Uuid>,
    signal_id: Option<Uuid>,
    selection_id: Option<Uuid>,
}

fn load(
    connection: &Connection,
    organization_id: OrganizationId,
    decision_id: Uuid,
) -> Result<Option<DecisionRow>, OperationsError> {
    let row = connection
        .query_row(
            DECISION_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                decision_id.as_bytes()
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    count(row, 2, LABEL),
                    row.get::<_, Option<Vec<u8>>>(3)?,
                    row.get::<_, Option<Vec<u8>>>(4)?,
                    row.get::<_, Option<Vec<u8>>>(5)?,
                ))
            },
        )
        .optional()?;
    row.map(
        |(kind, state, seat_revision, replacement, signal, selection)| {
            Ok(DecisionRow {
                kind: OrchestratorDecisionKind::decode(&kind)?,
                open: state == "OPEN",
                seat_revision: seat_revision?,
                replacement_id: replacement.map(decode_uuid).transpose()?,
                signal_id: signal.map(decode_uuid).transpose()?,
                selection_id: selection.map(decode_uuid).transpose()?,
            })
        },
    )
    .transpose()
}

fn digest(request: &ResolveOrchestratorDecisionRequest) -> [u8; 32] {
    let mut digest = PayloadDigest::new(
        OrganizationOperation::ResolveOrchestratorDecision,
        request.organization_id,
    );
    digest
        .id(request.decision_id)
        .text(request.resolution.as_str())
        .id(request
            .participation_id
            .map_or(Uuid::nil(), WorkspaceParticipationId::into_uuid));
    digest.finish()
}

fn receipt(
    connection: &Connection,
    request: &ResolveOrchestratorDecisionRequest,
    replayed: bool,
) -> Result<OrchestratorDecisionReceipt, OrganizationError> {
    let decision =
        projection::decision_view(connection, request.organization_id, request.decision_id)?
            .ok_or(rejected(Rejection::OwnerDecisionNotFound))?;
    Ok(OrchestratorDecisionReceipt { decision, replayed })
}

/// The decision is OPEN and still applies: its seat is the current one of
/// an ACTIVE Organization, and an appointment or a stall still has its
/// replacement PENDING.
fn require_open(
    tx: &Transaction<'_>,
    seat: &Seat,
    decision: &DecisionRow,
) -> Result<(), OrganizationError> {
    let pending = seat::pending_replacement(tx, seat.organization_id)?.map(|(id, _)| id);
    let holds = decision.open
        && seat.revision == decision.seat_revision
        && (decision.kind == OrchestratorDecisionKind::Review
            || (decision.replacement_id.is_some() && pending == decision.replacement_id));
    if !holds {
        return Err(rejected(Rejection::OwnerDecisionNotOpen));
    }
    Ok(())
}

/// The candidate an APPOINT names: listed by the appointment and still a
/// valid option.
fn appointee(
    tx: &Transaction<'_>,
    seat: &Seat,
    decision: &DecisionRow,
    participation_id: WorkspaceParticipationId,
) -> Result<Listed, OrganizationError> {
    let selection_id = decision
        .selection_id
        .ok_or(OperationsError::Corrupt(LABEL))?;
    let candidate = listed(tx, selection_id)?
        .into_iter()
        .find(|candidate| candidate.actor.participation_id == participation_id)
        .ok_or(rejected(Rejection::NotAListedCandidate))?;
    if !seat::valid_option(
        tx,
        seat.organization_id,
        candidate.team_id,
        candidate.leadership_revision,
        candidate.actor,
    )? {
        return Err(rejected(Rejection::StaleOption));
    }
    Ok(candidate)
}

/// What a resolution does, in the resolving transaction.
fn apply(
    tx: &Transaction<'_>,
    seat: &Seat,
    request: &ResolveOrchestratorDecisionRequest,
    decision: &DecisionRow,
    appointee: Option<Listed>,
    now_ms: i64,
) -> Result<(), OrganizationError> {
    let replacement = || {
        decision
            .replacement_id
            .ok_or(OperationsError::Corrupt(LABEL))
    };
    match request.resolution {
        OrchestratorResolution::Keep => {
            if let Some(signal_id) = decision.signal_id {
                signals::close_escalated(
                    tx,
                    signal_id,
                    OrchestratorSignalCloseReason::Kept,
                    now_ms,
                )?;
            }
        }
        OrchestratorResolution::Replace => {
            if let Some(signal_id) = decision.signal_id {
                signals::close_escalated(
                    tx,
                    signal_id,
                    OrchestratorSignalCloseReason::Replaced,
                    now_ms,
                )?;
            }
            let replacement_id = selection::open_replacement(
                tx,
                seat,
                ReplacementCauseKind::OwnerDecision,
                request.decision_id,
                now_ms,
            )?;
            selection::open_next(tx, seat, replacement_id, now_ms)?;
        }
        OrchestratorResolution::Appoint => {
            let appointee = appointee.ok_or(OperationsError::Corrupt(LABEL))?;
            seating::seat(
                tx,
                seat,
                replacement()?,
                seating::ClosedBy::Decision(request.decision_id),
                &seating::Successor {
                    actor: appointee.actor,
                    team_id: appointee.team_id,
                    leadership_revision: appointee.leadership_revision,
                },
                now_ms,
            )?;
        }
        OrchestratorResolution::KeepCurrent => {
            selection::keep_current(tx, replacement()?, request.decision_id, now_ms)?;
        }
        OrchestratorResolution::Retry => {}
    }
    Ok(())
}

/// Resolve an OPEN decision; an exact replay returns the current state
/// without gates.
pub(super) fn resolve(
    connection: &mut Connection,
    request: &ResolveOrchestratorDecisionRequest,
    now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
) -> Result<OrchestratorDecisionReceipt, OrganizationError> {
    require_id(request.request_id, "request identity")?;
    require_id(request.decision_id, "owner decision identity")?;
    let operation = OrganizationOperation::ResolveOrchestratorDecision;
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
    let decision = load(&tx, organization_id, request.decision_id)?
        .ok_or(rejected(Rejection::OwnerDecisionNotFound))?;
    let seat = seat::current(&tx, organization_id)?;
    require_open(&tx, &seat, &decision)?;
    let appoint = request.resolution == OrchestratorResolution::Appoint;
    if !decision.kind.allowed().contains(&request.resolution)
        || appoint != request.participation_id.is_some()
    {
        return Err(rejected(Rejection::OwnerDecisionNotResolvable));
    }
    let appointee = request
        .participation_id
        .map(|participation_id| appointee(&tx, &seat, &decision, participation_id))
        .transpose()?;
    let changed = tx.execute(
        RESOLVE_SQL,
        params![
            request.decision_id.as_bytes(),
            request.resolution.as_str(),
            request.request_id.as_bytes(),
            request
                .participation_id
                .map(|participation| participation.into_uuid().into_bytes()),
            now_ms,
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt(LABEL).into());
    }
    apply(&tx, &seat, request, &decision, appointee, now_ms)?;
    let revision: i64 = tx.query_row(
        REGISTRY_REVISION_SQL,
        params![organization_id.into_uuid().as_bytes()],
        |row| row.get(0),
    )?;
    record_request(
        &tx,
        request.request_id,
        operation,
        organization_id,
        &digest,
        u64::try_from(revision).map_err(|_| OperationsError::Corrupt(LABEL))?,
        now_ms,
    )?;
    let fresh = receipt(&tx, request, false)?;
    super::super::super::commit_mutation(tx, organization_id, request.request_id)?;
    Ok(fresh)
}

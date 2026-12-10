//! Seating the next Orchestrator, in the caller's one transaction, after
//! the round's SELECTED close or the owner's APPOINT. Every step is a
//! conditional write that must change exactly one row, so a precondition
//! that no longer holds fails the whole transaction closed: the
//! replacement is SEATED; the successor's Team T is LEADERLESS (`VACATED`,
//! its basis the round or the decision); the successor leaves T; T's
//! revision moves; the old seat is ended; the registry names the successor
//! at the next revision (compare-and-set on revision and seat); the former
//! Orchestrator joins T; the old seat's PENDING signals are dismissed.

use uuid::Uuid;

use crate::OperationsError;
use crate::catalog::signed;
use crate::pg_db::{OptionalExtension, Transaction, params};

use super::super::super::mission::decode_uuid;
use super::super::projection::count;
use super::super::types::MotionParticipant;
use super::seat::Seat;
use super::signals;
use super::types::{OrchestratorSignalCloseReason, SeatBasis};

const LABEL: &str = "organization orchestrator seating";

const SEAT_REPLACEMENT_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_replacements SET state='SEATED',closed_by_kind=?2,closed_by_id=?3,closed_at_ms=MAX(opened_at_ms,?4) WHERE replacement_id=?1 AND state='PENDING' AND seat_revision=?5",
)
.as_str();
const VACATE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision+1,basis='VACATED',basis_ref=?5,updated_at_ms=MAX(updated_at_ms,?6) WHERE organization_id=?1 AND team_id=?2 AND state='ACTIVE' AND revision=?3 AND leader_participation_id=?4",
)
.as_str();
const LEAVE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_team_members SET state='LEFT',revision=revision+1,left_at_ms=MAX(joined_at_ms,?4) WHERE workspace_id=?1 AND team_id=?2 AND participation_id=?3 AND state='JOINED'",
)
.as_str();
const TEAM_REVISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT revision FROM ops_teams WHERE workspace_id=?1 AND team_id=?2 AND state='ACTIVE'",
)
.as_str();
const BUMP_TEAM_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_teams SET revision=revision+1,updated_at_ms=MAX(updated_at_ms,?4) WHERE workspace_id=?1 AND team_id=?2 AND revision=?3 AND state='ACTIVE'",
)
.as_str();
/// How the ending seat began: the replacement SEATED at the revision
/// before it, or the Organization's creation.
const SEAT_BASIS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT closed_by_kind,closed_by_id FROM ops_org_orchestrator_replacements WHERE organization_id=?1 AND seat_revision=?2 AND state='SEATED'",
)
.as_str();
const END_SEAT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_seats(organization_id,seat_revision,participation_id,seated_at_ms,ended_at_ms,basis,basis_ref) VALUES(?1,?2,?3,?4,MAX(?4,?5),?6,?7)",
)
.as_str();
const SWAP_REGISTRY_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_registry SET orchestrator_participation_id=?4,revision=revision+1,updated_at_ms=MAX(updated_at_ms,?5) WHERE organization_id=?1 AND revision=?2 AND orchestrator_participation_id=?3 AND state='ACTIVE'",
)
.as_str();
const REJOIN_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_team_members SET state='JOINED',revision=revision+1,joined_at_ms=?4,left_at_ms=NULL,role=NULL WHERE workspace_id=?1 AND team_id=?2 AND participation_id=?3 AND state='LEFT'",
)
.as_str();
const JOIN_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_team_members(workspace_id,team_id,participation_id,state,revision,joined_at_ms,left_at_ms,role) VALUES(?1,?2,?3,'JOINED',1,?4,NULL,NULL)",
)
.as_str();
const MEMBER_ROW_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_team_members WHERE workspace_id=?1 AND team_id=?2 AND participation_id=?3",
)
.as_str();

/// What closed the replacement.
#[derive(Debug, Clone, Copy)]
pub(super) enum ClosedBy {
    Selection(Uuid),
    Decision(Uuid),
}

impl ClosedBy {
    const fn parts(self) -> (&'static str, Uuid) {
        match self {
            Self::Selection(id) => ("SELECTION", id),
            Self::Decision(id) => ("OWNER_DECISION", id),
        }
    }
}

/// The successor as frozen with its round.
#[derive(Debug, Clone, Copy)]
pub(super) struct Successor {
    pub(super) actor: MotionParticipant,
    pub(super) team_id: Uuid,
    pub(super) leadership_revision: u64,
}

fn one(changed: usize) -> Result<(), OperationsError> {
    if changed == 1 {
        Ok(())
    } else {
        Err(OperationsError::Corrupt(LABEL))
    }
}

/// How the ending seat began.
fn ending_basis(
    tx: &Transaction<'_>,
    seat: &Seat,
) -> Result<(SeatBasis, Option<Uuid>), OperationsError> {
    if seat.revision == 1 {
        return Ok((SeatBasis::Created, None));
    }
    let (kind, id) = tx
        .query_row(
            SEAT_BASIS_SQL,
            params![
                seat.organization_id.into_uuid().as_bytes(),
                signed(seat.revision - 1)?
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )
        .optional()?
        .ok_or(OperationsError::Corrupt(LABEL))?;
    let basis = if kind == "SELECTION" {
        SeatBasis::Selected
    } else {
        SeatBasis::OwnerAppointed
    };
    Ok((basis, Some(decode_uuid(id)?)))
}

/// Seat `successor` for the PENDING `replacement_id` of the current seat.
pub(super) fn seat(
    tx: &Transaction<'_>,
    seat: &Seat,
    replacement_id: Uuid,
    closed_by: ClosedBy,
    successor: &Successor,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let organization = seat.organization_id.into_uuid();
    let team = successor.team_id;
    let (closed_kind, closed_id) = closed_by.parts();
    one(tx.execute(
        SEAT_REPLACEMENT_SQL,
        params![
            replacement_id.as_bytes(),
            closed_kind,
            closed_id.as_bytes(),
            now_ms,
            signed(seat.revision)?,
        ],
    )?)?;
    one(tx.execute(
        VACATE_SQL,
        params![
            organization.as_bytes(),
            team.as_bytes(),
            signed(successor.leadership_revision)?,
            successor.actor.participation_id.into_uuid().as_bytes(),
            closed_id.as_bytes(),
            now_ms,
        ],
    )?)?;
    one(tx.execute(
        LEAVE_SQL,
        params![
            organization.as_bytes(),
            team.as_bytes(),
            successor.actor.participation_id.into_uuid().as_bytes(),
            now_ms,
        ],
    )?)?;
    let team_revision = tx
        .query_row(
            TEAM_REVISION_SQL,
            params![organization.as_bytes(), team.as_bytes()],
            |row| Ok(count(row, 0, LABEL)),
        )
        .optional()?
        .ok_or(OperationsError::Corrupt(LABEL))??;
    one(tx.execute(
        BUMP_TEAM_SQL,
        params![
            organization.as_bytes(),
            team.as_bytes(),
            signed(team_revision)?,
            now_ms,
        ],
    )?)?;
    let (basis, basis_ref) = ending_basis(tx, seat)?;
    let former = seat.actor.participation_id.into_uuid();
    one(tx.execute(
        END_SEAT_SQL,
        params![
            organization.as_bytes(),
            signed(seat.revision)?,
            former.as_bytes(),
            seat.seated_at_ms,
            now_ms,
            basis.as_str(),
            basis_ref.map(Uuid::into_bytes),
        ],
    )?)?;
    one(tx.execute(
        SWAP_REGISTRY_SQL,
        params![
            organization.as_bytes(),
            signed(seat.revision)?,
            former.as_bytes(),
            successor.actor.participation_id.into_uuid().as_bytes(),
            now_ms,
        ],
    )?)?;
    let has_row = tx
        .query_row(
            MEMBER_ROW_SQL,
            params![organization.as_bytes(), team.as_bytes(), former.as_bytes()],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    let sql = if has_row { REJOIN_SQL } else { JOIN_SQL };
    one(tx.execute(
        sql,
        params![
            organization.as_bytes(),
            team.as_bytes(),
            former.as_bytes(),
            now_ms
        ],
    )?)?;
    signals::dismiss_pending(
        tx,
        seat.organization_id,
        OrchestratorSignalCloseReason::SeatChanged,
        now_ms,
    )
}

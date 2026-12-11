//! Cross-organization read of every OPEN governance owner decision across
//! ACTIVE workspace-linked Organizations.

use uuid::Uuid;

use crate::OperationsError;
use crate::pg_db::{Connection, Row, params};

use super::super::mission::decode_uuid;
use super::super::registry;
use super::super::types::{OrganizationId, OrganizationRecord, OrganizationState};
use super::orchestrator::{self, OrchestratorDecisionView};
use super::recall::{self, RecallReviewView};
use super::succession::{
    self, OrganizationOwnerDecisionView, OwnerDecisionKind, OwnerDecisionState,
};
use super::types::MotionParticipant;

/// Maximum number of OPEN owner decisions returned by one catalog read.
pub const MAX_OPEN_OWNER_DECISIONS_PER_READ: usize = 256;

const LABEL: &str = "open owner decisions";

const OPEN_OWNER_DECISIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT d.organization_id AS organization_id,d.team_id AS team_id,t.name AS team_name,d.decision_id AS decision_id,d.opened_at_ms AS opened_at_ms FROM ops_org_owner_decisions AS d JOIN ops_org_registry AS r ON r.organization_id=d.organization_id JOIN ops_org_workspace_links AS l ON l.organization_id=d.organization_id JOIN ops_teams AS t ON t.workspace_id=d.organization_id AND t.team_id=d.team_id WHERE r.state='ACTIVE' AND d.state='OPEN' UNION ALL SELECT d.organization_id AS organization_id,CAST(NULL AS BLOB) AS team_id,CAST(NULL AS TEXT) AS team_name,d.decision_id AS decision_id,d.opened_at_ms AS opened_at_ms FROM ops_org_orchestrator_decisions AS d JOIN ops_org_registry AS r ON r.organization_id=d.organization_id JOIN ops_org_workspace_links AS l ON l.organization_id=d.organization_id WHERE r.state='ACTIVE' AND d.state='OPEN' ORDER BY opened_at_ms ASC,decision_id ASC LIMIT ?1",
)
.as_str();

/// Scope-specific payload of one OPEN governance owner decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenOwnerDecisionDetail {
    Team {
        team_id: Uuid,
        team_name: String,
        decision: OrganizationOwnerDecisionView,
        review: Option<Box<RecallReviewView>>,
        leader: Option<MotionParticipant>,
    },
    Orchestrator {
        decision: Box<OrchestratorDecisionView>,
    },
}

/// One OPEN owner decision of an ACTIVE workspace-linked Organization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenOwnerDecisionRead {
    pub organization: OrganizationRecord,
    pub detail: OpenOwnerDecisionDetail,
}

struct OpenDecisionKey {
    organization_id: OrganizationId,
    team_id: Option<Uuid>,
    team_name: Option<String>,
    decision_id: Uuid,
}

fn decode_key(row: &Row<'_>) -> Result<OpenDecisionKey, OperationsError> {
    Ok(OpenDecisionKey {
        organization_id: OrganizationId::from_uuid(decode_uuid(row.get(0)?)?)
            .map_err(|_| OperationsError::Corrupt(LABEL))?,
        team_id: recall::projection::optional_uuid(row.get(1)?)?,
        team_name: row.get(2)?,
        decision_id: decode_uuid(row.get(3)?)?,
    })
}

/// Every OPEN Team and Orchestrator owner decision across ACTIVE linked
/// Organizations, ordered by `opened_at_ms ASC, decision_id ASC`, failing
/// closed when more than [`MAX_OPEN_OWNER_DECISIONS_PER_READ`] exist.
pub(super) fn list(connection: &Connection) -> Result<Vec<OpenOwnerDecisionRead>, OperationsError> {
    let limit = i64::try_from(MAX_OPEN_OWNER_DECISIONS_PER_READ.saturating_add(1))
        .map_err(|_| OperationsError::Bounds(LABEL))?;
    let mut statement = connection.prepare(OPEN_OWNER_DECISIONS_SQL)?;
    let keys = statement
        .query_map(params![limit], |row| Ok(decode_key(row)))?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);

    if keys.len() > MAX_OPEN_OWNER_DECISIONS_PER_READ {
        return Err(OperationsError::Bounds(LABEL));
    }

    let mut items = Vec::with_capacity(keys.len());
    for key in keys {
        let organization = registry::load_organization(connection, key.organization_id)?
            .ok_or(OperationsError::Corrupt(LABEL))?;
        if organization.state() != OrganizationState::Active
            || organization.workspace_id().is_none()
        {
            return Err(OperationsError::Corrupt(LABEL));
        }

        let detail = match (key.team_id, key.team_name) {
            (Some(team_id), Some(team_name)) => {
                if team_name.is_empty() {
                    return Err(OperationsError::Corrupt(LABEL));
                }
                let decision = succession::projection::open_owner_decision(
                    connection,
                    key.organization_id,
                    team_id,
                )?
                .ok_or(OperationsError::Corrupt(LABEL))?;
                if decision.decision_id != key.decision_id
                    || decision.state != OwnerDecisionState::Open
                {
                    return Err(OperationsError::Corrupt(LABEL));
                }
                let (review, leader) = if decision.kind == OwnerDecisionKind::RecallReview {
                    let review = recall::projection::review(connection, decision.decision_id)?
                        .ok_or(OperationsError::Corrupt(
                            "organization recall review: OPEN RECALL_REVIEW decision without its review",
                        ))?;
                    let participant = orchestrator::projection::profile_of(
                        connection,
                        key.organization_id.into_uuid(),
                        review.leader_participation_id.into_uuid(),
                    )?;
                    (Some(Box::new(review)), Some(participant))
                } else {
                    (None, None)
                };
                OpenOwnerDecisionDetail::Team {
                    team_id,
                    team_name,
                    decision,
                    review,
                    leader,
                }
            }
            (None, None) => {
                let decision = orchestrator::projection::decision_view(
                    connection,
                    key.organization_id,
                    key.decision_id,
                )?
                .ok_or(OperationsError::Corrupt(LABEL))?;
                if decision.state != OwnerDecisionState::Open {
                    return Err(OperationsError::Corrupt(LABEL));
                }
                OpenOwnerDecisionDetail::Orchestrator {
                    decision: Box::new(decision),
                }
            }
            (Some(_), None) | (None, Some(_)) => {
                return Err(OperationsError::Corrupt(LABEL));
            }
        };

        items.push(OpenOwnerDecisionRead {
            organization,
            detail,
        });
    }

    Ok(items)
}

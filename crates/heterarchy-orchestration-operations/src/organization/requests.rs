//! Exact-replay idempotency for Organization commands.
//!
//! Every command carries a request id and a canonical payload digest. The
//! same id with the same operation, Organization and digest replays; any
//! other reuse of the id is rejected.
//!
//! A replay returns the CURRENT projection of the Organization or Team, not a
//! stored copy of the original response: later mutations are visible in it.
//! Team member lists are digested in request order, so the same members in a
//! different order are a different payload and reuse the id.

use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::pg_db::{Connection, OptionalExtension, params};
use crate::{OperationsError, wire};

use super::types::{OrganizationError, OrganizationId, OrganizationTeamMemberInput};

const REQUEST_DIGEST_DOMAIN: &[u8] = b"heterarchy.orchestration.organization-request.v1\0";

const SELECT_REQUEST_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT organization_id,operation,payload_digest FROM ops_org_requests WHERE request_id=?1",
)
.as_str();
const INSERT_REQUEST_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_requests(request_id,organization_id,operation,payload_digest,actor_kind,acting_profile_id,result_revision,recorded_at_ms) VALUES(?1,?2,?3,?4,'OPERATOR',NULL,?5,?6)",
)
.as_str();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OrganizationOperation {
    CreateOrganization,
    ArchiveOrganization,
    CreateTeam,
    AddTeamMember,
    RemoveTeamMember,
    RetireTeam,
    CreateMission,
    CloseMission,
    PublishPlan,
    StartPlan,
    RecordSubmission,
    RecordVerdict,
    RecordCandidateResponse,
    RecordCandidateEvidence,
    EvaluateDisposition,
    Replan,
    OpenRecall,
    /// Legacy receipt of the removed successor election: decodable so a
    /// reused request id answers `RequestIdReused`, never recorded again.
    OpenSuccessorElection,
    /// Legacy receipts of the removed operator ballot and close commands:
    /// decodable, never recorded again.
    RecordBallot,
    CloseMotion,
    ResolveOwnerDecision,
    OpenOrchestratorRecall,
    ResolveOrchestratorDecision,
}

impl OrganizationOperation {
    const fn as_str(self) -> &'static str {
        match self {
            Self::CreateOrganization => "CREATE_ORGANIZATION",
            Self::ArchiveOrganization => "ARCHIVE_ORGANIZATION",
            Self::CreateTeam => "CREATE_TEAM",
            Self::AddTeamMember => "ADD_TEAM_MEMBER",
            Self::RemoveTeamMember => "REMOVE_TEAM_MEMBER",
            Self::RetireTeam => "RETIRE_TEAM",
            Self::CreateMission => "CREATE_MISSION",
            Self::CloseMission => "CLOSE_MISSION",
            Self::PublishPlan => "PUBLISH_PLAN",
            Self::StartPlan => "START_PLAN",
            Self::RecordSubmission => "RECORD_SUBMISSION",
            Self::RecordVerdict => "RECORD_VERDICT",
            Self::RecordCandidateResponse => "RECORD_CANDIDATE_RESPONSE",
            Self::RecordCandidateEvidence => "RECORD_CANDIDATE_EVIDENCE",
            Self::EvaluateDisposition => "EVALUATE_DISPOSITION",
            Self::Replan => "REPLAN",
            Self::OpenRecall => "OPEN_RECALL",
            Self::OpenSuccessorElection => "OPEN_SUCCESSOR_ELECTION",
            Self::RecordBallot => "RECORD_BALLOT",
            Self::CloseMotion => "CLOSE_MOTION",
            Self::ResolveOwnerDecision => "RESOLVE_OWNER_DECISION",
            Self::OpenOrchestratorRecall => "OPEN_ORCHESTRATOR_RECALL",
            Self::ResolveOrchestratorDecision => "RESOLVE_ORCHESTRATOR_DECISION",
        }
    }

    /// The receipt table stores an open, format-checked operation label so
    /// later slices can add operations without a schema migration; the closed
    /// set lives here.
    fn decode(value: &str) -> Result<Self, OperationsError> {
        match value {
            "CREATE_ORGANIZATION" => Ok(Self::CreateOrganization),
            "ARCHIVE_ORGANIZATION" => Ok(Self::ArchiveOrganization),
            "CREATE_TEAM" => Ok(Self::CreateTeam),
            "ADD_TEAM_MEMBER" => Ok(Self::AddTeamMember),
            "REMOVE_TEAM_MEMBER" => Ok(Self::RemoveTeamMember),
            "RETIRE_TEAM" => Ok(Self::RetireTeam),
            "CREATE_MISSION" => Ok(Self::CreateMission),
            "CLOSE_MISSION" => Ok(Self::CloseMission),
            "PUBLISH_PLAN" => Ok(Self::PublishPlan),
            "START_PLAN" => Ok(Self::StartPlan),
            "RECORD_SUBMISSION" => Ok(Self::RecordSubmission),
            "RECORD_VERDICT" => Ok(Self::RecordVerdict),
            "RECORD_CANDIDATE_RESPONSE" => Ok(Self::RecordCandidateResponse),
            "RECORD_CANDIDATE_EVIDENCE" => Ok(Self::RecordCandidateEvidence),
            "EVALUATE_DISPOSITION" => Ok(Self::EvaluateDisposition),
            "REPLAN" => Ok(Self::Replan),
            "OPEN_RECALL" => Ok(Self::OpenRecall),
            "OPEN_SUCCESSOR_ELECTION" => Ok(Self::OpenSuccessorElection),
            "RECORD_BALLOT" => Ok(Self::RecordBallot),
            "CLOSE_MOTION" => Ok(Self::CloseMotion),
            "RESOLVE_OWNER_DECISION" => Ok(Self::ResolveOwnerDecision),
            "OPEN_ORCHESTRATOR_RECALL" => Ok(Self::OpenOrchestratorRecall),
            "RESOLVE_ORCHESTRATOR_DECISION" => Ok(Self::ResolveOrchestratorDecision),
            _ => Err(OperationsError::Corrupt("organization request operation")),
        }
    }
}

/// Canonical, length-prefixed payload digest builder.
pub(super) struct PayloadDigest(Sha256);

impl PayloadDigest {
    pub(super) fn new(operation: OrganizationOperation, organization_id: OrganizationId) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(REQUEST_DIGEST_DOMAIN);
        let mut digest = Self(hasher);
        digest.text(operation.as_str());
        digest.id(organization_id.into_uuid());
        digest
    }

    pub(super) fn id(&mut self, value: Uuid) -> &mut Self {
        self.0.update(value.as_bytes());
        self
    }

    pub(super) fn number(&mut self, value: u64) -> &mut Self {
        self.0.update(value.to_le_bytes());
        self
    }

    pub(super) fn signed(&mut self, value: i64) -> &mut Self {
        self.0.update(value.to_le_bytes());
        self
    }

    pub(super) fn text(&mut self, value: &str) -> &mut Self {
        self.number(u64::try_from(value.len()).unwrap_or(u64::MAX));
        self.0.update(value.as_bytes());
        self
    }

    pub(super) fn optional_text(&mut self, value: Option<&str>) -> &mut Self {
        if let Some(text) = value {
            self.0.update([1_u8]);
            self.text(text)
        } else {
            self.0.update([0_u8]);
            self
        }
    }

    /// Digest one member input. Callers digest members in request order;
    /// the order is part of the payload.
    pub(super) fn member(&mut self, member: &OrganizationTeamMemberInput) -> &mut Self {
        let persona = member
            .persona_skill_id
            .as_deref()
            .filter(|raw| !raw.trim().is_empty());
        self.id(member.profile_id.into_uuid());
        self.optional_text(member.role.as_deref());
        self.optional_text(persona)
    }

    pub(super) fn finish(self) -> [u8; 32] {
        self.0.finalize().into()
    }
}

/// Outcome of looking up a request id before any state-dependent check. On
/// `Replay` the caller answers with the current projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RequestLookup {
    Fresh,
    Replay,
}

pub(super) fn lookup_request(
    connection: &Connection,
    request_id: Uuid,
    operation: OrganizationOperation,
    organization_id: OrganizationId,
    digest: &[u8; 32],
) -> Result<RequestLookup, OrganizationError> {
    let stored: Option<(Vec<u8>, String, Vec<u8>)> = connection
        .query_row(SELECT_REQUEST_SQL, params![request_id.as_bytes()], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()?;
    let Some((raw_org, stored_operation, stored_digest)) = stored else {
        return Ok(RequestLookup::Fresh);
    };
    let stored_org = Uuid::from_bytes(wire::id(raw_org)?);
    let stored_operation = OrganizationOperation::decode(&stored_operation)?;
    if stored_org == organization_id.into_uuid()
        && stored_operation == operation
        && stored_digest.as_slice() == digest.as_slice()
    {
        Ok(RequestLookup::Replay)
    } else {
        Err(OrganizationError::RequestIdReused)
    }
}

pub(super) fn record_request(
    connection: &Connection,
    request_id: Uuid,
    operation: OrganizationOperation,
    organization_id: OrganizationId,
    digest: &[u8; 32],
    result_revision: u64,
    recorded_at_ms: i64,
) -> Result<(), OperationsError> {
    connection.execute(
        INSERT_REQUEST_SQL,
        params![
            request_id.as_bytes(),
            organization_id.into_uuid().as_bytes(),
            operation.as_str(),
            digest.as_slice(),
            i64::try_from(result_revision)
                .map_err(|_| OperationsError::Bounds("organization request revision"))?,
            recorded_at_ms,
        ],
    )?;
    Ok(())
}

/// Whether a request id is already recorded for any Organization command.
pub(super) fn request_recorded(
    connection: &Connection,
    request_id: Uuid,
) -> Result<bool, OperationsError> {
    let stored: Option<String> = connection
        .query_row(SELECT_REQUEST_SQL, params![request_id.as_bytes()], |row| {
            row.get(1)
        })
        .optional()?;
    Ok(stored.is_some())
}

//! Profile-first Organization Teams: formation, membership and retirement.
//!
//! Teams reuse the shared Team, membership and participation tables keyed by
//! the Organization identity. Membership is anchored on profile-only
//! participation; no Session, Activity or legacy leadership is consulted.
//! Caps are decided by the deterministic governance policy functions.

use std::collections::BTreeSet;

use heterarchy_orchestration_policy::organization_governance::{
    CapacityCapDecision, check_team_member_cap, check_workspace_logical_agent_cap,
    check_workspace_team_cap,
};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::pg_db::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use crate::teams::{MAX_TEAM_NAME_BYTES, MAX_TEAM_PURPOSE_BYTES, MIN_FORMING_TEAM_MEMBERS};
use crate::{
    OperationsError, TeamMemberRecord, TeamMembershipState, TeamState, WorkspaceParticipationId,
    wire,
};

use super::authority::{ProfileGoverned, require_profile_authority};
use super::registry::{ensure_profile_participation, load_organization, organization_capacity};
use super::requests::{
    OrganizationOperation, PayloadDigest, RequestLookup, lookup_request, record_request,
};
use super::types::{
    AddOrganizationTeamMemberCommand, CreateOrganizationTeamCommand, MAX_ORGANIZATION_TEAM_MEMBERS,
    MAX_ORGANIZATION_TEAM_ROLE_CHARS, OrganizationError, OrganizationId, OrganizationTeamLeader,
    OrganizationTeamLeadership, OrganizationTeamLeadershipBasis, OrganizationTeamLeadershipState,
    OrganizationTeamMemberInput, OrganizationTeamReceipt, OrganizationTeamView,
    RemoveOrganizationTeamMemberCommand, RetireOrganizationTeamCommand,
};

const OPERATOR_CREATOR_KEY: &str = "operator";
const OPERATOR_CREATOR_DISPLAY_NAME: &str = "Local operator";

const SELECT_TEAM_SETTINGS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT max_members FROM ops_org_team_settings WHERE organization_id=?1 AND team_id=?2",
)
.as_str();
const LIST_TEAM_IDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.team_id FROM ops_org_team_settings AS s JOIN ops_teams AS t ON t.workspace_id=s.organization_id AND t.team_id=s.team_id WHERE s.organization_id=?1 ORDER BY t.created_at_ms ASC, t.team_id ASC",
)
.as_str();
const LIST_JOINED_MEMBERS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT m.workspace_id,m.team_id,m.participation_id,m.state,m.revision,m.joined_at_ms,m.left_at_ms,p.agent_profile_id,m.role,mp.persona_skill_id FROM ops_team_members AS m LEFT JOIN ops_workspace_participations AS p ON p.workspace_id=m.workspace_id AND p.participation_id=m.participation_id LEFT JOIN ops_org_team_member_personas AS mp ON mp.organization_id=m.workspace_id AND mp.team_id=m.team_id AND mp.participation_id=m.participation_id WHERE m.workspace_id=?1 AND m.team_id=?2 AND m.state='JOINED' ORDER BY m.participation_id LIMIT ?3",
)
.as_str();
const SELECT_LEADERSHIP_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT l.state,l.leader_participation_id,p.agent_profile_id,l.revision,l.basis,l.updated_at_ms FROM ops_org_team_leadership AS l LEFT JOIN ops_workspace_participations AS p ON p.workspace_id=l.organization_id AND p.participation_id=l.leader_participation_id WHERE l.organization_id=?1 AND l.team_id=?2",
)
.as_str();
const EXISTS_TEAM_ID_SQL: &str =
    crate::static_sql::StaticSql::dml("SELECT EXISTS(SELECT 1 FROM ops_teams WHERE team_id=?1)")
        .as_str();
const INSERT_TEAM_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_teams(team_id,workspace_id,name,purpose,state,revision,created_by_key,created_by_display_name,created_by_participation_id,created_by_profile_id,created_by_participant_id,created_by_session_id,created_at_ms,updated_at_ms,formed_at_ms) VALUES(?1,?2,?3,?4,'ACTIVE',1,?5,?6,NULL,NULL,NULL,NULL,?7,?7,?7)",
)
.as_str();
const INSERT_MEMBER_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_team_members(workspace_id,team_id,participation_id,state,revision,joined_at_ms,left_at_ms,role) VALUES(?1,?2,?3,'JOINED',1,?4,NULL,?5)",
)
.as_str();
const REJOIN_MEMBER_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_team_members SET state='JOINED',revision=revision+1,joined_at_ms=?4,left_at_ms=NULL,role=?5 WHERE workspace_id=?1 AND team_id=?2 AND participation_id=?3 AND state='LEFT'",
)
.as_str();
const EXISTS_MEMBER_ROW_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_team_members WHERE workspace_id=?1 AND team_id=?2 AND participation_id=?3)",
)
.as_str();
const LEAVE_MEMBER_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_team_members SET state='LEFT',revision=revision+1,left_at_ms=MAX(joined_at_ms,?4) WHERE workspace_id=?1 AND team_id=?2 AND participation_id=?3 AND state='JOINED'",
)
.as_str();
const LEAVE_ALL_MEMBERS_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_team_members SET state='LEFT',revision=revision+1,left_at_ms=MAX(joined_at_ms,?3) WHERE workspace_id=?1 AND team_id=?2 AND state='JOINED'",
)
.as_str();
const INSERT_SETTINGS_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_team_settings(organization_id,team_id,max_members,revision) VALUES(?1,?2,?3,1)",
)
.as_str();
const INSERT_LEADERSHIP_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_team_leadership(organization_id,team_id,state,leader_participation_id,revision,basis,basis_ref,updated_at_ms) VALUES(?1,?2,'LEADERLESS',NULL,1,'CREATED',NULL,?3)",
)
.as_str();
const VACATE_LEADER_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision+1,basis='VACATED',basis_ref=NULL,updated_at_ms=?4 WHERE organization_id=?1 AND team_id=?2 AND state='ACTIVE' AND leader_participation_id=?3",
)
.as_str();
const VACATE_ANY_LEADER_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision+1,basis='VACATED',basis_ref=NULL,updated_at_ms=?3 WHERE organization_id=?1 AND team_id=?2 AND state='ACTIVE'",
)
.as_str();
const BUMP_TEAM_REVISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_teams SET revision=revision+1,updated_at_ms=MAX(created_at_ms,?4) WHERE workspace_id=?1 AND team_id=?2 AND revision=?3 AND state='ACTIVE'",
)
.as_str();
const RETIRE_TEAM_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_teams SET state='RETIRED',revision=revision+1,updated_at_ms=MAX(created_at_ms,?4) WHERE workspace_id=?1 AND team_id=?2 AND revision=?3 AND state='ACTIVE'",
)
.as_str();
const UPSERT_MEMBER_PERSONA_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_team_member_personas(organization_id,team_id,participation_id,persona_skill_id) VALUES(?1,?2,?3,?4) ON CONFLICT(organization_id,team_id,participation_id) DO UPDATE SET persona_skill_id=excluded.persona_skill_id",
)
.as_str();
const DELETE_MEMBER_PERSONA_SQL: &str = crate::static_sql::StaticSql::dml(
    "DELETE FROM ops_org_team_member_personas WHERE organization_id=?1 AND team_id=?2 AND participation_id=?3",
)
.as_str();
const DELETE_TEAM_MEMBER_PERSONAS_SQL: &str = crate::static_sql::StaticSql::dml(
    "DELETE FROM ops_org_team_member_personas WHERE organization_id=?1 AND team_id=?2",
)
.as_str();

/// Load one Organization Team projection; `None` when the Team is not a
/// Team of this Organization.
pub(super) fn load_team_view(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Option<OrganizationTeamView>, OperationsError> {
    let org_bytes = organization_id.into_uuid();
    let max_members: Option<i64> = connection
        .query_row(
            SELECT_TEAM_SETTINGS_SQL,
            params![org_bytes.as_bytes(), team_id.as_bytes()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(max_members) = max_members else {
        return Ok(None);
    };
    let max_members = u8::try_from(max_members)
        .map_err(|_| OperationsError::Corrupt("organization team max members"))?;
    let team =
        crate::teams::read_team_in_transaction(connection, organization_id.scope(), team_id)?
            .ok_or(OperationsError::Corrupt(
                "organization team settings without team",
            ))?;
    let leadership = load_leadership(connection, organization_id, team_id)?;
    let members = load_joined_members(connection, organization_id, team_id)?;
    Ok(Some(OrganizationTeamView {
        team,
        max_members,
        leadership,
        members,
    }))
}

/// The joined members of one Organization Team. LEFT rows are kept forever,
/// so the read selects JOINED rows only; more than
/// [`MAX_ORGANIZATION_TEAM_MEMBERS`] of them breaks the member-cap invariant
/// and fails closed.
fn load_joined_members(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Vec<TeamMemberRecord>, OperationsError> {
    let limit = i64::try_from(MAX_ORGANIZATION_TEAM_MEMBERS.saturating_add(1))
        .map_err(|_| OperationsError::Bounds("organization team member read"))?;
    let mut statement = connection.prepare(LIST_JOINED_MEMBERS_SQL)?;
    let raw_members = statement
        .query_map(
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                limit
            ],
            |row| {
                let member = crate::teams::decode_team_member_row(row)?;
                let persona_skill_id: Option<String> = row.get(9)?;
                Ok((member, persona_skill_id))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut members = Vec::with_capacity(raw_members.len());
    for (member, persona_skill_id) in raw_members {
        if let Some(ref skill_id) = persona_skill_id
            && !heterarchy_orchestration_sessions::is_valid_persona_skill_id(skill_id)
        {
            return Err(OperationsError::Corrupt(
                "organization team member persona skill id",
            ));
        }
        members.push(member.with_persona_skill_id(persona_skill_id));
    }
    if members.len() > MAX_ORGANIZATION_TEAM_MEMBERS
        || members
            .iter()
            .any(|member| member.state() != TeamMembershipState::Joined)
    {
        return Err(OperationsError::Corrupt("organization team joined members"));
    }
    Ok(members)
}

/// Every Team of the Organization, ordered by creation.
pub(super) fn load_team_views(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Vec<OrganizationTeamView>, OperationsError> {
    let mut statement = connection.prepare(LIST_TEAM_IDS_SQL)?;
    let raw_ids = statement
        .query_map(params![organization_id.into_uuid().as_bytes()], |row| {
            row.get::<_, Vec<u8>>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut views = Vec::with_capacity(raw_ids.len());
    for raw in raw_ids {
        let team_id = Uuid::from_bytes(wire::id(raw)?);
        views.push(
            load_team_view(connection, organization_id, team_id)?
                .ok_or(OperationsError::Corrupt("organization team listing"))?,
        );
    }
    Ok(views)
}

type RawLeadershipRow = (String, Option<Vec<u8>>, Option<Vec<u8>>, i64, String, i64);

fn load_leadership(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<OrganizationTeamLeadership, OperationsError> {
    let raw: RawLeadershipRow = connection
        .query_row(
            SELECT_LEADERSHIP_SQL,
            params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?
        .ok_or(OperationsError::Corrupt(
            "organization team leadership missing",
        ))?;
    let (state, raw_participation, raw_profile, revision, basis, updated_at_ms) = raw;
    let state = OrganizationTeamLeadershipState::decode(&state)?;
    let leader = match (state, raw_participation, raw_profile) {
        (OrganizationTeamLeadershipState::Leaderless, None, _) => None,
        (OrganizationTeamLeadershipState::Active, Some(participation), Some(profile)) => {
            Some(OrganizationTeamLeader {
                participation_id: WorkspaceParticipationId::from_uuid(Uuid::from_bytes(wire::id(
                    participation,
                )?))?,
                profile_id: AgentProfileId::from_uuid(Uuid::from_bytes(wire::id(profile)?))
                    .map_err(|_| OperationsError::Corrupt("organization team leader profile"))?,
            })
        }
        _ => {
            return Err(OperationsError::Corrupt(
                "organization team leadership shape",
            ));
        }
    };
    let revision = u64::try_from(revision)
        .ok()
        .filter(|value| *value >= 1)
        .ok_or(OperationsError::Corrupt(
            "organization team leadership revision",
        ))?;
    Ok(OrganizationTeamLeadership {
        leader,
        revision,
        basis: OrganizationTeamLeadershipBasis::decode(&basis)?,
        updated_at_ms,
    })
}

fn receipt(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    replayed: bool,
) -> Result<OrganizationTeamReceipt, OperationsError> {
    let team = load_team_view(connection, organization_id, team_id)?
        .ok_or(OperationsError::Corrupt("organization team readback"))?;
    Ok(OrganizationTeamReceipt {
        team,
        capacity: organization_capacity(connection, organization_id)?,
        replayed,
    })
}

fn normalized_member_persona_skill_id(
    member: &OrganizationTeamMemberInput,
) -> Result<Option<&str>, OrganizationError> {
    let Some(raw) = member.persona_skill_id.as_deref() else {
        return Ok(None);
    };
    if raw.trim().is_empty() {
        return Ok(None);
    }
    if !heterarchy_orchestration_sessions::is_valid_persona_skill_id(raw) {
        return Err(OrganizationError::InvalidInput(
            "team member personaSkillId",
        ));
    }
    Ok(Some(raw))
}

fn validate_member(member: &OrganizationTeamMemberInput) -> Result<(), OrganizationError> {
    if let Some(role) = member.role.as_deref() {
        let chars = role.chars().count();
        if chars == 0
            || chars > MAX_ORGANIZATION_TEAM_ROLE_CHARS
            || role.trim().is_empty()
            || role.contains(['\n', '\r'])
        {
            return Err(OrganizationError::InvalidInput("team member role"));
        }
    }
    let _ = normalized_member_persona_skill_id(member)?;
    Ok(())
}

fn validate_mutation_identity(
    request_id: Uuid,
    team_id: Uuid,
    expected_team_revision: Option<u64>,
) -> Result<(), OrganizationError> {
    if request_id.is_nil() {
        return Err(OrganizationError::InvalidInput("request identity"));
    }
    if team_id.is_nil() {
        return Err(OrganizationError::InvalidInput("team identity"));
    }
    if expected_team_revision == Some(0) {
        return Err(OrganizationError::InvalidInput("expected team revision"));
    }
    Ok(())
}

const fn allowed(decision: CapacityCapDecision) -> bool {
    matches!(decision, CapacityCapDecision::Allowed)
}

/// Validate a Team formation request before any durable read.
fn validate_create(command: &CreateOrganizationTeamCommand) -> Result<(), OrganizationError> {
    validate_mutation_identity(command.request_id, command.team_id, None)?;
    crate::teams::validate_text(&command.name, MAX_TEAM_NAME_BYTES, "team name", true)
        .map_err(|_| OrganizationError::InvalidInput("team name"))?;
    crate::teams::validate_text(
        &command.purpose,
        MAX_TEAM_PURPOSE_BYTES,
        "team purpose",
        true,
    )
    .map_err(|_| OrganizationError::InvalidInput("team purpose"))?;
    let max_members = usize::from(command.max_members);
    if !(MIN_FORMING_TEAM_MEMBERS..=MAX_ORGANIZATION_TEAM_MEMBERS).contains(&max_members) {
        return Err(OrganizationError::InvalidInput("team maxMembers"));
    }
    let mut profiles = BTreeSet::new();
    for member in &command.members {
        validate_member(member)?;
        if !profiles.insert(member.profile_id) {
            return Err(OrganizationError::InvalidInput(
                "duplicate team member profile",
            ));
        }
    }
    if command.members.len() < MIN_FORMING_TEAM_MEMBERS {
        return Err(OrganizationError::TeamMinMembers);
    }
    if !allowed(check_team_member_cap(command.members.len(), max_members)) {
        return Err(OrganizationError::TeamMemberCapReached);
    }
    Ok(())
}

fn create_digest(command: &CreateOrganizationTeamCommand) -> [u8; 32] {
    let mut digest = PayloadDigest::new(OrganizationOperation::CreateTeam, command.organization_id);
    digest
        .id(command.team_id)
        .text(&command.name)
        .text(&command.purpose)
        .number(u64::from(command.max_members))
        .number(u64::try_from(command.members.len()).unwrap_or(u64::MAX));
    for member in &command.members {
        digest.member(member);
    }
    digest.finish()
}

pub(super) fn create_team(
    connection: &mut Connection,
    command: &CreateOrganizationTeamCommand,
) -> Result<OrganizationTeamReceipt, OrganizationError> {
    validate_create(command)?;
    let digest = create_digest(command);
    let organization_id = command.organization_id;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let governed = require_profile_authority(&transaction, organization_id)?;
    if lookup_request(
        &transaction,
        command.request_id,
        OrganizationOperation::CreateTeam,
        organization_id,
        &digest,
    )? == RequestLookup::Replay
    {
        let replay = receipt(&transaction, organization_id, command.team_id, true)?;
        super::commit_read(transaction)?;
        return Ok(replay);
    }
    let team_id_used: bool = transaction.query_row(
        EXISTS_TEAM_ID_SQL,
        params![command.team_id.as_bytes()],
        |row| row.get(0),
    )?;
    if team_id_used {
        return Err(OrganizationError::TeamIdConflict);
    }
    let organization = load_organization(&transaction, organization_id)?
        .ok_or(OrganizationError::OrganizationNotFound)?;
    if command
        .members
        .iter()
        .any(|member| member.profile_id == organization.orchestrator_profile_id())
    {
        return Err(OrganizationError::OrchestratorMembershipForbidden);
    }
    let capacity = organization_capacity(&transaction, organization_id)?;
    if !allowed(check_workspace_team_cap(capacity.teams_used)) {
        return Err(OrganizationError::TeamCapReached);
    }
    let mut participations = Vec::with_capacity(command.members.len());
    for member in &command.members {
        let participation = ensure_profile_participation(
            &transaction,
            governed,
            member.profile_id,
            command.observed_at,
        )?;
        ensure_no_home_team(
            &transaction,
            governed,
            command.team_id,
            participation,
            member.profile_id,
        )?;
        participations.push(participation);
    }
    // Home Team exclusivity guarantees no new member is already counted.
    let projected_agents = capacity.agents_used.saturating_add(command.members.len());
    if !allowed(check_workspace_logical_agent_cap(projected_agents)) {
        return Err(OrganizationError::AgentCapReached);
    }
    insert_team(&transaction, command, &participations)?;
    record_request(
        &transaction,
        command.request_id,
        OrganizationOperation::CreateTeam,
        organization_id,
        &digest,
        1,
        command.observed_at.get(),
    )?;
    let created = receipt(&transaction, organization_id, command.team_id, false)?;
    super::commit_mutation(transaction, organization_id, command.request_id)?;
    Ok(created)
}

fn insert_team(
    transaction: &Transaction<'_>,
    command: &CreateOrganizationTeamCommand,
    participations: &[WorkspaceParticipationId],
) -> Result<(), OperationsError> {
    let org_bytes = command.organization_id.into_uuid();
    let observed_at_ms = command.observed_at.get();
    transaction.execute(
        INSERT_TEAM_SQL,
        params![
            command.team_id.as_bytes(),
            org_bytes.as_bytes(),
            command.name.as_str(),
            command.purpose.as_str(),
            OPERATOR_CREATOR_KEY,
            OPERATOR_CREATOR_DISPLAY_NAME,
            observed_at_ms,
        ],
    )?;
    for (member, participation) in command.members.iter().zip(participations) {
        transaction.execute(
            INSERT_MEMBER_SQL,
            params![
                org_bytes.as_bytes(),
                command.team_id.as_bytes(),
                participation.into_uuid().as_bytes(),
                observed_at_ms,
                member.role.as_deref(),
            ],
        )?;
    }
    transaction.execute(
        INSERT_SETTINGS_SQL,
        params![
            org_bytes.as_bytes(),
            command.team_id.as_bytes(),
            i64::from(command.max_members),
        ],
    )?;
    transaction.execute(
        INSERT_LEADERSHIP_SQL,
        params![
            org_bytes.as_bytes(),
            command.team_id.as_bytes(),
            observed_at_ms
        ],
    )?;
    for (member, participation) in command.members.iter().zip(participations) {
        if let Some(skill_id) = member
            .persona_skill_id
            .as_deref()
            .filter(|raw| !raw.trim().is_empty())
        {
            transaction.execute(
                UPSERT_MEMBER_PERSONA_SQL,
                params![
                    org_bytes.as_bytes(),
                    command.team_id.as_bytes(),
                    participation.into_uuid().as_bytes(),
                    skill_id,
                ],
            )?;
        }
    }
    Ok(())
}

/// One Home Team per Agent within the Organization, using the shared Team
/// home-membership rule.
fn ensure_no_home_team(
    transaction: &Transaction<'_>,
    governed: ProfileGoverned,
    target_team_id: Uuid,
    participation: WorkspaceParticipationId,
    profile_id: AgentProfileId,
) -> Result<(), OrganizationError> {
    match crate::teams::ensure_single_home_team_membership(
        transaction,
        governed.organization_id().scope(),
        target_team_id,
        participation,
        Some(profile_id.into_uuid()),
        None,
    ) {
        Ok(()) => Ok(()),
        Err(OperationsError::Conflict(_)) => Err(OrganizationError::HomeTeamConflict),
        Err(other) => Err(other.into()),
    }
}

/// Resolve the Team for a membership/retire mutation: present, ACTIVE and at
/// the exact expected revision.
fn require_open_team(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    expected_team_revision: u64,
) -> Result<OrganizationTeamView, OrganizationError> {
    let view = load_team_view(connection, organization_id, team_id)?
        .ok_or(OrganizationError::TeamNotFound)?;
    if view.team.state() != TeamState::Active {
        return Err(OrganizationError::TeamNotActive);
    }
    if view.team.revision() != expected_team_revision {
        return Err(OrganizationError::StaleTeamRevision);
    }
    Ok(view)
}

fn bump_team_revision(
    transaction: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    expected_team_revision: u64,
    observed_at_ms: i64,
    sql: &str,
) -> Result<u64, OrganizationError> {
    let expected = i64::try_from(expected_team_revision)
        .map_err(|_| OrganizationError::InvalidInput("expected team revision"))?;
    let changed = transaction.execute(
        sql,
        params![
            organization_id.into_uuid().as_bytes(),
            team_id.as_bytes(),
            expected,
            observed_at_ms,
        ],
    )?;
    if changed != 1 {
        return Err(OrganizationError::StaleTeamRevision);
    }
    expected_team_revision
        .checked_add(1)
        .ok_or(OrganizationError::InvalidInput("team revision"))
}

pub(super) fn add_member(
    connection: &mut Connection,
    command: &AddOrganizationTeamMemberCommand,
) -> Result<OrganizationTeamReceipt, OrganizationError> {
    validate_mutation_identity(
        command.request_id,
        command.team_id,
        Some(command.expected_team_revision),
    )?;
    validate_member(&command.member)?;
    let organization_id = command.organization_id;
    let mut digest = PayloadDigest::new(OrganizationOperation::AddTeamMember, organization_id);
    digest
        .id(command.team_id)
        .number(command.expected_team_revision)
        .member(&command.member);
    let digest = digest.finish();
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let governed = require_profile_authority(&transaction, organization_id)?;
    if lookup_request(
        &transaction,
        command.request_id,
        OrganizationOperation::AddTeamMember,
        organization_id,
        &digest,
    )? == RequestLookup::Replay
    {
        let replay = receipt(&transaction, organization_id, command.team_id, true)?;
        super::commit_read(transaction)?;
        return Ok(replay);
    }
    let view = require_open_team(
        &transaction,
        organization_id,
        command.team_id,
        command.expected_team_revision,
    )?;
    let organization = load_organization(&transaction, organization_id)?
        .ok_or(OrganizationError::OrganizationNotFound)?;
    let profile_id = command.member.profile_id;
    if profile_id == organization.orchestrator_profile_id() {
        return Err(OrganizationError::OrchestratorMembershipForbidden);
    }
    if !allowed(check_team_member_cap(
        view.members.len().saturating_add(1),
        usize::from(view.max_members),
    )) {
        return Err(OrganizationError::TeamMemberCapReached);
    }
    let participation =
        ensure_profile_participation(&transaction, governed, profile_id, command.observed_at)?;
    if view
        .members
        .iter()
        .any(|member| member.participation_id() == participation)
    {
        return Err(OrganizationError::HomeTeamConflict);
    }
    ensure_no_home_team(
        &transaction,
        governed,
        command.team_id,
        participation,
        profile_id,
    )?;
    let capacity = organization_capacity(&transaction, organization_id)?;
    if !allowed(check_workspace_logical_agent_cap(
        capacity.agents_used.saturating_add(1),
    )) {
        return Err(OrganizationError::AgentCapReached);
    }
    join_member(&transaction, command, participation)?;
    let observed_at_ms = command.observed_at.get();
    let next_revision = bump_team_revision(
        &transaction,
        organization_id,
        command.team_id,
        command.expected_team_revision,
        observed_at_ms,
        BUMP_TEAM_REVISION_SQL,
    )?;
    record_request(
        &transaction,
        command.request_id,
        OrganizationOperation::AddTeamMember,
        organization_id,
        &digest,
        next_revision,
        observed_at_ms,
    )?;
    let added = receipt(&transaction, organization_id, command.team_id, false)?;
    super::commit_mutation(transaction, organization_id, command.request_id)?;
    Ok(added)
}

fn join_member(
    transaction: &Transaction<'_>,
    command: &AddOrganizationTeamMemberCommand,
    participation: WorkspaceParticipationId,
) -> Result<(), OperationsError> {
    let org_bytes = command.organization_id.into_uuid();
    let row_exists: bool = transaction.query_row(
        EXISTS_MEMBER_ROW_SQL,
        params![
            org_bytes.as_bytes(),
            command.team_id.as_bytes(),
            participation.into_uuid().as_bytes()
        ],
        |row| row.get(0),
    )?;
    let sql = if row_exists {
        REJOIN_MEMBER_SQL
    } else {
        INSERT_MEMBER_SQL
    };
    let changed = transaction.execute(
        sql,
        params![
            org_bytes.as_bytes(),
            command.team_id.as_bytes(),
            participation.into_uuid().as_bytes(),
            command.observed_at.get(),
            command.member.role.as_deref(),
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt("organization team member join"));
    }
    if let Some(skill_id) = command
        .member
        .persona_skill_id
        .as_deref()
        .filter(|raw| !raw.trim().is_empty())
    {
        transaction.execute(
            UPSERT_MEMBER_PERSONA_SQL,
            params![
                org_bytes.as_bytes(),
                command.team_id.as_bytes(),
                participation.into_uuid().as_bytes(),
                skill_id,
            ],
        )?;
    } else {
        transaction.execute(
            DELETE_MEMBER_PERSONA_SQL,
            params![
                org_bytes.as_bytes(),
                command.team_id.as_bytes(),
                participation.into_uuid().as_bytes(),
            ],
        )?;
    }
    Ok(())
}

pub(super) fn remove_member(
    connection: &mut Connection,
    command: &RemoveOrganizationTeamMemberCommand,
) -> Result<OrganizationTeamReceipt, OrganizationError> {
    validate_mutation_identity(
        command.request_id,
        command.team_id,
        Some(command.expected_team_revision),
    )?;
    let organization_id = command.organization_id;
    let mut digest = PayloadDigest::new(OrganizationOperation::RemoveTeamMember, organization_id);
    digest
        .id(command.team_id)
        .number(command.expected_team_revision)
        .id(command.participation_id.into_uuid());
    let digest = digest.finish();
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_profile_authority(&transaction, organization_id)?;
    if lookup_request(
        &transaction,
        command.request_id,
        OrganizationOperation::RemoveTeamMember,
        organization_id,
        &digest,
    )? == RequestLookup::Replay
    {
        let replay = receipt(&transaction, organization_id, command.team_id, true)?;
        super::commit_read(transaction)?;
        return Ok(replay);
    }
    let view = require_open_team(
        &transaction,
        organization_id,
        command.team_id,
        command.expected_team_revision,
    )?;
    if !view
        .members
        .iter()
        .any(|member| member.participation_id() == command.participation_id)
    {
        return Err(OrganizationError::MemberNotFound);
    }
    let org_bytes = organization_id.into_uuid();
    let participation_bytes = command.participation_id.into_uuid();
    let observed_at_ms = command.observed_at.get();
    let left = transaction.execute(
        LEAVE_MEMBER_SQL,
        params![
            org_bytes.as_bytes(),
            command.team_id.as_bytes(),
            participation_bytes.as_bytes(),
            observed_at_ms,
        ],
    )?;
    if left != 1 {
        return Err(OperationsError::Corrupt("organization team member leave").into());
    }
    transaction.execute(
        DELETE_MEMBER_PERSONA_SQL,
        params![
            org_bytes.as_bytes(),
            command.team_id.as_bytes(),
            participation_bytes.as_bytes(),
        ],
    )?;
    transaction.execute(
        VACATE_LEADER_SQL,
        params![
            org_bytes.as_bytes(),
            command.team_id.as_bytes(),
            participation_bytes.as_bytes(),
            observed_at_ms,
        ],
    )?;
    let next_revision = bump_team_revision(
        &transaction,
        organization_id,
        command.team_id,
        command.expected_team_revision,
        observed_at_ms,
        BUMP_TEAM_REVISION_SQL,
    )?;
    record_request(
        &transaction,
        command.request_id,
        OrganizationOperation::RemoveTeamMember,
        organization_id,
        &digest,
        next_revision,
        observed_at_ms,
    )?;
    let removed = receipt(&transaction, organization_id, command.team_id, false)?;
    super::commit_mutation(transaction, organization_id, command.request_id)?;
    Ok(removed)
}

/// Retire a Team. Its joined members are released so each Agent may join
/// another Team; the retired Team keeps counting toward the Team cap.
pub(super) fn retire_team(
    connection: &mut Connection,
    command: &RetireOrganizationTeamCommand,
) -> Result<OrganizationTeamReceipt, OrganizationError> {
    validate_mutation_identity(
        command.request_id,
        command.team_id,
        Some(command.expected_team_revision),
    )?;
    let organization_id = command.organization_id;
    let mut digest = PayloadDigest::new(OrganizationOperation::RetireTeam, organization_id);
    digest
        .id(command.team_id)
        .number(command.expected_team_revision);
    let digest = digest.finish();
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_profile_authority(&transaction, organization_id)?;
    if lookup_request(
        &transaction,
        command.request_id,
        OrganizationOperation::RetireTeam,
        organization_id,
        &digest,
    )? == RequestLookup::Replay
    {
        let replay = receipt(&transaction, organization_id, command.team_id, true)?;
        super::commit_read(transaction)?;
        return Ok(replay);
    }
    require_open_team(
        &transaction,
        organization_id,
        command.team_id,
        command.expected_team_revision,
    )?;
    let org_bytes = organization_id.into_uuid();
    let observed_at_ms = command.observed_at.get();
    let next_revision = bump_team_revision(
        &transaction,
        organization_id,
        command.team_id,
        command.expected_team_revision,
        observed_at_ms,
        RETIRE_TEAM_SQL,
    )?;
    transaction.execute(
        LEAVE_ALL_MEMBERS_SQL,
        params![
            org_bytes.as_bytes(),
            command.team_id.as_bytes(),
            observed_at_ms
        ],
    )?;
    transaction.execute(
        DELETE_TEAM_MEMBER_PERSONAS_SQL,
        params![org_bytes.as_bytes(), command.team_id.as_bytes()],
    )?;
    transaction.execute(
        VACATE_ANY_LEADER_SQL,
        params![
            org_bytes.as_bytes(),
            command.team_id.as_bytes(),
            observed_at_ms
        ],
    )?;
    record_request(
        &transaction,
        command.request_id,
        OrganizationOperation::RetireTeam,
        organization_id,
        &digest,
        next_revision,
        observed_at_ms,
    )?;
    let retired = receipt(&transaction, organization_id, command.team_id, false)?;
    super::commit_mutation(transaction, organization_id, command.request_id)?;
    Ok(retired)
}

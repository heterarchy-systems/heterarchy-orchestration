//! Organization Team staffing of a `DagRun`.
//!
//! The Organization registry selects this path; it never consults the
//! session-bound legacy leadership. Every joined member is staffed, because
//! Organization members are profile-only and have no Session mappings. Run
//! participant ids are synthesized from the launch request id and the
//! participation id, so a replayed launch derives the same ids.

use std::collections::{BTreeMap, BTreeSet};

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::organization::{
    BindDagRunOrganizationStaffingCommand, DagRunOrganizationStaffingRecord, DagRunTeamRef,
    OrganizationError, OrganizationId, OrganizationRecord, OrganizationStaffingCoordinatorKind,
    OrganizationStaffingMember, OrganizationStaffingRole, OrganizationTeamStaffingRead,
    OrganizationTeamStaffingSnapshot, OrganizationTeamView,
};
use heterarchy_orchestration_operations::{TeamMemberRecord, TeamState, WorkspaceParticipationId};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use super::{OrganizationOutcome, split_organization_result};
use crate::dag_run_dispatcher::{
    HydratedStaffingProfile, RawTeamStaffingCandidate, hydrate_staffing_candidate,
};
use crate::{
    OrchestrationRuntime, RuntimeError, TeamDagRunMemberCandidate, TeamDagRunStaffingContext,
};

/// Domain-separated `UUIDv5` namespace for run-local participant ids of
/// Organization-staffed `DagRun` members.
const ORGANIZATION_RUN_PARTICIPANT_NAMESPACE: Uuid =
    Uuid::from_u128(0x5d2b_8e07_19c4_4f6a_b3e1_7a90_c4d2_2e58);

/// A ready Organization Team roster for one launch and the exact binding it
/// must durably record once the run exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationTeamDagRunStaffing {
    pub context: TeamDagRunStaffingContext,
    pub organization_id: OrganizationId,
    pub coordinator_kind: OrganizationStaffingCoordinatorKind,
    pub coordinator_participation_id: WorkspaceParticipationId,
    pub team_revision: u64,
    pub team_leadership_revision: u64,
    pub organization_revision: u64,
    pub roster: Vec<OrganizationStaffingMember>,
}

impl OrganizationTeamDagRunStaffing {
    /// The binding command for the created run.
    #[must_use]
    pub fn bind_command(
        &self,
        dag_run_id: Uuid,
        run_workspace_id: WorkspaceId,
        bound_at_ms: i64,
    ) -> BindDagRunOrganizationStaffingCommand {
        BindDagRunOrganizationStaffingCommand {
            dag_run_id,
            run_workspace_id,
            organization_id: self.organization_id,
            team_id: self.context.team_id,
            coordinator_kind: self.coordinator_kind,
            coordinator_participation_id: self.coordinator_participation_id,
            team_revision: self.team_revision,
            team_leadership_revision: self.team_leadership_revision,
            organization_revision: self.organization_revision,
            members: self.roster.clone(),
            bound_at_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrganizationTeamDagRunStaffingSnapshot {
    OrganizationNotFound,
    ProjectMismatch,
    TeamNotFound,
    TeamNotActive,
    /// Neither an ACTIVE Team Leader nor the Orchestrator profile resolves.
    CoordinatorRequired,
    Ready(Box<OrganizationTeamDagRunStaffing>),
}

fn run_participant_id(request_id: Uuid, participation_id: WorkspaceParticipationId) -> Uuid {
    let mut name = Vec::with_capacity(32);
    name.extend_from_slice(request_id.as_bytes());
    name.extend_from_slice(participation_id.into_uuid().as_bytes());
    Uuid::new_v5(&ORGANIZATION_RUN_PARTICIPANT_NAMESPACE, &name)
}

fn raw_candidate(
    request_id: Uuid,
    participation_id: WorkspaceParticipationId,
    profile_id: AgentProfileId,
    team_role: Option<String>,
    persona_skill_id: Option<String>,
) -> RawTeamStaffingCandidate {
    RawTeamStaffingCandidate {
        participation_id: Some(participation_id.into_uuid()),
        participant_id: run_participant_id(request_id, participation_id),
        profile_id: Some(profile_id),
        team_role,
        persona_skill_id,
    }
}

fn member_role(
    members: &[TeamMemberRecord],
    participation_id: WorkspaceParticipationId,
) -> Option<String> {
    members
        .iter()
        .find(|member| member.participation_id() == participation_id)
        .and_then(|member| member.role().map(str::to_owned))
}

fn member_persona_skill_id(
    members: &[TeamMemberRecord],
    participation_id: WorkspaceParticipationId,
) -> Option<String> {
    members
        .iter()
        .find(|member| member.participation_id() == participation_id)
        .and_then(|member| member.persona_skill_id().map(str::to_owned))
}

impl OrchestrationRuntime {
    /// Resolve an Organization Team for `DagRun` launch staffing. The
    /// coordinator is the ACTIVE Team Leader, otherwise the Orchestrator as
    /// an external non-member coordinator.
    ///
    /// Acquires the Operations and Agent Profile catalogs sequentially.
    ///
    /// # Errors
    /// Catalog failures or corrupt Organization state.
    pub fn resolve_organization_team_dag_run_staffing(
        &self,
        organization_id: OrganizationId,
        run_workspace_id: WorkspaceId,
        team_id: Uuid,
        request_id: Uuid,
    ) -> Result<OrganizationTeamDagRunStaffingSnapshot, RuntimeError> {
        let (snapshot, sibling_teams) = {
            let catalog = self.catalog()?;
            let read = catalog.organization_team_staffing_snapshot_for_workspace(
                organization_id,
                run_workspace_id,
                team_id,
            )?;
            let snapshot = match read {
                OrganizationTeamStaffingRead::OrganizationNotFound => {
                    return Ok(OrganizationTeamDagRunStaffingSnapshot::OrganizationNotFound);
                }
                OrganizationTeamStaffingRead::ProjectMismatch => {
                    return Ok(OrganizationTeamDagRunStaffingSnapshot::ProjectMismatch);
                }
                OrganizationTeamStaffingRead::TeamNotFound => {
                    return Ok(OrganizationTeamDagRunStaffingSnapshot::TeamNotFound);
                }
                OrganizationTeamStaffingRead::TeamNotActive => {
                    return Ok(OrganizationTeamDagRunStaffingSnapshot::TeamNotActive);
                }
                OrganizationTeamStaffingRead::Ready(snapshot) => *snapshot,
            };
            let sibling_teams = match catalog.organization_ledger(organization_id) {
                Ok(ledger) => ledger.teams,
                Err(OrganizationError::Operations(error)) => return Err(error.into()),
                Err(_) => Vec::new(),
            };
            (snapshot, sibling_teams)
        };
        let OrganizationTeamStaffingSnapshot { organization, team } = snapshot;
        let mut profile_ids: BTreeSet<AgentProfileId> = team
            .members()
            .iter()
            .filter_map(TeamMemberRecord::profile_id)
            .filter_map(|id| AgentProfileId::from_uuid(id).ok())
            .collect();
        let leader = team.leadership().leader();
        if let Some(leader) = leader {
            profile_ids.insert(leader.profile_id);
        }
        profile_ids.insert(organization.orchestrator_profile_id());
        for sibling in &sibling_teams {
            if sibling.team().team_id() == team.team().team_id()
                || sibling.team().state() != TeamState::Active
            {
                continue;
            }
            for member in sibling.members() {
                if let Some(profile_id) = member
                    .profile_id()
                    .and_then(|id| AgentProfileId::from_uuid(id).ok())
                {
                    profile_ids.insert(profile_id);
                }
            }
        }
        let profiles = self.load_staffing_profiles(&profile_ids)?;

        let coordinator = match leader {
            Some(leader) if profiles.contains_key(&leader.profile_id) => Some((
                OrganizationStaffingCoordinatorKind::TeamLeader,
                leader.participation_id,
                leader.profile_id,
            )),
            _ if profiles.contains_key(&organization.orchestrator_profile_id()) => Some((
                OrganizationStaffingCoordinatorKind::Orchestrator,
                organization.orchestrator_participation_id(),
                organization.orchestrator_profile_id(),
            )),
            _ => None,
        };
        let Some((coordinator_kind, coordinator_participation_id, coordinator_profile_id)) =
            coordinator
        else {
            return Ok(OrganizationTeamDagRunStaffingSnapshot::CoordinatorRequired);
        };

        Ok(OrganizationTeamDagRunStaffingSnapshot::Ready(Box::new(
            staff_team(
                request_id,
                &organization,
                &team,
                &sibling_teams,
                &profiles,
                (
                    coordinator_kind,
                    coordinator_participation_id,
                    coordinator_profile_id,
                ),
            )?,
        )))
    }

    /// Durably bind a created `DagRun` to its Organization Team roster.
    ///
    /// # Errors
    /// Infrastructure failures; a drifted Team or conflicting binding is the
    /// inner error.
    pub fn bind_dag_run_organization_staffing(
        &self,
        command: &BindDagRunOrganizationStaffingCommand,
    ) -> OrganizationOutcome<DagRunOrganizationStaffingRecord> {
        split_organization_result(self.catalog()?.bind_dag_run_organization_staffing(command))
    }

    /// Team projection of one `DagRun` from either binding kind.
    ///
    /// # Errors
    /// Infrastructure failures.
    pub fn get_dag_run_team_ref(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Option<DagRunTeamRef>, RuntimeError> {
        Ok(self
            .catalog()?
            .get_dag_run_team_ref(workspace_id, dag_run_id)?)
    }

    /// Bulk Team projection of `DagRun`s in one run Workspace.
    ///
    /// # Errors
    /// Infrastructure failures.
    pub fn list_dag_run_team_refs(
        &self,
        workspace_id: WorkspaceId,
        dag_run_ids: &[Uuid],
    ) -> Result<std::collections::BTreeMap<Uuid, DagRunTeamRef>, RuntimeError> {
        Ok(self
            .catalog()?
            .list_dag_run_team_refs(workspace_id, dag_run_ids)?)
    }
}

/// Collect deterministic external peer candidates from other ACTIVE Teams in
/// the same Organization. Never includes the executing team's coordinator or
/// joined members (neither by participation nor by profile), and never mutates
/// `OrganizationTeamDagRunStaffing::roster`.
fn collect_external_peer_candidates(
    request_id: Uuid,
    team: &OrganizationTeamView,
    sibling_teams: &[OrganizationTeamView],
    coordinator_participation_id: WorkspaceParticipationId,
    coordinator_profile_id: AgentProfileId,
    profiles: &BTreeMap<AgentProfileId, HydratedStaffingProfile>,
) -> Vec<TeamDagRunMemberCandidate> {
    let mut seen_participations = BTreeSet::from([coordinator_participation_id]);
    let mut seen_profiles = BTreeSet::from([coordinator_profile_id]);
    for member in team.members() {
        seen_participations.insert(member.participation_id());
        if let Some(profile_id) = member
            .profile_id()
            .and_then(|id| AgentProfileId::from_uuid(id).ok())
        {
            seen_profiles.insert(profile_id);
        }
    }

    let mut external = Vec::new();
    for sibling in sibling_teams {
        if sibling.team().team_id() == team.team().team_id()
            || sibling.team().state() != TeamState::Active
        {
            continue;
        }
        for member in sibling.members() {
            let participation_id = member.participation_id();
            let Some(profile_id) = member
                .profile_id()
                .and_then(|id| AgentProfileId::from_uuid(id).ok())
            else {
                continue;
            };
            if !profiles.contains_key(&profile_id)
                || seen_participations.contains(&participation_id)
                || seen_profiles.contains(&profile_id)
            {
                continue;
            }
            seen_participations.insert(participation_id);
            seen_profiles.insert(profile_id);
            let raw = raw_candidate(
                request_id,
                participation_id,
                profile_id,
                member.role().map(str::to_owned),
                member.persona_skill_id().map(str::to_owned),
            );
            external.push(hydrate_staffing_candidate(raw, profiles));
        }
    }
    external
}

/// Staff every joined member except the coordinator as a Worker, with run
/// participant ids derived from the launch request.
fn staff_team(
    request_id: Uuid,
    organization: &OrganizationRecord,
    team: &OrganizationTeamView,
    sibling_teams: &[OrganizationTeamView],
    profiles: &BTreeMap<AgentProfileId, HydratedStaffingProfile>,
    (coordinator_kind, coordinator_participation_id, coordinator_profile_id): (
        OrganizationStaffingCoordinatorKind,
        WorkspaceParticipationId,
        AgentProfileId,
    ),
) -> Result<OrganizationTeamDagRunStaffing, RuntimeError> {
    let coordinator_raw = raw_candidate(
        request_id,
        coordinator_participation_id,
        coordinator_profile_id,
        member_role(team.members(), coordinator_participation_id),
        member_persona_skill_id(team.members(), coordinator_participation_id),
    );
    let mut roster = vec![OrganizationStaffingMember {
        participation_id: coordinator_participation_id,
        participant_id: coordinator_raw.participant_id,
        role: OrganizationStaffingRole::Coordinator,
    }];
    let mut active_members = Vec::with_capacity(team.members().len());
    for member in team.members() {
        let participation_id = member.participation_id();
        if participation_id == coordinator_participation_id {
            continue;
        }
        let profile_id = member
            .profile_id()
            .map(AgentProfileId::from_uuid)
            .transpose()
            .map_err(crate::profile_error_to_runtime)?
            .ok_or(RuntimeError::Conflict)?;
        let raw = raw_candidate(
            request_id,
            participation_id,
            profile_id,
            member.role().map(str::to_owned),
            member.persona_skill_id().map(str::to_owned),
        );
        roster.push(OrganizationStaffingMember {
            participation_id,
            participant_id: raw.participant_id,
            role: OrganizationStaffingRole::Worker,
        });
        active_members.push(hydrate_staffing_candidate(raw, profiles));
    }

    let external_workspace_participants = collect_external_peer_candidates(
        request_id,
        team,
        sibling_teams,
        coordinator_participation_id,
        coordinator_profile_id,
        profiles,
    );
    let team_leadership_revision = team.leadership().revision();
    let context = TeamDagRunStaffingContext {
        team_id: team.team().team_id(),
        team_name: team.team().name().to_owned(),
        team_purpose: team.team().purpose().to_owned(),
        leadership_revision: i64::try_from(team_leadership_revision)
            .map_err(|_| RuntimeError::InvalidInput)?,
        leader: hydrate_staffing_candidate(coordinator_raw, profiles),
        active_members,
        external_workspace_participants,
    };
    Ok(OrganizationTeamDagRunStaffing {
        context,
        organization_id: organization.organization_id(),
        coordinator_kind,
        coordinator_participation_id,
        team_revision: team.team().revision(),
        team_leadership_revision,
        organization_revision: organization.revision(),
        roster,
    })
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::path::PathBuf;

    use forge_domain::{TimestampMillis, WorkspaceId};
    use heterarchy_orchestration_operations::organization::{
        CreateOrganizationCommand, CreateOrganizationTeamCommand, OrganizationId,
        OrganizationStaffingRole, OrganizationTeamMemberInput, RetireOrganizationTeamCommand,
    };
    use heterarchy_orchestration_operations::{ScopeRegistrationCommand, WorkspaceProjectScope};
    use heterarchy_orchestration_sessions::{
        AgentProfileId, CliEngine, ExecutionPreference, test_postgres::TestPostgresSchema,
    };
    use uuid::Uuid;

    use super::OrganizationTeamDagRunStaffingSnapshot;
    use crate::{AgentProfileCreateCommand, OrchestrationRuntime};

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    struct TestRuntimeDir(PathBuf, TestPostgresSchema);

    impl TestRuntimeDir {
        fn new(label: &str) -> TestResult<Self> {
            let base = std::fs::canonicalize(std::env::temp_dir())?;
            let path = base.join(format!("org-staffing-{label}-{}", Uuid::now_v7()));
            std::fs::create_dir(&path)?;
            let pg_schema = TestPostgresSchema::create()?;
            Ok(Self(path, pg_schema))
        }

        fn database_url(&self) -> &str {
            self.1.database_url()
        }
    }

    impl Drop for TestRuntimeDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn create_profile(
        runtime: &OrchestrationRuntime,
        name: &str,
        engine: CliEngine,
        model: &str,
    ) -> TestResult<AgentProfileId> {
        let preference = ExecutionPreference::new(
            engine,
            model.to_owned(),
            Some("high".to_owned()),
            vec![],
            None,
        )?;
        let summary = runtime.create_agent_profile_with_execution_preference(
            AgentProfileCreateCommand {
                request_id: Uuid::now_v7(),
                stable_name: name.to_owned(),
                display_name: name.to_owned(),
                preferred_model: Some(model.to_owned()),
                preferred_reasoning: Some("high".to_owned()),
                persona_skill_id: None,
                base_capabilities: vec!["analysis".to_owned()],
                created_at_ms: 1_000,
            },
            Some(preference),
        )?;
        Ok(AgentProfileId::from_uuid(summary.profile.profile_id)?)
    }

    fn register_workspace(runtime: &OrchestrationRuntime) -> TestResult<WorkspaceId> {
        let workspace_id = Uuid::now_v7();
        let scope = WorkspaceProjectScope::new(
            workspace_id,
            Uuid::now_v7(),
            1,
            1,
            format!("file:///org-staffing-{workspace_id}"),
        )?;
        runtime.register_workspace_scope(&ScopeRegistrationCommand::new(
            Uuid::now_v7(),
            0,
            scope,
            1_000,
        )?)?;
        Ok(WorkspaceId::from_uuid(workspace_id))
    }

    fn create_team(
        runtime: &OrchestrationRuntime,
        org_id: OrganizationId,
        name: &str,
        members: &[(AgentProfileId, &str)],
        observed_at_ms: i64,
    ) -> TestResult<(Uuid, u64)> {
        let team_id = Uuid::now_v7();
        let team = runtime
            .create_organization_team(&CreateOrganizationTeamCommand {
                request_id: Uuid::now_v7(),
                organization_id: org_id,
                team_id,
                name: name.to_owned(),
                purpose: format!("{name} purpose"),
                max_members: 4,
                members: members
                    .iter()
                    .map(|(profile_id, role)| OrganizationTeamMemberInput {
                        profile_id: *profile_id,
                        role: Some((*role).to_owned()),
                        persona_skill_id: None,
                    })
                    .collect(),
                observed_at: TimestampMillis::new(observed_at_ms)?,
            })??
            .team;
        Ok((team_id, team.team().revision()))
    }

    struct MultiTeamFixture {
        _dir: TestRuntimeDir,
        runtime: OrchestrationRuntime,
        workspace_id: WorkspaceId,
        org_id: OrganizationId,
        alpha_team_id: Uuid,
        orchestrator: AgentProfileId,
        alpha_members: [AgentProfileId; 2],
        sibling_peers: [AgentProfileId; 2],
        retired_peers: [AgentProfileId; 2],
    }

    fn seed_multi_team_org() -> TestResult<MultiTeamFixture> {
        let dir = TestRuntimeDir::new("sibling-peers")?;
        let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
        let workspace_id = register_workspace(&runtime)?;
        let org_id = OrganizationId::from_uuid(Uuid::now_v7())?;

        let orchestrator =
            create_profile(&runtime, "org-orch", CliEngine::Claude, "claude-opus-5-5")?;
        let alpha_1 = create_profile(&runtime, "alpha-1", CliEngine::Claude, "claude-sonnet-5-5")?;
        let alpha_2 = create_profile(&runtime, "alpha-2", CliEngine::Agy, "gemini-4-carbon")?;
        let beta_peer_1 =
            create_profile(&runtime, "beta-peer-1", CliEngine::Agy, "gemini-4-hydrogen")?;
        let beta_peer_2 = create_profile(
            &runtime,
            "beta-peer-2",
            CliEngine::Claude,
            "claude-fable-5-2",
        )?;
        let retired_peer_1 =
            create_profile(&runtime, "retired-peer-1", CliEngine::Codex, "gpt-6.2-sol")?;
        let retired_peer_2 = create_profile(
            &runtime,
            "retired-peer-2",
            CliEngine::Codex,
            "gpt-6.2-astra",
        )?;

        runtime.create_organization(&CreateOrganizationCommand {
            request_id: Uuid::now_v7(),
            organization_id: org_id,
            workspace_id,
            display_name: "Sky Quant".to_owned(),
            purpose: "Multi-team quant research".to_owned(),
            orchestrator_profile_id: orchestrator,
            observed_at: TimestampMillis::new(1_000)?,
        })??;

        let (alpha_team_id, _) = create_team(
            &runtime,
            org_id,
            "Research",
            &[(alpha_1, "Macro"), (alpha_2, "Micro")],
            2_000,
        )?;
        create_team(
            &runtime,
            org_id,
            "Risk",
            &[
                (beta_peer_1, "Underwriter"),
                (beta_peer_2, "Loss Controller"),
            ],
            3_000,
        )?;
        let (retired_team_id, retired_rev) = create_team(
            &runtime,
            org_id,
            "Retired",
            &[(retired_peer_1, "Legacy 1"), (retired_peer_2, "Legacy 2")],
            4_000,
        )?;
        runtime.retire_organization_team(&RetireOrganizationTeamCommand {
            request_id: Uuid::now_v7(),
            organization_id: org_id,
            team_id: retired_team_id,
            expected_team_revision: retired_rev,
            observed_at: TimestampMillis::new(5_000)?,
        })??;

        Ok(MultiTeamFixture {
            _dir: dir,
            runtime,
            workspace_id,
            org_id,
            alpha_team_id,
            orchestrator,
            alpha_members: [alpha_1, alpha_2],
            sibling_peers: [beta_peer_1, beta_peer_2],
            retired_peers: [retired_peer_1, retired_peer_2],
        })
    }

    #[test]
    fn resolve_organization_staffing_populates_sibling_peers_without_mutating_bound_roster()
    -> TestResult {
        let fx = seed_multi_team_org()?;
        let request_id = Uuid::now_v7();
        let OrganizationTeamDagRunStaffingSnapshot::Ready(staffing) =
            fx.runtime.resolve_organization_team_dag_run_staffing(
                fx.org_id,
                fx.workspace_id,
                fx.alpha_team_id,
                request_id,
            )?
        else {
            return Err("expected Ready organization staffing".into());
        };

        // Bound roster invariant: strictly coordinator + executing team's 2 joined workers.
        assert_eq!(staffing.roster.len(), 3);
        assert_eq!(
            staffing
                .roster
                .iter()
                .filter(|m| m.role == OrganizationStaffingRole::Coordinator)
                .count(),
            1
        );
        assert_eq!(
            staffing
                .roster
                .iter()
                .filter(|m| m.role == OrganizationStaffingRole::Worker)
                .count(),
            2
        );

        // External candidates contain only active sibling peers with hydrated preferences.
        let external_profiles: Vec<AgentProfileId> = staffing
            .context
            .external_workspace_participants
            .iter()
            .filter_map(|cand| cand.profile_id)
            .collect();
        assert_eq!(external_profiles.len(), fx.sibling_peers.len());
        for expected in fx.sibling_peers {
            assert!(external_profiles.contains(&expected));
        }
        for excluded in [fx.orchestrator]
            .into_iter()
            .chain(fx.alpha_members)
            .chain(fx.retired_peers)
        {
            assert!(!external_profiles.contains(&excluded));
        }
        for ext in &staffing.context.external_workspace_participants {
            assert!(ext.execution_preference.is_some());
            assert!(
                !staffing
                    .roster
                    .iter()
                    .any(|member| member.participant_id == ext.participant_id)
            );
        }

        // Deterministic across repeated resolution for the same launch request.
        let OrganizationTeamDagRunStaffingSnapshot::Ready(replayed) =
            fx.runtime.resolve_organization_team_dag_run_staffing(
                fx.org_id,
                fx.workspace_id,
                fx.alpha_team_id,
                request_id,
            )?
        else {
            return Err("expected deterministic Ready organization staffing".into());
        };
        assert_eq!(
            staffing.context.external_workspace_participants,
            replayed.context.external_workspace_participants
        );
        Ok(())
    }
}

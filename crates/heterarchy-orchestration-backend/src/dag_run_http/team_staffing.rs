//! Organization Team -> `DagRun` Coordinator / Worker / Independent Verifier staffing.
//!
//! Two Team kinds staff a run: a legacy Workspace Team (session-bound
//! leadership) and a native Organization Team (profile-first, chosen by the
//! Organization registry and never falling back to legacy leadership).

use std::collections::BTreeSet;

use axum::http::StatusCode;
use forge_domain::WorkspaceId;
use heterarchy_contracts::StaffingPolicyKind;
use heterarchy_orchestration_operations::organization::{
    DagRunTeamRef, OrganizationId, OrganizationStaffingCoordinatorKind,
};
use heterarchy_orchestration_operations::{DagRunRoleKind, MAX_DAG_RUN_ROSTER_NAME_BYTES};
use heterarchy_orchestration_runtime::dag_run_autonomous::{
    BenchmarkModelSpec, ModelAffinityRole, ModelCatalog, clamp_utf8_text, find_benchmark_model_in,
    is_excluded_benchmark_model_id_in, is_provider_usable, migrate_retired_benchmark_model_id_in,
    select_diverse_role_specialist,
};
use heterarchy_orchestration_runtime::execution_supervisor::CliExecutableResolver;
use heterarchy_orchestration_runtime::organization::{
    OrganizationTeamDagRunStaffing, OrganizationTeamDagRunStaffingSnapshot,
};
use heterarchy_orchestration_runtime::{
    TeamDagRunMemberCandidate, TeamDagRunStaffingContext, TeamDagRunStaffingSnapshot,
};
use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine};
use uuid::Uuid;

use super::error_mapping::DagRunReply;
use super::persona_charter::append_persona_charter;
use crate::wire::dag_run::DagRunErrorResponse;
use crate::{ApiError, BackendState};

/// Durable legacy Workspace Team binding persisted once the `DagRun` is created.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LegacyTeamBinding {
    pub(super) team_id: Uuid,
    pub(super) leader_participant_id: Uuid,
    pub(super) leadership_revision: i64,
    pub(super) leader_profile_id: Option<AgentProfileId>,
}

/// The one Team binding a launched `DagRun` records: legacy or Organization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum TeamBindingInput {
    Legacy(LegacyTeamBinding),
    Organization {
        staffing: Box<OrganizationTeamDagRunStaffing>,
        coordinator_profile_id: Option<AgentProfileId>,
    },
}

impl TeamBindingInput {
    pub(super) fn team_ref(&self) -> DagRunTeamRef {
        match self {
            Self::Legacy(binding) => DagRunTeamRef {
                team_id: binding.team_id,
                organization_id: None,
            },
            Self::Organization { staffing, .. } => DagRunTeamRef {
                team_id: staffing.context.team_id,
                organization_id: Some(staffing.organization_id.into_uuid()),
            },
        }
    }

    pub(super) fn coordinator_participant_id(&self) -> Uuid {
        match self {
            Self::Legacy(binding) => binding.leader_participant_id,
            Self::Organization { staffing, .. } => staffing.context.leader.participant_id,
        }
    }

    pub(super) const fn coordinator_profile_id(&self) -> Option<AgentProfileId> {
        match self {
            Self::Legacy(binding) => binding.leader_profile_id,
            Self::Organization {
                coordinator_profile_id,
                ..
            } => *coordinator_profile_id,
        }
    }
}

/// One Team-staffed non-Coordinator slot ready for `DagRun` bootstrap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TeamSeededSlot {
    pub(super) roster_name: String,
    pub(super) role_kind: DagRunRoleKind,
    pub(super) provider: CliEngine,
    pub(super) model_id: String,
    pub(super) effect: String,
    pub(super) objective: String,
    pub(super) bound_profile_id: Option<AgentProfileId>,
    pub(super) bound_participant_id: Option<Uuid>,
}

/// Output of resolving an Organization Team for `POST .../dag-runs/launch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ResolvedTeamStaffing {
    pub(super) binding: TeamBindingInput,
    pub(super) coordinator_provider: CliEngine,
    pub(super) coordinator_model_id: String,
    pub(super) coordinator_effect: String,
    pub(super) coordinator_objective_override: Option<String>,
    pub(super) seeded_slots: Vec<TeamSeededSlot>,
    pub(super) sole_leader_team_note: Option<String>,
}

pub(super) struct TeamStaffingInputs<'a> {
    pub(super) workspace_id: WorkspaceId,
    pub(super) team_id: Uuid,
    pub(super) explicit_staffing: Option<StaffingPolicyKind>,
    pub(super) has_manual_agent_slots: bool,
    pub(super) catalog: &'a ModelCatalog,
    pub(super) resolver: &'a CliExecutableResolver,
    pub(super) combined_excluded: &'a [String],
    pub(super) available_providers: &'a BTreeSet<CliEngine>,
}

type TeamStaffingResult<T> = Result<Result<ResolvedTeamStaffing, DagRunReply<T>>, ApiError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TeamCoordinatorRole {
    /// Confirmed `ACTIVE` Team Leader (preserving `MERIT_SELECTED` governance).
    ActiveTeamLeader,
    /// `Team-Orchestrator` coordinating a `LEADERLESS` team until leadership is established.
    LeaderlessOrchestrator,
}

impl TeamCoordinatorRole {
    const fn roster_label(self) -> &'static str {
        match self {
            Self::ActiveTeamLeader => "ACTIVE Team Leader",
            Self::LeaderlessOrchestrator => "Team-Orchestrator (LEADERLESS team)",
        }
    }
}

pub(super) async fn resolve_team_staffing<T>(
    state: &BackendState,
    inputs: &TeamStaffingInputs<'_>,
) -> TeamStaffingResult<T> {
    let workspace_id = inputs.workspace_id;
    let team_id = inputs.team_id;
    let snapshot = state
        .run_catalog(move |runtime| {
            runtime.resolve_team_dag_run_staffing_snapshot(workspace_id, team_id)
        })
        .await?;

    let context = match snapshot {
        TeamDagRunStaffingSnapshot::TeamNotFound => return Err(ApiError::NotFound),
        TeamDagRunStaffingSnapshot::TeamNotActive => {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::CONFLICT,
                DagRunErrorResponse::permanent(
                    "TEAM_NOT_ACTIVE",
                    "Organization Team is retired and cannot staff new DAG runs",
                ),
            )));
        }
        TeamDagRunStaffingSnapshot::LeadershipRequired => {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::CONFLICT,
                DagRunErrorResponse::permanent(
                    "TEAM_LEADERSHIP_REQUIRED",
                    "Organization Team DAG launch requires confirmed Team or Workspace leadership",
                ),
            )));
        }
        TeamDagRunStaffingSnapshot::Ready(ctx) => *ctx,
    };

    Ok(build_staffing_from_context(
        &context,
        inputs,
        TeamCoordinatorRole::ActiveTeamLeader,
        |leader_profile_id| {
            TeamBindingInput::Legacy(LegacyTeamBinding {
                team_id: context.team_id,
                leader_participant_id: context.leader.participant_id,
                leadership_revision: context.leadership_revision,
                leader_profile_id,
            })
        },
    ))
}

/// 404 for a staffing Organization that does not exist, is archived or is not
/// linked to any Workspace (it has no governance authority).
pub(super) fn organization_not_found_rejection<T>() -> DagRunReply<T> {
    DagRunReply::DomainRejected(
        StatusCode::NOT_FOUND,
        DagRunErrorResponse::permanent(
            "ORGANIZATION_NOT_FOUND",
            "native Organization does not exist or is not active",
        ),
    )
}

/// 409 for an ACTIVE staffing Organization linked to another Workspace.
pub(super) fn organization_project_mismatch_rejection<T>() -> DagRunReply<T> {
    DagRunReply::DomainRejected(
        StatusCode::CONFLICT,
        DagRunErrorResponse::permanent(
            "ORGANIZATION_PROJECT_MISMATCH",
            "native Organization is not linked to the run Workspace",
        ),
    )
}

/// Staff a launch from a native Organization Team. Every joined member is a
/// staffing candidate; the coordinator is the ACTIVE Team Leader, otherwise
/// the Orchestrator.
pub(super) async fn resolve_organization_team_staffing<T>(
    state: &BackendState,
    inputs: &TeamStaffingInputs<'_>,
    organization_id: OrganizationId,
    request_id: Uuid,
) -> TeamStaffingResult<T> {
    let team_id = inputs.team_id;
    let run_workspace_id = inputs.workspace_id;
    let snapshot = state
        .run_catalog(move |runtime| {
            runtime.resolve_organization_team_dag_run_staffing(
                organization_id,
                run_workspace_id,
                team_id,
                request_id,
            )
        })
        .await?;
    let staffing = match snapshot {
        OrganizationTeamDagRunStaffingSnapshot::OrganizationNotFound => {
            return Ok(Err(organization_not_found_rejection()));
        }
        OrganizationTeamDagRunStaffingSnapshot::ProjectMismatch => {
            return Ok(Err(organization_project_mismatch_rejection()));
        }
        OrganizationTeamDagRunStaffingSnapshot::TeamNotFound => return Err(ApiError::NotFound),
        OrganizationTeamDagRunStaffingSnapshot::TeamNotActive => {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::CONFLICT,
                DagRunErrorResponse::permanent(
                    "TEAM_NOT_ACTIVE",
                    "Organization Team is retired and cannot staff new DAG runs",
                ),
            )));
        }
        OrganizationTeamDagRunStaffingSnapshot::CoordinatorRequired => {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::CONFLICT,
                DagRunErrorResponse::permanent(
                    "ORGANIZATION_COORDINATOR_REQUIRED",
                    "Organization Team has neither an active Team Leader nor a resolvable Orchestrator",
                ),
            )));
        }
        OrganizationTeamDagRunStaffingSnapshot::Ready(staffing) => staffing,
    };
    let coordinator_role = match staffing.coordinator_kind {
        OrganizationStaffingCoordinatorKind::TeamLeader => TeamCoordinatorRole::ActiveTeamLeader,
        OrganizationStaffingCoordinatorKind::Orchestrator => {
            TeamCoordinatorRole::LeaderlessOrchestrator
        }
    };
    Ok(build_staffing_from_context(
        &staffing.context,
        inputs,
        coordinator_role,
        |coordinator_profile_id| TeamBindingInput::Organization {
            staffing: staffing.clone(),
            coordinator_profile_id,
        },
    ))
}

fn build_staffing_from_context<T>(
    context: &TeamDagRunStaffingContext,
    inputs: &TeamStaffingInputs<'_>,
    coordinator_role: TeamCoordinatorRole,
    binding_for: impl FnOnce(Option<AgentProfileId>) -> TeamBindingInput,
) -> Result<ResolvedTeamStaffing, DagRunReply<T>> {
    let mut used_models = BTreeSet::new();
    let mut used_providers = BTreeSet::new();
    let leader_resolved = resolve_candidate_model(
        &context.leader,
        ModelAffinityRole::Coordinator,
        1,
        inputs,
        &used_models,
        &used_providers,
    )?;
    used_models.insert(leader_resolved.model_id.clone());
    used_providers.insert(leader_resolved.provider);

    let binding = binding_for(leader_resolved.reusable_profile_id);

    let should_seed_team_roster = !inputs.has_manual_agent_slots
        && inputs.explicit_staffing != Some(StaffingPolicyKind::Auto)
        && !context.active_members.is_empty();

    if !should_seed_team_roster {
        let note = Some(append_persona_charter(
            build_sole_coordinator_team_note(
                &context.team_name,
                &context.team_purpose,
                coordinator_role,
            ),
            &context.leader,
        ));
        return Ok(ResolvedTeamStaffing {
            binding,
            coordinator_provider: leader_resolved.provider,
            coordinator_model_id: leader_resolved.model_id,
            coordinator_effect: leader_resolved.effect,
            coordinator_objective_override: None,
            seeded_slots: Vec::new(),
            sole_leader_team_note: note,
        });
    }

    let peer_descriptors = build_worker_roster_descriptors(&context.active_members);
    let team_roster_summary =
        format_team_roster_summary(coordinator_role, &peer_descriptors, "verifier-1");
    let seeded_slots = seed_workers_and_verifier(
        context,
        inputs,
        &leader_resolved,
        &peer_descriptors,
        &team_roster_summary,
    )?;
    let coordinator_objective_override = Some(append_persona_charter(
        build_coordinator_roundtable_objective(
            &context.team_name,
            &context.team_purpose,
            coordinator_role,
            &team_roster_summary,
        ),
        &context.leader,
    ));
    Ok(ResolvedTeamStaffing {
        binding,
        coordinator_provider: leader_resolved.provider,
        coordinator_model_id: leader_resolved.model_id,
        coordinator_effect: leader_resolved.effect,
        coordinator_objective_override,
        seeded_slots,
        sole_leader_team_note: None,
    })
}

fn seed_workers_and_verifier<T>(
    context: &TeamDagRunStaffingContext,
    inputs: &TeamStaffingInputs<'_>,
    leader_resolved: &ResolvedCandidateModel,
    peer_descriptors: &[(String, String)],
    team_roster_summary: &str,
) -> Result<Vec<TeamSeededSlot>, DagRunReply<T>> {
    let mut seeded = Vec::with_capacity(context.active_members.len() + 1);
    let mut worker_models = BTreeSet::new();
    let mut worker_providers = BTreeSet::new();
    let mut worker_profile_ids = BTreeSet::new();
    let mut worker_participant_ids = BTreeSet::new();
    worker_models.insert(leader_resolved.model_id.clone());
    worker_providers.insert(leader_resolved.provider);
    if let Some(pid) = leader_resolved
        .reusable_profile_id
        .or(context.leader.profile_id)
    {
        worker_profile_ids.insert(pid);
    }

    for (idx, member) in context.active_members.iter().enumerate() {
        let ordinal = idx.saturating_add(1);
        let resolved = resolve_candidate_model(
            member,
            ModelAffinityRole::Worker,
            ordinal,
            inputs,
            &worker_models,
            &worker_providers,
        )?;
        worker_models.insert(resolved.model_id.clone());
        worker_providers.insert(resolved.provider);
        worker_participant_ids.insert(member.participant_id);
        if let Some(pid) = resolved.reusable_profile_id {
            worker_profile_ids.insert(pid);
        }
        let (roster_name, role_desc) = peer_descriptors.get(idx).cloned().unwrap_or_else(|| {
            (
                clamp_utf8_text(&format!("worker-{ordinal}"), MAX_DAG_RUN_ROSTER_NAME_BYTES),
                member
                    .team_role
                    .as_deref()
                    .unwrap_or("specialist")
                    .to_owned(),
            )
        });
        let other_peer_handles: Vec<String> = peer_descriptors
            .iter()
            .filter(|(name, _)| name != &roster_name)
            .map(|(name, _)| name.clone())
            .collect();
        let objective = append_persona_charter(
            build_worker_roundtable_objective(
                &context.team_name,
                &context.team_purpose,
                &roster_name,
                &role_desc,
                team_roster_summary,
                &other_peer_handles,
            ),
            member,
        );
        seeded.push(TeamSeededSlot {
            roster_name,
            role_kind: DagRunRoleKind::Worker,
            provider: resolved.provider,
            model_id: resolved.model_id,
            effect: resolved.effect,
            objective,
            bound_profile_id: resolved.reusable_profile_id,
            bound_participant_id: Some(member.participant_id),
        });
    }

    let verifier_slot = pick_independent_verifier(
        context,
        inputs,
        &worker_models,
        &worker_providers,
        &worker_profile_ids,
        &worker_participant_ids,
    )?;
    seeded.push(verifier_slot);
    Ok(seeded)
}

fn build_worker_roster_descriptors(
    active_members: &[TeamDagRunMemberCandidate],
) -> Vec<(String, String)> {
    active_members
        .iter()
        .enumerate()
        .map(|(idx, member)| {
            let ordinal = idx.saturating_add(1);
            let roster_name =
                clamp_utf8_text(&format!("worker-{ordinal}"), MAX_DAG_RUN_ROSTER_NAME_BYTES);
            let role_desc = member
                .team_role
                .as_deref()
                .map(str::trim)
                .filter(|role| !role.is_empty())
                .unwrap_or("specialist")
                .to_owned();
            (roster_name, role_desc)
        })
        .collect()
}

fn format_team_roster_summary(
    coordinator_role: TeamCoordinatorRole,
    peer_descriptors: &[(String, String)],
    verifier_roster_name: &str,
) -> String {
    let mut parts = Vec::with_capacity(peer_descriptors.len().saturating_add(2));
    parts.push(format!(
        "`coordinator` ({})",
        coordinator_role.roster_label()
    ));
    for (roster_name, role_desc) in peer_descriptors {
        parts.push(format!("`{roster_name}` ({role_desc})"));
    }
    parts.push(format!("`{verifier_roster_name}` (independent verifier)"));
    parts.join(", ")
}

fn build_sole_coordinator_team_note(
    team_name: &str,
    team_purpose: &str,
    coordinator_role: TeamCoordinatorRole,
) -> String {
    format!(
        "[Organization Team: {team_name} — {team_purpose}]\n\
         Authority: You are acting as the {}.\n\
         Upon completion, emit two separated external JSON fences: `org-executive-report` (keys: summary, decisionRequest, riskAndStatus, consensusReached) and `org-peer-handoffs` (JSON array of PEER_HANDOFF / PEER_REJECTION packets, or `[]` if none).",
        coordinator_role.roster_label()
    )
}

fn build_coordinator_roundtable_objective(
    team_name: &str,
    team_purpose: &str,
    coordinator_role: TeamCoordinatorRole,
    team_roster_summary: &str,
) -> String {
    let authority_line = match coordinator_role {
        TeamCoordinatorRole::ActiveTeamLeader => format!(
            "You are `coordinator` acting as the ACTIVE Team Leader (MERIT_SELECTED) of Organization Team '{team_name}' ({team_purpose})."
        ),
        TeamCoordinatorRole::LeaderlessOrchestrator => format!(
            "You are `coordinator` acting as the Team-Orchestrator coordinating LEADERLESS Organization Team '{team_name}' ({team_purpose}) until team leadership is established."
        ),
    };
    format!(
        "{authority_line}\n\
         Team roster: {team_roster_summary}.\n\
         Hybrid Round-Table Protocol:\n\
         1. Stage 0 (Kickoff Framing): Align scope, slice boundaries, and peer cross-check focus for all teammates without mutating workspace files yourself.\n\
         2. Stage 1-2 (All-Member Drafts & Peer Mention Round-Table): Every active teammate delivers a specialist draft and resolves peer `@<handle>` critiques before independent verification.\n\
         3. Stage 3 (Team Convergence & Audience-Separated External Output): Once verification passes, synthesize the team's final consensus into two strictly separated JSON fences — `org-executive-report` (executive/CEO summary, decisionRequest, riskAndStatus, consensusReached) and `org-peer-handoffs` (JSON array of PEER_HANDOFF / PEER_REJECTION packets for peer teams, or `[]` when none)."
    )
}

fn build_worker_roundtable_objective(
    team_name: &str,
    team_purpose: &str,
    roster_name: &str,
    role_desc: &str,
    team_roster_summary: &str,
    other_peer_handles: &[String],
) -> String {
    if other_peer_handles.is_empty() {
        return format!(
            "You are `{roster_name}` ({role_desc}) in Organization Team '{team_name}' ({team_purpose}).\n\
             Team roster: {team_roster_summary}.\n\
             Stage 1 (Specialist Draft): Execute your specialist slice completely, state concrete outputs, key assumptions, and risks clearly, and address `coordinator` with `@` plus its handle if any unresolved tension requires alignment before independent verification."
        );
    }
    let peers_csv = other_peer_handles
        .iter()
        .map(|handle| format!("`{handle}`"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "You are `{roster_name}` ({role_desc}) in Organization Team '{team_name}' ({team_purpose}).\n\
         Team roster: {team_roster_summary}.\n\
         Stage 1 (Specialist Draft): Execute your specialist slice completely so every active teammate participates.\n\
         Stage 2 (Intra-Team Peer Mention Round-Table): After your draft, explicitly mention relevant peer handle(s) ({peers_csv}) and/or `coordinator` by prefixing their handle with `@` to cross-check assumptions, validate interfaces, or resolve tensions. When woken in a reactive follow-up round, address each peer critique directly, refine your output if warranted, and converge concisely."
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ExternalVerifierModelFit {
    FallbackOrUnavailable,
    UsableSharedModel,
    UsableDistinctModel,
    UsableDistinctProviderAndModel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ExternalVerifierRank {
    profile_distinct: bool,
    model_fit: ExternalVerifierModelFit,
}

struct RankedExternalVerifier<'a> {
    rank: ExternalVerifierRank,
    candidate: &'a TeamDagRunMemberCandidate,
    explicit: Option<ResolvedCandidateModel>,
}

fn select_best_external_verifier_candidate<'a>(
    context: &'a TeamDagRunStaffingContext,
    inputs: &TeamStaffingInputs<'_>,
    worker_models: &BTreeSet<String>,
    worker_providers: &BTreeSet<CliEngine>,
    worker_profile_ids: &BTreeSet<AgentProfileId>,
    worker_participant_ids: &BTreeSet<Uuid>,
) -> Option<(
    &'a TeamDagRunMemberCandidate,
    Option<ResolvedCandidateModel>,
)> {
    let mut best: Option<RankedExternalVerifier<'a>> = None;
    for candidate in &context.external_workspace_participants {
        if worker_participant_ids.contains(&candidate.participant_id)
            || candidate.participant_id == context.leader.participant_id
        {
            continue;
        }
        let explicit =
            resolve_candidate_explicit_model(candidate, ModelAffinityRole::Verifier, inputs);
        let model_fit = match explicit.as_ref() {
            Some(model) if is_provider_usable(model.provider, inputs.available_providers) => {
                if !worker_models.contains(&model.model_id)
                    && !worker_providers.contains(&model.provider)
                {
                    ExternalVerifierModelFit::UsableDistinctProviderAndModel
                } else if !worker_models.contains(&model.model_id) {
                    ExternalVerifierModelFit::UsableDistinctModel
                } else {
                    ExternalVerifierModelFit::UsableSharedModel
                }
            }
            _ => ExternalVerifierModelFit::FallbackOrUnavailable,
        };
        let rank = ExternalVerifierRank {
            profile_distinct: candidate
                .profile_id
                .is_none_or(|pid| !worker_profile_ids.contains(&pid)),
            model_fit,
        };
        if best.as_ref().is_none_or(|current| rank > current.rank) {
            best = Some(RankedExternalVerifier {
                rank,
                candidate,
                explicit,
            });
        }
    }
    best.map(|selected| (selected.candidate, selected.explicit))
}

fn pick_verifier_catalog_model<T>(
    inputs: &TeamStaffingInputs<'_>,
    worker_models: &BTreeSet<String>,
    worker_providers: &BTreeSet<CliEngine>,
) -> Result<ResolvedCandidateModel, DagRunReply<T>> {
    if worker_providers.len() >= 2
        && worker_providers
            .iter()
            .all(|provider| is_provider_usable(*provider, inputs.available_providers))
    {
        let mut aligned_unused: Vec<&BenchmarkModelSpec> = inputs
            .catalog
            .models
            .iter()
            .filter(|model| {
                worker_providers.contains(&model.provider)
                    && inputs.resolver.is_engine_enabled(model.provider)
                    && !is_excluded_benchmark_model_id_in(
                        inputs.catalog,
                        &model.id,
                        inputs.combined_excluded,
                    )
                    && !worker_models.contains(model.id.as_str())
            })
            .collect();
        aligned_unused.sort_by(|left, right| {
            right
                .role_affinity
                .score(ModelAffinityRole::Verifier)
                .cmp(&left.role_affinity.score(ModelAffinityRole::Verifier))
        });
        if let Some(chosen) = aligned_unused.first().copied() {
            let effect = chosen
                .clamp_effect(
                    chosen
                        .recommended_effects
                        .for_role(ModelAffinityRole::Verifier),
                )
                .to_owned();
            return Ok(ResolvedCandidateModel {
                provider: chosen.provider,
                model_id: chosen.id.clone(),
                effect,
                reusable_profile_id: None,
            });
        }
    }
    pick_allowed_catalog_model(
        ModelAffinityRole::Verifier,
        1,
        inputs,
        worker_models,
        worker_providers,
    )
}

fn pick_independent_verifier<T>(
    context: &TeamDagRunStaffingContext,
    inputs: &TeamStaffingInputs<'_>,
    worker_models: &BTreeSet<String>,
    worker_providers: &BTreeSet<CliEngine>,
    worker_profile_ids: &BTreeSet<AgentProfileId>,
    worker_participant_ids: &BTreeSet<Uuid>,
) -> Result<TeamSeededSlot, DagRunReply<T>> {
    let selected_external = select_best_external_verifier_candidate(
        context,
        inputs,
        worker_models,
        worker_providers,
        worker_profile_ids,
        worker_participant_ids,
    );
    let (external, resolved, bound_participant_id, bound_profile_id) =
        if let Some((ext, explicit_model)) = selected_external {
            let model = match explicit_model {
                Some(model) => model,
                None => pick_verifier_catalog_model(inputs, worker_models, worker_providers)?,
            };
            let safe_profile = model
                .reusable_profile_id
                .filter(|pid| !worker_profile_ids.contains(pid));
            (Some(ext), model, Some(ext.participant_id), safe_profile)
        } else {
            let picked = pick_verifier_catalog_model(inputs, worker_models, worker_providers)?;
            (None, picked, None, None)
        };
    let base_objective = format!(
        "Independently verify Organization Team '{}' deliverables and round-table consensus against acceptance criteria before convergence and settlement. Begin line 1 with `VERDICT: ACCEPTED` when all criteria pass, or `VERDICT: REJECTED` naming the specific worker handle(s) and actionable defects when repairs are required.",
        context.team_name
    );
    let objective = match external {
        Some(ext) => append_persona_charter(base_objective, ext),
        None => base_objective,
    };
    Ok(TeamSeededSlot {
        roster_name: "verifier-1".to_owned(),
        role_kind: DagRunRoleKind::Verifier,
        provider: resolved.provider,
        model_id: resolved.model_id,
        effect: resolved.effect,
        objective,
        bound_profile_id,
        bound_participant_id,
    })
}

struct ResolvedCandidateModel {
    provider: CliEngine,
    model_id: String,
    effect: String,
    reusable_profile_id: Option<AgentProfileId>,
}

fn resolve_candidate_explicit_model(
    candidate: &TeamDagRunMemberCandidate,
    role: ModelAffinityRole,
    inputs: &TeamStaffingInputs<'_>,
) -> Option<ResolvedCandidateModel> {
    if let Some(pref) = candidate.execution_preference.as_ref() {
        let engine = pref.cli_engine();
        let canonical = migrate_retired_benchmark_model_id_in(
            inputs.catalog,
            pref.preferred_model().trim(),
            Some(engine),
        );
        if !canonical.is_empty()
            && inputs.resolver.is_engine_enabled(engine)
            && !is_excluded_benchmark_model_id_in(
                inputs.catalog,
                &canonical,
                inputs.combined_excluded,
            )
        {
            let effect = pref
                .preferred_reasoning()
                .map_or_else(|| "high".to_owned(), str::to_owned);
            return Some(ResolvedCandidateModel {
                provider: engine,
                model_id: canonical,
                effect,
                reusable_profile_id: candidate.profile_id,
            });
        }
    }

    if let Some(raw_model) = candidate.preferred_model.as_deref()
        && let Some(spec) = find_benchmark_model_in(inputs.catalog, raw_model.trim(), None)
        && inputs.resolver.is_engine_enabled(spec.provider)
        && !is_excluded_benchmark_model_id_in(inputs.catalog, &spec.id, inputs.combined_excluded)
    {
        let effect = spec
            .clamp_effect(spec.recommended_effects.for_role(role))
            .to_owned();
        return Some(ResolvedCandidateModel {
            provider: spec.provider,
            model_id: spec.id.clone(),
            effect,
            reusable_profile_id: None,
        });
    }

    None
}

fn resolve_candidate_model<T>(
    candidate: &TeamDagRunMemberCandidate,
    role: ModelAffinityRole,
    ordinal: usize,
    inputs: &TeamStaffingInputs<'_>,
    used_models: &BTreeSet<String>,
    used_providers: &BTreeSet<CliEngine>,
) -> Result<ResolvedCandidateModel, DagRunReply<T>> {
    if let Some(explicit) = resolve_candidate_explicit_model(candidate, role, inputs) {
        return Ok(explicit);
    }

    pick_allowed_catalog_model(role, ordinal, inputs, used_models, used_providers)
}

fn pick_allowed_catalog_model<T>(
    role: ModelAffinityRole,
    ordinal: usize,
    inputs: &TeamStaffingInputs<'_>,
    used_models: &BTreeSet<String>,
    used_providers: &BTreeSet<CliEngine>,
) -> Result<ResolvedCandidateModel, DagRunReply<T>> {
    let mut allowed: Vec<&BenchmarkModelSpec> = inputs
        .catalog
        .models
        .iter()
        .filter(|model| {
            inputs.resolver.is_engine_enabled(model.provider)
                && !is_excluded_benchmark_model_id_in(
                    inputs.catalog,
                    &model.id,
                    inputs.combined_excluded,
                )
        })
        .collect();
    let usable: Vec<&BenchmarkModelSpec> = allowed
        .iter()
        .copied()
        .filter(|model| is_provider_usable(model.provider, inputs.available_providers))
        .collect();
    if !usable.is_empty() {
        allowed = usable;
    }
    allowed.sort_by(|left, right| {
        right
            .role_affinity
            .score(role)
            .cmp(&left.role_affinity.score(role))
    });
    let Some(chosen) =
        select_diverse_role_specialist(&allowed, role, ordinal.max(1), used_models, used_providers)
    else {
        return Err(DagRunReply::DomainRejected(
            StatusCode::UNPROCESSABLE_ENTITY,
            DagRunErrorResponse::permanent(
                "EXCLUDED_MODEL_FORBIDDEN",
                "no allowed active model remains for Organization Team staffing after exclusions and disabled CLI providers",
            ),
        ));
    };
    let effect = chosen
        .clamp_effect(chosen.recommended_effects.for_role(role))
        .to_owned();
    Ok(ResolvedCandidateModel {
        provider: chosen.provider,
        model_id: chosen.id.clone(),
        effect,
        reusable_profile_id: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coordinator_objective_distinguishes_merit_active_leader_from_leaderless_orchestrator() {
        let peers = [
            ("worker-1".to_owned(), "Systems Analyst".to_owned()),
            ("worker-2".to_owned(), "Design Reviewer".to_owned()),
        ];
        let leader_roster =
            format_team_roster_summary(TeamCoordinatorRole::ActiveTeamLeader, &peers, "verifier-1");
        let leader_obj = build_coordinator_roundtable_objective(
            "Core Product Team",
            "Deliver verified architecture specifications",
            TeamCoordinatorRole::ActiveTeamLeader,
            &leader_roster,
        );
        assert!(leader_obj.contains("ACTIVE Team Leader (MERIT_SELECTED)"));
        assert!(leader_obj.contains("org-executive-report"));
        assert!(leader_obj.contains("org-peer-handoffs"));
        assert!(!leader_obj.contains("```org-executive-report"));
        assert!(!leader_obj.contains("@verifier-1"));
        assert!(!leader_obj.contains("@worker-1"));

        let leaderless_roster = format_team_roster_summary(
            TeamCoordinatorRole::LeaderlessOrchestrator,
            &peers,
            "verifier-1",
        );
        let leaderless_obj = build_coordinator_roundtable_objective(
            "Core Product Team",
            "Deliver verified architecture specifications",
            TeamCoordinatorRole::LeaderlessOrchestrator,
            &leaderless_roster,
        );
        assert!(leaderless_obj.contains("Team-Orchestrator coordinating LEADERLESS"));
        assert!(!leaderless_obj.contains("ACTIVE Team Leader"));
    }

    #[test]
    fn worker_objective_prompts_stage1_draft_and_peer_mentions_without_premature_bootstrap_wakes() {
        let peers = vec![
            ("worker-1".to_owned(), "Researcher".to_owned()),
            ("worker-2".to_owned(), "Implementer".to_owned()),
            ("worker-3".to_owned(), "QA".to_owned()),
        ];
        let summary =
            format_team_roster_summary(TeamCoordinatorRole::ActiveTeamLeader, &peers, "verifier-1");
        let others = vec!["worker-2".to_owned(), "worker-3".to_owned()];
        let obj = build_worker_roundtable_objective(
            "Platform Team",
            "Ship reliable workflows",
            "worker-1",
            "Researcher",
            &summary,
            &others,
        );
        assert!(obj.contains("Stage 1 (Specialist Draft)"));
        assert!(obj.contains("Stage 2 (Intra-Team Peer Mention Round-Table)"));
        assert!(obj.contains("`worker-2`, `worker-3`"));
        assert!(obj.contains("`coordinator`"));
        assert!(!obj.contains("@verifier-1"));
        assert!(!obj.contains("@worker-2"));
        assert!(!obj.contains("@coordinator"));
    }

    fn candidate_with_pref(
        participant_seed: u128,
        profile_seed: u128,
        engine: CliEngine,
        model: &str,
        role: &str,
    ) -> Result<TeamDagRunMemberCandidate, Box<dyn std::error::Error>> {
        let profile_id = AgentProfileId::from_uuid(Uuid::from_u128(profile_seed))?;
        let preference = heterarchy_orchestration_sessions::ExecutionPreference::new(
            engine,
            model.to_owned(),
            Some("high".to_owned()),
            Vec::new(),
            None,
        )?;
        Ok(TeamDagRunMemberCandidate {
            participation_id: Some(Uuid::from_u128(participant_seed + 0x1000)),
            participant_id: Uuid::from_u128(participant_seed),
            profile_id: Some(profile_id),
            profile_name: Some(role.to_owned()),
            team_role: Some(role.to_owned()),
            persona_skill_id: None,
            execution_preference: Some(preference),
            preferred_model: Some(model.to_owned()),
            base_capabilities: vec!["analysis".to_owned()],
        })
    }

    fn bundled_catalog() -> Result<ModelCatalog, Box<dyn std::error::Error>> {
        Ok(
            heterarchy_orchestration_runtime::dag_run_autonomous::parse_and_validate_model_catalog(
                heterarchy_orchestration_runtime::dag_run_autonomous::BUNDLED_MODEL_CATALOG_TOML,
            )?,
        )
    }

    #[test]
    fn independent_verifier_prefers_unused_model_sibling_peer_over_codex_catalog_fallback()
    -> Result<(), Box<dyn std::error::Error>> {
        let catalog = bundled_catalog()?;
        let resolver = CliExecutableResolver::new();
        let available_providers =
            BTreeSet::from([CliEngine::Claude, CliEngine::Agy, CliEngine::Codex]);
        let inputs = TeamStaffingInputs {
            workspace_id: WorkspaceId::from_uuid(Uuid::from_u128(0xAA01)),
            team_id: Uuid::from_u128(0xAA02),
            explicit_staffing: None,
            has_manual_agent_slots: false,
            catalog: &catalog,
            resolver: &resolver,
            combined_excluded: &[],
            available_providers: &available_providers,
        };

        let leader = candidate_with_pref(1, 101, CliEngine::Claude, "claude-opus-5-5", "CEO")?;
        let worker = candidate_with_pref(2, 102, CliEngine::Agy, "gemini-4-carbon", "Strategist")?;
        let peer_same_model =
            candidate_with_pref(3, 103, CliEngine::Claude, "claude-opus-5-5", "Peer Same")?;
        let peer_unused_model = candidate_with_pref(
            4,
            104,
            CliEngine::Agy,
            "gemini-4-hydrogen",
            "Risk Underwriter",
        )?;

        let context = TeamDagRunStaffingContext {
            team_id: inputs.team_id,
            team_name: "Research Team".to_owned(),
            team_purpose: "Generate trading hypotheses".to_owned(),
            leadership_revision: 1,
            leader: leader.clone(),
            active_members: vec![worker],
            external_workspace_participants: vec![peer_same_model, peer_unused_model.clone()],
        };

        let staffing = build_staffing_from_context::<()>(
            &context,
            &inputs,
            TeamCoordinatorRole::ActiveTeamLeader,
            |leader_profile_id| {
                TeamBindingInput::Legacy(LegacyTeamBinding {
                    team_id: context.team_id,
                    leader_participant_id: leader.participant_id,
                    leadership_revision: 1,
                    leader_profile_id,
                })
            },
        )
        .map_err(|_| "staffing unexpectedly rejected")?;

        let verifier = staffing
            .seeded_slots
            .iter()
            .find(|slot| slot.role_kind == DagRunRoleKind::Verifier)
            .ok_or("missing verifier slot")?;
        assert_eq!(verifier.provider, CliEngine::Agy);
        assert_eq!(verifier.model_id, "gemini-4-hydrogen");
        assert_eq!(
            verifier.bound_participant_id,
            Some(peer_unused_model.participant_id)
        );
        assert_eq!(verifier.bound_profile_id, peer_unused_model.profile_id);
        Ok(())
    }

    #[test]
    fn single_team_multi_provider_org_keeps_verifier_within_configured_providers()
    -> Result<(), Box<dyn std::error::Error>> {
        let catalog = bundled_catalog()?;
        let resolver = CliExecutableResolver::new();
        let available_providers =
            BTreeSet::from([CliEngine::Claude, CliEngine::Agy, CliEngine::Codex]);
        let inputs = TeamStaffingInputs {
            workspace_id: WorkspaceId::from_uuid(Uuid::from_u128(0xBB01)),
            team_id: Uuid::from_u128(0xBB02),
            explicit_staffing: None,
            has_manual_agent_slots: false,
            catalog: &catalog,
            resolver: &resolver,
            combined_excluded: &[],
            available_providers: &available_providers,
        };

        let leader = candidate_with_pref(11, 201, CliEngine::Claude, "claude-opus-5-5", "Lead")?;
        let worker = candidate_with_pref(12, 202, CliEngine::Agy, "gemini-4-carbon", "Analyst")?;
        let context = TeamDagRunStaffingContext {
            team_id: inputs.team_id,
            team_name: "Solo Multi-Provider Team".to_owned(),
            team_purpose: "Run without sibling teams".to_owned(),
            leadership_revision: 1,
            leader: leader.clone(),
            active_members: vec![worker],
            external_workspace_participants: Vec::new(),
        };

        let staffing = build_staffing_from_context::<()>(
            &context,
            &inputs,
            TeamCoordinatorRole::ActiveTeamLeader,
            |leader_profile_id| {
                TeamBindingInput::Legacy(LegacyTeamBinding {
                    team_id: context.team_id,
                    leader_participant_id: leader.participant_id,
                    leadership_revision: 1,
                    leader_profile_id,
                })
            },
        )
        .map_err(|_| "staffing unexpectedly rejected")?;

        let verifier = staffing
            .seeded_slots
            .iter()
            .find(|slot| slot.role_kind == DagRunRoleKind::Verifier)
            .ok_or("missing verifier slot")?;
        assert!(
            matches!(verifier.provider, CliEngine::Claude | CliEngine::Agy),
            "expected verifier within configured Claude/Agy providers, got {:?}",
            verifier.provider
        );
        assert_ne!(verifier.model_id, "claude-opus-5-5");
        assert_ne!(verifier.model_id, "gemini-4-carbon");
        assert_eq!(verifier.bound_participant_id, None);
        assert_eq!(verifier.bound_profile_id, None);

        // Single-provider team still falls back to cross-provider catalog verification.
        let single_provider_worker =
            candidate_with_pref(13, 203, CliEngine::Claude, "claude-sonnet-5-5", "Analyst")?;
        let single_provider_ctx = TeamDagRunStaffingContext {
            team_id: inputs.team_id,
            team_name: "Single-Provider Team".to_owned(),
            team_purpose: "Verify cross-provider fallback".to_owned(),
            leadership_revision: 1,
            leader: leader.clone(),
            active_members: vec![single_provider_worker],
            external_workspace_participants: Vec::new(),
        };
        let single_resolved = build_staffing_from_context::<()>(
            &single_provider_ctx,
            &inputs,
            TeamCoordinatorRole::ActiveTeamLeader,
            |leader_profile_id| {
                TeamBindingInput::Legacy(LegacyTeamBinding {
                    team_id: single_provider_ctx.team_id,
                    leader_participant_id: leader.participant_id,
                    leadership_revision: 1,
                    leader_profile_id,
                })
            },
        )
        .map_err(|_| "single-provider staffing unexpectedly rejected")?;
        let single_verifier = single_resolved
            .seeded_slots
            .iter()
            .find(|slot| slot.role_kind == DagRunRoleKind::Verifier)
            .ok_or("missing single-provider verifier slot")?;
        assert_ne!(single_verifier.provider, CliEngine::Claude);
        Ok(())
    }
}

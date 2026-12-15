//! Organization Team -> `DagRun` Coordinator / Worker / Independent Verifier staffing.
//!
//! Two Team kinds staff a run: a legacy Workspace Team (session-bound
//! leadership) and a native Organization Team (profile-first, chosen by the
//! Organization registry and never falling back to legacy leadership).

use std::collections::BTreeSet;

use axum::http::StatusCode;
use forge_domain::WorkspaceId;
use heterarchy_contracts::StaffingPolicyKind;
use heterarchy_orchestration_operations::organization::{DagRunTeamRef, OrganizationId};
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
    Ok(build_staffing_from_context(
        &staffing.context,
        inputs,
        |coordinator_profile_id| TeamBindingInput::Organization {
            staffing: staffing.clone(),
            coordinator_profile_id,
        },
    ))
}

fn build_staffing_from_context<T>(
    context: &TeamDagRunStaffingContext,
    inputs: &TeamStaffingInputs<'_>,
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
            format!(
                "[Organization Team: {} — {}]",
                context.team_name, context.team_purpose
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

    let seeded_slots = seed_workers_and_verifier(context, inputs, &leader_resolved)?;
    let coordinator_objective_override = Some(append_persona_charter(
        format!(
            "Coordinate Organization Team '{}' ({}) across its assigned Workers and independent Verifier.",
            context.team_name, context.team_purpose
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
) -> Result<Vec<TeamSeededSlot>, DagRunReply<T>> {
    let mut seeded = Vec::with_capacity(context.active_members.len() + 1);
    let mut worker_models = BTreeSet::new();
    let mut worker_providers = BTreeSet::new();
    let mut worker_profile_ids = BTreeSet::new();
    let mut worker_participant_ids = BTreeSet::new();
    worker_models.insert(leader_resolved.model_id.clone());
    worker_providers.insert(leader_resolved.provider);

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
        let roster_name =
            clamp_utf8_text(&format!("worker-{ordinal}"), MAX_DAG_RUN_ROSTER_NAME_BYTES);
        let role_desc = member.team_role.as_deref().unwrap_or("team member");
        let objective = append_persona_charter(
            format!(
                "Execute assigned implementation slice as Organization Team '{}' ({role_desc}) worker @{roster_name}.",
                context.team_name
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

fn pick_independent_verifier<T>(
    context: &TeamDagRunStaffingContext,
    inputs: &TeamStaffingInputs<'_>,
    worker_models: &BTreeSet<String>,
    worker_providers: &BTreeSet<CliEngine>,
    worker_profile_ids: &BTreeSet<AgentProfileId>,
    worker_participant_ids: &BTreeSet<Uuid>,
) -> Result<TeamSeededSlot, DagRunReply<T>> {
    let external = context.external_workspace_participants.iter().find(|cand| {
        !worker_participant_ids.contains(&cand.participant_id)
            && cand.participant_id != context.leader.participant_id
    });
    let (resolved, bound_participant_id, bound_profile_id) = if let Some(ext) = external {
        let model = resolve_candidate_model(
            ext,
            ModelAffinityRole::Verifier,
            1,
            inputs,
            worker_models,
            worker_providers,
        )?;
        let safe_profile = model
            .reusable_profile_id
            .filter(|pid| !worker_profile_ids.contains(pid));
        (model, Some(ext.participant_id), safe_profile)
    } else {
        let picked = pick_allowed_catalog_model(
            ModelAffinityRole::Verifier,
            1,
            inputs,
            worker_models,
            worker_providers,
        )?;
        (picked, None, None)
    };
    let base_objective = format!(
        "Independently verify Organization Team '{}' changes before convergence and settlement.",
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

fn resolve_candidate_model<T>(
    candidate: &TeamDagRunMemberCandidate,
    role: ModelAffinityRole,
    ordinal: usize,
    inputs: &TeamStaffingInputs<'_>,
    used_models: &BTreeSet<String>,
    used_providers: &BTreeSet<CliEngine>,
) -> Result<ResolvedCandidateModel, DagRunReply<T>> {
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
            return Ok(ResolvedCandidateModel {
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
        return Ok(ResolvedCandidateModel {
            provider: spec.provider,
            model_id: spec.id.clone(),
            effect,
            reusable_profile_id: None,
        });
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

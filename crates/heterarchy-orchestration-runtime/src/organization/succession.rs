//! The successor-selection driver's runtime half: one durable step of a
//! Team, and the governance-turn executor around the Operations store.
//!
//! A turn runs in three parts so that the runner call, which may last
//! `TURN_TIMEOUT_MS`, holds nothing: `prepare_governance_turn` resolves the
//! actor's Profile and `ExecutionPreference`, applies the gates (Profile
//! lifecycle, retired or excluded model, engine/model compatibility,
//! provider enabled) and either skips the PENDING turn or claims it and
//! builds the read-only `CliRunRequest`; `run_governance_turn` calls the
//! runner with no lock or transaction; `record_governance_turn` hands the
//! raw reply, or the failure, to the store, which parses and records it.
//! The claim needs the prompt digest before the store hands out the token,
//! so the digest (SHA-256, `governance_prompt_digest`) covers the prompt
//! rendered with `TOKEN_PLACEHOLDER`. A run that never started releases
//! its turn instead of using an attempt.

mod prompts;
mod runner;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::path::Path;

use forge_domain::TimestampMillis;
use heterarchy_orchestration_operations::organization::governance::{
    ClaimOutcome, DispatchedTurn, OwnerDecisionReceipt, PendingTurn, ResolveOwnerDecisionRequest,
    SelectionOutcome, SuccessorStanding, SuccessorStep, TurnDispatch, TurnFailure, TurnRecorded,
    TurnScope, TurnSubjectKind, governance_prompt_digest,
};
use heterarchy_orchestration_operations::organization::{
    OrganizationError, OrganizationId, OrganizationTeamStaffingRead,
};
use heterarchy_orchestration_operations::{OperationsCatalog, OperationsError};
use heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set;
use heterarchy_orchestration_policy::organization_governance::succession::{
    MAX_OBLIGATION_STARS, MAX_TURNS_IN_FLIGHT, TURN_TIMEOUT_MS,
};
use heterarchy_orchestration_sessions::{
    AgentProfile, AgentProfileCatalog, AgentProfileLifecycleState, CliEngine, is_retired_model_id,
};
use uuid::Uuid;

use super::{OrganizationOutcome, split_organization_result};
use crate::dag_run_autonomous::model_catalog::{
    ModelCatalog, active_model_catalog, is_provider_model_compatible_in,
};
use crate::execution_supervisor::{
    CliExecutableResolver, CliRunRequest, LocalProcessRunner, RunnerApprovalMode, RunnerEnvContext,
    RunnerProvider,
};
use crate::{OrchestrationRuntime, RuntimeError};

pub use prompts::{
    PROMPT_MISSIONS, PromptMission, PromptObligation, PromptStatement, PromptTeam,
    TOKEN_PLACEHOLDER, statement_prompt, verifier_prompt,
};
pub use runner::{
    TurnRunResult, cancel_governance_run, governance_run_id, run_governance_turn, turn_run_result,
};

/// One driver step of a Team, with the runs of the DISPATCHED turns it
/// cancelled (statements phase ended, selection decided), for a
/// best-effort runner cancel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuccessorDriverStepped {
    pub step: SuccessorDriverStep,
    pub cancelled_runs: Vec<Uuid>,
}

/// What one driver step did for one Team.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SuccessorDriverStep {
    /// A selection was opened.
    Opened { selection_id: Uuid },
    /// These PENDING turns wait for a launch.
    Launch(Vec<PendingTurn>),
    /// The OPEN selection was decided.
    Decided(SelectionOutcome),
    /// Nothing was due.
    Idle(SuccessorStanding),
}

/// A claimed turn and the runner request that runs it.
#[derive(Debug)]
pub struct PreparedGovernanceTurn {
    pub turn: DispatchedTurn,
    pub request: CliRunRequest,
}

/// What preparing one PENDING turn did.
#[derive(Debug)]
pub enum GovernanceTurnLaunch {
    /// The actor cannot run; the turn is SKIPPED with this code.
    Skipped(&'static str),
    /// `MAX_TURNS_IN_FLIGHT` turns are dispatched.
    Busy,
    /// The turn is gone, released within the backoff, or another driver
    /// dispatched it.
    NotClaimed,
    /// Claimed: run it, then record the result.
    Launch(Box<PreparedGovernanceTurn>),
}

fn clock(now: TimestampMillis) -> impl FnOnce() -> Result<TimestampMillis, OperationsError> {
    move || Ok(now)
}

/// The runner seat of an actor that passed every gate.
struct Seat {
    engine: CliEngine,
    model: String,
    effect: String,
    profile_revision: u64,
    name: String,
}

/// The gates a governance turn's actor must pass; the error is the skip
/// code.
fn seat(
    profile: Option<&AgentProfile>,
    excluded: &BTreeSet<String>,
    models: &ModelCatalog,
    resolver: &CliExecutableResolver,
) -> Result<Seat, &'static str> {
    let profile = profile.ok_or("PROFILE_NOT_FOUND")?;
    match profile.lifecycle_state() {
        AgentProfileLifecycleState::Active => {}
        AgentProfileLifecycleState::Disabled => return Err("PROFILE_DISABLED"),
        AgentProfileLifecycleState::Retired => return Err("PROFILE_RETIRED"),
    }
    let preference = profile
        .execution_preference()
        .ok_or("NO_EXECUTION_PREFERENCE")?;
    let engine = preference.cli_engine();
    let model = preference.preferred_model();
    if is_retired_model_id(model) {
        return Err("MODEL_RETIRED");
    }
    if is_model_excluded_in_set(model, excluded) {
        return Err("MODEL_EXCLUDED");
    }
    if !is_provider_model_compatible_in(models, engine.as_str(), model) {
        return Err("MODEL_ENGINE_MISMATCH");
    }
    if !resolver.is_runner_provider_enabled(RunnerProvider::from(engine)) {
        return Err("PROVIDER_DISABLED");
    }
    Ok(Seat {
        engine,
        model: model.to_owned(),
        effect: preference
            .preferred_reasoning()
            .unwrap_or("medium")
            .to_owned(),
        profile_revision: u64::try_from(profile.revision().get())
            .map_err(|_| "PROFILE_NOT_FOUND")?,
        name: profile.display_name().to_owned(),
    })
}

fn binary_override(resolver: &CliExecutableResolver, provider: RunnerProvider) -> Option<String> {
    let path: &Path = match provider {
        RunnerProvider::Codex => resolver.codex_binary(),
        RunnerProvider::Agy => resolver.agy_binary(),
        RunnerProvider::Claude => resolver.claude_binary(),
    };
    path.is_absolute()
        .then(|| path.to_str().map(str::to_owned))
        .flatten()
}

/// The prompt of one turn, short of its token.
enum PromptInputs {
    Statement {
        team: PromptTeam,
        member: String,
    },
    Verdict {
        team: PromptTeam,
        statement: PromptStatement,
    },
}

impl PromptInputs {
    fn render(&self, token: &str) -> String {
        match self {
            Self::Statement { team, member } => statement_prompt(team, member, token),
            Self::Verdict { team, statement } => verifier_prompt(team, statement, token),
        }
    }
}

fn profile_name(profiles: &AgentProfileCatalog, profile_id: Uuid) -> Result<String, RuntimeError> {
    let id = heterarchy_orchestration_sessions::AgentProfileId::from_uuid(profile_id)
        .map_err(crate::profile_error_to_runtime)?;
    Ok(profiles
        .resolve(id)
        .map_err(crate::profile_error_to_runtime)?
        .map_or_else(
            || profile_id.to_string(),
            |profile| profile.display_name().to_owned(),
        ))
}

/// The Team's name, purpose and newest missions with their obligations.
fn prompt_team(
    catalog: &OperationsCatalog,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<PromptTeam, OrganizationError> {
    let OrganizationTeamStaffingRead::Ready(snapshot) =
        catalog.organization_team_staffing_snapshot(organization_id, team_id)?
    else {
        return Err(OrganizationError::TeamNotFound);
    };
    let listed = catalog.organization_team_missions(organization_id, team_id)?;
    let mut missions = Vec::new();
    for summary in listed.missions.iter().take(PROMPT_MISSIONS) {
        let mission = catalog.organization_mission(organization_id, team_id, summary.mission_id)?;
        let obligations: Vec<_> = mission
            .plan
            .iter()
            .flat_map(|plan| &plan.obligations)
            .map(|obligation| PromptObligation {
                obligation_id: obligation.obligation_id,
                stars: obligation.weight,
                outcome: obligation.status.as_str(),
            })
            .collect();
        missions.push(PromptMission {
            mission_id: mission.mission_id,
            purpose: mission.purpose,
            state: mission.state.as_str(),
            legacy_weights: obligations
                .iter()
                .any(|obligation| obligation.stars > MAX_OBLIGATION_STARS),
            obligations,
        });
    }
    Ok(PromptTeam {
        name: snapshot.team.team().name().to_owned(),
        purpose: snapshot.team.team().purpose().to_owned(),
        missions,
    })
}

fn prompt_inputs(
    catalog: &OperationsCatalog,
    profiles: &AgentProfileCatalog,
    pending: &PendingTurn,
    member: String,
) -> Result<Result<PromptInputs, OrganizationError>, RuntimeError> {
    let team = match prompt_team(catalog, pending.organization_id, pending.team_id) {
        Ok(team) => team,
        Err(error) => return split_organization_result(Err(error)),
    };
    if pending.subject_kind == TurnSubjectKind::SuccessorStatement {
        return Ok(Ok(PromptInputs::Statement { team, member }));
    }
    let corrupt = || RuntimeError::from(OperationsError::Corrupt("organization governance turn"));
    // Recall turns are prompted by the recall driver, never here.
    let TurnScope::Selection(selection_id) = pending.scope else {
        return Err(corrupt());
    };
    let selection = match catalog.organization_successor_selection(
        pending.organization_id,
        pending.team_id,
        selection_id,
    ) {
        Ok(selection) => selection,
        Err(error) => return split_organization_result(Err(error)),
    };
    let statement = selection
        .statements
        .into_iter()
        .find(|statement| statement.turn_id == pending.subject_id)
        .ok_or_else(corrupt)?;
    let sections = statement.sections.ok_or_else(corrupt)?;
    Ok(Ok(PromptInputs::Verdict {
        team,
        statement: PromptStatement {
            candidate_name: profile_name(profiles, statement.candidate.profile_id.into_uuid())?,
            goal: sections.goal,
            plan: sections.plan,
            risks: sections.risks,
            handover: sections.handover,
            citations: sections.citations,
        },
    }))
}

fn run_request(
    seat: &Seat,
    resolver: &CliExecutableResolver,
    run_id: Uuid,
    prompt: String,
) -> CliRunRequest {
    let provider = RunnerProvider::from(seat.engine);
    CliRunRequest {
        run_id: governance_run_id(run_id),
        provider,
        binary_override: binary_override(resolver, provider),
        model_id: seat.model.clone(),
        effect: seat.effect.clone(),
        workspace_path: None,
        approval_mode: RunnerApprovalMode::ReadOnly,
        enable_web_search: false,
        prompt,
        image_paths: Vec::new(),
        timeout_ms: Some(TURN_TIMEOUT_MS),
        env_context: RunnerEnvContext::default(),
    }
}

impl OrchestrationRuntime {
    /// One page of the Teams the successor driver visits, after `after`.
    ///
    /// # Errors
    /// Infrastructure failures.
    pub fn successor_driver_teams(
        &self,
        after: Option<(OrganizationId, Uuid)>,
        limit: u32,
    ) -> Result<Vec<(OrganizationId, Uuid)>, RuntimeError> {
        Ok(self.catalog()?.successor_driver_teams(after, limit)?)
    }

    /// One driver step of a Team: open a due selection; otherwise plan the
    /// turns of the OPEN selection and return the PENDING ones; otherwise
    /// decide it when due. No step creates or alters an act.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn successor_driver_step(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: TimestampMillis,
    ) -> OrganizationOutcome<SuccessorDriverStepped> {
        let mut catalog = self.catalog()?;
        let step = (|| {
            let stepped = |step, cancelled_runs| SuccessorDriverStepped {
                step,
                cancelled_runs,
            };
            let standing =
                match catalog.open_due_successor_selection(organization_id, team_id, clock(now))? {
                    SuccessorStep::Opened { selection_id } => {
                        let step = SuccessorDriverStep::Opened { selection_id };
                        return Ok(stepped(step, Vec::new()));
                    }
                    SuccessorStep::Idle(standing) => standing,
                };
            let plan = catalog.plan_successor_turns(organization_id, team_id, clock(now))?;
            let mut cancelled_runs = plan.cancelled_runs;
            if !plan.pending.is_empty() {
                let step = SuccessorDriverStep::Launch(plan.pending);
                return Ok(stepped(step, cancelled_runs));
            }
            let decided =
                catalog.decide_due_successor_selection(organization_id, team_id, clock(now))?;
            Ok(match decided {
                Some(decision) => {
                    cancelled_runs.extend(decision.cancelled_runs);
                    stepped(
                        SuccessorDriverStep::Decided(decision.outcome),
                        cancelled_runs,
                    )
                }
                None => stepped(SuccessorDriverStep::Idle(standing), cancelled_runs),
            })
        })();
        split_organization_result(step)
    }

    /// Resolve the actor of one PENDING turn and either skip the turn,
    /// when the actor cannot run, or claim it and build its runner request.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn prepare_governance_turn(
        &self,
        pending: &PendingTurn,
        process_runner: &LocalProcessRunner,
        now: TimestampMillis,
    ) -> OrganizationOutcome<GovernanceTurnLaunch> {
        let resolver = process_runner
            .current_resolver()
            .map_err(|_| RuntimeError::CatalogOwnerPoisoned)?;
        let models = active_model_catalog();
        let profiles = self.profile_catalog_guard()?;
        let mut catalog = self.catalog()?;
        // No prompt is built while every in-flight slot is taken.
        if catalog.governance_turns_in_flight()? >= MAX_TURNS_IN_FLIGHT {
            return Ok(Ok(GovernanceTurnLaunch::Busy));
        }
        let excluded = catalog.get_workspace_excluded_models(pending.organization_id.scope())?;
        let profile = profiles
            .resolve(pending.actor.profile_id)
            .map_err(crate::profile_error_to_runtime)?;
        let seat = match seat(profile.as_ref(), &excluded, &models, &resolver) {
            Ok(seat) => seat,
            Err(code) => {
                return split_organization_result(
                    catalog
                        .skip_governance_turn(pending.turn_id, code, clock(now))
                        .map(|_| GovernanceTurnLaunch::Skipped(code)),
                );
            }
        };
        let inputs = match prompt_inputs(&catalog, &profiles, pending, seat.name.clone())? {
            Ok(inputs) => inputs,
            Err(error) => return Ok(Err(error)),
        };
        let run_id = Uuid::now_v7();
        let dispatch = TurnDispatch {
            profile_revision: seat.profile_revision,
            engine: seat.engine.as_str().to_owned(),
            model: Some(seat.model.clone()),
            run_id,
            prompt_digest: governance_prompt_digest(&inputs.render(TOKEN_PLACEHOLDER)),
        };
        match catalog.claim_governance_turn(pending.turn_id, &dispatch, clock(now)) {
            Ok(ClaimOutcome::Claimed(turn)) => {
                let request = run_request(&seat, &resolver, run_id, inputs.render(turn.token()));
                Ok(Ok(GovernanceTurnLaunch::Launch(Box::new(
                    PreparedGovernanceTurn {
                        turn: *turn,
                        request,
                    },
                ))))
            }
            Ok(ClaimOutcome::Busy) => Ok(Ok(GovernanceTurnLaunch::Busy)),
            Ok(ClaimOutcome::Gone | ClaimOutcome::Deferred) => {
                Ok(Ok(GovernanceTurnLaunch::NotClaimed))
            }
            Err(OrganizationError::InvalidInput(reason)) => {
                tracing::debug!(turn_id = %pending.turn_id, reason, "governance turn not claimed");
                Ok(Ok(GovernanceTurnLaunch::NotClaimed))
            }
            Err(error) => split_organization_result(Err(error)),
        }
    }

    /// Record a claimed turn's runner outcome: the raw reply goes to the
    /// store, which checks its token, parses it and records the act; a
    /// failure is recorded as FAILED (an attempt); a run that never started
    /// releases the turn to PENDING (no attempt used).
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn record_governance_turn(
        &self,
        turn: DispatchedTurn,
        result: TurnRunResult,
        now: TimestampMillis,
    ) -> OrganizationOutcome<TurnRecorded> {
        let mut catalog = self.catalog()?;
        split_organization_result(match result {
            TurnRunResult::Reply(reply) => match turn.subject_kind() {
                TurnSubjectKind::SuccessorStatement => {
                    catalog.record_successor_statement_result(turn, &reply, clock(now))
                }
                TurnSubjectKind::SuccessorVerdict => {
                    catalog.record_successor_verdict_result(turn, &reply, clock(now))
                }
                TurnSubjectKind::RecallOpinion => {
                    catalog.record_recall_opinion_result(turn, &reply, clock(now))
                }
                TurnSubjectKind::RecallBallot => {
                    catalog.record_recall_ballot_result(turn, &reply, clock(now))
                }
            },
            TurnRunResult::Failed(code) => catalog.record_governance_turn_failure(
                turn,
                &TurnFailure::Failed { code },
                clock(now),
            ),
            TurnRunResult::NotStarted(code) => {
                catalog.release_governance_turn(turn, &code, clock(now))
            }
        })
    }

    /// Recovery on every owned tick: each DISPATCHED turn past its timeout
    /// and grace is LOST; returns the turns with their run ids.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn expire_overdue_governance_turns(
        &self,
        now: TimestampMillis,
    ) -> OrganizationOutcome<Vec<(Uuid, Uuid)>> {
        split_organization_result(self.catalog()?.expire_overdue_governance_turns(clock(now)))
    }

    /// Boot sweep: every DISPATCHED governance turn is LOST; returns the
    /// turns with their run ids for a best-effort cancel.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn sweep_lost_governance_turns(
        &self,
        now: TimestampMillis,
    ) -> OrganizationOutcome<Vec<(Uuid, Uuid)>> {
        split_organization_result(self.catalog()?.sweep_lost_governance_turns(clock(now)))
    }

    /// Owner request: answer an OPEN owner decision.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn resolve_owner_decision(
        &self,
        request: &ResolveOwnerDecisionRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> OrganizationOutcome<OwnerDecisionReceipt> {
        split_organization_result(self.catalog()?.resolve_owner_decision(request, now))
    }
}

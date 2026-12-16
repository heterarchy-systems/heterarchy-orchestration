use std::collections::{BTreeMap, BTreeSet};

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::{
    AddDagRunMemberCommand, BindDagRunOrganizationCommand, ClaimDagRunTurnCommand,
    CompleteDagRunTurnCommand, CreateDagRunCommand, CreateDagRunVerificationPanelCommand,
    DagRunAcceptanceCriterionRecord, DagRunAcceptanceCriterionState, DagRunAcceptanceDeclaration,
    DagRunClaimedTurnBatch, DagRunCommitOid, DagRunConvergenceGateOutcome,
    DagRunCriterionObservationRecord, DagRunError, DagRunEventRecord, DagRunEventsPage,
    DagRunMemberRecord, DagRunMemberState, DagRunOrganizationBindingRecord, DagRunRecord,
    DagRunSnapshot, DagRunVerdictRecord, DagRunVerificationPanelRecord,
    DagRunWorkCreditAwardOutcome, DeclareDagRunAcceptanceCriteriaCommand,
    FailOrSuspendDagRunTurnCommand, ForgeDagRunCreatePreflight, ForgeDagRunCreateSpec,
    KillDagRunMemberCommand, LatestExecutionSnapshot, LeadershipScope, OrphanExecutionSweepReport,
    PostDagRunEventCommand, PostDagRunEventOutcome, ReadDagRunEventsQuery,
    RecordDagRunConvergenceCommand, RecordDagRunCriterionObservationsCommand,
    RecordDagRunVerdictCommand, ReplaceWorkspaceModelPolicyCommand, SettleDagRunCommand,
    SwitchDagRunMemberProfileCommand, TeamMembershipState, TeamState, WorkspaceModelPolicyMutation,
    WorkspaceModelPolicySnapshot,
};
use heterarchy_orchestration_sessions::{AgentProfileId, ExecutionPreference};
use uuid::Uuid;

use crate::execution_supervisor::ExecutionRunner;
use crate::{OrchestrationRuntime, RuntimeError};

use super::quota_and_recovery::{
    map_profile_switch_to_runtime, recover_completed_member_profile_switch,
    resolve_allowed_switch_profile,
};
use super::{
    AutonomyOutboxBridge, DagRunModelSwitchOutcome, DagRunRuntimeDispatcher,
    SwitchDagRunMemberModelCommand,
};

/// Resolved participant + profile metadata for one Organization Team or Workspace candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamDagRunMemberCandidate {
    pub participation_id: Option<Uuid>,
    pub participant_id: Uuid,
    pub profile_id: Option<AgentProfileId>,
    pub profile_name: Option<String>,
    pub team_role: Option<String>,
    pub persona_skill_id: Option<String>,
    pub execution_preference: Option<ExecutionPreference>,
    pub preferred_model: Option<String>,
    pub base_capabilities: Vec<String>,
}

/// Complete Organization Team context resolved atomically for `DagRun` launch staffing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamDagRunStaffingContext {
    pub team_id: Uuid,
    pub team_name: String,
    pub team_purpose: String,
    pub leadership_revision: i64,
    pub leader: TeamDagRunMemberCandidate,
    pub active_members: Vec<TeamDagRunMemberCandidate>,
    pub external_workspace_participants: Vec<TeamDagRunMemberCandidate>,
}

/// Authoritative validation result when loading an Organization Team for `DagRun` staffing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TeamDagRunStaffingSnapshot {
    TeamNotFound,
    TeamNotActive,
    LeadershipRequired,
    Ready(Box<TeamDagRunStaffingContext>),
}

pub(crate) struct HydratedStaffingProfile {
    display_name: String,
    persona_skill_id: Option<String>,
    execution_preference: Option<ExecutionPreference>,
    preferred_model: Option<String>,
    base_capabilities: Vec<String>,
}

pub(crate) struct RawTeamStaffingCandidate {
    pub(crate) participation_id: Option<Uuid>,
    pub(crate) participant_id: Uuid,
    pub(crate) profile_id: Option<AgentProfileId>,
    pub(crate) team_role: Option<String>,
    pub(crate) persona_skill_id: Option<String>,
}

fn split_dag_run_result<T>(
    outcome: Result<T, DagRunError>,
) -> Result<Result<T, DagRunError>, RuntimeError> {
    match outcome {
        Ok(value) => Ok(Ok(value)),
        Err(DagRunError::Operations(ops_err)) => Err(RuntimeError::from(ops_err)),
        Err(domain_err) => Ok(Err(domain_err)),
    }
}

impl OrchestrationRuntime {
    /// Build a [`DagRunRuntimeDispatcher`] over this runtime's catalogs and owner lease.
    #[must_use]
    pub fn dag_run_dispatcher<R: ExecutionRunner + 'static>(
        &self,
        runner: R,
    ) -> DagRunRuntimeDispatcher<R> {
        DagRunRuntimeDispatcher::from_runtime(self, runner)
    }

    /// Build an [`AutonomyOutboxBridge`] recognizing both `DAG_SETTLED_KIND = 5` and `DAG_RUN_SETTLED_KIND = 6`.
    #[must_use]
    pub fn autonomy_outbox_bridge(&self) -> AutonomyOutboxBridge {
        AutonomyOutboxBridge::from_runtime(self)
    }

    /// Create or idempotently replay a standalone DAG run.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`], returning domain rejections in `Ok(Err(_))`.
    pub fn create_dag_run(
        &self,
        command: &CreateDagRunCommand,
    ) -> Result<Result<DagRunRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.create_dag_run(command))
    }

    /// Derive the deterministic run identity and reject mismatched replays before Forge effects.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`] and preserves typed domain rejections.
    pub fn preflight_forge_dag_run_create(
        &self,
        spec: &ForgeDagRunCreateSpec,
    ) -> Result<Result<ForgeDagRunCreatePreflight, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.preflight_forge_dag_run_create(spec))
    }

    /// Commit or replay a DAG run with the validated baseline returned by Forge.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`] and preserves typed domain rejections.
    pub fn create_forge_dag_run(
        &self,
        spec: &ForgeDagRunCreateSpec,
        baseline_commit_oid: DagRunCommitOid,
        baseline_tree_blake3: [u8; 32],
        created_at_ms: i64,
    ) -> Result<Result<DagRunRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.create_forge_dag_run(
            spec,
            baseline_commit_oid,
            baseline_tree_blake3,
            created_at_ms,
        ))
    }

    /// Read one [`DagRunRecord`] by `(workspace_id, dag_run_id)`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn get_dag_run(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Result<Option<DagRunRecord>, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.get_dag_run(workspace_id, dag_run_id))
    }

    /// List bounded DAG runs for `workspace_id`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn list_dag_runs(
        &self,
        workspace_id: WorkspaceId,
        limit: usize,
    ) -> Result<Result<Vec<DagRunRecord>, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.list_dag_runs(workspace_id, limit))
    }

    /// Read a consistent [`DagRunSnapshot`] (run, roster, watermarks).
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn get_dag_run_snapshot(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Result<Option<DagRunSnapshot>, DagRunError>, RuntimeError> {
        split_dag_run_result(
            self.catalog()?
                .get_dag_run_snapshot(workspace_id, dag_run_id),
        )
    }

    /// Read the current revisioned Workspace model policy.
    ///
    /// # Errors
    /// Lifts policy storage errors into [`RuntimeError`].
    pub fn workspace_model_policy(
        &self,
        workspace_id: WorkspaceId,
    ) -> Result<WorkspaceModelPolicySnapshot, RuntimeError> {
        Ok(self.catalog()?.workspace_model_policy(workspace_id)?)
    }

    /// Replace the Workspace model policy under revision CAS and durable request replay.
    ///
    /// # Errors
    /// Lifts policy validation, revision, replay, and storage failures into [`RuntimeError`].
    pub fn replace_workspace_model_policy(
        &self,
        command: &ReplaceWorkspaceModelPolicyCommand,
    ) -> Result<WorkspaceModelPolicyMutation, RuntimeError> {
        Ok(self.catalog()?.replace_workspace_model_policy(command)?)
    }

    /// Return the configured workspace-wide excluded models.
    ///
    /// # Errors
    /// Returns [`RuntimeError`] if the catalog lock is poisoned.
    pub fn get_workspace_excluded_models(
        &self,
        workspace_id: WorkspaceId,
    ) -> Result<BTreeSet<String>, RuntimeError> {
        Ok(self
            .catalog()?
            .get_workspace_excluded_models(workspace_id)?)
    }

    /// Resolve authoritative [`ExecutionPreference`] records from PostgreSQL `AgentProfileCatalog`
    /// for a batch of profile IDs in a single catalog lock acquisition.
    ///
    /// # Errors
    /// Returns [`RuntimeError`] if the profile catalog lock is poisoned or persistence read fails.
    pub fn resolve_execution_preferences(
        &self,
        profile_ids: impl IntoIterator<Item = AgentProfileId>,
    ) -> Result<BTreeMap<AgentProfileId, ExecutionPreference>, RuntimeError> {
        let unique_ids: BTreeSet<AgentProfileId> = profile_ids.into_iter().collect();
        if unique_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let guard = self.profile_catalog_guard()?;
        let mut resolved = BTreeMap::new();
        for profile_id in unique_ids {
            if let Some(pref) = guard
                .resolve(profile_id)
                .map_err(crate::profile_error_to_runtime)?
                .and_then(|profile| profile.execution_preference().cloned())
            {
                resolved.insert(profile_id, pref);
            }
        }
        Ok(resolved)
    }

    /// Resolve the latest committed execution snapshot `(snapshot_id, attempt)` per DAG-run
    /// member (`assignment_id`) for `run` in a single bounded batch query.
    ///
    /// # Errors
    /// Returns [`RuntimeError`] if the catalog lock is poisoned or persistence read fails.
    pub fn resolve_latest_dag_run_member_snapshots(
        &self,
        run: &DagRunRecord,
    ) -> Result<BTreeMap<Uuid, LatestExecutionSnapshot>, RuntimeError> {
        Ok(self.catalog()?.list_latest_dag_run_member_snapshots(run)?)
    }

    /// Resolve the latest committed execution snapshot `(snapshot_id, attempt)` per DAG-run
    /// member (`assignment_id`) by `(workspace_id, dag_run_id)`.
    ///
    /// Returns an empty map when the DAG run does not exist.
    ///
    /// # Errors
    /// Returns [`RuntimeError`] if the catalog lock is poisoned or persistence read fails.
    pub fn resolve_latest_dag_run_member_snapshots_for_run_id(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<BTreeMap<Uuid, LatestExecutionSnapshot>, RuntimeError> {
        let catalog = self.catalog()?;
        let Some(run) = catalog
            .get_dag_run(workspace_id, dag_run_id)
            .map_err(|err| match err {
                DagRunError::Operations(ops) => RuntimeError::from(ops),
                _ => RuntimeError::InvalidInput,
            })?
        else {
            return Ok(BTreeMap::new());
        };
        Ok(catalog.list_latest_dag_run_member_snapshots(&run)?)
    }

    /// Add a member to an active DAG-run roster, enforcing spawn depth, capacity,
    /// worker-to-`Helper`-only authority, and `excluded_models` policy.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn add_dag_run_member(
        &self,
        command: &AddDagRunMemberCommand,
    ) -> Result<Result<DagRunMemberRecord, DagRunError>, RuntimeError> {
        let resolved_model = {
            let guard = self.profile_catalog_guard()?;
            guard
                .resolve(command.identity.profile_id())
                .map_err(crate::profile_error_to_runtime)?
                .and_then(|profile| {
                    profile
                        .execution_preference()
                        .map(|pref| pref.preferred_model().to_owned())
                        .or_else(|| profile.preferred_model().map(str::to_owned))
                })
        };
        let mut catalog = self.catalog()?;
        if let Some(model) = resolved_model {
            split_dag_run_result(catalog.add_dag_run_member_with_model(command, &model))
        } else {
            split_dag_run_result(catalog.add_dag_run_member(command))
        }
    }

    /// Kill a DAG-run member and cascade-cancel all descendant helpers.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn kill_dag_run_member(
        &self,
        command: KillDagRunMemberCommand,
    ) -> Result<Result<Vec<DagRunMemberRecord>, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.kill_dag_run_member(command))
    }

    /// Append a sequenced DAG-run event and wake `@mentioned` members.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn post_dag_run_event(
        &self,
        command: &PostDagRunEventCommand,
    ) -> Result<Result<PostDagRunEventOutcome, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.post_dag_run_event(command))
    }

    /// Incrementally read DAG-run events after `after_seq`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn read_dag_run_events_since(
        &self,
        query: ReadDagRunEventsQuery,
    ) -> Result<Result<DagRunEventsPage, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.read_dag_run_events_since(query))
    }

    /// Read the most recent `limit` DAG-run events (ascending sequence order).
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn read_recent_dag_run_events(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        limit: usize,
    ) -> Result<Result<Vec<DagRunEventRecord>, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.read_recent_dag_run_events(
            workspace_id,
            dag_run_id,
            limit,
        ))
    }

    /// List `WakeQueued` members ready for dispatch in `(workspace_id, dag_run_id)`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn list_wake_queued_dag_run_members(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Result<Vec<DagRunMemberRecord>, DagRunError>, RuntimeError> {
        split_dag_run_result(
            self.catalog()?
                .list_wake_queued_dag_run_members(workspace_id, dag_run_id),
        )
    }

    /// Claim a coalesced turn batch (`<= 32` events, `<= 64 KiB`) and transition `WakeQueued -> Working`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn claim_dag_run_turn_batch(
        &self,
        command: ClaimDagRunTurnCommand,
    ) -> Result<Result<DagRunClaimedTurnBatch, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.claim_dag_run_turn_batch(command))
    }

    /// Advance `committed_seen_seq = inflight_target_seq` upon clean DAG-run turn completion.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn complete_dag_run_member_turn(
        &self,
        command: &CompleteDagRunTurnCommand,
    ) -> Result<Result<DagRunMemberRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.complete_dag_run_member_turn(command))
    }

    /// Release an in-flight DAG-run turn on crash, timeout, quota exhaustion, or stop while preserving `committed_seen_seq`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn fail_or_suspend_dag_run_member_turn(
        &self,
        command: FailOrSuspendDagRunTurnCommand,
    ) -> Result<Result<DagRunMemberRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.fail_or_suspend_dag_run_member_turn(command))
    }

    /// Switch a `SuspendedQuota` member's model/profile without holding both catalog locks simultaneously.
    ///
    /// # Errors
    /// Maps profile/operations persistence errors into [`RuntimeError`] and domain errors into `Ok(Err(_))`.
    pub fn switch_dag_run_member_model_and_requeue(
        &self,
        command: &SwitchDagRunMemberModelCommand,
    ) -> Result<Result<DagRunModelSwitchOutcome, DagRunError>, RuntimeError> {
        let current_member =
            match split_dag_run_result(self.catalog()?.dag_run_member_for_profile_switch(
                command.workspace_id,
                command.dag_run_id,
                command.member_id,
            ))? {
                Ok(member) => member,
                Err(error) => return Ok(Err(error)),
            };
        let expected_profile_id = current_member.identity().profile_id();
        let excluded_models = match self
            .catalog()?
            .effective_dag_run_excluded_models(command.workspace_id, Some(command.dag_run_id))
        {
            Ok(models) => models,
            Err(error) => return Ok(Err(error)),
        };
        if current_member.member_state() != DagRunMemberState::SuspendedQuota {
            let completed = {
                let guard = self.profile_catalog_guard()?;
                recover_completed_member_profile_switch(&guard, &command.target, &current_member)
                    .map_err(map_profile_switch_to_runtime)?
            };
            if let Some(outcome) = completed {
                if heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set(
                    outcome.resolved_preference.preferred_model(),
                    &excluded_models,
                ) {
                    return Ok(Err(DagRunError::ExcludedModelForbidden {
                        model: outcome.resolved_preference.preferred_model().to_owned(),
                    }));
                }
                return Ok(Ok(outcome));
            }
            return Ok(Err(DagRunError::InvalidStateTransition(
                "only SuspendedQuota members can switch profile and requeue",
            )));
        }
        let (profile_id, profile_revision, resolved_preference) = {
            let mut guard = self.profile_catalog_guard()?;
            match resolve_allowed_switch_profile(
                &mut guard,
                &command.target,
                expected_profile_id,
                &excluded_models,
                command.updated_at_ms,
            )
            .map_err(map_profile_switch_to_runtime)?
            {
                Ok(resolved) => resolved,
                Err(error) => return Ok(Err(error)),
            }
        };

        let outcome = self
            .catalog()?
            .switch_dag_run_member_profile_with_model_and_requeue(
                SwitchDagRunMemberProfileCommand {
                    workspace_id: command.workspace_id,
                    dag_run_id: command.dag_run_id,
                    member_id: command.member_id,
                    expected_profile_id,
                    new_profile_id: profile_id,
                    updated_at_ms: command.updated_at_ms,
                },
                resolved_preference.preferred_model(),
            );
        match outcome {
            Ok(member) => Ok(Ok(DagRunModelSwitchOutcome {
                member,
                profile_id,
                profile_revision,
                resolved_preference,
            })),
            Err(err) => split_dag_run_result(Err(err)),
        }
    }

    /// Create a lineage-separated DAG-run verification panel.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn create_dag_run_verification_panel(
        &self,
        command: &CreateDagRunVerificationPanelCommand,
    ) -> Result<Result<DagRunVerificationPanelRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.create_dag_run_verification_panel(command))
    }

    /// Read the active or specified DAG-run verification panel.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn get_dag_run_verification_panel(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        panel_id: Option<Uuid>,
    ) -> Result<Result<Option<DagRunVerificationPanelRecord>, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.get_dag_run_verification_panel(
            workspace_id,
            dag_run_id,
            panel_id,
        ))
    }

    /// List immutable verdicts recorded on a DAG-run verification panel.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn list_dag_run_verdicts(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        panel_id: Uuid,
    ) -> Result<Result<Vec<DagRunVerdictRecord>, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.list_dag_run_verdicts(
            workspace_id,
            dag_run_id,
            panel_id,
        ))
    }

    /// Record an immutable diff-digest-bound verdict from a lineage-separated `Verifier`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn record_dag_run_verdict(
        &self,
        command: &RecordDagRunVerdictCommand,
    ) -> Result<Result<DagRunVerdictRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.record_dag_run_verdict(command))
    }

    /// Verify that a DAG run holds a quorum of `Accepted` independent verdicts matching `converged_diff_digest`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn verify_dag_run_convergence_gate(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Result<DagRunConvergenceGateOutcome, DagRunError>, RuntimeError> {
        split_dag_run_result(
            self.catalog()?
                .verify_dag_run_convergence_gate(workspace_id, dag_run_id),
        )
    }

    /// Transition an `Active` DAG run to `Converging`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn mark_dag_run_converging(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        observed_at_ms: i64,
    ) -> Result<Result<DagRunRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.mark_dag_run_converging(
            workspace_id,
            dag_run_id,
            observed_at_ms,
        ))
    }

    /// Record a converged candidate commit/tree/diff digest and transition the DAG run to `CandidateReady`.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn record_dag_run_convergence_candidate(
        &self,
        command: &RecordDagRunConvergenceCommand,
    ) -> Result<Result<DagRunRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(
            self.catalog()?
                .record_dag_run_convergence_candidate(command),
        )
    }

    /// Settle a `CandidateReady` DAG run after verifying the independent verifier quorum gate.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn settle_dag_run(
        &self,
        command: SettleDagRunCommand,
    ) -> Result<Result<DagRunRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.settle_dag_run(command))
    }

    /// Abort a non-settled DAG run and cascade-kill all active members.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn abort_dag_run(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        observed_at_ms: i64,
    ) -> Result<Result<DagRunRecord, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.abort_dag_run(
            workspace_id,
            dag_run_id,
            observed_at_ms,
        ))
    }

    /// Report whether any orphaned collaboration sessions or DAG runs exist on boot.
    ///
    /// # Errors
    /// Returns [`RuntimeError`] on catalog storage failure.
    pub fn has_orphaned_executions_on_boot(&self) -> Result<bool, RuntimeError> {
        Ok(self.catalog()?.has_orphaned_executions_on_boot()?)
    }

    /// Idempotently reconcile orphaned collaboration sessions and DAG runs on boot.
    ///
    /// # Errors
    /// Returns [`RuntimeError`] on invalid timestamp or catalog storage failure.
    pub fn reconcile_orphaned_executions_on_boot(
        &self,
        observed_at_ms: i64,
    ) -> Result<OrphanExecutionSweepReport, RuntimeError> {
        Ok(self
            .catalog()?
            .reconcile_orphaned_executions_on_boot(observed_at_ms)?)
    }

    /// Durably bind a `DagRun` to an Organization Team and confirmed Leader.
    ///
    /// # Errors
    /// Returns [`RuntimeError`] on invalid identities, missing run/team, conflict, or storage error.
    pub fn bind_dag_run_organization(
        &self,
        command: &BindDagRunOrganizationCommand,
    ) -> Result<DagRunOrganizationBindingRecord, RuntimeError> {
        Ok(self.catalog()?.bind_dag_run_organization(command)?)
    }

    /// Declare a run's acceptance criteria when it has none yet; returns the effective set.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn declare_dag_run_acceptance_criteria(
        &self,
        command: &DeclareDagRunAcceptanceCriteriaCommand,
    ) -> Result<Result<DagRunAcceptanceDeclaration, DagRunError>, RuntimeError> {
        split_dag_run_result(self.catalog()?.declare_dag_run_acceptance_criteria(command))
    }

    /// List a run's acceptance criteria in declaration order.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn list_dag_run_acceptance_criteria(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Result<Vec<DagRunAcceptanceCriterionRecord>, DagRunError>, RuntimeError> {
        split_dag_run_result(
            self.catalog()?
                .list_dag_run_acceptance_criteria(workspace_id, dag_run_id),
        )
    }

    /// Append the observations of one acceptance pass.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn record_dag_run_criterion_observations(
        &self,
        command: &RecordDagRunCriterionObservationsCommand,
    ) -> Result<Result<Vec<DagRunCriterionObservationRecord>, DagRunError>, RuntimeError> {
        split_dag_run_result(
            self.catalog()?
                .record_dag_run_criterion_observations(command),
        )
    }

    /// Read every criterion with its latest combined verdict.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn get_dag_run_acceptance_ledger(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Result<Vec<DagRunAcceptanceCriterionState>, DagRunError>, RuntimeError> {
        split_dag_run_result(
            self.catalog()?
                .get_dag_run_acceptance_ledger(workspace_id, dag_run_id),
        )
    }

    /// Read-only settlement acceptance gate (the check `settle_dag_run` applies).
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn verify_dag_run_acceptance_criteria_met(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Result<(), DagRunError>, RuntimeError> {
        split_dag_run_result(
            self.catalog()?
                .verify_dag_run_acceptance_criteria_met(workspace_id, dag_run_id),
        )
    }

    /// Every acceptance attempt token already recorded for the run.
    ///
    /// # Errors
    /// Lifts [`DagRunError::Operations`] into [`RuntimeError`].
    pub fn list_dag_run_acceptance_attempt_tokens(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Result<BTreeSet<String>, DagRunError>, RuntimeError> {
        split_dag_run_result(
            self.catalog()?
                .list_dag_run_acceptance_attempt_tokens(workspace_id, dag_run_id),
        )
    }

    /// Idempotently award `WorkCredit` ledger entries for participating verified members of a
    /// `SETTLED` `DagRun`.
    ///
    /// # Errors
    /// Returns [`RuntimeError`] if the run is not settled or storage fails.
    pub fn award_dag_run_settlement_work_credits(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        awarded_at_ms: i64,
    ) -> Result<DagRunWorkCreditAwardOutcome, RuntimeError> {
        Ok(self.catalog()?.award_dag_run_settlement_work_credits(
            workspace_id,
            dag_run_id,
            awarded_at_ms,
        )?)
    }

    /// Resolve a Team, confirmed Team/Workspace leadership, active Team members, and external
    /// Workspace participants for Organization-staffed `DagRun` launches.
    ///
    /// Acquires `OperationsCatalog` and `AgentProfileCatalog` strictly sequentially (never held
    /// simultaneously).
    ///
    /// # Errors
    /// Returns [`RuntimeError`] on invalid scope or catalog failures.
    pub fn resolve_team_dag_run_staffing_snapshot(
        &self,
        workspace_id: WorkspaceId,
        team_id: Uuid,
    ) -> Result<TeamDagRunStaffingSnapshot, RuntimeError> {
        let raw_bundle = {
            let catalog = self.catalog()?;
            let Some(team) = catalog.team(workspace_id, team_id)? else {
                return Ok(TeamDagRunStaffingSnapshot::TeamNotFound);
            };
            if team.state() != TeamState::Active {
                return Ok(TeamDagRunStaffingSnapshot::TeamNotActive);
            }
            let authority = match catalog
                .current_leadership_authority(LeadershipScope::team(workspace_id, team_id))?
            {
                Some(team_leader) => team_leader,
                None => match catalog
                    .current_leadership_authority(LeadershipScope::workspace(workspace_id))?
                {
                    Some(ws_leader) => ws_leader,
                    None => return Ok(TeamDagRunStaffingSnapshot::LeadershipRequired),
                },
            };
            let members_page = catalog.team_members(workspace_id, team_id, 64)?;
            let participations = catalog.workspace_participations(workspace_id)?;
            collect_raw_team_staffing(
                team.team_id(),
                team.name().to_owned(),
                team.purpose().to_owned(),
                authority.participant_id(),
                authority.leadership_revision(),
                members_page.items(),
                participations.participations(),
            )
        };
        let (team_name, team_purpose, leadership_revision, raw_leader, raw_members, raw_external) =
            raw_bundle;
        let profile_ids: BTreeSet<AgentProfileId> = std::iter::once(&raw_leader)
            .chain(raw_members.iter())
            .chain(raw_external.iter())
            .filter_map(|candidate| candidate.profile_id)
            .collect();
        let profiles = self.load_staffing_profiles(&profile_ids)?;
        Ok(TeamDagRunStaffingSnapshot::Ready(Box::new(
            TeamDagRunStaffingContext {
                team_id,
                team_name,
                team_purpose,
                leadership_revision,
                leader: hydrate_staffing_candidate(raw_leader, &profiles),
                active_members: raw_members
                    .into_iter()
                    .map(|raw| hydrate_staffing_candidate(raw, &profiles))
                    .collect(),
                external_workspace_participants: raw_external
                    .into_iter()
                    .map(|raw| hydrate_staffing_candidate(raw, &profiles))
                    .collect(),
            },
        )))
    }

    pub(crate) fn load_staffing_profiles(
        &self,
        profile_ids: &BTreeSet<AgentProfileId>,
    ) -> Result<BTreeMap<AgentProfileId, HydratedStaffingProfile>, RuntimeError> {
        let mut resolved = BTreeMap::new();
        if profile_ids.is_empty() {
            return Ok(resolved);
        }
        let guard = self.profile_catalog_guard()?;
        for &profile_id in profile_ids {
            if let Some(profile) = guard
                .resolve(profile_id)
                .map_err(crate::profile_error_to_runtime)?
            {
                resolved.insert(
                    profile_id,
                    HydratedStaffingProfile {
                        display_name: profile.display_name().to_owned(),
                        persona_skill_id: profile.persona_skill_id().map(str::to_owned),
                        execution_preference: profile.execution_preference().cloned(),
                        preferred_model: profile.preferred_model().map(str::to_owned),
                        base_capabilities: profile.base_capabilities().to_vec(),
                    },
                );
            }
        }
        Ok(resolved)
    }
}

type RawTeamStaffingBundle = (
    String,
    String,
    i64,
    RawTeamStaffingCandidate,
    Vec<RawTeamStaffingCandidate>,
    Vec<RawTeamStaffingCandidate>,
);

fn collect_raw_team_staffing(
    _team_id: Uuid,
    team_name: String,
    team_purpose: String,
    leader_participant_id: Uuid,
    leadership_revision: i64,
    team_members: &[heterarchy_orchestration_operations::TeamMemberRecord],
    participations: &[heterarchy_orchestration_operations::WorkspaceParticipationSnapshot],
) -> RawTeamStaffingBundle {
    let mut by_participation: BTreeMap<Uuid, (AgentProfileId, Uuid)> = BTreeMap::new();
    let mut by_participant: BTreeMap<Uuid, (Uuid, AgentProfileId)> = BTreeMap::new();
    for snap in participations {
        let pid_uuid = snap.participation_id().into_uuid();
        if let Some(latest) = snap.session_mappings().last() {
            by_participation.insert(pid_uuid, (snap.profile_id(), latest.participant_id()));
        }
        for mapping in snap.session_mappings() {
            by_participant.insert(mapping.participant_id(), (pid_uuid, snap.profile_id()));
        }
    }

    let leader_meta = by_participant.get(&leader_participant_id).copied();
    let mut leader_team_role = None;
    let mut leader_persona_skill_id = None;
    let mut active_members = Vec::new();
    let mut team_participant_ids = BTreeSet::new();
    team_participant_ids.insert(leader_participant_id);

    for member in team_members
        .iter()
        .filter(|m| m.state() == TeamMembershipState::Joined)
    {
        let participation_uuid = member.participation_id().into_uuid();
        let Some((profile_id, participant_id)) = by_participation.get(&participation_uuid).copied()
        else {
            continue;
        };
        if participant_id == leader_participant_id {
            leader_team_role = member.role().map(str::to_owned);
            leader_persona_skill_id = member.persona_skill_id().map(str::to_owned);
            continue;
        }
        if team_participant_ids.insert(participant_id) {
            active_members.push(RawTeamStaffingCandidate {
                participation_id: Some(participation_uuid),
                participant_id,
                profile_id: Some(profile_id),
                team_role: member.role().map(str::to_owned),
                persona_skill_id: member.persona_skill_id().map(str::to_owned),
            });
        }
    }

    let raw_leader = RawTeamStaffingCandidate {
        participation_id: leader_meta.map(|(part, _)| part),
        participant_id: leader_participant_id,
        profile_id: leader_meta.map(|(_, prof)| prof),
        team_role: leader_team_role,
        persona_skill_id: leader_persona_skill_id,
    };

    let mut external_participants = Vec::new();
    let mut seen_external = BTreeSet::new();
    for snap in participations {
        let Some(latest) = snap.session_mappings().last() else {
            continue;
        };
        let participant_id = latest.participant_id();
        if !team_participant_ids.contains(&participant_id) && seen_external.insert(participant_id) {
            external_participants.push(RawTeamStaffingCandidate {
                participation_id: Some(snap.participation_id().into_uuid()),
                participant_id,
                profile_id: Some(snap.profile_id()),
                team_role: None,
                persona_skill_id: None,
            });
        }
    }

    (
        team_name,
        team_purpose,
        leadership_revision,
        raw_leader,
        active_members,
        external_participants,
    )
}

pub(crate) fn hydrate_staffing_candidate(
    raw: RawTeamStaffingCandidate,
    profiles: &BTreeMap<AgentProfileId, HydratedStaffingProfile>,
) -> TeamDagRunMemberCandidate {
    let profile_info = raw.profile_id.and_then(|id| profiles.get(&id));
    TeamDagRunMemberCandidate {
        participation_id: raw.participation_id,
        participant_id: raw.participant_id,
        profile_id: raw.profile_id,
        profile_name: profile_info.map(|info| info.display_name.clone()),
        team_role: raw.team_role,
        persona_skill_id: raw
            .persona_skill_id
            .or_else(|| profile_info.and_then(|info| info.persona_skill_id.clone())),
        execution_preference: profile_info.and_then(|info| info.execution_preference.clone()),
        preferred_model: profile_info.and_then(|info| info.preferred_model.clone()),
        base_capabilities: profile_info
            .map(|info| info.base_capabilities.clone())
            .unwrap_or_default(),
    }
}

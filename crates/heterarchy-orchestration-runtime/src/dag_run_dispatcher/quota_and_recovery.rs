use std::collections::BTreeSet;
use std::sync::Arc;

use forge_domain::{TimestampMillis, WorkspaceId};
use heterarchy_orchestration_operations::{
    DagRunError, DagRunMemberRecord, DagRunMemberState, DagRunTurnFailureDisposition,
    FailOrSuspendDagRunTurnCommand, LaunchLedgerState, SnapshotValidationError,
    SwitchDagRunMemberProfileCommand,
};
use heterarchy_orchestration_sessions::{
    AgentProfileCatalog, AgentProfileError, AgentProfileId, AgentProfileLifecycleState,
    AgentProfileRevision, CliEngine, ExecutionPreference, ProfileConfiguration, ProfileMutation,
    ProfileMutationCommand, ProfileMutationKind,
};
use uuid::Uuid;

use crate::dag_run_autonomous::model_catalog::{
    ModelCatalog, TaskLaneKind, active_model_catalog, find_benchmark_model_in,
};
use crate::execution_supervisor::{BootRecoveryReport, ExecutionRunner};
use crate::{RuntimeError, profile_error_to_runtime};

use super::circuit_breaker::{
    FallbackSelectionContext, ModelAutoFailoverReceipt, ProviderFailureKind,
    ProviderFailureObservation,
};
use super::{DagRunDispatchError, DagRunRuntimeDispatcher};

const AUTO_FAILOVER_REQUEST_NAMESPACE: Uuid =
    Uuid::from_u128(0x9f14_7d2c_5e83_4b90_a6c1_3d78_1209_f4e2);

/// Callback invoked whenever automatic attempt-boundary model failover commits cleanly.
pub type AutoFailoverReceiptHook = Arc<dyn Fn(&ModelAutoFailoverReceipt) + Send + Sync>;

/// Opt-in policy activating automatic attempt-boundary model failover inside
/// [`DagRunRuntimeDispatcher`] when a turn hits quota/rate-limit or trips a circuit breaker.
#[derive(Debug, Clone, Default)]
pub struct AutoFailoverPolicy {
    pub catalog_override: Option<Arc<ModelCatalog>>,
    pub available_providers: BTreeSet<CliEngine>,
    pub task_lane: Option<TaskLaneKind>,
    pub max_auto_switches_per_turn: Option<u32>,
}

/// Command to attempt automatic attempt-boundary model failover for a `SuspendedQuota` member
/// using [`super::ProviderCircuitBreakerRegistry`] and the active [`ModelCatalog`] fallback chain.
#[derive(Debug, Clone)]
pub struct AutoModelFailoverCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub failure_kind: ProviderFailureKind,
    pub retry_after_ms: Option<i64>,
    pub task_lane: Option<TaskLaneKind>,
    pub available_providers: BTreeSet<CliEngine>,
    pub catalog_override: Option<Arc<ModelCatalog>>,
    pub max_auto_switches_per_turn: Option<u32>,
    pub observed_at_ms: i64,
}

/// Reason why automatic failover did not switch models and escalated to `SuspendedQuota` /
/// Decision Inbox instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutoFailoverEscalationReason {
    /// Every candidate in the acyclic fallback chain was excluded, unavailable, or benched.
    FallbackChainExhausted,
    /// The member reached `max_auto_switches_per_turn` at the same `committed_seen_seq`.
    FlappingCapReached { max_switches: u32 },
}

/// Outcome of [`DagRunRuntimeDispatcher::attempt_auto_model_failover`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AutoFailoverAttemptOutcome {
    Switched {
        switch_outcome: Box<DagRunModelSwitchOutcome>,
        receipt: Box<ModelAutoFailoverReceipt>,
    },
    EscalatedToSuspendedQuota {
        member: Box<DagRunMemberRecord>,
        reason: AutoFailoverEscalationReason,
    },
}

/// Target model/profile change applied during attempt-boundary quota failover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagRunModelSwitchTarget {
    /// Mutate the specified `AgentProfile`'s [`ExecutionPreference`] at `expected_profile_revision`
    /// and rebind/requeue the `SuspendedQuota` member.
    UpdateProfilePreference {
        request_id: Uuid,
        profile_id: AgentProfileId,
        expected_profile_revision: AgentProfileRevision,
        new_preference: ExecutionPreference,
    },
    /// Rebind the `SuspendedQuota` member to an existing active `AgentProfileId`
    /// that already has a configured [`ExecutionPreference`].
    RebindActiveProfile { new_profile_id: AgentProfileId },
}

/// Command to switch a `SuspendedQuota` member's model/profile at an attempt boundary
/// without losing any unread events (`committed_seen_seq` preserved).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwitchDagRunMemberModelCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub target: DagRunModelSwitchTarget,
    pub updated_at_ms: i64,
}

/// Receipt returned after switching a `SuspendedQuota` member's model and requeuing it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunModelSwitchOutcome {
    pub member: DagRunMemberRecord,
    pub profile_id: AgentProfileId,
    pub profile_revision: AgentProfileRevision,
    pub resolved_preference: ExecutionPreference,
}

type ResolvedProfileSwitch = (AgentProfileId, AgentProfileRevision, ExecutionPreference);

/// Summary of reconciling in-flight `Working` DAG-run members alongside launch-ledger boot recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunBootRecoveryReport {
    pub supervisor_report: BootRecoveryReport,
    pub reconciled_members: Vec<DagRunMemberRecord>,
}

pub(super) enum ProfileSwitchError {
    Missing(AgentProfileId),
    Inactive(AgentProfileId),
    MissingExecutionPreference,
    ProfileCatalog(AgentProfileError),
}

impl From<AgentProfileError> for ProfileSwitchError {
    fn from(error: AgentProfileError) -> Self {
        Self::ProfileCatalog(error)
    }
}

impl From<ProfileSwitchError> for DagRunDispatchError {
    fn from(error: ProfileSwitchError) -> Self {
        match error {
            ProfileSwitchError::Missing(id) => Self::ProfileMissing(id),
            ProfileSwitchError::Inactive(id) => Self::ProfileInactive(id),
            ProfileSwitchError::MissingExecutionPreference => {
                Self::SnapshotValidation(SnapshotValidationError::MissingExecutionPreference)
            }
            ProfileSwitchError::ProfileCatalog(err) => Self::ProfileCatalog(err),
        }
    }
}

pub(super) fn map_profile_switch_to_runtime(error: ProfileSwitchError) -> RuntimeError {
    match error {
        ProfileSwitchError::Missing(_) => RuntimeError::NotFound,
        ProfileSwitchError::Inactive(_) => RuntimeError::Conflict,
        ProfileSwitchError::MissingExecutionPreference => RuntimeError::InvalidInput,
        ProfileSwitchError::ProfileCatalog(err) => profile_error_to_runtime(err),
    }
}

/// Shared profile resolution/mutation boundary for `SuspendedQuota` model switches,
/// guaranteeing `OperationsCatalog` and `AgentProfileCatalog` locks are never held together.
pub(super) fn resolve_or_update_switch_profile(
    guard: &mut AgentProfileCatalog,
    target: &DagRunModelSwitchTarget,
    updated_at_ms: i64,
) -> Result<(AgentProfileId, AgentProfileRevision, ExecutionPreference), ProfileSwitchError> {
    match target {
        DagRunModelSwitchTarget::UpdateProfilePreference {
            request_id,
            profile_id,
            expected_profile_revision,
            new_preference,
        } => {
            let existing = guard
                .resolve(*profile_id)?
                .ok_or(ProfileSwitchError::Missing(*profile_id))?;
            if existing.lifecycle_state() != AgentProfileLifecycleState::Active {
                return Err(ProfileSwitchError::Inactive(*profile_id));
            }
            let config = ProfileConfiguration::new(
                existing.display_name().to_owned(),
                Some(new_preference.preferred_model().to_owned()),
                new_preference.preferred_reasoning().map(str::to_owned),
                existing.base_capabilities().to_vec(),
            )?
            .with_persona_skill_id(existing.persona_skill_id().map(str::to_owned))?
            .with_execution_preference(Some(new_preference.clone()));
            let observed_at =
                TimestampMillis::new(updated_at_ms).map_err(AgentProfileError::from)?;
            let mutation = ProfileMutationCommand::new(
                *request_id,
                *profile_id,
                *expected_profile_revision,
                ProfileMutation::Update(config),
                observed_at,
            )?;
            let receipt = guard.mutate_profile(&mutation)?;
            let updated = receipt.profile();
            let resolved_pref = updated
                .execution_preference()
                .cloned()
                .ok_or(ProfileSwitchError::MissingExecutionPreference)?;
            Ok((*profile_id, updated.revision(), resolved_pref))
        }
        DagRunModelSwitchTarget::RebindActiveProfile { new_profile_id } => {
            let profile = guard
                .resolve(*new_profile_id)?
                .ok_or(ProfileSwitchError::Missing(*new_profile_id))?;
            if profile.lifecycle_state() != AgentProfileLifecycleState::Active {
                return Err(ProfileSwitchError::Inactive(*new_profile_id));
            }
            let resolved_pref = profile
                .execution_preference()
                .cloned()
                .ok_or(ProfileSwitchError::MissingExecutionPreference)?;
            Ok((*new_profile_id, profile.revision(), resolved_pref))
        }
    }
}

pub(super) fn resolve_allowed_switch_profile(
    profiles: &mut AgentProfileCatalog,
    target: &DagRunModelSwitchTarget,
    expected_profile_id: AgentProfileId,
    excluded_models: &BTreeSet<String>,
    updated_at_ms: i64,
) -> Result<Result<ResolvedProfileSwitch, DagRunError>, ProfileSwitchError> {
    if let DagRunModelSwitchTarget::UpdateProfilePreference {
        profile_id,
        new_preference,
        ..
    } = target
    {
        if *profile_id != expected_profile_id {
            return Ok(Err(DagRunError::InvalidStateTransition(
                "quota preference update must target the member's current profile",
            )));
        }
        if heterarchy_orchestration_sessions::is_retired_model_id(new_preference.preferred_model())
            || heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set(
                new_preference.preferred_model(),
                excluded_models,
            )
        {
            return Ok(Err(DagRunError::ExcludedModelForbidden {
                model: new_preference.preferred_model().to_owned(),
            }));
        }
    }
    let resolved = resolve_or_update_switch_profile(profiles, target, updated_at_ms)?;
    if heterarchy_orchestration_sessions::is_retired_model_id(resolved.2.preferred_model())
        || heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set(
            resolved.2.preferred_model(),
            excluded_models,
        )
    {
        return Ok(Err(DagRunError::ExcludedModelForbidden {
            model: resolved.2.preferred_model().to_owned(),
        }));
    }
    Ok(Ok(resolved))
}

pub(super) fn recover_completed_member_profile_switch(
    profiles: &AgentProfileCatalog,
    target: &DagRunModelSwitchTarget,
    member: &DagRunMemberRecord,
) -> Result<Option<DagRunModelSwitchOutcome>, ProfileSwitchError> {
    if !matches!(
        member.member_state(),
        DagRunMemberState::Waiting | DagRunMemberState::WakeQueued
    ) {
        return Ok(None);
    }

    let (profile_id, preference, minimum_revision) = match target {
        DagRunModelSwitchTarget::UpdateProfilePreference {
            request_id,
            profile_id,
            expected_profile_revision,
            new_preference,
        } => {
            if member.identity().profile_id() != *profile_id {
                return Ok(None);
            }
            let Some(receipt) = profiles.mutation_receipt(*request_id)? else {
                return Ok(None);
            };
            if receipt.profile_id() != *profile_id
                || receipt.expected_revision() != Some(*expected_profile_revision)
                || receipt.kind() != ProfileMutationKind::Update
                || receipt.profile().execution_preference() != Some(new_preference)
            {
                return Ok(None);
            }
            (
                *profile_id,
                new_preference.clone(),
                receipt.profile().revision(),
            )
        }
        DagRunModelSwitchTarget::RebindActiveProfile { new_profile_id } => {
            if member.identity().profile_id() != *new_profile_id {
                return Ok(None);
            }
            let Some(profile) = profiles.resolve(*new_profile_id)? else {
                return Ok(None);
            };
            if profile.lifecycle_state() != AgentProfileLifecycleState::Active {
                return Ok(None);
            }
            let Some(preference) = profile.execution_preference().cloned() else {
                return Ok(None);
            };
            (*new_profile_id, preference, profile.revision())
        }
    };

    let Some(current) = profiles.resolve(profile_id)? else {
        return Ok(None);
    };
    if current.lifecycle_state() != AgentProfileLifecycleState::Active
        || current.revision() < minimum_revision
        || current.execution_preference() != Some(&preference)
    {
        return Ok(None);
    }
    Ok(Some(DagRunModelSwitchOutcome {
        member: member.clone(),
        profile_id,
        profile_revision: current.revision(),
        resolved_preference: preference,
    }))
}

impl<R: ExecutionRunner + 'static> DagRunRuntimeDispatcher<R> {
    /// Explicitly transition an in-flight `Working` member to `SuspendedQuota` while preserving
    /// `committed_seen_seq` unchanged.
    ///
    /// # Errors
    /// Rejects non-`Working` members, snapshot mismatches, or catalog persistence failures.
    pub fn suspend_member_for_quota(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        member_id: Uuid,
        expected_snapshot_id: Uuid,
        observed_at_ms: i64,
    ) -> Result<DagRunMemberRecord, DagRunDispatchError> {
        let mut catalog = self.lock_operations()?;
        Ok(
            catalog.fail_or_suspend_dag_run_member_turn(FailOrSuspendDagRunTurnCommand {
                workspace_id,
                dag_run_id,
                member_id,
                expected_snapshot_id,
                disposition: DagRunTurnFailureDisposition::QuotaExceeded,
                consume_turn: false,
                observed_at_ms,
            })?,
        )
    }

    /// Switch a `SuspendedQuota` member's model/profile at an attempt boundary and requeue it
    /// without losing a single unread event (`committed_seen_seq` preserved).
    ///
    /// # Errors
    /// Rejects non-`SuspendedQuota` members, missing/inactive profiles, missing preferences,
    /// stale profile revisions, or catalog failures.
    pub fn switch_member_model_and_requeue(
        &self,
        command: &SwitchDagRunMemberModelCommand,
    ) -> Result<DagRunModelSwitchOutcome, DagRunDispatchError> {
        let current_member = {
            let catalog = self.lock_operations()?;
            catalog.dag_run_member_for_profile_switch(
                command.workspace_id,
                command.dag_run_id,
                command.member_id,
            )?
        };
        let excluded_models = {
            let catalog = self.lock_operations()?;
            catalog
                .effective_dag_run_excluded_models(command.workspace_id, Some(command.dag_run_id))?
        };
        if current_member.member_state() != DagRunMemberState::SuspendedQuota {
            let completed = {
                let profiles = self.lock_profiles()?;
                recover_completed_member_profile_switch(
                    &profiles,
                    &command.target,
                    &current_member,
                )?
            };
            if let Some(outcome) = completed {
                if heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set(
                    outcome.resolved_preference.preferred_model(),
                    &excluded_models,
                ) {
                    return Err(DagRunError::ExcludedModelForbidden {
                        model: outcome.resolved_preference.preferred_model().to_owned(),
                    }
                    .into());
                }
                return Ok(outcome);
            }
            return Err(DagRunError::InvalidStateTransition(
                "only SuspendedQuota members can switch profile and requeue",
            )
            .into());
        }
        let expected_profile_id = current_member.identity().profile_id();
        let (profile_id, profile_revision, resolved_preference) = {
            let mut guard = self.lock_profiles()?;
            resolve_allowed_switch_profile(
                &mut guard,
                &command.target,
                expected_profile_id,
                &excluded_models,
                command.updated_at_ms,
            )??
        };

        let member = {
            let mut catalog = self.lock_operations()?;
            catalog.switch_dag_run_member_profile_with_model_and_requeue(
                SwitchDagRunMemberProfileCommand {
                    workspace_id: command.workspace_id,
                    dag_run_id: command.dag_run_id,
                    member_id: command.member_id,
                    expected_profile_id,
                    new_profile_id: profile_id,
                    updated_at_ms: command.updated_at_ms,
                },
                resolved_preference.preferred_model(),
            )?
        };

        Ok(DagRunModelSwitchOutcome {
            member,
            profile_id,
            profile_revision,
            resolved_preference,
        })
    }

    /// Attempt automatic attempt-boundary model failover for a `SuspendedQuota` member:
    /// 1. Trips the [`super::ProviderCircuitBreakerRegistry`] for the failing `(provider, model_id)`
    ///    honoring `Retry-After` or catalog/model cooldown parameters.
    /// 2. Enforces the per-turn anti-flapping cap (`max_auto_switches_per_turn`, default `3`).
    /// 3. Walks the acyclic `fallback_chain` strictly filtering out `excluded_models`, retired
    ///    models, unavailable providers, and benched circuits.
    /// 4. Invokes [`Self::switch_member_model_and_requeue`] (`SwitchDagRunMemberModelCommand`)
    ///    so `committed_seen_seq` is 100% preserved and the member transitions `SuspendedQuota ->
    ///    WakeQueued`, emitting a [`ModelAutoFailoverReceipt`].
    /// 5. Escalates cleanly to [`AutoFailoverAttemptOutcome::EscalatedToSuspendedQuota`] only
    ///    when the fallback chain is exhausted or the anti-flapping cap is reached.
    ///
    /// # Errors
    /// Rejects non-`SuspendedQuota` members, missing/inactive profiles, or catalog errors.
    pub fn attempt_auto_model_failover(
        &self,
        command: &AutoModelFailoverCommand,
    ) -> Result<AutoFailoverAttemptOutcome, DagRunDispatchError> {
        let member_ctx = self.load_auto_failover_member_context(command)?;
        let catalog = command
            .catalog_override
            .clone()
            .unwrap_or_else(active_model_catalog);
        let from_provider = member_ctx.current_pref.cli_engine();
        let from_model_id = member_ctx.current_pref.preferred_model().to_owned();
        let model_cooldown_seconds = resolve_model_cooldown_seconds(
            &catalog,
            &from_model_id,
            from_provider,
            command.task_lane,
        );

        let circuit_outcome = self
            .circuit_breaker
            .record_failure(&ProviderFailureObservation {
                provider: from_provider,
                model_id: from_model_id.clone(),
                kind: command.failure_kind,
                retry_after_ms: command.retry_after_ms,
                model_cooldown_seconds,
                observed_at_ms: command.observed_at_ms,
            });
        let cooldown_until_ms = circuit_outcome.cooldown_until_ms.unwrap_or_else(|| {
            command
                .observed_at_ms
                .saturating_add(self.circuit_breaker.config().default_cooldown_ms)
        });

        let preserved_committed_seen_seq = member_ctx.current_member.committed_seen_seq();
        let effective_cap = command
            .max_auto_switches_per_turn
            .unwrap_or(catalog.max_auto_switches_per_turn);
        let switch_ordinal = match self.circuit_breaker.try_reserve_turn_auto_switch(
            command.dag_run_id,
            command.member_id,
            preserved_committed_seen_seq,
            Some(effective_cap),
        ) {
            Ok(ordinal) => ordinal,
            Err(max_switches) => {
                return Ok(AutoFailoverAttemptOutcome::EscalatedToSuspendedQuota {
                    member: Box::new(member_ctx.current_member),
                    reason: AutoFailoverEscalationReason::FlappingCapReached { max_switches },
                });
            }
        };

        let Some(selected) =
            self.circuit_breaker
                .select_fallback_candidate(&FallbackSelectionContext {
                    catalog: &catalog,
                    current_model_id: &from_model_id,
                    role_kind: member_ctx.current_member.role_kind(),
                    task_lane: command.task_lane,
                    excluded_models: &member_ctx.excluded_models,
                    available_providers: &command.available_providers,
                    now_ms: command.observed_at_ms,
                })
        else {
            self.circuit_breaker.rollback_turn_auto_switch(
                command.dag_run_id,
                command.member_id,
                preserved_committed_seen_seq,
            );
            return Ok(AutoFailoverAttemptOutcome::EscalatedToSuspendedQuota {
                member: Box::new(member_ctx.current_member),
                reason: AutoFailoverEscalationReason::FallbackChainExhausted,
            });
        };

        self.commit_selected_auto_failover(
            command,
            &member_ctx,
            from_provider,
            from_model_id,
            selected,
            cooldown_until_ms,
            switch_ordinal,
        )
    }

    fn load_auto_failover_member_context(
        &self,
        command: &AutoModelFailoverCommand,
    ) -> Result<AutoFailoverMemberContext, DagRunDispatchError> {
        let current_member = {
            let catalog = self.lock_operations()?;
            catalog.dag_run_member_for_profile_switch(
                command.workspace_id,
                command.dag_run_id,
                command.member_id,
            )?
        };
        if current_member.member_state() != DagRunMemberState::SuspendedQuota {
            return Err(DagRunError::InvalidStateTransition(
                "auto model failover requires a SuspendedQuota member",
            )
            .into());
        }
        let excluded_models = {
            let catalog = self.lock_operations()?;
            catalog
                .effective_dag_run_excluded_models(command.workspace_id, Some(command.dag_run_id))?
        };
        let profile_id = current_member.identity().profile_id();
        let (expected_profile_revision, current_pref) = {
            let profiles = self.lock_profiles()?;
            let profile = profiles
                .resolve(profile_id)?
                .ok_or(DagRunDispatchError::ProfileMissing(profile_id))?;
            if profile.lifecycle_state() != AgentProfileLifecycleState::Active {
                return Err(DagRunDispatchError::ProfileInactive(profile_id));
            }
            let pref = profile
                .execution_preference()
                .cloned()
                .ok_or(SnapshotValidationError::MissingExecutionPreference)?;
            (profile.revision(), pref)
        };
        Ok(AutoFailoverMemberContext {
            current_member,
            excluded_models,
            profile_id,
            expected_profile_revision,
            current_pref,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_selected_auto_failover(
        &self,
        command: &AutoModelFailoverCommand,
        member_ctx: &AutoFailoverMemberContext,
        from_provider: CliEngine,
        from_model_id: String,
        selected: super::circuit_breaker::SelectedFallbackCandidate,
        cooldown_until_ms: i64,
        switch_ordinal: u32,
    ) -> Result<AutoFailoverAttemptOutcome, DagRunDispatchError> {
        let preserved_committed_seen_seq = member_ctx.current_member.committed_seen_seq();
        let new_preference = match ExecutionPreference::new(
            selected.provider,
            selected.model_id.clone(),
            Some(selected.effect.clone()),
            member_ctx.current_pref.capabilities().to_vec(),
            member_ctx.current_pref.role_prompt_ref(),
        ) {
            Ok(pref) => pref,
            Err(err) => {
                self.circuit_breaker.rollback_turn_auto_switch(
                    command.dag_run_id,
                    command.member_id,
                    preserved_committed_seen_seq,
                );
                return Err(DagRunDispatchError::ProfileCatalog(err));
            }
        };

        let request_id = derive_auto_failover_request_id(
            command.workspace_id,
            command.dag_run_id,
            command.member_id,
            preserved_committed_seen_seq,
            switch_ordinal,
            &from_model_id,
            &selected.model_id,
        );
        let switch_command = SwitchDagRunMemberModelCommand {
            workspace_id: command.workspace_id,
            dag_run_id: command.dag_run_id,
            member_id: command.member_id,
            target: DagRunModelSwitchTarget::UpdateProfilePreference {
                request_id,
                profile_id: member_ctx.profile_id,
                expected_profile_revision: member_ctx.expected_profile_revision,
                new_preference,
            },
            updated_at_ms: command
                .observed_at_ms
                .max(member_ctx.current_member.updated_at_ms()),
        };

        let switch_outcome = match self.switch_member_model_and_requeue(&switch_command) {
            Ok(outcome) => outcome,
            Err(err) => {
                self.circuit_breaker.rollback_turn_auto_switch(
                    command.dag_run_id,
                    command.member_id,
                    preserved_committed_seen_seq,
                );
                return Err(err);
            }
        };

        let receipt = ModelAutoFailoverReceipt {
            workspace_id: command.workspace_id,
            dag_run_id: command.dag_run_id,
            member_id: command.member_id,
            roster_name: switch_outcome.member.roster_name().to_owned(),
            from_provider,
            from_model_id,
            to_provider: selected.provider,
            to_model_id: selected.model_id,
            to_effect: selected.effect,
            failure_kind: command.failure_kind,
            cooldown_until_ms,
            switch_ordinal_for_turn: switch_ordinal,
            preserved_committed_seen_seq,
            switched_at_ms: command.observed_at_ms,
        };
        if let Some(hook) = &self.on_auto_failover {
            hook(&receipt);
        }

        Ok(AutoFailoverAttemptOutcome::Switched {
            switch_outcome: Box::new(switch_outcome),
            receipt: Box::new(receipt),
        })
    }

    /// Reconcile launch-ledger records on daemon boot and release any stranded `Working`
    /// DAG-run members in `(workspace_id, dag_run_id)` while preserving `committed_seen_seq`.
    ///
    /// # Errors
    /// Returns boot-recovery or catalog persistence errors.
    pub async fn recover_dag_run_on_boot(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        reconciled_at_ms: i64,
    ) -> Result<DagRunBootRecoveryReport, DagRunDispatchError> {
        let supervisor_report = self
            .supervisor
            .recover_on_boot(Some(workspace_id), reconciled_at_ms)
            .await?;

        let mut not_started_snapshots = BTreeSet::new();
        for entry in &supervisor_report.entries {
            if matches!(entry.ledger.state(), LaunchLedgerState::NotStarted { .. }) {
                not_started_snapshots.insert(entry.ledger.snapshot_id());
            }
        }

        let reconciled_members = {
            let mut catalog = self.lock_operations()?;
            let Some(snapshot) = catalog.get_dag_run_snapshot(workspace_id, dag_run_id)? else {
                return Err(DagRunError::NotFound("dag run").into());
            };
            let mut updated = Vec::new();
            for member in snapshot.members() {
                if member.member_state() == DagRunMemberState::Working
                    && let Some(active_snapshot_id) = member.active_snapshot_id()
                {
                    let disposition = if not_started_snapshots.contains(&active_snapshot_id) {
                        DagRunTurnFailureDisposition::TransientRetry
                    } else {
                        DagRunTurnFailureDisposition::Stopped
                    };
                    let reconciled = catalog.fail_or_suspend_dag_run_member_turn(
                        FailOrSuspendDagRunTurnCommand {
                            workspace_id,
                            dag_run_id,
                            member_id: member.member_id(),
                            expected_snapshot_id: active_snapshot_id,
                            disposition,
                            consume_turn: false,
                            observed_at_ms: reconciled_at_ms.max(member.updated_at_ms()),
                        },
                    )?;
                    updated.push(reconciled);
                }
            }
            updated
        };

        Ok(DagRunBootRecoveryReport {
            supervisor_report,
            reconciled_members,
        })
    }
}

pub(super) fn resolve_model_cooldown_seconds(
    catalog: &ModelCatalog,
    model_id: &str,
    provider: CliEngine,
    task_lane: Option<TaskLaneKind>,
) -> Option<u64> {
    find_benchmark_model_in(catalog, model_id, Some(provider))
        .and_then(|spec| spec.min_switch_cooldown_seconds)
        .or_else(|| {
            task_lane
                .and_then(|lane| catalog.lane(lane))
                .and_then(|lane_spec| lane_spec.min_switch_cooldown_seconds)
        })
        .or(Some(catalog.default_switch_cooldown_seconds))
}

struct AutoFailoverMemberContext {
    current_member: DagRunMemberRecord,
    excluded_models: BTreeSet<String>,
    profile_id: AgentProfileId,
    expected_profile_revision: AgentProfileRevision,
    current_pref: ExecutionPreference,
}

fn derive_auto_failover_request_id(
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
    committed_seen_seq: u64,
    switch_ordinal: u32,
    from_model_id: &str,
    to_model_id: &str,
) -> Uuid {
    let mut bytes = Vec::with_capacity(64 + from_model_id.len() + to_model_id.len());
    bytes.extend_from_slice(workspace_id.into_uuid().as_bytes());
    bytes.extend_from_slice(dag_run_id.as_bytes());
    bytes.extend_from_slice(member_id.as_bytes());
    bytes.extend_from_slice(&committed_seen_seq.to_be_bytes());
    bytes.extend_from_slice(&switch_ordinal.to_be_bytes());
    bytes.extend_from_slice(from_model_id.as_bytes());
    bytes.push(0);
    bytes.extend_from_slice(to_model_id.as_bytes());
    Uuid::new_v5(&AUTO_FAILOVER_REQUEST_NAMESPACE, &bytes)
}

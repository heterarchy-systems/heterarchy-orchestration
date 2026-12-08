use std::collections::{BTreeMap, BTreeSet};

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::{
    AddDagRunMemberCommand, ClaimDagRunTurnCommand, CompleteDagRunTurnCommand, CreateDagRunCommand,
    CreateDagRunVerificationPanelCommand, DagRunClaimedTurnBatch, DagRunCommitOid,
    DagRunConvergenceGateOutcome, DagRunError, DagRunEventRecord, DagRunEventsPage,
    DagRunMemberRecord, DagRunMemberState, DagRunRecord, DagRunSnapshot, DagRunVerdictRecord,
    DagRunVerificationPanelRecord, FailOrSuspendDagRunTurnCommand, ForgeDagRunCreatePreflight,
    ForgeDagRunCreateSpec, KillDagRunMemberCommand, LatestExecutionSnapshot,
    PostDagRunEventCommand, PostDagRunEventOutcome, ReadDagRunEventsQuery,
    RecordDagRunConvergenceCommand, RecordDagRunVerdictCommand, ReplaceWorkspaceModelPolicyCommand,
    SettleDagRunCommand, SwitchDagRunMemberProfileCommand, WorkspaceModelPolicyMutation,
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
}

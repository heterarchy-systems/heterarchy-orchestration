//! Shared execution context for background autonomous DAG-run drivers:
//! member admission, structured event chunk posting, standalone & Forge-backed
//! turn dispatch with transient retries, and quorum verdict/convergence settlement.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use forge_domain::{ActivityId, AuthenticatedPrincipal, DirectTokenId, WorkspaceId};
use heterarchy_contracts::{LeasePolicy, RuntimePolicy, StaffingPolicyKind};
use heterarchy_dag_engine::{
    CircuitTrippedKind, ConvergenceLoopSpec, ConvergenceRoundRecord, NormalizedRelativePath,
    ReviewerVerdictKind, VerifierOutcomeKind,
};
use heterarchy_orchestration_operations::dag_run::{
    DagRunCircuitTrippedKind, DagRunConvergenceRoundRecord, DagRunReviewerVerdict,
    DagRunVerifierOutcome,
};
use heterarchy_orchestration_operations::{
    AddDagRunMemberCommand, DagRunCommitOid, DagRunEventAuthor, DagRunMemberIdentity,
    DagRunMemberState, DagRunRoleKind, DagRunState, DagRunWorkspaceMode, ExecutionPermissions,
    ExecutionTimeouts, ForgeWorktreeRef, LeaseRef, MAX_EXECUTION_TIMEOUT_MS,
    PostDagRunEventCommand, RecordDagRunVerdictCommand, ReviewVerdictOutcome,
};
use heterarchy_orchestration_runtime::dag_run_autonomous::{
    DagRunProfileSlotSpec, MAX_EVENT_CHUNK_BYTES, MAX_EVENT_CHUNKS, MAX_RELAY_BODY_BYTES,
    MAX_VERDICT_RATIONALE_BYTES, RecruitedDagRunMemberSpec, TaskLaneKind, active_model_catalog,
    clamp_utf8_text, detect_available_cli_providers, extract_clean_dag_run_turn_output,
    resolve_or_create_dag_run_profiles, split_event_body_into_chunks,
};
use heterarchy_orchestration_runtime::dag_run_dispatcher::TurnHandoffDispatchHint;
use heterarchy_orchestration_runtime::execution_supervisor::{
    DagRunMcpServerSpec, SupervisionOutcome,
};
use heterarchy_orchestration_runtime::{
    AutoFailoverAttemptOutcome, AutoFailoverEscalationReason, AutoFailoverPolicy,
    AutoModelFailoverCommand, DEFAULT_QUOTA_EXIT_CODE, DagRunDispatchTurnRequest,
    DagRunTurnDisposition, MAX_AUTO_SWITCHES_PER_TURN, ModelAutoFailoverReceipt,
    ProviderFailureKind, classify_provider_failure, read_bounded_runner_diagnostic_output,
};
use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::dag_run_driver::anchor::{capture_worktree_anchor_async, compute_tree_diff_digest};
use crate::dag_run_http::forge_bridge::dispatch_turn_with_forge_session_raw_with_failover;
use crate::dag_run_http::projections::{ParsedConvergenceInput, execute_converge_dag_run};
use crate::execution_substrate::ExecutionBudgetTracker;
use crate::realtime::RealtimeEventKind;
use crate::wire::dag_run::DagRunConvergenceTarget;
use crate::{ApiError, BackendState, current_timestamp_millis};

const STARTUP_TIMEOUT_MS: u64 = 15_000;
const TERMINATION_GRACE_MS: u64 = 5_000;
const TRANSIENT_RETRY_BACKOFFS_MS: [u64; 3] = [1_500, 2_500, 4_000];

// Domain-separated UUIDv5 namespaces for deterministic run+seat verifier identities.
const VERIFIER_PARTICIPANT_NAMESPACE: Uuid =
    Uuid::from_u128(0x9a4b_1c2d_3e4f_5a6b_8c7d_9e0f_1a2b_3c4d);
const VERIFIER_DIRECT_TOKEN_NAMESPACE: Uuid =
    Uuid::from_u128(0x9a4b_1c2d_3e4f_5a6b_8c7d_9e0f_1a2b_3c4e);
const VERIFIER_OAUTH_GRANT_NAMESPACE: Uuid =
    Uuid::from_u128(0x9a4b_1c2d_3e4f_5a6b_8c7d_9e0f_1a2b_3c4f);

enum TurnLoopAction {
    Retry,
    Finish(DriverTurnResult),
}

/// Live roster entry tracked by an in-process DAG-run driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DriverMemberSlot {
    pub(crate) member_id: Uuid,
    pub(crate) roster_name: String,
    pub(crate) role: DagRunRoleKind,
    pub(crate) profile_id: AgentProfileId,
    pub(crate) provider: CliEngine,
    pub(crate) model_id: String,
    pub(crate) effect: String,
    pub(crate) objective: String,
    pub(crate) allow_subagents: bool,
    pub(crate) write_files: Vec<String>,
}

/// High-level turn completion status for driver orchestration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriverTurnOutcome {
    Done,
    Failed,
    Unknown,
    Cancelled,
}

/// Result of dispatching one DAG-run member turn (including clean output).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DriverTurnResult {
    pub(crate) outcome: DriverTurnOutcome,
    pub(crate) clean_output: String,
}

/// Approving independent Verifier verdict ready for durable recording.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApprovedVerifierInput {
    pub(crate) member_id: Uuid,
    pub(crate) roster_name: String,
    pub(crate) rationale: String,
}

/// Immutable per-run configuration and shared backend handles for one driver task.
#[derive(Clone)]
pub(crate) struct DagRunDriverContext {
    pub(crate) state: BackendState,
    pub(crate) principal: AuthenticatedPrincipal,
    pub(crate) workspace_id: WorkspaceId,
    pub(crate) dag_run_id: Uuid,
    #[allow(dead_code)]
    pub(crate) staffing_policy: StaffingPolicyKind,
    pub(crate) baseline_commit_oid: DagRunCommitOid,
    pub(crate) baseline_tree_blake3: [u8; 32],
    pub(crate) required_verifier_quorum: u32,
    pub(crate) max_members: usize,
    pub(crate) max_total_turns: usize,
    pub(crate) original_prompt: String,
    pub(crate) excluded_models: Vec<String>,
    pub(crate) default_worktree: ForgeWorktreeRef,
    pub(crate) permissions: ExecutionPermissions,
    pub(crate) forge_session_id: Option<Uuid>,
    pub(crate) activity_id: ActivityId,
    pub(crate) lease_id: Uuid,
    pub(crate) lease_policy: LeasePolicy,
    pub(crate) lease_revision: Arc<AtomicU64>,
    pub(crate) lease_expires_at_ms: Arc<AtomicI64>,
    pub(crate) base_participant_id: Uuid,
    pub(crate) base_principal: AuthenticatedPrincipal,
    pub(crate) cancellation: CancellationToken,
    /// Launch request `captureBaseline`; `None` defers to the Coordinator's `dag-recruit` fence.
    /// Not persisted: a resumed run starts with `None`, so the request's choice is lost and the
    /// run relies on a baseline already posted as a `[baseline]` event (unless a fresh
    /// autonomous resume re-reads a Coordinator fence asking for one). Without that event every
    /// failure counts against the criteria (fails closed).
    pub(crate) capture_baseline: Option<bool>,
    /// `[baseline]` result recovered from durable events when a run is resumed.
    pub(crate) recovered_baseline: Option<String>,
    /// Optional task-lane routing hint (`G2`) forwarded to S1 automatic model failover.
    pub(crate) task_lane: Option<TaskLaneKind>,
    /// Optional `G4` bounded convergence loop specification (`Worker <-> Reviewer -> Verifier`).
    pub(crate) convergence_loop: Option<ConvergenceLoopSpec>,
    /// Run-scoped strictly monotonic next `round_ordinal` cursor (`>= 1`), shared across
    /// waves, acceptance fix rounds, and pause/resume boundaries so persisted rounds never collide.
    pub(crate) convergence_round_cursor: Arc<AtomicU32>,
    /// Validated workspace-scoped R2 MCP servers forwarded to turn dispatchers for role filtering.
    pub(crate) mcp_servers: Vec<DagRunMcpServerSpec>,
}

impl DagRunDriverContext {
    #[must_use]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    /// Acquire a fenced [`LeaseRef`] with a monotonically incremented `lease_revision`
    /// and bounded TTL from [`LeasePolicy`].
    pub(crate) fn acquire_turn_lease(&self, now_ms: i64) -> Result<LeaseRef, &'static str> {
        let (revision, expires_at_ms) = self.bump_lease(now_ms);
        LeaseRef::new(self.lease_id, revision, expires_at_ms).map_err(|_| "invalid lease")
    }

    /// Renew the active driver lease on a heartbeat tick, advancing `lease_revision`
    /// monotonically and extending the live deadline by `lease_policy.ttl_ms`.
    pub(crate) fn renew_active_lease(&self, now_ms: i64) -> (u64, i64) {
        let (revision, expires_at_ms) = self.bump_lease(now_ms);
        debug!(
            dag_run_id = %self.dag_run_id,
            lease_id = %self.lease_id,
            lease_revision = revision,
            lease_expires_at_ms = expires_at_ms,
            "renewed active dag_run driver lease heartbeat"
        );
        (revision, expires_at_ms)
    }

    /// Return whether the driver's most recently acquired/renewed lease is still live at `now_ms`.
    #[must_use]
    #[allow(dead_code)]
    pub(crate) fn is_lease_live(&self, now_ms: i64) -> bool {
        let expires_at_ms = self.lease_expires_at_ms.load(Ordering::Acquire);
        expires_at_ms > 0 && now_ms < expires_at_ms
    }

    fn bump_lease(&self, now_ms: i64) -> (u64, i64) {
        let revision = self
            .lease_revision
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        let expires_at_ms = now_ms.saturating_add(self.lease_policy.ttl_ms_i64());
        self.lease_expires_at_ms
            .store(expires_at_ms, Ordering::Release);
        (revision, expires_at_ms)
    }

    /// Probe usable CLI engines configured on the shared `LocalProcessRunner`.
    #[must_use]
    pub(crate) fn available_cli_providers(&self) -> BTreeSet<CliEngine> {
        self.state
            .process_runner
            .current_resolver()
            .map(|resolver| detect_available_cli_providers(&resolver))
            .unwrap_or_default()
    }

    /// Attach structured handoff metadata (`G4`) to the next turn dispatched for `member_id`.
    pub(crate) fn set_next_turn_handoff_hint(
        &self,
        member_id: Uuid,
        hint: TurnHandoffDispatchHint,
    ) {
        self.state
            .dag_run_dispatcher
            .set_next_turn_handoff_hint(self.dag_run_id, member_id, hint);
    }

    /// Return the run-scoped strictly monotonic next `round_ordinal` (`>= 1`).
    #[must_use]
    pub(crate) fn next_convergence_round_ordinal(&self) -> u32 {
        self.convergence_round_cursor.load(Ordering::Acquire).max(1)
    }

    /// Persist one `G4` convergence round record durably in the Operations ledger
    /// and advance the run-scoped `round_ordinal` cursor monotonically.
    pub(crate) async fn record_convergence_round(&self, round: &ConvergenceRoundRecord) {
        self.convergence_round_cursor
            .fetch_max(round.round_ordinal.saturating_add(1), Ordering::AcqRel);
        let Ok(recorded_at_ms) = current_timestamp_millis() else {
            return;
        };
        let op_record = map_convergence_round_to_operations(round);
        let dispatcher = self.state.dag_run_dispatcher.clone();
        let workspace_id = self.workspace_id;
        let dag_run_id = self.dag_run_id;
        let recorded = self
            .state
            .run_catalog(move |_runtime| {
                Ok(dispatcher.record_convergence_round(
                    workspace_id,
                    dag_run_id,
                    op_record,
                    recorded_at_ms,
                ))
            })
            .await;
        if let Ok(Err(err)) = recorded {
            warn!(
                dag_run_id = %self.dag_run_id,
                round_ordinal = round.round_ordinal,
                error = %err,
                "failed to persist convergence round record"
            );
        }
    }

    /// Load declared run-level acceptance criterion IDs for `S3` completion envelope gating.
    pub(crate) async fn load_declared_acceptance_criterion_ids(&self) -> Vec<String> {
        let workspace_id = self.workspace_id;
        let dag_run_id = self.dag_run_id;
        let loaded = self
            .state
            .run_catalog(move |runtime| {
                runtime.list_dag_run_acceptance_criteria(workspace_id, dag_run_id)
            })
            .await;
        match loaded {
            Ok(Ok(items)) => items
                .into_iter()
                .map(|c| c.criterion_id().to_owned())
                .collect(),
            _ => Vec::new(),
        }
    }

    /// Merge run-specific excluded models with Workspace model policy exclusions.
    pub(crate) async fn effective_excluded_models(&self) -> Vec<String> {
        let mut combined: BTreeSet<String> = self.excluded_models.iter().cloned().collect();
        let ws = self.workspace_id;
        if let Ok(workspace_excluded) = self
            .state
            .run_catalog(move |runtime| runtime.get_workspace_excluded_models(ws))
            .await
        {
            combined.extend(workspace_excluded);
        }
        combined.into_iter().collect()
    }

    /// Split and post structured event chunks for this DAG run, publishing
    /// `DagRunEventPosted` for every chunk and recording any woken / coalesced member IDs.
    pub(crate) async fn post_event_chunks(
        &self,
        author_member_id: Option<Uuid>,
        wakeup_header: &str,
        content_body: &str,
        single_separator: &str,
        mut woken_tracker: Option<&mut BTreeSet<Uuid>>,
    ) -> Result<(), ApiError> {
        if self.is_cancelled() {
            return Ok(());
        }
        let clamped = clamp_utf8_text(content_body.trim(), MAX_RELAY_BODY_BYTES);
        let chunks = if let Ok(chunks) = split_event_body_into_chunks(
            wakeup_header,
            &clamped,
            single_separator,
            MAX_EVENT_CHUNK_BYTES,
            MAX_EVENT_CHUNKS,
        ) {
            chunks
        } else {
            let fallback = clamp_utf8_text(
                &clamped,
                MAX_EVENT_CHUNK_BYTES
                    .saturating_mul(MAX_EVENT_CHUNKS)
                    .saturating_sub(wakeup_header.len() + 256),
            );
            split_event_body_into_chunks(
                wakeup_header,
                &fallback,
                single_separator,
                MAX_EVENT_CHUNK_BYTES,
                MAX_EVENT_CHUNKS,
            )
            .unwrap_or_else(|_| vec![clamp_utf8_text(&clamped, MAX_EVENT_CHUNK_BYTES)])
        };

        let author = match author_member_id {
            Some(id) => DagRunEventAuthor::Member(id),
            None => DagRunEventAuthor::System,
        };
        let ws_uuid = self.workspace_id.into_uuid();
        for body in chunks {
            if self.is_cancelled() {
                return Ok(());
            }
            let created_at_ms = current_timestamp_millis()?;
            let command = PostDagRunEventCommand {
                event_id: Uuid::now_v7(),
                workspace_id: self.workspace_id,
                dag_run_id: self.dag_run_id,
                author,
                body,
                created_at_ms,
            };
            let publisher = self.state.clone();
            let posted = self
                .state
                .run_operator_mutation(self.principal, move |runtime| {
                    let result = runtime.post_dag_run_event(&command)?;
                    if let Ok(ref outcome) = result
                        && !outcome.replayed()
                    {
                        publisher.publish_state_changed(
                            RealtimeEventKind::DagRunEventPosted,
                            outcome.event().event_id(),
                            outcome.event().seq().max(1),
                            Some(ws_uuid),
                        );
                    }
                    Ok(result)
                })
                .await?;
            match posted {
                Ok(outcome) => {
                    if let Some(tracker) = woken_tracker.as_deref_mut() {
                        for &id in outcome.woken_member_ids() {
                            tracker.insert(id);
                        }
                        for &id in outcome.coalesced_wake_member_ids() {
                            tracker.insert(id);
                        }
                    }
                }
                Err(err) => {
                    warn!(
                        dag_run_id = %self.dag_run_id,
                        error = %err,
                        "driver event post rejected by domain catalog"
                    );
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    async fn resolve_profiles_for_specs(
        &self,
        profile_requests: Vec<DagRunProfileSlotSpec>,
        existing_used_profiles: BTreeSet<AgentProfileId>,
    ) -> Result<
        BTreeMap<Uuid, heterarchy_orchestration_runtime::dag_run_autonomous::ResolvedDagRunProfile>,
        ApiError,
    > {
        let now_ms = current_timestamp_millis()?;
        let publisher = self.state.clone();
        self.state
            .run_operator_mutation(self.principal, move |runtime| {
                let resolved = resolve_or_create_dag_run_profiles(
                    runtime,
                    &profile_requests,
                    &existing_used_profiles,
                    now_ms,
                )?;
                for entry in resolved.values() {
                    if entry.created {
                        publisher.publish_state_changed(
                            RealtimeEventKind::AgentProfileStateChanged,
                            entry.profile_id.into_uuid(),
                            u64::try_from(entry.revision).unwrap_or_default(),
                            None,
                        );
                    }
                }
                Ok(resolved)
            })
            .await
    }

    async fn admit_single_recruited_member(
        &self,
        coordinator_member_id: Uuid,
        slot_req: &DagRunProfileSlotSpec,
        spec: &RecruitedDagRunMemberSpec,
        resolved: &heterarchy_orchestration_runtime::dag_run_autonomous::ResolvedDagRunProfile,
        seat_ordinal: u32,
    ) -> Result<Option<DriverMemberSlot>, ApiError> {
        let ws_uuid = self.workspace_id.into_uuid();
        let identity = build_member_identity(
            self.dag_run_id,
            slot_req.role_kind,
            resolved.profile_id,
            seat_ordinal,
            self.base_participant_id,
            self.base_principal,
        )?;
        let workspace_mode = match slot_req.role_kind {
            DagRunRoleKind::Worker | DagRunRoleKind::Helper => DagRunWorkspaceMode::Share,
            DagRunRoleKind::Coordinator
            | DagRunRoleKind::Verifier
            | DagRunRoleKind::Monitor
            | DagRunRoleKind::Researcher
            | DagRunRoleKind::Reviewer
            | DagRunRoleKind::Synthesizer => DagRunWorkspaceMode::Inherit,
        };
        let command = AddDagRunMemberCommand {
            member_id: slot_req.member_id,
            workspace_id: self.workspace_id,
            dag_run_id: self.dag_run_id,
            roster_name: spec.roster_name.clone(),
            role_kind: slot_req.role_kind,
            parent_member_id: Some(coordinator_member_id),
            workspace_mode,
            worktree_path: None,
            identity,
            added_at_ms: current_timestamp_millis()?,
        };
        let publisher = self.state.clone();
        let add_result = self
            .state
            .run_operator_mutation(self.principal, move |runtime| {
                let created = runtime.add_dag_run_member(&command)?;
                if let Ok(ref member) = created {
                    publisher.publish_state_changed(
                        RealtimeEventKind::DagRunMemberStateChanged,
                        member.member_id(),
                        member.attempt_epoch().max(1),
                        Some(ws_uuid),
                    );
                }
                Ok(created)
            })
            .await?;
        match add_result {
            Ok(member) => {
                let write_files = if member.role_kind().may_write_workspace() {
                    extract_owned_files_from_brief(&spec.brief)
                } else {
                    Vec::new()
                };
                let objective = match spec.persona_skill_id.as_deref() {
                    Some(skill_id) => {
                        crate::dag_run_http::persona_charter::append_persona_charter_by_id(
                            spec.brief.clone(),
                            skill_id,
                        )
                    }
                    None => spec.brief.clone(),
                };
                Ok(Some(DriverMemberSlot {
                    member_id: member.member_id(),
                    roster_name: member.roster_name().to_owned(),
                    role: member.role_kind(),
                    profile_id: resolved.profile_id,
                    provider: resolved.provider,
                    model_id: resolved.model_id.clone(),
                    effect: resolved.effect.clone(),
                    objective,
                    allow_subagents: spec.allow_subagents,
                    write_files,
                }))
            }
            Err(err) => {
                warn!(
                    dag_run_id = %self.dag_run_id,
                    roster_name = %spec.roster_name,
                    error = %err,
                    "failed to admit recruited dag_run member"
                );
                Ok(None)
            }
        }
    }

    /// Resolve/auto-create non-colliding `AgentProfile`s and admit newly recruited specialists
    /// onto the durable DAG-run roster, publishing `AgentProfileStateChanged` and
    /// `DagRunMemberStateChanged`.
    pub(crate) async fn admit_recruited_specs(
        &self,
        coordinator_member_id: Uuid,
        specs: &[RecruitedDagRunMemberSpec],
        all_members: &mut Vec<DriverMemberSlot>,
    ) -> Result<Vec<DriverMemberSlot>, ApiError> {
        if specs.is_empty() || self.is_cancelled() {
            return Ok(Vec::new());
        }
        let existing_used_profiles: BTreeSet<AgentProfileId> =
            all_members.iter().map(|m| m.profile_id).collect();
        let pending_slots: Vec<(DagRunProfileSlotSpec, &RecruitedDagRunMemberSpec)> = specs
            .iter()
            .map(|spec| {
                (
                    DagRunProfileSlotSpec {
                        member_id: Uuid::now_v7(),
                        role_kind: spec.role.to_dag_run_role(),
                        provider: spec.provider,
                        model_id: spec.model_id.clone(),
                        effect: spec.effect.clone(),
                        persona_skill_id: spec.persona_skill_id.clone(),
                    },
                    spec,
                )
            })
            .collect();
        let profile_requests: Vec<DagRunProfileSlotSpec> =
            pending_slots.iter().map(|(req, _)| req.clone()).collect();
        let resolved_profiles = self
            .resolve_profiles_for_specs(profile_requests, existing_used_profiles)
            .await?;

        let mut admitted = Vec::new();
        let mut next_verifier_seat = u32::try_from(
            all_members
                .iter()
                .filter(|m| m.role == DagRunRoleKind::Verifier)
                .count(),
        )
        .unwrap_or(0);
        for (slot_req, spec) in pending_slots {
            if self.is_cancelled() {
                break;
            }
            let Some(resolved) = resolved_profiles.get(&slot_req.member_id) else {
                continue;
            };
            let seat_ordinal = if slot_req.role_kind == DagRunRoleKind::Verifier {
                let current = next_verifier_seat;
                next_verifier_seat = next_verifier_seat.saturating_add(1);
                current
            } else {
                0
            };
            if let Some(slot) = self
                .admit_single_recruited_member(
                    coordinator_member_id,
                    &slot_req,
                    spec,
                    resolved,
                    seat_ordinal,
                )
                .await?
            {
                all_members.push(slot.clone());
                admitted.push(slot);
            }
        }
        Ok(admitted)
    }

    async fn dispatch_single_turn_attempt(
        &self,
        member: &DriverMemberSlot,
    ) -> Result<heterarchy_orchestration_runtime::DagRunDispatchedTurnOutcome, &'static str> {
        let dispatched_at_ms = current_timestamp_millis().map_err(|_| "clock unavailable")?;
        let lease = self.acquire_turn_lease(dispatched_at_ms)?;
        let timeouts = ExecutionTimeouts::new(
            STARTUP_TIMEOUT_MS,
            MAX_EXECUTION_TIMEOUT_MS,
            TERMINATION_GRACE_MS,
        )
        .map_err(|_| "invalid timeouts")?;
        let request = DagRunDispatchTurnRequest {
            snapshot_request_id: Uuid::now_v7(),
            snapshot_id: Uuid::now_v7(),
            workspace_id: self.workspace_id,
            dag_run_id: self.dag_run_id,
            member_id: member.member_id,
            activity_id: self.activity_id,
            default_worktree: self.default_worktree.clone(),
            lease,
            mcp_grant: None,
            permissions: self.permissions,
            timeouts,
            dispatched_at_ms,
            clean_exit_output: None,
            allow_subagents: member.allow_subagents,
            mcp_servers: self.mcp_servers.clone(),
        };
        let heartbeat_interval = self.lease_policy.heartbeat_duration();
        let auto_failover = self.auto_failover_policy();
        let dispatch_fut = async {
            if let Some(forge_session_id) = self.forge_session_id {
                match dispatch_turn_with_forge_session_raw_with_failover(
                    &self.state,
                    self.principal,
                    request,
                    forge_session_id,
                    Some(auto_failover),
                )
                .await
                {
                    Ok(Ok(outcome)) => Ok(outcome),
                    Ok(Err(_reply)) => Err("forge dispatch rejected"),
                    Err(_) => Err("forge dispatch transport error"),
                }
            } else {
                match self
                    .state
                    .run_dag_run_dispatch_with_failover(
                        self.principal,
                        request,
                        Some(auto_failover),
                    )
                    .await
                {
                    Ok(Ok(outcome)) => Ok(outcome),
                    Ok(Err(_dispatch_err)) => Err("standalone dispatch rejected"),
                    Err(_) => Err("standalone dispatch unavailable"),
                }
            }
        };
        tokio::pin!(dispatch_fut);
        let mut heartbeat = tokio::time::interval(heartbeat_interval);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate tick so the first renewal occurs after `heartbeat_ms`.
        heartbeat.tick().await;
        loop {
            tokio::select! {
                result = &mut dispatch_fut => return result,
                _ = heartbeat.tick() => {
                    if self.is_cancelled() {
                        continue;
                    }
                    if let Ok(now_ms) = current_timestamp_millis() {
                        let _ = self.renew_active_lease(now_ms);
                    }
                }
            }
        }
    }

    /// Dispatch a single DAG-run member turn (standalone or Forge-backed) bounded by
    /// `RuntimePolicy::max_attempts_per_node` transient retries and clean output extraction.
    pub(crate) async fn dispatch_member_turn(&self, member: &DriverMemberSlot) -> DriverTurnResult {
        if self.is_cancelled() {
            return DriverTurnResult {
                outcome: DriverTurnOutcome::Cancelled,
                clean_output: String::new(),
            };
        }

        let mut attempt_budget = ExecutionBudgetTracker::from_policy(&RuntimePolicy::default());
        let max_failover_switches = usize::try_from(MAX_AUTO_SWITCHES_PER_TURN).unwrap_or(3);
        let mut failover_switches = 0usize;
        let mut retry_count = 0usize;
        let max_total_iterations = usize::try_from(attempt_budget.max_attempts_per_node())
            .unwrap_or(3)
            .saturating_add(max_failover_switches.saturating_mul(2));

        for _ in 0..max_total_iterations {
            if self.is_cancelled() {
                return DriverTurnResult {
                    outcome: DriverTurnOutcome::Cancelled,
                    clean_output: String::new(),
                };
            }
            let dispatched = self.dispatch_single_turn_attempt(member).await;
            if self.is_cancelled() {
                return DriverTurnResult {
                    outcome: DriverTurnOutcome::Cancelled,
                    clean_output: String::new(),
                };
            }
            let outcome = match dispatched {
                Ok(outcome) => outcome,
                Err(reason) => {
                    warn!(
                        dag_run_id = %self.dag_run_id,
                        member_id = %member.member_id,
                        roster_name = %member.roster_name,
                        reason,
                        "autonomous driver member turn dispatch failed"
                    );
                    return DriverTurnResult {
                        outcome: DriverTurnOutcome::Failed,
                        clean_output: String::new(),
                    };
                }
            };
            if let TurnLoopAction::Finish(result) = self
                .handle_turn_disposition(
                    member,
                    &outcome,
                    &mut attempt_budget,
                    &mut retry_count,
                    &mut failover_switches,
                    max_failover_switches,
                )
                .await
            {
                return result;
            }
        }
        DriverTurnResult {
            outcome: DriverTurnOutcome::Failed,
            clean_output: String::new(),
        }
    }

    async fn handle_turn_disposition(
        &self,
        member: &DriverMemberSlot,
        outcome: &heterarchy_orchestration_runtime::DagRunDispatchedTurnOutcome,
        attempt_budget: &mut ExecutionBudgetTracker,
        retry_count: &mut usize,
        failover_switches: &mut usize,
        max_failover_switches: usize,
    ) -> TurnLoopAction {
        let max_retries = usize::try_from(attempt_budget.max_attempts_per_node().saturating_sub(1))
            .unwrap_or(0)
            .min(TRANSIENT_RETRY_BACKOFFS_MS.len());
        match &outcome.disposition {
            DagRunTurnDisposition::AutoFailedOver {
                member: switched,
                receipt,
                ..
            } if switched.member_state() == DagRunMemberState::WakeQueued
                && *failover_switches < max_failover_switches =>
            {
                *failover_switches += 1;
                self.emit_auto_failover_receipt_event(receipt).await;
                TurnLoopAction::Retry
            }
            DagRunTurnDisposition::SuspendedQuota { exit_code, .. }
                if outcome.auto_failover_escalation.is_some() =>
            {
                if let Some(reason) = outcome.auto_failover_escalation {
                    self.emit_auto_failover_escalation_event(&member.roster_name, reason)
                        .await;
                }
                TurnLoopAction::Finish(self.classify_dispatched_turn_outcome(outcome))
            }
            DagRunTurnDisposition::SuspendedQuota { exit_code, .. }
                if *failover_switches < max_failover_switches =>
            {
                if self
                    .attempt_driver_quota_auto_failover(member, *exit_code, outcome)
                    .await
                {
                    *failover_switches += 1;
                    TurnLoopAction::Retry
                } else {
                    TurnLoopAction::Finish(self.classify_dispatched_turn_outcome(outcome))
                }
            }
            DagRunTurnDisposition::TransientFailed { member: failed, .. }
                if failed.member_state() == DagRunMemberState::WakeQueued =>
            {
                if *retry_count < max_retries
                    && attempt_budget.record_node_attempt(member.member_id).is_ok()
                {
                    let backoff_ms = TRANSIENT_RETRY_BACKOFFS_MS[*retry_count];
                    *retry_count += 1;
                    if !wait_cancellable(&self.cancellation, Duration::from_millis(backoff_ms))
                        .await
                    {
                        return TurnLoopAction::Finish(DriverTurnResult {
                            outcome: DriverTurnOutcome::Cancelled,
                            clean_output: String::new(),
                        });
                    }
                    return TurnLoopAction::Retry;
                }
                TurnLoopAction::Finish(self.classify_dispatched_turn_outcome(outcome))
            }
            _ => TurnLoopAction::Finish(self.classify_dispatched_turn_outcome(outcome)),
        }
    }

    async fn emit_auto_failover_receipt_event(&self, receipt: &ModelAutoFailoverReceipt) {
        let body = format!(
            "@{} auto-failed over from `{}:{}` to `{}:{}` (effect=`{}`, reason=`{:?}`, switch=#{}, preserved_seq={}, cooldown_until_ms={}).",
            receipt.roster_name,
            receipt.from_provider.as_str(),
            receipt.from_model_id,
            receipt.to_provider.as_str(),
            receipt.to_model_id,
            receipt.to_effect,
            receipt.failure_kind,
            receipt.switch_ordinal_for_turn,
            receipt.preserved_committed_seen_seq,
            receipt.cooldown_until_ms,
        );
        let _ = self
            .post_event_chunks(None, "[model-auto-failover]", &body, "\n", None)
            .await;
    }

    fn auto_failover_policy(&self) -> AutoFailoverPolicy {
        let catalog_override = self
            .state
            .model_catalog_store
            .as_ref()
            .map(|store| store.active())
            .or_else(|| Some(active_model_catalog()));
        AutoFailoverPolicy {
            catalog_override,
            available_providers: self.available_cli_providers(),
            task_lane: self.task_lane,
            max_auto_switches_per_turn: None,
        }
    }

    fn build_auto_failover_command(
        &self,
        member: &DriverMemberSlot,
        exit_code: i32,
        outcome: &heterarchy_orchestration_runtime::DagRunDispatchedTurnOutcome,
    ) -> AutoModelFailoverCommand {
        let observed_at_ms = current_timestamp_millis().unwrap_or_else(|_| {
            outcome
                .committed_snapshot
                .committed_at_ms()
                .saturating_add(1)
        });
        let captured = read_bounded_runner_diagnostic_output(
            &self.state.process_runner,
            outcome.committed_snapshot.snapshot_id(),
            outcome.committed_snapshot.attempt_key(),
        )
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| {
            extract_clean_dag_run_turn_output(
                &self.state.process_runner,
                outcome.committed_snapshot.snapshot_id(),
                outcome.committed_snapshot.attempt_key(),
            )
        });
        let timed_out = matches!(outcome.supervision, SupervisionOutcome::TimedOut { .. });
        let (failure_kind, retry_after_ms) = classify_provider_failure(
            Some(exit_code),
            DEFAULT_QUOTA_EXIT_CODE,
            None,
            (!captured.is_empty()).then_some(captured.as_str()),
            timed_out,
        )
        .unwrap_or((ProviderFailureKind::QuotaExhausted, None));

        let policy = self.auto_failover_policy();
        AutoModelFailoverCommand {
            workspace_id: self.workspace_id,
            dag_run_id: self.dag_run_id,
            member_id: member.member_id,
            failure_kind,
            retry_after_ms,
            task_lane: policy.task_lane,
            available_providers: policy.available_providers,
            catalog_override: policy.catalog_override,
            max_auto_switches_per_turn: policy.max_auto_switches_per_turn,
            observed_at_ms,
        }
    }

    async fn emit_auto_failover_escalation_event(
        &self,
        roster_name: &str,
        reason: AutoFailoverEscalationReason,
    ) {
        let reason_text = match reason {
            AutoFailoverEscalationReason::FallbackChainExhausted => {
                "all fallback_chain candidates are excluded, unavailable, or in cooldown".to_owned()
            }
            AutoFailoverEscalationReason::FlappingCapReached { max_switches } => {
                format!("reached anti-flapping cap max_auto_switches_per_turn={max_switches}")
            }
        };
        let _ = self
            .post_event_chunks(
                None,
                "[decision-required]",
                &format!(
                    "@{roster_name} remains SUSPENDED_QUOTA ({reason_text}); manual model switch required in Decision Inbox."
                ),
                "\n",
                None,
            )
            .await;
    }

    async fn attempt_driver_quota_auto_failover(
        &self,
        member: &DriverMemberSlot,
        exit_code: i32,
        outcome: &heterarchy_orchestration_runtime::DagRunDispatchedTurnOutcome,
    ) -> bool {
        let dispatcher = Arc::clone(&self.state.dag_run_dispatcher);
        let command = self.build_auto_failover_command(member, exit_code, outcome);
        let failover_result =
            tokio::task::spawn_blocking(move || dispatcher.attempt_auto_model_failover(&command))
                .await;

        match failover_result {
            Ok(Ok(AutoFailoverAttemptOutcome::Switched {
                switch_outcome,
                receipt,
            })) => {
                self.state.publish_state_changed(
                    RealtimeEventKind::DagRunMemberStateChanged,
                    switch_outcome.member.member_id(),
                    switch_outcome.member.attempt_epoch().max(1),
                    Some(self.workspace_id.into_uuid()),
                );
                self.emit_auto_failover_receipt_event(&receipt).await;
                true
            }
            Ok(Ok(AutoFailoverAttemptOutcome::EscalatedToSuspendedQuota { reason, .. })) => {
                self.emit_auto_failover_escalation_event(&member.roster_name, reason)
                    .await;
                false
            }
            Ok(Err(err)) => {
                warn!(
                    dag_run_id = %self.dag_run_id,
                    member_id = %member.member_id,
                    error = %err,
                    "auto model failover failed; leaving member SuspendedQuota"
                );
                false
            }
            Err(_) => false,
        }
    }

    fn classify_dispatched_turn_outcome(
        &self,
        outcome: &heterarchy_orchestration_runtime::DagRunDispatchedTurnOutcome,
    ) -> DriverTurnResult {
        let clean_exit = matches!(
            outcome.disposition,
            DagRunTurnDisposition::Completed { exit_code: 0, .. }
        ) && matches!(
            outcome.supervision,
            SupervisionOutcome::Exited { exit_code: 0, .. }
        );
        if clean_exit {
            let clean_output = extract_clean_dag_run_turn_output(
                &self.state.process_runner,
                outcome.committed_snapshot.snapshot_id(),
                outcome.committed_snapshot.attempt_key(),
            );
            return DriverTurnResult {
                outcome: DriverTurnOutcome::Done,
                clean_output,
            };
        }
        let status = if matches!(outcome.supervision, SupervisionOutcome::Unknown { .. }) {
            DriverTurnOutcome::Unknown
        } else {
            DriverTurnOutcome::Failed
        };
        DriverTurnResult {
            outcome: status,
            clean_output: String::new(),
        }
    }

    /// Return `true` when `member_id` is currently durably in `WAKE_QUEUED`.
    pub(crate) async fn is_member_wake_queued(&self, member_id: Uuid) -> bool {
        let ws = self.workspace_id;
        let run_id = self.dag_run_id;
        let principal = self.principal;
        self.state
            .run_catalog(move |runtime| {
                runtime.require_operator(principal)?;
                Ok(runtime
                    .get_dag_run_snapshot(ws, run_id)?
                    .ok()
                    .flatten()
                    .is_some_and(|snap| {
                        snap.members().iter().any(|m| {
                            m.member_id() == member_id
                                && m.member_state() == DagRunMemberState::WakeQueued
                        })
                    }))
            })
            .await
            .unwrap_or(false)
    }

    /// Capture the current worktree `(commit_oid, tree_blake3)` anchor (falling back to the
    /// baseline anchor only for read-only runs).
    pub(crate) async fn capture_converged_anchor(&self) -> Option<(DagRunCommitOid, [u8; 32])> {
        match capture_worktree_anchor_async(self.default_worktree.as_path().to_path_buf()).await {
            Ok(pair) => Some(pair),
            Err(_) if !self.permissions.allow_workspace_write() => {
                Some((self.baseline_commit_oid.clone(), self.baseline_tree_blake3))
            }
            Err(_) => {
                warn!(
                    dag_run_id = %self.dag_run_id,
                    "failed to capture converged worktree anchor for write-enabled run"
                );
                None
            }
        }
    }

    /// Record approving Verifier verdicts and commit a verified handoff candidate into the
    /// durable run state (`SETTLED`, falling back to `CANDIDATE_READY` when staging) using an
    /// explicit deterministic `settlement_request_id` (`HandoffIntentRecord::intent_id`),
    /// returning the committed `commit_oid` string for `HandoffCommitPort`.
    pub(crate) async fn commit_verified_handoff(
        &self,
        intent_id: Uuid,
        has_authors: bool,
        approved_verifiers: &[ApprovedVerifierInput],
        verified_commit_oid: &DagRunCommitOid,
        verified_tree_blake3: [u8; 32],
    ) -> Result<String, &'static str> {
        if self.is_cancelled() {
            return Err("run cancelled before handoff commit");
        }
        let required_quorum = usize::try_from(self.required_verifier_quorum.max(1)).unwrap_or(1);
        if has_authors && approved_verifiers.len() < required_quorum {
            return Err("insufficient verifier quorum for handoff commit");
        }
        let diff_digest =
            compute_tree_diff_digest(&self.baseline_tree_blake3, &verified_tree_blake3);
        if has_authors
            && !self
                .record_approved_verdicts(approved_verifiers, diff_digest)
                .await
        {
            return Err("failed to record approving verifier verdicts");
        }
        if self.is_cancelled() {
            return Err("run cancelled after recording verdicts");
        }
        if self
            .try_converge_target_with_request_id(
                intent_id,
                verified_commit_oid,
                verified_tree_blake3,
                diff_digest,
                DagRunConvergenceTarget::Settled,
                false,
            )
            .await
        {
            return Ok(verified_commit_oid.as_str().to_owned());
        }
        if self.is_cancelled() || (has_authors && approved_verifiers.is_empty()) {
            return Err("handoff settlement rejected");
        }
        if self
            .try_converge_target_with_request_id(
                intent_id,
                verified_commit_oid,
                verified_tree_blake3,
                diff_digest,
                DagRunConvergenceTarget::CandidateReady,
                true,
            )
            .await
        {
            return Ok(verified_commit_oid.as_str().to_owned());
        }
        Err("handoff candidate staging rejected")
    }

    /// Read back an already-settled or candidate-ready `commit_oid` from durable state for
    /// `HandoffCommitPort::read_committed_by_intent` idempotent reconciliation.
    pub(crate) async fn read_committed_handoff_oid(&self, intent_id: Uuid) -> Option<String> {
        let ws = self.workspace_id;
        let run_id = self.dag_run_id;
        let principal = self.principal;
        self.state
            .run_catalog(move |runtime| {
                runtime.require_operator(principal)?;
                Ok(runtime
                    .get_dag_run(ws, run_id)?
                    .ok()
                    .flatten()
                    .and_then(|run| {
                        if run.settlement_request_id() == Some(intent_id)
                            || matches!(
                                run.state(),
                                DagRunState::Settled | DagRunState::CandidateReady
                            )
                        {
                            run.converged_commit_oid()
                                .map(|oid| oid.as_str().to_owned())
                        } else {
                            None
                        }
                    }))
            })
            .await
            .ok()
            .flatten()
    }

    async fn record_approved_verdicts(
        &self,
        approved_verifiers: &[ApprovedVerifierInput],
        diff_digest: [u8; 32],
    ) -> bool {
        let ws_uuid = self.workspace_id.into_uuid();
        for verifier in approved_verifiers {
            if self.is_cancelled() {
                return false;
            }
            let Ok(recorded_at_ms) = current_timestamp_millis() else {
                return false;
            };
            let fallback_rationale = format!(
                "Verified by @{}: implementation and checks accepted.",
                verifier.roster_name
            );
            let raw_rationale = if verifier.rationale.trim().is_empty() {
                fallback_rationale.as_str()
            } else {
                verifier.rationale.trim()
            };
            let rationale = clamp_utf8_text(raw_rationale, MAX_VERDICT_RATIONALE_BYTES);
            let command = RecordDagRunVerdictCommand {
                request_id: Uuid::now_v7(),
                workspace_id: self.workspace_id,
                dag_run_id: self.dag_run_id,
                panel_id: None,
                verifier_member_id: verifier.member_id,
                outcome: ReviewVerdictOutcome::Accepted,
                reviewed_diff_digest: diff_digest,
                rationale,
                recorded_at_ms,
            };
            let publisher = self.state.clone();
            let res = self
                .state
                .run_operator_mutation(self.principal, move |runtime| {
                    let recorded = runtime.record_dag_run_verdict(&command)?;
                    if let Ok(ref verdict) = recorded
                        && !verdict.replayed()
                    {
                        publisher.publish_state_changed(
                            RealtimeEventKind::DagRunVerdictRecorded,
                            verdict.verdict_id(),
                            1,
                            Some(ws_uuid),
                        );
                    }
                    Ok(recorded)
                })
                .await;
            if !matches!(res, Ok(Ok(_))) {
                warn!(
                    dag_run_id = %self.dag_run_id,
                    verifier_member_id = %verifier.member_id,
                    "failed to record approving dag_run verdict"
                );
                return false;
            }
        }
        true
    }

    async fn try_converge_target_with_request_id(
        &self,
        request_id: Uuid,
        converged_commit_oid: &DagRunCommitOid,
        converged_tree_blake3: [u8; 32],
        diff_digest: [u8; 32],
        target: DagRunConvergenceTarget,
        stage_candidate_only: bool,
    ) -> bool {
        let Ok(observed_at_ms) = current_timestamp_millis() else {
            return false;
        };
        let input = ParsedConvergenceInput {
            request_id,
            workspace_id: self.workspace_id,
            dag_run_id: self.dag_run_id,
            converged_commit_oid: converged_commit_oid.clone(),
            converged_tree_blake3,
            converged_diff_digest: diff_digest,
            target: Some(target),
            stage_candidate_only,
            observed_at_ms,
        };
        let publisher = self.state.clone();
        let ws_uuid = self.workspace_id.into_uuid();
        let outcome = self
            .state
            .run_operator_mutation(self.principal, move |runtime| {
                let converged = execute_converge_dag_run(runtime, &input)?;
                if let Ok((ref run, _, _)) = converged
                    && !run.replayed()
                {
                    publisher.publish_state_changed(
                        RealtimeEventKind::DagRunChanged,
                        run.dag_run_id(),
                        run.revision(),
                        Some(ws_uuid),
                    );
                }
                Ok(converged)
            })
            .await;
        match outcome {
            Ok(Ok((run, settled, _))) => {
                settled
                    || matches!(
                        run.state(),
                        DagRunState::Settled | DagRunState::CandidateReady
                    )
            }
            _ => false,
        }
    }

    /// Idempotently award durable `WorkCredit` rows whenever this `DagRun` has reached `SETTLED`.
    pub(crate) async fn award_settlement_work_credits_if_settled(&self) {
        let Ok(awarded_at_ms) = current_timestamp_millis() else {
            return;
        };
        let ws = self.workspace_id;
        let run_id = self.dag_run_id;
        let res = self
            .state
            .run_operator_mutation(self.principal, move |runtime| {
                let is_settled = matches!(
                    runtime.get_dag_run(ws, run_id)?,
                    Ok(Some(run)) if run.state() == DagRunState::Settled
                );
                if !is_settled {
                    return Ok(None);
                }
                runtime
                    .award_dag_run_settlement_work_credits(ws, run_id, awarded_at_ms)
                    .map(Some)
            })
            .await;
        if let Err(err) = res {
            warn!(
                dag_run_id = %self.dag_run_id,
                ?err,
                "failed to award settlement WorkCredit entries for settled DAG run"
            );
        }
    }
}

/// Extract valid normalized relative repository paths from an `OWNED_FILES:` directive
/// embedded in a recruited member brief.
#[must_use]
pub(crate) fn extract_owned_files_from_brief(brief: &str) -> Vec<String> {
    let mut paths = Vec::new();
    let mut seen = BTreeSet::new();
    for line in brief.lines() {
        let trimmed = line.trim();
        let Some(rest) = trimmed
            .strip_prefix("OWNED_FILES:")
            .or_else(|| trimmed.strip_prefix("owned_files:"))
        else {
            continue;
        };
        for raw_token in rest.split([',', ';']) {
            let cleaned = raw_token.trim().trim_matches('`').trim();
            if cleaned.is_empty() {
                continue;
            }
            if let Ok(normalized) = NormalizedRelativePath::try_new(cleaned) {
                let value = normalized.as_str().to_owned();
                if seen.insert(value.clone()) {
                    paths.push(value);
                }
            }
        }
    }
    paths
}

/// Build a 3-axis separated [`DagRunMemberIdentity`] with deterministic run-and-seat
/// `UUIDv5` verifier identifiers (`(dag_run_id, profile_id, seat_ordinal)`).
///
/// When `explicit_verifier_participant_id` is supplied (e.g. a real registered Workspace
/// participant acting as an independent Organization Verifier), that participant identity is
/// preserved so `WorkCredit` attributes to the real participant while still deriving a
/// distinct verifier principal for 3-axis lineage separation.
///
/// # Errors
/// Returns [`ApiError`] if identity construction fails validation.
pub(crate) fn build_member_identity_with_participant(
    dag_run_id: Uuid,
    role_kind: DagRunRoleKind,
    profile_id: AgentProfileId,
    seat_ordinal: u32,
    participant_id_override: Option<Uuid>,
    base_participant_id: Uuid,
    base_principal: AuthenticatedPrincipal,
) -> Result<DagRunMemberIdentity, ApiError> {
    let (participant_id, principal) = if role_kind == DagRunRoleKind::Verifier {
        let mut seed = [0_u8; 36];
        seed[..16].copy_from_slice(dag_run_id.as_bytes());
        seed[16..32].copy_from_slice(profile_id.into_uuid().as_bytes());
        seed[32..36].copy_from_slice(&seat_ordinal.to_be_bytes());

        let verifier_participant = participant_id_override
            .unwrap_or_else(|| Uuid::new_v5(&VERIFIER_PARTICIPANT_NAMESPACE, &seed));
        let verifier_principal = match base_principal {
            AuthenticatedPrincipal::TrustedStdio => AuthenticatedPrincipal::TrustedStdio,
            AuthenticatedPrincipal::DirectToken(_) => AuthenticatedPrincipal::DirectToken(
                DirectTokenId::from_uuid(Uuid::new_v5(&VERIFIER_DIRECT_TOKEN_NAMESPACE, &seed)),
            ),
            AuthenticatedPrincipal::OAuthGrant(_) => {
                AuthenticatedPrincipal::OAuthGrant(forge_domain::OAuthGrantId::from_uuid(
                    Uuid::new_v5(&VERIFIER_OAUTH_GRANT_NAMESPACE, &seed),
                ))
            }
        };
        (verifier_participant, verifier_principal)
    } else {
        (
            participant_id_override.unwrap_or(base_participant_id),
            base_principal,
        )
    };
    DagRunMemberIdentity::new(profile_id, participant_id, principal)
        .map_err(|_| ApiError::InvalidIdentity)
}

/// Build a 3-axis separated [`DagRunMemberIdentity`] with deterministic run-and-seat
/// `UUIDv5` verifier identifiers (`(dag_run_id, profile_id, seat_ordinal)`).
///
/// # Errors
/// Returns [`ApiError`] if identity construction fails validation.
pub(crate) fn build_member_identity(
    dag_run_id: Uuid,
    role_kind: DagRunRoleKind,
    profile_id: AgentProfileId,
    seat_ordinal: u32,
    base_participant_id: Uuid,
    base_principal: AuthenticatedPrincipal,
) -> Result<DagRunMemberIdentity, ApiError> {
    build_member_identity_with_participant(
        dag_run_id,
        role_kind,
        profile_id,
        seat_ordinal,
        None,
        base_participant_id,
        base_principal,
    )
}

async fn wait_cancellable(cancellation: &CancellationToken, duration: Duration) -> bool {
    tokio::select! {
        biased;
        () = cancellation.cancelled() => false,
        () = tokio::time::sleep(duration) => true,
    }
}

fn map_convergence_round_to_operations(
    round: &ConvergenceRoundRecord,
) -> DagRunConvergenceRoundRecord {
    DagRunConvergenceRoundRecord {
        round_ordinal: round.round_ordinal,
        worker_attempt: round.worker_attempt,
        reviewer_verdict: round.reviewer_verdict.map(|v| match v {
            ReviewerVerdictKind::Pending => DagRunReviewerVerdict::Pending,
            ReviewerVerdictKind::Approved => DagRunReviewerVerdict::Approved,
            ReviewerVerdictKind::Rejected => DagRunReviewerVerdict::Rejected,
            ReviewerVerdictKind::Skipped => DagRunReviewerVerdict::Skipped,
        }),
        verifier_outcome: round.verifier_outcome.map(|v| match v {
            VerifierOutcomeKind::Pending => DagRunVerifierOutcome::Pending,
            VerifierOutcomeKind::SkippedFastFail => DagRunVerifierOutcome::SkippedFastFail,
            VerifierOutcomeKind::Passed => DagRunVerifierOutcome::Passed,
            VerifierOutcomeKind::Failed => DagRunVerifierOutcome::Failed,
            VerifierOutcomeKind::Unobserved => DagRunVerifierOutcome::Unobserved,
        }),
        circuit_tripped_kind: round.circuit_tripped_kind.map(|k| match k {
            CircuitTrippedKind::None => DagRunCircuitTrippedKind::None,
            CircuitTrippedKind::MaxRoundsExceeded => DagRunCircuitTrippedKind::MaxRoundsExceeded,
            CircuitTrippedKind::OscillationDetected => {
                DagRunCircuitTrippedKind::OscillationDetected
            }
            CircuitTrippedKind::SpinDetected => DagRunCircuitTrippedKind::SpinDetected,
            CircuitTrippedKind::BudgetExhausted => DagRunCircuitTrippedKind::BudgetExhausted,
        }),
        candidate_tree_blake3_hex: round.candidate_tree_blake3_hex.clone(),
        diff_digest_hex: round.diff_digest_hex.clone(),
        verifier_skipped: round.verifier_skipped,
        rejection_summary: round.rejection_summary.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_verifier_identity_preserves_three_axis_separation()
    -> Result<(), Box<dyn std::error::Error>> {
        let run_id = Uuid::from_u128(0x5001);
        let base_participant = Uuid::from_u128(0x5002);
        let base_principal =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0x5003)));
        let profile_a = AgentProfileId::from_uuid(Uuid::from_u128(0x5010))?;
        let profile_b = AgentProfileId::from_uuid(Uuid::from_u128(0x5011))?;

        let author = build_member_identity(
            run_id,
            DagRunRoleKind::Worker,
            profile_a,
            0,
            base_participant,
            base_principal,
        )
        .map_err(|_| "author identity error")?;
        let verifier_0 = build_member_identity(
            run_id,
            DagRunRoleKind::Verifier,
            profile_b,
            0,
            base_participant,
            base_principal,
        )
        .map_err(|_| "verifier_0 identity error")?;
        let verifier_0_repeat = build_member_identity(
            run_id,
            DagRunRoleKind::Verifier,
            profile_b,
            0,
            base_participant,
            base_principal,
        )
        .map_err(|_| "verifier_0_repeat identity error")?;
        let verifier_1 = build_member_identity(
            run_id,
            DagRunRoleKind::Verifier,
            profile_b,
            1,
            base_participant,
            base_principal,
        )
        .map_err(|_| "verifier_1 identity error")?;

        assert_eq!(verifier_0, verifier_0_repeat);
        assert_ne!(verifier_0.participant_id(), author.participant_id());
        assert_ne!(verifier_0.principal(), author.principal());
        assert_ne!(verifier_0.participant_id(), verifier_1.participant_id());
        assert_ne!(verifier_0.principal(), verifier_1.principal());
        Ok(())
    }

    #[test]
    fn lease_fencing_increments_revision_monotonically_and_expires_after_ttl_without_heartbeat()
    -> Result<(), Box<dyn std::error::Error>> {
        let policy = RuntimePolicy::default().lease;
        assert_eq!(policy.ttl_ms, 90_000);
        assert_eq!(policy.heartbeat_ms, 20_000);

        let lease_id = Uuid::from_u128(0x6101);
        let revision = Arc::new(AtomicU64::new(0));
        let expires_at_ms = Arc::new(AtomicI64::new(0));

        let acquire = |now_ms: i64| -> Result<LeaseRef, &'static str> {
            let rev = revision.fetch_add(1, Ordering::AcqRel).saturating_add(1);
            let deadline = now_ms.saturating_add(policy.ttl_ms_i64());
            expires_at_ms.store(deadline, Ordering::Release);
            LeaseRef::new(lease_id, rev, deadline).map_err(|_| "invalid lease")
        };

        let lease1 = acquire(1_000_000)?;
        assert_eq!(lease1.lease_revision(), 1);
        assert_eq!(lease1.expires_at_ms(), 1_090_000);

        let lease2 = acquire(1_020_000)?;
        assert_eq!(lease2.lease_revision(), 2);
        assert_eq!(lease2.expires_at_ms(), 1_110_000);
        assert!(1_109_999 < expires_at_ms.load(Ordering::Acquire));
        assert!(1_110_000 >= expires_at_ms.load(Ordering::Acquire));

        let lease3 = acquire(1_050_000)?;
        assert_eq!(lease3.lease_revision(), 3);
        assert_eq!(lease3.expires_at_ms(), 1_140_000);
        Ok(())
    }
}

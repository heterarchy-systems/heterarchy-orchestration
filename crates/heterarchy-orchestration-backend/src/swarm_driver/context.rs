//! Shared execution context for background autonomous Swarm drivers:
//! member admission, board chunk posting, standalone & Forge-backed turn
//! dispatch with transient retries, and quorum verdict/convergence settlement.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use forge_domain::{ActivityId, AuthenticatedPrincipal, DirectTokenId, WorkspaceId};
use heterarchy_orchestration_operations::{
    AddSwarmMemberCommand, ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LeaseRef,
    MAX_EXECUTION_TIMEOUT_MS, MessageContext, PostSwarmMessageCommand, RecordSwarmVerdictCommand,
    ReviewVerdictOutcome, SwarmCommitOid, SwarmMemberIdentity, SwarmMemberState,
    SwarmMessageAuthor, SwarmRoleKind, SwarmRunMode, SwarmRunState, SwarmWorkspaceMode,
};
use heterarchy_orchestration_runtime::execution_supervisor::SupervisionOutcome;
use heterarchy_orchestration_runtime::swarm_autonomous::{
    MAX_BOARD_CHUNK_BYTES, MAX_BOARD_MESSAGE_CHUNKS, MAX_RELAY_BODY_BYTES,
    MAX_VERDICT_RATIONALE_BYTES, RecruitedSwarmMemberSpec, SwarmProfileSlotSpec, clamp_utf8_text,
    detect_available_cli_providers, extract_clean_swarm_turn_output,
    resolve_or_create_swarm_profiles, split_board_body_into_chunks,
};
use heterarchy_orchestration_runtime::{SwarmDispatchTurnRequest, SwarmTurnDisposition};
use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;
use tracing::warn;
use uuid::Uuid;

use crate::realtime::RealtimeEventKind;
use crate::swarm_http::forge_bridge::dispatch_turn_with_forge_session_raw;
use crate::swarm_http::projections::{ParsedConvergenceInput, execute_converge_swarm};
use crate::wire::autonomy_loop::encode_sha256_hex;
use crate::wire::swarm::SwarmConvergenceTarget;
use crate::{ApiError, BackendState, current_timestamp_millis};

const STARTUP_TIMEOUT_MS: u64 = 15_000;
const TERMINATION_GRACE_MS: u64 = 5_000;
const LEASE_TTL_MS: i64 = 315_360_000_000;
const TRANSIENT_RETRY_BACKOFFS_MS: [u64; 3] = [1_500, 2_500, 4_000];

/// Live roster entry tracked by an in-process Swarm driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DriverMemberSlot {
    pub(crate) member_id: Uuid,
    pub(crate) roster_name: String,
    pub(crate) role: SwarmRoleKind,
    pub(crate) profile_id: AgentProfileId,
    pub(crate) provider: CliEngine,
    pub(crate) model_id: String,
    pub(crate) effect: String,
    pub(crate) objective: String,
    pub(crate) allow_subagents: bool,
}

/// High-level turn completion status for driver orchestration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriverTurnOutcome {
    Done,
    Failed,
    Unknown,
    Cancelled,
}

/// Result of dispatching one Swarm member turn (including clean output).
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
pub(crate) struct SwarmDriverContext {
    pub(crate) state: BackendState,
    pub(crate) principal: AuthenticatedPrincipal,
    pub(crate) workspace_id: WorkspaceId,
    pub(crate) swarm_run_id: Uuid,
    pub(crate) main_channel_id: Uuid,
    pub(crate) main_channel_name: String,
    pub(crate) run_mode: SwarmRunMode,
    pub(crate) baseline_commit_oid: SwarmCommitOid,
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
    pub(crate) base_participant_id: Uuid,
    pub(crate) base_principal: AuthenticatedPrincipal,
    pub(crate) cancellation: CancellationToken,
}

impl SwarmDriverContext {
    #[must_use]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    #[must_use]
    pub(crate) const fn is_standalone(&self) -> bool {
        matches!(self.run_mode, SwarmRunMode::Standalone)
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

    /// Split and post a message onto `#main`, publishing `SwarmBoardMessagePosted` for every
    /// chunk and recording any woken / coalesced member IDs.
    pub(crate) async fn post_board_chunks(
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
        let chunks = if let Ok(chunks) = split_board_body_into_chunks(
            wakeup_header,
            &clamped,
            single_separator,
            MAX_BOARD_CHUNK_BYTES,
            MAX_BOARD_MESSAGE_CHUNKS,
        ) {
            chunks
        } else {
            let fallback = clamp_utf8_text(
                &clamped,
                MAX_BOARD_CHUNK_BYTES
                    .saturating_mul(MAX_BOARD_MESSAGE_CHUNKS)
                    .saturating_sub(wakeup_header.len() + 256),
            );
            split_board_body_into_chunks(
                wakeup_header,
                &fallback,
                single_separator,
                MAX_BOARD_CHUNK_BYTES,
                MAX_BOARD_MESSAGE_CHUNKS,
            )
            .unwrap_or_else(|_| vec![clamp_utf8_text(&clamped, MAX_BOARD_CHUNK_BYTES)])
        };

        let author = match author_member_id {
            Some(id) => SwarmMessageAuthor::Member(id),
            None => SwarmMessageAuthor::System,
        };
        let ws_uuid = self.workspace_id.into_uuid();
        for body in chunks {
            if self.is_cancelled() {
                return Ok(());
            }
            let submitted_at_ms = current_timestamp_millis()?;
            let command = PostSwarmMessageCommand {
                message_id: Uuid::now_v7(),
                workspace_id: self.workspace_id,
                swarm_run_id: self.swarm_run_id,
                channel_id: self.main_channel_id,
                author,
                body,
                context: MessageContext::default(),
                submitted_at_ms,
            };
            let publisher = self.state.clone();
            let posted = self
                .state
                .run_operator_mutation(self.principal, move |runtime| {
                    let result = runtime.post_swarm_message(&command)?;
                    if let Ok(ref outcome) = result
                        && !outcome.replayed()
                    {
                        publisher.publish_state_changed(
                            RealtimeEventKind::SwarmBoardMessagePosted,
                            outcome.message().message_id(),
                            outcome.message().sequence().max(1),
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
                        for &id in outcome.coalesced_doorbell_member_ids() {
                            tracker.insert(id);
                        }
                    }
                }
                Err(err) => {
                    warn!(
                        swarm_run_id = %self.swarm_run_id,
                        error = %err,
                        "driver board post rejected by domain catalog"
                    );
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    async fn resolve_profiles_for_specs(
        &self,
        profile_requests: Vec<SwarmProfileSlotSpec>,
        existing_used_profiles: BTreeSet<AgentProfileId>,
    ) -> Result<
        BTreeMap<Uuid, heterarchy_orchestration_runtime::swarm_autonomous::ResolvedSwarmProfile>,
        ApiError,
    > {
        let now_ms = current_timestamp_millis()?;
        let publisher = self.state.clone();
        self.state
            .run_operator_mutation(self.principal, move |runtime| {
                let resolved = resolve_or_create_swarm_profiles(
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
        slot_req: &SwarmProfileSlotSpec,
        spec: &RecruitedSwarmMemberSpec,
        resolved: &heterarchy_orchestration_runtime::swarm_autonomous::ResolvedSwarmProfile,
    ) -> Result<Option<DriverMemberSlot>, ApiError> {
        let ws_uuid = self.workspace_id.into_uuid();
        let identity = build_member_identity(
            slot_req.role_kind,
            resolved.profile_id,
            self.base_participant_id,
            self.base_principal,
        )?;
        let workspace_mode = match slot_req.role_kind {
            SwarmRoleKind::Worker | SwarmRoleKind::Helper => SwarmWorkspaceMode::Share,
            SwarmRoleKind::Coordinator | SwarmRoleKind::Verifier | SwarmRoleKind::Monitor => {
                SwarmWorkspaceMode::Inherit
            }
        };
        let command = AddSwarmMemberCommand {
            member_id: slot_req.member_id,
            workspace_id: self.workspace_id,
            swarm_run_id: self.swarm_run_id,
            roster_name: spec.roster_name.clone(),
            role_kind: slot_req.role_kind,
            parent_member_id: Some(coordinator_member_id),
            workspace_mode,
            worktree_path: None,
            identity,
            initial_channels: vec![self.main_channel_name.clone()],
            added_at_ms: current_timestamp_millis()?,
        };
        let publisher = self.state.clone();
        let add_result = self
            .state
            .run_operator_mutation(self.principal, move |runtime| {
                let created = runtime.add_swarm_member(&command)?;
                if let Ok(ref member) = created {
                    publisher.publish_state_changed(
                        RealtimeEventKind::SwarmMemberStateChanged,
                        member.member_id(),
                        member.attempt_epoch().max(1),
                        Some(ws_uuid),
                    );
                }
                Ok(created)
            })
            .await?;
        match add_result {
            Ok(member) => Ok(Some(DriverMemberSlot {
                member_id: member.member_id(),
                roster_name: member.roster_name().to_owned(),
                role: member.role_kind(),
                profile_id: resolved.profile_id,
                provider: resolved.provider,
                model_id: resolved.model_id.clone(),
                effect: resolved.effect.clone(),
                objective: spec.brief.clone(),
                allow_subagents: spec.allow_subagents,
            })),
            Err(err) => {
                warn!(
                    swarm_run_id = %self.swarm_run_id,
                    roster_name = %spec.roster_name,
                    error = %err,
                    "failed to admit recruited swarm member"
                );
                Ok(None)
            }
        }
    }

    /// Resolve/auto-create non-colliding `AgentProfile`s and admit newly recruited specialists
    /// onto the durable Swarm roster, publishing `AgentProfileStateChanged` and
    /// `SwarmMemberStateChanged`.
    pub(crate) async fn admit_recruited_specs(
        &self,
        coordinator_member_id: Uuid,
        specs: &[RecruitedSwarmMemberSpec],
        all_members: &mut Vec<DriverMemberSlot>,
    ) -> Result<Vec<DriverMemberSlot>, ApiError> {
        if specs.is_empty() || self.is_cancelled() {
            return Ok(Vec::new());
        }
        let existing_used_profiles: BTreeSet<AgentProfileId> =
            all_members.iter().map(|m| m.profile_id).collect();
        let pending_slots: Vec<(SwarmProfileSlotSpec, &RecruitedSwarmMemberSpec)> = specs
            .iter()
            .map(|spec| {
                (
                    SwarmProfileSlotSpec {
                        member_id: Uuid::now_v7(),
                        role_kind: spec.role.to_swarm_role(),
                        provider: spec.provider,
                        model_id: spec.model_id.clone(),
                        effect: spec.effect.clone(),
                    },
                    spec,
                )
            })
            .collect();
        let profile_requests: Vec<SwarmProfileSlotSpec> =
            pending_slots.iter().map(|(req, _)| req.clone()).collect();
        let resolved_profiles = self
            .resolve_profiles_for_specs(profile_requests, existing_used_profiles)
            .await?;

        let mut admitted = Vec::new();
        for (slot_req, spec) in pending_slots {
            if self.is_cancelled() {
                break;
            }
            let Some(resolved) = resolved_profiles.get(&slot_req.member_id) else {
                continue;
            };
            if let Some(slot) = self
                .admit_single_recruited_member(coordinator_member_id, &slot_req, spec, resolved)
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
    ) -> Result<heterarchy_orchestration_runtime::SwarmDispatchedTurnOutcome, &'static str> {
        let dispatched_at_ms = current_timestamp_millis().map_err(|_| "clock unavailable")?;
        let lease = LeaseRef::new(
            self.lease_id,
            1,
            dispatched_at_ms.saturating_add(LEASE_TTL_MS),
        )
        .map_err(|_| "invalid lease")?;
        let timeouts = ExecutionTimeouts::new(
            STARTUP_TIMEOUT_MS,
            MAX_EXECUTION_TIMEOUT_MS,
            TERMINATION_GRACE_MS,
        )
        .map_err(|_| "invalid timeouts")?;
        let request = SwarmDispatchTurnRequest {
            snapshot_request_id: Uuid::now_v7(),
            snapshot_id: Uuid::now_v7(),
            workspace_id: self.workspace_id,
            swarm_run_id: self.swarm_run_id,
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
        };
        if let Some(forge_session_id) = self.forge_session_id {
            match dispatch_turn_with_forge_session_raw(
                &self.state,
                self.principal,
                request,
                forge_session_id,
            )
            .await
            {
                Ok(Ok(outcome)) => Ok(outcome),
                Ok(Err(_reply)) => Err("forge dispatch rejected"),
                Err(_) => Err("forge dispatch transport error"),
            }
        } else {
            match self.state.run_swarm_dispatch(self.principal, request).await {
                Ok(Ok(outcome)) => Ok(outcome),
                Ok(Err(_dispatch_err)) => Err("standalone dispatch rejected"),
                Err(_) => Err("standalone dispatch unavailable"),
            }
        }
    }

    /// Dispatch a single Swarm member turn (standalone or Forge-backed) with up to 3
    /// transient failure retries and clean assistant output extraction.
    pub(crate) async fn dispatch_member_turn(&self, member: &DriverMemberSlot) -> DriverTurnResult {
        if self.is_cancelled() {
            return DriverTurnResult {
                outcome: DriverTurnOutcome::Cancelled,
                clean_output: String::new(),
            };
        }

        let max_retries = TRANSIENT_RETRY_BACKOFFS_MS.len();
        let mut retry_count = 0usize;

        loop {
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

            match dispatched {
                Ok(outcome) => {
                    let is_transient_requeued = matches!(
                        outcome.disposition,
                        SwarmTurnDisposition::TransientFailed { ref member, .. }
                            if member.member_state() == SwarmMemberState::WakeQueued
                    );
                    if is_transient_requeued && retry_count < max_retries {
                        let backoff_ms = TRANSIENT_RETRY_BACKOFFS_MS[retry_count];
                        retry_count += 1;
                        if !wait_cancellable(&self.cancellation, Duration::from_millis(backoff_ms))
                            .await
                        {
                            return DriverTurnResult {
                                outcome: DriverTurnOutcome::Cancelled,
                                clean_output: String::new(),
                            };
                        }
                        continue;
                    }

                    let clean_exit = matches!(
                        outcome.disposition,
                        SwarmTurnDisposition::Completed { exit_code: 0, .. }
                    ) && matches!(
                        outcome.supervision,
                        SupervisionOutcome::Exited { exit_code: 0, .. }
                    );
                    if clean_exit {
                        let clean_output = extract_clean_swarm_turn_output(
                            &self.state.process_runner,
                            outcome.committed_snapshot.snapshot_id(),
                            outcome.committed_snapshot.attempt_key(),
                        );
                        return DriverTurnResult {
                            outcome: DriverTurnOutcome::Done,
                            clean_output,
                        };
                    }
                    let status =
                        if matches!(outcome.supervision, SupervisionOutcome::Unknown { .. }) {
                            DriverTurnOutcome::Unknown
                        } else {
                            DriverTurnOutcome::Failed
                        };
                    return DriverTurnResult {
                        outcome: status,
                        clean_output: String::new(),
                    };
                }
                Err(reason) => {
                    warn!(
                        swarm_run_id = %self.swarm_run_id,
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
            }
        }
    }

    /// Return the set of member IDs currently durable in `WORKING` state.
    pub(crate) async fn inspect_working_member_ids(&self) -> BTreeSet<Uuid> {
        let ws = self.workspace_id;
        let run_id = self.swarm_run_id;
        let principal = self.principal;
        self.state
            .run_catalog(move |runtime| {
                runtime.require_operator(principal)?;
                Ok(runtime
                    .get_swarm_run_snapshot(ws, run_id)?
                    .ok()
                    .flatten()
                    .map(|snap| {
                        snap.members()
                            .iter()
                            .filter(|m| m.member_state() == SwarmMemberState::Working)
                            .map(heterarchy_orchestration_operations::SwarmMemberRecord::member_id)
                            .collect::<BTreeSet<_>>()
                    })
                    .unwrap_or_default())
            })
            .await
            .unwrap_or_default()
    }

    /// Return `true` when `member_id` is currently durably in `WAKE_QUEUED`.
    pub(crate) async fn is_member_wake_queued(&self, member_id: Uuid) -> bool {
        let ws = self.workspace_id;
        let run_id = self.swarm_run_id;
        let principal = self.principal;
        self.state
            .run_catalog(move |runtime| {
                runtime.require_operator(principal)?;
                Ok(runtime
                    .get_swarm_run_snapshot(ws, run_id)?
                    .ok()
                    .flatten()
                    .is_some_and(|snap| {
                        snap.members().iter().any(|m| {
                            m.member_id() == member_id
                                && m.member_state() == SwarmMemberState::WakeQueued
                        })
                    }))
            })
            .await
            .unwrap_or(false)
    }

    /// Abort the Swarm run durably after an unrecoverable wave/worker failure.
    pub(crate) async fn abort_run_due_to_failure(&self) {
        if self.is_cancelled() {
            return;
        }
        let Ok(observed_at_ms) = current_timestamp_millis() else {
            return;
        };
        let ws = self.workspace_id;
        let ws_uuid = ws.into_uuid();
        let run_id = self.swarm_run_id;
        let publisher = self.state.clone();
        let _ = self
            .state
            .run_operator_mutation(self.principal, move |runtime| {
                let was_aborted = matches!(
                    runtime.get_swarm_run(ws, run_id)?,
                    Ok(Some(existing)) if existing.state() == SwarmRunState::Aborted
                );
                let aborted = runtime.abort_swarm_run(ws, run_id, observed_at_ms)?;
                if let Ok(ref run) = aborted
                    && !was_aborted
                {
                    publisher.publish_state_changed(
                        RealtimeEventKind::SwarmRunChanged,
                        run.swarm_run_id(),
                        run.revision(),
                        Some(ws_uuid),
                    );
                }
                Ok(aborted)
            })
            .await;
    }

    /// Record approving Verifier verdicts and converge the Swarm run (`SETTLED` for standalone
    /// when quorum is met or read-only `NO_RECRUITMENT_NEEDED`; `CANDIDATE_READY` fallback or
    /// `DagNodeHybrid`). Publishes `SwarmVerdictRecorded` and `SwarmRunChanged`.
    pub(crate) async fn settle_run(
        &self,
        has_authors: bool,
        approved_verifiers: &[ApprovedVerifierInput],
        summary_seed: &str,
    ) -> bool {
        if self.is_cancelled() {
            return false;
        }
        let required_quorum = usize::try_from(self.required_verifier_quorum.max(1)).unwrap_or(1);
        if has_authors && approved_verifiers.len() < required_quorum {
            return false;
        }

        let diff_digest = compute_settlement_diff_digest(
            self.swarm_run_id,
            self.baseline_commit_oid.as_str(),
            &self.baseline_tree_blake3,
            summary_seed,
        );
        let ws_uuid = self.workspace_id.into_uuid();

        if has_authors {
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
                let command = RecordSwarmVerdictCommand {
                    request_id: Uuid::now_v7(),
                    workspace_id: self.workspace_id,
                    swarm_run_id: self.swarm_run_id,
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
                        let recorded = runtime.record_swarm_verdict(&command)?;
                        if let Ok(ref verdict) = recorded
                            && !verdict.replayed()
                        {
                            publisher.publish_state_changed(
                                RealtimeEventKind::SwarmVerdictRecorded,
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
                        swarm_run_id = %self.swarm_run_id,
                        verifier_member_id = %verifier.member_id,
                        "failed to record approving swarm verdict"
                    );
                    return false;
                }
            }
        }

        if self.is_cancelled() {
            return false;
        }
        let target = if self.is_standalone() {
            SwarmConvergenceTarget::Settled
        } else {
            SwarmConvergenceTarget::CandidateReady
        };
        if self.try_converge_target(diff_digest, target, false).await {
            return true;
        }
        if self.is_cancelled() || (has_authors && approved_verifiers.is_empty()) {
            return false;
        }
        self.try_converge_target(diff_digest, SwarmConvergenceTarget::CandidateReady, true)
            .await
    }

    async fn try_converge_target(
        &self,
        diff_digest: [u8; 32],
        target: SwarmConvergenceTarget,
        stage_candidate_only: bool,
    ) -> bool {
        let Ok(observed_at_ms) = current_timestamp_millis() else {
            return false;
        };
        let input = ParsedConvergenceInput {
            request_id: Uuid::now_v7(),
            workspace_id: self.workspace_id,
            swarm_run_id: self.swarm_run_id,
            converged_commit_oid: self.baseline_commit_oid.clone(),
            converged_tree_blake3: self.baseline_tree_blake3,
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
                let converged = execute_converge_swarm(runtime, &input)?;
                if let Ok((ref run, _, _)) = converged
                    && !run.replayed()
                {
                    publisher.publish_state_changed(
                        RealtimeEventKind::SwarmRunChanged,
                        run.swarm_run_id(),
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
                        SwarmRunState::Settled | SwarmRunState::CandidateReady
                    )
            }
            _ => false,
        }
    }
}

/// Build a 3-axis separated [`SwarmMemberIdentity`] (distinct `participant_id` and
/// `AuthenticatedPrincipal` for every independent `Verifier` seat).
///
/// # Errors
/// Returns [`ApiError`] if identity construction fails validation.
pub(crate) fn build_member_identity(
    role_kind: SwarmRoleKind,
    profile_id: AgentProfileId,
    base_participant_id: Uuid,
    base_principal: AuthenticatedPrincipal,
) -> Result<SwarmMemberIdentity, ApiError> {
    let (participant_id, principal) = if role_kind == SwarmRoleKind::Verifier {
        let verifier_principal = match base_principal {
            AuthenticatedPrincipal::TrustedStdio => AuthenticatedPrincipal::TrustedStdio,
            AuthenticatedPrincipal::DirectToken(_) => {
                AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::now_v7()))
            }
            AuthenticatedPrincipal::OAuthGrant(_) => AuthenticatedPrincipal::OAuthGrant(
                forge_domain::OAuthGrantId::from_uuid(Uuid::now_v7()),
            ),
        };
        (Uuid::now_v7(), verifier_principal)
    } else {
        (base_participant_id, base_principal)
    };
    SwarmMemberIdentity::new(profile_id, participant_id, principal)
        .map_err(|_| ApiError::InvalidIdentity)
}

fn compute_settlement_diff_digest(
    swarm_run_id: Uuid,
    baseline_commit_oid: &str,
    baseline_tree_blake3: &[u8; 32],
    summary_seed: &str,
) -> [u8; 32] {
    let seed = format!(
        "{swarm_run_id}:{baseline_commit_oid}:{}:{summary_seed}",
        encode_sha256_hex(*baseline_tree_blake3)
    );
    let mut hasher = Sha256::new();
    hasher.update(seed.as_bytes());
    let mut digest: [u8; 32] = hasher.finalize().into();
    if digest == [0_u8; 32] {
        digest[31] = 1;
    }
    digest
}

async fn wait_cancellable(cancellation: &CancellationToken, duration: Duration) -> bool {
    tokio::select! {
        biased;
        () = cancellation.cancelled() => false,
        () = tokio::time::sleep(duration) => true,
    }
}

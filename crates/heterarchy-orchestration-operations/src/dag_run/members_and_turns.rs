//! DAG-run roster membership, spawn hierarchy guards, two-phase watermarks,
//! coalesced turn batch claiming, turn settlement, and quota profile switching.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use forge_domain::WorkspaceId;
use uuid::Uuid;

use super::codecs::{
    decode_event_row, decode_member_row, load_member_by_id, load_members_by_run,
    read_raw_event_row, read_raw_member_row, require_member_by_id, require_run_by_id,
};
use super::sql::{
    COUNT_ACTIVE_DAG_RUN_MEMBERS_SQL, COUNT_TOTAL_DAG_RUN_MEMBERS_SQL,
    COUNT_WORKING_DAG_RUN_MEMBERS_SQL, INCREMENT_DAG_RUN_TURNS_SQL, INSERT_DAG_RUN_MEMBER_SQL,
    SELECT_DAG_RUN_TURN_CLAIM_EVENTS_SQL, SELECT_WAKE_QUEUED_DAG_RUN_MEMBERS_SQL,
    UPDATE_DAG_RUN_MEMBER_CLAIM_WORKING_SQL, UPDATE_DAG_RUN_MEMBER_COMPLETE_TURN_SQL,
    UPDATE_DAG_RUN_MEMBER_FAIL_OR_SUSPEND_SQL, UPDATE_DAG_RUN_MEMBER_KILL_SQL,
    UPDATE_DAG_RUN_MEMBER_PROFILE_REQUEUE_SQL,
};
use super::types::{
    AddDagRunMemberCommand, ClaimDagRunTurnCommand, CompleteDagRunTurnCommand,
    DagRunClaimedTurnBatch, DagRunEventRecord, DagRunMemberRecord, DagRunMemberState, DagRunRecord,
    DagRunRoleKind, DagRunTurnFailureDisposition, DagRunTurnOutput, DagRunWorkspaceMode,
    FailOrSuspendDagRunTurnCommand, KillDagRunMemberCommand, SwitchDagRunMemberProfileCommand,
};
use super::{
    DagRunCommitOid, DagRunError, MAX_DAG_RUN_MEMBERS, MAX_DAG_RUN_MEMBERS_PER_RUN,
    MAX_DAG_RUN_SPAWN_DEPTH, MAX_SNAPSHOT_COALESCED_BYTES, MAX_SNAPSHOT_COALESCED_EVENTS,
    check_timestamp_non_negative, map_sqlite_conflict, validate_non_nil_uuid,
    validate_non_zero_digest, validate_workspace_id,
};
use crate::pg_db::{Transaction, TransactionBehavior, params};
use crate::sqlite_codecs::{decode_non_negative_u64, encode_principal};
use crate::{ForgeWorktreeRef, OperationsCatalog, OperationsError};

impl OperationsCatalog {
    /// Add a member to a DAG run, enforcing `max_members`, `max_spawn_depth <= 4`,
    /// worker-to-`Helper`-only spawn authority, and `Verifier` `Inherit`-only workspace mode.
    ///
    /// # Errors
    /// Fails closed with [`DagRunError::WorkerVerifierSpawnForbidden`],
    /// [`DagRunError::VerifierMustInherit`], [`DagRunError::SpawnDepthExceeded`],
    /// [`DagRunError::MaxMembersExceeded`], or [`OperationsError`].
    pub fn add_dag_run_member(
        &mut self,
        command: &AddDagRunMemberCommand,
    ) -> Result<DagRunMemberRecord, DagRunError> {
        self.add_dag_run_member_with_resolved_model(command, None)
    }

    /// Add a member after resolving its actual profile model at the Runtime boundary.
    ///
    /// # Errors
    /// Fails closed when the resolved model is excluded or cannot be resolved while a
    /// workspace or run exclusion policy is active.
    pub fn add_dag_run_member_with_model(
        &mut self,
        command: &AddDagRunMemberCommand,
        resolved_model: &str,
    ) -> Result<DagRunMemberRecord, DagRunError> {
        self.add_dag_run_member_with_resolved_model(command, Some(resolved_model))
    }

    fn add_dag_run_member_with_resolved_model(
        &mut self,
        command: &AddDagRunMemberCommand,
        resolved_model: Option<&str>,
    ) -> Result<DagRunMemberRecord, DagRunError> {
        command.validate()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if run.state.is_terminal() {
            return Err(DagRunError::InvalidStateTransition(
                "cannot add member to terminal DAG run",
            ));
        }
        if command.added_at_ms < run.created_at_ms {
            return Err(OperationsError::Bounds(
                "dag_run member added_at_ms precedes run creation",
            )
            .into());
        }
        if let Some(existing) = load_member_by_id(&tx, command.dag_run_id, command.member_id)? {
            ensure_member_replay_matches(&existing, command)?;
            tx.commit().map_err(OperationsError::from)?;
            return Ok(existing);
        }
        let excluded_models = super::runs::load_effective_excluded_models(
            &tx,
            self.destination,
            command.workspace_id,
            Some(command.dag_run_id),
        )?;
        if !excluded_models.is_empty() {
            let Some(resolved_model) = resolved_model else {
                return Err(DagRunError::ExcludedModelUnresolved);
            };
            if heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set(
                resolved_model,
                &excluded_models,
            ) {
                return Err(DagRunError::ExcludedModelForbidden {
                    model: resolved_model.trim().to_owned(),
                });
            }
        }
        if command.role_kind == DagRunRoleKind::Verifier
            && command.workspace_mode != DagRunWorkspaceMode::Inherit
        {
            return Err(DagRunError::VerifierMustInherit);
        }
        if matches!(
            command.role_kind,
            DagRunRoleKind::Researcher | DagRunRoleKind::Reviewer | DagRunRoleKind::Synthesizer
        ) && command.workspace_mode != DagRunWorkspaceMode::Inherit
        {
            return Err(DagRunError::ReadOnlyRoleMustInherit {
                role: command.role_kind,
            });
        }
        let spawn_depth = resolve_and_validate_spawn_parent(&tx, &run, command)?;
        enforce_member_capacity(&tx, &run)?;
        let (principal_kind, principal_id) = encode_principal(command.identity.principal());
        tx.execute(
            INSERT_DAG_RUN_MEMBER_SQL,
            params![
                command.member_id.as_bytes(),
                command.dag_run_id.as_bytes(),
                command.workspace_id.into_uuid().as_bytes(),
                command.roster_name.as_str(),
                command.role_kind.as_str(),
                command.parent_member_id.as_ref().map(Uuid::as_bytes),
                i64::from(spawn_depth),
                command.workspace_mode.as_str(),
                command.worktree_path.as_ref().map(ForgeWorktreeRef::as_str),
                command.identity.profile_id().into_uuid().as_bytes(),
                command.identity.participant_id().as_bytes(),
                principal_kind,
                principal_id.as_ref().map(Uuid::as_bytes),
                command.added_at_ms,
            ],
        )
        .map_err(|err| map_sqlite_conflict(err, "dag_run member duplicate roster_name or role"))?;

        let member = load_member_by_id(&tx, command.dag_run_id, command.member_id)?
            .ok_or(OperationsError::Corrupt("inserted dag_run member missing"))?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(member)
    }

    /// Kill a DAG-run member and cascade-cancel all descendant helpers in its spawn subtree.
    ///
    /// # Errors
    /// Rejects invalid identities, missing runs/members, or storage errors.
    pub fn kill_dag_run_member(
        &mut self,
        command: KillDagRunMemberCommand,
    ) -> Result<Vec<DagRunMemberRecord>, DagRunError> {
        validate_workspace_id(command.workspace_id)?;
        validate_non_nil_uuid(command.dag_run_id, "dag_run_id")?;
        validate_non_nil_uuid(command.member_id, "dag_run member_id")?;
        check_timestamp_non_negative(command.killed_at_ms, "dag_run killed_at_ms")?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if command.killed_at_ms < run.created_at_ms {
            return Err(
                OperationsError::Bounds("dag_run killed_at_ms precedes run creation").into(),
            );
        }
        let target = require_member_by_id(&tx, command.dag_run_id, command.member_id)?;
        if target.workspace_id != command.workspace_id {
            return Err(DagRunError::NotFound("dag_run member in workspace"));
        }
        let all_members = load_members_by_run(&tx, command.dag_run_id)?;
        let subtree_ids = collect_descendant_subtree(command.member_id, &all_members);
        let mut killed = Vec::with_capacity(subtree_ids.len());
        for member_id in subtree_ids {
            tx.execute(
                UPDATE_DAG_RUN_MEMBER_KILL_SQL,
                params![
                    command.dag_run_id.as_bytes(),
                    member_id.as_bytes(),
                    command.killed_at_ms
                ],
            )
            .map_err(OperationsError::from)?;
            let updated = require_member_by_id(&tx, command.dag_run_id, member_id)?;
            killed.push(updated);
        }
        tx.commit().map_err(OperationsError::from)?;
        Ok(killed)
    }

    /// List members currently in `WakeQueued` state for a DAG run.
    ///
    /// # Errors
    /// Rejects invalid identities, missing runs, or corrupt stored rows.
    pub fn list_wake_queued_dag_run_members(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Vec<DagRunMemberRecord>, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let _run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        let limit = i64::try_from(MAX_DAG_RUN_MEMBERS_PER_RUN)
            .map_err(|_| OperationsError::Bounds("dag_run member query limit"))?;
        let mut stmt = tx
            .prepare(SELECT_WAKE_QUEUED_DAG_RUN_MEMBERS_SQL)
            .map_err(OperationsError::from)?;
        let raw_rows = stmt
            .query_map(params![dag_run_id.as_bytes(), limit], read_raw_member_row)
            .map_err(OperationsError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(OperationsError::from)?;
        drop(stmt);
        let members = raw_rows
            .into_iter()
            .map(decode_member_row)
            .collect::<Result<Vec<_>, _>>()?;
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(members)
    }

    /// Claim a coalesced event batch (`<= 32` events and `<= 64 KiB` body bytes),
    /// bind `active_snapshot_id` and `inflight_target_seq`, and transition `WakeQueued -> Working`.
    ///
    /// # Errors
    /// Rejects non-`WakeQueued` members, terminal runs, exhausted turn budgets, or storage errors.
    pub fn claim_dag_run_turn_batch(
        &mut self,
        command: ClaimDagRunTurnCommand,
    ) -> Result<DagRunClaimedTurnBatch, DagRunError> {
        validate_workspace_id(command.workspace_id)?;
        validate_non_nil_uuid(command.dag_run_id, "dag_run_id")?;
        validate_non_nil_uuid(command.member_id, "dag_run member_id")?;
        validate_non_nil_uuid(command.snapshot_id, "dag_run active_snapshot_id")?;
        check_timestamp_non_negative(command.claimed_at_ms, "dag_run claimed_at_ms")?;

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if run.state.is_terminal() {
            return Err(DagRunError::InvalidStateTransition(
                "cannot claim turn on terminal DAG run",
            ));
        }
        if command.claimed_at_ms < run.created_at_ms {
            return Err(
                OperationsError::Bounds("dag_run claimed_at_ms precedes run creation").into(),
            );
        }
        let working_count = count_working_members(&tx, command.dag_run_id)?;
        if run.total_turns_used.saturating_add(working_count) >= run.max_total_turns {
            return Err(DagRunError::TurnBudgetExceeded {
                used: run.total_turns_used,
                max_turns: run.max_total_turns,
            });
        }
        let member = require_member_by_id(&tx, command.dag_run_id, command.member_id)?;
        if member.workspace_id != command.workspace_id {
            return Err(DagRunError::NotFound("dag_run member in workspace"));
        }
        if member.member_state != DagRunMemberState::WakeQueued
            || member.active_snapshot_id.is_some()
        {
            return Err(DagRunError::InvalidStateTransition(
                "only WakeQueued members without an active snapshot can claim a turn batch",
            ));
        }
        let (events, total_body_bytes) =
            load_coalesced_turn_events(&tx, command.dag_run_id, member.committed_seen_seq)?;
        let Some(last_event) = events.last() else {
            return Err(OperationsError::Corrupt(
                "wake-queued dag_run member has zero unread events",
            )
            .into());
        };
        let inflight_target_seq = last_event.seq;
        if inflight_target_seq <= member.committed_seen_seq {
            return Err(OperationsError::Corrupt("dag_run inflight_target_seq").into());
        }
        let changed = tx
            .execute(
                UPDATE_DAG_RUN_MEMBER_CLAIM_WORKING_SQL,
                params![
                    command.dag_run_id.as_bytes(),
                    command.member_id.as_bytes(),
                    command.snapshot_id.as_bytes(),
                    crate::catalog::signed(inflight_target_seq)?,
                    command.claimed_at_ms,
                ],
            )
            .map_err(OperationsError::from)?;
        if changed != 1 {
            return Err(DagRunError::InvalidStateTransition(
                "dag_run turn claim CAS mismatch",
            ));
        }
        let updated_member = require_member_by_id(&tx, command.dag_run_id, command.member_id)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(DagRunClaimedTurnBatch {
            dag_run_id: command.dag_run_id,
            member: updated_member,
            snapshot_id: command.snapshot_id,
            committed_seen_seq: member.committed_seen_seq,
            inflight_target_seq,
            events,
            total_body_bytes,
        })
    }

    /// Cleanly complete an active DAG-run member turn: advances `committed_seen_seq = inflight_target_seq`,
    /// clears `active_snapshot_id`, records output commit/tree (for `Share`/`Branch`), and transitions
    /// to `WakeQueued` if `queued_wake_seq > new_committed_seq` (or `Waiting` otherwise).
    ///
    /// # Errors
    /// Rejects non-`Working` members, snapshot mismatches, output emitted by `Inherit` members,
    /// exhausted turn budgets, or storage failures.
    pub fn complete_dag_run_member_turn(
        &mut self,
        command: &CompleteDagRunTurnCommand,
    ) -> Result<DagRunMemberRecord, DagRunError> {
        validate_workspace_id(command.workspace_id)?;
        validate_non_nil_uuid(command.dag_run_id, "dag_run_id")?;
        validate_non_nil_uuid(command.member_id, "dag_run member_id")?;
        validate_non_nil_uuid(command.expected_snapshot_id, "dag_run expected_snapshot_id")?;
        check_timestamp_non_negative(command.completed_at_ms, "dag_run completed_at_ms")?;
        if let Some(output) = &command.output {
            validate_non_zero_digest(output.tree_blake3, "dag_run output tree_blake3")?;
        }

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if command.completed_at_ms < run.created_at_ms {
            return Err(
                OperationsError::Bounds("dag_run completed_at_ms precedes run creation").into(),
            );
        }
        let member = require_member_by_id(&tx, command.dag_run_id, command.member_id)?;
        if member.workspace_id != command.workspace_id {
            return Err(DagRunError::NotFound("dag_run member in workspace"));
        }
        if member.member_state != DagRunMemberState::Working
            || member.active_snapshot_id != Some(command.expected_snapshot_id)
        {
            return Err(DagRunError::InvalidStateTransition(
                "member is not Working under expected_snapshot_id",
            ));
        }
        if member.workspace_mode == DagRunWorkspaceMode::Inherit && command.output.is_some() {
            return Err(OperationsError::Conflict(
                "Inherit workspace mode member cannot emit output commit",
            )
            .into());
        }
        let new_committed_seq = member.inflight_target_seq;
        let next_state = if member.queued_wake_seq > new_committed_seq {
            DagRunMemberState::WakeQueued
        } else {
            DagRunMemberState::Waiting
        };
        let (next_commit_oid, next_tree_blake3) =
            resolve_turn_output(&member, command.output.as_ref());
        increment_run_turns_in_tx(&tx, &run, command.completed_at_ms)?;
        let changed = tx
            .execute(
                UPDATE_DAG_RUN_MEMBER_COMPLETE_TURN_SQL,
                params![
                    command.dag_run_id.as_bytes(),
                    command.member_id.as_bytes(),
                    command.expected_snapshot_id.as_bytes(),
                    next_state.as_str(),
                    crate::catalog::signed(new_committed_seq)?,
                    next_commit_oid,
                    next_tree_blake3,
                    command.completed_at_ms,
                ],
            )
            .map_err(OperationsError::from)?;
        if changed != 1 {
            return Err(DagRunError::InvalidStateTransition(
                "complete_dag_run_member_turn CAS mismatch",
            ));
        }
        let updated = require_member_by_id(&tx, command.dag_run_id, command.member_id)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(updated)
    }

    /// Release an in-flight DAG-run member turn on crash, timeout, quota exhaustion, or stop.
    /// Preserves `committed_seen_seq` unchanged so zero unread events are lost.
    ///
    /// # Errors
    /// Rejects non-`Working` members, snapshot mismatches, exhausted turn budgets (when `consume_turn`),
    /// or storage errors.
    pub fn fail_or_suspend_dag_run_member_turn(
        &mut self,
        command: FailOrSuspendDagRunTurnCommand,
    ) -> Result<DagRunMemberRecord, DagRunError> {
        validate_workspace_id(command.workspace_id)?;
        validate_non_nil_uuid(command.dag_run_id, "dag_run_id")?;
        validate_non_nil_uuid(command.member_id, "dag_run member_id")?;
        validate_non_nil_uuid(command.expected_snapshot_id, "dag_run expected_snapshot_id")?;
        check_timestamp_non_negative(command.observed_at_ms, "dag_run observed_at_ms")?;

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if command.observed_at_ms < run.created_at_ms {
            return Err(
                OperationsError::Bounds("dag_run observed_at_ms precedes run creation").into(),
            );
        }
        let member = require_member_by_id(&tx, command.dag_run_id, command.member_id)?;
        if member.workspace_id != command.workspace_id {
            return Err(DagRunError::NotFound("dag_run member in workspace"));
        }
        if member.member_state != DagRunMemberState::Working
            || member.active_snapshot_id != Some(command.expected_snapshot_id)
        {
            return Err(DagRunError::InvalidStateTransition(
                "member is not Working under expected_snapshot_id",
            ));
        }
        let next_state = match command.disposition {
            DagRunTurnFailureDisposition::QuotaExceeded => DagRunMemberState::SuspendedQuota,
            DagRunTurnFailureDisposition::Stopped => DagRunMemberState::Stopped,
            DagRunTurnFailureDisposition::TransientRetry => {
                if member.queued_wake_seq > member.committed_seen_seq {
                    DagRunMemberState::WakeQueued
                } else {
                    DagRunMemberState::Waiting
                }
            }
        };
        let turn_delta = i64::from(command.consume_turn);
        if command.consume_turn {
            increment_run_turns_in_tx(&tx, &run, command.observed_at_ms)?;
        }
        let changed = tx
            .execute(
                UPDATE_DAG_RUN_MEMBER_FAIL_OR_SUSPEND_SQL,
                params![
                    command.dag_run_id.as_bytes(),
                    command.member_id.as_bytes(),
                    command.expected_snapshot_id.as_bytes(),
                    next_state.as_str(),
                    turn_delta,
                    command.observed_at_ms,
                ],
            )
            .map_err(OperationsError::from)?;
        if changed != 1 {
            return Err(DagRunError::InvalidStateTransition(
                "fail_or_suspend_dag_run_member_turn CAS mismatch",
            ));
        }
        let updated = require_member_by_id(&tx, command.dag_run_id, command.member_id)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(updated)
    }

    /// Switch a `SuspendedQuota` member's `AgentProfileId` at an attempt boundary and requeue it
    /// to `WakeQueued` (if `queued_wake_seq > committed_seen_seq`) or `Waiting`, preserving `committed_seen_seq`.
    ///
    /// # Errors
    /// Rejects non-`SuspendedQuota` members, terminal runs, invalid IDs, or storage failures.
    pub fn switch_dag_run_member_profile_and_requeue(
        &mut self,
        command: SwitchDagRunMemberProfileCommand,
    ) -> Result<DagRunMemberRecord, DagRunError> {
        self.switch_dag_run_member_profile_inner(command, None)
    }

    fn switch_dag_run_member_profile_inner(
        &mut self,
        command: SwitchDagRunMemberProfileCommand,
        resolved_model: Option<&str>,
    ) -> Result<DagRunMemberRecord, DagRunError> {
        validate_workspace_id(command.workspace_id)?;
        validate_non_nil_uuid(command.dag_run_id, "dag_run_id")?;
        validate_non_nil_uuid(command.member_id, "dag_run member_id")?;
        validate_non_nil_uuid(
            command.expected_profile_id.into_uuid(),
            "dag_run expected profile_id",
        )?;
        validate_non_nil_uuid(command.new_profile_id.into_uuid(), "dag_run new_profile_id")?;
        check_timestamp_non_negative(command.updated_at_ms, "dag_run updated_at_ms")?;

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if run.state.is_terminal() {
            return Err(DagRunError::InvalidStateTransition(
                "cannot requeue member on terminal DAG run",
            ));
        }
        let member = require_member_by_id(&tx, command.dag_run_id, command.member_id)?;
        if member.workspace_id != command.workspace_id {
            return Err(DagRunError::NotFound("dag_run member in workspace"));
        }
        if member.member_state != DagRunMemberState::SuspendedQuota {
            return Err(DagRunError::InvalidStateTransition(
                "only SuspendedQuota members can switch profile and requeue",
            ));
        }
        if member.identity.profile_id() != command.expected_profile_id {
            return Err(DagRunError::InvalidStateTransition(
                "quota profile switch source profile changed",
            ));
        }
        let excluded_models = super::runs::load_effective_excluded_models(
            &tx,
            self.destination,
            command.workspace_id,
            Some(command.dag_run_id),
        )?;
        if !excluded_models.is_empty() {
            let Some(resolved_model) = resolved_model else {
                return Err(DagRunError::ExcludedModelUnresolved);
            };
            if heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set(
                resolved_model,
                &excluded_models,
            ) {
                return Err(DagRunError::ExcludedModelForbidden {
                    model: resolved_model.trim().to_owned(),
                });
            }
        }
        let next_state = if member.queued_wake_seq > member.committed_seen_seq {
            DagRunMemberState::WakeQueued
        } else {
            DagRunMemberState::Waiting
        };
        let changed = tx
            .execute(
                UPDATE_DAG_RUN_MEMBER_PROFILE_REQUEUE_SQL,
                params![
                    command.dag_run_id.as_bytes(),
                    command.member_id.as_bytes(),
                    command.new_profile_id.into_uuid().as_bytes(),
                    next_state.as_str(),
                    command.updated_at_ms,
                    command.expected_profile_id.into_uuid().as_bytes(),
                ],
            )
            .map_err(OperationsError::from)?;
        if changed != 1 {
            return Err(DagRunError::InvalidStateTransition(
                "switch_dag_run_member_profile_and_requeue CAS mismatch",
            ));
        }
        let updated = require_member_by_id(&tx, command.dag_run_id, command.member_id)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(updated)
    }

    /// Read the exact member and run state before touching its profile catalog.
    ///
    /// # Errors
    /// Rejects missing or terminal runs and a member outside the Workspace.
    pub fn dag_run_member_for_profile_switch(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        member_id: Uuid,
    ) -> Result<DagRunMemberRecord, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        validate_non_nil_uuid(member_id, "dag_run member_id")?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        if run.state.is_terminal() {
            return Err(DagRunError::InvalidStateTransition(
                "cannot switch profile on terminal DAG run",
            ));
        }
        let member = require_member_by_id(&tx, dag_run_id, member_id)?;
        if member.workspace_id != workspace_id {
            return Err(DagRunError::NotFound("dag_run member in workspace"));
        }
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(member)
    }

    /// Switch a `SuspendedQuota` member's `AgentProfileId` while mechanically enforcing
    /// that `resolved_model` is not blocked by `excluded_models`.
    ///
    /// # Errors
    /// Fails closed with [`DagRunError::ExcludedModelForbidden`] when `resolved_model`
    /// is excluded, or any error from [`Self::switch_dag_run_member_profile_and_requeue`].
    pub fn switch_dag_run_member_profile_with_model_and_requeue(
        &mut self,
        command: SwitchDagRunMemberProfileCommand,
        resolved_model: &str,
    ) -> Result<DagRunMemberRecord, DagRunError> {
        self.switch_dag_run_member_profile_inner(command, Some(resolved_model))
    }
}

fn resolve_turn_output<'a>(
    member: &'a DagRunMemberRecord,
    output: Option<&'a DagRunTurnOutput>,
) -> (Option<&'a str>, Option<&'a [u8]>) {
    match output {
        Some(out) => (
            Some(out.commit_oid.as_str()),
            Some(out.tree_blake3.as_slice()),
        ),
        None => (
            member
                .last_output_commit_oid
                .as_ref()
                .map(DagRunCommitOid::as_str),
            member
                .last_output_tree_blake3
                .as_ref()
                .map(<[u8; 32]>::as_slice),
        ),
    }
}

fn increment_run_turns_in_tx(
    tx: &Transaction<'_>,
    run: &DagRunRecord,
    observed_at_ms: i64,
) -> Result<(), DagRunError> {
    let updated = tx
        .execute(
            INCREMENT_DAG_RUN_TURNS_SQL,
            params![
                run.workspace_id.into_uuid().as_bytes(),
                run.dag_run_id.as_bytes(),
                observed_at_ms,
            ],
        )
        .map_err(OperationsError::from)?;
    if updated != 1 {
        return Err(DagRunError::TurnBudgetExceeded {
            used: run.total_turns_used,
            max_turns: run.max_total_turns,
        });
    }
    Ok(())
}

fn resolve_and_validate_spawn_parent(
    tx: &Transaction<'_>,
    run: &DagRunRecord,
    command: &AddDagRunMemberCommand,
) -> Result<u8, DagRunError> {
    match command.parent_member_id {
        None => {
            if command.role_kind == DagRunRoleKind::Helper {
                return Err(DagRunError::InvalidStateTransition(
                    "Helper member requires parent_member_id",
                ));
            }
            Ok(0)
        }
        Some(parent_id) => {
            if command.role_kind == DagRunRoleKind::Coordinator {
                return Err(DagRunError::InvalidStateTransition(
                    "Coordinator member cannot have parent_member_id",
                ));
            }
            let parent = require_member_by_id(tx, run.dag_run_id, parent_id)?;
            if matches!(
                parent.member_state,
                DagRunMemberState::Killed | DagRunMemberState::Stopped
            ) {
                return Err(DagRunError::InvalidStateTransition(
                    "killed or stopped member cannot spawn children",
                ));
            }
            match parent.role_kind {
                DagRunRoleKind::Coordinator => {}
                DagRunRoleKind::Worker | DagRunRoleKind::Helper => {
                    if command.role_kind != DagRunRoleKind::Helper {
                        return Err(DagRunError::WorkerVerifierSpawnForbidden);
                    }
                }
                DagRunRoleKind::Verifier
                | DagRunRoleKind::Monitor
                | DagRunRoleKind::Researcher
                | DagRunRoleKind::Reviewer
                | DagRunRoleKind::Synthesizer => {
                    return Err(DagRunError::WorkerVerifierSpawnForbidden);
                }
            }
            let next_depth = parent.spawn_depth.saturating_add(1);
            if next_depth > run.max_spawn_depth || next_depth > MAX_DAG_RUN_SPAWN_DEPTH {
                return Err(DagRunError::SpawnDepthExceeded {
                    depth: next_depth,
                    max_depth: run.max_spawn_depth.min(MAX_DAG_RUN_SPAWN_DEPTH),
                });
            }
            Ok(next_depth)
        }
    }
}

fn enforce_member_capacity(tx: &Transaction<'_>, run: &DagRunRecord) -> Result<(), DagRunError> {
    let active_raw: i64 = tx
        .query_row(
            COUNT_ACTIVE_DAG_RUN_MEMBERS_SQL,
            params![run.dag_run_id.as_bytes()],
            |row| row.get(0),
        )
        .map_err(OperationsError::from)?;
    let active = usize::try_from(active_raw)
        .map_err(|_| OperationsError::Corrupt("dag_run active member count"))?;
    let max_members = usize::try_from(run.max_members)
        .map_err(|_| OperationsError::Corrupt("dag_run max_members"))?;
    if active >= max_members {
        return Err(DagRunError::MaxMembersExceeded {
            current: active,
            max_members,
        });
    }
    let total_raw: i64 = tx
        .query_row(
            COUNT_TOTAL_DAG_RUN_MEMBERS_SQL,
            params![run.dag_run_id.as_bytes()],
            |row| row.get(0),
        )
        .map_err(OperationsError::from)?;
    let total = usize::try_from(total_raw)
        .map_err(|_| OperationsError::Corrupt("dag_run total member count"))?;
    if total >= MAX_DAG_RUN_MEMBERS {
        return Err(DagRunError::MaxMembersExceeded {
            current: total,
            max_members: MAX_DAG_RUN_MEMBERS,
        });
    }
    Ok(())
}

fn ensure_member_replay_matches(
    existing: &DagRunMemberRecord,
    command: &AddDagRunMemberCommand,
) -> Result<(), DagRunError> {
    if existing.workspace_id != command.workspace_id
        || existing.dag_run_id != command.dag_run_id
        || existing.roster_name != command.roster_name
        || existing.role_kind != command.role_kind
        || existing.parent_member_id != command.parent_member_id
        || existing.workspace_mode != command.workspace_mode
        || existing.worktree_path != command.worktree_path
        || existing.identity != command.identity
    {
        return Err(OperationsError::Conflict(
            "dag_run member_id already exists with different specification",
        )
        .into());
    }
    Ok(())
}

fn collect_descendant_subtree(root_id: Uuid, all_members: &[DagRunMemberRecord]) -> Vec<Uuid> {
    let mut children_by_parent: BTreeMap<Uuid, Vec<Uuid>> = BTreeMap::new();
    for member in all_members {
        if let Some(parent_id) = member.parent_member_id {
            children_by_parent
                .entry(parent_id)
                .or_default()
                .push(member.member_id);
        }
    }
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    let mut ordered = Vec::new();
    visited.insert(root_id);
    queue.push_back(root_id);
    while let Some(current) = queue.pop_front() {
        ordered.push(current);
        if let Some(children) = children_by_parent.get(&current) {
            for &child in children {
                if visited.insert(child) {
                    queue.push_back(child);
                }
            }
        }
    }
    ordered
}

fn load_coalesced_turn_events(
    tx: &Transaction<'_>,
    dag_run_id: Uuid,
    committed_seen_seq: u64,
) -> Result<(Vec<DagRunEventRecord>, usize), DagRunError> {
    let limit = i64::try_from(MAX_SNAPSHOT_COALESCED_EVENTS)
        .map_err(|_| OperationsError::Bounds("dag_run turn claim coalesced limit"))?;
    let mut stmt = tx
        .prepare(SELECT_DAG_RUN_TURN_CLAIM_EVENTS_SQL)
        .map_err(OperationsError::from)?;
    let raw_rows = stmt
        .query_map(
            params![
                dag_run_id.as_bytes(),
                crate::catalog::signed(committed_seen_seq)?,
                limit,
            ],
            read_raw_event_row,
        )
        .map_err(OperationsError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(OperationsError::from)?;
    drop(stmt);

    let mut batch = Vec::with_capacity(raw_rows.len());
    let mut total_body_bytes = 0_usize;
    for raw in raw_rows {
        let event = decode_event_row(raw)?;
        let body_len = event.body.len();
        if !batch.is_empty()
            && total_body_bytes.saturating_add(body_len) > MAX_SNAPSHOT_COALESCED_BYTES
        {
            break;
        }
        total_body_bytes = total_body_bytes.saturating_add(body_len);
        batch.push(event);
        if batch.len() >= MAX_SNAPSHOT_COALESCED_EVENTS {
            break;
        }
    }
    Ok((batch, total_body_bytes))
}

pub(super) fn count_working_members(
    tx: &Transaction<'_>,
    dag_run_id: Uuid,
) -> Result<u64, DagRunError> {
    let raw: i64 = tx
        .query_row(
            COUNT_WORKING_DAG_RUN_MEMBERS_SQL,
            params![dag_run_id.as_bytes()],
            |row| row.get(0),
        )
        .map_err(OperationsError::from)?;
    decode_non_negative_u64(raw, "dag_run working member count").map_err(DagRunError::from)
}

// Phase-1 fenced recovery store APIs are staged ahead of Phase-2 engine integration.
#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;

use heterarchy_orchestration_runtime::execution_supervisor::{CliRunEvent, RunnerActionKind};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::discussion_harness::DiscussionParticipantRole;

use super::handoff::sanitize_live_text_preview;
use super::prompt::{
    build_auto_compaction_slice, build_epoch_summary_headline,
    build_moderator_auto_compaction_with_prior_for_preset, build_roundtable_called_round_steps,
    classify_multi_party_completion, classify_synthesis_outcome, extract_extension_reason,
    parse_call_seats, synthesize_auto_compactions_for_preset,
    synthesize_moderator_auto_compactions_for_preset,
};
use super::wire::{
    DiscussionActiveStepWire, DiscussionAdrReceiptWire, DiscussionAppliedPersonasWire,
    DiscussionBudgetStateWire, DiscussionCompactionItemWire, DiscussionCompactionSource,
    DiscussionCompletionHistoryCursorWire, DiscussionCompletionHistoryItemWire,
    DiscussionCompletionHistoryPageWire, DiscussionConsensusOutcome, DiscussionContextPreset,
    DiscussionEpochArchiveWire, DiscussionEpochCompletionWire, DiscussionFinalStanceWire,
    DiscussionFrozenInstructionSnapshotWire, DiscussionInputBaselineWire,
    DiscussionInterventionKind, DiscussionInterventionLifecycle, DiscussionInterventionReceiptWire,
    DiscussionIssueWire, DiscussionLiveEventWire, DiscussionModelHistoryEntryWire,
    DiscussionModelsWire, DiscussionOutcomeAxesWire, DiscussionParticipantFailureWire,
    DiscussionPendingExtensionWire, DiscussionPhaseKind, DiscussionPhasePlanWire,
    DiscussionPlanHandoffResponse, DiscussionPlanHistoryItemWire, DiscussionPlanLaunchWire,
    DiscussionPremiseOverrideMode, DiscussionResolutionDraftWire, DiscussionRole,
    DiscussionRound1Mode, DiscussionSeatRole, DiscussionSessionResponse,
    DiscussionSessionSummaryWire, DiscussionSkillInstructionWire, DiscussionSpecWire,
    DiscussionStatus, DiscussionStepAttributionWire, DiscussionStepStatus, DiscussionStepWire,
    DiscussionTerminationReason, DiscussionTurnAttributionWire, DiscussionTurnWire,
    ForkDiscussionRequest, ModeratorSystemPromptDeleteResponse, ModeratorSystemPromptItemWire,
    ParticipantModelSwapWire, RecordDiscussionPlanLaunchWire, UpsertModeratorSystemPromptRequest,
    canonicalize_models_skill_participants, compute_spec_sha256,
    encode_discussion_completion_cursor, is_valid_skill_participant_scope,
    legacy_models_from_participants, merge_session_image_paths, participants_from_legacy_models,
    sha256_hex, validate_participants, validate_skill_instructions, validate_skill_participants,
};

const DB_FILENAME: &str = "discussions.sqlite3";
const APPLICATION_ID: i32 = 0x4844_5343; // "HDSC"
const SCHEMA_VERSION: i32 = 8;
/// Round index of a multi-party follow-up human turn (it opens the next epoch's Phase 2).
pub(crate) const MULTI_PARTY_FOLLOWUP_ROUND: u32 = 2;
/// Step label of a multi-party follow-up human turn.
pub(crate) const MULTI_PARTY_FOLLOWUP_LABEL: &str = "사용자 후속 질문";
const LIST_LIMIT: usize = 200;
const MAX_PLAN_HISTORY: usize = 20;
const MAX_DRAFT_BYTES: usize = 8 * 1024;
const BUILTIN_MODERATOR_PROMPT_UPDATED_AT_MS: i64 = 1_764_364_800_000;

#[derive(Debug, Error)]
pub(crate) enum DiscussionStoreError {
    #[error("discussion store path is invalid or symlinked")]
    InvalidPath,
    #[error("discussion store database schema mismatch")]
    CorruptDatabase,
    #[error("prompt bundle sha256 digest is missing or mismatched")]
    InvalidPromptBundleDigest,
    #[error("no matching saved implementation plan was found")]
    PlanNotFound,
    #[error("requested moderator system prompt was not found")]
    ModeratorPromptNotFound,
    #[error("built-in moderator system prompt cannot be deleted")]
    BuiltinModeratorPromptProtected,
    #[error("discussion session is not in a resumable state")]
    InvalidState,
    #[error("discussion worker run fence is stale")]
    StaleRunFence,
    #[error("legacy AI turns do not have an unambiguous step attribution")]
    UnattributedLegacyTurns,
    #[error("a prior Runner attempt has no confirmed no-dispatch or reaped receipt")]
    UnresolvedAttempt,
    #[error("sqlite failure: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json serialization failure: {0}")]
    Json(#[from] serde_json::Error),
}

/// Complete durable row loaded from SQLite, including skill context for follow-ups.
#[derive(Debug, Clone)]
pub(crate) struct StoredDiscussionRecord {
    pub response: DiscussionSessionResponse,
    pub skill_instructions: Vec<DiscussionSkillInstructionWire>,
    pub prompt_bundle_state: super::wire::StoredPromptBundleState,
    pub run_generation: u64,
    /// Stable identities aligned by index with `response.steps`.
    pub step_ids: Vec<StepIdentity>,
    /// Confirmed turn identities aligned with `response.turns`.
    pub turn_step_ids: Vec<Option<StepIdentity>>,
    pub unattributed_ai_turns: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct StepIdentity(pub(crate) String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunFence {
    pub(crate) session_id: String,
    pub(crate) generation: u64,
}

impl StoredDiscussionRecord {
    pub(crate) fn run_fence(&self) -> RunFence {
        RunFence {
            session_id: self.response.session_id.clone(),
            generation: self.run_generation,
        }
    }

    pub(crate) fn frozen_prompt_bundle(
        &self,
    ) -> Option<&super::wire::DiscussionFrozenPromptBundle> {
        match &self.prompt_bundle_state {
            super::wire::StoredPromptBundleState::Verified(bundle) => Some(bundle.as_ref()),
            _ => None,
        }
    }

    pub(crate) fn prompt_bundle_snapshot_id(&self) -> Option<String> {
        self.frozen_prompt_bundle().map(|b| b.snapshot_id.clone())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::struct_field_names)]
pub(crate) struct AttemptIdentity {
    pub(crate) step_id: StepIdentity,
    pub(crate) run_id: String,
    pub(crate) runner_instance_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttemptReceipt {
    NoDispatch,
    Reaped,
    Unknown,
}

pub(crate) enum AttemptMutationOutcome {
    Applied(Box<StoredDiscussionRecord>),
    NotFound,
    StaleFence,
    InvalidState,
    UnresolvedAttempt,
    DuplicateConfirmedTurn,
    AlreadyRegistered,
}

pub(crate) enum ResumeSessionOutcome {
    Activated {
        record: Box<StoredDiscussionRecord>,
        resume_index: usize,
        fence: RunFence,
    },
    NotFound,
    InvalidState,
    UnattributedLegacyTurns,
    UnresolvedAttempt,
}

pub(crate) enum RunActivationOutcome {
    Activated {
        record: Box<StoredDiscussionRecord>,
        resume_index: usize,
        fence: RunFence,
    },
    NotFound,
    InvalidState,
    StaleRevision,
    UnattributedLegacyTurns,
    UnresolvedAttempt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunFenceState {
    NotFound,
    Stale,
    NotRunning,
    Running,
}

/// Parameters required to insert a newly created Discussion session.
#[derive(Debug, Clone)]
pub(crate) struct NewSessionRecord<'a> {
    pub session_id: &'a str,
    pub request_id: &'a str,
    pub title: &'a str,
    pub goal: &'a str,
    pub preset_id: &'a str,
    pub harness_version: &'a str,
    pub workspace_id: Option<&'a str>,
    pub workspace_name: Option<&'a str>,
    pub workspace_path: Option<&'a str>,
    pub models: &'a DiscussionModelsWire,
    pub attached_skills: &'a [String],
    pub skill_instructions: &'a [DiscussionSkillInstructionWire],
    pub image_paths: &'a [String],
    pub personas: &'a DiscussionAppliedPersonasWire,
    pub enable_web_search: bool,
    pub enable_ui_mockups: bool,
    pub round_counter: u32,
    pub max_rounds: u32,
    pub round1_mode: Option<DiscussionRound1Mode>,
    pub steps: &'a [DiscussionStepWire],
    pub now_ms: i64,
}

/// Parameters required to insert a forked Discussion branch atomically with copied turns.
#[derive(Debug, Clone)]
pub(crate) struct ForkSessionRecord<'a> {
    pub session_id: &'a str,
    pub request_id: &'a str,
    pub title: &'a str,
    pub goal: &'a str,
    pub preset_id: &'a str,
    pub harness_version: &'a str,
    pub status: DiscussionStatus,
    pub workspace_id: Option<&'a str>,
    pub workspace_name: Option<&'a str>,
    pub workspace_path: Option<&'a str>,
    pub models: &'a DiscussionModelsWire,
    pub attached_skills: &'a [String],
    pub skill_instructions: &'a [DiscussionSkillInstructionWire],
    pub personas: &'a DiscussionAppliedPersonasWire,
    pub parent_session_id: &'a str,
    pub forked_from_turn_seq: u32,
    pub branch_label: &'a str,
    pub enable_web_search: bool,
    pub enable_ui_mockups: bool,
    pub round_counter: u32,
    pub max_rounds: u32,
    pub round1_mode: Option<DiscussionRound1Mode>,
    pub steps: &'a [DiscussionStepWire],
    pub copied_turns: &'a [DiscussionTurnWire],
    pub compactions: &'a [DiscussionCompactionItemWire],
    pub now_ms: i64,
}

/// Outcome of persisting a compaction item inside an explicit transaction.
pub(crate) enum UpsertCompactionOutcome {
    Updated(Box<StoredDiscussionRecord>),
    NotFound,
    InvalidState,
}

/// Outcome of atomically committing an intervention in SQLite `IMMEDIATE` order.
pub(crate) enum InterventionCommitOutcome {
    QueuedInCurrentEpoch {
        record: Box<StoredDiscussionRecord>,
    },
    StartFollowup {
        record: Box<StoredDiscussionRecord>,
        resume_index: usize,
    },
    ActivationRequired {
        record: Box<StoredDiscussionRecord>,
        resume_index: usize,
    },
    IdempotentReplay {
        record: Box<StoredDiscussionRecord>,
    },
    RequestConflict,
    NotFound,
    InvalidState,
}

/// Outcome of atomically committing step turn(s) and deciding continuation, pending extension,
/// or finalized epoch completion inside one SQLite `IMMEDIATE` transaction.
pub(crate) enum StepCommitOutcome {
    ContinueRunning(Box<StoredDiscussionRecord>),
    PausedForExtension(Box<StoredDiscussionRecord>),
    EpochCompleted(Box<StoredDiscussionRecord>),
    /// Multi-party epoch completed while follow-up interventions were queued: they are now human
    /// turns and the run stays `running` so the worker continues into the next epoch.
    EpochCompletedContinue(Box<StoredDiscussionRecord>),
    NotFound,
    StaleFence,
    InvalidState,
}

/// Outcome of persisting a user extension decision (`POST /extension-decision`).
pub(crate) enum ExtensionDecisionOutcome {
    Approved {
        record: Box<StoredDiscussionRecord>,
        resume_index: usize,
    },
    DeclinedCompleted {
        record: Box<StoredDiscussionRecord>,
    },
    NotFound,
    InvalidState,
    UnresolvedAttempt,
}

/// Parameters for persisting a user round-extension approval or decline decision.
pub(crate) struct ExtensionDecisionParams<'a, F>
where
    F: FnOnce(u32, u32, usize, &str) -> Vec<DiscussionStepWire>,
{
    pub session_id: &'a str,
    pub approve: bool,
    pub extra_rounds: u32,
    pub concluded_tag: &'a str,
    pub continue_tag: &'a str,
    pub build_extra_steps: F,
    pub now_ms: i64,
}

struct InterventionSessionRow {
    status_raw: String,
    pause_reason_raw: Option<String>,
    has_saved_outcome: bool,
    goal: String,
    steps_json: String,
    round_raw: i64,
    max_raw: i64,
    pending_ext_json: Option<String>,
    image_paths_json: String,
    intervention_admission_closed: bool,
}

struct ExtensionSessionRow {
    status_raw: String,
    title: String,
    goal: String,
    steps_json: String,
    round_raw: i64,
    max_raw: i64,
    pending_ext_json: Option<String>,
    run_generation_raw: i64,
}

/// Parameters for one human turn persisted as part of a fenced run operation.
#[derive(Debug, Clone)]
pub(crate) struct NewTurnRecord<'a> {
    pub role: DiscussionRole,
    pub model: &'a str,
    pub text: &'a str,
    pub reasoning_summary: Option<&'a str>,
    pub job_id: &'a str,
    pub round_index: u32,
    pub step_label: Option<&'a str>,
    pub is_steering: bool,
    pub events: &'a [CliRunEvent],
    pub latency_ms: Option<u64>,
    pub created_at_ms: i64,
}

pub(crate) struct FencedTurnCommit<'a> {
    pub attempt: &'a AttemptIdentity,
    pub turn: NewTurnRecord<'a>,
}

/// Parameters for updating session progress without adding a turn row.
#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct ProgressUpdateParams<'a> {
    pub session_id: &'a str,
    pub status: DiscussionStatus,
    pub round_counter: u32,
    pub max_rounds: u32,
    pub steps: &'a [DiscussionStepWire],
    pub active_step: Option<&'a DiscussionActiveStepWire>,
    pub unavailable_message: Option<&'a str>,
    pub quota_exhausted_role: Option<DiscussionParticipantRole>,
    pub stopped_by_user: bool,
    pub step_started_at_ms: Option<i64>,
    pub now_ms: i64,
}

pub(crate) struct DiscussionStore {
    conn: Connection,
}

impl DiscussionStore {
    pub(crate) fn open(data_root: &Path, now_ms: i64) -> Result<Self, DiscussionStoreError> {
        ensure_safe_dir(data_root)?;
        let db_path = data_root.join(DB_FILENAME);
        ensure_not_symlink(&db_path)?;
        let mut conn = Connection::open(&db_path)?;
        configure_connection(&mut conn, now_ms)?;
        Ok(Self { conn })
    }

    pub(crate) fn create_session(
        &mut self,
        new: &NewSessionRecord<'_>,
    ) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            r"
            INSERT INTO discussion_sessions (
                session_id, request_id, title, goal, preset_id, harness_version,
                status, workspace_id, workspace_name, workspace_path,
                models_json, attached_skills_json, skill_instructions_json,
                enable_web_search, round_counter, max_rounds, steps_json,
                active_step_json, unavailable_message, stopped_by_user, favorite,
                revision, started_at_ms, step_started_at_ms, created_at_ms, updated_at_ms,
                personas_json, parent_session_id, forked_from_turn_seq, branch_label,
                quota_exhausted_role, adr_receipt_json, compactions_json, run_generation,
                image_paths_json, enable_ui_mockups, round1_mode
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                NULL, NULL, 0, 0, 1, ?18, NULL, ?18, ?18, ?19, NULL, NULL, NULL, NULL, NULL, '[]', 1,
                ?20, ?21, ?22
            )
            ",
            params![
                new.session_id,
                new.request_id,
                new.title,
                new.goal,
                new.preset_id,
                new.harness_version,
                status_to_str(DiscussionStatus::Running),
                new.workspace_id,
                new.workspace_name,
                new.workspace_path,
                serde_json::to_string(new.models)?,
                serde_json::to_string(new.attached_skills)?,
                serde_json::to_string(new.skill_instructions)?,
                i64::from(new.enable_web_search),
                i64::from(new.round_counter),
                i64::from(new.max_rounds),
                serde_json::to_string(new.steps)?,
                new.now_ms,
                serde_json::to_string(new.personas)?,
                serde_json::to_string(new.image_paths)?,
                i64::from(new.enable_ui_mockups),
                new.round1_mode.map(round1_mode_to_str),
            ],
        )?;
        sync_step_identity_rows_in_tx(&tx, new.session_id, new.steps, None)?;
        let record =
            load_record_in_tx(&tx, new.session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(record)
    }

    pub(crate) fn create_fork_session(
        &mut self,
        fork: &ForkSessionRecord<'_>,
    ) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
        self.create_fork_session_inner(fork, None, None)
    }

    /// Freeze inherited/replaced context together with the child row and copied turns.
    /// Callers must dispatch only after this operation succeeds; no follow-up patch is needed.
    pub(crate) fn create_fork_session_with_request(
        &mut self,
        fork: &ForkSessionRecord<'_>,
        request: &ForkDiscussionRequest,
    ) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
        self.create_fork_session_inner(fork, Some(request), None)
    }

    pub(crate) fn create_fork_session_with_bundle(
        &mut self,
        fork: &ForkSessionRecord<'_>,
        request: &ForkDiscussionRequest,
        prompt_bundle: super::wire::DiscussionFrozenPromptBundle,
    ) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
        self.create_fork_session_inner(fork, Some(request), Some(prompt_bundle))
    }

    #[allow(clippy::too_many_lines)]
    fn create_fork_session_inner(
        &mut self,
        fork: &ForkSessionRecord<'_>,
        request: Option<&ForkDiscussionRequest>,
        override_prompt_bundle: Option<super::wire::DiscussionFrozenPromptBundle>,
    ) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let parent = load_record_in_tx(&tx, fork.parent_session_id)?
            .ok_or(DiscussionStoreError::InvalidState)?;
        if parent.response.status == DiscussionStatus::Running
            || fork.workspace_id != parent.response.workspace_id.as_deref()
            || fork.workspace_path != parent.response.workspace_path.as_deref()
        {
            return Err(DiscussionStoreError::InvalidState);
        }
        let (spec, skill_instructions) = prepare_fork_context_in_tx(&tx, &parent, fork, request)?;
        let models = spec
            .as_ref()
            .map(|spec| legacy_models_from_participants(&spec.participants))
            .transpose()
            .map_err(|_| DiscussionStoreError::InvalidState)?;
        let mut attached_skills = fork.attached_skills.to_vec();
        for skill in &skill_instructions {
            if skill.participant_id.is_none() && !attached_skills.contains(&skill.id) {
                attached_skills.push(skill.id.clone());
            }
        }
        let fork_steps = rebuild_fork_steps_in_tx(&tx, fork)?;
        let effective_status = if fork.status == DiscussionStatus::Completed
            && (fork_steps
                .iter()
                .any(|step| step.status != DiscussionStepStatus::Completed)
                || fork
                    .copied_turns
                    .last()
                    .is_none_or(|turn| turn.role != DiscussionRole::Moderator))
        {
            DiscussionStatus::Partial
        } else {
            fork.status
        };
        let persisted_compactions = filter_persistable_fork_compactions(
            fork.compactions,
            fork.copied_turns,
            fork.forked_from_turn_seq,
        );
        let effective_models = models.as_ref().unwrap_or(fork.models);
        let effective_round1_mode =
            if effective_models.is_roundtable() && parent.response.step_attributions.is_empty() {
                fork.round1_mode
                    .or(parent.response.round1_mode)
                    .or(Some(DiscussionRound1Mode::Parallel))
            } else {
                None
            };
        tx.execute(
            r"
            INSERT INTO discussion_sessions (
                session_id, request_id, title, goal, preset_id, harness_version,
                status, workspace_id, workspace_name, workspace_path,
                models_json, attached_skills_json, skill_instructions_json,
                enable_web_search, round_counter, max_rounds, steps_json,
                active_step_json, unavailable_message, stopped_by_user, favorite,
                revision, started_at_ms, step_started_at_ms, created_at_ms, updated_at_ms,
                personas_json, parent_session_id, forked_from_turn_seq, branch_label,
                quota_exhausted_role, adr_receipt_json, compactions_json, run_generation,
                image_paths_json, enable_ui_mockups, round1_mode
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                NULL, NULL, 0, 0, 1, ?18, NULL, ?18, ?18, ?19, ?20, ?21, ?22, NULL, NULL, ?23,
                ?24, ?25, ?26, ?27
            )
            ",
            params![
                fork.session_id,
                fork.request_id,
                fork.title,
                fork.goal,
                fork.preset_id,
                fork.harness_version,
                status_to_str(effective_status),
                fork.workspace_id,
                fork.workspace_name,
                fork.workspace_path,
                serde_json::to_string(effective_models)?,
                serde_json::to_string(&attached_skills)?,
                serde_json::to_string(&skill_instructions)?,
                i64::from(fork.enable_web_search),
                i64::from(fork.round_counter),
                i64::from(fork.max_rounds),
                serde_json::to_string(&fork_steps)?,
                fork.now_ms,
                serde_json::to_string(fork.personas)?,
                fork.parent_session_id,
                i64::from(fork.forked_from_turn_seq),
                fork.branch_label,
                serde_json::to_string(&persisted_compactions)?,
                i64::from(effective_status == DiscussionStatus::Running),
                serde_json::to_string(&parent.response.image_paths)?,
                i64::from(fork.enable_ui_mockups),
                effective_round1_mode.map(round1_mode_to_str),
            ],
        )?;
        let step_ids = sync_step_identity_rows_in_tx(
            &tx,
            fork.session_id,
            &fork_steps,
            Some(fork.parent_session_id),
        )?;
        for turn in fork.copied_turns {
            let latency_i64 = turn.latency_ms.and_then(|ms| i64::try_from(ms).ok());
            let step_id =
                copied_turn_step_id_in_tx(&tx, fork.parent_session_id, fork.session_id, turn)?;
            tx.execute(
                r"
                INSERT INTO discussion_turns (
                    session_id, turn_seq, role, model, text, reasoning_summary,
                    job_id, round_index, step_label, is_steering, events_json, created_at_ms, latency_ms,
                    step_id
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                ",
                params![
                    fork.session_id,
                    i64::from(turn.turn_seq),
                    role_to_str(turn.role),
                    turn.model,
                    turn.text,
                    turn.reasoning_summary,
                    turn.job_id,
                    i64::from(turn.round_index),
                    turn.step_label,
                    i64::from(turn.is_steering),
                    serde_json::to_string(&turn.events)?,
                    turn.created_at_ms,
                    latency_i64,
                    step_id.as_ref().map(|value| &value.0),
                ],
            )?;
        }
        let mut patch = fork_initial_state_patch(&parent, fork, &step_ids, spec);
        if let Some(bundle) = override_prompt_bundle {
            patch.prompt_bundle = Some(bundle);
        }
        apply_multi_party_patch_in_tx(&tx, fork.session_id, &patch, fork.now_ms, None)?;
        if effective_status == DiscussionStatus::Completed
            && let Some(last_turn) = fork.copied_turns.last()
        {
            let classification =
                classify_synthesis_outcome(&last_turn.text, "CONCLUDED", "CONTINUE_ROUND");
            let termination_reason = DiscussionTerminationReason::Converged;
            let completion = DiscussionEpochCompletionWire {
                epoch_number: 1,
                conclusion_turn_seq: last_turn.turn_seq,
                ended_at_ms: fork.now_ms,
                termination_reason,
                consensus_outcome: classification.consensus_outcome,
                has_concrete_disagreement: classification.has_concrete_disagreement,
                summary_headline: build_epoch_summary_headline(
                    fork.title,
                    1,
                    termination_reason,
                    classification.has_concrete_disagreement,
                ),
            };
            insert_epoch_completion_in_tx(&tx, fork.session_id, &completion)?;
        }
        let record = load_record_in_tx(&tx, fork.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        if effective_status != DiscussionStatus::Running {
            checkpoint_wal_passive(&self.conn);
        }
        Ok(record)
    }

    pub(crate) fn get_session(
        &self,
        session_id: &str,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
        load_record_in_conn(&self.conn, session_id)
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn list_sessions(
        &self,
        workspace_id: Option<&str>,
    ) -> Result<Vec<DiscussionSessionSummaryWire>, DiscussionStoreError> {
        let sql = if workspace_id.is_some() {
            r"
            SELECT
                s.session_id, s.title, s.goal, s.preset_id, s.status,
                s.workspace_id, s.workspace_name, s.workspace_path,
                s.models_json, s.attached_skills_json, s.round_counter,
                s.max_rounds, s.unavailable_message, s.stopped_by_user,
                s.favorite, s.revision, s.started_at_ms, s.step_started_at_ms,
                s.created_at_ms, s.updated_at_ms,
                s.parent_session_id, s.forked_from_turn_seq, s.branch_label,
                (SELECT COUNT(*) FROM discussion_turns t WHERE t.session_id = s.session_id) AS turn_count,
                s.pending_extension_json,
                (SELECT COUNT(*) FROM discussion_plan_history p WHERE p.session_id = s.session_id) AS plan_count,
                s.spec_revision, s.spec_json, s.current_phase, s.pause_reason
            FROM discussion_sessions s
            WHERE s.workspace_id = ?1
            ORDER BY s.updated_at_ms DESC, s.rowid DESC
            LIMIT ?2
            "
        } else {
            r"
            SELECT
                s.session_id, s.title, s.goal, s.preset_id, s.status,
                s.workspace_id, s.workspace_name, s.workspace_path,
                s.models_json, s.attached_skills_json, s.round_counter,
                s.max_rounds, s.unavailable_message, s.stopped_by_user,
                s.favorite, s.revision, s.started_at_ms, s.step_started_at_ms,
                s.created_at_ms, s.updated_at_ms,
                s.parent_session_id, s.forked_from_turn_seq, s.branch_label,
                (SELECT COUNT(*) FROM discussion_turns t WHERE t.session_id = s.session_id) AS turn_count,
                s.pending_extension_json,
                (SELECT COUNT(*) FROM discussion_plan_history p WHERE p.session_id = s.session_id) AS plan_count,
                s.spec_revision, s.spec_json, s.current_phase, s.pause_reason
            FROM discussion_sessions s
            ORDER BY s.updated_at_ms DESC, s.rowid DESC
            LIMIT ?1
            "
        };
        let mut stmt = self.conn.prepare(sql)?;
        let limit = i64::try_from(LIST_LIMIT).unwrap_or(200);
        let mut rows = if let Some(ws) = workspace_id {
            stmt.query(params![ws, limit])?
        } else {
            stmt.query(params![limit])?
        };
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let sid: String = row.get(0)?;
            let models_json: String = row.get(8)?;
            let skills_json: String = row.get(9)?;
            let status_raw: String = row.get(4)?;
            let forked_from_turn_seq: Option<i64> = row.get(21)?;
            let pending_ext_json: Option<String> = row.get(24)?;
            let pending_extension = pending_ext_json
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?;
            let plan_count = u32_from_i64(row.get(25)?)?;
            let spec_revision = u32_from_i64(row.get(26)?)?;
            let spec_json: Option<String> = row.get(27)?;
            let parsed_spec: Option<DiscussionSpecWire> =
                spec_json.as_deref().map(serde_json::from_str).transpose()?;
            let parsed_models: DiscussionModelsWire = serde_json::from_str(&models_json)?;
            let fallback_count =
                u32::try_from(parsed_models.active_debaters().len() + 1).unwrap_or(3);
            let participant_count = parsed_spec.as_ref().map_or(fallback_count, |s| {
                u32::try_from(s.participants.len()).unwrap_or(fallback_count)
            });
            let context_preset = parsed_spec
                .as_ref()
                .map_or(DiscussionContextPreset::Standard, |s| s.context_preset);
            let protocol_id = parsed_spec.map(|s| s.protocol_id);
            let current_phase = row
                .get::<_, Option<String>>(28)?
                .as_deref()
                .and_then(str_to_phase_kind);
            let pause_reason: Option<String> = row.get(29)?;
            let latest_completion = load_latest_epoch_completion_in_conn(&self.conn, &sid)?;
            out.push(DiscussionSessionSummaryWire {
                session_id: sid,
                title: row.get(1)?,
                goal: row.get(2)?,
                preset_id: row.get(3)?,
                status: str_to_status(&status_raw)?,
                workspace_id: row.get(5)?,
                workspace_name: row.get(6)?,
                workspace_path: row.get(7)?,
                models: parsed_models,
                attached_skills: serde_json::from_str(&skills_json)?,
                round_counter: u32_from_i64(row.get(10)?)?,
                max_rounds: u32_from_i64(row.get(11)?)?,
                unavailable_message: row.get(12)?,
                stopped_by_user: row.get::<_, i64>(13)? != 0,
                favorite: row.get::<_, i64>(14)? != 0,
                latest_completion,
                pending_extension,
                plan_count,
                spec_revision,
                participant_count,
                current_phase,
                pause_reason,
                protocol_id,
                context_preset,
                revision: u64_from_i64(row.get(15)?)?,
                started_at_ms: row.get(16)?,
                step_started_at_ms: row.get(17)?,
                created_at_ms: row.get(18)?,
                updated_at_ms: row.get(19)?,
                parent_session_id: row.get(20)?,
                forked_from_turn_seq: forked_from_turn_seq.map(u32_from_i64).transpose()?,
                branch_label: row.get(22)?,
                turn_count: u32_from_i64(row.get(23)?)?,
            });
        }
        Ok(out)
    }

    pub(crate) fn list_completion_history_page(
        &self,
        cursor: Option<&DiscussionCompletionHistoryCursorWire>,
        limit: usize,
    ) -> Result<DiscussionCompletionHistoryPageWire, DiscussionStoreError> {
        let limit_with_lookahead = i64::try_from(limit.saturating_add(1))
            .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        let cursor_ended_at_ms = cursor.map(|value| value.ended_at_ms);
        let cursor_session_id = cursor.map(|value| value.session_id.as_str());
        let cursor_epoch_number = cursor.map(|value| i64::from(value.epoch_number));
        let mut stmt = self.conn.prepare(
            r"
            SELECT s.session_id, s.title, c.epoch_number, c.conclusion_turn_seq,
                   c.ended_at_ms, c.termination_reason, c.consensus_outcome,
                   c.has_concrete_disagreement, c.summary_headline
            FROM discussion_epoch_completions c
            JOIN discussion_sessions s ON s.session_id = c.session_id
            WHERE EXISTS (
                SELECT 1 FROM discussion_turns t
                WHERE t.session_id = c.session_id
                  AND t.turn_seq = c.conclusion_turn_seq
                  AND t.role = 'moderator'
            )
              AND (
                ?1 IS NULL
                OR c.ended_at_ms < ?1
                OR (c.ended_at_ms = ?1 AND s.session_id < ?2)
                OR (c.ended_at_ms = ?1 AND s.session_id = ?2 AND c.epoch_number < ?3)
              )
            ORDER BY c.ended_at_ms DESC, s.session_id DESC, c.epoch_number DESC
            LIMIT ?4
            ",
        )?;
        let mut rows = stmt.query(params![
            cursor_ended_at_ms,
            cursor_session_id,
            cursor_epoch_number,
            limit_with_lookahead,
        ])?;
        let mut items = Vec::new();
        while let Some(row) = rows.next()? {
            let termination_reason_raw: String = row.get(5)?;
            let consensus_outcome_raw: String = row.get(6)?;
            items.push(DiscussionCompletionHistoryItemWire {
                session_id: row.get(0)?,
                title: row.get(1)?,
                completion: DiscussionEpochCompletionWire {
                    epoch_number: u32_from_i64(row.get(2)?)?,
                    conclusion_turn_seq: u32_from_i64(row.get(3)?)?,
                    ended_at_ms: row.get(4)?,
                    termination_reason: str_to_termination_reason(&termination_reason_raw)?,
                    consensus_outcome: str_to_consensus_outcome(&consensus_outcome_raw)?,
                    has_concrete_disagreement: row.get::<_, i64>(7)? != 0,
                    summary_headline: row.get(8)?,
                },
            });
        }
        let has_more = items.len() > limit;
        if has_more {
            items.pop();
        }
        let next_cursor = if has_more {
            items
                .last()
                .map(|item| {
                    encode_discussion_completion_cursor(&DiscussionCompletionHistoryCursorWire {
                        ended_at_ms: item.completion.ended_at_ms,
                        session_id: item.session_id.clone(),
                        epoch_number: item.completion.epoch_number,
                    })
                })
                .transpose()?
        } else {
            None
        };
        Ok(DiscussionCompletionHistoryPageWire { items, next_cursor })
    }

    #[cfg(test)]
    pub(crate) fn update_progress(
        &mut self,
        update: &ProgressUpdateParams<'_>,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
        if update.status == DiscussionStatus::Running {
            return Err(DiscussionStoreError::InvalidState);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current_status: Option<String> = tx
            .query_row(
                "SELECT status FROM discussion_sessions WHERE session_id = ?1",
                params![update.session_id],
                |row| row.get(0),
            )
            .optional()?;
        // The test-only raw-store fixture seeds a terminal zero-step row this way.
        // Production worker transitions must use the run-fenced APIs below.
        #[cfg(not(test))]
        if current_status.as_deref() == Some("running") {
            return Err(DiscussionStoreError::InvalidState);
        }
        #[cfg(test)]
        let _was_running = current_status.as_deref() == Some("running");
        let changed = apply_progress_update_in_tx(&tx, update)?;
        if changed == 0 {
            return Ok(None);
        }
        let record = load_record_in_tx(&tx, update.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        if update.status != DiscussionStatus::Running {
            checkpoint_wal_passive(&self.conn);
        }
        Ok(Some(record))
    }

    pub(crate) fn register_attempt(
        &mut self,
        fence: &RunFence,
        attempt: &AttemptIdentity,
        active_step: Option<&DiscussionActiveStepWire>,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        if attempt.run_id.is_empty()
            || attempt.run_id.len() > 128
            || attempt.run_id.chars().any(char::is_control)
            || attempt.runner_instance_id.is_empty()
            || attempt.runner_instance_id.len() > 128
            || attempt.runner_instance_id.chars().any(char::is_control)
        {
            return Ok(AttemptMutationOutcome::InvalidState);
        }
        let step_index = step_index_in_tx(&tx, fence, &attempt.step_id)?;
        let already_committed: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM discussion_turns WHERE session_id = ?1 AND step_id = ?2 AND role != 'human')",
            params![fence.session_id, attempt.step_id.0],
            |row| row.get(0),
        )?;
        if already_committed {
            return Ok(AttemptMutationOutcome::InvalidState);
        }
        let unresolved: Option<(String, String, i64, String)> = tx
            .query_row(
                "SELECT run_id, runner_instance_id, run_generation, state FROM discussion_step_attempts WHERE session_id = ?1 AND step_id = ?2 AND state IN ('registered', 'unknown')",
                params![fence.session_id, attempt.step_id.0],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        if let Some((run_id, runner_instance_id, generation, state)) = unresolved {
            if run_id == attempt.run_id
                && runner_instance_id == attempt.runner_instance_id
                && u64_from_i64(generation)? == fence.generation
            {
                if state != "registered" {
                    return Ok(AttemptMutationOutcome::UnresolvedAttempt);
                }
                let _record = load_record_in_tx(&tx, &fence.session_id)?
                    .ok_or(DiscussionStoreError::CorruptDatabase)?;
                tx.commit()?;
                return Ok(AttemptMutationOutcome::AlreadyRegistered);
            }
            return Ok(AttemptMutationOutcome::UnresolvedAttempt);
        }
        let inserted = tx.execute(
            r"
            INSERT INTO discussion_step_attempts (
                session_id, step_id, run_id, runner_instance_id, run_generation,
                state, draft_text, created_at_ms, updated_at_ms
            ) SELECT ?1, ?2, ?3, ?4, ?5, 'registered', NULL, ?6, ?6
              WHERE EXISTS (
                  SELECT 1 FROM discussion_sessions s
                  WHERE s.session_id = ?1 AND s.run_generation = ?5 AND s.status = 'running'
              )
            ",
            params![
                fence.session_id,
                attempt.step_id.0,
                attempt.run_id,
                attempt.runner_instance_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                now_ms,
            ],
        )?;
        if inserted != 1 {
            return Ok(AttemptMutationOutcome::StaleFence);
        }
        write_step_progress_in_tx(
            &tx,
            fence,
            step_index,
            DiscussionStepStatus::Running,
            active_step,
            now_ms,
        )?;
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    pub(crate) fn mark_step_running(
        &mut self,
        fence: &RunFence,
        step_id: &StepIdentity,
        active_step: Option<&DiscussionActiveStepWire>,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        let step_index = step_index_in_tx(&tx, fence, step_id)?;
        write_step_progress_in_tx(
            &tx,
            fence,
            step_index,
            DiscussionStepStatus::Running,
            active_step,
            now_ms,
        )?;
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    pub(crate) fn mark_step_failed(
        &mut self,
        fence: &RunFence,
        step_id: &StepIdentity,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        let step_index = step_index_in_tx(&tx, fence, step_id)?;
        write_step_progress_in_tx(
            &tx,
            fence,
            step_index,
            DiscussionStepStatus::Failed,
            None,
            now_ms,
        )?;
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    pub(crate) fn append_fenced_adaptive_round(
        &mut self,
        fence: &RunFence,
        insert_at: usize,
        next_round: u32,
        adaptive_steps: &[DiscussionStepWire],
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        if adaptive_steps.is_empty() {
            return Ok(AttemptMutationOutcome::InvalidState);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        let run_gen =
            i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        let (steps_json, round_raw): (String, i64) = tx.query_row(
            "SELECT steps_json, round_counter FROM discussion_sessions WHERE session_id = ?1 AND run_generation = ?2 AND status = 'running'",
            params![fence.session_id, run_gen],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let mut steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
        let clamped = insert_at.min(steps.len());
        steps.splice(clamped..clamped, adaptive_steps.iter().cloned());
        for (idx, step) in steps.iter_mut().enumerate() {
            step.step_index = idx;
        }
        sync_step_identity_rows_in_tx(&tx, &fence.session_id, &steps, None)?;
        let updated_round = u32_from_i64(round_raw)?.max(next_round);
        let changed = tx.execute(
            r"
            UPDATE discussion_sessions
            SET round_counter = ?1,
                steps_json = ?2,
                updated_at_ms = ?3,
                revision = revision + 1
            WHERE session_id = ?4 AND run_generation = ?5 AND status = 'running'
            ",
            params![
                i64::from(updated_round),
                serde_json::to_string(&steps)?,
                now_ms,
                fence.session_id,
                run_gen,
            ],
        )?;
        if changed != 1 {
            return Ok(AttemptMutationOutcome::StaleFence);
        }
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    pub(crate) fn persist_attempt_draft(
        &mut self,
        fence: &RunFence,
        attempt: &AttemptIdentity,
        draft: &str,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let Some(draft) = sanitize_draft(draft) else {
            return Ok(AttemptMutationOutcome::InvalidState);
        };
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        let changed = tx.execute(
            r"
            UPDATE discussion_step_attempts
            SET draft_text = ?1, updated_at_ms = ?2
            WHERE session_id = ?3 AND step_id = ?4 AND run_id = ?5
              AND runner_instance_id = ?6 AND run_generation = ?7 AND state = 'registered'
              AND EXISTS (
                  SELECT 1 FROM discussion_sessions s
                  WHERE s.session_id = ?3 AND s.run_generation = ?7 AND s.status = 'running'
              )
            ",
            params![
                draft,
                now_ms,
                fence.session_id,
                attempt.step_id.0,
                attempt.run_id,
                attempt.runner_instance_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
            ],
        )?;
        if changed == 0 {
            return Ok(AttemptMutationOutcome::InvalidState);
        }
        tx.execute(
            "UPDATE discussion_sessions SET updated_at_ms = ?1, revision = revision + 1 WHERE session_id = ?2 AND run_generation = ?3 AND status = 'running'",
            params![now_ms, fence.session_id, i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?],
        )?;
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    pub(crate) fn record_attempt_receipt(
        &mut self,
        fence: &RunFence,
        attempt: &AttemptIdentity,
        receipt: AttemptReceipt,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        let state = match receipt {
            AttemptReceipt::NoDispatch => "no_dispatch",
            AttemptReceipt::Reaped => "reaped",
            AttemptReceipt::Unknown => "unknown",
        };
        let changed = tx.execute(
            r"
            UPDATE discussion_step_attempts
            SET state = ?1, updated_at_ms = ?2
            WHERE session_id = ?3 AND step_id = ?4 AND run_id = ?5 AND runner_instance_id = ?6
              AND run_generation = ?7
              AND state IN ('registered', 'unknown')
              AND EXISTS (
                  SELECT 1 FROM discussion_sessions s
                  WHERE s.session_id = ?3 AND s.run_generation = ?7 AND s.status = 'running'
              )
            ",
            params![
                state,
                now_ms,
                fence.session_id,
                attempt.step_id.0,
                attempt.run_id,
                attempt.runner_instance_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
            ],
        )?;
        if changed == 0 {
            return Ok(AttemptMutationOutcome::InvalidState);
        }
        tx.execute(
            "UPDATE discussion_sessions SET updated_at_ms = ?1, revision = revision + 1 WHERE session_id = ?2 AND run_generation = ?3 AND status = 'running'",
            params![now_ms, fence.session_id, i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?],
        )?;
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    /// List the exact identities of attempts whose Runner outcome is still `unknown`.
    pub(crate) fn list_unknown_attempts(
        &self,
        session_id: &str,
    ) -> Result<Vec<AttemptIdentity>, DiscussionStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT step_id, run_id, runner_instance_id FROM discussion_step_attempts WHERE session_id = ?1 AND state = 'unknown' ORDER BY created_at_ms, run_id",
        )?;
        let rows = stmt.query_map(params![session_id], |row| {
            Ok(AttemptIdentity {
                step_id: StepIdentity(row.get(0)?),
                run_id: row.get(1)?,
                runner_instance_id: row.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Returns whether any attempt row was registered for `(session_id, step_id)` in `fence.generation`.
    pub(crate) fn has_step_attempt_in_generation(
        &self,
        fence: &RunFence,
        step_id: &StepIdentity,
    ) -> Result<bool, DiscussionStoreError> {
        let generation =
            i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        let exists: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM discussion_step_attempts WHERE session_id = ?1 AND step_id = ?2 AND run_generation = ?3)",
            params![fence.session_id, step_id.0, generation],
            |row| row.get(0),
        )?;
        Ok(exists)
    }

    /// Attach a trusted Runner receipt to an attempt retained by recovery while the session is
    /// non-running.
    pub(crate) fn record_recovered_attempt_receipt(
        &mut self,
        session_id: &str,
        attempt: &AttemptIdentity,
        receipt: AttemptReceipt,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        if receipt == AttemptReceipt::Unknown {
            return Ok(AttemptMutationOutcome::UnresolvedAttempt);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let status: Option<String> = tx
            .query_row(
                "SELECT status FROM discussion_sessions WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(status) = status else {
            return Ok(AttemptMutationOutcome::NotFound);
        };
        if str_to_status(&status)? == DiscussionStatus::Running {
            return Ok(AttemptMutationOutcome::InvalidState);
        }
        let state = match receipt {
            AttemptReceipt::NoDispatch => "no_dispatch",
            AttemptReceipt::Reaped => "reaped",
            AttemptReceipt::Unknown => return Ok(AttemptMutationOutcome::UnresolvedAttempt),
        };
        let changed = tx.execute(
            "UPDATE discussion_step_attempts SET state = ?1, updated_at_ms = ?2 WHERE session_id = ?3 AND step_id = ?4 AND run_id = ?5 AND runner_instance_id = ?6 AND state = 'unknown'",
            params![state, now_ms, session_id, attempt.step_id.0, attempt.run_id, attempt.runner_instance_id],
        )?;
        if changed != 1 {
            return Ok(AttemptMutationOutcome::UnresolvedAttempt);
        }
        let session_changed = tx.execute(
            "UPDATE discussion_sessions SET updated_at_ms = ?1, revision = revision + 1 WHERE session_id = ?2 AND status != 'running'",
            params![now_ms, session_id],
        )?;
        if session_changed != 1 {
            return Ok(AttemptMutationOutcome::InvalidState);
        }
        let record =
            load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn commit_step_attempts(
        &mut self,
        fence: &RunFence,
        completed: &[FencedTurnCommit<'_>],
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        if completed.is_empty() {
            return Ok(AttemptMutationOutcome::InvalidState);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }

        let steps_json: String = tx.query_row(
            "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1 AND run_generation = ?2 AND status = 'running'",
            params![fence.session_id, i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?],
            |row| row.get(0),
        )?;
        let mut steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
        let mut completed_indices = Vec::with_capacity(completed.len());
        let mut unique_steps = std::collections::HashSet::new();
        for item in completed {
            if !unique_steps.insert(item.attempt.step_id.clone()) {
                return Ok(AttemptMutationOutcome::InvalidState);
            }
            if item.turn.role == DiscussionRole::Human || item.turn.job_id != item.attempt.run_id {
                return Ok(AttemptMutationOutcome::InvalidState);
            }
            let step_index = step_index_in_tx(&tx, fence, &item.attempt.step_id)?;
            let step = steps
                .get_mut(step_index)
                .ok_or(DiscussionStoreError::CorruptDatabase)?;
            if step.status == DiscussionStepStatus::Completed {
                return Ok(AttemptMutationOutcome::DuplicateConfirmedTurn);
            }
            if DiscussionRole::from(step.role) != item.turn.role {
                return Ok(AttemptMutationOutcome::InvalidState);
            }
            let attempt_state: Option<(String, i64)> = tx
                .query_row(
                    "SELECT state, run_generation FROM discussion_step_attempts WHERE session_id = ?1 AND step_id = ?2 AND run_id = ?3 AND runner_instance_id = ?4",
                    params![fence.session_id, item.attempt.step_id.0, item.attempt.run_id, item.attempt.runner_instance_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((state, generation)) = attempt_state else {
                return Ok(AttemptMutationOutcome::InvalidState);
            };
            if state != "registered" || u64_from_i64(generation)? != fence.generation {
                return Ok(AttemptMutationOutcome::InvalidState);
            }
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM discussion_turns WHERE session_id = ?1 AND step_id = ?2 AND role != 'human')",
                params![fence.session_id, item.attempt.step_id.0],
                |row| row.get(0),
            )?;
            if exists {
                return Ok(AttemptMutationOutcome::DuplicateConfirmedTurn);
            }
            step.status = DiscussionStepStatus::Completed;
            completed_indices.push(step_index);
        }

        // A committed turn supersedes the seat's earlier failures in the same phase (a resumed or
        // re-asked step), so recovered seats never surface stale failure cards or count as
        // missing in the outcome. Failures recorded after this commit (e.g. a rejected envelope)
        // are appended afterwards and stay.
        let (failures_json, step_attrs_json): (String, String) = tx.query_row(
            "SELECT participant_failures_json, step_attributions_json FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let mut failures: Vec<DiscussionParticipantFailureWire> =
            serde_json::from_str(&failures_json)?;
        let failures_before = failures.len();
        if failures_before > 0 {
            let step_attrs: Vec<DiscussionStepAttributionWire> =
                serde_json::from_str(&step_attrs_json)?;
            for (item, &step_index) in completed.iter().zip(&completed_indices) {
                let attr = step_attrs.iter().find(|a| a.step_index == step_index);
                failures.retain(|f| {
                    let same_step = f.step_id == item.attempt.step_id.0;
                    let same_seat_phase = attr.is_some_and(|a| {
                        f.participant_id == a.participant_id
                            && f.phase_id.as_deref() == Some(a.phase_id.as_str())
                    });
                    !(same_step || same_seat_phase)
                });
            }
        }
        let failures_update = (failures.len() != failures_before)
            .then(|| serde_json::to_string(&failures))
            .transpose()?;

        let mut moderator_start_seq = None;
        for item in completed {
            let turn_seq = insert_fenced_turn_in_tx(
                &tx,
                &fence.session_id,
                &item.attempt.step_id,
                &item.turn,
            )?;
            if item.turn.role == DiscussionRole::Moderator {
                let turn_seq = u32_from_i64(turn_seq)?;
                moderator_start_seq = Some(
                    moderator_start_seq.map_or(turn_seq, |current: u32| current.min(turn_seq)),
                );
            }
            let changed = tx.execute(
                r"
                UPDATE discussion_step_attempts
                SET state = 'completed', draft_text = NULL, updated_at_ms = ?1
                WHERE session_id = ?2 AND step_id = ?3 AND run_id = ?4
                  AND runner_instance_id = ?5 AND run_generation = ?6 AND state = 'registered'
                  AND EXISTS (
                      SELECT 1 FROM discussion_sessions s
                      WHERE s.session_id = ?2 AND s.run_generation = ?6 AND s.status = 'running'
                  )
                ",
                params![
                    now_ms,
                    fence.session_id,
                    item.attempt.step_id.0,
                    item.attempt.run_id,
                    item.attempt.runner_instance_id,
                    i64::try_from(fence.generation)
                        .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                ],
            )?;
            if changed != 1 {
                return Ok(AttemptMutationOutcome::InvalidState);
            }
        }
        if let Some(start_seq) = moderator_start_seq {
            sync_auto_compactions_on_moderator_turns(&tx, &fence.session_id, start_seq)?;
        }
        let active_step_raw: Option<String> = tx.query_row(
            "SELECT active_step_json FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |row| row.get(0),
        )?;
        let active_step = active_step_raw
            .as_deref()
            .map(serde_json::from_str::<DiscussionActiveStepWire>)
            .transpose()?;
        let clear_active = active_step
            .as_ref()
            .is_some_and(|active| completed_indices.contains(&active.step_index));
        let changed = tx.execute(
            r"
            UPDATE discussion_sessions
            SET steps_json = ?1,
                active_step_json = CASE WHEN ?2 THEN NULL ELSE active_step_json END,
                step_started_at_ms = CASE WHEN ?2 THEN NULL ELSE step_started_at_ms END,
                participant_failures_json = COALESCE(?6, participant_failures_json),
                updated_at_ms = ?3,
                revision = revision + 1
            WHERE session_id = ?4 AND run_generation = ?5 AND status = 'running'
            ",
            params![
                serde_json::to_string(&steps)?,
                i64::from(clear_active),
                now_ms,
                fence.session_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                failures_update,
            ],
        )?;
        if changed != 1 {
            return Ok(AttemptMutationOutcome::StaleFence);
        }
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn finalize_fenced_session<FSteer, FReview>(
        &mut self,
        fence: &RunFence,
        concluded_tag: &str,
        continue_tag: &str,
        build_steering_step: FSteer,
        build_review_steps: FReview,
        now_ms: i64,
    ) -> Result<StepCommitOutcome, DiscussionStoreError>
    where
        FSteer: FnOnce(u32, usize, &str) -> DiscussionStepWire,
        FReview: FnOnce(u32, u32, usize, &str) -> Vec<DiscussionStepWire>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(StepCommitOutcome::NotFound),
            RunFenceState::Stale => return Ok(StepCommitOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(StepCommitOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        #[allow(clippy::type_complexity)]
        let header: Option<(String, String, Option<i64>, i64, i64, String, Option<String>)> = tx
            .query_row(
                "SELECT title, goal, last_cap_decision_rounds, round_counter, max_rounds, steps_json, active_step_json FROM discussion_sessions WHERE session_id = ?1 AND run_generation = ?2 AND status = 'running'",
                params![fence.session_id, i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?)),
            )
            .optional()?;
        let Some((
            title,
            goal,
            last_cap_decision_rounds,
            round_raw,
            max_raw,
            steps_json,
            active_json,
        )) = header
        else {
            return Ok(StepCommitOutcome::StaleFence);
        };
        let mut steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
        let round_counter = u32_from_i64(round_raw)?;
        let max_rounds = u32_from_i64(max_raw)?;
        let interventions = load_unconsumed_interventions_in_tx(&tx, &fence.session_id)?;
        // `Failed` is terminal here: a multi-party Phase 4 seat that failed is recorded as
        // NoResponse (AC04) and must not keep the finished pipeline `running`. Legacy failures
        // never reach this point (they end the run through `finish_fenced_run`).
        let resume_index = steps.iter().position(|step| {
            !matches!(
                step.status,
                DiscussionStepStatus::Completed | DiscussionStepStatus::Failed
            )
        });

        // Multi-party sessions never receive legacy steering/review steps: queued interventions
        // after Phase 5 become the next epoch's follow-up and the worker continues into it.
        if load_multi_party_outcome_in_tx(&tx, &fence.session_id)?.is_some() {
            if resume_index.is_some() {
                // Safety net only: the phase loop left an unfinished step; the engine pauses.
                let record = load_record_in_tx(&tx, &fence.session_id)?
                    .ok_or(DiscussionStoreError::CorruptDatabase)?;
                tx.commit()?;
                return Ok(StepCommitOutcome::ContinueRunning(Box::new(record)));
            }
            if !interventions.is_empty() {
                return Ok(StepCommitOutcome::InvalidState);
            }
            return complete_multi_party_epoch_in_tx(
                tx,
                &fence.session_id,
                &title,
                round_counter,
                max_rounds,
                &steps,
                now_ms,
                fence,
            );
        }

        if let Some(insert_at) = resume_index {
            if !interventions.is_empty() {
                consume_interventions_into_turns_in_tx(
                    &tx,
                    &fence.session_id,
                    &interventions,
                    round_counter,
                    "직접 개입",
                    now_ms,
                )?;
                let mut steering = build_steering_step(round_counter, insert_at, &goal);
                steering.step_index = insert_at;
                steps.insert(insert_at, steering);
                for (index, step) in steps.iter_mut().enumerate() {
                    step.step_index = index;
                }
                sync_step_identity_rows_in_tx(&tx, &fence.session_id, &steps, None)?;
                let mut active: Option<DiscussionActiveStepWire> = active_json
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()?;
                if let Some(active) = active.as_mut()
                    && active.step_index >= insert_at
                {
                    active.step_index += 1;
                }
                let changed = tx.execute(
                    r"
                    UPDATE discussion_sessions
                    SET steps_json = ?1, active_step_json = ?2, updated_at_ms = ?3,
                        revision = revision + 1
                    WHERE session_id = ?4 AND run_generation = ?5 AND status = 'running'
                    ",
                    params![
                        serde_json::to_string(&steps)?,
                        active.as_ref().map(serde_json::to_string).transpose()?,
                        now_ms,
                        fence.session_id,
                        i64::try_from(fence.generation)
                            .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                    ],
                )?;
                if changed != 1 {
                    return Ok(StepCommitOutcome::StaleFence);
                }
                let record = load_record_in_tx(&tx, &fence.session_id)?
                    .ok_or(DiscussionStoreError::CorruptDatabase)?;
                tx.commit()?;
                return Ok(StepCommitOutcome::ContinueRunning(Box::new(record)));
            }
            let record = load_record_in_tx(&tx, &fence.session_id)?
                .ok_or(DiscussionStoreError::CorruptDatabase)?;
            tx.commit()?;
            return Ok(StepCommitOutcome::ContinueRunning(Box::new(record)));
        }

        if !interventions.is_empty() {
            let next_round = round_counter.saturating_add(1);
            let new_max_rounds = max_rounds.max(next_round);
            consume_interventions_into_turns_in_tx(
                &tx,
                &fence.session_id,
                &interventions,
                next_round,
                "추가 조건 검토",
                now_ms,
            )?;
            let start_index = steps.len();
            steps.extend(build_review_steps(
                next_round,
                new_max_rounds,
                start_index,
                &goal,
            ));
            sync_step_identity_rows_in_tx(&tx, &fence.session_id, &steps, None)?;
            let changed = tx.execute(
                r"
                UPDATE discussion_sessions
                SET round_counter = ?1, max_rounds = ?2, steps_json = ?3,
                    active_step_json = NULL, step_started_at_ms = NULL,
                    updated_at_ms = ?4, revision = revision + 1
                WHERE session_id = ?5 AND run_generation = ?6 AND status = 'running'
                ",
                params![
                    i64::from(next_round),
                    i64::from(new_max_rounds),
                    serde_json::to_string(&steps)?,
                    now_ms,
                    fence.session_id,
                    i64::try_from(fence.generation)
                        .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                ],
            )?;
            if changed != 1 {
                return Ok(StepCommitOutcome::StaleFence);
            }
            let record = load_record_in_tx(&tx, &fence.session_id)?
                .ok_or(DiscussionStoreError::CorruptDatabase)?;
            tx.commit()?;
            return Ok(StepCommitOutcome::ContinueRunning(Box::new(record)));
        }

        finalize_epoch_in_tx(
            tx,
            &fence.session_id,
            &title,
            round_counter,
            max_rounds,
            last_cap_decision_rounds,
            &steps,
            concluded_tag,
            continue_tag,
            now_ms,
            fence,
        )
    }

    pub(crate) fn finish_fenced_run(
        &mut self,
        fence: &RunFence,
        requested_status: DiscussionStatus,
        unavailable_message: Option<&str>,
        quota_exhausted_role: Option<DiscussionParticipantRole>,
        stopped_by_user: bool,
        now_ms: i64,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
        if !matches!(
            requested_status,
            DiscussionStatus::Partial | DiscussionStatus::Unavailable
        ) {
            return Err(DiscussionStoreError::InvalidState);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if check_run_fence_in_tx(&tx, fence)? != RunFenceState::Running {
            return Ok(None);
        }
        let mut steps: Vec<DiscussionStepWire> = tx.query_row(
            "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1 AND run_generation = ?2 AND status = 'running'",
            params![fence.session_id, i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?],
            |row| serde_json::from_str(&row.get::<_, String>(0)?).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
            }),
        )?;
        for step in &mut steps {
            if matches!(
                step.status,
                DiscussionStepStatus::Pending | DiscussionStepStatus::Running
            ) {
                step.status = DiscussionStepStatus::Stopped;
            }
        }
        let run_gen =
            i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        settle_interrupted_run_artifacts_in_tx(&tx, fence, "aborted", now_ms)?;
        let confirmed_ai_turns: i64 = tx.query_row(
            "SELECT COUNT(*) FROM discussion_turns WHERE session_id = ?1 AND role != 'human'",
            params![fence.session_id],
            |row| row.get(0),
        )?;
        let drafts: i64 = tx.query_row(
            "SELECT COUNT(*) FROM discussion_step_attempts WHERE session_id = ?1 AND draft_text IS NOT NULL",
            params![fence.session_id],
            |row| row.get(0),
        )?;
        let terminal_status = if requested_status == DiscussionStatus::Unavailable
            && (confirmed_ai_turns > 0 || drafts > 0)
        {
            DiscussionStatus::Partial
        } else {
            requested_status
        };
        let changed = tx.execute(
            r"
            UPDATE discussion_sessions
            SET status = ?1, steps_json = ?2, active_step_json = NULL,
                unavailable_message = ?3, quota_exhausted_role = ?4,
                stopped_by_user = ?5, step_started_at_ms = NULL,
                updated_at_ms = ?6, revision = revision + 1
            WHERE session_id = ?7 AND run_generation = ?8 AND status = 'running'
            ",
            params![
                status_to_str(terminal_status),
                serde_json::to_string(&steps)?,
                unavailable_message,
                quota_exhausted_role.map(participant_role_to_str),
                i64::from(stopped_by_user),
                now_ms,
                fence.session_id,
                run_gen,
            ],
        )?;
        if changed != 1 {
            return Ok(None);
        }
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        checkpoint_wal_passive(&self.conn);
        Ok(Some(record))
    }

    /// Reconcile an orphaned running row using the startup-recovery transition under its fence.
    pub(crate) fn reconcile_orphan_run(
        &mut self,
        fence: &RunFence,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale | RunFenceState::NotRunning => {
                return Ok(AttemptMutationOutcome::StaleFence);
            }
            RunFenceState::Running => {}
        }
        match reconcile_interrupted_run_in_tx(&tx, fence, now_ms) {
            Ok(()) => {}
            Err(DiscussionStoreError::StaleRunFence) => {
                return Ok(AttemptMutationOutcome::StaleFence);
            }
            Err(error) => return Err(error),
        }
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        checkpoint_wal_passive(&self.conn);
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    pub(crate) fn upsert_compaction(
        &mut self,
        session_id: &str,
        compaction: &DiscussionCompactionItemWire,
        now_ms: i64,
    ) -> Result<UpsertCompactionOutcome, DiscussionStoreError> {
        let tx = self.conn.transaction()?;
        let row: Option<(String, String, String, Option<String>)> = tx
            .query_row(
                "SELECT status, goal, compactions_json, spec_json FROM discussion_sessions WHERE session_id = ?1",
                params![session_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((status_raw, goal, compactions_json, spec_json)) = row else {
            return Ok(UpsertCompactionOutcome::NotFound);
        };
        if str_to_status(&status_raw)? == DiscussionStatus::Running {
            return Ok(UpsertCompactionOutcome::InvalidState);
        }
        let context_preset = spec_json
            .as_deref()
            .map(serde_json::from_str::<DiscussionSpecWire>)
            .transpose()?
            .map_or(DiscussionContextPreset::Standard, |s| s.context_preset);
        let turns = load_turns_in_conn(&tx, session_id)?;
        let mut compactions: Vec<DiscussionCompactionItemWire> =
            serde_json::from_str(&compactions_json)?;
        if compactions.is_empty() && !turns.is_empty() {
            compactions =
                synthesize_moderator_auto_compactions_for_preset(&goal, &turns, context_preset);
        }
        upsert_compaction_entry(&mut compactions, compaction.clone());
        tx.execute(
            r"
            UPDATE discussion_sessions
            SET compactions_json = ?1,
                updated_at_ms = ?2,
                revision = revision + 1
            WHERE session_id = ?3
            ",
            params![serde_json::to_string(&compactions)?, now_ms, session_id],
        )?;
        let record =
            load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        checkpoint_wal_passive(&self.conn);
        Ok(UpsertCompactionOutcome::Updated(Box::new(record)))
    }

    pub(crate) fn upsert_fenced_compaction(
        &mut self,
        fence: &RunFence,
        compaction: DiscussionCompactionItemWire,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self.conn.transaction()?;
        let row: Option<(String, String, Option<String>)> = tx
            .query_row(
                "SELECT goal, compactions_json, spec_json FROM discussion_sessions WHERE session_id = ?1 AND run_generation = ?2 AND status = 'running'",
                params![
                    fence.session_id,
                    i64::try_from(fence.generation)
                        .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((goal, compactions_json, spec_json)) = row else {
            return Ok(AttemptMutationOutcome::StaleFence);
        };
        let context_preset = spec_json
            .as_deref()
            .map(serde_json::from_str::<DiscussionSpecWire>)
            .transpose()?
            .map_or(DiscussionContextPreset::Standard, |s| s.context_preset);
        let turns = load_turns_in_conn(&tx, &fence.session_id)?;
        let mut compactions: Vec<DiscussionCompactionItemWire> =
            serde_json::from_str(&compactions_json)?;
        if compactions.is_empty() && !turns.is_empty() {
            compactions =
                synthesize_moderator_auto_compactions_for_preset(&goal, &turns, context_preset);
        }
        upsert_compaction_entry(&mut compactions, compaction);
        let changed = tx.execute(
            r"
            UPDATE discussion_sessions
            SET compactions_json = ?1,
                updated_at_ms = ?2,
                revision = revision + 1
            WHERE session_id = ?3 AND run_generation = ?4 AND status = 'running'
            ",
            params![
                serde_json::to_string(&compactions)?,
                now_ms,
                fence.session_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
            ],
        )?;
        if changed != 1 {
            return Ok(AttemptMutationOutcome::StaleFence);
        }
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        checkpoint_wal_passive(&self.conn);
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    pub(crate) fn prepare_resume_session<F>(
        &mut self,
        session_id: &str,
        models: Option<&DiscussionModelsWire>,
        _steps: &[DiscussionStepWire],
        build_review_steps: F,
        now_ms: i64,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError>
    where
        F: FnOnce(u32, u32, usize, &str) -> Vec<DiscussionStepWire>,
    {
        match self.prepare_resume_latest(session_id, models, build_review_steps, now_ms)? {
            ResumeSessionOutcome::Activated { record, .. } => Ok(Some(*record)),
            ResumeSessionOutcome::NotFound => Ok(None),
            ResumeSessionOutcome::InvalidState => Err(DiscussionStoreError::InvalidState),
            ResumeSessionOutcome::UnattributedLegacyTurns => {
                Err(DiscussionStoreError::UnattributedLegacyTurns)
            }
            ResumeSessionOutcome::UnresolvedAttempt => Err(DiscussionStoreError::UnresolvedAttempt),
        }
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn prepare_resume_latest<F>(
        &mut self,
        session_id: &str,
        models: Option<&DiscussionModelsWire>,
        build_review_steps: F,
        now_ms: i64,
    ) -> Result<ResumeSessionOutcome, DiscussionStoreError>
    where
        F: FnOnce(u32, u32, usize, &str) -> Vec<DiscussionStepWire>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        #[allow(clippy::type_complexity)]
        let row: Option<(String, String, String, i64, i64, Option<String>, i64)> = tx
            .query_row(
                "SELECT goal, status, steps_json, round_counter, max_rounds, pending_extension_json, run_generation FROM discussion_sessions WHERE session_id = ?1",
                params![session_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?)),
            )
            .optional()?;
        let Some((
            goal,
            status_raw,
            steps_json,
            round_raw,
            max_raw,
            pending_extension,
            generation_raw,
        )) = row
        else {
            return Ok(ResumeSessionOutcome::NotFound);
        };
        let status = str_to_status(&status_raw)?;
        if !matches!(
            status,
            DiscussionStatus::Partial | DiscussionStatus::Unavailable
        ) || pending_extension.is_some()
        {
            return Ok(ResumeSessionOutcome::InvalidState);
        }
        let unattributed: i64 = tx.query_row(
            "SELECT COUNT(*) FROM discussion_turns WHERE session_id = ?1 AND role != 'human' AND step_id IS NULL",
            params![session_id],
            |row| row.get(0),
        )?;
        if unattributed > 0 {
            return Ok(ResumeSessionOutcome::UnattributedLegacyTurns);
        }
        let unresolved: i64 = tx.query_row(
            "SELECT COUNT(*) FROM discussion_step_attempts WHERE session_id = ?1 AND state IN ('registered', 'unknown')",
            params![session_id],
            |row| row.get(0),
        )?;
        if unresolved > 0 {
            return Ok(ResumeSessionOutcome::UnresolvedAttempt);
        }

        // Multi-party sessions are phase-driven: the engine loop decides from persisted phase
        // attribution what runs next, so a pause after every step completed stays resumable.
        let (multi_party_spec, step_attrs_json): (Option<String>, String) = tx.query_row(
            "SELECT spec_json, step_attributions_json FROM discussion_sessions WHERE session_id = ?1",
            params![session_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let is_multi_party = multi_party_spec.is_some()
            && !serde_json::from_str::<Vec<DiscussionStepAttributionWire>>(&step_attrs_json)?
                .is_empty();

        let mut combined_steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
        let resume_index = combined_steps
            .iter()
            .position(|step| step.status != DiscussionStepStatus::Completed);
        let mut cursor = resume_index.unwrap_or(combined_steps.len());
        for step in combined_steps.iter_mut().skip(cursor) {
            if step.status != DiscussionStepStatus::Completed {
                step.status = DiscussionStepStatus::Pending;
            }
        }
        let mut round_counter = u32_from_i64(round_raw)?;
        let mut max_rounds = u32_from_i64(max_raw)?;
        let unconsumed = load_unconsumed_interventions_in_tx(&tx, session_id)?;
        if !unconsumed.is_empty() {
            let next_round = round_counter.max(2).saturating_add(1);
            max_rounds = max_rounds.max(next_round);
            round_counter = next_round;
            consume_interventions_into_turns_in_tx(
                &tx,
                session_id,
                &unconsumed,
                next_round,
                "추가 조건 검토",
                now_ms,
            )?;
            if !is_multi_party
                && combined_steps
                    .iter()
                    .all(|s| s.status == DiscussionStepStatus::Completed)
            {
                let start_idx = combined_steps.len();
                combined_steps.extend(build_review_steps(next_round, max_rounds, start_idx, &goal));
                cursor = start_idx;
            }
        }
        let (existing_spec_rev, existing_spec_json, existing_models_json, existing_personas_json, existing_budget_json): (
            i64,
            Option<String>,
            String,
            String,
            Option<String>,
        ) = tx.query_row(
            "SELECT spec_revision, spec_json, models_json, personas_json, budget_json FROM discussion_sessions WHERE session_id = ?1",
            params![session_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
        let existing_models: DiscussionModelsWire = serde_json::from_str(&existing_models_json)?;
        let effective_models: DiscussionModelsWire = match models {
            Some(m) => {
                if !is_multi_party && m.active_debaters() != existing_models.active_debaters() {
                    return Ok(ResumeSessionOutcome::InvalidState);
                }
                m.clone()
            }
            None => existing_models,
        };
        if !is_multi_party
            && effective_models.is_roundtable()
            && cursor >= combined_steps.len()
            && let Some(last_step) = combined_steps.last()
            && last_step.role == DiscussionParticipantRole::Moderator
            && !last_step.convergence_gate
        {
            let active_debaters = effective_models.active_debaters();
            let existing_turns = load_turns_in_conn(&tx, session_id)?;
            let called = existing_turns
                .iter()
                .rev()
                .find(|turn| turn.role == DiscussionRole::Moderator)
                .map_or_else(
                    || active_debaters.clone(),
                    |turn| parse_call_seats(&turn.text, &active_debaters),
                );
            let next_round = if last_step.is_steering {
                last_step.round
            } else {
                round_counter.saturating_add(1)
            };
            max_rounds = max_rounds.max(next_round);
            round_counter = round_counter.max(next_round);
            let start_idx = combined_steps.len();
            combined_steps.extend(build_roundtable_called_round_steps(
                &called,
                &active_debaters,
                next_round,
                max_rounds,
                start_idx,
                last_step.is_steering,
            ));
            cursor = start_idx;
        }
        if cursor >= combined_steps.len() && !is_multi_party {
            return Ok(ResumeSessionOutcome::InvalidState);
        }
        let next_generation = generation_raw
            .checked_add(1)
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        sync_step_identity_rows_in_tx(&tx, session_id, &combined_steps, None)?;

        // AC14: Automatically promote interrupted legacy 3-seat sessions (spec_json IS NULL)
        // to the single unified engine (2 debaters + 1 moderator, specRevision = 1) while
        // preserving all historical turns as `legacy_triad = true` without retroactive rewrite.
        let (upgraded_spec_rev, upgraded_spec_json, upgraded_budget_json, upgraded_turn_attrs_json) =
            if existing_spec_json.is_none() && existing_spec_rev == 0 {
                let effective_personas: DiscussionAppliedPersonasWire =
                    serde_json::from_str(&existing_personas_json)?;
                let participants = participants_from_legacy_models(
                    &effective_models,
                    Some(&effective_personas),
                    now_ms,
                );
                let mut spec = DiscussionSpecWire {
                    spec_revision: 1,
                    legacy_triad_upgraded: true,
                    protocol_id: "inquiry".to_owned(),
                    moderator_system_prompt: None,
                    participants,
                    reference_scope: None,
                    max_concurrency: super::wire::DEFAULT_DISCUSSION_MAX_CONCURRENCY,
                    context_preset: DiscussionContextPreset::Standard,
                    frozen_at_ms: now_ms,
                    spec_sha256: String::new(),
                };
                spec.spec_sha256 = compute_spec_sha256(&spec);
                let existing_turns = load_turns_in_conn(&tx, session_id)?;
                let existing_turn_step_ids = load_turn_step_ids_in_conn(&tx, session_id)?;
                let attrs: Vec<DiscussionTurnAttributionWire> = existing_turns
                    .iter()
                    .zip(existing_turn_step_ids.iter())
                    .map(|(t, sid)| DiscussionTurnAttributionWire {
                        turn_seq: t.turn_seq,
                        participant_id: match t.role {
                            DiscussionRole::A => "seat-1".to_owned(),
                            DiscussionRole::B => "seat-2".to_owned(),
                            DiscussionRole::C => "seat-3".to_owned(),
                            DiscussionRole::D => "seat-4".to_owned(),
                            DiscussionRole::E => "seat-5".to_owned(),
                            DiscussionRole::Moderator => "moderator".to_owned(),
                            DiscussionRole::Human => "user".to_owned(),
                        },
                        step_id: sid.as_ref().map(|s| s.0.clone()),
                        phase_id: Some(format!("legacy-round-{}", t.round_index)),
                        baseline_id: None,
                        legacy_triad: true,
                        envelope_valid: false,
                        prose_text: None,
                        format_repaired: false,
                    })
                    .collect();
                let budget = if existing_budget_json.is_none() {
                    DiscussionBudgetStateWire::for_debater_count(
                        effective_models.active_debaters().len(),
                        None,
                    )
                    .ok()
                    .map(|b| serde_json::to_string(&b))
                    .transpose()?
                } else {
                    existing_budget_json
                };
                (
                    Some(1_i64),
                    Some(serde_json::to_string(&spec)?),
                    budget,
                    Some(encode_turn_attributions_for_storage(
                        &attrs,
                        &HashMap::new(),
                    )?),
                )
            } else if !is_multi_party
                && models.is_some()
                && let Some(ref spec_raw) = existing_spec_json
            {
                let mut spec: DiscussionSpecWire = serde_json::from_str(spec_raw)?;
                sync_spec_participants_from_models(&mut spec, &effective_models, now_ms);
                spec.spec_sha256 = compute_spec_sha256(&spec);
                (None, Some(serde_json::to_string(&spec)?), None, None)
            } else {
                (None, None, None, None)
            };

        let models_json = models.map(serde_json::to_string).transpose()?;
        let changed = tx.execute(
            r"
            UPDATE discussion_sessions
            SET models_json = COALESCE(?1, models_json),
                status = ?2,
                run_generation = ?3,
                round_counter = ?4,
                max_rounds = ?5,
                steps_json = ?6,
                active_step_json = NULL,
                pending_extension_json = NULL,
                unavailable_message = NULL,
                quota_exhausted_role = NULL,
                pause_reason = NULL,
                stopped_by_user = 0,
                started_at_ms = ?7,
                step_started_at_ms = ?7,
                updated_at_ms = ?7,
                revision = revision + 1,
                spec_revision = COALESCE(?10, spec_revision),
                spec_json = COALESCE(?11, spec_json),
                budget_json = COALESCE(?12, budget_json),
                turn_attributions_json = COALESCE(?13, turn_attributions_json)
            WHERE session_id = ?8
              AND run_generation = ?9
              AND status IN ('partial', 'unavailable')
              AND pending_extension_json IS NULL
            ",
            params![
                models_json,
                status_to_str(DiscussionStatus::Running),
                next_generation,
                i64::from(round_counter),
                i64::from(max_rounds),
                serde_json::to_string(&combined_steps)?,
                now_ms,
                session_id,
                generation_raw,
                upgraded_spec_rev,
                upgraded_spec_json,
                upgraded_budget_json,
                upgraded_turn_attrs_json,
            ],
        )?;
        if changed != 1 {
            return Ok(ResumeSessionOutcome::InvalidState);
        }
        let record =
            load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        let fence = record.run_fence();
        Ok(ResumeSessionOutcome::Activated {
            record: Box::new(record),
            resume_index: cursor,
            fence,
        })
    }

    pub(crate) fn activate_intervention_followup<F>(
        &mut self,
        session_id: &str,
        expected_revision: u64,
        build_followup_steps: F,
        now_ms: i64,
    ) -> Result<RunActivationOutcome, DiscussionStoreError>
    where
        F: FnOnce(u32, u32, usize, &str) -> Vec<DiscussionStepWire>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(sess) = load_intervention_session_row_in_tx(&tx, session_id)? else {
            return Ok(RunActivationOutcome::NotFound);
        };
        if sess.pending_ext_json.is_some()
            || str_to_status(&sess.status_raw)? == DiscussionStatus::Running
        {
            return Ok(RunActivationOutcome::InvalidState);
        }
        let (revision, generation): (i64, i64) = tx.query_row(
            "SELECT revision, run_generation FROM discussion_sessions WHERE session_id = ?1",
            params![session_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if u64_from_i64(revision)? != expected_revision {
            return Ok(RunActivationOutcome::StaleRevision);
        }
        let unattributed: i64 = tx.query_row(
            "SELECT COUNT(*) FROM discussion_turns WHERE session_id = ?1 AND role != 'human' AND step_id IS NULL",
            params![session_id],
            |row| row.get(0),
        )?;
        if unattributed > 0 {
            return Ok(RunActivationOutcome::UnattributedLegacyTurns);
        }
        let unresolved: i64 = tx.query_row(
            "SELECT COUNT(*) FROM discussion_step_attempts WHERE session_id = ?1 AND state IN ('registered', 'unknown')",
            params![session_id],
            |row| row.get(0),
        )?;
        if unresolved > 0 {
            return Ok(RunActivationOutcome::UnresolvedAttempt);
        }
        let interventions = load_unconsumed_interventions_in_tx(&tx, session_id)?;
        if interventions.is_empty() {
            return Ok(RunActivationOutcome::InvalidState);
        }
        let next_generation = generation
            .checked_add(1)
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        let (record, resume_index) = start_intervention_followup_in_tx(
            &tx,
            session_id,
            &interventions,
            &sess,
            revision,
            generation,
            next_generation,
            build_followup_steps,
            now_ms,
        )?;
        let fence = record.run_fence();
        tx.commit()?;
        Ok(RunActivationOutcome::Activated {
            record: Box::new(record),
            resume_index,
            fence,
        })
    }

    pub(crate) fn update_metadata(
        &mut self,
        session_id: &str,
        title: Option<&str>,
        favorite: Option<bool>,
        adr_receipt: Option<&DiscussionAdrReceiptWire>,
        plan_launch: Option<&RecordDiscussionPlanLaunchWire>,
        now_ms: i64,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let exists: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM discussion_sessions WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .optional()?;
        if exists.is_none() {
            return Ok(None);
        }

        if let Some(launch) = plan_launch {
            record_plan_launch_in_tx(&tx, session_id, launch, now_ms)?;
        }

        let receipt_json = adr_receipt.map(serde_json::to_string).transpose()?;
        tx.execute(
            r"
            UPDATE discussion_sessions
            SET title = COALESCE(?1, title),
                favorite = COALESCE(?2, favorite),
                adr_receipt_json = COALESCE(?3, adr_receipt_json),
                revision = revision + 1
            WHERE session_id = ?4
            ",
            params![title, favorite.map(i64::from), receipt_json, session_id,],
        )?;
        let record =
            load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(Some(record))
    }

    pub(crate) fn record_plan_history(
        &mut self,
        resp: &DiscussionPlanHandoffResponse,
        plan_id: &str,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let exists: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM discussion_sessions WHERE session_id = ?1",
                params![&resp.session_id],
                |row| row.get(0),
            )
            .optional()?;
        if exists.is_none() {
            return Ok(None);
        }
        tx.execute(
            r"
            INSERT INTO discussion_plan_history (
                session_id, plan_id, plan_title, plan_prompt, recommended_mode,
                moderator_model, cited_paths_json, generated_at_ms, launches_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, '[]')
            ",
            params![
                &resp.session_id,
                plan_id,
                &resp.plan_title,
                &resp.plan_prompt,
                &resp.recommended_mode,
                &resp.moderator_model,
                serde_json::to_string(&resp.cited_paths)?,
                resp.generated_at_ms,
            ],
        )?;
        tx.execute(
            r"
            DELETE FROM discussion_plan_history
            WHERE session_id = ?1
              AND plan_id NOT IN (
                  SELECT plan_id FROM discussion_plan_history
                  WHERE session_id = ?1
                  ORDER BY generated_at_ms DESC, rowid DESC
                  LIMIT ?2
              )
            ",
            params![
                &resp.session_id,
                i64::try_from(MAX_PLAN_HISTORY).unwrap_or(20),
            ],
        )?;
        tx.execute(
            "UPDATE discussion_sessions SET updated_at_ms = ?1, revision = revision + 1 WHERE session_id = ?2",
            params![resp.generated_at_ms, &resp.session_id],
        )?;
        let record = load_record_in_tx(&tx, &resp.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        checkpoint_wal_passive(&self.conn);
        Ok(Some(record))
    }

    pub(crate) fn submit_intervention<F>(
        &mut self,
        session_id: &str,
        request_id: &str,
        text: &str,
        build_followup_steps: F,
        now_ms: i64,
    ) -> Result<InterventionCommitOutcome, DiscussionStoreError>
    where
        F: FnOnce(u32, u32, usize, &str) -> Vec<DiscussionStepWire>,
    {
        self.submit_intervention_v2(
            session_id,
            request_id,
            text,
            DiscussionInterventionKind::General,
            DiscussionPremiseOverrideMode::AfterCurrentPhase,
            &[],
            build_followup_steps,
            now_ms,
        )
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(crate) fn submit_intervention_v2<F>(
        &mut self,
        session_id: &str,
        request_id: &str,
        text: &str,
        kind: DiscussionInterventionKind,
        premise_override_mode: DiscussionPremiseOverrideMode,
        image_paths: &[String],
        _build_followup_steps: F,
        now_ms: i64,
    ) -> Result<InterventionCommitOutcome, DiscussionStoreError>
    where
        F: FnOnce(u32, u32, usize, &str) -> Vec<DiscussionStepWire>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(sess) = load_intervention_session_row_in_tx(&tx, session_id)? else {
            return Ok(InterventionCommitOutcome::NotFound);
        };
        let normalized_text = text.trim();
        let normalized_image_paths = merge_session_image_paths(&[], image_paths);
        let request_fingerprint = intervention_request_fingerprint(
            normalized_text,
            kind,
            premise_override_mode,
            &normalized_image_paths,
        )?;
        if let Some(existing_receipt) =
            load_intervention_by_request_id(&tx, session_id, request_id)?
        {
            let stored_fingerprint: Option<String> = tx
                .query_row(
                    "SELECT request_fingerprint FROM discussion_interventions WHERE session_id = ?1 AND request_id = ?2",
                    params![session_id, request_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            if stored_fingerprint.as_deref() != Some(request_fingerprint.as_str()) {
                return Ok(InterventionCommitOutcome::RequestConflict);
            }
            let mut record =
                load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
            record.response.last_intervention_receipt = Some(existing_receipt);
            tx.commit()?;
            return Ok(InterventionCommitOutcome::IdempotentReplay {
                record: Box::new(record),
            });
        }
        let status = str_to_status(&sess.status_raw)?;
        let latest_completed_epoch = load_latest_epoch_number_in_tx(&tx, session_id)?;
        let waiting_for_followup_epoch = status == DiscussionStatus::Partial
            && sess.pending_ext_json.is_none()
            && sess.pause_reason_raw.as_deref() == Some("budget_waiting")
            && sess.has_saved_outcome
            && latest_completed_epoch > 0;
        if (status != DiscussionStatus::Completed
            && sess.intervention_admission_closed
            && !waiting_for_followup_epoch)
            || (status != DiscussionStatus::Running && sess.pending_ext_json.is_some())
        {
            return Ok(InterventionCommitOutcome::InvalidState);
        }
        // AC19: If an unstarted waiting Epoch already holds unconsumed interventions
        // with assigned_epoch > latest_completed_epoch (no step dispatched for it yet),
        // merge consecutive interventions into that same waiting Epoch in arrival seq order.
        let waiting_epoch: Option<i64> = tx
            .query_row(
                r"
                SELECT MIN(assigned_epoch)
                FROM discussion_interventions
                WHERE session_id = ?1
                  AND consumed_at_ms IS NULL
                  AND assigned_epoch > ?2
                ",
                params![session_id, i64::from(latest_completed_epoch)],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        let assigned_epoch = match waiting_epoch {
            Some(existing) if status != DiscussionStatus::Running => u32_from_i64(existing)?,
            _ => latest_completed_epoch.saturating_add(1),
        };
        let current_epoch_open = status == DiscussionStatus::Running
            || sess.pending_ext_json.is_some()
            || status == DiscussionStatus::Partial;
        let (disposition, summary_headline) =
            build_intervention_disposition(assigned_epoch, current_epoch_open);
        let expected_boundary = match (kind, premise_override_mode) {
            (
                DiscussionInterventionKind::PremiseOverride,
                DiscussionPremiseOverrideMode::RestartPhaseImmediately,
            ) => "restart_phase_immediately",
            (
                DiscussionInterventionKind::PremiseOverride,
                DiscussionPremiseOverrideMode::AfterCurrentPhase,
            ) => "after_current_phase_reevaluation",
            (DiscussionInterventionKind::General, _) if current_epoch_open => "next_phase_barrier",
            (DiscussionInterventionKind::General, _) => "waiting_epoch_start",
        };
        tx.execute(
            r"
            INSERT INTO discussion_interventions (
                session_id, request_id, text, assigned_epoch, disposition,
                committed_at_ms, summary_headline, consumed_at_ms, consumed_turn_seq,
                kind, premise_override_mode, lifecycle, expected_boundary, request_fingerprint
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, NULL, ?8, ?9, 'accepted', ?10, ?11)
            ",
            params![
                session_id,
                request_id,
                normalized_text,
                i64::from(assigned_epoch),
                &disposition,
                now_ms,
                &summary_headline,
                intervention_kind_to_str(kind),
                premise_override_mode_to_str(premise_override_mode),
                expected_boundary,
                &request_fingerprint,
            ],
        )?;
        let next_image_paths_json = if normalized_image_paths.is_empty() {
            sess.image_paths_json.clone()
        } else {
            let existing_images: Vec<String> = serde_json::from_str(&sess.image_paths_json)?;
            let merged = merge_session_image_paths(&existing_images, &normalized_image_paths);
            serde_json::to_string(&merged)?
        };
        if status == DiscussionStatus::Running || sess.pending_ext_json.is_some() {
            tx.execute(
                "UPDATE discussion_sessions SET image_paths_json = ?1, updated_at_ms = ?2, revision = revision + 1 WHERE session_id = ?3",
                params![next_image_paths_json, now_ms, session_id],
            )?;
            let record =
                load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
            tx.commit()?;
            return Ok(InterventionCommitOutcome::QueuedInCurrentEpoch {
                record: Box::new(record),
            });
        }
        let current_steps: Vec<DiscussionStepWire> = serde_json::from_str(&sess.steps_json)?;
        let resume_index = current_steps
            .iter()
            .position(|step| step.status != DiscussionStepStatus::Completed)
            .unwrap_or(current_steps.len());
        tx.execute(
            "UPDATE discussion_sessions SET image_paths_json = ?1, updated_at_ms = ?2, revision = revision + 1 WHERE session_id = ?3 AND status != 'running'",
            params![next_image_paths_json, now_ms, session_id],
        )?;
        let record =
            load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(InterventionCommitOutcome::ActivationRequired {
            record: Box::new(record),
            resume_index,
        })
    }

    pub(crate) fn apply_extension_decision<F>(
        &mut self,
        params: ExtensionDecisionParams<'_, F>,
    ) -> Result<ExtensionDecisionOutcome, DiscussionStoreError>
    where
        F: FnOnce(u32, u32, usize, &str) -> Vec<DiscussionStepWire>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(sess) = load_extension_session_row_in_tx(&tx, params.session_id)? else {
            return Ok(ExtensionDecisionOutcome::NotFound);
        };
        let status = str_to_status(&sess.status_raw)?;
        let Some(pending_ext_raw) = sess.pending_ext_json else {
            return Ok(ExtensionDecisionOutcome::InvalidState);
        };
        if status == DiscussionStatus::Running {
            return Ok(ExtensionDecisionOutcome::InvalidState);
        }
        let interventions = load_unconsumed_interventions_in_tx(&tx, params.session_id)?;
        if !params.approve && !interventions.is_empty() {
            return Ok(ExtensionDecisionOutcome::InvalidState);
        }
        let pending_ext: DiscussionPendingExtensionWire = serde_json::from_str(&pending_ext_raw)?;
        let mut steps: Vec<DiscussionStepWire> = serde_json::from_str(&sess.steps_json)?;
        let round_counter = u32_from_i64(sess.round_raw)?;
        let max_rounds = u32_from_i64(sess.max_raw)?;

        if params.approve {
            let unresolved_attempts: i64 = tx.query_row(
                "SELECT COUNT(*) FROM discussion_step_attempts WHERE session_id = ?1 AND state IN ('registered', 'unknown')",
                params![params.session_id],
                |row| row.get(0),
            )?;
            if unresolved_attempts > 0 {
                return Ok(ExtensionDecisionOutcome::UnresolvedAttempt);
            }
            let resume_index = steps.len();
            let clamped_extra = params.extra_rounds.clamp(1, 3);
            let next_round = round_counter.saturating_add(1);
            let new_max_rounds = max_rounds.saturating_add(clamped_extra).max(next_round);
            if !interventions.is_empty() {
                consume_interventions_into_turns_in_tx(
                    &tx,
                    params.session_id,
                    &interventions,
                    next_round,
                    "추가 조건 검토",
                    params.now_ms,
                )?;
            }
            let next_generation = sess
                .run_generation_raw
                .checked_add(1)
                .ok_or(DiscussionStoreError::CorruptDatabase)?;
            steps.extend((params.build_extra_steps)(
                next_round,
                new_max_rounds,
                resume_index,
                &sess.goal,
            ));
            let record = approve_extension_in_tx(
                &tx,
                params.session_id,
                next_round,
                new_max_rounds,
                &steps,
                sess.run_generation_raw,
                next_generation,
                params.now_ms,
            )?;
            tx.commit()?;
            return Ok(ExtensionDecisionOutcome::Approved {
                record: Box::new(record),
                resume_index,
            });
        }

        let record = decline_extension_in_tx(
            &tx,
            params.session_id,
            &sess.title,
            pending_ext.epoch_number,
            max_rounds,
            params.concluded_tag,
            params.continue_tag,
            params.now_ms,
        )?;
        tx.commit()?;
        checkpoint_wal_passive(&self.conn);
        Ok(ExtensionDecisionOutcome::DeclinedCompleted {
            record: Box::new(record),
        })
    }

    pub(crate) fn delete_session(
        &mut self,
        session_id: &str,
    ) -> Result<bool, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let bundle_sha256: Option<String> = tx
            .query_row(
                "SELECT prompt_bundle_sha256 FROM discussion_sessions WHERE session_id = ?1",
                params![session_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten();
        let changed = tx.execute(
            "DELETE FROM discussion_sessions WHERE session_id = ?1",
            params![session_id],
        )?;
        if changed > 0
            && let Some(bundle_sha) = bundle_sha256.as_deref()
        {
            tx.execute(
                "DELETE FROM discussion_prompt_bundles WHERE bundle_sha256 = ?1 AND NOT EXISTS (SELECT 1 FROM discussion_sessions WHERE prompt_bundle_sha256 = ?1)",
                params![bundle_sha],
            )?;
        }
        tx.commit()?;
        checkpoint_wal_passive(&self.conn);
        Ok(changed > 0)
    }
}

fn check_run_fence_in_tx(
    tx: &rusqlite::Transaction<'_>,
    fence: &RunFence,
) -> Result<RunFenceState, DiscussionStoreError> {
    let current: Option<(i64, String)> = tx
        .query_row(
            "SELECT run_generation, status FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((generation, status)) = current else {
        return Ok(RunFenceState::NotFound);
    };
    if u64_from_i64(generation)? != fence.generation {
        return Ok(RunFenceState::Stale);
    }
    if status != status_to_str(DiscussionStatus::Running) {
        return Ok(RunFenceState::NotRunning);
    }
    Ok(RunFenceState::Running)
}

fn step_index_in_tx(
    tx: &rusqlite::Transaction<'_>,
    fence: &RunFence,
    step_id: &StepIdentity,
) -> Result<usize, DiscussionStoreError> {
    let index: Option<i64> = tx
        .query_row(
            "SELECT step_index FROM discussion_step_identities WHERE session_id = ?1 AND step_id = ?2",
            params![fence.session_id, step_id.0],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let Some(index) = index else {
        return Err(DiscussionStoreError::InvalidState);
    };
    usize::try_from(index).map_err(|_| DiscussionStoreError::CorruptDatabase)
}

fn write_step_progress_in_tx(
    tx: &rusqlite::Transaction<'_>,
    fence: &RunFence,
    step_index: usize,
    status: DiscussionStepStatus,
    active_step: Option<&DiscussionActiveStepWire>,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let steps_json: String = tx.query_row(
        "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1 AND run_generation = ?2 AND status = 'running'",
        params![fence.session_id, i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?],
        |row| row.get(0),
    )?;
    let mut steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
    let step = steps
        .get_mut(step_index)
        .ok_or(DiscussionStoreError::CorruptDatabase)?;
    if step.status == DiscussionStepStatus::Completed {
        return Err(DiscussionStoreError::InvalidState);
    }
    if let Some(active) = active_step
        && (active.step_index != step_index
            || active.role != step.role
            || active.label != step.short_label
            || active.title != step.title
            || active.round != step.round)
    {
        return Err(DiscussionStoreError::InvalidState);
    }
    step.status = status;
    let step_round = i64::from(step.round);
    let changed = tx.execute(
        r"
        UPDATE discussion_sessions
        SET round_counter = MAX(round_counter, ?7),
            steps_json = ?1, active_step_json = ?2, step_started_at_ms = ?3,
            updated_at_ms = ?4, revision = revision + 1
        WHERE session_id = ?5 AND run_generation = ?6 AND status = 'running'
        ",
        params![
            serde_json::to_string(&steps)?,
            active_step.map(serde_json::to_string).transpose()?,
            now_ms,
            now_ms,
            fence.session_id,
            i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?,
            step_round,
        ],
    )?;
    if changed != 1 {
        return Err(DiscussionStoreError::StaleRunFence);
    }
    Ok(())
}

fn sanitize_draft(raw: &str) -> Option<String> {
    let masked = mask_draft_secrets(raw);
    let cleaned = sanitize_live_text_preview(Some(&masked))?;
    let end = cleaned
        .char_indices()
        .take_while(|(index, ch)| index + ch.len_utf8() <= MAX_DRAFT_BYTES)
        .map(|(index, ch)| index + ch.len_utf8())
        .last()
        .unwrap_or(0);
    let value = cleaned[..end].trim().to_owned();
    (value.chars().any(char::is_alphanumeric)).then_some(value)
}

fn mask_draft_secrets(raw: &str) -> String {
    let mut masked_lines = Vec::new();
    for line in raw.lines() {
        let lower = line.to_ascii_lowercase();
        let credential_markers = [
            "authorization:",
            "bearer ",
            "api_key",
            "apikey",
            "access_token",
            "refresh_token",
            "client_secret",
            "password",
            "private_key",
            "secret",
            "token",
        ];
        if credential_markers
            .iter()
            .any(|marker| lower.contains(marker))
        {
            let prefix_len = line
                .char_indices()
                .find_map(|(index, ch)| matches!(ch, ':' | '=').then_some(index + ch.len_utf8()))
                .unwrap_or_else(|| {
                    line.chars()
                        .take_while(|ch| !ch.is_whitespace())
                        .map(char::len_utf8)
                        .sum()
                });
            masked_lines.push(format!("{} [masked]", &line[..prefix_len.min(line.len())]));
            continue;
        }
        masked_lines.push(mask_prefixed_tokens(line));
    }
    masked_lines.join("\n")
}

fn mask_prefixed_tokens(line: &str) -> String {
    const PREFIXES: [&str; 5] = ["sk-", "ghp_", "github_pat_", "xoxb-", "xoxp-"];
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while !rest.is_empty() {
        let lower_rest = rest.to_ascii_lowercase();
        let next = PREFIXES
            .iter()
            .filter_map(|prefix| lower_rest.find(prefix).map(|index| (index, *prefix)))
            .min_by_key(|(index, _)| *index);
        let Some((start, prefix)) = next else {
            out.push_str(rest);
            break;
        };
        out.push_str(&rest[..start]);
        let secret_start = start + prefix.len();
        let secret_end = rest[secret_start..]
            .char_indices()
            .find_map(|(index, ch)| {
                matches!(ch, ' ' | '\t' | '\r' | '\n' | '"' | '\'' | ',' | ';' | ')')
                    .then_some(secret_start + index)
            })
            .unwrap_or(rest.len());
        out.push_str(prefix);
        out.push_str("[masked]");
        rest = &rest[secret_end..];
    }
    out
}

#[cfg(test)]
fn apply_progress_update_in_tx(
    tx: &rusqlite::Transaction<'_>,
    update: &ProgressUpdateParams<'_>,
) -> Result<usize, DiscussionStoreError> {
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM discussion_sessions WHERE session_id = ?1)",
        params![update.session_id],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(0);
    }
    sync_step_identity_rows_in_tx(tx, update.session_id, update.steps, None)?;
    let active_step_json = update.active_step.map(serde_json::to_string).transpose()?;
    let quota_role = update.quota_exhausted_role.map(participant_role_to_str);
    let changed = tx.execute(
        r"
        UPDATE discussion_sessions
        SET status = ?1,
            round_counter = ?2,
            max_rounds = ?3,
            steps_json = ?4,
            active_step_json = ?5,
            unavailable_message = ?6,
            quota_exhausted_role = ?7,
            stopped_by_user = ?8,
            step_started_at_ms = ?9,
            updated_at_ms = ?10,
            revision = revision + 1
        WHERE session_id = ?11
        ",
        params![
            status_to_str(update.status),
            i64::from(update.round_counter),
            i64::from(update.max_rounds),
            serde_json::to_string(update.steps)?,
            active_step_json,
            update.unavailable_message,
            quota_role,
            i64::from(update.stopped_by_user),
            update.step_started_at_ms,
            update.now_ms,
            update.session_id,
        ],
    )?;
    Ok(changed)
}

fn checkpoint_wal_passive(conn: &Connection) {
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
}

fn ensure_safe_dir(path: &Path) -> Result<(), DiscussionStoreError> {
    if path.as_os_str().is_empty() {
        return Err(DiscussionStoreError::InvalidPath);
    }
    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(DiscussionStoreError::InvalidPath);
        }
    } else {
        fs::create_dir_all(path).map_err(|_| DiscussionStoreError::InvalidPath)?;
    }
    Ok(())
}

fn ensure_not_symlink(path: &Path) -> Result<(), DiscussionStoreError> {
    if let Ok(meta) = fs::symlink_metadata(path)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        return Err(DiscussionStoreError::InvalidPath);
    }
    Ok(())
}

fn configure_connection(conn: &mut Connection, now_ms: i64) -> Result<(), DiscussionStoreError> {
    conn.execute_batch(
        "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;",
    )?;
    let app_id: i32 = conn.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let user_ver: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    match (app_id, user_ver) {
        (0, 0) => init_fresh_schema(conn)?,
        (APPLICATION_ID, 1..=3) => {
            migrate_to_v4(conn)?;
            ensure_v5_schema(conn)?;
            ensure_v6_schema(conn)?;
            ensure_v7_schema(conn)?;
            ensure_v8_schema(conn, now_ms)?;
        }
        (APPLICATION_ID, 4 | 5) => {
            ensure_v5_schema(conn)?;
            ensure_v6_schema(conn)?;
            ensure_v7_schema(conn)?;
            ensure_v8_schema(conn, now_ms)?;
        }
        (APPLICATION_ID, 6) => {
            ensure_v6_schema(conn)?;
            ensure_v7_schema(conn)?;
            ensure_v8_schema(conn, now_ms)?;
        }
        (APPLICATION_ID, 7) => {
            ensure_v7_schema(conn)?;
            ensure_v8_schema(conn, now_ms)?;
        }
        (APPLICATION_ID, SCHEMA_VERSION) => {}
        _ => return Err(DiscussionStoreError::CorruptDatabase),
    }

    reconcile_interrupted_sessions(conn, now_ms)
}

fn execute_schema_batch(conn: &Connection, sql: &str) -> Result<(), DiscussionStoreError> {
    if let Err(err) = conn.execute_batch(sql) {
        let _ = conn.execute_batch("ROLLBACK;");
        return Err(err.into());
    }
    Ok(())
}

fn v4_tables_ddl() -> &'static str {
    r"
    CREATE TABLE IF NOT EXISTS discussion_epoch_completions (
        session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
        epoch_number INTEGER NOT NULL,
        conclusion_turn_seq INTEGER NOT NULL,
        ended_at_ms INTEGER NOT NULL,
        termination_reason TEXT NOT NULL,
        consensus_outcome TEXT NOT NULL,
        has_concrete_disagreement INTEGER NOT NULL,
        summary_headline TEXT NOT NULL,
        PRIMARY KEY (session_id, epoch_number)
    );
    CREATE TABLE IF NOT EXISTS discussion_interventions (
        session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        request_id TEXT NOT NULL,
        text TEXT NOT NULL,
        assigned_epoch INTEGER NOT NULL,
        disposition TEXT NOT NULL,
        committed_at_ms INTEGER NOT NULL,
        summary_headline TEXT NOT NULL,
        consumed_at_ms INTEGER NULL,
        consumed_turn_seq INTEGER NULL,
        UNIQUE (session_id, request_id)
    );
    CREATE INDEX IF NOT EXISTS idx_discussion_interventions_pending
        ON discussion_interventions (session_id, disposition, consumed_at_ms, seq);
    CREATE TABLE IF NOT EXISTS discussion_plan_history (
        session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
        plan_id TEXT PRIMARY KEY,
        plan_title TEXT NOT NULL,
        plan_prompt TEXT NOT NULL,
        recommended_mode TEXT NOT NULL,
        moderator_model TEXT NOT NULL,
        cited_paths_json TEXT NOT NULL,
        generated_at_ms INTEGER NOT NULL,
        launches_json TEXT NOT NULL DEFAULT '[]'
    );
    CREATE INDEX IF NOT EXISTS idx_discussion_plan_history_session
        ON discussion_plan_history (session_id, generated_at_ms DESC);
    "
}

fn v5_tables_ddl() -> &'static str {
    r"
    CREATE TABLE IF NOT EXISTS discussion_step_identities (
        session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
        step_id TEXT NOT NULL,
        step_index INTEGER NULL,
        PRIMARY KEY (session_id, step_id),
        UNIQUE (session_id, step_index)
    );
    CREATE TABLE IF NOT EXISTS discussion_step_attempts (
        session_id TEXT NOT NULL,
        step_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        runner_instance_id TEXT NOT NULL,
        run_generation INTEGER NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('registered', 'unknown', 'no_dispatch', 'reaped', 'completed')),
        draft_text TEXT NULL,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        PRIMARY KEY (session_id, step_id, run_id),
        FOREIGN KEY (session_id, step_id)
            REFERENCES discussion_step_identities(session_id, step_id) ON DELETE CASCADE
    );
    CREATE UNIQUE INDEX IF NOT EXISTS idx_discussion_step_attempts_unresolved
        ON discussion_step_attempts (session_id, step_id)
        WHERE state IN ('registered', 'unknown');
    CREATE INDEX IF NOT EXISTS idx_discussion_step_attempts_drafts
        ON discussion_step_attempts (session_id, step_id, updated_at_ms DESC)
        WHERE draft_text IS NOT NULL;
    CREATE UNIQUE INDEX IF NOT EXISTS idx_discussion_turns_confirmed_step
        ON discussion_turns (session_id, step_id)
        WHERE step_id IS NOT NULL AND role != 'human';
    "
}

fn v6_tables_ddl() -> &'static str {
    r"
    CREATE TABLE IF NOT EXISTS discussion_moderator_prompts (
        prompt_id TEXT PRIMARY KEY,
        display_name TEXT NOT NULL,
        description TEXT NOT NULL,
        protocol_kind TEXT NOT NULL,
        instructions TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        updated_at_ms INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS discussion_assistant_attempts (
        reservation_id TEXT PRIMARY KEY,
        session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
        run_generation INTEGER NOT NULL,
        phase_id TEXT NOT NULL,
        participant_id TEXT NOT NULL,
        step_id TEXT NOT NULL,
        assistant_index INTEGER NOT NULL,
        run_id TEXT NOT NULL,
        input_sha256 TEXT NOT NULL,
        state TEXT NOT NULL,
        settled INTEGER NOT NULL DEFAULT 0,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_discussion_assistant_attempts_session
        ON discussion_assistant_attempts (session_id, run_generation);
    "
}

fn v8_tables_ddl() -> &'static str {
    r"
    CREATE TABLE IF NOT EXISTS discussion_prompt_bundles (
        bundle_sha256 TEXT PRIMARY KEY,
        bundle_json TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL
    );
    "
}

#[allow(clippy::too_many_lines)]
fn ensure_v6_schema(conn: &mut Connection) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "spec_revision",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_column_in_tx(&tx, "discussion_sessions", "spec_json", "TEXT NULL")?;
    ensure_column_in_tx(&tx, "discussion_sessions", "current_phase", "TEXT NULL")?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "current_baseline_json",
        "TEXT NULL",
    )?;
    ensure_column_in_tx(&tx, "discussion_sessions", "budget_json", "TEXT NULL")?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "issues_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "phase_plans_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "resolution_drafts_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "final_stances_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "participant_failures_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(&tx, "discussion_sessions", "outcome_axes_json", "TEXT NULL")?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "epoch_archives_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(&tx, "discussion_sessions", "pause_reason", "TEXT NULL")?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "turn_attributions_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "step_attributions_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "assistant_receipts_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "image_paths_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "enable_ui_mockups",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_interventions",
        "kind",
        "TEXT NOT NULL DEFAULT 'general'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_interventions",
        "premise_override_mode",
        "TEXT NOT NULL DEFAULT 'after_current_phase'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_interventions",
        "lifecycle",
        "TEXT NOT NULL DEFAULT 'accepted'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_interventions",
        "expected_boundary",
        "TEXT NULL",
    )?;
    tx.execute_batch(v6_tables_ddl())?;
    tx.pragma_update(None, "user_version", 6)?;
    tx.commit()?;
    Ok(())
}

fn ensure_v7_schema(conn: &mut Connection) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "intervention_admission_closed",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_column_in_tx(&tx, "discussion_sessions", "round1_mode", "TEXT NULL")?;
    ensure_column_in_tx(
        &tx,
        "discussion_interventions",
        "request_fingerprint",
        "TEXT NULL",
    )?;
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_discussion_completion_cursor ON discussion_epoch_completions (ended_at_ms DESC, session_id DESC, epoch_number DESC);",
    )?;
    let legacy_interventions = {
        let mut stmt = tx.prepare(
            "SELECT i.session_id, i.request_id, i.text, i.kind, i.premise_override_mode FROM discussion_interventions i JOIN discussion_sessions s ON s.session_id = i.session_id WHERE i.request_fingerprint IS NULL AND s.image_paths_json = '[]'",
        )?;
        stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let no_attachments: Vec<String> = Vec::new();
    for (session_id, request_id, text, kind, mode) in legacy_interventions {
        if !matches!(kind.as_str(), "general" | "premise_override")
            || !matches!(
                mode.as_str(),
                "after_current_phase" | "restart_phase_immediately"
            )
        {
            continue;
        }
        let fingerprint = intervention_request_fingerprint_components(
            text.trim(),
            &kind,
            &mode,
            &no_attachments,
        )?;
        tx.execute(
            "UPDATE discussion_interventions SET request_fingerprint = ?1 WHERE session_id = ?2 AND request_id = ?3 AND request_fingerprint IS NULL",
            params![fingerprint, session_id, request_id],
        )?;
    }
    tx.pragma_update(None, "user_version", 7)?;
    tx.commit()?;
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn ensure_v8_schema(conn: &mut Connection, now_ms: i64) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch("DROP TABLE IF EXISTS discussion_private_assistant_briefs;")?;
    tx.execute_batch(v8_tables_ddl())?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "prompt_bundle_sha256",
        "TEXT NULL REFERENCES discussion_prompt_bundles(bundle_sha256)",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "prompt_bundle_meta_json",
        "TEXT NULL",
    )?;

    if table_has_column_in_tx(&tx, "discussion_sessions", "prompt_bundle_json")? {
        let rows: Vec<(String, String, i64)> = {
            let mut stmt = tx.prepare(
                "SELECT session_id, prompt_bundle_json, created_at_ms FROM discussion_sessions WHERE prompt_bundle_json IS NOT NULL",
            )?;
            stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                .collect::<Result<Vec<_>, _>>()?
        };
        for (session_id, raw_json, created_at_ms) in rows {
            let bundle_created_at = if created_at_ms > 0 {
                created_at_ms
            } else {
                now_ms
            };
            if let Ok(bundle) =
                serde_json::from_str::<super::wire::DiscussionFrozenPromptBundle>(&raw_json)
                && !bundle.bundle_sha256.trim().is_empty()
                && super::wire::compute_prompt_bundle_sha256(&bundle) == bundle.bundle_sha256
            {
                let (bundle_sha256, meta_json) =
                    store_prompt_bundle_in_tx(&tx, &bundle, bundle_created_at)?;
                tx.execute(
                    "UPDATE discussion_sessions SET prompt_bundle_sha256 = ?1, prompt_bundle_meta_json = ?2 WHERE session_id = ?3",
                    params![bundle_sha256, meta_json, session_id],
                )?;
            } else {
                let corrupt_key = format!("corrupt:{}", sha256_hex(&raw_json));
                tx.execute(
                    "INSERT OR IGNORE INTO discussion_prompt_bundles (bundle_sha256, bundle_json, created_at_ms) VALUES (?1, ?2, ?3)",
                    params![corrupt_key, raw_json, bundle_created_at],
                )?;
                tx.execute(
                    "UPDATE discussion_sessions SET prompt_bundle_sha256 = ?1, prompt_bundle_meta_json = NULL WHERE session_id = ?2",
                    params![corrupt_key, session_id],
                )?;
            }
        }
        tx.execute_batch("ALTER TABLE discussion_sessions DROP COLUMN prompt_bundle_json;")?;
    }

    let attr_rows: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT session_id, turn_attributions_json FROM discussion_sessions WHERE turn_attributions_json != '[]'",
        )?;
        stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };
    {
        let mut turns_stmt = tx.prepare(
            "SELECT turn_seq, text FROM discussion_turns WHERE session_id = ?1 ORDER BY turn_seq ASC",
        )?;
        for (session_id, raw_attrs) in attr_rows {
            let Ok(attrs) = serde_json::from_str::<Vec<DiscussionTurnAttributionWire>>(&raw_attrs)
            else {
                continue;
            };
            if !attrs.iter().any(|attr| attr.prose_text.is_some()) {
                continue;
            }
            let turn_text_by_seq: HashMap<u32, String> = {
                let mut map = HashMap::new();
                let mut rows = turns_stmt.query(params![session_id])?;
                while let Some(row) = rows.next()? {
                    let seq = u32_from_i64(row.get(0)?)?;
                    let text: String = row.get(1)?;
                    map.insert(seq, text);
                }
                map
            };
            let encoded = encode_turn_attributions_for_storage(&attrs, &turn_text_by_seq)?;
            if encoded != raw_attrs {
                tx.execute(
                    "UPDATE discussion_sessions SET turn_attributions_json = ?1 WHERE session_id = ?2",
                    params![encoded, session_id],
                )?;
            }
        }
    }

    tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    tx.commit()?;
    Ok(())
}

fn ensure_v5_schema(conn: &mut Connection) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "run_generation",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_column_in_tx(&tx, "discussion_turns", "step_id", "TEXT NULL")?;
    tx.execute_batch(v5_tables_ddl())?;
    backfill_step_identities_in_tx(&tx)?;
    tx.pragma_update(None, "user_version", 5)?;
    tx.commit()?;
    Ok(())
}

const FRESH_V8_CORE_TABLES_DDL: &str = r"
        CREATE TABLE discussion_sessions (
            session_id TEXT PRIMARY KEY,
            request_id TEXT NOT NULL,
            title TEXT NOT NULL,
            goal TEXT NOT NULL,
            preset_id TEXT NOT NULL,
            harness_version TEXT NOT NULL,
            status TEXT NOT NULL,
            workspace_id TEXT NULL,
            workspace_name TEXT NULL,
            workspace_path TEXT NULL,
            models_json TEXT NOT NULL,
            attached_skills_json TEXT NOT NULL,
            skill_instructions_json TEXT NOT NULL,
            enable_web_search INTEGER NOT NULL,
            round_counter INTEGER NOT NULL,
            max_rounds INTEGER NOT NULL,
            steps_json TEXT NOT NULL,
            active_step_json TEXT NULL,
            unavailable_message TEXT NULL,
            stopped_by_user INTEGER NOT NULL,
            favorite INTEGER NOT NULL,
            revision INTEGER NOT NULL,
            started_at_ms INTEGER NOT NULL,
            step_started_at_ms INTEGER NULL,
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL,
            personas_json TEXT NOT NULL DEFAULT '{}',
            parent_session_id TEXT NULL,
            forked_from_turn_seq INTEGER NULL,
            branch_label TEXT NULL,
            quota_exhausted_role TEXT NULL,
            adr_receipt_json TEXT NULL,
            compactions_json TEXT NOT NULL DEFAULT '[]',
            pending_extension_json TEXT NULL,
            last_cap_decision_rounds INTEGER NULL,
            run_generation INTEGER NOT NULL DEFAULT 0,
            spec_revision INTEGER NOT NULL DEFAULT 0,
            spec_json TEXT NULL,
            current_phase TEXT NULL,
            current_baseline_json TEXT NULL,
            budget_json TEXT NULL,
            issues_json TEXT NOT NULL DEFAULT '[]',
            phase_plans_json TEXT NOT NULL DEFAULT '[]',
            resolution_drafts_json TEXT NOT NULL DEFAULT '[]',
            final_stances_json TEXT NOT NULL DEFAULT '[]',
            participant_failures_json TEXT NOT NULL DEFAULT '[]',
            outcome_axes_json TEXT NULL,
            pause_reason TEXT NULL,
            turn_attributions_json TEXT NOT NULL DEFAULT '[]',
            step_attributions_json TEXT NOT NULL DEFAULT '[]',
            prompt_bundle_sha256 TEXT NULL REFERENCES discussion_prompt_bundles(bundle_sha256),
            prompt_bundle_meta_json TEXT NULL,
            assistant_receipts_json TEXT NOT NULL DEFAULT '[]',
            image_paths_json TEXT NOT NULL DEFAULT '[]',
            epoch_archives_json TEXT NOT NULL DEFAULT '[]',
            enable_ui_mockups INTEGER NOT NULL DEFAULT 0,
            intervention_admission_closed INTEGER NOT NULL DEFAULT 0,
            round1_mode TEXT NULL
        );
        CREATE INDEX idx_discussion_sessions_updated
            ON discussion_sessions (updated_at_ms DESC);
        CREATE INDEX idx_discussion_sessions_workspace
            ON discussion_sessions (workspace_id, updated_at_ms DESC);
        CREATE TABLE discussion_turns (
            session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
            turn_seq INTEGER NOT NULL,
            role TEXT NOT NULL,
            model TEXT NOT NULL,
            text TEXT NOT NULL,
            reasoning_summary TEXT NULL,
            job_id TEXT NOT NULL,
            round_index INTEGER NOT NULL,
            step_label TEXT NULL,
            is_steering INTEGER NOT NULL,
            events_json TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL,
            latency_ms INTEGER NULL,
            step_id TEXT NULL,
            PRIMARY KEY (session_id, turn_seq)
        );
        CREATE TABLE discussion_epoch_completions (
            session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
            epoch_number INTEGER NOT NULL,
            conclusion_turn_seq INTEGER NOT NULL,
            ended_at_ms INTEGER NOT NULL,
            termination_reason TEXT NOT NULL,
            consensus_outcome TEXT NOT NULL,
            has_concrete_disagreement INTEGER NOT NULL,
            summary_headline TEXT NOT NULL,
            PRIMARY KEY (session_id, epoch_number)
        );
        CREATE INDEX idx_discussion_completion_cursor
            ON discussion_epoch_completions (ended_at_ms DESC, session_id DESC, epoch_number DESC);
        CREATE TABLE discussion_interventions (
            session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id TEXT NOT NULL,
            text TEXT NOT NULL,
            assigned_epoch INTEGER NOT NULL,
            disposition TEXT NOT NULL,
            committed_at_ms INTEGER NOT NULL,
            summary_headline TEXT NOT NULL,
            consumed_at_ms INTEGER NULL,
            consumed_turn_seq INTEGER NULL,
            kind TEXT NOT NULL DEFAULT 'general',
            premise_override_mode TEXT NOT NULL DEFAULT 'after_current_phase',
            lifecycle TEXT NOT NULL DEFAULT 'accepted',
            expected_boundary TEXT NULL,
            request_fingerprint TEXT NULL,
            UNIQUE (session_id, request_id)
        );
        CREATE INDEX idx_discussion_interventions_pending
            ON discussion_interventions (session_id, disposition, consumed_at_ms, seq);
        CREATE TABLE discussion_plan_history (
            session_id TEXT NOT NULL REFERENCES discussion_sessions(session_id) ON DELETE CASCADE,
            plan_id TEXT PRIMARY KEY,
            plan_title TEXT NOT NULL,
            plan_prompt TEXT NOT NULL,
            recommended_mode TEXT NOT NULL,
            moderator_model TEXT NOT NULL,
            cited_paths_json TEXT NOT NULL,
            generated_at_ms INTEGER NOT NULL,
            launches_json TEXT NOT NULL DEFAULT '[]'
        );
        CREATE INDEX idx_discussion_plan_history_session
            ON discussion_plan_history (session_id, generated_at_ms DESC);
";

fn init_fresh_schema(conn: &Connection) -> Result<(), DiscussionStoreError> {
    let step_tables = v5_tables_ddl();
    let v6_tables = v6_tables_ddl();
    let v8_tables = v8_tables_ddl();
    let init_sql = format!(
        "BEGIN IMMEDIATE;\n{v8_tables}\n{FRESH_V8_CORE_TABLES_DDL}\n{step_tables}\n{v6_tables}\nPRAGMA application_id = {APPLICATION_ID};\nPRAGMA user_version = {SCHEMA_VERSION};\nCOMMIT;\n"
    );
    execute_schema_batch(conn, &init_sql)
}

fn migrate_to_v4(conn: &mut Connection) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "personas_json",
        "TEXT NOT NULL DEFAULT '{}'",
    )?;
    ensure_column_in_tx(&tx, "discussion_sessions", "parent_session_id", "TEXT NULL")?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "forked_from_turn_seq",
        "INTEGER NULL",
    )?;
    ensure_column_in_tx(&tx, "discussion_sessions", "branch_label", "TEXT NULL")?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "quota_exhausted_role",
        "TEXT NULL",
    )?;
    ensure_column_in_tx(&tx, "discussion_sessions", "adr_receipt_json", "TEXT NULL")?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "compactions_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "pending_extension_json",
        "TEXT NULL",
    )?;
    ensure_column_in_tx(
        &tx,
        "discussion_sessions",
        "last_cap_decision_rounds",
        "INTEGER NULL",
    )?;
    ensure_column_in_tx(&tx, "discussion_turns", "latency_ms", "INTEGER NULL")?;
    tx.execute_batch(v4_tables_ddl())?;
    tx.pragma_update(None, "user_version", 4)?;
    tx.commit()?;
    Ok(())
}

fn table_has_column_in_tx(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    column: &str,
) -> Result<bool, DiscussionStoreError> {
    let pragma_sql = format!("PRAGMA table_info({table})");
    let mut stmt = tx.prepare(&pragma_sql)?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn ensure_column_in_tx(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    column: &str,
    column_def: &str,
) -> Result<(), DiscussionStoreError> {
    if !table_has_column_in_tx(tx, table, column)? {
        let alter_sql = format!("ALTER TABLE {table} ADD COLUMN {column} {column_def}");
        tx.execute(&alter_sql, [])?;
    }
    Ok(())
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredPromptBundleContent {
    encoding_version: u32,
    bundle_version: String,
    assembler_version: u32,
    output_schema_version: u32,
    assets: Vec<super::wire::DiscussionPromptAssetSnapshot>,
    harness_snapshot: crate::discussion_harness::DiscussionHarnessResponse,
    timeouts_snapshot: super::wire::DiscussionTurnTimeoutsSnapshot,
    bundle_sha256: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StoredPromptBundleContentRef<'a> {
    encoding_version: u32,
    bundle_version: &'a str,
    assembler_version: u32,
    output_schema_version: u32,
    assets: &'a [super::wire::DiscussionPromptAssetSnapshot],
    harness_snapshot: &'a crate::discussion_harness::DiscussionHarnessResponse,
    timeouts_snapshot: super::wire::DiscussionTurnTimeoutsSnapshot,
    bundle_sha256: &'a str,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredPromptBundleSessionMeta {
    snapshot_id: String,
    #[serde(default)]
    parent_snapshot_id: Option<String>,
    #[serde(default)]
    bundle_upgraded_on_fork: bool,
    frozen_at_ms: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StoredPromptBundleSessionMetaRef<'a> {
    snapshot_id: &'a str,
    parent_snapshot_id: Option<&'a str>,
    bundle_upgraded_on_fork: bool,
    frozen_at_ms: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StoredTurnAttributionRef<'a> {
    turn_seq: u32,
    participant_id: &'a str,
    step_id: Option<&'a str>,
    phase_id: Option<&'a str>,
    baseline_id: Option<&'a str>,
    legacy_triad: bool,
    envelope_valid: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    prose_text: Option<&'a str>,
    format_repaired: bool,
}

fn can_reproduce_verified_prose(raw_text: &str, expected_prose: &str) -> bool {
    super::prompt::split_structured_trailer(raw_text)
        .is_ok_and(|(prose, _)| prose == expected_prose)
}

fn encode_turn_attributions_for_storage(
    attrs: &[DiscussionTurnAttributionWire],
    turn_text_by_seq: &HashMap<u32, String>,
) -> Result<String, serde_json::Error> {
    let compact: Vec<StoredTurnAttributionRef<'_>> = attrs
        .iter()
        .map(|attr| {
            let preserved_prose = attr.prose_text.as_deref().filter(|existing_prose| {
                !attr.envelope_valid
                    || !turn_text_by_seq
                        .get(&attr.turn_seq)
                        .is_some_and(|raw_text| {
                            can_reproduce_verified_prose(raw_text, existing_prose)
                        })
            });
            StoredTurnAttributionRef {
                turn_seq: attr.turn_seq,
                participant_id: &attr.participant_id,
                step_id: attr.step_id.as_deref(),
                phase_id: attr.phase_id.as_deref(),
                baseline_id: attr.baseline_id.as_deref(),
                legacy_triad: attr.legacy_triad,
                envelope_valid: attr.envelope_valid,
                prose_text: preserved_prose,
                format_repaired: attr.format_repaired,
            }
        })
        .collect();
    serde_json::to_string(&compact)
}

fn encode_turn_attributions_for_storage_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    attrs: &[DiscussionTurnAttributionWire],
) -> Result<String, DiscussionStoreError> {
    let turn_text_by_seq = if attrs
        .iter()
        .any(|attr| attr.envelope_valid && attr.prose_text.is_some())
    {
        let mut stmt = tx.prepare(
            "SELECT turn_seq, text FROM discussion_turns WHERE session_id = ?1 ORDER BY turn_seq ASC",
        )?;
        let mut map = HashMap::new();
        let mut rows = stmt.query(params![session_id])?;
        while let Some(row) = rows.next()? {
            let seq = u32_from_i64(row.get(0)?)?;
            let text: String = row.get(1)?;
            map.insert(seq, text);
        }
        map
    } else {
        HashMap::new()
    };
    Ok(encode_turn_attributions_for_storage(
        attrs,
        &turn_text_by_seq,
    )?)
}

fn rehydrated_prose_from_turn_text(raw_text: &str) -> String {
    if let Ok((prose, _)) = super::prompt::split_structured_trailer(raw_text) {
        return prose;
    }
    let mut offset = 0usize;
    for line in raw_text.split_inclusive('\n') {
        if line
            .trim_start()
            .starts_with(super::prompt::DISCUSSION_JSON_FENCE_OPEN)
        {
            return raw_text[..offset].trim_end().to_owned();
        }
        offset += line.len();
    }
    if let Some(idx) = raw_text.find(super::prompt::DISCUSSION_JSON_FENCE_OPEN) {
        return raw_text[..idx].trim_end().to_owned();
    }
    raw_text.to_owned()
}

fn rehydrate_turn_attribution_prose(
    turn_attributions: &mut [DiscussionTurnAttributionWire],
    turns: &[DiscussionTurnWire],
) {
    if !turn_attributions
        .iter()
        .any(|attr| attr.prose_text.is_none() && attr.envelope_valid)
    {
        return;
    }
    let turn_text_by_seq: HashMap<u32, &str> = turns
        .iter()
        .map(|turn| (turn.turn_seq, turn.text.as_str()))
        .collect();
    for attr in turn_attributions {
        if attr.prose_text.is_none()
            && attr.envelope_valid
            && let Some(raw_text) = turn_text_by_seq.get(&attr.turn_seq)
        {
            attr.prose_text = Some(rehydrated_prose_from_turn_text(raw_text));
        }
    }
}

fn store_prompt_bundle_in_tx(
    tx: &rusqlite::Transaction<'_>,
    bundle: &super::wire::DiscussionFrozenPromptBundle,
    now_ms: i64,
) -> Result<(String, String), DiscussionStoreError> {
    if bundle.bundle_sha256.trim().is_empty()
        || super::wire::compute_prompt_bundle_sha256(bundle) != bundle.bundle_sha256
    {
        return Err(DiscussionStoreError::InvalidPromptBundleDigest);
    }
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM discussion_prompt_bundles WHERE bundle_sha256 = ?1)",
        params![bundle.bundle_sha256],
        |row| row.get(0),
    )?;
    if !exists {
        let content = StoredPromptBundleContentRef {
            encoding_version: bundle.encoding_version,
            bundle_version: &bundle.bundle_version,
            assembler_version: bundle.assembler_version,
            output_schema_version: bundle.output_schema_version,
            assets: &bundle.assets,
            harness_snapshot: &bundle.harness_snapshot,
            timeouts_snapshot: bundle.timeouts_snapshot,
            bundle_sha256: &bundle.bundle_sha256,
        };
        let content_json = serde_json::to_string(&content)?;
        tx.execute(
            "INSERT INTO discussion_prompt_bundles (bundle_sha256, bundle_json, created_at_ms) VALUES (?1, ?2, ?3)",
            params![bundle.bundle_sha256, content_json, now_ms],
        )?;
    }
    let meta = StoredPromptBundleSessionMetaRef {
        snapshot_id: &bundle.snapshot_id,
        parent_snapshot_id: bundle.parent_snapshot_id.as_deref(),
        bundle_upgraded_on_fork: bundle.bundle_upgraded_on_fork,
        frozen_at_ms: bundle.frozen_at_ms,
    };
    let meta_json = serde_json::to_string(&meta)?;
    Ok((bundle.bundle_sha256.clone(), meta_json))
}

fn decode_prompt_bundle_state(
    prompt_bundle_sha256: Option<&str>,
    prompt_bundle_meta_json: Option<&str>,
    bundle_json: Option<&str>,
) -> super::wire::StoredPromptBundleState {
    let Some(ref_sha) = prompt_bundle_sha256 else {
        return super::wire::StoredPromptBundleState::LegacyAbsent;
    };
    let Some(raw_bundle) = bundle_json else {
        return super::wire::StoredPromptBundleState::Corrupt(
            "Saved session prompt snapshot is missing from bundle store; fork to a new branch instead.",
        );
    };
    let bundle = if let Some(meta_raw) = prompt_bundle_meta_json {
        let (Ok(content), Ok(meta)) = (
            serde_json::from_str::<StoredPromptBundleContent>(raw_bundle),
            serde_json::from_str::<StoredPromptBundleSessionMeta>(meta_raw),
        ) else {
            return super::wire::StoredPromptBundleState::Corrupt(
                "Saved session prompt snapshot JSON is malformed; fork to a new branch instead.",
            );
        };
        super::wire::DiscussionFrozenPromptBundle {
            encoding_version: content.encoding_version,
            snapshot_id: meta.snapshot_id,
            bundle_version: content.bundle_version,
            assembler_version: content.assembler_version,
            output_schema_version: content.output_schema_version,
            assets: content.assets,
            harness_snapshot: content.harness_snapshot,
            timeouts_snapshot: content.timeouts_snapshot,
            parent_snapshot_id: meta.parent_snapshot_id,
            bundle_upgraded_on_fork: meta.bundle_upgraded_on_fork,
            frozen_at_ms: meta.frozen_at_ms,
            bundle_sha256: content.bundle_sha256,
        }
    } else {
        let Ok(full) =
            serde_json::from_str::<super::wire::DiscussionFrozenPromptBundle>(raw_bundle)
        else {
            return super::wire::StoredPromptBundleState::Corrupt(
                "Saved session prompt snapshot JSON is malformed; fork to a new branch instead.",
            );
        };
        full
    };
    if bundle.bundle_sha256 != ref_sha {
        return super::wire::StoredPromptBundleState::Corrupt(
            "Saved session prompt bundle digest verification failed; fork to a new branch instead.",
        );
    }
    bundle.verify()
}

fn step_identity_matches(left: &DiscussionStepWire, right: &DiscussionStepWire) -> bool {
    left.round == right.round
        && left.role == right.role
        && left.opening == right.opening
        && left.blind_parallel == right.blind_parallel
        && left.convergence_gate == right.convergence_gate
        && left.is_steering == right.is_steering
        && left.short_label == right.short_label
        && left.title == right.title
}

#[allow(clippy::too_many_lines)]
fn sync_step_identity_rows_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    steps: &[DiscussionStepWire],
    parent_session_id: Option<&str>,
) -> Result<Vec<StepIdentity>, DiscussionStoreError> {
    let old_steps_json: Option<String> = tx
        .query_row(
            "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1",
            params![session_id],
            |row| row.get(0),
        )
        .optional()?;
    let old_steps = old_steps_json
        .as_deref()
        .map(serde_json::from_str::<Vec<DiscussionStepWire>>)
        .transpose()?
        .unwrap_or_default();
    let mut old_ids = Vec::new();
    {
        let mut stmt = tx.prepare(
            "SELECT step_index, step_id FROM discussion_step_identities WHERE session_id = ?1 AND step_index IS NOT NULL ORDER BY step_index",
        )?;
        let mut rows = stmt.query(params![session_id])?;
        while let Some(row) = rows.next()? {
            let index = usize::try_from(row.get::<_, i64>(0)?)
                .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
            old_ids.push((index, StepIdentity(row.get(1)?)));
        }
    }

    let mut parent_steps = Vec::new();
    if let Some(parent_session_id) = parent_session_id {
        let parent_json: Option<String> = tx
            .query_row(
                "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1",
                params![parent_session_id],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(parent_json) = parent_json {
            let parent_wire_steps: Vec<DiscussionStepWire> = serde_json::from_str(&parent_json)?;
            let mut stmt = tx.prepare(
                "SELECT step_index, step_id FROM discussion_step_identities WHERE session_id = ?1 AND step_index IS NOT NULL ORDER BY step_index",
            )?;
            let mut rows = stmt.query(params![parent_session_id])?;
            while let Some(row) = rows.next()? {
                let index = usize::try_from(row.get::<_, i64>(0)?)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
                if let Some(step) = parent_wire_steps.get(index) {
                    parent_steps.push((step.clone(), StepIdentity(row.get(1)?)));
                }
            }
        }
    }

    let mut assigned = vec![None; steps.len()];
    let mut used_old = vec![false; old_steps.len()];
    for (new_index, new_step) in steps.iter().enumerate() {
        let exact = old_ids
            .iter()
            .find(|(index, _)| *index == new_index)
            .filter(|_| {
                old_steps
                    .get(new_index)
                    .is_some_and(|old| step_identity_matches(old, new_step))
            })
            .map(|(index, _)| *index);
        let matched = exact.or_else(|| {
            old_steps
                .iter()
                .enumerate()
                .find_map(|(old_index, old_step)| {
                    (!used_old.get(old_index).copied().unwrap_or(true)
                        && step_identity_matches(old_step, new_step))
                    .then_some(old_index)
                })
        });
        if let Some(old_index) = matched
            && let Some((_, id)) = old_ids.iter().find(|(index, _)| *index == old_index)
        {
            assigned[new_index] = Some(id.clone());
            used_old[old_index] = true;
        }
    }

    let mut used_parent = vec![false; parent_steps.len()];
    for (new_index, new_step) in steps.iter().enumerate() {
        if assigned[new_index].is_some() {
            continue;
        }
        let parent_match = parent_steps
            .iter()
            .enumerate()
            .find_map(|(index, (old, id))| {
                (!used_parent[index]
                    && step_identity_matches(old, new_step)
                    && !assigned
                        .iter()
                        .flatten()
                        .any(|assigned_id| assigned_id == id))
                .then_some((index, id.clone()))
            });
        if let Some((parent_index, id)) = parent_match {
            used_parent[parent_index] = true;
            assigned[new_index] = Some(id);
        }
    }

    // Move existing indices out of the nonnegative range before assigning the new ordering.
    tx.execute(
        "UPDATE discussion_step_identities SET step_index = -step_index - 1 WHERE session_id = ?1 AND step_index IS NOT NULL",
        params![session_id],
    )?;
    let mut identities = Vec::with_capacity(steps.len());
    for (index, maybe_id) in assigned.into_iter().enumerate() {
        let id = maybe_id.unwrap_or_else(|| StepIdentity(format!("step-{}", uuid::Uuid::now_v7())));
        tx.execute(
            r"
            INSERT INTO discussion_step_identities (session_id, step_id, step_index)
            VALUES (?1, ?2, ?3)
            ON CONFLICT(session_id, step_id) DO UPDATE SET step_index = excluded.step_index
            ",
            params![
                session_id,
                id.0,
                i64::try_from(index).map_err(|_| DiscussionStoreError::CorruptDatabase)?
            ],
        )?;
        identities.push(id);
    }
    tx.execute(
        "UPDATE discussion_step_identities SET step_index = NULL WHERE session_id = ?1 AND step_index < 0",
        params![session_id],
    )?;
    Ok(identities)
}

fn copied_turn_step_id_in_tx(
    tx: &rusqlite::Transaction<'_>,
    parent_session_id: &str,
    child_session_id: &str,
    turn: &DiscussionTurnWire,
) -> Result<Option<StepIdentity>, DiscussionStoreError> {
    if turn.role == DiscussionRole::Human {
        return Ok(None);
    }
    let parent_step_id: Option<String> = tx
        .query_row(
            "SELECT step_id FROM discussion_turns WHERE session_id = ?1 AND turn_seq = ?2",
            params![parent_session_id, i64::from(turn.turn_seq)],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let Some(parent_step_id) = parent_step_id else {
        return Err(DiscussionStoreError::UnattributedLegacyTurns);
    };
    let child_has_step: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM discussion_step_identities WHERE session_id = ?1 AND step_id = ?2 AND step_index IS NOT NULL)",
        params![child_session_id, parent_step_id],
        |row| row.get(0),
    )?;
    if !child_has_step {
        return Err(DiscussionStoreError::InvalidState);
    }
    Ok(Some(StepIdentity(parent_step_id)))
}

fn rebuild_fork_steps_in_tx(
    tx: &rusqlite::Transaction<'_>,
    fork: &ForkSessionRecord<'_>,
) -> Result<Vec<DiscussionStepWire>, DiscussionStoreError> {
    let parent_steps_json: String = tx.query_row(
        "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1",
        params![fork.parent_session_id],
        |row| row.get(0),
    )?;
    let parent_steps: Vec<DiscussionStepWire> = serde_json::from_str(&parent_steps_json)?;
    let mut parent_ids = vec![None; parent_steps.len()];
    {
        let mut stmt = tx.prepare(
            "SELECT step_index, step_id FROM discussion_step_identities WHERE session_id = ?1 AND step_index IS NOT NULL ORDER BY step_index",
        )?;
        let mut rows = stmt.query(params![fork.parent_session_id])?;
        while let Some(row) = rows.next()? {
            let index = usize::try_from(row.get::<_, i64>(0)?)
                .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
            let Some(slot) = parent_ids.get_mut(index) else {
                return Err(DiscussionStoreError::CorruptDatabase);
            };
            *slot = Some(row.get::<_, String>(1)?);
        }
    }

    let mut confirmed_ids = std::collections::HashSet::new();
    let mut last_selected_index = None;
    for turn in fork.copied_turns {
        if turn.role == DiscussionRole::Human {
            continue;
        }
        if turn.turn_seq > fork.forked_from_turn_seq {
            return Err(DiscussionStoreError::InvalidState);
        }
        let step_id: Option<String> = tx
            .query_row(
                "SELECT step_id FROM discussion_turns WHERE session_id = ?1 AND turn_seq = ?2",
                params![fork.parent_session_id, i64::from(turn.turn_seq)],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        let Some(step_id) = step_id else {
            return Err(DiscussionStoreError::UnattributedLegacyTurns);
        };
        let Some(index) = parent_ids
            .iter()
            .position(|candidate| candidate.as_deref() == Some(&step_id))
        else {
            return Err(DiscussionStoreError::InvalidState);
        };
        let step = parent_steps
            .get(index)
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        if DiscussionRole::from(step.role) != turn.role {
            return Err(DiscussionStoreError::InvalidState);
        }
        confirmed_ids.insert(step_id);
        last_selected_index =
            Some(last_selected_index.map_or(index, |current: usize| current.max(index)));
    }

    let mut fork_steps = Vec::new();
    if let Some(last_index) = last_selected_index {
        for (index, (mut step, maybe_id)) in parent_steps
            .iter()
            .cloned()
            .zip(parent_ids)
            .take(last_index + 1)
            .enumerate()
        {
            let step_id = maybe_id.ok_or(DiscussionStoreError::CorruptDatabase)?;
            step.step_index = index;
            step.status = if confirmed_ids.contains(&step_id) {
                DiscussionStepStatus::Completed
            } else {
                DiscussionStepStatus::Pending
            };
            fork_steps.push(step);
        }
    }

    if fork.status == DiscussionStatus::Running {
        for mut step in fork
            .steps
            .iter()
            .filter(|candidate| {
                !parent_steps
                    .iter()
                    .any(|parent| step_identity_matches(parent, candidate))
            })
            .cloned()
        {
            step.step_index = fork_steps.len();
            step.status = DiscussionStepStatus::Pending;
            fork_steps.push(step);
        }
    }
    Ok(fork_steps)
}

fn backfill_step_identities_in_tx(
    tx: &rusqlite::Transaction<'_>,
) -> Result<(), DiscussionStoreError> {
    let sessions: Vec<(String, String)> = {
        let mut stmt = tx.prepare("SELECT session_id, steps_json FROM discussion_sessions")?;
        let mut rows = stmt.query([])?;
        let mut values = Vec::new();
        while let Some(row) = rows.next()? {
            values.push((row.get(0)?, row.get(1)?));
        }
        values
    };
    for (session_id, steps_json) in &sessions {
        let steps: Vec<DiscussionStepWire> = serde_json::from_str(steps_json)?;
        sync_step_identity_rows_in_tx(tx, session_id, &steps, None)?;
    }

    for (session_id, _) in sessions {
        let steps_json: String = tx.query_row(
            "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1",
            params![session_id],
            |row| row.get(0),
        )?;
        let steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
        let turns: Vec<(i64, String, i64, Option<String>)> = {
            let mut stmt = tx.prepare(
                "SELECT turn_seq, role, round_index, step_label FROM discussion_turns WHERE session_id = ?1 AND step_id IS NULL AND role != 'human' ORDER BY turn_seq",
            )?;
            let mut rows = stmt.query(params![session_id])?;
            let mut values = Vec::new();
            while let Some(row) = rows.next()? {
                values.push((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?));
            }
            values
        };
        let candidates: Vec<Vec<usize>> = turns
            .iter()
            .map(|(_, role, round, label)| {
                steps
                    .iter()
                    .enumerate()
                    .filter_map(|(index, step)| {
                        (role_to_str(DiscussionRole::from(step.role)) == role
                            && i64::from(step.round) == *round
                            && label.as_deref() == Some(step.short_label.as_str()))
                        .then_some(index)
                    })
                    .collect()
            })
            .collect();
        let mut candidate_counts = std::collections::HashMap::<usize, usize>::new();
        for possible in &candidates {
            if let [index] = possible.as_slice() {
                *candidate_counts.entry(*index).or_default() += 1;
            }
        }
        let mut already_attributed: std::collections::HashSet<String> = {
            let mut stmt = tx.prepare(
                "SELECT step_id FROM discussion_turns WHERE session_id = ?1 AND step_id IS NOT NULL AND role != 'human'",
            )?;
            let mut rows = stmt.query(params![session_id])?;
            let mut values = std::collections::HashSet::new();
            while let Some(row) = rows.next()? {
                values.insert(row.get(0)?);
            }
            values
        };
        for ((turn_seq, _, _, _), possible) in turns.iter().zip(candidates) {
            let [index] = possible.as_slice() else {
                continue;
            };
            if candidate_counts.get(index) != Some(&1) {
                continue;
            }
            let Some((step_id,)) = tx
                .query_row(
                    "SELECT step_id FROM discussion_step_identities WHERE session_id = ?1 AND step_index = ?2",
                    params![session_id, i64::try_from(*index).map_err(|_| DiscussionStoreError::CorruptDatabase)?],
                    |row| Ok((row.get::<_, String>(0)?,)),
                )
                .optional()?
            else {
                return Err(DiscussionStoreError::CorruptDatabase);
            };
            if already_attributed.contains(&step_id) {
                continue;
            }
            let changed = tx.execute(
                "UPDATE discussion_turns SET step_id = ?1 WHERE session_id = ?2 AND turn_seq = ?3 AND step_id IS NULL",
                params![step_id, session_id, turn_seq],
            )?;
            if changed == 1 {
                already_attributed.insert(step_id);
            }
        }
    }
    Ok(())
}

fn settle_interrupted_run_artifacts_in_tx(
    tx: &rusqlite::Transaction<'_>,
    fence: &RunFence,
    reason: &str,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let run_generation =
        i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?;
    tx.execute(
        "UPDATE discussion_step_attempts SET state = 'unknown', updated_at_ms = ?1 WHERE session_id = ?2 AND run_generation = ?3 AND state = 'registered'",
        params![now_ms, fence.session_id, run_generation],
    )?;
    tx.execute(
        "UPDATE discussion_assistant_attempts SET state = 'interrupted', settled = 1, updated_at_ms = ?1 WHERE session_id = ?2 AND run_generation = ?3 AND settled = 0",
        params![now_ms, fence.session_id, run_generation],
    )?;

    let receipts_raw: String = tx.query_row(
        "SELECT assistant_receipts_json FROM discussion_sessions WHERE session_id = ?1 AND run_generation = ?2",
        params![fence.session_id, run_generation],
        |row| row.get(0),
    )?;
    let (mut receipts, mut changed): (Vec<super::wire::DiscussionAssistantReceiptWire>, bool) =
        match serde_json::from_str(&receipts_raw) {
            Ok(receipts) => (receipts, false),
            Err(_) => (Vec::new(), true),
        };
    for receipt in &mut receipts {
        if receipt.status == super::wire::DiscussionAssistantRunStatus::Running {
            receipt.status = super::wire::DiscussionAssistantRunStatus::Failed;
            receipt.reason_code = Some(reason.to_owned());
            receipt.budget_settled = true;
            receipt.updated_at_ms = now_ms;
            changed = true;
        }
    }
    if changed {
        // The enclosing run exit advances session revision/time once; receipt bookkeeping alone
        // must not advance either value.
        tx.execute(
            "UPDATE discussion_sessions SET assistant_receipts_json = ?1 WHERE session_id = ?2 AND run_generation = ?3",
            params![serde_json::to_string(&receipts)?, fence.session_id, run_generation],
        )?;
    }
    Ok(())
}

fn reconcile_interrupted_run_in_tx(
    tx: &rusqlite::Transaction<'_>,
    fence: &RunFence,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let run_generation =
        i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?;
    let row: Option<(String, i64, i64)> = tx
        .query_row(
            r"
            SELECT s.steps_json,
                   (SELECT COUNT(*) FROM discussion_turns t WHERE t.session_id = s.session_id AND t.role != 'human'),
                   (SELECT COUNT(*) FROM discussion_step_attempts a WHERE a.session_id = s.session_id AND a.draft_text IS NOT NULL)
            FROM discussion_sessions s
            WHERE s.session_id = ?1 AND s.status = 'running' AND s.run_generation = ?2
            ",
            params![fence.session_id, run_generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((steps_json, ai_turns, drafts)) = row else {
        return Err(DiscussionStoreError::StaleRunFence);
    };

    let mut steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
    for step in &mut steps {
        if matches!(
            step.status,
            DiscussionStepStatus::Running | DiscussionStepStatus::Pending
        ) {
            step.status = DiscussionStepStatus::Stopped;
        }
    }
    let next_status = if ai_turns > 0 || drafts > 0 {
        DiscussionStatus::Partial
    } else {
        DiscussionStatus::Unavailable
    };
    let next_generation = run_generation
        .checked_add(1)
        .ok_or(DiscussionStoreError::CorruptDatabase)?;
    settle_interrupted_run_artifacts_in_tx(tx, fence, "backend_restarted", now_ms)?;
    let changed = tx.execute(
        r"
        UPDATE discussion_sessions
        SET status = ?1,
            steps_json = ?2,
            active_step_json = NULL,
            unavailable_message = COALESCE(unavailable_message, ?3),
            run_generation = ?4,
            step_started_at_ms = NULL,
            updated_at_ms = ?5,
            revision = revision + 1
        WHERE session_id = ?6 AND status = 'running' AND run_generation = ?7
        ",
        params![
            status_to_str(next_status),
            serde_json::to_string(&steps)?,
            "Orchestration 백엔드가 재시작되어 진행 중이던 토론이 중단되었어요.",
            next_generation,
            now_ms,
            fence.session_id,
            run_generation,
        ],
    )?;
    if changed != 1 {
        return Err(DiscussionStoreError::StaleRunFence);
    }
    Ok(())
}

fn reconcile_interrupted_sessions(
    conn: &mut Connection,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let interrupted: Vec<(String, u64)> = {
        let mut stmt = tx.prepare(
            "SELECT session_id, run_generation FROM discussion_sessions WHERE status = 'running'",
        )?;
        let mut rows = stmt.query([])?;
        let mut collected = Vec::new();
        while let Some(row) = rows.next()? {
            collected.push((row.get(0)?, u64_from_i64(row.get(1)?)?));
        }
        collected
    };
    let had_interrupted = !interrupted.is_empty();

    for (session_id, generation) in interrupted {
        reconcile_interrupted_run_in_tx(
            &tx,
            &RunFence {
                session_id,
                generation,
            },
            now_ms,
        )?;
    }
    tx.commit()?;
    if had_interrupted {
        checkpoint_wal_passive(conn);
    }
    Ok(())
}

fn load_record_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
    load_record_in_conn(tx, session_id)
}

struct RawSessionRow {
    session_id: String,
    request_id: String,
    title: String,
    goal: String,
    preset_id: String,
    harness_version: String,
    status_raw: String,
    workspace_id: Option<String>,
    workspace_name: Option<String>,
    workspace_path: Option<String>,
    models_json: String,
    attached_skills_json: String,
    skill_instructions_json: String,
    enable_web_search: i64,
    round_counter: i64,
    max_rounds: i64,
    steps_json: String,
    active_step_json: Option<String>,
    unavailable_message: Option<String>,
    stopped_by_user: i64,
    favorite: i64,
    revision: i64,
    started_at_ms: i64,
    step_started_at_ms: Option<i64>,
    created_at_ms: i64,
    updated_at_ms: i64,
    personas_json: String,
    parent_session_id: Option<String>,
    forked_from_turn_seq: Option<i64>,
    branch_label: Option<String>,
    quota_exhausted_role: Option<String>,
    adr_receipt_json: Option<String>,
    compactions_json: String,
    pending_extension_json: Option<String>,
    run_generation: i64,
    spec_revision: i64,
    spec_json: Option<String>,
    current_phase: Option<String>,
    current_baseline_json: Option<String>,
    budget_json: Option<String>,
    issues_json: String,
    phase_plans_json: String,
    resolution_drafts_json: String,
    final_stances_json: String,
    participant_failures_json: String,
    outcome_axes_json: Option<String>,
    pause_reason: Option<String>,
    turn_attributions_json: String,
    step_attributions_json: String,
    prompt_bundle_sha256: Option<String>,
    prompt_bundle_meta_json: Option<String>,
    prompt_bundle_json: Option<String>,
    assistant_receipts_json: String,
    image_paths_json: String,
    epoch_archives_json: String,
    enable_ui_mockups: i64,
    round1_mode: Option<String>,
}

fn query_session_row(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<RawSessionRow>, DiscussionStoreError> {
    conn.query_row(
        r"
        SELECT
            s.session_id, s.request_id, s.title, s.goal, s.preset_id, s.harness_version,
            s.status, s.workspace_id, s.workspace_name, s.workspace_path,
            s.models_json, s.attached_skills_json, s.skill_instructions_json,
            s.enable_web_search, s.round_counter, s.max_rounds, s.steps_json,
            s.active_step_json, s.unavailable_message, s.stopped_by_user, s.favorite,
            s.revision, s.started_at_ms, s.step_started_at_ms, s.created_at_ms, s.updated_at_ms,
            s.personas_json, s.parent_session_id, s.forked_from_turn_seq, s.branch_label,
            s.quota_exhausted_role, s.adr_receipt_json, s.compactions_json, s.pending_extension_json,
            s.run_generation, s.spec_revision, s.spec_json, s.current_phase, s.current_baseline_json,
            s.budget_json, s.issues_json, s.phase_plans_json, s.resolution_drafts_json,
            s.final_stances_json, s.participant_failures_json, s.outcome_axes_json,
            s.pause_reason, s.turn_attributions_json, s.step_attributions_json,
            s.prompt_bundle_sha256, s.prompt_bundle_meta_json, b.bundle_json,
            s.assistant_receipts_json, s.image_paths_json, s.epoch_archives_json,
            s.enable_ui_mockups, s.round1_mode
        FROM discussion_sessions s
        LEFT JOIN discussion_prompt_bundles b ON b.bundle_sha256 = s.prompt_bundle_sha256
        WHERE s.session_id = ?1
        ",
        params![session_id],
        |row| {
            Ok(RawSessionRow {
                session_id: row.get(0)?,
                request_id: row.get(1)?,
                title: row.get(2)?,
                goal: row.get(3)?,
                preset_id: row.get(4)?,
                harness_version: row.get(5)?,
                status_raw: row.get(6)?,
                workspace_id: row.get(7)?,
                workspace_name: row.get(8)?,
                workspace_path: row.get(9)?,
                models_json: row.get(10)?,
                attached_skills_json: row.get(11)?,
                skill_instructions_json: row.get(12)?,
                enable_web_search: row.get(13)?,
                round_counter: row.get(14)?,
                max_rounds: row.get(15)?,
                steps_json: row.get(16)?,
                active_step_json: row.get(17)?,
                unavailable_message: row.get(18)?,
                stopped_by_user: row.get(19)?,
                favorite: row.get(20)?,
                revision: row.get(21)?,
                started_at_ms: row.get(22)?,
                step_started_at_ms: row.get(23)?,
                created_at_ms: row.get(24)?,
                updated_at_ms: row.get(25)?,
                personas_json: row.get(26)?,
                parent_session_id: row.get(27)?,
                forked_from_turn_seq: row.get(28)?,
                branch_label: row.get(29)?,
                quota_exhausted_role: row.get(30)?,
                adr_receipt_json: row.get(31)?,
                compactions_json: row.get(32)?,
                pending_extension_json: row.get(33)?,
                run_generation: row.get(34)?,
                spec_revision: row.get(35)?,
                spec_json: row.get(36)?,
                current_phase: row.get(37)?,
                current_baseline_json: row.get(38)?,
                budget_json: row.get(39)?,
                issues_json: row.get(40)?,
                phase_plans_json: row.get(41)?,
                resolution_drafts_json: row.get(42)?,
                final_stances_json: row.get(43)?,
                participant_failures_json: row.get(44)?,
                outcome_axes_json: row.get(45)?,
                pause_reason: row.get(46)?,
                turn_attributions_json: row.get(47)?,
                step_attributions_json: row.get(48)?,
                prompt_bundle_sha256: row.get(49)?,
                prompt_bundle_meta_json: row.get(50)?,
                prompt_bundle_json: row.get(51)?,
                assistant_receipts_json: row.get(52)?,
                image_paths_json: row.get(53)?,
                epoch_archives_json: row.get(54)?,
                enable_ui_mockups: row.get(55)?,
                round1_mode: row.get(56)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

#[allow(clippy::too_many_lines)]
fn load_record_in_conn(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
    let Some(data) = query_session_row(conn, session_id)? else {
        return Ok(None);
    };

    let turns = load_turns_in_conn(conn, session_id)?;
    let status = str_to_status(&data.status_raw)?;
    let models: DiscussionModelsWire = serde_json::from_str(&data.models_json)?;
    let attached_skills: Vec<String> = serde_json::from_str(&data.attached_skills_json)?;
    let skill_instructions: Vec<DiscussionSkillInstructionWire> =
        serde_json::from_str(&data.skill_instructions_json)?;
    let steps: Vec<DiscussionStepWire> = serde_json::from_str(&data.steps_json)?;
    let step_ids = load_step_identities_in_conn(conn, session_id)?;
    if step_ids.len() != steps.len() {
        return Err(DiscussionStoreError::CorruptDatabase);
    }
    let turn_step_ids = load_turn_step_ids_in_conn(conn, session_id)?;
    if turn_step_ids.len() != turns.len() {
        return Err(DiscussionStoreError::CorruptDatabase);
    }
    let unattributed_ai_turns = turns
        .iter()
        .zip(&turn_step_ids)
        .any(|(turn, step_id)| turn.role != DiscussionRole::Human && step_id.is_none());
    let live_events = load_draft_events_in_conn(conn, session_id, &steps)?;
    let stored_active_step: Option<DiscussionActiveStepWire> = data
        .active_step_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?;
    let active_steps = derive_active_steps(status, &steps, &models, stored_active_step.as_ref());
    let active_step = active_steps.first().cloned().or(stored_active_step);
    let personas: DiscussionAppliedPersonasWire = serde_json::from_str(&data.personas_json)?;
    let forked_from_turn_seq = data.forked_from_turn_seq.map(u32_from_i64).transpose()?;
    let quota_exhausted_role = data
        .quota_exhausted_role
        .as_deref()
        .map(str_to_participant_role)
        .transpose()?;
    let adr_receipt: Option<DiscussionAdrReceiptWire> = data
        .adr_receipt_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?;
    let spec: Option<DiscussionSpecWire> = data
        .spec_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?;
    let context_preset = spec
        .as_ref()
        .map_or(DiscussionContextPreset::Standard, |s| s.context_preset);
    let mut compactions: Vec<DiscussionCompactionItemWire> =
        serde_json::from_str(&data.compactions_json)?;
    if compactions.is_empty() && !turns.is_empty() {
        compactions = synthesize_auto_compactions_for_preset(&data.goal, &turns, context_preset);
    } else if !turns.is_empty() {
        let trailing_start = turns
            .iter()
            .rposition(|turn| turn.role == DiscussionRole::Moderator)
            .map_or(0, |idx| idx + 1);
        if trailing_start < turns.len() {
            let last_seq = turns.last().map_or(0, |turn| turn.turn_seq);
            if !compactions
                .iter()
                .any(|item| item.up_to_turn_seq >= last_seq)
            {
                compactions.push(build_auto_compaction_slice(
                    &data.goal,
                    &turns,
                    trailing_start,
                    turns.len() - 1,
                    context_preset,
                ));
            }
        }
    }
    let epoch_completions = load_epoch_completions_in_conn(conn, session_id)?;
    let latest_completion = epoch_completions.last().cloned();
    let pending_extension: Option<DiscussionPendingExtensionWire> = data
        .pending_extension_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?;
    let last_intervention_receipt = load_last_intervention_receipt_in_conn(conn, session_id)?;
    let pending_interventions_count = count_unconsumed_interventions_in_conn(conn, session_id)?;
    let plan_history = load_plan_history_in_conn(conn, session_id)?;
    let current_phase = data.current_phase.as_deref().and_then(str_to_phase_kind);
    let current_baseline: Option<DiscussionInputBaselineWire> = data
        .current_baseline_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?;
    let budget: Option<DiscussionBudgetStateWire> = data
        .budget_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?;
    let issues: Vec<DiscussionIssueWire> = serde_json::from_str(&data.issues_json)?;
    let phase_plans: Vec<DiscussionPhasePlanWire> = serde_json::from_str(&data.phase_plans_json)?;
    let resolution_drafts: Vec<DiscussionResolutionDraftWire> =
        serde_json::from_str(&data.resolution_drafts_json)?;
    let final_stances: Vec<DiscussionFinalStanceWire> =
        serde_json::from_str(&data.final_stances_json)?;
    let participant_failures: Vec<DiscussionParticipantFailureWire> =
        serde_json::from_str(&data.participant_failures_json)?;
    let outcome_axes: Option<DiscussionOutcomeAxesWire> = data
        .outcome_axes_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?;
    let mut turn_attributions: Vec<DiscussionTurnAttributionWire> =
        serde_json::from_str(&data.turn_attributions_json)?;
    rehydrate_turn_attribution_prose(&mut turn_attributions, &turns);
    let step_attributions: Vec<DiscussionStepAttributionWire> =
        serde_json::from_str(&data.step_attributions_json)?;
    let assistant_receipts: Vec<super::wire::DiscussionAssistantReceiptWire> =
        serde_json::from_str(&data.assistant_receipts_json)?;
    let image_paths: Vec<String> = serde_json::from_str(&data.image_paths_json)?;
    let epoch_archives: Vec<DiscussionEpochArchiveWire> =
        serde_json::from_str(&data.epoch_archives_json)?;
    let round1_mode = data
        .round1_mode
        .as_deref()
        .map(str_to_round1_mode)
        .transpose()?;
    let prompt_bundle_state = decode_prompt_bundle_state(
        data.prompt_bundle_sha256.as_deref(),
        data.prompt_bundle_meta_json.as_deref(),
        data.prompt_bundle_json.as_deref(),
    );

    Ok(Some(StoredDiscussionRecord {
        response: DiscussionSessionResponse {
            session_id: data.session_id,
            request_id: data.request_id,
            title: data.title,
            goal: data.goal,
            preset_id: data.preset_id,
            harness_version: data.harness_version,
            status,
            workspace_id: data.workspace_id,
            workspace_name: data.workspace_name,
            workspace_path: data.workspace_path,
            models,
            attached_skills,
            image_paths,
            enable_web_search: data.enable_web_search != 0,
            enable_ui_mockups: data.enable_ui_mockups != 0,
            context_preset,
            round_counter: u32_from_i64(data.round_counter)?,
            max_rounds: u32_from_i64(data.max_rounds)?,
            round1_mode,
            steps,
            active_step,
            active_steps,
            personas,
            parent_session_id: data.parent_session_id,
            forked_from_turn_seq,
            branch_label: data.branch_label,
            quota_exhausted_role,
            participant_failures,
            spec_revision: u32_from_i64(data.spec_revision)?,
            spec,
            current_phase,
            current_baseline,
            budget,
            issues,
            phase_plans,
            resolution_drafts,
            final_stances,
            outcome_axes,
            pause_reason: data.pause_reason,
            turn_attributions,
            step_attributions,
            assistant_receipts,
            epoch_archives,
            adr_receipt,
            epoch_completions,
            latest_completion,
            pending_extension,
            last_intervention_receipt,
            plan_history,
            turns,
            compactions,
            live_events,
            unavailable_message: data.unavailable_message,
            stopped_by_user: data.stopped_by_user != 0,
            pending_interventions_count,
            favorite: data.favorite != 0,
            revision: u64_from_i64(data.revision)?,
            started_at_ms: data.started_at_ms,
            step_started_at_ms: data.step_started_at_ms,
            created_at_ms: data.created_at_ms,
            updated_at_ms: data.updated_at_ms,
        },
        skill_instructions,
        prompt_bundle_state,
        run_generation: u64_from_i64(data.run_generation)?,
        step_ids,
        turn_step_ids,
        unattributed_ai_turns,
    }))
}

fn derive_active_steps(
    status: DiscussionStatus,
    steps: &[DiscussionStepWire],
    models: &DiscussionModelsWire,
    stored_active: Option<&DiscussionActiveStepWire>,
) -> Vec<DiscussionActiveStepWire> {
    if status != DiscussionStatus::Running {
        return Vec::new();
    }
    let mut active: Vec<DiscussionActiveStepWire> = steps
        .iter()
        .filter(|step| step.status == DiscussionStepStatus::Running)
        .map(|step| DiscussionActiveStepWire {
            step_index: step.step_index,
            role: step.role,
            model: models
                .seat(step.role)
                .map_or_else(|| models.moderator.model_id.clone(), |s| s.model_id.clone()),
            label: step.short_label.clone(),
            title: step.title.clone(),
            round: step.round,
            participant_id: None,
            phase_id: None,
        })
        .collect();
    if active.is_empty()
        && let Some(fallback) = stored_active
    {
        active.push(fallback.clone());
    }
    active
}

fn load_step_identities_in_conn(
    conn: &Connection,
    session_id: &str,
) -> Result<Vec<StepIdentity>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        "SELECT step_index, step_id FROM discussion_step_identities WHERE session_id = ?1 AND step_index IS NOT NULL ORDER BY step_index",
    )?;
    let mut rows = stmt.query(params![session_id])?;
    let mut identities = Vec::new();
    while let Some(row) = rows.next()? {
        let index = usize::try_from(row.get::<_, i64>(0)?)
            .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        if index != identities.len() {
            return Err(DiscussionStoreError::CorruptDatabase);
        }
        identities.push(StepIdentity(row.get(1)?));
    }
    Ok(identities)
}

fn load_turn_step_ids_in_conn(
    conn: &Connection,
    session_id: &str,
) -> Result<Vec<Option<StepIdentity>>, DiscussionStoreError> {
    let mut stmt = conn
        .prepare("SELECT step_id FROM discussion_turns WHERE session_id = ?1 ORDER BY turn_seq")?;
    let mut rows = stmt.query(params![session_id])?;
    let mut identities = Vec::new();
    while let Some(row) = rows.next()? {
        identities.push(row.get::<_, Option<String>>(0)?.map(StepIdentity));
    }
    Ok(identities)
}

fn load_draft_events_in_conn(
    conn: &Connection,
    session_id: &str,
    steps: &[DiscussionStepWire],
) -> Result<Vec<DiscussionLiveEventWire>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        r"
        SELECT a.step_id, i.step_index, a.draft_text
        FROM discussion_step_attempts a
        JOIN discussion_step_identities i
          ON i.session_id = a.session_id AND i.step_id = a.step_id
        WHERE a.session_id = ?1 AND a.draft_text IS NOT NULL AND i.step_index IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM discussion_turns t
              WHERE t.session_id = a.session_id AND t.step_id = a.step_id AND t.role != 'human'
          )
        ORDER BY i.step_index ASC, a.updated_at_ms DESC, a.run_id DESC
        ",
    )?;
    let mut rows = stmt.query(params![session_id])?;
    let mut seen = std::collections::HashSet::new();
    let mut events = Vec::new();
    while let Some(row) = rows.next()? {
        let step_id: String = row.get(0)?;
        if !seen.insert(step_id) {
            continue;
        }
        let step_index = usize::try_from(row.get::<_, i64>(1)?)
            .map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        let Some(step) = steps.get(step_index) else {
            return Err(DiscussionStoreError::CorruptDatabase);
        };
        let draft_text: String = row.get(2)?;
        if let Some(text_preview) = sanitize_draft(&draft_text) {
            events.push(DiscussionLiveEventWire {
                sequence: u64::try_from(step_index + 1)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                event_type: "persisted_draft".to_owned(),
                item_type: Some("draft".to_owned()),
                status: Some("partial".to_owned()),
                action_kind: RunnerActionKind::Writing,
                action_label: step.short_label.clone(),
                detail: None,
                reasoning_summary: None,
                text_preview: Some(text_preview),
            });
        }
    }
    Ok(events)
}

fn load_turns_in_conn(
    conn: &Connection,
    session_id: &str,
) -> Result<Vec<DiscussionTurnWire>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        r"
        SELECT turn_seq, role, model, text, reasoning_summary, job_id,
               round_index, step_label, is_steering, events_json, created_at_ms, latency_ms
        FROM discussion_turns
        WHERE session_id = ?1
        ORDER BY turn_seq ASC
        ",
    )?;
    let mut rows = stmt.query(params![session_id])?;
    let mut turns = Vec::new();
    while let Some(row) = rows.next()? {
        let role_raw: String = row.get(1)?;
        let events_json: String = row.get(9)?;
        let latency_raw: Option<i64> = row.get(11)?;
        let latency_ms = latency_raw.map(u64_from_i64).transpose()?;
        turns.push(DiscussionTurnWire {
            turn_seq: u32_from_i64(row.get(0)?)?,
            role: str_to_role(&role_raw)?,
            model: row.get(2)?,
            text: row.get(3)?,
            reasoning_summary: row.get(4)?,
            job_id: row.get(5)?,
            round_index: u32_from_i64(row.get(6)?)?,
            step_label: row.get(7)?,
            is_steering: row.get::<_, i64>(8)? != 0,
            events: serde_json::from_str(&events_json)?,
            latency_ms,
            created_at_ms: row.get(10)?,
        });
    }
    Ok(turns)
}

const fn status_to_str(status: DiscussionStatus) -> &'static str {
    match status {
        DiscussionStatus::Running => "running",
        DiscussionStatus::Completed => "completed",
        DiscussionStatus::Partial => "partial",
        DiscussionStatus::Unavailable => "unavailable",
    }
}

fn str_to_status(raw: &str) -> Result<DiscussionStatus, DiscussionStoreError> {
    match raw {
        "running" => Ok(DiscussionStatus::Running),
        "completed" => Ok(DiscussionStatus::Completed),
        "partial" => Ok(DiscussionStatus::Partial),
        "unavailable" => Ok(DiscussionStatus::Unavailable),
        _ => Err(DiscussionStoreError::CorruptDatabase),
    }
}

const fn role_to_str(role: DiscussionRole) -> &'static str {
    match role {
        DiscussionRole::A => "a",
        DiscussionRole::Moderator => "moderator",
        DiscussionRole::B => "b",
        DiscussionRole::C => "c",
        DiscussionRole::D => "d",
        DiscussionRole::E => "e",
        DiscussionRole::Human => "human",
    }
}

fn str_to_role(raw: &str) -> Result<DiscussionRole, DiscussionStoreError> {
    match raw {
        "a" => Ok(DiscussionRole::A),
        "moderator" => Ok(DiscussionRole::Moderator),
        "b" => Ok(DiscussionRole::B),
        "c" => Ok(DiscussionRole::C),
        "d" => Ok(DiscussionRole::D),
        "e" => Ok(DiscussionRole::E),
        "human" => Ok(DiscussionRole::Human),
        _ => Err(DiscussionStoreError::CorruptDatabase),
    }
}

const fn participant_role_to_str(role: DiscussionParticipantRole) -> &'static str {
    role.as_slug()
}

fn str_to_participant_role(raw: &str) -> Result<DiscussionParticipantRole, DiscussionStoreError> {
    match raw {
        "a" => Ok(DiscussionParticipantRole::A),
        "moderator" => Ok(DiscussionParticipantRole::Moderator),
        "b" => Ok(DiscussionParticipantRole::B),
        "c" => Ok(DiscussionParticipantRole::C),
        "d" => Ok(DiscussionParticipantRole::D),
        "e" => Ok(DiscussionParticipantRole::E),
        _ => Err(DiscussionStoreError::CorruptDatabase),
    }
}

const fn round1_mode_to_str(mode: DiscussionRound1Mode) -> &'static str {
    match mode {
        DiscussionRound1Mode::Parallel => "parallel",
        DiscussionRound1Mode::Sequential => "sequential",
    }
}

fn str_to_round1_mode(raw: &str) -> Result<DiscussionRound1Mode, DiscussionStoreError> {
    match raw {
        "parallel" => Ok(DiscussionRound1Mode::Parallel),
        "sequential" => Ok(DiscussionRound1Mode::Sequential),
        _ => Err(DiscussionStoreError::CorruptDatabase),
    }
}

fn sync_spec_participants_from_models(
    spec: &mut DiscussionSpecWire,
    models: &DiscussionModelsWire,
    now_ms: i64,
) {
    let mut debater_index = 0;
    for participant in &mut spec.participants {
        let seat = if participant.role == DiscussionSeatRole::Moderator {
            Some(&models.moderator)
        } else {
            let seat = match debater_index {
                0 => Some(&models.a),
                1 => Some(&models.b),
                2 => models.c.as_ref(),
                3 => models.d.as_ref(),
                4 => models.e.as_ref(),
                _ => None,
            };
            debater_index += 1;
            seat
        };
        if let Some(seat) = seat
            && (participant.provider != seat.provider
                || participant.model_id != seat.model_id
                || participant.effect != seat.effect
                || participant.assistant_count != seat.assistant_count
                || participant.assistant != seat.assistant)
        {
            participant.provider = seat.provider;
            participant.model_id.clone_from(&seat.model_id);
            participant.effect.clone_from(&seat.effect);
            participant.assistant_count = seat.assistant_count;
            participant.assistant.clone_from(&seat.assistant);
            participant
                .model_history
                .push(DiscussionModelHistoryEntryWire {
                    provider: seat.provider,
                    model_id: seat.model_id.clone(),
                    effect: seat.effect.clone(),
                    changed_at_ms: now_ms,
                    reason: Some("resume_model_swap".to_owned()),
                });
        }
    }
}

/// Filter compaction items before persisting them into a forked child's `compactions_json`.
///
/// Read-time trailing partial-round `Auto` projections are never persisted onto the child;
/// `Auto` items are retained only when anchored on a `Moderator` turn inside `retained_turns`,
/// while explicit `Moderator`-source compactions up to `fork_cutoff` are always preserved.
#[must_use]
pub(crate) fn filter_persistable_fork_compactions(
    compactions: &[DiscussionCompactionItemWire],
    retained_turns: &[DiscussionTurnWire],
    fork_cutoff: u32,
) -> Vec<DiscussionCompactionItemWire> {
    compactions
        .iter()
        .filter(|item| {
            item.up_to_turn_seq <= fork_cutoff
                && match item.source {
                    DiscussionCompactionSource::Moderator => true,
                    DiscussionCompactionSource::Auto => retained_turns.iter().any(|turn| {
                        turn.turn_seq == item.up_to_turn_seq
                            && turn.role == DiscussionRole::Moderator
                    }),
                }
        })
        .cloned()
        .collect()
}

fn sync_auto_compactions_on_moderator_turns(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    newly_added_start_seq: u32,
) -> Result<(), DiscussionStoreError> {
    let (goal, compactions_json, spec_json): (String, String, Option<String>) = tx.query_row(
        "SELECT goal, compactions_json, spec_json FROM discussion_sessions WHERE session_id = ?1",
        params![session_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let context_preset = spec_json
        .as_deref()
        .map(serde_json::from_str::<DiscussionSpecWire>)
        .transpose()?
        .map_or(DiscussionContextPreset::Standard, |s| s.context_preset);
    let all_turns = load_turns_in_conn(tx, session_id)?;
    let mut compactions: Vec<DiscussionCompactionItemWire> =
        serde_json::from_str(&compactions_json)?;
    if compactions.is_empty() {
        compactions =
            synthesize_moderator_auto_compactions_for_preset(&goal, &all_turns, context_preset);
    } else {
        for (idx, turn) in all_turns.iter().enumerate() {
            if turn.turn_seq >= newly_added_start_seq && turn.role == DiscussionRole::Moderator {
                let item = build_moderator_auto_compaction_with_prior_for_preset(
                    &goal,
                    &all_turns,
                    idx,
                    &compactions,
                    context_preset,
                );
                upsert_compaction_entry(&mut compactions, item);
            }
        }
    }
    tx.execute(
        "UPDATE discussion_sessions SET compactions_json = ?1 WHERE session_id = ?2",
        params![serde_json::to_string(&compactions)?, session_id],
    )?;
    Ok(())
}

fn upsert_compaction_entry(
    compactions: &mut Vec<DiscussionCompactionItemWire>,
    entry: DiscussionCompactionItemWire,
) {
    if let Some(existing) = compactions
        .iter_mut()
        .find(|item| item.up_to_turn_seq == entry.up_to_turn_seq && item.source == entry.source)
    {
        *existing = entry;
    } else {
        compactions.push(entry);
    }
    compactions.sort_by_key(|item| (item.up_to_turn_seq, item.source));
}

fn u32_from_i64(value: i64) -> Result<u32, DiscussionStoreError> {
    u32::try_from(value).map_err(|_| DiscussionStoreError::CorruptDatabase)
}

fn u64_from_i64(value: i64) -> Result<u64, DiscussionStoreError> {
    u64::try_from(value).map_err(|_| DiscussionStoreError::CorruptDatabase)
}

fn insert_turns_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    turns: &[NewTurnRecord<'_>],
) -> Result<i64, DiscussionStoreError> {
    if turns.iter().any(|turn| turn.role != DiscussionRole::Human) {
        return Err(DiscussionStoreError::InvalidState);
    }
    let start_seq: i64 = tx.query_row(
        "SELECT COALESCE(MAX(turn_seq), 0) + 1 FROM discussion_turns WHERE session_id = ?1",
        params![session_id],
        |row| row.get(0),
    )?;
    for (next_seq, turn) in (start_seq..).zip(turns.iter()) {
        let latency_i64 = turn.latency_ms.and_then(|ms| i64::try_from(ms).ok());
        tx.execute(
            r"
            INSERT INTO discussion_turns (
                session_id, turn_seq, role, model, text, reasoning_summary,
                job_id, round_index, step_label, is_steering, events_json, created_at_ms, latency_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
            ",
            params![
                session_id,
                next_seq,
                role_to_str(turn.role),
                turn.model,
                turn.text,
                turn.reasoning_summary,
                turn.job_id,
                i64::from(turn.round_index),
                turn.step_label,
                i64::from(turn.is_steering),
                serde_json::to_string(turn.events)?,
                turn.created_at_ms,
                latency_i64,
            ],
        )?;
    }
    Ok(start_seq)
}

fn insert_fenced_turn_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    step_id: &StepIdentity,
    turn: &NewTurnRecord<'_>,
) -> Result<i64, DiscussionStoreError> {
    let turn_seq: i64 = tx.query_row(
        "SELECT COALESCE(MAX(turn_seq), 0) + 1 FROM discussion_turns WHERE session_id = ?1",
        params![session_id],
        |row| row.get(0),
    )?;
    let latency_i64 = turn.latency_ms.and_then(|ms| i64::try_from(ms).ok());
    tx.execute(
        r"
        INSERT INTO discussion_turns (
            session_id, turn_seq, role, model, text, reasoning_summary,
            job_id, round_index, step_label, is_steering, events_json,
            created_at_ms, latency_ms, step_id
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
        ",
        params![
            session_id,
            turn_seq,
            role_to_str(turn.role),
            turn.model,
            turn.text,
            turn.reasoning_summary,
            turn.job_id,
            i64::from(turn.round_index),
            turn.step_label,
            i64::from(turn.is_steering),
            serde_json::to_string(turn.events)?,
            turn.created_at_ms,
            latency_i64,
            step_id.0,
        ],
    )?;
    Ok(turn_seq)
}

fn load_unconsumed_interventions_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
) -> Result<Vec<(i64, String)>, DiscussionStoreError> {
    let mut stmt = tx.prepare(
        r"
        SELECT seq, text
        FROM discussion_interventions
        WHERE session_id = ?1 AND consumed_at_ms IS NULL
        ORDER BY seq ASC
        ",
    )?;
    let mut rows = stmt.query(params![session_id])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push((row.get(0)?, row.get(1)?));
    }
    Ok(out)
}

fn consume_interventions_into_turns_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    items: &[(i64, String)],
    round_index: u32,
    step_label: &str,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    for (intervention_seq, text) in items {
        let job_id = format!("human-{}", uuid::Uuid::now_v7());
        let turn = NewTurnRecord {
            role: DiscussionRole::Human,
            model: "user",
            text,
            reasoning_summary: None,
            job_id: &job_id,
            round_index,
            step_label: Some(step_label),
            is_steering: true,
            events: &[],
            latency_ms: None,
            created_at_ms: now_ms,
        };
        let turn_seq = insert_turns_in_tx(tx, session_id, &[turn])?;
        tx.execute(
            r"
            UPDATE discussion_interventions
            SET consumed_at_ms = ?1, consumed_turn_seq = ?2, lifecycle = 'applied'
            WHERE session_id = ?3 AND seq = ?4
            ",
            params![now_ms, turn_seq, session_id, intervention_seq],
        )?;
    }
    Ok(())
}

fn load_intervention_session_row_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
) -> Result<Option<InterventionSessionRow>, DiscussionStoreError> {
    tx.query_row(
        r"
        SELECT status, pause_reason, outcome_axes_json, goal, steps_json, round_counter, max_rounds,
               pending_extension_json, image_paths_json, intervention_admission_closed
        FROM discussion_sessions
        WHERE session_id = ?1
        ",
        params![session_id],
        |r| {
            Ok(InterventionSessionRow {
                status_raw: r.get(0)?,
                pause_reason_raw: r.get(1)?,
                has_saved_outcome: r.get::<_, Option<String>>(2)?.is_some(),
                goal: r.get(3)?,
                steps_json: r.get(4)?,
                round_raw: r.get(5)?,
                max_raw: r.get(6)?,
                pending_ext_json: r.get(7)?,
                image_paths_json: r.get(8)?,
                intervention_admission_closed: r.get::<_, i64>(9)? != 0,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

fn load_extension_session_row_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
) -> Result<Option<ExtensionSessionRow>, DiscussionStoreError> {
    tx.query_row(
        r"
        SELECT status, title, goal, steps_json, round_counter, max_rounds, pending_extension_json,
               run_generation
        FROM discussion_sessions
        WHERE session_id = ?1
        ",
        params![session_id],
        |r| {
            Ok(ExtensionSessionRow {
                status_raw: r.get(0)?,
                title: r.get(1)?,
                goal: r.get(2)?,
                steps_json: r.get(3)?,
                round_raw: r.get(4)?,
                max_raw: r.get(5)?,
                pending_ext_json: r.get(6)?,
                run_generation_raw: r.get(7)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

fn build_intervention_disposition(
    assigned_epoch: u32,
    current_epoch_open: bool,
) -> (String, String) {
    if current_epoch_open {
        (
            "current_epoch".to_owned(),
            format!(
                "추가 조건 접수 — 추가하신 조건을 {assigned_epoch}회차에 저장했습니다. A와 B가 검토한 뒤 갱신된 최종 정리를 알려드리겠습니다."
            ),
        )
    } else {
        (
            "next_epoch".to_owned(),
            format!(
                "추가 조건 접수 — 추가하신 조건을 후속({assigned_epoch}회차)에 저장했습니다. A와 B가 검토한 뒤 갱신된 최종 정리를 알려드리겠습니다."
            ),
        )
    }
}

fn intervention_request_fingerprint(
    text: &str,
    kind: DiscussionInterventionKind,
    premise_override_mode: DiscussionPremiseOverrideMode,
    image_paths: &[String],
) -> Result<String, DiscussionStoreError> {
    intervention_request_fingerprint_components(
        text,
        intervention_kind_to_str(kind),
        premise_override_mode_to_str(premise_override_mode),
        image_paths,
    )
}

fn intervention_request_fingerprint_components(
    text: &str,
    kind: &str,
    premise_override_mode: &str,
    image_paths: &[String],
) -> Result<String, DiscussionStoreError> {
    let normalized_payload =
        serde_json::to_string(&(text, kind, premise_override_mode, image_paths))?;
    let fingerprint = sha256_hex(&normalized_payload);
    Ok(fingerprint)
}

#[allow(clippy::too_many_arguments)]
fn start_intervention_followup_in_tx<F>(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    interventions: &[(i64, String)],
    sess: &InterventionSessionRow,
    expected_revision: i64,
    generation: i64,
    next_generation: i64,
    build_followup_steps: F,
    now_ms: i64,
) -> Result<(StoredDiscussionRecord, usize), DiscussionStoreError>
where
    F: FnOnce(u32, u32, usize, &str) -> Vec<DiscussionStepWire>,
{
    let mut steps: Vec<DiscussionStepWire> = serde_json::from_str(&sess.steps_json)?;
    let resume_index = steps
        .iter()
        .position(|step| step.status != DiscussionStepStatus::Completed)
        .unwrap_or(steps.len());
    for step in steps.iter_mut().skip(resume_index) {
        if step.status != DiscussionStepStatus::Completed {
            step.status = DiscussionStepStatus::Pending;
        }
    }
    // A multi-party follow-up appends no legacy steps: the interventions become human turns and
    // the phase loop starts the continuation epoch at its transition.
    let multi_party = load_multi_party_outcome_in_tx(tx, session_id)?.is_some();
    let (next_round, new_max_rounds, followup_round) = if multi_party {
        let round = u32_from_i64(sess.round_raw)?;
        (
            round,
            u32_from_i64(sess.max_raw)?.max(round),
            MULTI_PARTY_FOLLOWUP_ROUND,
        )
    } else {
        let next_round = u32_from_i64(sess.round_raw)?.max(2).saturating_add(1);
        let new_max_rounds = u32_from_i64(sess.max_raw)?.max(next_round);
        let followup_start = steps.len();
        steps.extend(build_followup_steps(
            next_round,
            new_max_rounds,
            followup_start,
            &sess.goal,
        ));
        (next_round, new_max_rounds, next_round)
    };
    sync_step_identity_rows_in_tx(tx, session_id, &steps, None)?;
    consume_interventions_into_turns_in_tx(
        tx,
        session_id,
        interventions,
        followup_round,
        MULTI_PARTY_FOLLOWUP_LABEL,
        now_ms,
    )?;
    let changed = tx.execute(
        r"
        UPDATE discussion_sessions
        SET status = ?1,
            run_generation = ?2,
            round_counter = ?3,
            max_rounds = ?4,
            steps_json = ?5,
            active_step_json = NULL,
            pending_extension_json = NULL,
            unavailable_message = NULL,
            quota_exhausted_role = NULL,
            stopped_by_user = 0,
            started_at_ms = ?6,
            step_started_at_ms = ?6,
            updated_at_ms = ?6,
            revision = revision + 1
        WHERE session_id = ?7 AND revision = ?8 AND run_generation = ?9
          AND status IN ('partial', 'unavailable', 'completed')
          AND pending_extension_json IS NULL
        ",
        params![
            status_to_str(DiscussionStatus::Running),
            next_generation,
            i64::from(next_round),
            i64::from(new_max_rounds),
            serde_json::to_string(&steps)?,
            now_ms,
            session_id,
            expected_revision,
            generation,
        ],
    )?;
    if changed != 1 {
        return Err(DiscussionStoreError::InvalidState);
    }
    let record = load_record_in_tx(tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
    Ok((record, resume_index))
}

#[allow(clippy::too_many_arguments)]
fn approve_extension_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    next_round: u32,
    new_max_rounds: u32,
    steps: &[DiscussionStepWire],
    expected_generation: i64,
    next_generation: i64,
    now_ms: i64,
) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
    sync_step_identity_rows_in_tx(tx, session_id, steps, None)?;
    let changed = tx.execute(
        r"
        UPDATE discussion_sessions
        SET status = ?1,
            run_generation = ?7,
            round_counter = ?2,
            max_rounds = ?3,
            steps_json = ?4,
            active_step_json = NULL,
            pending_extension_json = NULL,
            last_cap_decision_rounds = NULL,
            unavailable_message = NULL,
            quota_exhausted_role = NULL,
            stopped_by_user = 0,
            started_at_ms = ?5,
            step_started_at_ms = ?5,
            updated_at_ms = ?5,
            revision = revision + 1
        WHERE session_id = ?6 AND status != 'running'
          AND pending_extension_json IS NOT NULL AND run_generation = ?8
        ",
        params![
            status_to_str(DiscussionStatus::Running),
            i64::from(next_round),
            i64::from(new_max_rounds),
            serde_json::to_string(steps)?,
            now_ms,
            session_id,
            next_generation,
            expected_generation,
        ],
    )?;
    if changed != 1 {
        return Err(DiscussionStoreError::InvalidState);
    }
    load_record_in_tx(tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)
}

#[allow(clippy::too_many_arguments)]
fn decline_extension_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    title: &str,
    epoch_number: u32,
    max_rounds: u32,
    concluded_tag: &str,
    continue_tag: &str,
    now_ms: i64,
) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
    let turns = load_turns_in_conn(tx, session_id)?;
    let synth_turn = turns
        .iter()
        .rev()
        .find(|t| t.role == DiscussionRole::Moderator)
        .or_else(|| turns.last())
        .ok_or(DiscussionStoreError::CorruptDatabase)?;
    let classification = classify_synthesis_outcome(&synth_turn.text, concluded_tag, continue_tag);
    let termination_reason = DiscussionTerminationReason::MaxRoundsReached;
    let completion = DiscussionEpochCompletionWire {
        epoch_number,
        conclusion_turn_seq: synth_turn.turn_seq,
        ended_at_ms: now_ms,
        termination_reason,
        consensus_outcome: classification.consensus_outcome,
        has_concrete_disagreement: classification.has_concrete_disagreement,
        summary_headline: build_epoch_summary_headline(
            title,
            epoch_number,
            termination_reason,
            classification.has_concrete_disagreement,
        ),
    };
    insert_epoch_completion_in_tx(tx, session_id, &completion)?;
    tx.execute(
        r"
        UPDATE discussion_sessions
        SET status = ?1,
            active_step_json = NULL,
            pending_extension_json = NULL,
            last_cap_decision_rounds = ?2,
            unavailable_message = NULL,
            quota_exhausted_role = NULL,
            stopped_by_user = 0,
            step_started_at_ms = NULL,
            updated_at_ms = ?3,
            revision = revision + 1
        WHERE session_id = ?4
        ",
        params![
            status_to_str(DiscussionStatus::Completed),
            i64::from(max_rounds),
            now_ms,
            session_id,
        ],
    )?;
    load_record_in_tx(tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)
}

#[allow(clippy::too_many_arguments)]
fn finalize_epoch_in_tx(
    tx: rusqlite::Transaction<'_>,
    session_id: &str,
    title: &str,
    round_counter: u32,
    max_rounds: u32,
    last_cap_decision_rounds: Option<i64>,
    steps: &[DiscussionStepWire],
    concluded_tag: &str,
    continue_tag: &str,
    now_ms: i64,
    fence: &RunFence,
) -> Result<StepCommitOutcome, DiscussionStoreError> {
    let turns = load_turns_in_conn(&tx, session_id)?;
    let synth_turn = turns
        .iter()
        .rev()
        .find(|t| t.role == DiscussionRole::Moderator)
        .or_else(|| turns.last());
    let (conclusion_turn_seq, synth_text) =
        synth_turn.map_or((0, ""), |t| (t.turn_seq, t.text.as_str()));
    let epoch_number = load_latest_epoch_number_in_tx(&tx, session_id)?.saturating_add(1);

    // Multi-party sessions (frozen spec + step attribution) finish through the Phase 5 structured
    // outcome: the legacy gate tags and round cap do not apply, and the legacy "extend rounds?"
    // pause would append steps the multi-party loop cannot run.
    if load_multi_party_outcome_in_tx(&tx, session_id)?.is_some() {
        return complete_multi_party_epoch_in_tx(
            tx,
            session_id,
            title,
            round_counter,
            max_rounds,
            steps,
            now_ms,
            fence,
        );
    }

    let classification = classify_synthesis_outcome(synth_text, concluded_tag, continue_tag);
    let hit_cap = round_counter >= max_rounds;
    // The Moderator's explicit `CONCLUDED` gate decision is authoritative: concluding while
    // handing remaining disagreement to implementation or a user decision is a valid ending and
    // must not be overridden by text heuristics. The extension prompt is only for a Moderator
    // that asked for more rounds, or that gave no decision while concrete disagreement remains.
    let needs_more = classification.requests_continue_round
        || (!classification.explicitly_concluded && classification.has_concrete_disagreement);
    let already_decided_this_cap = last_cap_decision_rounds == Some(i64::from(max_rounds));

    if hit_cap && needs_more && !already_decided_this_cap {
        let record = pause_for_extension_in_tx(
            &tx,
            session_id,
            epoch_number,
            round_counter,
            max_rounds,
            steps,
            extract_extension_reason(synth_text, classification.has_concrete_disagreement),
            now_ms,
            fence,
        )?;
        tx.commit()?;
        return Ok(StepCommitOutcome::PausedForExtension(Box::new(record)));
    }

    let termination_reason = if hit_cap && (needs_more || !classification.explicitly_concluded) {
        DiscussionTerminationReason::MaxRoundsReached
    } else {
        DiscussionTerminationReason::Converged
    };
    let completion = DiscussionEpochCompletionWire {
        epoch_number,
        conclusion_turn_seq,
        ended_at_ms: now_ms,
        termination_reason,
        consensus_outcome: classification.consensus_outcome,
        has_concrete_disagreement: classification.has_concrete_disagreement,
        summary_headline: build_epoch_summary_headline(
            title,
            epoch_number,
            termination_reason,
            classification.has_concrete_disagreement,
        ),
    };
    let record = complete_epoch_in_tx(
        &tx,
        session_id,
        round_counter,
        max_rounds,
        steps,
        &completion,
        now_ms,
        fence,
    )?;
    tx.commit()?;
    Ok(StepCommitOutcome::EpochCompleted(Box::new(record)))
}

/// Multi-party steps the phase loop can run are attributed; an unattributed step that never
/// completed is a dangling legacy follow-up/steering step. Drop those (renumbering the kept steps
/// and their attributions, keeping step identity rows consistent) and return what is kept.
fn drop_dangling_unattributed_steps_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
) -> Result<(Vec<DiscussionStepWire>, Vec<DiscussionStepAttributionWire>), DiscussionStoreError> {
    let (steps_json, attrs_json): (String, String) = tx.query_row(
        "SELECT steps_json, step_attributions_json FROM discussion_sessions WHERE session_id = ?1",
        params![session_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
    let mut attrs: Vec<DiscussionStepAttributionWire> = serde_json::from_str(&attrs_json)?;
    let attributed: HashSet<usize> = attrs.iter().map(|a| a.step_index).collect();
    let mut index_map: HashMap<usize, usize> = HashMap::new();
    let mut kept: Vec<DiscussionStepWire> = Vec::with_capacity(steps.len());
    for (old_index, mut step) in steps.into_iter().enumerate() {
        if attributed.contains(&old_index) || step.status == DiscussionStepStatus::Completed {
            index_map.insert(old_index, kept.len());
            step.step_index = kept.len();
            kept.push(step);
        }
    }
    for attr in &mut attrs {
        attr.step_index = index_map
            .get(&attr.step_index)
            .copied()
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
    }
    sync_step_identity_rows_in_tx(tx, session_id, &kept, None)?;
    Ok((kept, attrs))
}

fn current_epoch_interventions_reviewed_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    epoch_number: u32,
    conclusion_turn_seq: u32,
) -> Result<bool, DiscussionStoreError> {
    let mut stmt = tx.prepare(
        "SELECT consumed_turn_seq FROM discussion_interventions WHERE session_id = ?1 AND assigned_epoch = ?2 ORDER BY seq",
    )?;
    let intervention_turns = stmt
        .query_map(params![session_id, i64::from(epoch_number)], |row| {
            row.get::<_, Option<i64>>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if intervention_turns.is_empty() {
        return Ok(true);
    }
    let (steps_json, step_attributions_json, turn_attributions_json): (String, String, String) =
        tx.query_row(
            "SELECT steps_json, step_attributions_json, turn_attributions_json FROM discussion_sessions WHERE session_id = ?1",
            params![session_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
    let steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
    let step_attributions: Vec<DiscussionStepAttributionWire> =
        serde_json::from_str(&step_attributions_json)?;
    let turn_attributions: Vec<DiscussionTurnAttributionWire> =
        serde_json::from_str(&turn_attributions_json)?;
    let epoch_prefix = format!("epoch-{epoch_number}:");
    let completed_review_turns: Vec<(&str, u32)> = step_attributions
        .iter()
        .filter(|attribution| {
            attribution.required
                && attribution.phase_id.starts_with(&epoch_prefix)
                && matches!(
                    attribution.phase_kind,
                    DiscussionPhaseKind::Phase3CrossReview | DiscussionPhaseKind::Phase4FinalStance
                )
        })
        .filter_map(|attribution| {
            let step = steps.get(attribution.step_index)?;
            if step.status != DiscussionStepStatus::Completed {
                return None;
            }
            let turn = turn_attributions
                .iter()
                .find(|turn| turn.step_id.as_deref() == Some(attribution.step_id.as_str()))?;
            Some((attribution.participant_id.as_str(), turn.turn_seq))
        })
        .collect();
    for intervention_turn in intervention_turns {
        let Some(intervention_turn) = intervention_turn.and_then(|value| u32::try_from(value).ok())
        else {
            return Ok(false);
        };
        let responded_seats: HashSet<&str> = completed_review_turns
            .iter()
            .filter(|(_, turn_seq)| {
                *turn_seq > intervention_turn && *turn_seq < conclusion_turn_seq
            })
            .map(|(participant_id, _)| *participant_id)
            .collect();
        if responded_seats.len() < 2 {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Write the immutable multi-party epoch completion row from the persisted Phase 5 outcome.
#[allow(clippy::too_many_arguments)]
fn complete_multi_party_epoch_in_tx(
    tx: rusqlite::Transaction<'_>,
    session_id: &str,
    title: &str,
    round_counter: u32,
    max_rounds: u32,
    steps: &[DiscussionStepWire],
    now_ms: i64,
    fence: &RunFence,
) -> Result<StepCommitOutcome, DiscussionStoreError> {
    if !load_unconsumed_interventions_in_tx(&tx, session_id)?.is_empty() {
        return Ok(StepCommitOutcome::InvalidState);
    }
    let turns = load_turns_in_conn(&tx, session_id)?;
    let Some(final_turn) = turns
        .last()
        .filter(|turn| turn.role == DiscussionRole::Moderator)
    else {
        return Ok(StepCommitOutcome::InvalidState);
    };
    let conclusion_turn_seq = final_turn.turn_seq;
    let epoch_number = load_latest_epoch_number_in_tx(&tx, session_id)?.saturating_add(1);
    if !current_epoch_interventions_reviewed_in_tx(
        &tx,
        session_id,
        epoch_number,
        conclusion_turn_seq,
    )? {
        return Ok(StepCommitOutcome::InvalidState);
    }
    let Some(outcome) = load_multi_party_outcome_in_tx(&tx, session_id)?.flatten() else {
        return Ok(StepCommitOutcome::InvalidState);
    };
    let classified = classify_multi_party_completion(title, epoch_number, Some(&outcome));
    let completion = DiscussionEpochCompletionWire {
        epoch_number,
        conclusion_turn_seq,
        ended_at_ms: now_ms,
        termination_reason: classified.termination_reason,
        consensus_outcome: classified.consensus_outcome,
        has_concrete_disagreement: classified.has_concrete_disagreement,
        summary_headline: classified.summary_headline,
    };
    let record = complete_epoch_in_tx(
        &tx,
        session_id,
        round_counter,
        max_rounds,
        steps,
        &completion,
        now_ms,
        fence,
    )?;
    tx.commit()?;
    Ok(StepCommitOutcome::EpochCompleted(Box::new(record)))
}

/// `Some(outcome axes)` when the session is multi-party (frozen spec and non-empty step
/// attribution, the engine's own discriminator); `None` for legacy sessions.
#[allow(clippy::option_option)]
fn load_multi_party_outcome_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
) -> Result<Option<Option<DiscussionOutcomeAxesWire>>, DiscussionStoreError> {
    let row: Option<(Option<String>, String, Option<String>)> = tx
        .query_row(
            "SELECT spec_json, step_attributions_json, outcome_axes_json FROM discussion_sessions WHERE session_id = ?1",
            params![session_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((Some(_spec), step_attributions_json, outcome_axes_json)) = row else {
        return Ok(None);
    };
    let step_attributions: Vec<serde_json::Value> = serde_json::from_str(&step_attributions_json)?;
    if step_attributions.is_empty() {
        return Ok(None);
    }
    let outcome = outcome_axes_json
        .as_deref()
        .map(serde_json::from_str::<DiscussionOutcomeAxesWire>)
        .transpose()?;
    Ok(Some(outcome))
}

#[allow(clippy::too_many_arguments)]
fn pause_for_extension_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    epoch_number: u32,
    round_counter: u32,
    max_rounds: u32,
    steps: &[DiscussionStepWire],
    reason: String,
    now_ms: i64,
    fence: &RunFence,
) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
    sync_step_identity_rows_in_tx(tx, session_id, steps, None)?;
    let pending_ext = DiscussionPendingExtensionWire {
        epoch_number,
        suggested_extra_rounds: 1,
        reason,
        trigger_kind: "max_rounds_disagreement".to_owned(),
        requested_at_ms: now_ms,
    };
    settle_interrupted_run_artifacts_in_tx(tx, fence, "aborted", now_ms)?;
    let changed = tx.execute(
        r"
        UPDATE discussion_sessions
        SET status = ?1, round_counter = ?2, max_rounds = ?3, steps_json = ?4,
            active_step_json = NULL, pending_extension_json = ?5,
            unavailable_message = NULL, quota_exhausted_role = NULL,
            stopped_by_user = 0, step_started_at_ms = NULL,
            updated_at_ms = ?6, revision = revision + 1
        WHERE session_id = ?7 AND run_generation = ?8 AND status = 'running'
        ",
        params![
            status_to_str(DiscussionStatus::Partial),
            i64::from(round_counter),
            i64::from(max_rounds),
            serde_json::to_string(steps)?,
            serde_json::to_string(&pending_ext)?,
            now_ms,
            session_id,
            i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?,
        ],
    )?;
    if changed != 1 {
        return Err(DiscussionStoreError::StaleRunFence);
    }
    load_record_in_tx(tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)
}

#[allow(clippy::too_many_arguments)]
fn complete_epoch_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    round_counter: u32,
    max_rounds: u32,
    steps: &[DiscussionStepWire],
    completion: &DiscussionEpochCompletionWire,
    now_ms: i64,
    fence: &RunFence,
) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
    sync_step_identity_rows_in_tx(tx, session_id, steps, None)?;
    insert_epoch_completion_in_tx(tx, session_id, completion)?;
    settle_interrupted_run_artifacts_in_tx(tx, fence, "aborted", now_ms)?;
    let changed = tx.execute(
        r"
        UPDATE discussion_sessions
        SET status = ?1, round_counter = ?2, max_rounds = ?3, steps_json = ?4,
            active_step_json = NULL, pending_extension_json = NULL,
            unavailable_message = NULL, quota_exhausted_role = NULL,
            stopped_by_user = 0, step_started_at_ms = NULL,
            updated_at_ms = ?5, revision = revision + 1
        WHERE session_id = ?6 AND run_generation = ?7 AND status = 'running'
        ",
        params![
            status_to_str(DiscussionStatus::Completed),
            i64::from(round_counter),
            i64::from(max_rounds),
            serde_json::to_string(steps)?,
            now_ms,
            session_id,
            i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?,
        ],
    )?;
    if changed != 1 {
        return Err(DiscussionStoreError::StaleRunFence);
    }
    load_record_in_tx(tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)
}

fn load_latest_epoch_number_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
) -> Result<u32, DiscussionStoreError> {
    let raw: i64 = tx.query_row(
        "SELECT COALESCE(MAX(epoch_number), 0) FROM discussion_epoch_completions WHERE session_id = ?1",
        params![session_id],
        |row| row.get(0),
    )?;
    u32_from_i64(raw)
}

fn insert_epoch_completion_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    completion: &DiscussionEpochCompletionWire,
) -> Result<(), DiscussionStoreError> {
    tx.execute(
        r"
        INSERT INTO discussion_epoch_completions (
            session_id, epoch_number, conclusion_turn_seq, ended_at_ms,
            termination_reason, consensus_outcome, has_concrete_disagreement, summary_headline
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
        ",
        params![
            session_id,
            i64::from(completion.epoch_number),
            i64::from(completion.conclusion_turn_seq),
            completion.ended_at_ms,
            termination_reason_to_str(completion.termination_reason),
            consensus_outcome_to_str(completion.consensus_outcome),
            i64::from(completion.has_concrete_disagreement),
            &completion.summary_headline,
        ],
    )?;
    Ok(())
}

fn load_epoch_completions_in_conn(
    conn: &Connection,
    session_id: &str,
) -> Result<Vec<DiscussionEpochCompletionWire>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        r"
        SELECT epoch_number, conclusion_turn_seq, ended_at_ms, termination_reason,
               consensus_outcome, has_concrete_disagreement, summary_headline
        FROM discussion_epoch_completions
        WHERE session_id = ?1
        ORDER BY epoch_number ASC
        ",
    )?;
    let mut rows = stmt.query(params![session_id])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let term_raw: String = row.get(3)?;
        let cons_raw: String = row.get(4)?;
        out.push(DiscussionEpochCompletionWire {
            epoch_number: u32_from_i64(row.get(0)?)?,
            conclusion_turn_seq: u32_from_i64(row.get(1)?)?,
            ended_at_ms: row.get(2)?,
            termination_reason: str_to_termination_reason(&term_raw)?,
            consensus_outcome: str_to_consensus_outcome(&cons_raw)?,
            has_concrete_disagreement: row.get::<_, i64>(5)? != 0,
            summary_headline: row.get(6)?,
        });
    }
    Ok(out)
}

fn load_latest_epoch_completion_in_conn(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<DiscussionEpochCompletionWire>, DiscussionStoreError> {
    conn.query_row(
        r"
        SELECT epoch_number, conclusion_turn_seq, ended_at_ms, termination_reason,
               consensus_outcome, has_concrete_disagreement, summary_headline
        FROM discussion_epoch_completions
        WHERE session_id = ?1
        ORDER BY epoch_number DESC
        LIMIT 1
        ",
        params![session_id],
        |row| {
            let term_raw: String = row.get(3)?;
            let cons_raw: String = row.get(4)?;
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                term_raw,
                cons_raw,
                row.get::<_, i64>(5)?,
                row.get::<_, String>(6)?,
            ))
        },
    )
    .optional()?
    .map(
        |(epoch, seq, ended, term_raw, cons_raw, has_disagree, headline)| {
            Ok(DiscussionEpochCompletionWire {
                epoch_number: u32_from_i64(epoch)?,
                conclusion_turn_seq: u32_from_i64(seq)?,
                ended_at_ms: ended,
                termination_reason: str_to_termination_reason(&term_raw)?,
                consensus_outcome: str_to_consensus_outcome(&cons_raw)?,
                has_concrete_disagreement: has_disagree != 0,
                summary_headline: headline,
            })
        },
    )
    .transpose()
}

fn load_intervention_by_request_id(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    request_id: &str,
) -> Result<Option<DiscussionInterventionReceiptWire>, DiscussionStoreError> {
    tx.query_row(
        r"
        SELECT request_id, assigned_epoch, disposition, committed_at_ms, summary_headline,
               kind, lifecycle, expected_boundary
        FROM discussion_interventions
        WHERE session_id = ?1 AND request_id = ?2
        ",
        params![session_id, request_id],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<String>>(7)?,
            ))
        },
    )
    .optional()?
    .map(
        |(
            req_id,
            epoch,
            disposition,
            committed_at_ms,
            summary_headline,
            kind,
            lifecycle,
            expected_boundary,
        )| {
            Ok(DiscussionInterventionReceiptWire {
                request_id: req_id,
                assigned_epoch: u32_from_i64(epoch)?,
                disposition,
                committed_at_ms,
                summary_headline,
                kind: kind.as_deref().and_then(str_to_intervention_kind),
                lifecycle: lifecycle.as_deref().and_then(str_to_intervention_lifecycle),
                expected_boundary,
            })
        },
    )
    .transpose()
}

fn load_last_intervention_receipt_in_conn(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<DiscussionInterventionReceiptWire>, DiscussionStoreError> {
    conn.query_row(
        r"
        SELECT request_id, assigned_epoch, disposition, committed_at_ms, summary_headline,
               kind, lifecycle, expected_boundary
        FROM discussion_interventions
        WHERE session_id = ?1
        ORDER BY seq DESC
        LIMIT 1
        ",
        params![session_id],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<String>>(7)?,
            ))
        },
    )
    .optional()?
    .map(
        |(
            req_id,
            epoch,
            disposition,
            committed_at_ms,
            summary_headline,
            kind,
            lifecycle,
            expected_boundary,
        )| {
            Ok(DiscussionInterventionReceiptWire {
                request_id: req_id,
                assigned_epoch: u32_from_i64(epoch)?,
                disposition,
                committed_at_ms,
                summary_headline,
                kind: kind.as_deref().and_then(str_to_intervention_kind),
                lifecycle: lifecycle.as_deref().and_then(str_to_intervention_lifecycle),
                expected_boundary,
            })
        },
    )
    .transpose()
}

fn count_unconsumed_interventions_in_conn(
    conn: &Connection,
    session_id: &str,
) -> Result<u32, DiscussionStoreError> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM discussion_interventions WHERE session_id = ?1 AND consumed_at_ms IS NULL",
        params![session_id],
        |row| row.get(0),
    )?;
    u32_from_i64(count)
}

fn parse_legacy_synthetic_plan_timestamp(raw_plan_id: &str) -> Option<i64> {
    let rest = raw_plan_id.strip_prefix("plan-")?;
    let (ts_part, _) = rest.split_once('-')?;
    ts_part.parse::<i64>().ok().filter(|&ts| ts > 0)
}

fn record_plan_launch_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    launch: &RecordDiscussionPlanLaunchWire,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let latest_plan_query = r"
        SELECT plan_id, launches_json
        FROM discussion_plan_history
        WHERE session_id = ?1
        ORDER BY generated_at_ms DESC, rowid DESC
        LIMIT 1
    ";
    let target: Option<(String, String)> = if let Some(ref pid) = launch.plan_id {
        let exact = tx
            .query_row(
                "SELECT plan_id, launches_json FROM discussion_plan_history WHERE session_id = ?1 AND plan_id = ?2",
                params![session_id, pid],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if exact.is_some() {
            exact
        } else if let Some(legacy_ts) = parse_legacy_synthetic_plan_timestamp(pid) {
            let by_timestamp = tx
                .query_row(
                    r"
                    SELECT plan_id, launches_json
                    FROM discussion_plan_history
                    WHERE session_id = ?1 AND generated_at_ms = ?2
                    ORDER BY rowid DESC
                    LIMIT 1
                    ",
                    params![session_id, legacy_ts],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if by_timestamp.is_some() {
                by_timestamp
            } else {
                tx.query_row(latest_plan_query, params![session_id], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .optional()?
            }
        } else {
            None
        }
    } else {
        tx.query_row(latest_plan_query, params![session_id], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?
    };
    let Some((plan_id, _launches_json)) = target else {
        return Err(DiscussionStoreError::PlanNotFound);
    };
    let launches = vec![DiscussionPlanLaunchWire {
        run_id: launch.run_id.clone(),
        execution_mode: launch.execution_mode.clone(),
        title: launch.title.clone(),
        launched_at_ms: launch.launched_at_ms.unwrap_or(now_ms),
    }];
    tx.execute(
        "UPDATE discussion_plan_history SET launches_json = ?1 WHERE plan_id = ?2",
        params![serde_json::to_string(&launches)?, plan_id],
    )?;
    Ok(())
}

fn load_plan_history_in_conn(
    conn: &Connection,
    session_id: &str,
) -> Result<Vec<DiscussionPlanHistoryItemWire>, DiscussionStoreError> {
    let mut stmt = conn.prepare(
        r"
        SELECT plan_id, plan_title, plan_prompt, recommended_mode,
               moderator_model, cited_paths_json, generated_at_ms, launches_json
        FROM discussion_plan_history
        WHERE session_id = ?1
        ORDER BY generated_at_ms DESC, rowid DESC
        LIMIT ?2
        ",
    )?;
    let mut rows = stmt.query(params![
        session_id,
        i64::try_from(MAX_PLAN_HISTORY).unwrap_or(20),
    ])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let cited_json: String = row.get(5)?;
        let launches_json: String = row.get(7)?;
        let mut item = DiscussionPlanHistoryItemWire {
            plan_id: row.get(0)?,
            plan_title: row.get(1)?,
            plan_prompt: row.get(2)?,
            recommended_mode: row.get(3)?,
            moderator_model: row.get(4)?,
            cited_paths: serde_json::from_str(&cited_json)?,
            generated_at_ms: row.get(6)?,
            launches: serde_json::from_str(&launches_json)?,
        };
        repair_persisted_plan_fields(&mut item);
        out.push(item);
    }
    Ok(out)
}

pub(super) fn repair_persisted_plan_fields(item: &mut DiscussionPlanHistoryItemWire) {
    let raw_prompt = item.plan_prompt.trim();
    if raw_prompt.is_empty() {
        return;
    }

    if (raw_prompt.contains("planPrompt")
        || raw_prompt.contains("planTitle")
        || raw_prompt.contains("plan_prompt")
        || raw_prompt.contains("plan_title"))
        && let Some(repaired) = super::handoff::unwrap_persisted_plan_fields(raw_prompt)
    {
        if let Some(title) = repaired.plan_title {
            item.plan_title = title;
        }
        if let Some(prompt) = repaired.plan_prompt {
            item.plan_prompt = prompt;
        }
        if let Some(mode) = repaired.recommended_mode {
            item.recommended_mode = mode;
        }
        if !repaired.cited_paths.is_empty() {
            item.cited_paths = repaired.cited_paths;
        }
        return;
    }

    let cleaned_prompt = super::handoff::sanitize_markdown_text(&item.plan_prompt);
    if cleaned_prompt != item.plan_prompt {
        item.plan_prompt = cleaned_prompt;
    }
    let cleaned_title = super::handoff::strip_cli_directives(&item.plan_title);
    if !cleaned_title.is_empty() && cleaned_title != item.plan_title {
        item.plan_title = cleaned_title;
    }
}

const fn termination_reason_to_str(reason: DiscussionTerminationReason) -> &'static str {
    match reason {
        DiscussionTerminationReason::Converged => "converged",
        DiscussionTerminationReason::MaxRoundsReached => "max_rounds_reached",
        DiscussionTerminationReason::UserStopped => "user_stopped",
        DiscussionTerminationReason::Failed => "failed",
    }
}

fn str_to_termination_reason(
    raw: &str,
) -> Result<DiscussionTerminationReason, DiscussionStoreError> {
    match raw {
        "converged" => Ok(DiscussionTerminationReason::Converged),
        "max_rounds_reached" => Ok(DiscussionTerminationReason::MaxRoundsReached),
        "user_stopped" => Ok(DiscussionTerminationReason::UserStopped),
        "failed" => Ok(DiscussionTerminationReason::Failed),
        _ => Err(DiscussionStoreError::CorruptDatabase),
    }
}

const fn consensus_outcome_to_str(outcome: DiscussionConsensusOutcome) -> &'static str {
    match outcome {
        DiscussionConsensusOutcome::ExplicitConsensus => "explicit_consensus",
        DiscussionConsensusOutcome::RemainingDisagreement => "remaining_disagreement",
        DiscussionConsensusOutcome::InsufficientEvidence => "insufficient_evidence",
    }
}

fn str_to_consensus_outcome(raw: &str) -> Result<DiscussionConsensusOutcome, DiscussionStoreError> {
    match raw {
        "explicit_consensus" => Ok(DiscussionConsensusOutcome::ExplicitConsensus),
        "remaining_disagreement" => Ok(DiscussionConsensusOutcome::RemainingDisagreement),
        "insufficient_evidence" => Ok(DiscussionConsensusOutcome::InsufficientEvidence),
        _ => Err(DiscussionStoreError::CorruptDatabase),
    }
}

/// Atomic patch for v0.2 multi-party session state persisted under run fencing.
#[derive(Debug, Clone)]
pub(crate) struct AssistantAttemptReservationParams<'a> {
    pub reservation_id: &'a str,
    pub phase_id: &'a str,
    pub participant_id: &'a str,
    pub step_id: &'a str,
    pub assistant_index: u8,
    pub run_id: &'a str,
    pub input_sha256: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AssistantReservationOutcome {
    Reserved,
    BudgetSkipped,
    StaleFence,
}

#[derive(Debug, Clone)]
pub(crate) struct AssistantSettlementParams<'a> {
    pub reservation_id: &'a str,
    pub expected_fence: &'a RunFence,
    pub expected_phase_id: &'a str,
    pub expected_participant_id: &'a str,
    pub expected_step_id: &'a str,
    pub expected_assistant_index: u8,
    pub expected_input_sha256: &'a str,
    pub final_status: super::wire::DiscussionAssistantRunStatus,
    pub reason_code: Option<&'a str>,
    pub has_private_report: bool,
    pub latency_ms: Option<u64>,
    pub now_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AssistantSettlementOutcome {
    AcceptedForPrompt,
    RejectedOrFailed,
    AlreadySettled,
}

fn upsert_assistant_receipt_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    receipt: super::wire::DiscussionAssistantReceiptWire,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let raw: String = tx.query_row(
        "SELECT assistant_receipts_json FROM discussion_sessions WHERE session_id = ?1",
        params![session_id],
        |r| r.get(0),
    )?;
    let mut receipts: Vec<super::wire::DiscussionAssistantReceiptWire> =
        serde_json::from_str(&raw).unwrap_or_default();
    if let Some(existing) = receipts
        .iter_mut()
        .find(|r| r.receipt_id == receipt.receipt_id)
    {
        *existing = receipt;
    } else {
        receipts.push(receipt);
    }
    tx.execute(
        "UPDATE discussion_sessions SET assistant_receipts_json = ?1, updated_at_ms = ?2, revision = revision + 1 WHERE session_id = ?3",
        params![serde_json::to_string(&receipts)?, now_ms, session_id],
    )?;
    Ok(())
}

fn update_settled_assistant_receipt_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    receipt_id: &str,
    status: super::wire::DiscussionAssistantRunStatus,
    reason_code: Option<String>,
    latency_ms: Option<u64>,
    now_ms: i64,
) -> Result<(), DiscussionStoreError> {
    let raw: String = tx.query_row(
        "SELECT assistant_receipts_json FROM discussion_sessions WHERE session_id = ?1",
        params![session_id],
        |r| r.get(0),
    )?;
    let mut receipts: Vec<super::wire::DiscussionAssistantReceiptWire> =
        serde_json::from_str(&raw).unwrap_or_default();
    if let Some(existing) = receipts.iter_mut().find(|r| r.receipt_id == receipt_id) {
        existing.status = status;
        existing.reason_code = reason_code;
        existing.budget_settled = true;
        existing.latency_ms = latency_ms;
        existing.updated_at_ms = now_ms;
    }
    tx.execute(
        "UPDATE discussion_sessions SET assistant_receipts_json = ?1, updated_at_ms = ?2, revision = revision + 1 WHERE session_id = ?3",
        params![serde_json::to_string(&receipts)?, now_ms, session_id],
    )?;
    Ok(())
}

#[derive(Debug, Clone, Default)]
#[allow(clippy::option_option)]
pub(crate) struct MultiPartyStatePatch {
    pub spec: Option<DiscussionSpecWire>,
    pub current_phase: Option<DiscussionPhaseKind>,
    pub current_baseline: Option<DiscussionInputBaselineWire>,
    pub budget: Option<DiscussionBudgetStateWire>,
    pub issues: Option<Vec<DiscussionIssueWire>>,
    pub phase_plans: Option<Vec<DiscussionPhasePlanWire>>,
    pub resolution_drafts: Option<Vec<DiscussionResolutionDraftWire>>,
    pub final_stances: Option<Vec<DiscussionFinalStanceWire>>,
    pub participant_failures: Option<Vec<DiscussionParticipantFailureWire>>,
    pub outcome_axes: Option<DiscussionOutcomeAxesWire>,
    pub pause_reason: Option<Option<String>>,
    pub turn_attributions: Option<Vec<DiscussionTurnAttributionWire>>,
    pub step_attributions: Option<Vec<DiscussionStepAttributionWire>>,
    pub prompt_bundle: Option<super::wire::DiscussionFrozenPromptBundle>,
    pub assistant_receipts: Option<Vec<super::wire::DiscussionAssistantReceiptWire>>,
}

/// Non-linear Fork slice computed strictly from completed `stepId` / `phaseId` attribution (`AC24`).
#[derive(Debug, Clone)]
pub(crate) struct NonLinearForkSlice {
    pub effective_up_to_turn_seq: u32,
    pub copied_turns: Vec<DiscussionTurnWire>,
    pub copied_steps: Vec<DiscussionStepWire>,
    pub copied_turn_attributions: Vec<DiscussionTurnAttributionWire>,
    pub copied_step_attributions: Vec<DiscussionStepAttributionWire>,
    pub copied_resolution_drafts: Vec<DiscussionResolutionDraftWire>,
    pub base_round: u32,
}

#[allow(clippy::too_many_lines)]
fn prepare_fork_context_in_tx(
    tx: &rusqlite::Transaction<'_>,
    parent: &StoredDiscussionRecord,
    fork: &ForkSessionRecord<'_>,
    request: Option<&ForkDiscussionRequest>,
) -> Result<
    (
        Option<DiscussionSpecWire>,
        Vec<DiscussionSkillInstructionWire>,
    ),
    DiscussionStoreError,
> {
    let boundary = parent
        .response
        .turns
        .iter()
        .find(|turn| turn.turn_seq == fork.forked_from_turn_seq)
        .ok_or(DiscussionStoreError::InvalidState)?;
    let mut spec = parent.response.spec.clone();
    // Model swaps are the only in-place spec edits. Do not inherit a swap made after
    // the selected turn; the frozen persona/protocol bodies remain unchanged.
    if let Some(spec) = &mut spec {
        let mut rewound = false;
        for participant in &mut spec.participants {
            if participant
                .model_history
                .iter()
                .skip(1)
                .any(|entry| entry.changed_at_ms == boundary.created_at_ms)
            {
                // Millisecond timestamps cannot order a swap against a turn at the
                // same instant. Reject rather than claim an exact historical spec.
                return Err(DiscussionStoreError::InvalidState);
            }
            if participant
                .model_history
                .iter()
                .any(|entry| entry.changed_at_ms > boundary.created_at_ms)
            {
                participant
                    .model_history
                    .retain(|entry| entry.changed_at_ms <= boundary.created_at_ms);
                let model = participant
                    .model_history
                    .last()
                    .ok_or(DiscussionStoreError::InvalidState)?;
                participant.provider = model.provider;
                participant.model_id = model.model_id.clone();
                participant.effect = model.effect.clone();
                rewound = true;
            }
        }
        if rewound {
            spec.spec_revision = 1;
            spec.frozen_at_ms = fork.now_ms;
        }
    }
    let mut replaces_roster = request.is_some_and(|req| req.participants.is_some());
    let inherited_preset = parent.response.context_preset;
    let effective_preset = request
        .and_then(|req| req.context_preset)
        .unwrap_or(inherited_preset);
    if let Some(request) = request {
        if let Some(participants) = &request.participants {
            let mut participants = participants.clone();
            validate_participants(&mut participants)
                .map_err(|_| DiscussionStoreError::InvalidState)?;
            let inherited = spec.as_ref();
            for participant in &mut participants {
                if participant.persona_snapshot.is_none()
                    && let Some(old) =
                        inherited.and_then(|s| s.participant(&participant.participant_id))
                    && old.persona_id == participant.persona_id
                {
                    participant.persona_snapshot = old.persona_snapshot.clone();
                }
            }
            spec = Some(DiscussionSpecWire {
                spec_revision: 1,
                legacy_triad_upgraded: false,
                protocol_id: inherited
                    .map_or_else(|| "inquiry".to_owned(), |s| s.protocol_id.clone()),
                moderator_system_prompt: inherited.and_then(|s| s.moderator_system_prompt.clone()),
                participants,
                reference_scope: inherited.and_then(|s| s.reference_scope.clone()),
                max_concurrency: inherited
                    .map_or(super::wire::DEFAULT_DISCUSSION_MAX_CONCURRENCY, |s| {
                        s.max_concurrency
                    }),
                context_preset: effective_preset,
                frozen_at_ms: fork.now_ms,
                spec_sha256: String::new(),
            });
        }
        // Prompt/scope/preset changes are explicit forks even with an omitted roster.
        if spec.is_none()
            && (request.moderator_system_prompt_id.is_some()
                || request.reference_scope.is_some()
                || request.context_preset.is_some()
                || request
                    .skill_instructions
                    .iter()
                    .any(|skill| skill.participant_id.is_some()))
        {
            spec = Some(DiscussionSpecWire {
                spec_revision: 1,
                legacy_triad_upgraded: true,
                protocol_id: "inquiry".to_owned(),
                moderator_system_prompt: None,
                participants: participants_from_legacy_models(
                    fork.models,
                    Some(fork.personas),
                    fork.now_ms,
                ),
                reference_scope: None,
                max_concurrency: super::wire::DEFAULT_DISCUSSION_MAX_CONCURRENCY,
                context_preset: effective_preset,
                frozen_at_ms: fork.now_ms,
                spec_sha256: String::new(),
            });
        }
    }
    if let Some(spec) = &mut spec {
        if !replaces_roster && request.is_some_and(|req| req.models.is_some()) {
            let models = request
                .and_then(|req| req.models.as_ref())
                .ok_or(DiscussionStoreError::InvalidState)?;
            if models.active_debaters().len() == spec.debater_count() {
                let mut debater_index = 0;
                for participant in &mut spec.participants {
                    let seat = if participant.role == DiscussionSeatRole::Moderator {
                        Some(&models.moderator)
                    } else {
                        let seat = match debater_index {
                            0 => Some(&models.a),
                            1 => Some(&models.b),
                            2 => models.c.as_ref(),
                            3 => models.d.as_ref(),
                            4 => models.e.as_ref(),
                            _ => None,
                        };
                        debater_index += 1;
                        seat
                    };
                    if let Some(seat) = seat {
                        participant.provider = seat.provider;
                        participant.model_id.clone_from(&seat.model_id);
                        participant.effect.clone_from(&seat.effect);
                        participant.assistant_count = seat.assistant_count;
                        participant.assistant.clone_from(&seat.assistant);
                        participant
                            .model_history
                            .push(DiscussionModelHistoryEntryWire {
                                provider: seat.provider,
                                model_id: seat.model_id.clone(),
                                effect: seat.effect.clone(),
                                changed_at_ms: fork.now_ms,
                                reason: Some("fork_model_change".to_owned()),
                            });
                    }
                }
            } else {
                spec.participants =
                    participants_from_legacy_models(models, Some(fork.personas), fork.now_ms);
                replaces_roster = true;
            }
        }
        if let Some(prompt_id) = request.and_then(|req| req.moderator_system_prompt_id.as_deref()) {
            let prompt = resolve_moderator_prompt_snapshot_in_conn(tx, prompt_id)?;
            spec.protocol_id.clone_from(&prompt.id);
            spec.moderator_system_prompt = Some(prompt);
        } else if let Some(moderator) =
            request
                .and_then(|req| req.participants.as_ref())
                .and_then(|parts| {
                    parts
                        .iter()
                        .find(|p| p.role == DiscussionSeatRole::Moderator)
                })
        {
            // An inherited roster carries its already-frozen protocol snapshot.
            // Re-resolving the same ID would silently pick up later catalog edits.
            if let Some(prompt) = &moderator.moderator_system_prompt_snapshot {
                if moderator.moderator_system_prompt_id.as_deref() != Some(&prompt.id)
                    || prompt.sha256 != sha256_hex(&prompt.content)
                {
                    return Err(DiscussionStoreError::InvalidState);
                }
                spec.protocol_id.clone_from(&prompt.id);
                spec.moderator_system_prompt = Some(prompt.clone());
            } else if let Some(prompt_id) = &moderator.moderator_system_prompt_id
                && spec
                    .moderator_system_prompt
                    .as_ref()
                    .is_none_or(|p| &p.id != prompt_id)
            {
                let prompt = resolve_moderator_prompt_snapshot_in_conn(tx, prompt_id)?;
                spec.protocol_id.clone_from(&prompt.id);
                spec.moderator_system_prompt = Some(prompt);
            }
        }
        if let Some(scope) = request.and_then(|req| req.reference_scope.as_ref()) {
            spec.reference_scope = Some(scope.clone());
        }
        spec.context_preset = effective_preset;
        if spec.moderator_system_prompt.is_none() {
            let prompt = resolve_moderator_prompt_snapshot_in_conn(tx, "inquiry")?;
            spec.protocol_id.clone_from(&prompt.id);
            spec.moderator_system_prompt = Some(prompt);
        }
        if request.is_some_and(|req| {
            req.participants.is_some()
                || req.models.is_some()
                || req.moderator_system_prompt_id.is_some()
                || req.reference_scope.is_some()
                || req.context_preset.is_some()
                || !req.skill_instructions.is_empty()
        }) {
            spec.spec_revision = 1;
            spec.frozen_at_ms = fork.now_ms;
        }
        if let Some(prompt) = &spec.moderator_system_prompt {
            let moderator = spec
                .participants
                .iter_mut()
                .find(|p| p.role == DiscussionSeatRole::Moderator)
                .ok_or(DiscussionStoreError::InvalidState)?;
            moderator.moderator_system_prompt_id = Some(prompt.id.clone());
            moderator.moderator_system_prompt_snapshot = Some(prompt.clone());
        }
    }
    let mut skills = parent.skill_instructions.clone();
    let mut replacements = fork.skill_instructions.to_vec();
    if request.is_none_or(|req| req.participants.is_none()) {
        canonicalize_models_skill_participants(&mut replacements, fork.models);
    }
    validate_skill_instructions(&mut replacements, effective_preset)
        .map_err(|_| DiscussionStoreError::InvalidState)?;
    let mut requested_skills = request.map_or_else(Vec::new, |req| req.skill_instructions.clone());
    if request.is_some_and(|req| req.participants.is_none()) {
        let effective_models = request
            .and_then(|req| req.models.as_ref())
            .unwrap_or(fork.models);
        canonicalize_models_skill_participants(&mut requested_skills, effective_models);
    }
    validate_skill_instructions(&mut requested_skills, effective_preset)
        .map_err(|_| DiscussionStoreError::InvalidState)?;
    for incoming in [&replacements[..], &requested_skills[..]] {
        for skill in incoming {
            if let Some(existing) = skills
                .iter_mut()
                .find(|s| s.participant_id == skill.participant_id && s.id == skill.id)
            {
                *existing = skill.clone();
            } else {
                skills.push(skill.clone());
            }
        }
    }
    if let Some(spec) = &mut spec {
        if request.is_some() {
            validate_skill_participants(&requested_skills, &spec.participants)
                .map_err(|_| DiscussionStoreError::InvalidState)?;
        }
        if replaces_roster {
            skills.retain(|skill| {
                skill
                    .participant_id
                    .as_deref()
                    .is_none_or(|id| is_valid_skill_participant_scope(id, &spec.participants))
            });
        }
        validate_skill_participants(&skills, &spec.participants)
            .map_err(|_| DiscussionStoreError::InvalidState)?;
        spec.spec_sha256 = compute_spec_sha256(spec);
    } else if skills.iter().any(|skill| skill.participant_id.is_some()) {
        return Err(DiscussionStoreError::InvalidState);
    }
    // Raw requests can fit while their inherited union exceeds the budget.
    validate_skill_instructions(&mut skills, effective_preset)
        .map_err(|_| DiscussionStoreError::InvalidState)?;
    Ok((spec, skills))
}

fn fork_initial_state_patch(
    parent: &StoredDiscussionRecord,
    fork: &ForkSessionRecord<'_>,
    step_ids: &[StepIdentity],
    spec: Option<DiscussionSpecWire>,
) -> MultiPartyStatePatch {
    let copied_seqs: std::collections::HashSet<_> = fork
        .copied_turns
        .iter()
        .filter(|turn| turn.turn_seq <= fork.forked_from_turn_seq)
        .map(|turn| turn.turn_seq)
        .collect();
    let turn_attrs: Vec<_> = parent
        .response
        .turn_attributions
        .iter()
        .filter(|attr| copied_seqs.contains(&attr.turn_seq))
        .cloned()
        .collect();
    let step_attrs: Vec<_> = parent
        .response
        .step_attributions
        .iter()
        .filter_map(|attr| {
            step_ids
                .iter()
                .position(|id| id.0 == attr.step_id)
                .map(|index| {
                    let mut copied = attr.clone();
                    copied.step_index = index;
                    copied
                })
        })
        .collect();
    let drafts: Vec<_> = parent
        .response
        .resolution_drafts
        .iter()
        .filter(|draft| copied_seqs.contains(&draft.published_turn_seq))
        .cloned()
        .collect();
    let last_attr = turn_attrs.iter().max_by_key(|attr| attr.turn_seq);
    let current_phase = last_attr
        .and_then(|turn| {
            step_attrs
                .iter()
                .find(|step| Some(&step.step_id) == turn.step_id.as_ref())
        })
        .map(|attr| attr.phase_kind);
    let inputs_changed = spec.as_ref().is_some_and(|child| {
        parent.response.spec.as_ref().is_none_or(|parent| {
            child.reference_scope != parent.reference_scope
                || child.moderator_system_prompt != parent.moderator_system_prompt
                || child.participants != parent.participants
        })
    });
    let current_baseline = parent
        .response
        .current_baseline
        .as_ref()
        .filter(|baseline| {
            !inputs_changed
                && last_attr
                    .is_some_and(|attr| attr.baseline_id.as_deref() == Some(&baseline.baseline_id))
        })
        .cloned();
    MultiPartyStatePatch {
        spec,
        current_phase,
        current_baseline,
        resolution_drafts: Some(drafts),
        final_stances: Some(
            parent
                .response
                .final_stances
                .iter()
                .filter(|stance| {
                    stance
                        .turn_seq
                        .is_some_and(|seq| copied_seqs.contains(&seq))
                })
                .cloned()
                .collect(),
        ),
        turn_attributions: Some(turn_attrs),
        step_attributions: Some(step_attrs),
        prompt_bundle: parent
            .frozen_prompt_bundle()
            .map(|b| b.fork_inherited(fork.now_ms)),
        assistant_receipts: Some(
            parent
                .response
                .assistant_receipts
                .iter()
                .filter(|r| step_ids.iter().any(|sid| sid.0 == r.step_id))
                .cloned()
                .collect(),
        ),
        ..MultiPartyStatePatch::default()
    }
}

impl DiscussionStore {
    /// Persist initial frozen `DiscussionSpec`, `InputBaseline`, `Budget`, and step attributions
    /// immediately upon creating a unified multi-party session.
    pub(crate) fn set_initial_multi_party_state(
        &mut self,
        session_id: &str,
        patch: &MultiPartyStatePatch,
        now_ms: i64,
    ) -> Result<StoredDiscussionRecord, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        apply_multi_party_patch_in_tx(&tx, session_id, patch, now_ms, None)?;
        let record =
            load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(record)
    }

    /// Persist v0.2 multi-party state transitions atomically under the active `RunFence`.
    pub(crate) fn persist_multi_party_state_fenced(
        &mut self,
        fence: &RunFence,
        patch: &MultiPartyStatePatch,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        apply_multi_party_patch_in_tx(&tx, &fence.session_id, patch, now_ms, Some(fence))?;
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    pub(crate) fn record_assistant_skip_fenced(
        &mut self,
        fence: &RunFence,
        receipt: super::wire::DiscussionAssistantReceiptWire,
        now_ms: i64,
    ) -> Result<bool, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if check_run_fence_in_tx(&tx, fence)? != RunFenceState::Running {
            return Ok(false);
        }
        upsert_assistant_receipt_in_tx(&tx, &fence.session_id, receipt, now_ms)?;
        tx.commit()?;
        Ok(true)
    }

    pub(crate) fn reserve_assistant_call_fenced(
        &mut self,
        fence: &RunFence,
        mandatory_future_core_calls: u32,
        params: &AssistantAttemptReservationParams<'_>,
        mut receipt: super::wire::DiscussionAssistantReceiptWire,
        now_ms: i64,
    ) -> Result<AssistantReservationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if check_run_fence_in_tx(&tx, fence)? != RunFenceState::Running {
            return Ok(AssistantReservationOutcome::StaleFence);
        }
        let budget_raw: Option<String> = tx.query_row(
            "SELECT budget_json FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |r| r.get(0),
        )?;
        let Some(raw) = budget_raw else {
            return Ok(AssistantReservationOutcome::StaleFence);
        };
        let mut budget: DiscussionBudgetStateWire = serde_json::from_str(&raw)?;
        if !budget.consume_optional_general_call(mandatory_future_core_calls, true, false, false) {
            receipt.status = super::wire::DiscussionAssistantRunStatus::Skipped;
            receipt.reason_code = Some("budget_exhausted".to_owned());
            receipt.budget_settled = true;
            receipt.updated_at_ms = now_ms;
            upsert_assistant_receipt_in_tx(&tx, &fence.session_id, receipt, now_ms)?;
            tx.commit()?;
            return Ok(AssistantReservationOutcome::BudgetSkipped);
        }
        tx.execute(
            r"
            INSERT INTO discussion_assistant_attempts (
                reservation_id, session_id, run_generation, phase_id, participant_id,
                step_id, assistant_index, run_id, input_sha256, state, settled,
                created_at_ms, updated_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'reserved', 0, ?10, ?10)
            ",
            params![
                params.reservation_id,
                fence.session_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                params.phase_id,
                params.participant_id,
                params.step_id,
                i64::from(params.assistant_index),
                params.run_id,
                params.input_sha256,
                now_ms,
            ],
        )?;
        tx.execute(
            "UPDATE discussion_sessions SET budget_json = ?1, updated_at_ms = ?2, revision = revision + 1 WHERE session_id = ?3",
            params![serde_json::to_string(&budget)?, now_ms, fence.session_id],
        )?;
        upsert_assistant_receipt_in_tx(&tx, &fence.session_id, receipt, now_ms)?;
        tx.commit()?;
        Ok(AssistantReservationOutcome::Reserved)
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn settle_assistant_call_fenced(
        &mut self,
        params: &AssistantSettlementParams<'_>,
    ) -> Result<AssistantSettlementOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<(i64, String, String, String, i64, String, i64)> = tx
            .query_row(
                r"
                SELECT run_generation, phase_id, participant_id, step_id, assistant_index, input_sha256, settled
                FROM discussion_assistant_attempts
                WHERE reservation_id = ?1 AND session_id = ?2
                ",
                params![params.reservation_id, params.expected_fence.session_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .optional()?;
        let Some((gen_raw, row_phase, row_pid, row_step, row_idx, row_hash, settled_raw)) =
            existing
        else {
            return Ok(AssistantSettlementOutcome::AlreadySettled);
        };
        if settled_raw != 0 {
            return Ok(AssistantSettlementOutcome::AlreadySettled);
        }
        let fence_live =
            check_run_fence_in_tx(&tx, params.expected_fence)? == RunFenceState::Running;
        let identity_matches = fence_live
            && u64_from_i64(gen_raw)? == params.expected_fence.generation
            && row_phase == params.expected_phase_id
            && row_pid == params.expected_participant_id
            && row_step == params.expected_step_id
            && row_idx == i64::from(params.expected_assistant_index)
            && row_hash == params.expected_input_sha256;

        let (effective_status, effective_reason, accepted) = if identity_matches
            && params.final_status == super::wire::DiscussionAssistantRunStatus::Completed
            && params.has_private_report
        {
            (
                super::wire::DiscussionAssistantRunStatus::Completed,
                params.reason_code.map(str::to_owned),
                true,
            )
        } else if !identity_matches
            && params.final_status == super::wire::DiscussionAssistantRunStatus::Completed
        {
            (
                super::wire::DiscussionAssistantRunStatus::Cancelled,
                Some("stale_fence_or_input_mismatch".to_owned()),
                false,
            )
        } else {
            (
                params.final_status,
                params.reason_code.map(str::to_owned),
                false,
            )
        };

        let state_label = match effective_status {
            super::wire::DiscussionAssistantRunStatus::Completed => "completed",
            super::wire::DiscussionAssistantRunStatus::Cancelled => "cancelled",
            super::wire::DiscussionAssistantRunStatus::Skipped => "skipped",
            super::wire::DiscussionAssistantRunStatus::Failed
            | super::wire::DiscussionAssistantRunStatus::Running => "failed",
        };
        let changed = tx.execute(
            "UPDATE discussion_assistant_attempts SET state = ?1, settled = 1, updated_at_ms = ?2 WHERE reservation_id = ?3 AND session_id = ?4 AND settled = 0",
            params![
                state_label,
                params.now_ms,
                params.reservation_id,
                params.expected_fence.session_id,
            ],
        )?;
        if changed != 1 {
            return Ok(AssistantSettlementOutcome::AlreadySettled);
        }

        update_settled_assistant_receipt_in_tx(
            &tx,
            &params.expected_fence.session_id,
            params.reservation_id,
            effective_status,
            effective_reason,
            params.latency_ms,
            params.now_ms,
        )?;
        tx.commit()?;
        if accepted {
            Ok(AssistantSettlementOutcome::AcceptedForPrompt)
        } else {
            Ok(AssistantSettlementOutcome::RejectedOrFailed)
        }
    }

    pub(crate) fn try_consume_optional_call_fenced(
        &mut self,
        fence: &RunFence,
        mandatory_future_core_calls: u32,
        is_retry: bool,
        is_repair: bool,
        now_ms: i64,
    ) -> Result<Option<DiscussionBudgetStateWire>, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if check_run_fence_in_tx(&tx, fence)? != RunFenceState::Running {
            return Ok(None);
        }
        let budget_raw: Option<String> = tx.query_row(
            "SELECT budget_json FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |r| r.get(0),
        )?;
        let Some(raw) = budget_raw else {
            return Ok(None);
        };
        let mut budget: DiscussionBudgetStateWire = serde_json::from_str(&raw)?;
        if !budget.consume_optional_general_call(
            mandatory_future_core_calls,
            false,
            is_retry,
            is_repair,
        ) {
            return Ok(None);
        }
        tx.execute(
            "UPDATE discussion_sessions SET budget_json = ?1, updated_at_ms = ?2, revision = revision + 1 WHERE session_id = ?3",
            params![serde_json::to_string(&budget)?, now_ms, fence.session_id],
        )?;
        tx.commit()?;
        Ok(Some(budget))
    }

    /// Replace dynamic steps + step attributions under `RunFence` (e.g. Phase 2 -> 3, 3.5 -> 4,
    /// or `PremiseOverride` immediate phase restart).
    pub(crate) fn append_fenced_phase_steps(
        &mut self,
        fence: &RunFence,
        new_steps: &[DiscussionStepWire],
        new_step_attributions: &[DiscussionStepAttributionWire],
        patch: &MultiPartyStatePatch,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        let existing_steps_json: String = tx.query_row(
            "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |row| row.get(0),
        )?;
        let mut steps: Vec<DiscussionStepWire> = serde_json::from_str(&existing_steps_json)?;
        let base_len = steps.len();
        for (offset, step) in new_steps.iter().cloned().enumerate() {
            let mut s = step;
            s.step_index = base_len + offset;
            steps.push(s);
        }
        let step_ids = sync_step_identity_rows_in_tx(&tx, &fence.session_id, &steps, None)?;

        let existing_attrs_json: String = tx.query_row(
            "SELECT step_attributions_json FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |row| row.get(0),
        )?;
        let mut attrs: Vec<DiscussionStepAttributionWire> =
            serde_json::from_str(&existing_attrs_json)?;
        for (offset, attr) in new_step_attributions.iter().cloned().enumerate() {
            let idx = base_len + offset;
            let mut a = attr;
            a.step_index = idx;
            if let Some(sid) = step_ids.get(idx) {
                a.step_id.clone_from(&sid.0);
            }
            attrs.push(a);
        }

        let mut full_patch = patch.clone();
        full_patch.step_attributions = Some(attrs);
        tx.execute(
            r"
            UPDATE discussion_sessions
            SET steps_json = ?1, updated_at_ms = ?2, revision = revision + 1
            WHERE session_id = ?3 AND run_generation = ?4 AND status = 'running'
            ",
            params![
                serde_json::to_string(&steps)?,
                now_ms,
                fence.session_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
            ],
        )?;
        apply_multi_party_patch_in_tx(&tx, &fence.session_id, &full_patch, now_ms, Some(fence))?;
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    /// Start a multi-party continuation epoch in one fenced write: archive the finished epoch's
    /// working state, reset `issues`/`phasePlans`/`resolutionDrafts`/`finalStances`/`outcomeAxes`,
    /// install the re-armed `budget` and the new epoch's `baseline`, clear any pause, and drop
    /// dangling unattributed non-completed (legacy follow-up) steps the multi-party loop can
    /// never run.
    pub(crate) fn begin_multi_party_epoch_fenced(
        &mut self,
        fence: &RunFence,
        archive: &DiscussionEpochArchiveWire,
        budget: &DiscussionBudgetStateWire,
        baseline: &DiscussionInputBaselineWire,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        let archives_json: String = tx.query_row(
            "SELECT epoch_archives_json FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |row| row.get(0),
        )?;
        let mut archives: Vec<DiscussionEpochArchiveWire> = serde_json::from_str(&archives_json)?;
        // Archiving is once per epoch: a resume mid-continuation never archives again.
        if archives
            .last()
            .is_some_and(|last| last.epoch_number >= archive.epoch_number)
        {
            return Ok(AttemptMutationOutcome::InvalidState);
        }
        let (kept, attrs) = drop_dangling_unattributed_steps_in_tx(&tx, &fence.session_id)?;
        archives.push(archive.clone());
        let changed = tx.execute(
            r"
            UPDATE discussion_sessions
            SET steps_json = ?1, step_attributions_json = ?2, epoch_archives_json = ?3,
                issues_json = '[]', phase_plans_json = '[]', resolution_drafts_json = '[]',
                final_stances_json = '[]', outcome_axes_json = NULL,
                current_phase = ?4, current_baseline_json = ?5, budget_json = ?6,
                pause_reason = NULL, unavailable_message = NULL, active_step_json = NULL,
                intervention_admission_closed = 0,
                updated_at_ms = ?7, revision = revision + 1
            WHERE session_id = ?8 AND run_generation = ?9 AND status = 'running'
            ",
            params![
                serde_json::to_string(&kept)?,
                serde_json::to_string(&attrs)?,
                serde_json::to_string(&archives)?,
                DiscussionPhaseKind::Phase2IssueStructuring.as_str(),
                serde_json::to_string(baseline)?,
                serde_json::to_string(budget)?,
                now_ms,
                fence.session_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
            ],
        )?;
        if changed != 1 {
            return Ok(AttemptMutationOutcome::StaleFence);
        }
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    /// Multi-party phase barrier: consume every queued intervention into a human turn
    /// (`round_index`, `step_label`) under the run fence. `None` when nothing was queued;
    /// otherwise `Applied` with the refreshed record (or the fence failure).
    pub(crate) fn consume_interventions_fenced(
        &mut self,
        fence: &RunFence,
        round_index: u32,
        step_label: &str,
        close_admission: bool,
        now_ms: i64,
    ) -> Result<Option<AttemptMutationOutcome>, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(Some(AttemptMutationOutcome::NotFound)),
            RunFenceState::Stale => return Ok(Some(AttemptMutationOutcome::StaleFence)),
            RunFenceState::NotRunning => return Ok(Some(AttemptMutationOutcome::InvalidState)),
            RunFenceState::Running => {}
        }
        let interventions = load_unconsumed_interventions_in_tx(&tx, &fence.session_id)?;
        if interventions.is_empty() && !close_admission {
            return Ok(None);
        }
        if !interventions.is_empty() {
            consume_interventions_into_turns_in_tx(
                &tx,
                &fence.session_id,
                &interventions,
                round_index,
                step_label,
                now_ms,
            )?;
        }
        tx.execute(
            "UPDATE discussion_sessions SET intervention_admission_closed = CASE WHEN ?1 THEN 1 ELSE intervention_admission_closed END, updated_at_ms = ?2, revision = revision + 1 WHERE session_id = ?3",
            params![i64::from(close_admission), now_ms, fence.session_id],
        )?;
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(Some(AttemptMutationOutcome::Applied(Box::new(record))))
    }

    /// Finish a running multi-party session whose latest epoch is already completed without
    /// starting a continuation epoch (no follow-up pending, or the user declined to fund one):
    /// the previous epoch's result stands and the pause state is cleared.
    pub(crate) fn complete_multi_party_without_epoch_fenced(
        &mut self,
        fence: &RunFence,
        budget: &DiscussionBudgetStateWire,
        now_ms: i64,
    ) -> Result<AttemptMutationOutcome, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_run_fence_in_tx(&tx, fence)? {
            RunFenceState::NotFound => return Ok(AttemptMutationOutcome::NotFound),
            RunFenceState::Stale => return Ok(AttemptMutationOutcome::StaleFence),
            RunFenceState::NotRunning => return Ok(AttemptMutationOutcome::InvalidState),
            RunFenceState::Running => {}
        }
        let (kept, attrs) = drop_dangling_unattributed_steps_in_tx(&tx, &fence.session_id)?;
        settle_interrupted_run_artifacts_in_tx(&tx, fence, "aborted", now_ms)?;
        let changed = tx.execute(
            r"
            UPDATE discussion_sessions
            SET status = ?1, budget_json = ?2, pause_reason = NULL, unavailable_message = NULL,
                active_step_json = NULL, quota_exhausted_role = NULL, stopped_by_user = 0,
                step_started_at_ms = NULL, updated_at_ms = ?3, revision = revision + 1,
                steps_json = ?6, step_attributions_json = ?7
            WHERE session_id = ?4 AND run_generation = ?5 AND status = 'running'
            ",
            params![
                status_to_str(DiscussionStatus::Completed),
                serde_json::to_string(budget)?,
                now_ms,
                fence.session_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                serde_json::to_string(&kept)?,
                serde_json::to_string(&attrs)?,
            ],
        )?;
        if changed != 1 {
            return Ok(AttemptMutationOutcome::StaleFence);
        }
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(AttemptMutationOutcome::Applied(Box::new(record)))
    }

    /// Park a non-running multi-party session whose follow-up cannot fund a continuation epoch:
    /// queued interventions become human turns now (never lost or duplicated), the budget waits
    /// for a top-up tied to the next epoch's Phase 2, and nothing is dispatched (`AC19`).
    pub(crate) fn park_multi_party_followup(
        &mut self,
        session_id: &str,
        waiting_budget: &DiscussionBudgetStateWire,
        message: &str,
        now_ms: i64,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let status_raw: Option<String> = tx
            .query_row(
                "SELECT status FROM discussion_sessions WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(status_raw) = status_raw else {
            return Ok(None);
        };
        if str_to_status(&status_raw)? == DiscussionStatus::Running {
            return Err(DiscussionStoreError::InvalidState);
        }
        let interventions = load_unconsumed_interventions_in_tx(&tx, session_id)?;
        consume_interventions_into_turns_in_tx(
            &tx,
            session_id,
            &interventions,
            MULTI_PARTY_FOLLOWUP_ROUND,
            MULTI_PARTY_FOLLOWUP_LABEL,
            now_ms,
        )?;
        tx.execute(
            r"
            UPDATE discussion_sessions
            SET budget_json = ?1, pause_reason = 'budget_waiting', unavailable_message = ?2,
                status = CASE WHEN status = 'completed' THEN 'partial' ELSE status END,
                updated_at_ms = ?3, revision = revision + 1
            WHERE session_id = ?4 AND status != 'running'
            ",
            params![
                serde_json::to_string(waiting_budget)?,
                message,
                now_ms,
                session_id
            ],
        )?;
        let record =
            load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(Some(record))
    }

    /// Record ALL concurrent seat failures without overwriting each other and pause session (`AC17`).
    ///
    /// `state_patch` (budget, turn attributions, ...) is written in the same transaction as the
    /// pause so in-flight accounting is never lost when the run stops. Attempts still `registered`
    /// become `unknown` exactly like [`Self::finish_fenced_run`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_participant_failures_and_pause(
        &mut self,
        fence: &RunFence,
        new_failures: &[DiscussionParticipantFailureWire],
        pause_reason: &str,
        unavailable_message: &str,
        quota_exhausted_role: Option<DiscussionParticipantRole>,
        state_patch: Option<&MultiPartyStatePatch>,
        now_ms: i64,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if check_run_fence_in_tx(&tx, fence)? != RunFenceState::Running {
            return Ok(None);
        }
        if let Some(patch) = state_patch {
            apply_multi_party_patch_in_tx(&tx, &fence.session_id, patch, now_ms, Some(fence))?;
        }
        let existing_json: String = tx.query_row(
            "SELECT participant_failures_json FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |row| row.get(0),
        )?;
        let mut failures: Vec<DiscussionParticipantFailureWire> =
            serde_json::from_str(&existing_json)?;
        for f in new_failures {
            if !failures.iter().any(|existing| {
                existing.participant_id == f.participant_id && existing.step_id == f.step_id
            }) {
                failures.push(f.clone());
            }
        }
        let run_gen =
            i64::try_from(fence.generation).map_err(|_| DiscussionStoreError::CorruptDatabase)?;
        let steps_json: String = tx.query_row(
            "SELECT steps_json FROM discussion_sessions WHERE session_id = ?1",
            params![fence.session_id],
            |row| row.get(0),
        )?;
        let mut steps: Vec<DiscussionStepWire> = serde_json::from_str(&steps_json)?;
        for step in &mut steps {
            if matches!(
                step.status,
                DiscussionStepStatus::Running | DiscussionStepStatus::Pending
            ) {
                step.status = DiscussionStepStatus::Stopped;
            }
        }
        settle_interrupted_run_artifacts_in_tx(&tx, fence, "aborted", now_ms)?;
        let changed = tx.execute(
            r"
            UPDATE discussion_sessions
            SET status = 'partial',
                steps_json = ?1,
                active_step_json = NULL,
                unavailable_message = ?2,
                quota_exhausted_role = ?3,
                participant_failures_json = ?4,
                pause_reason = ?5,
                stopped_by_user = 0,
                step_started_at_ms = NULL,
                updated_at_ms = ?6,
                revision = revision + 1
            WHERE session_id = ?7 AND run_generation = ?8 AND status = 'running'
            ",
            params![
                serde_json::to_string(&steps)?,
                unavailable_message,
                quota_exhausted_role.map(participant_role_to_str),
                serde_json::to_string(&failures)?,
                pause_reason,
                now_ms,
                fence.session_id,
                run_gen,
            ],
        )?;
        if changed != 1 {
            return Ok(None);
        }
        let record = load_record_in_tx(&tx, &fence.session_id)?
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        checkpoint_wal_passive(&self.conn);
        Ok(Some(record))
    }

    /// Put a non-running session into `budget_waiting` when follow-up interventions exceed remaining
    /// budget without auto-increasing budget or dispatching any model calls (`AC19`).
    pub(crate) fn mark_budget_waiting(
        &mut self,
        session_id: &str,
        required_min: u32,
        required_max: u32,
        now_ms: i64,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let budget_json: Option<String> = tx
            .query_row(
                "SELECT budget_json FROM discussion_sessions WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        let Some(raw) = budget_json else {
            return Ok(None);
        };
        let mut budget: DiscussionBudgetStateWire = serde_json::from_str(&raw)?;
        // A follow-up wait is not tied to one optional phase of the running epoch.
        budget.clear_top_up_wait();
        budget.mark_waiting_for_top_up(required_min, required_max);
        tx.execute(
            r"
            UPDATE discussion_sessions
            SET budget_json = ?1,
                pause_reason = 'budget_waiting',
                status = CASE WHEN status = 'completed' THEN 'partial' ELSE status END,
                updated_at_ms = ?2,
                revision = revision + 1
            WHERE session_id = ?3 AND status != 'running'
            ",
            params![serde_json::to_string(&budget)?, now_ms, session_id],
        )?;
        let record =
            load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(Some(record))
    }

    /// Apply failed-seat model swaps (bumping `specRevision` and appending `modelHistory` without
    /// altering historical turns) and/or explicit user budget top-up while paused (`AC05`, `AC17`).
    pub(crate) fn apply_paused_spec_updates(
        &mut self,
        session_id: &str,
        swaps: &[ParticipantModelSwapWire],
        extra_call_budget: Option<u32>,
        now_ms: i64,
    ) -> Result<Option<StoredDiscussionRecord>, DiscussionStoreError> {
        if swaps.is_empty() && extra_call_budget.is_none() {
            return self.get_session(session_id);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<(String, Option<String>, Option<String>, String)> = tx
            .query_row(
                "SELECT status, spec_json, budget_json, participant_failures_json FROM discussion_sessions WHERE session_id = ?1",
                params![session_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((status_raw, spec_json, budget_json, failures_json)) = row else {
            return Ok(None);
        };
        if str_to_status(&status_raw)? == DiscussionStatus::Running {
            return Err(DiscussionStoreError::InvalidState);
        }
        let mut new_spec_json = spec_json.clone();
        let mut new_spec_rev: Option<i64> = None;
        let mut new_models_json: Option<String> = None;
        let mut failures: Vec<DiscussionParticipantFailureWire> =
            serde_json::from_str(&failures_json)?;

        if !swaps.is_empty()
            && let Some(raw_spec) = spec_json
        {
            let mut spec: DiscussionSpecWire = serde_json::from_str(&raw_spec)?;
            for swap in swaps {
                let Some(participant) = spec
                    .participants
                    .iter_mut()
                    .find(|p| p.participant_id == swap.participant_id)
                else {
                    return Err(DiscussionStoreError::InvalidState);
                };
                participant.provider = swap.provider;
                participant.model_id.clone_from(&swap.model_id);
                participant.effect.clone_from(&swap.effect);
                participant
                    .model_history
                    .push(DiscussionModelHistoryEntryWire {
                        provider: swap.provider,
                        model_id: swap.model_id.clone(),
                        effect: swap.effect.clone(),
                        changed_at_ms: now_ms,
                        reason: swap
                            .reason
                            .clone()
                            .or_else(|| Some("paused_model_swap".to_owned())),
                    });
                failures.retain(|f| f.participant_id != swap.participant_id);
            }
            spec.spec_revision = spec.spec_revision.saturating_add(1);
            spec.spec_sha256 = compute_spec_sha256(&spec);
            new_spec_rev = Some(i64::from(spec.spec_revision));
            if let Ok(derived_models) = legacy_models_from_participants(&spec.participants) {
                new_models_json = Some(serde_json::to_string(&derived_models)?);
            }
            new_spec_json = Some(serde_json::to_string(&spec)?);
        }

        let new_budget_json =
            if let (Some(extra), Some(raw_budget)) = (extra_call_budget, budget_json) {
                let mut budget: DiscussionBudgetStateWire = serde_json::from_str(&raw_budget)?;
                budget.apply_user_top_up(extra);
                Some(serde_json::to_string(&budget)?)
            } else {
                None
            };

        tx.execute(
            r"
            UPDATE discussion_sessions
            SET spec_revision = COALESCE(?1, spec_revision),
                spec_json = COALESCE(?2, spec_json),
                models_json = COALESCE(?3, models_json),
                budget_json = COALESCE(?4, budget_json),
                participant_failures_json = ?5,
                updated_at_ms = ?6,
                revision = revision + 1
            WHERE session_id = ?7 AND status != 'running'
            ",
            params![
                new_spec_rev,
                new_spec_json,
                new_models_json,
                new_budget_json,
                serde_json::to_string(&failures)?,
                now_ms,
                session_id,
            ],
        )?;
        let record =
            load_record_in_tx(&tx, session_id)?.ok_or(DiscussionStoreError::CorruptDatabase)?;
        tx.commit()?;
        Ok(Some(record))
    }

    /// Compute a non-linear Fork slice strictly from completed `stepId`s and/or `phaseId` (`AC24`),
    /// never slicing linearly by `copied_ai_count`.
    #[allow(clippy::too_many_lines, clippy::unused_self)]
    pub(crate) fn compute_nonlinear_fork_slice(
        &self,
        parent: &StoredDiscussionRecord,
        up_to_turn_seq: u32,
        up_to_phase_id: Option<&str>,
    ) -> Result<NonLinearForkSlice, DiscussionStoreError> {
        let effective_up_to_turn_seq = if let Some(phase_id) = up_to_phase_id {
            let max_in_phase = parent
                .response
                .turn_attributions
                .iter()
                .filter(|attr| attr.phase_id.as_deref() == Some(phase_id))
                .map(|attr| attr.turn_seq)
                .max();
            match max_in_phase {
                Some(seq) => seq,
                None if up_to_turn_seq > 0 => up_to_turn_seq,
                None => return Err(DiscussionStoreError::InvalidState),
            }
        } else {
            up_to_turn_seq
        };

        let copied_turns: Vec<DiscussionTurnWire> = parent
            .response
            .turns
            .iter()
            .filter(|turn| turn.turn_seq <= effective_up_to_turn_seq)
            .cloned()
            .collect();

        // Collect exact completed step_ids from turn_step_ids (non-linear / out-of-order safe).
        let mut completed_step_ids = std::collections::HashSet::new();
        for (turn, maybe_step_id) in parent
            .response
            .turns
            .iter()
            .zip(parent.turn_step_ids.iter())
        {
            if turn.turn_seq <= effective_up_to_turn_seq
                && turn.role != DiscussionRole::Human
                && let Some(step_id) = maybe_step_id
            {
                completed_step_ids.insert(step_id.0.clone());
            }
        }

        // Also include phase boundary steps if `up_to_phase_id` was provided.
        let mut max_included_idx = None;
        for (idx, step_id) in parent.step_ids.iter().enumerate() {
            if completed_step_ids.contains(&step_id.0) {
                max_included_idx = Some(max_included_idx.map_or(idx, |m: usize| m.max(idx)));
            }
        }
        if let Some(phase_id) = up_to_phase_id {
            for attr in &parent.response.step_attributions {
                if attr.phase_id == phase_id {
                    max_included_idx = Some(
                        max_included_idx.map_or(attr.step_index, |m: usize| m.max(attr.step_index)),
                    );
                }
            }
        }

        let mut copied_steps = Vec::new();
        let mut copied_step_attributions = Vec::new();
        if let Some(last_idx) = max_included_idx {
            for (idx, step) in parent.response.steps.iter().take(last_idx + 1).enumerate() {
                let sid = parent.step_ids.get(idx).map_or("", |s| s.0.as_str());
                let mut cloned = step.clone();
                cloned.step_index = idx;
                cloned.status = if completed_step_ids.contains(sid) {
                    DiscussionStepStatus::Completed
                } else {
                    DiscussionStepStatus::Pending
                };
                copied_steps.push(cloned);
                if let Some(attr) = parent
                    .response
                    .step_attributions
                    .iter()
                    .find(|a| a.step_id == sid || a.step_index == idx)
                {
                    let mut cloned_attr = attr.clone();
                    cloned_attr.step_index = idx;
                    copied_step_attributions.push(cloned_attr);
                }
            }
        }

        let copied_turn_attributions: Vec<DiscussionTurnAttributionWire> = parent
            .response
            .turn_attributions
            .iter()
            .filter(|a| a.turn_seq <= effective_up_to_turn_seq)
            .cloned()
            .collect();
        let copied_resolution_drafts: Vec<DiscussionResolutionDraftWire> = parent
            .response
            .resolution_drafts
            .iter()
            .filter(|d| d.published_turn_seq <= effective_up_to_turn_seq)
            .cloned()
            .collect();
        let base_round = copied_turns
            .iter()
            .map(|turn| turn.round_index)
            .max()
            .unwrap_or(1);

        Ok(NonLinearForkSlice {
            effective_up_to_turn_seq,
            copied_turns,
            copied_steps,
            copied_turn_attributions,
            copied_step_attributions,
            copied_resolution_drafts,
            base_round,
        })
    }

    /// Mark consumed interventions as `reviewed` after the Moderator addresses them.
    pub(crate) fn mark_applied_interventions_reviewed_fenced(
        &mut self,
        fence: &RunFence,
    ) -> Result<(), DiscussionStoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if check_run_fence_in_tx(&tx, fence)? != RunFenceState::Running {
            return Ok(());
        }
        tx.execute(
            "UPDATE discussion_interventions SET lifecycle = 'reviewed' WHERE session_id = ?1 AND lifecycle = 'applied'",
            params![fence.session_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// List built-in (`inquiry`, `comparison`, `ideation`) + custom Moderator System Prompts (`AC25`).
    pub(crate) fn list_moderator_prompts(
        &self,
    ) -> Result<Vec<ModeratorSystemPromptItemWire>, DiscussionStoreError> {
        let mut prompts = builtin_moderator_prompts();
        let mut stmt = self.conn.prepare(
            r"
            SELECT prompt_id, display_name, description, protocol_kind, instructions, sha256, updated_at_ms
            FROM discussion_moderator_prompts
            ORDER BY updated_at_ms DESC, prompt_id ASC
            ",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            prompts.push(ModeratorSystemPromptItemWire {
                prompt_id: row.get(0)?,
                display_name: row.get(1)?,
                description: row.get(2)?,
                protocol_kind: row.get(3)?,
                instructions: row.get(4)?,
                built_in: false,
                sha256: row.get(5)?,
                updated_at_ms: row.get(6)?,
            });
        }
        Ok(prompts)
    }

    /// Resolve one built-in or custom Moderator System Prompt into an immutable frozen snapshot (`AC05`, `AC25`).
    pub(crate) fn resolve_moderator_prompt_snapshot(
        &self,
        prompt_id: &str,
    ) -> Result<DiscussionFrozenInstructionSnapshotWire, DiscussionStoreError> {
        resolve_moderator_prompt_snapshot_in_conn(&self.conn, prompt_id)
    }

    /// Create or update a custom Moderator System Prompt (`AC25`).
    pub(crate) fn upsert_moderator_prompt(
        &mut self,
        req: &UpsertModeratorSystemPromptRequest,
        now_ms: i64,
    ) -> Result<ModeratorSystemPromptItemWire, DiscussionStoreError> {
        let prompt_id = req
            .prompt_id
            .clone()
            .unwrap_or_else(|| format!("mod-prompt-{}", uuid::Uuid::now_v7()));
        let protocol_kind = req
            .protocol_kind
            .clone()
            .unwrap_or_else(|| "custom".to_owned());
        let sha256 = sha256_hex(&req.instructions);
        self.conn.execute(
            r"
            INSERT INTO discussion_moderator_prompts (
                prompt_id, display_name, description, protocol_kind, instructions, sha256, updated_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(prompt_id) DO UPDATE SET
                display_name = excluded.display_name,
                description = excluded.description,
                protocol_kind = excluded.protocol_kind,
                instructions = excluded.instructions,
                sha256 = excluded.sha256,
                updated_at_ms = excluded.updated_at_ms
            ",
            params![
                &prompt_id,
                &req.display_name,
                &req.description,
                &protocol_kind,
                &req.instructions,
                &sha256,
                now_ms,
            ],
        )?;
        Ok(ModeratorSystemPromptItemWire {
            prompt_id,
            display_name: req.display_name.clone(),
            description: req.description.clone(),
            protocol_kind,
            instructions: req.instructions.clone(),
            built_in: false,
            sha256,
            updated_at_ms: now_ms,
        })
    }

    /// Delete a custom Moderator System Prompt (rejects built-in presets).
    pub(crate) fn delete_moderator_prompt(
        &mut self,
        prompt_id: &str,
    ) -> Result<ModeratorSystemPromptDeleteResponse, DiscussionStoreError> {
        let trimmed = prompt_id.trim();
        if matches!(trimmed, "inquiry" | "comparison" | "ideation") {
            return Err(DiscussionStoreError::BuiltinModeratorPromptProtected);
        }
        let deleted = self.conn.execute(
            "DELETE FROM discussion_moderator_prompts WHERE prompt_id = ?1",
            params![trimmed],
        )?;
        if deleted == 0 {
            return Err(DiscussionStoreError::ModeratorPromptNotFound);
        }
        Ok(ModeratorSystemPromptDeleteResponse {
            prompt_id: trimmed.to_owned(),
            deleted: true,
        })
    }
}

pub(crate) fn builtin_moderator_prompts() -> Vec<ModeratorSystemPromptItemWire> {
    let items = [
        (
            "inquiry",
            "탐구·설명 규약",
            "사실·가정·경쟁 인과 설명을 분리하고 반증 질문을 배정해 근거 있는 설명과 미확인 사항을 도출합니다.",
            "inquiry",
            "당신은 범용 숙의 토론의 탐구·설명 규약 중재자다.\n1. 참가자들의 발언에서 확인된 사실, 핵심 가정, 경쟁하는 인과·설명 모형을 명확히 분리하라.\n2. 사견이나 미검증 독자 대안을 최종 결론에 끼워 넣지 말고, 반증 조건과 검증이 필요한 지점을 관련 참가자에게 질문으로 배정하라.\n3. 3.5단계에서는 쟁점별 잠정 결론안(ResolutionDraft)과 적용 조건·미확인 한계를 구조화해 4단계 참가자 입장 확인의 기준점으로 제시하라.",
        ),
        (
            "comparison",
            "대안 비교 규약",
            "평가 기준을 정리하고 대안별 장단점·전환 조건·트레이드오프를 교차 검증해 조건부 권고를 도출합니다.",
            "comparison",
            "당신은 범용 숙의 토론의 대안 비교 규약 중재자다.\n1. 참가자들이 제시한 대안과 평가 기준·시간 지평·리스크 허용도를 명시적으로 대조하라.\n2. 서로 무관한 다원적 대안을 억지 찬반으로 왜곡하지 말고, 어떤 전제에서 어느 대안이 우세한지 전환 조건과 대가(Trade-off)를 교차 질문하라.\n3. 3.5단계 잠정 결론안과 5단계 종합에서는 조건부 권고, 기각 사유, 결론을 뒤집을 반증 조건을 명확히 기록하라.",
        ),
        (
            "ideation",
            "아이디어 발산·수렴 규약",
            "독립 아이디어를 폭넓게 수집한 뒤 기준별 평가·압축으로 유력 선택지와 탈락 사유를 정리합니다.",
            "ideation",
            "당신은 범용 숙의 토론의 아이디어 발산·수렴 규약 중재자다.\n1. 1단계 독립 발제에서 나온 다양한 후보와 소수 아이디어를 조기에 배제하지 말고 고유한 가치와 전제를 보존하라.\n2. 2~3단계에서는 실행 가능성·임팩트·리스크 등 핵심 기준으로 후보군을 묶어 비교하고 보완 질문을 배정하라.\n3. 3.5단계 잠정 결론안과 5단계 종합에서는 유지된 유력 후보, 탈락·보류 사유, 소수 대안의 유효 조건을 함께 제시하라.",
        ),
    ];
    items
        .into_iter()
        .map(
            |(id, name, desc, kind, body)| ModeratorSystemPromptItemWire {
                prompt_id: id.to_owned(),
                display_name: name.to_owned(),
                description: desc.to_owned(),
                protocol_kind: kind.to_owned(),
                instructions: body.to_owned(),
                built_in: true,
                sha256: sha256_hex(body),
                updated_at_ms: BUILTIN_MODERATOR_PROMPT_UPDATED_AT_MS,
            },
        )
        .collect()
}

fn resolve_moderator_prompt_snapshot_in_conn(
    conn: &Connection,
    prompt_id: &str,
) -> Result<DiscussionFrozenInstructionSnapshotWire, DiscussionStoreError> {
    let trimmed = prompt_id.trim();
    for item in builtin_moderator_prompts() {
        if item.prompt_id == trimmed {
            return Ok(DiscussionFrozenInstructionSnapshotWire {
                id: item.prompt_id,
                display_name: item.display_name,
                content: item.instructions,
                sha256: item.sha256,
            });
        }
    }
    let custom: Option<(String, String, String, String)> = conn
    .query_row(
        "SELECT prompt_id, display_name, instructions, sha256 FROM discussion_moderator_prompts WHERE prompt_id = ?1",
        params![trimmed],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )
    .optional()?;
    match custom {
        Some((id, display_name, content, sha256)) => Ok(DiscussionFrozenInstructionSnapshotWire {
            id,
            display_name,
            content,
            sha256,
        }),
        None => Err(DiscussionStoreError::ModeratorPromptNotFound),
    }
}

#[allow(clippy::too_many_lines)]
fn apply_multi_party_patch_in_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    patch: &MultiPartyStatePatch,
    now_ms: i64,
    fence: Option<&RunFence>,
) -> Result<(), DiscussionStoreError> {
    let spec_rev = patch.spec.as_ref().map(|s| i64::from(s.spec_revision));
    let spec_json = patch.spec.as_ref().map(serde_json::to_string).transpose()?;
    let phase_str = patch.current_phase.map(DiscussionPhaseKind::as_str);
    let baseline_json = patch
        .current_baseline
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let budget_json = patch
        .budget
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let issues_json = patch
        .issues
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let plans_json = patch
        .phase_plans
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let drafts_json = patch
        .resolution_drafts
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let stances_json = patch
        .final_stances
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let failures_json = patch
        .participant_failures
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let outcome_json = patch
        .outcome_axes
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let turn_attrs_json = patch
        .turn_attributions
        .as_deref()
        .map(|attrs| encode_turn_attributions_for_storage_in_tx(tx, session_id, attrs))
        .transpose()?;
    let step_attrs_json = patch
        .step_attributions
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let (prompt_bundle_sha256, prompt_bundle_meta_json) = match patch.prompt_bundle.as_ref() {
        Some(bundle) => {
            let (sha, meta) = store_prompt_bundle_in_tx(tx, bundle, now_ms)?;
            (Some(sha), Some(meta))
        }
        None => (None, None),
    };
    let assistant_receipts_json = patch
        .assistant_receipts
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let update_pause = i64::from(patch.pause_reason.is_some());
    let pause_val = patch.pause_reason.as_ref().and_then(|opt| opt.as_deref());

    let changed = if let Some(fence) = fence {
        tx.execute(
            r"
            UPDATE discussion_sessions
            SET spec_revision = COALESCE(?1, spec_revision),
                spec_json = COALESCE(?2, spec_json),
                current_phase = COALESCE(?3, current_phase),
                current_baseline_json = COALESCE(?4, current_baseline_json),
                budget_json = COALESCE(?5, budget_json),
                issues_json = COALESCE(?6, issues_json),
                phase_plans_json = COALESCE(?7, phase_plans_json),
                resolution_drafts_json = COALESCE(?8, resolution_drafts_json),
                final_stances_json = COALESCE(?9, final_stances_json),
                participant_failures_json = COALESCE(?10, participant_failures_json),
                outcome_axes_json = COALESCE(?11, outcome_axes_json),
                pause_reason = CASE WHEN ?12 = 1 THEN ?13 ELSE pause_reason END,
                turn_attributions_json = COALESCE(?14, turn_attributions_json),
                step_attributions_json = COALESCE(?15, step_attributions_json),
                prompt_bundle_sha256 = COALESCE(?16, prompt_bundle_sha256),
                prompt_bundle_meta_json = COALESCE(?17, prompt_bundle_meta_json),
                assistant_receipts_json = COALESCE(?18, assistant_receipts_json),
                updated_at_ms = ?19,
                revision = revision + 1
            WHERE session_id = ?20 AND run_generation = ?21 AND status = 'running'
            ",
            params![
                spec_rev,
                spec_json,
                phase_str,
                baseline_json,
                budget_json,
                issues_json,
                plans_json,
                drafts_json,
                stances_json,
                failures_json,
                outcome_json,
                update_pause,
                pause_val,
                turn_attrs_json,
                step_attrs_json,
                prompt_bundle_sha256,
                prompt_bundle_meta_json,
                assistant_receipts_json,
                now_ms,
                session_id,
                i64::try_from(fence.generation)
                    .map_err(|_| DiscussionStoreError::CorruptDatabase)?,
            ],
        )?
    } else {
        tx.execute(
            r"
            UPDATE discussion_sessions
            SET spec_revision = COALESCE(?1, spec_revision),
                spec_json = COALESCE(?2, spec_json),
                current_phase = COALESCE(?3, current_phase),
                current_baseline_json = COALESCE(?4, current_baseline_json),
                budget_json = COALESCE(?5, budget_json),
                issues_json = COALESCE(?6, issues_json),
                phase_plans_json = COALESCE(?7, phase_plans_json),
                resolution_drafts_json = COALESCE(?8, resolution_drafts_json),
                final_stances_json = COALESCE(?9, final_stances_json),
                participant_failures_json = COALESCE(?10, participant_failures_json),
                outcome_axes_json = COALESCE(?11, outcome_axes_json),
                pause_reason = CASE WHEN ?12 = 1 THEN ?13 ELSE pause_reason END,
                turn_attributions_json = COALESCE(?14, turn_attributions_json),
                step_attributions_json = COALESCE(?15, step_attributions_json),
                prompt_bundle_sha256 = COALESCE(?16, prompt_bundle_sha256),
                prompt_bundle_meta_json = COALESCE(?17, prompt_bundle_meta_json),
                assistant_receipts_json = COALESCE(?18, assistant_receipts_json),
                updated_at_ms = ?19,
                revision = revision + 1
            WHERE session_id = ?20
            ",
            params![
                spec_rev,
                spec_json,
                phase_str,
                baseline_json,
                budget_json,
                issues_json,
                plans_json,
                drafts_json,
                stances_json,
                failures_json,
                outcome_json,
                update_pause,
                pause_val,
                turn_attrs_json,
                step_attrs_json,
                prompt_bundle_sha256,
                prompt_bundle_meta_json,
                assistant_receipts_json,
                now_ms,
                session_id,
            ],
        )?
    };
    if fence.is_some() && changed != 1 {
        return Err(DiscussionStoreError::StaleRunFence);
    }
    Ok(())
}

fn str_to_phase_kind(raw: &str) -> Option<DiscussionPhaseKind> {
    match raw {
        "phase_0_setup" | "phase0_setup" => Some(DiscussionPhaseKind::Phase0Setup),
        "phase_1_opening" | "phase1_opening" => Some(DiscussionPhaseKind::Phase1Opening),
        "phase_2_issue_structuring" | "phase2_issue_structuring" => {
            Some(DiscussionPhaseKind::Phase2IssueStructuring)
        }
        "phase_3_cross_review" | "phase3_cross_review" => {
            Some(DiscussionPhaseKind::Phase3CrossReview)
        }
        "phase_3_5_resolution_draft" | "phase35_resolution_draft" => {
            Some(DiscussionPhaseKind::Phase35ResolutionDraft)
        }
        "phase_4_final_stance" | "phase4_final_stance" => {
            Some(DiscussionPhaseKind::Phase4FinalStance)
        }
        "phase_5_synthesis" | "phase5_synthesis" => Some(DiscussionPhaseKind::Phase5Synthesis),
        _ => None,
    }
}

const fn intervention_kind_to_str(kind: DiscussionInterventionKind) -> &'static str {
    match kind {
        DiscussionInterventionKind::General => "general",
        DiscussionInterventionKind::PremiseOverride => "premise_override",
    }
}

fn str_to_intervention_kind(raw: &str) -> Option<DiscussionInterventionKind> {
    match raw {
        "general" => Some(DiscussionInterventionKind::General),
        "premise_override" => Some(DiscussionInterventionKind::PremiseOverride),
        _ => None,
    }
}

const fn premise_override_mode_to_str(mode: DiscussionPremiseOverrideMode) -> &'static str {
    match mode {
        DiscussionPremiseOverrideMode::AfterCurrentPhase => "after_current_phase",
        DiscussionPremiseOverrideMode::RestartPhaseImmediately => "restart_phase_immediately",
    }
}

fn str_to_intervention_lifecycle(raw: &str) -> Option<DiscussionInterventionLifecycle> {
    match raw {
        "accepted" => Some(DiscussionInterventionLifecycle::Accepted),
        "applied" => Some(DiscussionInterventionLifecycle::Applied),
        "reviewed" => Some(DiscussionInterventionLifecycle::Reviewed),
        _ => None,
    }
}

#[cfg(test)]
#[path = "store/recovery_tests.rs"]
mod recovery_tests;

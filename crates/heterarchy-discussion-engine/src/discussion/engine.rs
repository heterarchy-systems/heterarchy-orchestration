use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use heterarchy_orchestration_runtime::execution_supervisor::{
    CliRunEvent, CliRunExecutionStatus, CliRunRequest, CliRunResponse, LocalProcessRunner,
    RunnerActionKind, RunnerApprovalMode, RunnerClientError, RunnerEnvContext, RunnerHttpClient,
    RunnerProvider, RunnerStreamEvent,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;
use uuid::Uuid;

use crate::discussion_harness::{
    DiscussionHarnessError, DiscussionHarnessResponse, DiscussionParticipantRole,
};

use super::backoff::{ConnectionBackoffPolicy, compute_next_backoff_random};
use super::handoff::{
    PreparedModeratorPlanHandoff, build_plan_handoff_response, ensure_synthesis_ready,
    non_empty_trimmed, parse_compaction_reply, prepare_moderator_plan_handoff,
    run_moderator_adr_draft, run_moderator_compaction, run_moderator_plan_handoff,
    run_moderator_schedule_handoff, sanitize_live_event_preview,
};
use super::personas::{self, PersonaRegistryError};
use super::prompt::{
    AssistantDelegationTask, AssistantScoutBrief, AssistantScoutPromptInput, DelegationDecision,
    GateDecision, MultiPartyAssistantScoutPromptInput, MultiPartyPromptAssembly,
    MultiPartyPromptInput, PromptBuildInput, assemble_multi_party_prompt_with_bundle,
    assemble_step_prompt_with_bundle, assistant_focus_slice, build_adaptive_round_steps,
    build_assistant_scout_prompt_with_bundle, build_compaction_prompt, build_format_repair_prompt,
    build_human_followup_steps, build_initial_steps, build_injected_steering_step,
    build_multiparty_assistant_scout_prompt_with_bundle, build_roundtable_called_round_steps,
    build_roundtable_round1_steps, build_roundtable_steering_step, derive_session_title,
    evaluate_assigned_question_obligations, evaluate_four_axis_outcome_with_evidence,
    find_evaded_required_assignments,
    inspect_prompt_compaction_metrics_with_compactions_for_preset, parse_call_seats,
    parse_delegation_reply, parse_gate_decision, parse_participant_turn_envelope,
    parse_phase_plan_envelope, parse_resolution_draft_envelope, parse_synthesis_envelope,
    participant_role_label, resolve_skills_for_assistant_scout, resolve_skills_for_speaking_seat,
    sanitize_assistant_fact_report, should_continue_round, should_open_triad_assistant_gate,
    validate_participant_turn_in_context, validate_resolution_draft_in_context,
    validate_synthesis_in_context, verify_evidence_receipts_from_turns,
};
use super::store::{
    AssistantAttemptReservationParams, AssistantReservationOutcome, AssistantSettlementOutcome,
    AssistantSettlementParams, AttemptIdentity, AttemptMutationOutcome, AttemptReceipt,
    DiscussionStore, DiscussionStoreError, ExtensionDecisionOutcome, ExtensionDecisionParams,
    FencedTurnCommit, ForkSessionRecord, InterventionCommitOutcome, MultiPartyStatePatch,
    NewSessionRecord, NewTurnRecord, ResumeSessionOutcome, RunActivationOutcome, RunFence,
    StepCommitOutcome, StepIdentity, StoredDiscussionRecord, UpsertCompactionOutcome,
    filter_persistable_fork_compactions,
};
use super::wire::{
    CreateDiscussionAdrDraftRequest, CreateDiscussionCompactionRequest, CreateDiscussionRequest,
    DiscussionActiveStepWire, DiscussionAdrDraftResponse, DiscussionAssistantReceiptWire,
    DiscussionAssistantRunStatus, DiscussionBudgetStateWire, DiscussionCompactionItemWire,
    DiscussionCompactionSource, DiscussionCompletionHistoryCursorWire,
    DiscussionCompletionHistoryPageWire, DiscussionContextPreset, DiscussionEpochArchiveWire,
    DiscussionExtensionDecisionRequest, DiscussionFinalStanceWire,
    DiscussionFrozenInstructionSnapshotWire, DiscussionFrozenPromptBundle,
    DiscussionInputBaselineWire, DiscussionInterventionRequest, DiscussionIssueStatus,
    DiscussionIssueWire, DiscussionLiveEventWire, DiscussionModelsWire,
    DiscussionParticipantFailureWire, DiscussionParticipantSpecWire,
    DiscussionPauseResolutionAction, DiscussionPersonaDeleteResponse, DiscussionPersonaItemWire,
    DiscussionPhaseKind, DiscussionPhasePlanAssignmentWire, DiscussionPhasePlanWire,
    DiscussionPlanHandoffErrorWire, DiscussionPlanHandoffLiveEventWire,
    DiscussionPlanHandoffResponse, DiscussionPlanHandoffStartedWire,
    DiscussionPlanHandoffStreamSignal, DiscussionResolutionDraftWire, DiscussionRole,
    DiscussionScheduleHandoffResponse, DiscussionSeatAssistantSpecWire, DiscussionSeatRole,
    DiscussionSeatSpecWire, DiscussionSessionResponse, DiscussionSessionSummaryWire,
    DiscussionSkillInstructionWire, DiscussionSpecWire, DiscussionStatus,
    DiscussionStepAttributionWire, DiscussionStepStatus, DiscussionStepWire,
    DiscussionStreamDoneWire, DiscussionStreamLiveEventWire, DiscussionStreamSignal,
    DiscussionTurnAttributionWire, DiscussionTurnWire, DiscussionValidationError,
    ForkDiscussionRequest, MAX_ACTIVE_DISCUSSION_ISSUES, MAX_DISCUSSION_ASSISTANTS_PER_SEAT,
    MAX_LIVE_EVENTS_PER_STEP, ModeratorResolutionDraftEnvelope,
    ModeratorSystemPromptDeleteResponse, ModeratorSystemPromptItemWire, ParticipantTurnEnvelope,
    PlanDiscussionHandoffRequest, ResumeDiscussionRequest, ScheduleDiscussionHandoffRequest,
    StoredPromptBundleState, UpdateDiscussionRequest, UpsertDiscussionPersonaRequest,
    UpsertModeratorSystemPromptRequest, canonicalize_models_skill_participants,
    compute_spec_sha256, legacy_models_from_participants, models_contain_retired,
    normalize_create_request, participants_contain_retired, phase_plan_budget_shortfall,
    sha256_hex, validate_adr_draft_request, validate_create_compaction_request,
    validate_fork_request_with_preset, validate_intervention_request,
    validate_moderator_prompt_upsert, validate_phase_plan_before_dispatch,
    validate_plan_handoff_request, validate_resume_request, validate_schedule_handoff_request,
    validate_session_id, validate_skill_instructions, validate_update_request,
};

const MAX_ACTIVE_DISCUSSIONS: usize = 8;
const MAX_ACTIVE_PLAN_HANDOFF_STREAMS: usize = 16;
const PLAN_HANDOFF_STREAM_CAPACITY: usize = 64;
const STREAM_BROADCAST_CAPACITY: usize = 256;
const RUNNER_CANCEL_TIMEOUT: Duration = Duration::from_secs(5);
/// Upper bound for the whole unknown-attempt recovery pass run before resume/follow-up.
const UNKNOWN_ATTEMPT_RECOVERY_TIMEOUT: Duration = Duration::from_secs(15);
/// Runner health probe bound shared by run start and unknown-attempt recovery.
const RUNNER_HEALTH_PROBE_TIMEOUT: Duration = Duration::from_millis(500);
/// Cancel/re-probe attempts for an attempt the current runner still reports active.
const UNKNOWN_ATTEMPT_CANCEL_PROBES: u32 = 3;
const UNKNOWN_ATTEMPT_REPROBE_DELAY: Duration = Duration::from_secs(1);
/// Upper bound (chars) for model-derived parse/validation errors surfaced in pause reasons.
const MAX_SURFACED_ERROR_CHARS: usize = 500;

#[derive(Debug)]
pub enum DiscussionError {
    InvalidInput(&'static str),
    UnknownPreset,
    HarnessUnavailable,
    NotFound,
    PersonaNotFound,
    ModeratorPromptNotFound,
    InterventionRequestConflict,
    InvalidState,
    /// A previous Runner attempt is still `unknown` after the bounded recovery probe
    /// (runner unreachable or the run is still active), so resuming could duplicate work.
    UnresolvedAttempt,
    ResumeIncompatible {
        code: &'static str,
        message: &'static str,
    },
    Capacity,
    CliProviderDisabled(RunnerProvider),
    RunnerUnconfigured,
    Unavailable,
}

impl std::fmt::Display for DiscussionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for DiscussionError {}

impl From<DiscussionValidationError> for DiscussionError {
    fn from(value: DiscussionValidationError) -> Self {
        match value {
            DiscussionValidationError::InvalidInput(message) => Self::InvalidInput(message),
        }
    }
}

impl From<DiscussionHarnessError> for DiscussionError {
    fn from(value: DiscussionHarnessError) -> Self {
        match value {
            DiscussionHarnessError::UnknownPreset => Self::UnknownPreset,
            _ => Self::HarnessUnavailable,
        }
    }
}

impl From<DiscussionStoreError> for DiscussionError {
    fn from(value: DiscussionStoreError) -> Self {
        match value {
            DiscussionStoreError::PlanNotFound => Self::InvalidInput(
                "No matching saved implementation plan was found to record launch.",
            ),
            DiscussionStoreError::ModeratorPromptNotFound => Self::ModeratorPromptNotFound,
            DiscussionStoreError::BuiltinModeratorPromptProtected => {
                Self::InvalidInput("Built-in moderator system prompt presets cannot be deleted.")
            }
            DiscussionStoreError::InvalidState
            | DiscussionStoreError::StaleRunFence
            | DiscussionStoreError::UnattributedLegacyTurns => Self::InvalidState,
            DiscussionStoreError::UnresolvedAttempt => Self::UnresolvedAttempt,
            other => {
                warn!(error = %other, "discussion store operation failed");
                Self::Unavailable
            }
        }
    }
}

impl From<PersonaRegistryError> for DiscussionError {
    fn from(value: PersonaRegistryError) -> Self {
        match value {
            PersonaRegistryError::InvalidInput(msg) => Self::InvalidInput(msg),
            PersonaRegistryError::NotFound => Self::PersonaNotFound,
            PersonaRegistryError::IoFailure => Self::Unavailable,
        }
    }
}

struct SessionRuntimeChannel {
    sender: broadcast::Sender<DiscussionStreamSignal>,
    latest_tx: watch::Sender<Option<DiscussionSessionResponse>>,
    latest_rx: watch::Receiver<Option<DiscussionSessionResponse>>,
}

impl SessionRuntimeChannel {
    fn new(initial: Option<DiscussionSessionResponse>) -> Self {
        let (sender, _) = broadcast::channel(STREAM_BROADCAST_CAPACITY);
        let (latest_tx, latest_rx) = watch::channel(initial);
        Self {
            sender,
            latest_tx,
            latest_rx,
        }
    }

    fn publish_snapshot(&self, snapshot: DiscussionSessionResponse) {
        publish_latest(&self.latest_tx, &snapshot);
        let regressed = self
            .latest_rx
            .borrow()
            .as_ref()
            .is_some_and(|latest| snapshot_regresses(latest, &snapshot));
        if regressed {
            return;
        }
        let _ = self
            .sender
            .send(DiscussionStreamSignal::Snapshot(Box::new(snapshot)));
    }

    fn publish_live_event(&self, event: DiscussionStreamLiveEventWire) {
        let _ = self
            .sender
            .send(DiscussionStreamSignal::LiveEvent(Box::new(event)));
    }

    fn publish_done(&self, done: DiscussionStreamDoneWire) {
        let _ = self.sender.send(DiscussionStreamSignal::Done(done));
    }
}

// Revision ties may only move from running to a terminal projection.
fn snapshot_advances(current: &DiscussionSessionResponse, new: &DiscussionSessionResponse) -> bool {
    new.revision > current.revision
        || (new.revision == current.revision
            && current.status == DiscussionStatus::Running
            && new.status != DiscussionStatus::Running)
}

fn snapshot_regresses(
    current: &DiscussionSessionResponse,
    new: &DiscussionSessionResponse,
) -> bool {
    new.revision < current.revision
        || (new.revision == current.revision
            && current.status != DiscussionStatus::Running
            && new.status == DiscussionStatus::Running)
}

fn publish_latest(
    sender: &watch::Sender<Option<DiscussionSessionResponse>>,
    snapshot: &DiscussionSessionResponse,
) {
    let _ = sender.send_if_modified(|current| {
        if current
            .as_ref()
            .is_none_or(|old| snapshot_advances(old, snapshot))
        {
            *current = Some(snapshot.clone());
            true
        } else {
            false
        }
    });
}

enum SessionSlot {
    Activating {
        armed_fence: Option<RunFence>,
    },
    Running {
        fence: RunFence,
        control: Arc<ActiveSessionControl>,
    },
    Orphaned {
        fence: RunFence,
    },
}

impl SessionSlot {
    fn control(&self) -> Option<&Arc<ActiveSessionControl>> {
        match self {
            Self::Running { control, .. } => Some(control),
            Self::Activating { .. } | Self::Orphaned { .. } => None,
        }
    }
}

/// Owns the reservation through activation. Drop performs no I/O: an uncertain commit
/// retains its predicted fence for the next command's reconciliation.
struct ActivationGuard {
    coordinator: Arc<Mutex<CoordinatorState>>,
    session_id: String,
    transferred: bool,
}

impl ActivationGuard {
    fn arm(&mut self, fence: RunFence) -> Result<(), DiscussionError> {
        let mut coord = self
            .coordinator
            .lock()
            .map_err(|_| DiscussionError::Unavailable)?;
        let Some(SessionSlot::Activating { armed_fence }) = coord.active.get_mut(&self.session_id)
        else {
            return Err(DiscussionError::InvalidState);
        };
        *armed_fence = Some(fence);
        Ok(())
    }

    fn disarm(&mut self) {
        if let Ok(mut coord) = self.coordinator.lock()
            && let Some(SessionSlot::Activating { armed_fence }) =
                coord.active.get_mut(&self.session_id)
        {
            *armed_fence = None;
        }
    }
}

impl Drop for ActivationGuard {
    fn drop(&mut self) {
        if self.transferred {
            return;
        }
        if let Ok(mut coord) = self.coordinator.lock()
            && let Some(SessionSlot::Activating { armed_fence }) =
                coord.active.get(&self.session_id)
        {
            if let Some(fence) = armed_fence.clone() {
                coord
                    .active
                    .insert(self.session_id.clone(), SessionSlot::Orphaned { fence });
            } else {
                coord.active.remove(&self.session_id);
            }
        }
    }
}

struct ActiveSessionControl {
    cancel: CancellationToken,
    active_run_ids: Mutex<Vec<String>>,
    live_events: Mutex<Vec<DiscussionLiveEventWire>>,
    synthetic_seq: AtomicU64,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ActiveSessionControl {
    fn new(cancel: CancellationToken) -> Self {
        Self {
            cancel,
            active_run_ids: Mutex::new(Vec::new()),
            live_events: Mutex::new(Vec::new()),
            synthetic_seq: AtomicU64::new(10_000),
            task: Mutex::new(None),
        }
    }

    fn register_run_id(&self, run_id: String) {
        if let Ok(mut guard) = self.active_run_ids.lock()
            && !guard.contains(&run_id)
        {
            guard.push(run_id);
        }
    }

    fn unregister_run_id(&self, run_id: &str) {
        if let Ok(mut guard) = self.active_run_ids.lock() {
            guard.retain(|item| item != run_id);
        }
    }

    fn take_all_run_ids(&self) -> Vec<String> {
        let Ok(mut guard) = self.active_run_ids.lock() else {
            return Vec::new();
        };
        std::mem::take(&mut *guard)
    }

    fn next_synthetic_sequence(&self) -> u64 {
        self.synthetic_seq.fetch_add(1, Ordering::Relaxed)
    }
}

#[derive(Default)]
struct CoordinatorState {
    stopping: bool,
    shutdown: CancellationToken,
    active: HashMap<String, SessionSlot>,
    channels: HashMap<String, Arc<SessionRuntimeChannel>>,
    plan_handoff_tasks: HashMap<u64, JoinHandle<()>>,
    next_plan_handoff_task_id: u64,
}

pub struct DiscussionSubscription {
    pub initial: DiscussionSessionResponse,
    pub rx: broadcast::Receiver<DiscussionStreamSignal>,
    pub latest_rx: watch::Receiver<Option<DiscussionSessionResponse>>,
}

/// Drop guard cancelling the attached stream token when an SSE client disconnects.
pub struct CancelOnDrop(pub CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub struct DiscussionPlanHandoffSubscription {
    pub rx: mpsc::Receiver<DiscussionPlanHandoffStreamSignal>,
    pub cancel_on_drop: CancelOnDrop,
}

struct PlanHandoffTaskCleanup {
    coordinator: Arc<Mutex<CoordinatorState>>,
    task_id: u64,
}

impl Drop for PlanHandoffTaskCleanup {
    fn drop(&mut self) {
        if let Ok(mut coord) = self.coordinator.lock() {
            coord.plan_handoff_tasks.remove(&self.task_id);
        }
    }
}

#[derive(Clone)]
pub struct DiscussionManager {
    data_root: PathBuf,
    database_url: Option<String>,
    store: Arc<Mutex<Option<DiscussionStore>>>,
    coordinator: Arc<Mutex<CoordinatorState>>,
    slots: Arc<Semaphore>,
    plan_handoff_slots: Arc<Semaphore>,
    #[cfg(any(test, feature = "test-support"))]
    test_faults: Arc<Mutex<std::collections::HashSet<String>>>,
}

impl std::fmt::Debug for DiscussionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiscussionManager")
            .field("data_root", &self.data_root)
            .field("has_database_url", &self.database_url.is_some())
            .finish_non_exhaustive()
    }
}

impl DiscussionManager {
    #[must_use]
    pub fn new(data_root: PathBuf) -> Self {
        Self {
            data_root,
            database_url: None,
            store: Arc::new(Mutex::new(None)),
            coordinator: Arc::new(Mutex::new(CoordinatorState::default())),
            slots: Arc::new(Semaphore::new(MAX_ACTIVE_DISCUSSIONS)),
            plan_handoff_slots: Arc::new(Semaphore::new(MAX_ACTIVE_PLAN_HANDOFF_STREAMS)),
            #[cfg(any(test, feature = "test-support"))]
            test_faults: Arc::default(),
        }
    }

    #[must_use]
    pub fn new_with_database_url(data_root: PathBuf, database_url: String) -> Self {
        Self {
            data_root,
            database_url: Some(database_url),
            store: Arc::new(Mutex::new(None)),
            coordinator: Arc::new(Mutex::new(CoordinatorState::default())),
            slots: Arc::new(Semaphore::new(MAX_ACTIVE_DISCUSSIONS)),
            plan_handoff_slots: Arc::new(Semaphore::new(MAX_ACTIVE_PLAN_HANDOFF_STREAMS)),
            #[cfg(any(test, feature = "test-support"))]
            test_faults: Arc::default(),
        }
    }

    /// Initialize durable storage cleanly and reconcile any interrupted `running` rows.
    pub async fn warm_up(&self) {
        if let Err(error) = self.with_store(|_| Ok(())).await {
            warn!(?error, "discussion manager warmup failed");
        }
    }

    pub fn stop_admission(&self) {
        if let Ok(mut coord) = self.coordinator.lock() {
            coord.stopping = true;
            coord.shutdown.cancel();
            for control in coord.active.values().filter_map(SessionSlot::control) {
                control.cancel.cancel();
            }
        }
    }

    pub async fn drain(&self) {
        self.stop_admission();
        let (active_handles, handoff_handles): (Vec<JoinHandle<()>>, Vec<JoinHandle<()>>) = {
            let Ok(mut coord) = self.coordinator.lock() else {
                return;
            };
            let active = coord
                .active
                .values()
                .filter_map(SessionSlot::control)
                .filter_map(|control| control.task.lock().ok().and_then(|mut guard| guard.take()))
                .collect();
            let handoffs = coord
                .plan_handoff_tasks
                .drain()
                .map(|(_, handle)| handle)
                .collect();
            (active, handoffs)
        };
        for handle in active_handles.into_iter().chain(handoff_handles) {
            let _ = handle.await;
        }
    }

    /// List registered discussion personas.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when durable persona storage cannot be read.
    pub async fn list_personas(&self) -> Result<Vec<DiscussionPersonaItemWire>, DiscussionError> {
        let root = self.data_root.clone();
        tokio::task::spawn_blocking(move || personas::list_personas(&root))
            .await
            .map_err(|_| DiscussionError::Unavailable)?
            .map_err(DiscussionError::from)
    }

    /// Create or update a custom discussion persona.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when validation fails or persistence is unavailable.
    pub async fn upsert_persona(
        &self,
        request: UpsertDiscussionPersonaRequest,
    ) -> Result<DiscussionPersonaItemWire, DiscussionError> {
        let root = self.data_root.clone();
        tokio::task::spawn_blocking(move || personas::upsert_persona(&root, &request))
            .await
            .map_err(|_| DiscussionError::Unavailable)?
            .map_err(DiscussionError::from)
    }

    /// Delete a custom discussion persona by id.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the persona is missing, protected, or cannot be deleted.
    pub async fn delete_persona(
        &self,
        persona_id: &str,
    ) -> Result<DiscussionPersonaDeleteResponse, DiscussionError> {
        let root = self.data_root.clone();
        let id = persona_id.to_owned();
        tokio::task::spawn_blocking(move || personas::delete_persona(&root, &id))
            .await
            .map_err(|_| DiscussionError::Unavailable)?
            .map_err(DiscussionError::from)
    }

    /// List built-in and custom moderator system prompts.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when durable storage cannot be read.
    pub async fn list_moderator_prompts(
        &self,
    ) -> Result<Vec<ModeratorSystemPromptItemWire>, DiscussionError> {
        self.with_store(|store| Ok(store.list_moderator_prompts()?))
            .await
    }

    /// Create or update a custom moderator system prompt.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when validation fails or persistence is unavailable.
    pub async fn upsert_moderator_prompt(
        &self,
        request: UpsertModeratorSystemPromptRequest,
    ) -> Result<ModeratorSystemPromptItemWire, DiscussionError> {
        let validated = validate_moderator_prompt_upsert(request)?;
        let now_ms = current_millis();
        self.with_store(move |store| Ok(store.upsert_moderator_prompt(&validated, now_ms)?))
            .await
    }

    /// Delete a custom moderator system prompt by id.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the prompt is missing, built-in, or cannot be deleted.
    pub async fn delete_moderator_prompt(
        &self,
        prompt_id: &str,
    ) -> Result<ModeratorSystemPromptDeleteResponse, DiscussionError> {
        let id = prompt_id.trim().to_owned();
        if id.is_empty() || id.len() > 64 || id.chars().any(char::is_control) {
            return Err(DiscussionError::InvalidInput(
                "Moderator system prompt id is invalid.",
            ));
        }
        self.with_store(move |store| Ok(store.delete_moderator_prompt(&id)?))
            .await
    }

    /// List discussion session summaries, optionally filtered by `workspace_id`.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when durable storage cannot be queried.
    pub async fn list_sessions(
        &self,
        workspace_id: Option<&str>,
    ) -> Result<Vec<DiscussionSessionSummaryWire>, DiscussionError> {
        let ws = workspace_id
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let orphans = self.orphan_fences()?;
        self.with_store(move |store| {
            let mut sessions = store.list_sessions(ws.as_deref())?;
            for summary in &mut sessions {
                reconcile_summary_status(
                    store,
                    &orphans,
                    &summary.session_id,
                    &mut summary.status,
                )?;
            }
            Ok(sessions)
        })
        .await
    }

    /// Read a bounded board projection, independent of the ordinary recent-session page.
    ///
    /// # Errors
    /// Returns an error on a failed store read or unrepresentable limit.
    pub async fn board_discussions(
        &self,
        workspace_id: String,
        active_cap: usize,
        history_limit: usize,
    ) -> Result<Vec<super::store::BoardDiscussion>, DiscussionError> {
        let orphans = self.orphan_fences()?;
        // An orphaned running session may become terminal after we check its generation.
        // Keep one extra active row beyond that allowance to detect overflow.
        let lookahead = active_cap.saturating_add(orphans.len()).saturating_add(1);
        let active = i64::try_from(lookahead).map_err(|_| DiscussionError::Unavailable)?;
        let history = i64::try_from(history_limit).map_err(|_| DiscussionError::Unavailable)?;
        self.with_store(move |store| {
            let mut rows = store.board_discussions(&workspace_id, active, history)?;
            for row in &mut rows {
                reconcile_summary_status(store, &orphans, &row.session_id, &mut row.status)?;
            }
            Ok(rows)
        })
        .await
    }

    fn orphan_fences(&self) -> Result<HashMap<String, RunFence>, DiscussionError> {
        let coord = self
            .coordinator
            .lock()
            .map_err(|_| DiscussionError::Unavailable)?;
        Ok(coord
            .active
            .iter()
            .filter_map(|(sid, slot)| match slot {
                SessionSlot::Orphaned { fence } => Some((sid.clone(), fence.clone())),
                _ => None,
            })
            .collect())
    }

    /// List one paginated slice of completed discussion epochs.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when cursor decoding or durable storage fails.
    pub async fn list_completion_history_page(
        &self,
        cursor: Option<DiscussionCompletionHistoryCursorWire>,
        limit: usize,
    ) -> Result<DiscussionCompletionHistoryPageWire, DiscussionError> {
        self.with_store(
            move |store| Ok(store.list_completion_history_page(cursor.as_ref(), limit)?),
        )
        .await
    }

    /// Fetch one discussion session snapshot by `session_id`.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the id is invalid, missing, or storage fails.
    pub async fn get_session(
        &self,
        session_id: &str,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        let id = session_id.to_owned();
        let record = self
            .with_store(move |store| Ok(store.get_session(&id)?))
            .await?
            .ok_or(DiscussionError::NotFound)?;
        Ok(self.overlay_runtime_fields(record.response, Some(record.run_generation)))
    }

    #[allow(clippy::too_many_lines)]
    /// Validate, persist, and start a new discussion session.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] on invalid input, capacity exhaustion, runner unavailability, or storage failure.
    pub async fn create_and_start(
        &self,
        request: CreateDiscussionRequest,
        harness: DiscussionHarnessResponse,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        let session_id = format!("disc-{}", Uuid::now_v7());
        let mut guard = self.claim_activation(&session_id)?;
        let normalized_bundle = normalize_create_request(request, &harness)?;
        let normalized = normalized_bundle.request;
        let models = normalized_bundle.models;
        let mut participants = normalized_bundle.participants;
        ensure_models_enabled(&process_runner, &models)?;
        ensure_participants_enabled(&process_runner, &participants)?;
        let runner_addr = process_runner
            .runner_addr()
            .ok_or(DiscussionError::RunnerUnconfigured)?;
        let budget = normalized_bundle.budget;
        let context_preset = normalized_bundle.context_preset;
        let max_concurrency = normalized_bundle.max_concurrency;
        let max_rounds = normalized_bundle.max_rounds;
        let round1_mode = normalized_bundle.round1_mode;
        let multi_party_explicit = normalized_bundle.multi_party_explicit;

        let root = self.data_root.clone();
        let requested_personas = normalized.personas.clone();
        let applied_personas = tokio::task::spawn_blocking(move || {
            personas::resolve_requested_personas(&root, requested_personas.as_ref())
        })
        .await
        .map_err(|_| DiscussionError::Unavailable)?
        .map_err(DiscussionError::from)?;

        // Resolve per-participant personas (if persona_id set on multi-party seats) without
        // mutating personas.rs — uses the existing public list_personas catalog cleanly.
        let catalog_root = self.data_root.clone();
        let persona_catalog =
            tokio::task::spawn_blocking(move || personas::list_personas(&catalog_root))
                .await
                .map_err(|_| DiscussionError::Unavailable)?
                .map_err(DiscussionError::from)?;
        for seat in &mut participants {
            if seat.persona_snapshot.is_none()
                && let Some(ref pid) = seat.persona_id
            {
                let found = persona_catalog
                    .iter()
                    .find(|item| item.persona_id == *pid)
                    .ok_or(DiscussionError::PersonaNotFound)?;
                seat.persona_snapshot = Some(DiscussionFrozenInstructionSnapshotWire {
                    id: found.persona_id.clone(),
                    display_name: found.display_name.clone(),
                    content: found.instructions.clone(),
                    sha256: sha256_hex(&found.instructions),
                });
            }
        }

        // Resolve ModeratorSystemPrompt (AC05: moderator ONLY; never attached to debaters).
        let requested_mod_prompt_id = normalized
            .moderator_system_prompt_id
            .clone()
            .or_else(|| {
                participants
                    .iter()
                    .find(|p| p.role == DiscussionSeatRole::Moderator)
                    .and_then(|m| m.moderator_system_prompt_id.clone())
            })
            .or_else(|| multi_party_explicit.then(|| "inquiry".to_owned()));
        let frozen_mod_prompt = if let Some(ref prompt_id) = requested_mod_prompt_id {
            let pid = prompt_id.clone();
            Some(
                self.with_store(move |store| Ok(store.resolve_moderator_prompt_snapshot(&pid)?))
                    .await?,
            )
        } else {
            None
        };
        if let Some(ref snap) = frozen_mod_prompt
            && let Some(mod_seat) = participants
                .iter_mut()
                .find(|p| p.role == DiscussionSeatRole::Moderator)
        {
            mod_seat.moderator_system_prompt_id = Some(snap.id.clone());
            mod_seat.moderator_system_prompt_snapshot = Some(snap.clone());
        }

        let now_ms = current_millis();
        for seat in &mut participants {
            if seat.model_history.is_empty() {
                seat.model_history
                    .push(super::wire::DiscussionModelHistoryEntryWire {
                        provider: seat.provider,
                        model_id: seat.model_id.clone(),
                        effect: seat.effect.clone(),
                        changed_at_ms: now_ms,
                        reason: Some("initial".to_owned()),
                    });
            }
        }

        let protocol_id = frozen_mod_prompt
            .as_ref()
            .map_or_else(|| "inquiry".to_owned(), |p| p.id.clone());
        let mut frozen_spec = DiscussionSpecWire {
            spec_revision: 1,
            legacy_triad_upgraded: false,
            protocol_id,
            moderator_system_prompt: frozen_mod_prompt,
            participants: participants.clone(),
            reference_scope: normalized.reference_scope.clone(),
            max_concurrency,
            context_preset,
            frozen_at_ms: now_ms,
            spec_sha256: String::new(),
        };
        frozen_spec.spec_sha256 = compute_spec_sha256(&frozen_spec);

        let effective_ws_path = normalized.workspace_path.as_deref().or_else(|| {
            normalized
                .reference_scope
                .as_ref()
                .and_then(|r| r.workspace_path.as_deref())
        });
        let baseline = capture_input_baseline(
            &self.data_root,
            &normalized.goal,
            1,
            "epoch-1:phase_1_opening",
            &[],
            effective_ws_path,
            now_ms,
        );

        let request_id = normalized
            .request_id
            .clone()
            .unwrap_or_else(|| format!("req-{}", Uuid::now_v7()));
        let title = derive_session_title(&normalized.goal);
        let (initial_steps, initial_step_attrs) = if multi_party_explicit {
            build_phase1_multi_party_steps(&frozen_spec, &baseline.baseline_id)
        } else if models.is_roundtable() {
            (
                build_roundtable_round1_steps(
                    &models.active_debaters(),
                    round1_mode.unwrap_or_default(),
                    &normalized.goal,
                ),
                Vec::new(),
            )
        } else {
            (build_initial_steps(&harness, &normalized.goal), Vec::new())
        };

        let frozen_prompt_bundle =
            DiscussionFrozenPromptBundle::capture_current(&harness, None, false, now_ms);
        let permit = self.acquire_run_permit()?;
        let session_id_clone = session_id.clone();
        let preset_id = harness.active_preset_id.clone();
        let harness_version = harness.version.clone();
        // The reserved slot owns this bounded task after a caller disconnects. Its guard
        // cannot drop while spawn_blocking is still committing activation.
        let manager = self.clone();
        tokio::spawn(async move {
            #[cfg(any(test, feature = "test-support"))]
            manager.hold_activation_for_test().await;
            guard.arm(RunFence {
                session_id,
                generation: 1,
            })?;
            let record = manager
                .with_store(move |store| {
                    let created = store.create_session(&NewSessionRecord {
                        session_id: &session_id_clone,
                        request_id: &request_id,
                        title: &title,
                        goal: &normalized.goal,
                        preset_id: &preset_id,
                        harness_version: &harness_version,
                        workspace_id: normalized.workspace_id.as_deref(),
                        workspace_name: normalized.workspace_name.as_deref(),
                        workspace_path: normalized.workspace_path.as_deref(),
                        models: &models,
                        attached_skills: &normalized.attached_skills,
                        skill_instructions: &normalized.skill_instructions,
                        image_paths: &normalized.image_paths,
                        personas: &applied_personas,
                        enable_web_search: normalized.enable_web_search.unwrap_or(true),
                        enable_ui_mockups: normalized.enable_ui_mockups.unwrap_or(false),
                        round_counter: 1,
                        max_rounds,
                        round1_mode,
                        steps: &initial_steps,
                        now_ms,
                    })?;
                    let mut step_attrs = initial_step_attrs;
                    for attr in &mut step_attrs {
                        if let Some(sid) = created.step_ids.get(attr.step_index) {
                            attr.step_id.clone_from(&sid.0);
                        }
                    }
                    let patch = if multi_party_explicit {
                        MultiPartyStatePatch {
                            spec: Some(frozen_spec),
                            current_phase: Some(DiscussionPhaseKind::Phase1Opening),
                            current_baseline: Some(baseline),
                            budget: Some(budget),
                            step_attributions: (!step_attrs.is_empty()).then_some(step_attrs),
                            prompt_bundle: Some(frozen_prompt_bundle),
                            ..MultiPartyStatePatch::default()
                        }
                    } else {
                        MultiPartyStatePatch {
                            spec: Some(frozen_spec),
                            prompt_bundle: Some(frozen_prompt_bundle),
                            ..MultiPartyStatePatch::default()
                        }
                    };
                    Ok(store.set_initial_multi_party_state(&session_id_clone, &patch, now_ms)?)
                })
                .await?;

            manager.spawn_worker(
                record.clone(),
                harness,
                harness_path,
                process_runner,
                runner_addr,
                0,
                permit,
                &mut guard,
            )?;

            Ok(manager.overlay_runtime_fields(record.response, Some(record.run_generation)))
        })
        .await
        .map_err(|_| DiscussionError::Unavailable)?
    }

    /// Update mutable session metadata such as title, favorite flag, or plan launch receipts.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when validation fails, the session is missing, or storage fails.
    pub async fn update_metadata(
        &self,
        session_id: &str,
        request: UpdateDiscussionRequest,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        let validated = validate_update_request(request)?;
        let id = session_id.to_owned();
        let now_ms = current_millis();
        let record = self
            .with_store(move |store| {
                Ok(store.update_metadata(
                    &id,
                    validated.title.as_deref(),
                    validated.favorite,
                    validated.adr_receipt.as_ref(),
                    validated.plan_launch.as_ref(),
                    now_ms,
                )?)
            })
            .await?
            .ok_or(DiscussionError::NotFound)?;
        let snapshot = self.overlay_runtime_fields(record.response, Some(record.run_generation));
        self.broadcast_snapshot(&snapshot);
        Ok(snapshot)
    }

    /// Stop any active run and delete the discussion session durably.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the session id is invalid, missing, or storage fails.
    pub async fn delete_session(
        &self,
        session_id: &str,
        process_runner: &LocalProcessRunner,
    ) -> Result<bool, DiscussionError> {
        validate_session_id(session_id)?;
        self.stop_active_session_only(session_id, process_runner)
            .await?;
        #[cfg(any(test, feature = "test-support"))]
        self.hold_delete_after_stop_for_test().await;
        let id = session_id.to_owned();
        let deleted = self
            .with_store(move |store| Ok(store.delete_session(&id)?))
            .await?;
        if let Ok(mut coord) = self.coordinator.lock() {
            if matches!(
                coord.active.get(session_id),
                Some(SessionSlot::Orphaned { .. })
            ) {
                coord.active.remove(session_id);
            }
            if !coord.active.contains_key(session_id) {
                coord.channels.remove(session_id);
            }
            sweep_idle_channels(&mut coord);
        }
        Ok(deleted)
    }

    #[allow(clippy::too_many_lines)]
    /// Recover and resume a paused, failed, or interrupted discussion session.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the session cannot be resumed, attempts remain unresolved, or capacity/runner checks fail.
    pub async fn resume_session(
        &self,
        session_id: &str,
        request: ResumeDiscussionRequest,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        let validated_resume = validate_resume_request(request)?;
        let new_models = validated_resume.models;
        let participant_swaps = validated_resume.participant_model_swaps;
        let extra_call_budget = validated_resume.extra_call_budget;
        let pause_resolution = validated_resume.pause_resolution;
        if let Some(ref replacement) = new_models {
            ensure_models_enabled(&process_runner, replacement)?;
        }
        ensure_participant_swaps_enabled(&process_runner, &participant_swaps)?;
        self.flush_orphan_if_needed(session_id).await?;
        let mut guard = self.claim_activation(session_id)?;

        let id = session_id.to_owned();
        let mut existing = self
            .with_store(move |store| Ok(store.get_session(&id)?))
            .await?
            .ok_or(DiscussionError::NotFound)?;

        if !matches!(
            existing.response.status,
            DiscussionStatus::Partial | DiscussionStatus::Unavailable
        ) {
            return Err(DiscussionError::InvalidState);
        }

        // AC17: Handle explicit "finish_partial" resolution choice without dispatching more calls.
        if pause_resolution == Some(DiscussionPauseResolutionAction::FinishPartial) {
            guard.disarm();
            return Ok(
                self.overlay_runtime_fields(existing.response, Some(existing.run_generation))
            );
        }

        // Multi-party sessions are phase-driven: a pause after every step completed (moderator
        // parse/validation failure, needs-response, budget wait) must stay resumable because the
        // multi-party loop decides from persisted phase attribution what runs next.
        let is_multi_party =
            !existing.response.step_attributions.is_empty() && existing.response.spec.is_some();
        if !is_multi_party
            && let Some(ref replacement) = new_models
            && replacement.active_debaters() != existing.response.models.active_debaters()
        {
            return Err(DiscussionError::InvalidInput(
                "Resume replacement models must keep the exact same active debater seats as the existing session.",
            ));
        }

        // Resolve `unknown` attempts from durable Runner evidence before any mutation, so the
        // store precondition below only refuses when the outcome is genuinely unconfirmed.
        Box::pin(self.recover_unknown_attempts(session_id, process_runner.runner_addr())).await?;

        let harness = self
            .resolve_resumable_harness(&existing, harness_path.clone())
            .await?;

        // Apply paused model swaps (bumping specRevision + preserving modelHistory) and/or
        // explicit user budget top-up before resuming (`AC17`, `AC19`).
        if !participant_swaps.is_empty() || extra_call_budget.is_some() {
            let sid_swap = session_id.to_owned();
            let swap_now = current_millis();
            existing = self
                .with_store(move |store| {
                    Ok(store.apply_paused_spec_updates(
                        &sid_swap,
                        &participant_swaps,
                        extra_call_budget,
                        swap_now,
                    )?)
                })
                .await?
                .ok_or(DiscussionError::NotFound)?;
        }

        let has_retired_spec = existing
            .response
            .spec
            .as_ref()
            .is_some_and(|spec| participants_contain_retired(&spec.participants));
        if new_models.is_none()
            && (models_contain_retired(&existing.response.models) || has_retired_spec)
        {
            return Err(DiscussionError::InvalidInput(
                "Discussion session uses a retired model; swap seats before resuming.",
            ));
        }

        let effective_models = new_models.as_ref().unwrap_or(&existing.response.models);
        ensure_models_enabled(&process_runner, effective_models)?;
        if let Some(ref spec) = existing.response.spec {
            ensure_participants_enabled(&process_runner, &spec.participants)?;
        }
        let roundtable_awaiting_called_round = !is_multi_party
            && effective_models.is_roundtable()
            && existing.response.steps.last().is_some_and(|step| {
                step.status == DiscussionStepStatus::Completed
                    && step.role == DiscussionParticipantRole::Moderator
                    && !step.convergence_gate
            });
        if !is_multi_party
            && !roundtable_awaiting_called_round
            && !existing
                .response
                .steps
                .iter()
                .any(|step| step.status != DiscussionStepStatus::Completed)
        {
            return Err(DiscussionError::InvalidState);
        }

        let runner_addr = process_runner
            .runner_addr()
            .ok_or(DiscussionError::RunnerUnconfigured)?;
        let permit = self.acquire_run_permit()?;

        let sid = session_id.to_owned();
        let now_ms = current_millis();
        let harness_for_store = harness.clone();
        let is_roundtable_resume = effective_models.is_roundtable();
        let resume_debaters = effective_models.active_debaters();
        let predicted_fence = RunFence {
            session_id: sid.clone(),
            generation: existing
                .run_generation
                .checked_add(1)
                .ok_or(DiscussionError::Unavailable)?,
        };
        // The reserved slot owns this bounded task after a caller disconnects. Its guard
        // cannot drop while spawn_blocking is still committing activation.
        let manager = self.clone();
        tokio::spawn(async move {
            #[cfg(any(test, feature = "test-support"))]
            manager.hold_activation_for_test().await;
            guard.arm(predicted_fence)?;
            let resume_outcome = manager
                .with_store(move |store| {
                    Ok(store.prepare_resume_latest(
                        &sid,
                        new_models.as_ref(),
                        |next_round, max_rounds, start_idx, goal| {
                            if is_roundtable_resume {
                                vec![build_roundtable_steering_step(
                                    &resume_debaters,
                                    next_round,
                                    start_idx,
                                )]
                            } else {
                                build_adaptive_round_steps(
                                    &harness_for_store,
                                    next_round,
                                    max_rounds,
                                    start_idx,
                                    goal,
                                )
                            }
                        },
                        now_ms,
                    )?)
                })
                .await?;

            let (updated, authoritative_cursor) = match resume_outcome {
                ResumeSessionOutcome::Activated {
                    record,
                    resume_index,
                    ..
                } => (*record, resume_index),
                ResumeSessionOutcome::NotFound => {
                    guard.disarm();
                    return Err(DiscussionError::NotFound);
                }
                ResumeSessionOutcome::UnresolvedAttempt => {
                    guard.disarm();
                    return Err(DiscussionError::UnresolvedAttempt);
                }
                ResumeSessionOutcome::InvalidState
                | ResumeSessionOutcome::UnattributedLegacyTurns => {
                    guard.disarm();
                    return Err(DiscussionError::InvalidState);
                }
            };

            manager.spawn_worker(
                updated.clone(),
                harness,
                harness_path,
                process_runner,
                runner_addr,
                authoritative_cursor,
                permit,
                &mut guard,
            )?;

            let snapshot =
                manager.overlay_runtime_fields(updated.response, Some(updated.run_generation));
            manager.broadcast_snapshot(&snapshot);
            Ok(snapshot)
        })
        .await
        .map_err(|_| DiscussionError::Unavailable)?
    }

    #[allow(clippy::too_many_lines)]
    /// Fork an existing discussion session up to a specified turn sequence.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when validation fails, the parent session is missing, or execution cannot start.
    pub async fn fork_session(
        &self,
        parent_session_id: &str,
        request: ForkDiscussionRequest,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(parent_session_id)?;
        self.flush_orphan_if_needed(parent_session_id).await?;
        let pre_preset = request
            .context_preset
            .unwrap_or(DiscussionContextPreset::Deep);
        let mut req = validate_fork_request_with_preset(request, pre_preset)?;

        let lookup_id = parent_session_id.to_owned();
        let parent = self
            .with_store(move |store| Ok(store.get_session(&lookup_id)?))
            .await?
            .ok_or(DiscussionError::NotFound)?;
        let effective_preset = req.context_preset.unwrap_or(parent.response.context_preset);
        if req.participants.is_none() {
            let effective_models = req.models.as_ref().unwrap_or(&parent.response.models);
            canonicalize_models_skill_participants(&mut req.skill_instructions, effective_models);
        }
        validate_skill_instructions(&mut req.skill_instructions, effective_preset)?;

        let parent_for_slice = parent.clone();
        let req_turn_seq = req.up_to_turn_seq;
        let req_phase_id = req.up_to_phase_id.clone();
        let fork_slice = self
            .with_store(move |store| {
                Ok(store.compute_nonlinear_fork_slice(
                    &parent_for_slice,
                    req_turn_seq,
                    req_phase_id.as_deref(),
                )?)
            })
            .await?;

        let effective_up_to_turn_seq = fork_slice.effective_up_to_turn_seq;
        if effective_up_to_turn_seq == 0
            || !parent
                .response
                .turns
                .iter()
                .any(|turn| turn.turn_seq == effective_up_to_turn_seq)
        {
            return Err(DiscussionError::InvalidInput(
                "Requested fork upToTurnSeq or upToPhaseId was not found in session turns.",
            ));
        }

        let now_ms = current_millis();
        let should_upgrade_bundle = req.apply_current_prompt_bundle == Some(true)
            || parent.frozen_prompt_bundle().is_none();
        let (harness, fork_bundle) = if should_upgrade_bundle {
            let loaded = load_harness_blocking(
                harness_path.clone(),
                Some(parent.response.preset_id.clone()),
            )
            .await?;
            let upgraded = DiscussionFrozenPromptBundle::capture_current(
                &loaded,
                parent.prompt_bundle_snapshot_id(),
                true,
                now_ms,
            );
            (loaded, Some(upgraded))
        } else if let Some(parent_bundle) = parent.frozen_prompt_bundle() {
            (
                parent_bundle.restored_harness(),
                Some(parent_bundle.fork_inherited(now_ms)),
            )
        } else {
            let loaded = load_harness_blocking(
                harness_path.clone(),
                Some(parent.response.preset_id.clone()),
            )
            .await?;
            (loaded, None)
        };

        let copied_turn_attributions = fork_slice.copied_turn_attributions;
        let copied_turns = fork_slice.copied_turns;
        let copied_steps = fork_slice.copied_steps;
        let base_round = fork_slice.base_round;
        let copied_compactions = filter_persistable_fork_compactions(
            &parent.response.compactions,
            &copied_turns,
            effective_up_to_turn_seq,
        );

        // The store freezes the effective roster, instructions and copied protocol
        // state in the same transaction as the child. Dispatch receives that record.
        let models = if let Some(participants) = req.participants.as_ref() {
            ensure_participants_enabled(&process_runner, participants)?;
            legacy_models_from_participants(participants)?
        } else {
            req.models
                .clone()
                .unwrap_or_else(|| parent.response.models.clone())
        };
        if req.models.is_some() || req.steering_prompt.is_some() {
            ensure_models_enabled(&process_runner, &models)?;
        }

        if let Some(steering_text) = req.steering_prompt.clone() {
            return Box::pin(self.start_steering_fork(
                parent,
                harness,
                fork_bundle,
                harness_path,
                process_runner,
                models,
                effective_up_to_turn_seq,
                req,
                steering_text,
                base_round,
                copied_steps,
                copied_turns,
                copied_compactions,
                now_ms,
            ))
            .await;
        }

        let max_rounds = parent.response.max_rounds.max(base_round);
        let initial_status = if is_fork_moderator_conclusion(
            &copied_turns,
            &copied_steps,
            &copied_turn_attributions,
            &harness,
            base_round,
            max_rounds,
        ) {
            DiscussionStatus::Completed
        } else {
            DiscussionStatus::Partial
        };
        let child_sid = format!("disc-{}", Uuid::now_v7());
        let record = Box::pin(self.persist_fork_session(
            child_sid,
            parent,
            fork_bundle,
            initial_status,
            models,
            effective_up_to_turn_seq,
            req,
            base_round,
            max_rounds,
            copied_steps,
            copied_turns,
            copied_compactions,
            now_ms,
        ))
        .await?;
        Ok(record.response)
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_steering_fork(
        &self,
        parent: StoredDiscussionRecord,
        harness: DiscussionHarnessResponse,
        fork_bundle: Option<DiscussionFrozenPromptBundle>,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
        models: DiscussionModelsWire,
        up_to_turn_seq: u32,
        request: ForkDiscussionRequest,
        steering_text: String,
        base_round: u32,
        mut copied_steps: Vec<DiscussionStepWire>,
        mut copied_turns: Vec<DiscussionTurnWire>,
        copied_compactions: Vec<DiscussionCompactionItemWire>,
        now_ms: i64,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        let child_sid = format!("disc-{}", Uuid::now_v7());
        let mut guard = self.claim_activation(&child_sid)?;
        if models_contain_retired(&models) {
            return Err(DiscussionError::InvalidInput(
                "Discussion seat model is retired and cannot be executed.",
            ));
        }
        let runner_addr = process_runner
            .runner_addr()
            .ok_or(DiscussionError::RunnerUnconfigured)?;
        let permit = self.acquire_run_permit()?;
        let next_round = base_round.saturating_add(1);
        let max_rounds = parent.response.max_rounds.max(next_round);
        let resume_index = copied_steps.len();
        if parent.response.step_attributions.is_empty() {
            if models.is_roundtable() {
                copied_steps.push(build_roundtable_steering_step(
                    &models.active_debaters(),
                    next_round,
                    resume_index,
                ));
            } else {
                copied_steps.extend(build_human_followup_steps(
                    &harness,
                    next_round,
                    max_rounds,
                    resume_index,
                    &parent.response.goal,
                ));
            }
        }
        copied_turns.push(DiscussionTurnWire {
            turn_seq: up_to_turn_seq + 1,
            role: DiscussionRole::Human,
            model: "user".to_owned(),
            text: steering_text,
            reasoning_summary: None,
            job_id: format!("human-{}", Uuid::now_v7()),
            round_index: next_round,
            step_label: Some("분기 스티어링".to_owned()),
            is_steering: true,
            events: Vec::new(),
            latency_ms: None,
            created_at_ms: now_ms,
        });
        // The reserved slot owns this bounded task after a caller disconnects. Its guard
        // cannot drop while spawn_blocking is still committing activation.
        let manager = self.clone();
        tokio::spawn(async move {
            #[cfg(any(test, feature = "test-support"))]
            manager.hold_activation_for_test().await;
            guard.arm(RunFence {
                session_id: child_sid.clone(),
                generation: 1,
            })?;
            let record = Box::pin(manager.persist_fork_session(
                child_sid,
                parent,
                fork_bundle,
                DiscussionStatus::Running,
                models,
                up_to_turn_seq,
                request,
                next_round,
                max_rounds,
                copied_steps,
                copied_turns,
                copied_compactions,
                now_ms,
            ))
            .await?;
            let authoritative_resume_index = record
                .response
                .steps
                .iter()
                .position(|step| step.status != DiscussionStepStatus::Completed)
                .unwrap_or(record.response.steps.len());
            manager.spawn_worker(
                record.clone(),
                harness,
                harness_path,
                process_runner,
                runner_addr,
                authoritative_resume_index,
                permit,
                &mut guard,
            )?;
            Ok(manager.overlay_runtime_fields(record.response, Some(record.run_generation)))
        })
        .await
        .map_err(|_| DiscussionError::Unavailable)?
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_fork_session(
        &self,
        child_sid: String,
        parent: StoredDiscussionRecord,
        fork_bundle: Option<DiscussionFrozenPromptBundle>,
        status: DiscussionStatus,
        models: DiscussionModelsWire,
        forked_from_turn_seq: u32,
        request: ForkDiscussionRequest,
        round_counter: u32,
        max_rounds: u32,
        steps: Vec<DiscussionStepWire>,
        copied_turns: Vec<DiscussionTurnWire>,
        copied_compactions: Vec<DiscussionCompactionItemWire>,
        now_ms: i64,
    ) -> Result<StoredDiscussionRecord, DiscussionError> {
        let child_req_id = format!("fork-{}", Uuid::now_v7());
        let child_title = format!("Branch {}", request.branch_label);
        self.with_store(move |store| {
            let fork_rec = ForkSessionRecord {
                session_id: &child_sid,
                request_id: &child_req_id,
                title: &child_title,
                goal: &parent.response.goal,
                preset_id: &parent.response.preset_id,
                harness_version: &parent.response.harness_version,
                status,
                workspace_id: parent.response.workspace_id.as_deref(),
                workspace_name: parent.response.workspace_name.as_deref(),
                workspace_path: parent.response.workspace_path.as_deref(),
                models: &models,
                attached_skills: &parent.response.attached_skills,
                skill_instructions: &parent.skill_instructions,
                personas: &parent.response.personas,
                parent_session_id: &parent.response.session_id,
                forked_from_turn_seq,
                branch_label: &request.branch_label,
                enable_web_search: parent.response.enable_web_search,
                enable_ui_mockups: parent.response.enable_ui_mockups,
                round_counter,
                max_rounds,
                round1_mode: parent.response.round1_mode,
                steps: &steps,
                copied_turns: &copied_turns,
                compactions: &copied_compactions,
                now_ms,
            };
            let created = match fork_bundle {
                Some(bundle) => {
                    store.create_fork_session_with_bundle(&fork_rec, &request, bundle)?
                }
                None => store.create_fork_session_with_request(&fork_rec, &request)?,
            };
            Ok(created)
        })
        .await
    }

    /// Resolve this session's `unknown` Runner attempts before a resume/follow-up precondition.
    ///
    /// Rules (Runner `POST /v1/runs/{id}/cancel` always answers `{run_id, cancelled}`):
    /// every attempt, including a different boot, requires `cancelled=false` to be `Reaped`;
    /// `cancelled=true` is re-probed (bounded) and stays
    /// `unknown` while active. Any health/client failure leaves the attempt `unknown`. The whole
    /// pass is time-bounded, holds no lock across `.await`, and the final verdict is re-read from
    /// SQLite. Returns how many receipts this call recorded (each bumps `revision` by one).
    async fn recover_unknown_attempts(
        &self,
        session_id: &str,
        runner_addr: Option<std::net::SocketAddr>,
    ) -> Result<u64, DiscussionError> {
        let sid = session_id.to_owned();
        let unknown = self
            .with_store(move |store| Ok(store.list_unknown_attempts(&sid)?))
            .await?;
        if unknown.is_empty() {
            return Ok(0);
        }
        let runner_addr = runner_addr.ok_or(DiscussionError::RunnerUnconfigured)?;
        let mut recorded = 0_u64;
        if let Ok(client) = RunnerHttpClient::new(runner_addr) {
            let pass = async {
                let Some(current_instance) = probe_runner_instance_id(&client, runner_addr).await
                else {
                    warn!(
                        session_id,
                        unknown_attempts = unknown.len(),
                        "runner health probe failed; unknown discussion attempts stay unresolved"
                    );
                    return;
                };
                let fallback_instance = fallback_runner_instance_id(runner_addr);
                for attempt in &unknown {
                    if !probe_unknown_attempt(
                        &client,
                        attempt,
                        &current_instance,
                        &fallback_instance,
                    )
                    .await
                    {
                        continue;
                    }
                    let sid_rec = session_id.to_owned();
                    let attempt_rec = attempt.clone();
                    let now_ms = current_millis();
                    if let Ok(AttemptMutationOutcome::Applied(_)) = self
                        .with_store(move |store| {
                            Ok(store.record_recovered_attempt_receipt(
                                &sid_rec,
                                &attempt_rec,
                                AttemptReceipt::Reaped,
                                now_ms,
                            )?)
                        })
                        .await
                    {
                        recorded += 1;
                    }
                }
            };
            if tokio::time::timeout(UNKNOWN_ATTEMPT_RECOVERY_TIMEOUT, pass)
                .await
                .is_err()
            {
                warn!(session_id, "unknown discussion attempt recovery timed out");
            }
        }
        let sid = session_id.to_owned();
        let remaining = self
            .with_store(move |store| Ok(store.list_unknown_attempts(&sid)?))
            .await?;
        if remaining.is_empty() {
            return Ok(recorded);
        }
        warn!(
            session_id,
            remaining = remaining.len(),
            recovered = recorded,
            run_ids = ?remaining.iter().map(|a| a.run_id.as_str()).collect::<Vec<_>>(),
            "discussion attempts remain unknown after bounded runner recovery"
        );
        Err(DiscussionError::UnresolvedAttempt)
    }

    async fn resolve_resumable_harness(
        &self,
        record: &StoredDiscussionRecord,
        harness_path: Option<PathBuf>,
    ) -> Result<DiscussionHarnessResponse, DiscussionError> {
        match &record.prompt_bundle_state {
            StoredPromptBundleState::Verified(bundle) => Ok(bundle.restored_harness()),
            StoredPromptBundleState::Corrupt(message) => Err(DiscussionError::ResumeIncompatible {
                code: "CORRUPT_PROMPT_SNAPSHOT",
                message,
            }),
            StoredPromptBundleState::UnsupportedVersion {
                encoding_version,
                assembler_version,
                output_schema_version,
            } => {
                warn!(
                    session_id = %record.response.session_id,
                    encoding_version,
                    assembler_version,
                    output_schema_version,
                    "rejecting resume for unsupported prompt bundle version"
                );
                Err(DiscussionError::ResumeIncompatible {
                    code: "UNSUPPORTED_PROMPT_BUNDLE",
                    message: "Saved session uses an unsupported prompt bundle or schema version; fork to a new branch instead.",
                })
            }
            StoredPromptBundleState::LegacyAbsent => {
                if record.unattributed_ai_turns {
                    return Err(DiscussionError::ResumeIncompatible {
                        code: "UNREPRODUCIBLE_SESSION_INPUT",
                        message: "Legacy session turns lack step attribution; fork to a new branch instead.",
                    });
                }
                if record.response.spec.as_ref().is_some_and(|spec| {
                    spec.participants
                        .iter()
                        .any(|seat| seat.persona_id.is_some() && seat.persona_snapshot.is_none())
                }) {
                    return Err(DiscussionError::ResumeIncompatible {
                        code: "UNREPRODUCIBLE_SESSION_INPUT",
                        message: "Legacy session seat persona snapshot is missing; fork to a new branch instead.",
                    });
                }
                let loaded = load_harness_blocking(
                    harness_path,
                    Some(record.response.preset_id.clone()),
                )
                .await
                .map_err(|_| DiscussionError::ResumeIncompatible {
                    code: "UNREPRODUCIBLE_SESSION_INPUT",
                    message: "Legacy session harness configuration is unavailable; fork to a new branch instead.",
                })?;
                if loaded.version != record.response.harness_version {
                    return Err(DiscussionError::ResumeIncompatible {
                        code: "UNREPRODUCIBLE_SESSION_INPUT",
                        message: "Legacy session harness version differs from current configuration; fork to a new branch instead.",
                    });
                }
                Ok(loaded)
            }
        }
    }

    /// Run a moderator-authored compaction pass over committed turns.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the session is not compactable, runner is unavailable, or storage fails.
    pub async fn create_compaction(
        &self,
        session_id: &str,
        request: CreateDiscussionCompactionRequest,
        harness_path: Option<PathBuf>,
        process_runner: &LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        let focus_note = validate_create_compaction_request(request)?;
        if self.has_session_slot(session_id)? {
            return Err(DiscussionError::InvalidState);
        }
        let session = self.get_session(session_id).await?;
        if session.status == DiscussionStatus::Running || session.turns.is_empty() {
            return Err(DiscussionError::InvalidState);
        }
        let timeouts = load_harness_blocking(harness_path, Some(session.preset_id.clone()))
            .await?
            .timeouts;
        let compaction =
            run_moderator_compaction(&session, focus_note.as_deref(), timeouts, process_runner)
                .await?;
        let sid = session_id.to_owned();
        let now_ms = current_millis();
        let outcome = self
            .with_store(move |store| Ok(store.upsert_compaction(&sid, &compaction, now_ms)?))
            .await?;
        let record = match outcome {
            UpsertCompactionOutcome::Updated(record) => *record,
            UpsertCompactionOutcome::NotFound => return Err(DiscussionError::NotFound),
            UpsertCompactionOutcome::InvalidState => return Err(DiscussionError::InvalidState),
        };
        let snapshot = self.overlay_runtime_fields(record.response, Some(record.run_generation));
        self.broadcast_snapshot(&snapshot);
        Ok(snapshot)
    }

    /// Generate a moderator implementation plan handoff synchronously.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the session is not ready, runner fails, or persistence fails.
    pub async fn plan_handoff(
        &self,
        session_id: &str,
        request: PlanDiscussionHandoffRequest,
        harness_path: Option<PathBuf>,
        process_runner: &LocalProcessRunner,
    ) -> Result<DiscussionPlanHandoffResponse, DiscussionError> {
        validate_session_id(session_id)?;
        let extra = validate_plan_handoff_request(request)?;
        let session = self.get_session(session_id).await?;
        let timeouts = load_harness_blocking(harness_path, Some(session.preset_id.clone()))
            .await?
            .timeouts;
        let mut resp =
            run_moderator_plan_handoff(&session, extra.as_deref(), timeouts, process_runner)
                .await?;
        self.persist_plan_history(&mut resp).await?;
        Ok(resp)
    }

    async fn persist_plan_history(
        &self,
        resp: &mut DiscussionPlanHandoffResponse,
    ) -> Result<(), DiscussionError> {
        let plan_id = resp
            .plan_id
            .clone()
            .filter(|id| !id.trim().is_empty())
            .unwrap_or_else(|| format!("plan-{}", Uuid::now_v7()));
        resp.plan_id = Some(plan_id.clone());
        let resp_clone = resp.clone();
        if let Some(updated) = self
            .with_store(move |store| Ok(store.record_plan_history(&resp_clone, &plan_id)?))
            .await?
        {
            let snapshot =
                self.overlay_runtime_fields(updated.response, Some(updated.run_generation));
            self.broadcast_snapshot(&snapshot);
        }
        Ok(())
    }

    /// Start a streaming moderator implementation plan handoff task.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when input/state is invalid, capacity is exhausted, or runner is unconfigured.
    pub async fn start_plan_handoff_stream(
        &self,
        session_id: &str,
        request: PlanDiscussionHandoffRequest,
        harness_path: Option<PathBuf>,
        process_runner: &LocalProcessRunner,
    ) -> Result<DiscussionPlanHandoffSubscription, DiscussionError> {
        validate_session_id(session_id)?;
        let extra = validate_plan_handoff_request(request)?;
        if self.has_session_slot(session_id)? {
            return Err(DiscussionError::InvalidState);
        }
        let session = self.get_session(session_id).await?;
        ensure_synthesis_ready(&session)?;
        if process_runner.runner_addr().is_none() {
            return Err(DiscussionError::RunnerUnconfigured);
        }
        let timeouts = load_harness_blocking(harness_path, Some(session.preset_id.clone()))
            .await?
            .timeouts;
        let prepared =
            prepare_moderator_plan_handoff(session, extra.as_deref(), timeouts, process_runner)?;
        let permit = self.acquire_permit_from(&self.plan_handoff_slots)?;
        self.spawn_plan_handoff_stream(prepared, permit)
    }

    /// Generate an architecture decision record draft from a completed discussion.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the session is not ready, runner fails, or persistence fails.
    pub async fn adr_draft(
        &self,
        session_id: &str,
        request: CreateDiscussionAdrDraftRequest,
        harness_path: Option<PathBuf>,
        process_runner: &LocalProcessRunner,
    ) -> Result<DiscussionAdrDraftResponse, DiscussionError> {
        validate_session_id(session_id)?;
        let project_slug = validate_adr_draft_request(request)?;
        let session = self.get_session(session_id).await?;
        let timeouts = load_harness_blocking(harness_path, Some(session.preset_id.clone()))
            .await?
            .timeouts;
        run_moderator_adr_draft(&session, project_slug.as_deref(), timeouts, process_runner).await
    }

    /// Generate a follow-up or recurring schedule draft from a completed discussion.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the session is not ready, runner fails, or validation fails.
    pub async fn schedule_handoff(
        &self,
        session_id: &str,
        request: ScheduleDiscussionHandoffRequest,
        harness_path: Option<PathBuf>,
        process_runner: &LocalProcessRunner,
    ) -> Result<DiscussionScheduleHandoffResponse, DiscussionError> {
        validate_session_id(session_id)?;
        let extra = validate_schedule_handoff_request(request)?;
        let session = self.get_session(session_id).await?;
        ensure_synthesis_ready(&session)?;
        let timeouts = load_harness_blocking(harness_path, Some(session.preset_id.clone()))
            .await?
            .timeouts;
        run_moderator_schedule_handoff(&session, extra.as_deref(), timeouts, process_runner).await
    }

    #[allow(clippy::too_many_lines)]
    /// Submit human steering or a post-completion follow-up intervention.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when validation/state/idempotency checks fail or execution cannot start.
    pub async fn submit_intervention(
        &self,
        session_id: &str,
        request: DiscussionInterventionRequest,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        self.flush_orphan_if_needed(session_id).await?;
        let mut activation_guard = self.reserve_activation(session_id, true)?;
        let validated_int = validate_intervention_request(request)?;
        let text = validated_int.text;
        let maybe_request_id = validated_int.request_id;
        let int_kind = validated_int.kind;
        let premise_mode = validated_int.premise_override_mode;
        let int_image_paths = validated_int.image_paths;
        let request_id = maybe_request_id.unwrap_or_else(|| format!("int-{}", Uuid::now_v7()));

        let sid_existing = session_id.to_owned();
        let existing_record = self
            .with_store(move |store| Ok(store.get_session(&sid_existing)?))
            .await?
            .ok_or(DiscussionError::NotFound)?;
        let existing = self.overlay_runtime_fields(
            existing_record.response.clone(),
            Some(existing_record.run_generation),
        );
        if existing.status == DiscussionStatus::Unavailable {
            return Err(DiscussionError::InvalidState);
        }

        // AC19: a follow-up on a non-running multi-party session never auto-increases the budget
        // and never bypasses a pending budget decision. Paused mid-epoch it only queues (the next
        // phase barrier after a resume consumes it); after a finished epoch it starts the
        // continuation epoch when the budget funds its minimum, or parks `budget_waiting` with 0
        // calls dispatched.
        let mp_gate = multi_party_followup_gate(&existing);
        let is_active = activation_guard.is_none();
        let mut prepared_followup: Option<(
            std::net::SocketAddr,
            DiscussionHarnessResponse,
            OwnedSemaphorePermit,
        )> = None;
        if !is_active
            && existing.status != DiscussionStatus::Running
            && matches!(
                mp_gate,
                MultiPartyFollowupGate::Legacy | MultiPartyFollowupGate::Start
            )
        {
            if models_contain_retired(&existing.models) {
                return Err(DiscussionError::InvalidInput(
                    "Discussion session uses a retired model; swap seats before running follow-up.",
                ));
            }
            ensure_models_enabled(&process_runner, &existing.models)?;
            if let Some(ref spec) = existing.spec {
                ensure_participants_enabled(&process_runner, &spec.participants)?;
            }
            let runner_addr = process_runner
                .runner_addr()
                .ok_or(DiscussionError::RunnerUnconfigured)?;
            let harness = self
                .resolve_resumable_harness(&existing_record, harness_path.clone())
                .await?;
            let permit = self.acquire_run_permit()?;
            prepared_followup = Some((runner_addr, harness, permit));
        }

        let harness_for_steps = if let Some((_, ref harness, _)) = prepared_followup {
            Some(harness.clone())
        } else if let Some(frozen) = existing_record.frozen_prompt_bundle() {
            Some(frozen.restored_harness())
        } else {
            load_harness_blocking(harness_path.clone(), Some(existing.preset_id.clone()))
                .await
                .ok()
        };

        let sid = session_id.to_owned();
        let outcome = self
            .with_store(move |store| {
                let build_steps = |next_round: u32, new_max: u32, resume_idx: usize, goal: &str| {
                    harness_for_steps.as_ref().map_or_else(Vec::new, |h| {
                        build_human_followup_steps(h, next_round, new_max, resume_idx, goal)
                    })
                };
                Ok(store.submit_intervention_v2(
                    &sid,
                    &request_id,
                    &text,
                    int_kind,
                    premise_mode,
                    &int_image_paths,
                    build_steps,
                    current_millis(),
                )?)
            })
            .await?;

        if !matches!(
            &outcome,
            InterventionCommitOutcome::StartFollowup { .. }
                | InterventionCommitOutcome::ActivationRequired { .. }
        ) && let Some(guard) = activation_guard.as_mut()
        {
            guard.disarm();
        }
        match outcome {
            InterventionCommitOutcome::NotFound => Err(DiscussionError::NotFound),
            InterventionCommitOutcome::InvalidState => Err(DiscussionError::InvalidState),
            InterventionCommitOutcome::IdempotentReplay { record } => {
                Ok(self.overlay_runtime_fields(record.response, Some(record.run_generation)))
            }
            InterventionCommitOutcome::RequestConflict => {
                Err(DiscussionError::InterventionRequestConflict)
            }
            InterventionCommitOutcome::QueuedInCurrentEpoch { record } => {
                let snapshot =
                    self.overlay_runtime_fields(record.response, Some(record.run_generation));
                self.broadcast_snapshot(&snapshot);
                Ok(snapshot)
            }
            InterventionCommitOutcome::StartFollowup {
                record,
                resume_index,
            } => {
                if let Some(snapshot) = self
                    .hold_multi_party_followup(session_id, &mp_gate, &record.response)
                    .await?
                {
                    return Ok(snapshot);
                }
                let mut guard = activation_guard
                    .take()
                    .ok_or(DiscussionError::InvalidState)?;
                guard.arm(record.run_fence())?;
                self.spawn_intervention_followup(
                    &mut guard,
                    *record,
                    resume_index,
                    prepared_followup,
                    harness_path,
                    process_runner,
                )
                .await
            }
            InterventionCommitOutcome::ActivationRequired { record, .. } => {
                if let Some(snapshot) = self
                    .hold_multi_party_followup(session_id, &mp_gate, &record.response)
                    .await?
                {
                    return Ok(snapshot);
                }
                // The intervention is already durable. If a running worker finished in the
                // meantime, acquire ownership now; a competing activation keeps it queued.
                let guard = match activation_guard.take() {
                    Some(guard) => guard,
                    None => match self.claim_activation(session_id) {
                        Ok(guard) => guard,
                        Err(DiscussionError::InvalidState) => {
                            return Ok(self.overlay_runtime_fields(
                                record.response,
                                Some(record.run_generation),
                            ));
                        }
                        Err(error) => return Err(error),
                    },
                };
                Box::pin(self.activate_and_spawn_intervention_followup(
                    guard,
                    session_id,
                    record.response.revision,
                    &record.response.preset_id,
                    prepared_followup,
                    harness_path,
                    process_runner,
                ))
                .await
            }
        }
    }

    /// Apply a non-dispatching multi-party follow-up gate: `QueueOnly` keeps the intervention
    /// queued, `Park` turns it into a human turn and parks `budget_waiting` for the next epoch.
    /// `None` means the follow-up proceeds (legacy path or a fundable continuation epoch).
    async fn hold_multi_party_followup(
        &self,
        session_id: &str,
        gate: &MultiPartyFollowupGate,
        queued: &DiscussionSessionResponse,
    ) -> Result<Option<DiscussionSessionResponse>, DiscussionError> {
        let response = match gate {
            MultiPartyFollowupGate::Legacy | MultiPartyFollowupGate::Start => return Ok(None),
            MultiPartyFollowupGate::QueueOnly => queued.clone(),
            MultiPartyFollowupGate::Park { budget, message } => {
                let sid = session_id.to_owned();
                let budget = budget.clone();
                let message = message.clone();
                let now_ms = current_millis();
                self.with_store(move |store| {
                    Ok(store.park_multi_party_followup(&sid, &budget, &message, now_ms)?)
                })
                .await?
                .map_or_else(|| queued.clone(), |r| r.response)
            }
        };
        let snapshot = self.overlay_runtime_fields(response, None);
        self.broadcast_snapshot(&snapshot);
        Ok(Some(snapshot))
    }

    async fn spawn_intervention_followup(
        &self,
        guard: &mut ActivationGuard,
        record: StoredDiscussionRecord,
        resume_index: usize,
        prepared_followup: Option<(
            std::net::SocketAddr,
            DiscussionHarnessResponse,
            OwnedSemaphorePermit,
        )>,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        let (runner_addr, harness, permit) = if let Some(parts) = prepared_followup {
            parts
        } else {
            let runner_addr = process_runner
                .runner_addr()
                .ok_or(DiscussionError::RunnerUnconfigured)?;
            let harness = load_harness_blocking(
                harness_path.clone(),
                Some(record.response.preset_id.clone()),
            )
            .await?;
            let permit = self.acquire_run_permit()?;
            (runner_addr, harness, permit)
        };
        let snapshot =
            self.overlay_runtime_fields(record.response.clone(), Some(record.run_generation));
        self.spawn_worker(
            record,
            harness,
            harness_path,
            process_runner,
            runner_addr,
            resume_index,
            permit,
            guard,
        )?;
        self.broadcast_snapshot(&snapshot);
        Ok(snapshot)
    }

    #[allow(clippy::too_many_arguments)]
    async fn activate_and_spawn_intervention_followup(
        &self,
        mut guard: ActivationGuard,
        session_id: &str,
        expected_revision: u64,
        preset_id: &str,
        prepared_followup: Option<(
            std::net::SocketAddr,
            DiscussionHarnessResponse,
            OwnedSemaphorePermit,
        )>,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        let (runner_addr, harness, permit) = if let Some(parts) = prepared_followup {
            parts
        } else {
            let runner_addr = process_runner
                .runner_addr()
                .ok_or(DiscussionError::RunnerUnconfigured)?;
            let harness =
                load_harness_blocking(harness_path.clone(), Some(preset_id.to_owned())).await?;
            let permit = self.acquire_run_permit()?;
            (runner_addr, harness, permit)
        };
        // Each recovered receipt advances the session revision by exactly one, so the CAS
        // expectation moves with our own writes only; any foreign change still reads as stale.
        let recovered =
            Box::pin(self.recover_unknown_attempts(session_id, Some(runner_addr))).await?;
        let expected_revision = expected_revision.saturating_add(recovered);
        let lookup = session_id.to_owned();
        let durable = self
            .with_store(move |store| Ok(store.get_session(&lookup)?))
            .await?
            .ok_or(DiscussionError::NotFound)?;
        let predicted_fence = RunFence {
            session_id: session_id.to_owned(),
            generation: durable
                .run_generation
                .checked_add(1)
                .ok_or(DiscussionError::Unavailable)?,
        };
        let sid = session_id.to_owned();
        let harness_for_steps = harness.clone();
        let is_roundtable_followup = durable.response.models.is_roundtable();
        let followup_debaters = durable.response.models.active_debaters();
        // Ownership survives request cancellation until commit and spawn have settled.
        let manager = self.clone();
        tokio::spawn(async move {
            #[cfg(any(test, feature = "test-support"))]
            manager.hold_activation_for_test().await;
            guard.arm(predicted_fence)?;
            let activation = manager
                .with_store(move |store| {
                    let build_steps =
                        |next_round: u32, new_max: u32, resume_idx: usize, goal: &str| {
                            if is_roundtable_followup {
                                vec![build_roundtable_steering_step(
                                    &followup_debaters,
                                    next_round,
                                    resume_idx,
                                )]
                            } else {
                                build_human_followup_steps(
                                    &harness_for_steps,
                                    next_round,
                                    new_max,
                                    resume_idx,
                                    goal,
                                )
                            }
                        };
                    Ok(store.activate_intervention_followup(
                        &sid,
                        expected_revision,
                        build_steps,
                        current_millis(),
                    )?)
                })
                .await?;
            match activation {
                RunActivationOutcome::Activated {
                    record,
                    resume_index,
                    ..
                } => {
                    manager
                        .spawn_intervention_followup(
                            &mut guard,
                            *record,
                            resume_index,
                            Some((runner_addr, harness, permit)),
                            harness_path,
                            process_runner,
                        )
                        .await
                }
                RunActivationOutcome::NotFound => {
                    guard.disarm();
                    Err(DiscussionError::NotFound)
                }
                RunActivationOutcome::UnresolvedAttempt => {
                    guard.disarm();
                    Err(DiscussionError::UnresolvedAttempt)
                }
                RunActivationOutcome::InvalidState
                | RunActivationOutcome::StaleRevision
                | RunActivationOutcome::UnattributedLegacyTurns => {
                    guard.disarm();
                    Err(DiscussionError::InvalidState)
                }
            }
        })
        .await
        .map_err(|_| DiscussionError::Unavailable)?
    }

    #[allow(clippy::too_many_lines)]
    /// Apply an operator approve/decline decision to a pending round-extension prompt.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the session has no pending extension, unresolved attempts remain, or storage fails.
    pub async fn extension_decision(
        &self,
        session_id: &str,
        request: DiscussionExtensionDecisionRequest,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        self.flush_orphan_if_needed(session_id).await?;
        let mut guard = self.claim_activation(session_id)?;
        let sid = session_id.to_owned();
        let durable = self
            .with_store(move |store| Ok(store.get_session(&sid)?))
            .await?
            .ok_or(DiscussionError::NotFound)?;
        let predicted_fence = RunFence {
            session_id: session_id.to_owned(),
            generation: durable
                .run_generation
                .checked_add(1)
                .ok_or(DiscussionError::Unavailable)?,
        };
        let existing = durable.response;
        if existing.pending_extension.is_none() || existing.status == DiscussionStatus::Running {
            return Err(DiscussionError::InvalidState);
        }
        if request.approve && models_contain_retired(&existing.models) {
            return Err(DiscussionError::InvalidInput(
                "Discussion session uses a retired model; swap seats before extending.",
            ));
        }
        if request.approve {
            ensure_models_enabled(&process_runner, &existing.models)?;
            if let Some(ref spec) = existing.spec {
                ensure_participants_enabled(&process_runner, &spec.participants)?;
            }
        }

        let harness =
            load_harness_blocking(harness_path.clone(), Some(existing.preset_id.clone())).await?;

        let prepared_run = if request.approve {
            let runner_addr = process_runner
                .runner_addr()
                .ok_or(DiscussionError::RunnerUnconfigured)?;
            let permit = self.acquire_run_permit()?;
            Some((runner_addr, permit))
        } else {
            None
        };

        if request.approve {
            self.recover_unknown_attempts(session_id, process_runner.runner_addr())
                .await?;
        }
        let sid = session_id.to_owned();
        let approve = request.approve;
        let extra_rounds = request.extra_rounds.unwrap_or(1).clamp(1, 3);
        let concluded_tag = harness.convergence_gate.concluded_tag.clone();
        let continue_tag = harness.convergence_gate.continue_tag.clone();
        let harness_for_steps = harness.clone();
        let is_roundtable_ext = existing.models.is_roundtable();
        let ext_debaters = existing.models.active_debaters();
        let ext_called = if is_roundtable_ext {
            existing
                .turns
                .iter()
                .rev()
                .find(|turn| turn.role == DiscussionRole::Moderator)
                .map_or_else(
                    || ext_debaters.clone(),
                    |turn| parse_call_seats(&turn.text, &ext_debaters),
                )
        } else {
            Vec::new()
        };
        let now_ms = current_millis();

        // The reserved slot owns this bounded task after a caller disconnects. Its guard
        // cannot drop while spawn_blocking is still committing activation.
        let manager = self.clone();
        tokio::spawn(async move {
            #[cfg(any(test, feature = "test-support"))]
            manager.hold_activation_for_test().await;
            if approve {
                guard.arm(predicted_fence)?;
            }
            let outcome = manager
                .with_store(move |store| {
                    Ok(store.apply_extension_decision(ExtensionDecisionParams {
                        session_id: &sid,
                        approve,
                        extra_rounds,
                        concluded_tag: &concluded_tag,
                        continue_tag: &continue_tag,
                        build_extra_steps: |next_round, new_max, resume_idx, goal| {
                            if is_roundtable_ext {
                                build_roundtable_called_round_steps(
                                    &ext_called,
                                    &ext_debaters,
                                    next_round,
                                    new_max,
                                    resume_idx,
                                    false,
                                )
                            } else {
                                build_adaptive_round_steps(
                                    &harness_for_steps,
                                    next_round,
                                    new_max,
                                    resume_idx,
                                    goal,
                                )
                            }
                        },
                        now_ms,
                    })?)
                })
                .await?;

            match outcome {
                ExtensionDecisionOutcome::NotFound => {
                    guard.disarm();
                    Err(DiscussionError::NotFound)
                }
                ExtensionDecisionOutcome::InvalidState => {
                    guard.disarm();
                    Err(DiscussionError::InvalidState)
                }
                ExtensionDecisionOutcome::UnresolvedAttempt => {
                    guard.disarm();
                    Err(DiscussionError::UnresolvedAttempt)
                }
                ExtensionDecisionOutcome::Approved {
                    record,
                    resume_index,
                } => {
                    let Some((runner_addr, permit)) = prepared_run else {
                        return Err(DiscussionError::Unavailable);
                    };
                    manager.spawn_worker(
                        *record.clone(),
                        harness,
                        harness_path,
                        process_runner,
                        runner_addr,
                        resume_index,
                        permit,
                        &mut guard,
                    )?;
                    let snapshot = manager
                        .overlay_runtime_fields(record.response, Some(record.run_generation));
                    manager.broadcast_snapshot(&snapshot);
                    Ok(snapshot)
                }
                ExtensionDecisionOutcome::DeclinedCompleted { record } => {
                    guard.disarm();
                    let snapshot = manager
                        .overlay_runtime_fields(record.response, Some(record.run_generation));
                    manager.broadcast_snapshot(&snapshot);
                    manager.broadcast_done(&snapshot);
                    Ok(snapshot)
                }
            }
        })
        .await
        .map_err(|_| DiscussionError::Unavailable)?
    }

    /// Cancel an active discussion run and finalize its durable stopped state.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the session id is invalid, missing, or storage fails.
    pub async fn stop_session(
        &self,
        session_id: &str,
        process_runner: &LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        self.flush_orphan_if_needed(session_id).await?;
        self.stop_active_session_only(session_id, process_runner)
            .await?;
        self.flush_orphan_if_needed(session_id).await?;

        for _ in 0..2 {
            let sid = session_id.to_owned();
            let record = self
                .with_store(move |store| Ok(store.get_session(&sid)?))
                .await?
                .ok_or(DiscussionError::NotFound)?;
            if record.response.status != DiscussionStatus::Running {
                return Ok(
                    self.overlay_runtime_fields(record.response, Some(record.run_generation))
                );
            }
            let fence = record.run_fence();
            let has_ai_turns = record
                .response
                .turns
                .iter()
                .any(|turn| turn.role != DiscussionRole::Human);
            let requested_status = if has_ai_turns {
                DiscussionStatus::Partial
            } else {
                DiscussionStatus::Unavailable
            };
            let now_ms = current_millis();
            if let Some(updated) = self
                .with_store(move |store| {
                    Ok(store.finish_fenced_run(
                        &fence,
                        requested_status,
                        Some("사용자가 토론을 중지했습니다."),
                        None,
                        true,
                        now_ms,
                    )?)
                })
                .await?
            {
                let snapshot =
                    self.overlay_runtime_fields(updated.response, Some(updated.run_generation));
                self.broadcast_snapshot(&snapshot);
                self.broadcast_done(&snapshot);
                self.cleanup_active(session_id, &record.run_fence());
                return Ok(snapshot);
            }
        }

        let sid = session_id.to_owned();
        let final_record = self
            .with_store(move |store| Ok(store.get_session(&sid)?))
            .await?
            .ok_or(DiscussionError::NotFound)?;
        if final_record.response.status == DiscussionStatus::Running {
            return Err(DiscussionError::Unavailable);
        }
        Ok(self.overlay_runtime_fields(final_record.response, Some(final_record.run_generation)))
    }

    async fn stop_active_session_only(
        &self,
        session_id: &str,
        process_runner: &LocalProcessRunner,
    ) -> Result<(), DiscussionError> {
        let (handle, fallback_run_ids) = {
            let Ok(coord) = self.coordinator.lock() else {
                return Err(DiscussionError::Unavailable);
            };
            if matches!(
                coord.active.get(session_id),
                Some(SessionSlot::Activating { .. })
            ) {
                return Err(DiscussionError::InvalidState);
            }
            if let Some(control) = coord.active.get(session_id).and_then(SessionSlot::control) {
                control.cancel.cancel();
                let task = control.task.lock().ok().and_then(|mut guard| guard.take());
                let run_ids = if task.is_none() {
                    control.take_all_run_ids()
                } else {
                    Vec::new()
                };
                (task, run_ids)
            } else {
                (None, Vec::new())
            }
        };

        if let Some(join) = handle {
            let _ = join.await;
        } else if !fallback_run_ids.is_empty()
            && let Some(addr) = process_runner.runner_addr()
            && let Ok(client) = RunnerHttpClient::new(addr)
        {
            for run_id in fallback_run_ids {
                let _ =
                    tokio::time::timeout(RUNNER_CANCEL_TIMEOUT, client.cancel_run(&run_id)).await;
            }
        }
        Ok(())
    }

    /// Subscribe to live snapshot, event, and completion signals for `session_id`.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the session id is invalid, missing, or storage fails.
    pub async fn subscribe(
        &self,
        session_id: &str,
    ) -> Result<DiscussionSubscription, DiscussionError> {
        validate_session_id(session_id)?;
        // Sweep idle non-active channels first, then subscribe BEFORE loading durable state
        // so no transition/done signal can be missed between SQLite read and broadcast join.
        let (rx, latest_rx, channel) = {
            let Ok(mut coord) = self.coordinator.lock() else {
                return Err(DiscussionError::Unavailable);
            };
            let state = &mut *coord;
            let active = &state.active;
            state.channels.retain(|sid, ch| {
                sid == session_id || active.contains_key(sid) || ch.sender.receiver_count() > 0
            });
            let ch = coord
                .channels
                .entry(session_id.to_owned())
                .or_insert_with(|| Arc::new(SessionRuntimeChannel::new(None)));
            (ch.sender.subscribe(), ch.latest_rx.clone(), Arc::clone(ch))
        };

        let durable = match self.get_session(session_id).await {
            Ok(session) => session,
            Err(err) => {
                drop(rx);
                drop(latest_rx);
                if let Ok(mut coord) = self.coordinator.lock() {
                    sweep_idle_channels(&mut coord);
                }
                return Err(err);
            }
        };
        let cached = latest_rx.borrow().clone();
        let initial = match cached {
            Some(c) if snapshot_advances(&durable, &c) => c,
            _ => durable,
        };
        publish_latest(&channel.latest_tx, &initial);
        Ok(DiscussionSubscription {
            initial,
            rx,
            latest_rx,
        })
    }

    fn acquire_run_permit(&self) -> Result<OwnedSemaphorePermit, DiscussionError> {
        self.acquire_permit_from(&self.slots)
    }

    fn acquire_permit_from(
        &self,
        pool: &Arc<Semaphore>,
    ) -> Result<OwnedSemaphorePermit, DiscussionError> {
        {
            let Ok(coord) = self.coordinator.lock() else {
                return Err(DiscussionError::Unavailable);
            };
            if coord.stopping {
                return Err(DiscussionError::Unavailable);
            }
        }
        pool.clone()
            .try_acquire_owned()
            .map_err(|_| DiscussionError::Capacity)
    }

    fn spawn_plan_handoff_stream(
        &self,
        prepared: PreparedModeratorPlanHandoff,
        permit: OwnedSemaphorePermit,
    ) -> Result<DiscussionPlanHandoffSubscription, DiscussionError> {
        let (sse_tx, sse_rx) =
            mpsc::channel::<DiscussionPlanHandoffStreamSignal>(PLAN_HANDOFF_STREAM_CAPACITY);
        let started_wire = DiscussionPlanHandoffStartedWire {
            session_id: prepared.session.session_id.clone(),
            run_id: prepared.cli_request.run_id.clone(),
            moderator_model: prepared.session.models.moderator.model_id.clone(),
            effect: prepared.cli_request.effect.clone(),
            turn_count: prepared.turn_count,
            cited_paths: prepared.cited_paths.clone(),
            prompt_chars: prepared.prompt_chars,
            started_at_ms: current_millis(),
        };
        if sse_tx
            .try_send(DiscussionPlanHandoffStreamSignal::Started(started_wire))
            .is_err()
        {
            return Err(DiscussionError::Unavailable);
        }

        let Ok(mut coord) = self.coordinator.lock() else {
            return Err(DiscussionError::Unavailable);
        };
        if coord.stopping {
            return Err(DiscussionError::Unavailable);
        }
        let cancel = coord.shutdown.child_token();
        let guard_cancel = cancel.clone();
        let task_id = coord.next_plan_handoff_task_id;
        coord.next_plan_handoff_task_id = task_id.saturating_add(1);
        let coordinator_ref = Arc::clone(&self.coordinator);
        let manager_ref = self.clone();
        let handle = tokio::spawn(async move {
            let _permit = permit;
            let _cleanup = PlanHandoffTaskCleanup {
                coordinator: coordinator_ref,
                task_id,
            };
            run_plan_handoff_stream_worker(manager_ref, prepared, cancel, sse_tx).await;
        });
        coord.plan_handoff_tasks.insert(task_id, handle);

        Ok(DiscussionPlanHandoffSubscription {
            rx: sse_rx,
            cancel_on_drop: CancelOnDrop(guard_cancel),
        })
    }

    fn has_session_slot(&self, session_id: &str) -> Result<bool, DiscussionError> {
        let coord = self
            .coordinator
            .lock()
            .map_err(|_| DiscussionError::Unavailable)?;
        if coord.stopping {
            return Err(DiscussionError::Unavailable);
        }
        Ok(coord.active.contains_key(session_id))
    }

    fn reserve_activation(
        &self,
        session_id: &str,
        allow_running: bool,
    ) -> Result<Option<ActivationGuard>, DiscussionError> {
        let mut coord = self
            .coordinator
            .lock()
            .map_err(|_| DiscussionError::Unavailable)?;
        if coord.stopping {
            return Err(DiscussionError::Unavailable);
        }
        match coord.active.get(session_id) {
            Some(SessionSlot::Running { .. }) if allow_running => return Ok(None),
            Some(_) => return Err(DiscussionError::InvalidState),
            None => {}
        }
        coord.active.insert(
            session_id.to_owned(),
            SessionSlot::Activating { armed_fence: None },
        );
        Ok(Some(ActivationGuard {
            coordinator: Arc::clone(&self.coordinator),
            session_id: session_id.to_owned(),
            transferred: false,
        }))
    }

    fn claim_activation(&self, session_id: &str) -> Result<ActivationGuard, DiscussionError> {
        self.reserve_activation(session_id, false)?
            .ok_or(DiscussionError::InvalidState)
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_worker(
        &self,
        record: StoredDiscussionRecord,
        harness: DiscussionHarnessResponse,
        _harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
        runner_addr: std::net::SocketAddr,
        start_step_index: usize,
        permit: OwnedSemaphorePermit,
        guard: &mut ActivationGuard,
    ) -> Result<(), DiscussionError> {
        let session_id = record.response.session_id.clone();
        let initial_fence = record.run_fence();
        let cancel = CancellationToken::new();
        let control = Arc::new(ActiveSessionControl::new(cancel));
        let mut coord = self
            .coordinator
            .lock()
            .map_err(|_| DiscussionError::Unavailable)?;
        if coord.stopping {
            return Err(DiscussionError::InvalidState);
        }
        match coord.active.get_mut(&session_id) {
            Some(SessionSlot::Activating {
                armed_fence: Some(predicted),
            }) if guard.session_id == session_id => {
                if *predicted != initial_fence {
                    // A committed generation must never be abandoned under a stale prediction.
                    *predicted = initial_fence;
                    return Err(DiscussionError::InvalidState);
                }
            }
            _ => return Err(DiscussionError::InvalidState),
        }
        let channel = Arc::clone(
            coord
                .channels
                .entry(session_id.clone())
                .or_insert_with(|| Arc::new(SessionRuntimeChannel::new(None))),
        );
        publish_latest(&channel.latest_tx, &record.response);
        let manager = self.clone();
        let control_clone = Arc::clone(&control);
        let slot_fence = initial_fence.clone();
        let handle = tokio::spawn(async move {
            let _permit = permit;
            let worker_manager = manager.clone();
            let worker_control = Arc::clone(&control_clone);
            let worker_channel = Arc::clone(&channel);
            let worker = AbortOnDropHandle::new(tokio::spawn(async move {
                Box::pin(worker_manager.run_session_loop(
                    record,
                    harness,
                    process_runner,
                    runner_addr,
                    start_step_index,
                    worker_control,
                    worker_channel,
                ))
                .await;
            }));
            if let Err(error) = worker.await {
                warn!(?error, session_id = %initial_fence.session_id, "discussion worker terminated unexpectedly");
            }
            manager
                .supervise_worker_exit(&initial_fence, runner_addr, &control_clone, &channel)
                .await;
        });
        // Install the supervisor handle and Running slot atomically with respect to stop/drain.
        *control
            .task
            .lock()
            .map_err(|_| DiscussionError::Unavailable)? = Some(handle);
        coord.active.insert(
            session_id,
            SessionSlot::Running {
                fence: slot_fence,
                control,
            },
        );
        guard.transferred = true;
        Ok(())
    }

    async fn reconcile_orphan(
        &self,
        fence: &RunFence,
    ) -> Result<AttemptMutationOutcome, DiscussionError> {
        #[cfg(any(test, feature = "test-support"))]
        if self.test_fault_active("fail:reconcile_orphan_run") {
            return Err(DiscussionError::Unavailable);
        }
        let fence = fence.clone();
        self.with_store(move |store| Ok(store.reconcile_orphan_run(&fence, current_millis())?))
            .await
    }

    fn mark_orphaned(&self, fence: &RunFence) {
        if let Ok(mut coord) = self.coordinator.lock()
            && matches!(coord.active.get(&fence.session_id), Some(SessionSlot::Running { fence: current, .. }) if current == fence)
        {
            coord.active.insert(
                fence.session_id.clone(),
                SessionSlot::Orphaned {
                    fence: fence.clone(),
                },
            );
        }
    }

    fn publish_terminal_if_owned(
        &self,
        fence: &RunFence,
        channel: &SessionRuntimeChannel,
        snapshot: DiscussionSessionResponse,
    ) {
        if snapshot.status == DiscussionStatus::Running {
            return;
        }
        let Ok(coord) = self.coordinator.lock() else {
            return;
        };
        let owns_slot = matches!(coord.active.get(&fence.session_id),
            Some(SessionSlot::Running { fence: current, .. } | SessionSlot::Orphaned { fence: current }) if current == fence);
        if owns_slot {
            // Synchronous publication and the ownership check share the lock. A flush/resume
            // cannot replace this generation between validation and sending its final event.
            channel.publish_snapshot(snapshot.clone());
            channel.publish_done(DiscussionStreamDoneWire {
                session_id: snapshot.session_id,
                revision: snapshot.revision,
                status: snapshot.status,
            });
        }
    }

    async fn flush_orphan_if_needed(&self, session_id: &str) -> Result<(), DiscussionError> {
        let fence = {
            let coord = self
                .coordinator
                .lock()
                .map_err(|_| DiscussionError::Unavailable)?;
            match coord.active.get(session_id) {
                Some(SessionSlot::Orphaned { fence }) => Some(fence.clone()),
                _ => None,
            }
        };
        let Some(fence) = fence else {
            return Ok(());
        };
        match self.reconcile_orphan(&fence).await? {
            AttemptMutationOutcome::Applied(_)
            | AttemptMutationOutcome::StaleFence
            | AttemptMutationOutcome::NotFound => {
                let mut coord = self
                    .coordinator
                    .lock()
                    .map_err(|_| DiscussionError::Unavailable)?;
                if matches!(coord.active.get(session_id), Some(SessionSlot::Orphaned { fence: current }) if current == &fence)
                {
                    coord.active.remove(session_id);
                    sweep_idle_channels(&mut coord);
                }
                Ok(())
            }
            _ => Err(DiscussionError::Unavailable),
        }
    }

    async fn supervise_worker_exit(
        &self,
        initial_fence: &RunFence,
        runner_addr: std::net::SocketAddr,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        // Run IDs belong to this control and generation. A terminal helper may have
        // already removed/orphaned the slot while a panicked child left a Runner call.
        // Cancel those calls even then; only durable reconciliation needs slot ownership.
        if let Ok(client) = RunnerHttpClient::new(runner_addr) {
            for run_id in control.take_all_run_ids() {
                let _ =
                    tokio::time::timeout(RUNNER_CANCEL_TIMEOUT, client.cancel_run(&run_id)).await;
            }
        }
        let owns_run = self.coordinator.lock().is_ok_and(|coord| {
            matches!(coord.active.get(&initial_fence.session_id), Some(SessionSlot::Running { fence, .. }) if fence == initial_fence)
        });
        if !owns_run {
            return;
        }
        let mut settled = false;
        let mut recovered = None;
        for _ in 0..3 {
            match self.reconcile_orphan(initial_fence).await {
                Ok(AttemptMutationOutcome::Applied(record)) => {
                    recovered = Some(*record);
                    settled = true;
                    break;
                }
                Ok(AttemptMutationOutcome::StaleFence | AttemptMutationOutcome::NotFound) => {
                    settled = true;
                    break;
                }
                _ => {}
            }
        }
        if !settled {
            self.mark_orphaned(initial_fence);
        }
        if recovered.is_none() {
            let sid = initial_fence.session_id.clone();
            recovered = self
                .with_store(move |store| Ok(store.get_session(&sid)?))
                .await
                .ok()
                .flatten();
        }
        let final_snapshot = if let Some(record) = recovered {
            Some(self.overlay_runtime_fields(record.response, Some(record.run_generation)))
        } else if !settled {
            // Even when SQLite cannot be read, retain and publish the last known snapshot.
            // The channel belongs to this slot; do not project a replacement generation.
            let coord = self.coordinator.lock().ok();
            if coord.as_ref().is_some_and(|coord| matches!(coord.active.get(&initial_fence.session_id), Some(SessionSlot::Orphaned { fence }) if fence == initial_fence)) {
                channel.latest_rx.borrow().clone().map(|mut snapshot| {
                    if snapshot.status == DiscussionStatus::Running {
                        snapshot.status = interrupted_status(&snapshot);
                        snapshot.active_step = None;
                        snapshot.active_steps.clear();
                    }
                    snapshot
                })
            } else { None }
        } else {
            None
        };
        if let Some(snapshot) = final_snapshot {
            self.publish_terminal_if_owned(initial_fence, channel, snapshot);
        }
        if settled {
            self.cleanup_active(&initial_fence.session_id, initial_fence);
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_session_loop(
        self,
        mut record: StoredDiscussionRecord,
        harness: DiscussionHarnessResponse,
        process_runner: LocalProcessRunner,
        runner_addr: std::net::SocketAddr,
        mut step_cursor: usize,
        control: Arc<ActiveSessionControl>,
        channel: Arc<SessionRuntimeChannel>,
    ) {
        let session_id = record.response.session_id.clone();
        let Ok(runner_client) = RunnerHttpClient::new(runner_addr)
            .and_then(|c| c.with_run_timeout(harness.timeouts.max_turn_timeout()))
        else {
            self.finalize_aborted(
                &session_id,
                &mut record,
                "heterarchy-runner 클라이언트를 초기화할 수 없어요.",
                false,
                &control,
                &channel,
            )
            .await;
            return;
        };

        let runner_instance_id = resolve_runner_instance_id(&runner_client, runner_addr).await;

        // Route multi-party sessions (explicit 2..=8 debaters + 1 moderator) through the
        // unified 0..5 (+ 3.5 ResolutionDraft) phase engine with N+1 closing reserve lock.
        if !record.response.step_attributions.is_empty() && record.response.spec.is_some() {
            Box::pin(self.run_multi_party_session_loop(
                &session_id,
                &mut record,
                &harness,
                &process_runner,
                &runner_client,
                &runner_instance_id,
                &control,
                &channel,
            ))
            .await;
            return;
        }

        loop {
            if control.cancel.is_cancelled() {
                self.finalize_aborted(
                    &session_id,
                    &mut record,
                    "사용자가 토론을 중지했어요.",
                    true,
                    &control,
                    &channel,
                )
                .await;
                return;
            }

            if step_cursor >= record.response.steps.len() {
                let fence = record.run_fence();
                let concluded_tag = harness.convergence_gate.concluded_tag.clone();
                let continue_tag = harness.convergence_gate.continue_tag.clone();
                let harness_for_store = harness.clone();
                let is_roundtable = record.response.models.is_roundtable();
                let active_debaters = record.response.models.active_debaters();
                let active_debaters_review = active_debaters.clone();
                let now_ms = current_millis();
                let commit_res = self
                    .with_store(move |store| {
                        Ok(store.finalize_fenced_session(
                            &fence,
                            &concluded_tag,
                            &continue_tag,
                            |round, insert_at, goal| {
                                if is_roundtable {
                                    build_roundtable_steering_step(
                                        &active_debaters,
                                        round,
                                        insert_at,
                                    )
                                } else {
                                    build_injected_steering_step(
                                        &harness_for_store,
                                        round,
                                        insert_at,
                                        goal,
                                    )
                                }
                            },
                            |next_round, new_max, start_idx, goal| {
                                if is_roundtable {
                                    vec![build_roundtable_steering_step(
                                        &active_debaters_review,
                                        next_round,
                                        start_idx,
                                    )]
                                } else {
                                    build_adaptive_round_steps(
                                        &harness_for_store,
                                        next_round,
                                        new_max,
                                        start_idx,
                                        goal,
                                    )
                                }
                            },
                            now_ms,
                        )?)
                    })
                    .await;
                if self
                    .handle_step_commit_outcome(
                        &session_id,
                        &mut record,
                        commit_res,
                        &control,
                        &channel,
                    )
                    .await
                {
                    continue;
                }
                return;
            }

            if record.response.steps[step_cursor].status == DiscussionStepStatus::Completed {
                step_cursor += 1;
                continue;
            }

            if let Some((batch_indices, batch_end)) =
                blind_parallel_batch_indices(&record.response.steps, step_cursor)
            {
                if !Box::pin(self.run_blind_parallel_batch(
                    &session_id,
                    &mut record,
                    &harness,
                    &process_runner,
                    &runner_client,
                    &runner_instance_id,
                    &batch_indices,
                    &control,
                    &channel,
                ))
                .await
                {
                    return;
                }
                step_cursor = batch_end;
                continue;
            }

            if !self
                .run_single_step(
                    &session_id,
                    &mut record,
                    &harness,
                    &process_runner,
                    &runner_client,
                    &runner_instance_id,
                    step_cursor,
                    &control,
                    &channel,
                )
                .await
            {
                return;
            }
            step_cursor += 1;
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_single_step(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        harness: &DiscussionHarnessResponse,
        process_runner: &LocalProcessRunner,
        runner_client: &RunnerHttpClient,
        runner_instance_id: &str,
        step_cursor: usize,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let Some(step_id) = record.step_ids.get(step_cursor).cloned() else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        };
        let step = record.response.steps[step_cursor].clone();
        let Some(seat) = record.response.models.seat(step.role).cloned() else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        };
        let active_step = DiscussionActiveStepWire {
            step_index: step.step_index,
            role: step.role,
            model: seat.model_id.clone(),
            label: step.short_label.clone(),
            title: step.title.clone(),
            round: step.round,
            participant_id: None,
            phase_id: None,
        };
        if let Ok(mut guard) = control.live_events.lock() {
            guard.clear();
        }

        if !self
            .mark_step_running_fenced(record, &step_id, Some(&active_step), channel)
            .await
        {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        }

        let previous_turns: &[DiscussionTurnWire] = if step.round == 1 && step.blind_parallel {
            &[]
        } else {
            &record.response.turns
        };
        let outcome = self
            .execute_triad_step(
                runner_client,
                process_runner,
                harness,
                record,
                &step,
                &step_id,
                runner_instance_id,
                &seat,
                &active_step,
                previous_turns,
                control,
                channel,
            )
            .await;

        self.finish_single_step_outcome(
            session_id,
            record,
            harness,
            runner_client,
            process_runner,
            step_cursor,
            &step,
            &step_id,
            &seat.model_id,
            outcome,
            control,
            channel,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_single_step_outcome(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        harness: &DiscussionHarnessResponse,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        step_cursor: usize,
        step: &DiscussionStepWire,
        step_id: &StepIdentity,
        model_id: &str,
        outcome: StepRunOutcome,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        match outcome {
            StepRunOutcome::FenceLost => {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                false
            }
            StepRunOutcome::Cancelled => {
                self.finalize_aborted(
                    session_id,
                    record,
                    "사용자가 토론을 중지했어요.",
                    true,
                    control,
                    channel,
                )
                .await;
                false
            }
            StepRunOutcome::QuotaExhausted(failure) => {
                self.mark_step_failed_and_finalize(
                    session_id,
                    record,
                    std::slice::from_ref(step_id),
                    &failure.message,
                    Some(step.role),
                    control,
                    channel,
                )
                .await;
                false
            }
            StepRunOutcome::Failed(failure) => {
                self.mark_step_failed_and_finalize(
                    session_id,
                    record,
                    std::slice::from_ref(step_id),
                    &failure.message,
                    None,
                    control,
                    channel,
                )
                .await;
                false
            }
            StepRunOutcome::Completed(completed) => {
                self.complete_single_step(
                    session_id,
                    record,
                    harness,
                    runner_client,
                    process_runner,
                    step_cursor,
                    step,
                    model_id,
                    *completed,
                    control,
                    channel,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn complete_single_step(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        harness: &DiscussionHarnessResponse,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        step_cursor: usize,
        step: &DiscussionStepWire,
        model_id: &str,
        completed: StepCompletedDetail,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let fence = record.run_fence();
        let role = DiscussionRole::from(step.role);
        let owned_model = model_id.to_owned();
        let step_round = step.round;
        let step_label = step.short_label.clone();
        let is_steering = step.is_steering;
        let turn_now = current_millis();
        let reply_for_gate = completed.reply.clone();

        let commit_attempt_res = self
            .with_store(move |store| {
                let turn = NewTurnRecord {
                    role,
                    model: &owned_model,
                    text: &completed.reply,
                    reasoning_summary: completed.reasoning_summary.as_deref(),
                    job_id: &completed.run_id,
                    round_index: step_round,
                    step_label: Some(&step_label),
                    is_steering,
                    events: &completed.events,
                    latency_ms: Some(completed.latency_ms),
                    created_at_ms: turn_now,
                };
                Ok(store.commit_step_attempts(
                    &fence,
                    &[FencedTurnCommit {
                        attempt: &completed.attempt,
                        turn,
                    }],
                    turn_now,
                )?)
            })
            .await;

        if let Ok(AttemptMutationOutcome::Applied(updated)) = commit_attempt_res {
            *record = *updated;
        } else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        }

        if !self
            .maybe_append_next_round_steps(
                session_id,
                record,
                harness,
                runner_client,
                process_runner,
                step_cursor,
                step,
                &reply_for_gate,
                turn_now,
                control,
                channel,
            )
            .await
        {
            return false;
        }

        self.finalize_fenced_after_commit(session_id, record, harness, turn_now, control, channel)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn maybe_append_next_round_steps(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        harness: &DiscussionHarnessResponse,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        step_cursor: usize,
        step: &DiscussionStepWire,
        reply_for_gate: &str,
        turn_now: i64,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let is_roundtable = record.response.models.is_roundtable();
        let at_tail = step_cursor + 1 == record.response.steps.len();
        let roundtable_r1_moderator = is_roundtable
            && at_tail
            && step.role == DiscussionParticipantRole::Moderator
            && !step.convergence_gate
            && !step.is_steering
            && step.round == 1;
        let roundtable_followup_steering = is_roundtable
            && at_tail
            && step.role == DiscussionParticipantRole::Moderator
            && step.is_steering
            && !step.convergence_gate;
        let gate_continues = step.convergence_gate
            && should_continue_round(
                reply_for_gate,
                &harness.convergence_gate.concluded_tag,
                &harness.convergence_gate.continue_tag,
                record.response.round_counter,
                record.response.max_rounds,
            );

        if !(gate_continues || roundtable_r1_moderator || roundtable_followup_steering) {
            return true;
        }

        if (gate_continues || roundtable_r1_moderator)
            && should_trigger_auto_moderator_checkpoint(&record.response)
            && !self
                .try_run_in_flight_moderator_checkpoint(
                    runner_client,
                    process_runner,
                    harness,
                    record,
                    control,
                    channel,
                )
                .await
        {
            return false;
        }
        let (next_round, adaptive) = if is_roundtable {
            let active_debaters = record.response.models.active_debaters();
            let called = parse_call_seats(reply_for_gate, &active_debaters);
            let target_round = if roundtable_followup_steering {
                step.round
            } else {
                record.response.round_counter.saturating_add(1)
            };
            let steps = build_roundtable_called_round_steps(
                &called,
                &active_debaters,
                target_round,
                record.response.max_rounds,
                step_cursor + 1,
                roundtable_followup_steering,
            );
            (target_round, steps)
        } else {
            let next_round = record.response.round_counter.saturating_add(1);
            let steps = build_adaptive_round_steps(
                harness,
                next_round,
                record.response.max_rounds,
                step_cursor + 1,
                &record.response.goal,
            );
            (next_round, steps)
        };
        let fence = record.run_fence();
        let append_res = self
            .with_store(move |store| {
                Ok(store.append_fenced_adaptive_round(
                    &fence,
                    step_cursor + 1,
                    next_round,
                    &adaptive,
                    turn_now,
                )?)
            })
            .await;
        if let Ok(AttemptMutationOutcome::Applied(updated)) = append_res {
            *record = *updated;
            true
        } else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            false
        }
    }

    async fn finalize_fenced_after_commit(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        harness: &DiscussionHarnessResponse,
        now_ms: i64,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let fence = record.run_fence();
        let concluded_tag = harness.convergence_gate.concluded_tag.clone();
        let continue_tag = harness.convergence_gate.continue_tag.clone();
        let harness_for_store = harness.clone();
        let is_roundtable = record.response.models.is_roundtable();
        let active_debaters = record.response.models.active_debaters();
        let active_debaters_review = active_debaters.clone();
        let commit_res = self
            .with_store(move |store| {
                Ok(store.finalize_fenced_session(
                    &fence,
                    &concluded_tag,
                    &continue_tag,
                    |round, insert_at, goal| {
                        if is_roundtable {
                            build_roundtable_steering_step(&active_debaters, round, insert_at)
                        } else {
                            build_injected_steering_step(&harness_for_store, round, insert_at, goal)
                        }
                    },
                    |next_round, new_max, start_idx, goal| {
                        if is_roundtable {
                            vec![build_roundtable_steering_step(
                                &active_debaters_review,
                                next_round,
                                start_idx,
                            )]
                        } else {
                            build_adaptive_round_steps(
                                &harness_for_store,
                                next_round,
                                new_max,
                                start_idx,
                                goal,
                            )
                        }
                    },
                    now_ms,
                )?)
            })
            .await;

        self.handle_step_commit_outcome(session_id, record, commit_res, control, channel)
            .await
    }

    /// Run a non-fatal, read-only Moderator Compaction checkpoint between rounds when prompt
    /// pressure crosses 75% of the active preset budget (or begins evicting turns).
    /// Returns `false` only when cancelled by the user or when the run fence is lost.
    #[allow(clippy::too_many_lines)]
    async fn try_run_in_flight_moderator_checkpoint(
        &self,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &mut StoredDiscussionRecord,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        if control.cancel.is_cancelled() {
            self.finalize_aborted(
                &record.response.session_id.clone(),
                record,
                "사용자가 토론을 중지했어요.",
                true,
                control,
                channel,
            )
            .await;
            return false;
        }
        let Some(last_turn) = record.response.turns.last() else {
            return true;
        };
        let round_index = last_turn.round_index.max(1);
        let up_to_turn_seq = last_turn.turn_seq.max(1);
        let seat = &record.response.models.moderator;
        let prompt = build_compaction_prompt(&record.response, None);
        let binary_override = resolve_binary_override(process_runner, seat.provider);
        let timeout_ms = u64::try_from(
            harness
                .timeouts
                .turn_timeout_for(&seat.effect, true)
                .as_millis(),
        )
        .unwrap_or(1_800_000);
        let run_id = format!("disc-auto-mod-compact-{}", Uuid::now_v7());
        let cli_request = CliRunRequest {
            run_id: run_id.clone(),
            provider: seat.provider,
            binary_override,
            model_id: seat.model_id.clone(),
            effect: seat.effect.clone(),
            workspace_path: record.response.workspace_path.clone(),
            approval_mode: RunnerApprovalMode::ReadOnly,
            enable_web_search: false,
            prompt,
            image_paths: Vec::new(),
            timeout_ms: Some(timeout_ms),
            env_context: RunnerEnvContext::default(),
        };

        control.register_run_id(run_id.clone());
        let (event_tx, mut event_rx) = mpsc::channel::<RunnerStreamEvent>(32);
        let run_fut = runner_client.stream_run(&cli_request, event_tx);
        tokio::pin!(run_fut);

        let stream_res = loop {
            tokio::select! {
                () = control.cancel.cancelled() => {
                    let _ = tokio::time::timeout(
                        RUNNER_CANCEL_TIMEOUT,
                        runner_client.cancel_run(&run_id),
                    )
                    .await;
                    control.unregister_run_id(&run_id);
                    let sid = record.response.session_id.clone();
                    self.finalize_aborted(
                        &sid,
                        record,
                        "사용자가 토론을 중지했어요.",
                        true,
                        control,
                        channel,
                    )
                    .await;
                    return false;
                }
                maybe_ev = event_rx.recv() => {
                    if maybe_ev.is_none() {
                        // Channel closed; wait on run_fut completion in next poll.
                    }
                }
                res = &mut run_fut => break res,
            }
        };
        control.unregister_run_id(&run_id);

        let Ok(completed) = stream_res else {
            warn!(
                session_id = %record.response.session_id,
                round = round_index,
                "in-flight moderator checkpoint compaction failed; continuing with round auto-compactions"
            );
            return true;
        };
        if completed.execution_status != CliRunExecutionStatus::Completed {
            warn!(
                session_id = %record.response.session_id,
                round = round_index,
                "in-flight moderator checkpoint returned non-zero; continuing with round auto-compactions"
            );
            return true;
        }
        let Some(reply) = non_empty_trimmed(completed.reply.as_deref()) else {
            return true;
        };

        let item = build_in_flight_moderator_compaction_item(
            &record.response,
            &reply,
            round_index,
            up_to_turn_seq,
        );
        let fence = record.run_fence();
        let now_ms = current_millis();
        match self
            .with_store(move |store| Ok(store.upsert_fenced_compaction(&fence, item, now_ms)?))
            .await
        {
            Ok(AttemptMutationOutcome::Applied(updated)) => {
                *record = *updated;
                channel.publish_snapshot(
                    self.overlay_runtime_fields(
                        record.response.clone(),
                        Some(record.run_generation),
                    ),
                );
                true
            }
            Ok(AttemptMutationOutcome::StaleFence) => {
                let sid = record.response.session_id.clone();
                self.abort_on_commit_failure(&sid, record, control, channel)
                    .await;
                false
            }
            _ => true,
        }
    }

    async fn handle_step_commit_outcome(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        commit_res: Result<StepCommitOutcome, DiscussionError>,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        if let Ok(mut guard) = control.live_events.lock() {
            guard.clear();
        }
        match commit_res {
            Ok(
                StepCommitOutcome::ContinueRunning(updated)
                | StepCommitOutcome::EpochCompletedContinue(updated),
            ) => {
                *record = *updated;
                channel.publish_snapshot(
                    self.overlay_runtime_fields(
                        record.response.clone(),
                        Some(record.run_generation),
                    ),
                );
                true
            }
            Ok(
                StepCommitOutcome::PausedForExtension(updated)
                | StepCommitOutcome::EpochCompleted(updated),
            ) => {
                *record = *updated;
                let final_snapshot = self
                    .overlay_runtime_fields(record.response.clone(), Some(record.run_generation));
                channel.publish_snapshot(final_snapshot.clone());
                channel.publish_done(DiscussionStreamDoneWire {
                    session_id: session_id.to_owned(),
                    revision: final_snapshot.revision,
                    status: final_snapshot.status,
                });
                self.cleanup_active(session_id, &record.run_fence());
                false
            }
            Ok(
                StepCommitOutcome::NotFound
                | StepCommitOutcome::StaleFence
                | StepCommitOutcome::InvalidState,
            )
            | Err(_) => {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                false
            }
        }
    }

    async fn abort_on_commit_failure(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        self.persist_terminal(
            session_id,
            record,
            DiscussionStatus::Partial,
            Some("토론 결과의 SQLite 트랜잭션 저장에 실패해 완료 처리를 보류했습니다."),
            None,
            false,
            control,
            channel,
        )
        .await;
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_blind_parallel_batch(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        harness: &DiscussionHarnessResponse,
        process_runner: &LocalProcessRunner,
        runner_client: &RunnerHttpClient,
        runner_instance_id: &str,
        batch_indices: &[usize],
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        struct BlindBatchItem {
            step_id: StepIdentity,
            step: DiscussionStepWire,
            seat: DiscussionSeatSpecWire,
            active_step: DiscussionActiveStepWire,
        }

        let mut batch = Vec::with_capacity(batch_indices.len());
        for &idx in batch_indices {
            let Some(step_id) = record.step_ids.get(idx).cloned() else {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                return false;
            };
            let Some(step) = record.response.steps.get(idx).cloned() else {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                return false;
            };
            let Some(seat) = record.response.models.seat(step.role).cloned() else {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                return false;
            };
            let active_step = DiscussionActiveStepWire {
                step_index: step.step_index,
                role: step.role,
                model: seat.model_id.clone(),
                label: step.short_label.clone(),
                title: step.title.clone(),
                round: step.round,
                participant_id: None,
                phase_id: None,
            };
            batch.push(BlindBatchItem {
                step_id,
                step,
                seat,
                active_step,
            });
        }
        if let Ok(mut guard) = control.live_events.lock() {
            guard.clear();
        }
        for item in &batch {
            if !self
                .mark_step_running_fenced(record, &item.step_id, Some(&item.active_step), channel)
                .await
            {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                return false;
            }
        }

        let record_snapshot: &StoredDiscussionRecord = record;
        let run_slot = |slot_idx: usize| {
            let batch_ref = &batch;
            async move {
                let item = batch_ref.get(slot_idx)?;
                Some(
                    self.run_blind_parallel_half(
                        runner_client,
                        process_runner,
                        harness,
                        record_snapshot,
                        &item.step,
                        &item.step_id,
                        runner_instance_id,
                        &item.seat,
                        &item.active_step,
                        control,
                        channel,
                    )
                    .await,
                )
            }
        };
        let (o0, o1, o2, o3, o4) = tokio::join!(
            run_slot(0),
            run_slot(1),
            run_slot(2),
            run_slot(3),
            run_slot(4),
        );
        let outcomes = [o0, o1, o2, o3, o4];

        let mut completed_items: Vec<(DiscussionStepWire, String, StepCompletedDetail)> =
            Vec::with_capacity(batch.len());
        let mut failed_items: Vec<(DiscussionStepWire, StepIdentity, StepRunOutcome)> = Vec::new();
        for (item, maybe_outcome) in batch.into_iter().zip(outcomes.into_iter().flatten()) {
            match maybe_outcome {
                StepRunOutcome::Completed(detail) => {
                    completed_items.push((item.step, item.seat.model_id, *detail));
                }
                other => {
                    failed_items.push((item.step, item.step_id, other));
                }
            }
        }

        let turn_now = current_millis();
        if !completed_items.is_empty() {
            let fence = record.run_fence();
            let commit_attempt_res = self
                .with_store(move |store| {
                    let commits: Vec<FencedTurnCommit<'_>> = completed_items
                        .iter()
                        .map(|(step, model_id, detail)| FencedTurnCommit {
                            attempt: &detail.attempt,
                            turn: NewTurnRecord {
                                role: DiscussionRole::from(step.role),
                                model: model_id,
                                text: &detail.reply,
                                reasoning_summary: detail.reasoning_summary.as_deref(),
                                job_id: &detail.run_id,
                                round_index: step.round,
                                step_label: Some(&step.short_label),
                                is_steering: step.is_steering,
                                events: &detail.events,
                                latency_ms: Some(detail.latency_ms),
                                created_at_ms: turn_now,
                            },
                        })
                        .collect();
                    Ok(store.commit_step_attempts(&fence, &commits, turn_now)?)
                })
                .await;
            if let Ok(AttemptMutationOutcome::Applied(updated)) = commit_attempt_res {
                *record = *updated;
            } else {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                return false;
            }
        }

        if failed_items.is_empty() {
            return self
                .finalize_fenced_after_commit(
                    session_id, record, harness, turn_now, control, channel,
                )
                .await;
        }

        self.finalize_failed_blind_batch(session_id, record, failed_items, control, channel)
            .await;
        false
    }

    async fn finalize_failed_blind_batch(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        failed_items: Vec<(DiscussionStepWire, StepIdentity, StepRunOutcome)>,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        if failed_items
            .iter()
            .any(|(_, _, outcome)| matches!(outcome, StepRunOutcome::FenceLost))
        {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return;
        }
        if failed_items
            .iter()
            .any(|(_, _, outcome)| matches!(outcome, StepRunOutcome::Cancelled))
        {
            self.finalize_aborted(
                session_id,
                record,
                "사용자가 토론을 중지했어요.",
                true,
                control,
                channel,
            )
            .await;
            return;
        }
        let mut failed_step_ids = Vec::with_capacity(failed_items.len());
        let mut quota_role: Option<DiscussionParticipantRole> = None;
        let mut quota_reason: Option<String> = None;
        let mut first_reason: Option<String> = None;
        for (step, step_id, outcome) in failed_items {
            failed_step_ids.push(step_id);
            let (is_quota, failure) = unwrap_failure_outcome(outcome);
            if let Some(detail) = failure {
                if is_quota && quota_role.is_none() {
                    quota_role = Some(step.role);
                    quota_reason = Some(detail.message.clone());
                }
                if first_reason.is_none() {
                    first_reason = Some(detail.message);
                }
            }
        }
        let primary_reason = quota_reason
            .or(first_reason)
            .unwrap_or_else(|| "병렬 발제 단계 실행에 실패했어요.".to_owned());
        self.mark_step_failed_and_finalize(
            session_id,
            record,
            &failed_step_ids,
            &primary_reason,
            quota_role,
            control,
            channel,
        )
        .await;
    }

    async fn mark_step_running_fenced(
        &self,
        record: &mut StoredDiscussionRecord,
        step_id: &StepIdentity,
        active_step: Option<&DiscussionActiveStepWire>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let fence = record.run_fence();
        let step_id_owned = step_id.clone();
        let active_clone = active_step.cloned();
        let now_ms = current_millis();
        match self
            .with_store(move |store| {
                Ok(store.mark_step_running(
                    &fence,
                    &step_id_owned,
                    active_clone.as_ref(),
                    now_ms,
                )?)
            })
            .await
        {
            Ok(AttemptMutationOutcome::Applied(updated)) => {
                *record = *updated;
                channel.publish_snapshot(
                    self.overlay_runtime_fields(
                        record.response.clone(),
                        Some(record.run_generation),
                    ),
                );
                true
            }
            _ => false,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_blind_parallel_half(
        &self,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        step: &DiscussionStepWire,
        step_id: &StepIdentity,
        runner_instance_id: &str,
        seat: &DiscussionSeatSpecWire,
        active_step: &DiscussionActiveStepWire,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> StepRunOutcome {
        self.execute_triad_step(
            runner_client,
            process_runner,
            harness,
            record,
            step,
            step_id,
            runner_instance_id,
            seat,
            active_step,
            &[],
            control,
            channel,
        )
        .await
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn execute_triad_step(
        &self,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        step: &DiscussionStepWire,
        step_id: &StepIdentity,
        runner_instance_id: &str,
        seat: &DiscussionSeatSpecWire,
        active_step: &DiscussionActiveStepWire,
        previous_turns: &[DiscussionTurnWire],
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> StepRunOutcome {
        let speaker_participant_id =
            participant_id_for_legacy_role(record.response.spec.as_ref(), step.role);
        let speaking_skills =
            scoped_skills_for_speaking_seat(record, speaker_participant_id, Some(step.role));
        let moderator_system_prompt = record
            .response
            .spec
            .as_ref()
            .and_then(|spec| spec.moderator_system_prompt.as_ref());
        let fallback_persona = speaker_participant_id.and_then(|pid| {
            record
                .response
                .spec
                .as_ref()?
                .participant(pid)?
                .persona_snapshot
                .as_ref()
        });
        let roundtable_debaters = record
            .response
            .models
            .is_roundtable()
            .then(|| record.response.models.active_debaters());
        let build_speaking_prompt =
            |assistant_briefs: &[AssistantScoutBrief], delegation_max_tasks: Option<usize>| {
                assemble_step_prompt_with_bundle(
                    &PromptBuildInput {
                        harness,
                        step,
                        goal: &record.response.goal,
                        workspace_name: record.response.workspace_name.as_deref(),
                        workspace_path: record.response.workspace_path.as_deref(),
                        participant_id: speaker_participant_id,
                        skill_instructions: &speaking_skills,
                        personas: &record.response.personas,
                        moderator_system_prompt,
                        fallback_persona,
                        previous_turns,
                        compactions: &record.response.compactions,
                        assistant_briefs,
                        enable_ui_mockups: record.response.enable_ui_mockups,
                        context_preset: record.response.context_preset,
                        delegation_max_tasks,
                        roundtable_debaters: roundtable_debaters.as_deref(),
                        round_counter: record.response.round_counter,
                        max_rounds: record.response.max_rounds,
                    },
                    record.frozen_prompt_bundle(),
                )
            };

        let verified_gate = if step.role != DiscussionParticipantRole::Moderator
            && seat.assistant_count > 0
            && let Some(assistant) = seat.assistant.as_ref()
        {
            if control.cancel.is_cancelled() {
                return StepRunOutcome::Cancelled;
            }
            let seat_scope = active_step
                .participant_id
                .as_deref()
                .or(speaker_participant_id)
                .and_then(|pid| record.response.spec.as_ref()?.participant(pid))
                .and_then(|p| p.reference_scope.as_ref());
            let spec_scope = record
                .response
                .spec
                .as_ref()
                .and_then(|s| s.reference_scope.as_ref());
            match verify_assistant_runner_capability(
                &self.data_root,
                true,
                assistant,
                record.response.workspace_path.as_deref(),
                seat_scope,
                spec_scope,
                record.response.enable_web_search,
            ) {
                Ok(verified_cap) => {
                    let owner_pid = active_step
                        .participant_id
                        .as_deref()
                        .or(speaker_participant_id);
                    let scout_skills =
                        scoped_skills_for_assistant_scout(record, owner_pid, assistant);
                    if should_open_triad_assistant_gate(
                        step,
                        seat,
                        verified_cap.prompt_workspace_path.as_deref(),
                        verified_cap.enable_web_search,
                        &scout_skills,
                        previous_turns,
                    ) {
                        Some((assistant, verified_cap, scout_skills))
                    } else {
                        None
                    }
                }
                Err(denial) => {
                    publish_assistant_synthetic_event(
                        record.response.session_id.as_str(),
                        record.response.revision,
                        active_step,
                        control,
                        channel,
                        format!(
                            "[조수 · {}] 제한 미충족으로 탐색 생략 ({})",
                            assistant.model_id, denial.reason_code
                        ),
                        Some(denial.message),
                        Some("skipped"),
                    );
                    None
                }
            }
        } else {
            None
        };

        let assistant_briefs = if let Some((assistant, verified_cap, scout_skills)) = verified_gate
        {
            let max_tasks =
                usize::from(seat.assistant_count.min(MAX_DISCUSSION_ASSISTANTS_PER_SEAT));
            let pass1_prompt = build_speaking_prompt(&[], Some(max_tasks));
            match self
                .execute_delegation_pass1(
                    runner_client,
                    process_runner,
                    harness,
                    record,
                    step,
                    step_id,
                    runner_instance_id,
                    seat,
                    active_step,
                    pass1_prompt,
                    max_tasks,
                    control,
                    channel,
                )
                .await
            {
                Pass1DelegationOutcome::CompletedDirect(outcome) => return outcome,
                Pass1DelegationOutcome::DispatchTasks(tasks) => {
                    match Self::run_delegated_backstage_assistants(
                        runner_client,
                        process_runner,
                        harness,
                        record,
                        step,
                        assistant,
                        &verified_cap,
                        &scout_skills,
                        &tasks,
                        active_step,
                        control,
                        channel,
                    )
                    .await
                    {
                        Ok(briefs) => briefs,
                        Err(BackstageScoutAbort::Cancelled) => return StepRunOutcome::Cancelled,
                    }
                }
                Pass1DelegationOutcome::FallThroughNoScouts => Vec::new(),
            }
        } else {
            Vec::new()
        };

        let prompt = build_speaking_prompt(&assistant_briefs, None);
        self.execute_step_with_retry(
            runner_client,
            process_runner,
            harness,
            record,
            step,
            step_id,
            runner_instance_id,
            seat,
            active_step,
            prompt,
            control,
            channel,
        )
        .await
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn execute_delegation_pass1(
        &self,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        step: &DiscussionStepWire,
        step_id: &StepIdentity,
        runner_instance_id: &str,
        seat: &DiscussionSeatSpecWire,
        active_step: &DiscussionActiveStepWire,
        pass1_prompt: String,
        max_tasks: usize,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> Pass1DelegationOutcome {
        let step_started = Instant::now();
        let session_id = record.response.session_id.as_str();
        let revision = record.response.revision;
        let fence = record.run_fence();
        let binary_override = resolve_binary_override(process_runner, seat.provider);
        let timeout_ms = u64::try_from(
            harness
                .timeouts
                .turn_timeout_for(&seat.effect, step.convergence_gate)
                .as_millis(),
        )
        .unwrap_or(1_800_000);
        let run_id = format!("disc-delegate-{}", Uuid::now_v7());
        let attempt_id = AttemptIdentity {
            step_id: step_id.clone(),
            run_id: run_id.clone(),
            runner_instance_id: runner_instance_id.to_owned(),
        };
        let fence_reg = fence.clone();
        let attempt_reg = attempt_id.clone();
        let active_reg = active_step.clone();
        let reg_now = current_millis();
        match self
            .with_store(move |store| {
                Ok(store.register_attempt(&fence_reg, &attempt_reg, Some(&active_reg), reg_now)?)
            })
            .await
        {
            Ok(AttemptMutationOutcome::Applied(_) | AttemptMutationOutcome::AlreadyRegistered) => {}
            _ => return Pass1DelegationOutcome::CompletedDirect(StepRunOutcome::FenceLost),
        }

        // Fast zero-tool isolated mode: workspace_path=None and enable_web_search=false.
        let cli_request = CliRunRequest {
            run_id: run_id.clone(),
            provider: seat.provider,
            binary_override,
            model_id: seat.model_id.clone(),
            effect: seat.effect.clone(),
            workspace_path: None,
            approval_mode: RunnerApprovalMode::ReadOnly,
            enable_web_search: false,
            prompt: pass1_prompt,
            image_paths: record.response.image_paths.clone(),
            timeout_ms: Some(timeout_ms),
            env_context: RunnerEnvContext::default(),
        };
        let step_live = Arc::new(Mutex::new(Vec::new()));
        control.register_run_id(run_id.clone());
        let outcome = self
            .execute_streaming_turn(
                runner_client,
                &cli_request,
                session_id,
                revision,
                active_step,
                control,
                &step_live,
                channel,
            )
            .await;
        control.unregister_run_id(&run_id);
        let latency_ms = elapsed_millis_u64(step_started);
        let receipt_hint = classify_outcome_receipt(&outcome);

        match evaluate_turn_outcome(
            outcome,
            step.role,
            &seat.model_id,
            &step_live,
            latency_ms,
            attempt_id.clone(),
        ) {
            TurnAttemptDecision::Finish(StepRunOutcome::Completed(mut completed)) => {
                match parse_delegation_reply(&completed.reply, max_tasks) {
                    DelegationDecision::DirectFinalTurn(clean_body) => {
                        completed.reply = clean_body;
                        Pass1DelegationOutcome::CompletedDirect(StepRunOutcome::Completed(
                            completed,
                        ))
                    }
                    DelegationDecision::RequestScouts(tasks) => {
                        let _ = self
                            .persist_draft_and_receipt(
                                &fence,
                                &attempt_id,
                                None,
                                AttemptReceiptResolution::Direct(AttemptReceipt::Reaped),
                                runner_client,
                            )
                            .await;
                        Pass1DelegationOutcome::DispatchTasks(tasks)
                    }
                    DelegationDecision::FallbackToPass2 => {
                        let _ = self
                            .persist_draft_and_receipt(
                                &fence,
                                &attempt_id,
                                None,
                                AttemptReceiptResolution::Direct(AttemptReceipt::Reaped),
                                runner_client,
                            )
                            .await;
                        Pass1DelegationOutcome::FallThroughNoScouts
                    }
                }
            }
            TurnAttemptDecision::Finish(StepRunOutcome::Cancelled) => {
                let (live_reply, _) = extract_live_progress(&step_live);
                self.persist_draft_and_receipt(
                    &fence,
                    &attempt_id,
                    live_reply.as_deref(),
                    receipt_hint,
                    runner_client,
                )
                .await;
                Pass1DelegationOutcome::CompletedDirect(StepRunOutcome::Cancelled)
            }
            TurnAttemptDecision::Finish(StepRunOutcome::FenceLost) => {
                Pass1DelegationOutcome::CompletedDirect(StepRunOutcome::FenceLost)
            }
            TurnAttemptDecision::Finish(
                StepRunOutcome::QuotaExhausted(detail) | StepRunOutcome::Failed(detail),
            )
            | TurnAttemptDecision::RetryTransient(detail) => {
                let receipt = self
                    .persist_draft_and_receipt(
                        &fence,
                        &attempt_id,
                        detail.partial_reply.as_deref(),
                        receipt_hint,
                        runner_client,
                    )
                    .await;
                if receipt == AttemptReceipt::Unknown {
                    return Pass1DelegationOutcome::CompletedDirect(StepRunOutcome::Failed(detail));
                }
                warn!(
                    session_id = %session_id,
                    model = %seat.model_id,
                    "delegation pass 1 failed; falling through once to pass 2 without scouts"
                );
                Pass1DelegationOutcome::FallThroughNoScouts
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_delegated_backstage_assistants(
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        step: &DiscussionStepWire,
        assistant: &DiscussionSeatAssistantSpecWire,
        verified_cap: &VerifiedAssistantCapability,
        scout_skills: &[DiscussionSkillInstructionWire],
        tasks: &[AssistantDelegationTask],
        active_step: &DiscussionActiveStepWire,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> Result<Vec<AssistantScoutBrief>, BackstageScoutAbort> {
        if tasks.is_empty() {
            return Ok(Vec::new());
        }
        if control.cancel.is_cancelled() {
            return Err(BackstageScoutAbort::Cancelled);
        }
        let capped_count = tasks
            .len()
            .min(usize::from(MAX_DISCUSSION_ASSISTANTS_PER_SEAT));
        let total = u8::try_from(capped_count).unwrap_or(MAX_DISCUSSION_ASSISTANTS_PER_SEAT);
        let scout_timeout_ms = compute_scout_timeout_ms(harness, &assistant.effect);
        let binary_override = resolve_binary_override(process_runner, assistant.provider);
        let binary_override_ref = binary_override.as_deref();

        let run_slot = |slot_idx: usize| async move {
            let task = tasks.get(slot_idx)?;
            let assistant_index = u8::try_from(slot_idx + 1).ok()?;
            if assistant_index > total {
                return None;
            }
            Some(
                Box::pin(Self::run_single_assistant_scout(
                    runner_client,
                    harness,
                    record,
                    step,
                    assistant,
                    verified_cap,
                    scout_skills,
                    task,
                    binary_override_ref,
                    scout_timeout_ms,
                    assistant_index,
                    total,
                    active_step,
                    control,
                    channel,
                ))
                .await,
            )
        };

        let (o1, o2, o3) = tokio::join!(run_slot(0), run_slot(1), run_slot(2));
        let mut briefs = Vec::with_capacity(capped_count);
        for outcome in [o1, o2, o3].into_iter().flatten() {
            match outcome {
                SingleScoutOutcome::Cancelled => return Err(BackstageScoutAbort::Cancelled),
                SingleScoutOutcome::Ready(brief) => briefs.push(brief),
                SingleScoutOutcome::Degraded => {}
            }
        }
        if control.cancel.is_cancelled() {
            return Err(BackstageScoutAbort::Cancelled);
        }
        Ok(briefs)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_single_assistant_scout(
        runner_client: &RunnerHttpClient,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        step: &DiscussionStepWire,
        assistant: &DiscussionSeatAssistantSpecWire,
        verified_cap: &VerifiedAssistantCapability,
        scout_skills: &[DiscussionSkillInstructionWire],
        delegated_task: &AssistantDelegationTask,
        binary_override: Option<&str>,
        scout_timeout_ms: u64,
        assistant_index: u8,
        assistant_total: u8,
        active_step: &DiscussionActiveStepWire,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> SingleScoutOutcome {
        let session_id = record.response.session_id.as_str();
        let revision = record.response.revision;
        let focus_slice = delegated_task.task.as_str();
        let prefix = format!("[조수 #{assistant_index} · {}] ", assistant.model_id);
        let prompt = build_assistant_scout_prompt_with_bundle(
            &AssistantScoutPromptInput {
                harness,
                owner_role: step.role,
                assistant_index,
                assistant_total,
                focus_slice,
                hint: delegated_task.hint.as_deref(),
                goal: &record.response.goal,
                workspace_name: record.response.workspace_name.as_deref(),
                workspace_path: verified_cap.prompt_workspace_path.as_deref(),
                skill_instructions: scout_skills,
                context_preset: record.response.context_preset,
                round_counter: record.response.round_counter,
                max_rounds: record.response.max_rounds,
            },
            record.frozen_prompt_bundle(),
        );
        let run_id = format!("disc-assist-{assistant_index}-{}", Uuid::now_v7());
        let cli_request = CliRunRequest {
            run_id: run_id.clone(),
            provider: assistant.provider,
            binary_override: binary_override.map(str::to_owned),
            model_id: assistant.model_id.clone(),
            effect: assistant.effect.clone(),
            workspace_path: verified_cap.confined_cwd.clone(),
            approval_mode: RunnerApprovalMode::ReadOnly,
            enable_web_search: verified_cap.enable_web_search,
            prompt,
            image_paths: record.response.image_paths.clone(),
            timeout_ms: Some(scout_timeout_ms),
            env_context: RunnerEnvContext::default(),
        };

        publish_assistant_synthetic_event(
            session_id,
            revision,
            active_step,
            control,
            channel,
            format!("{prefix}백스테이지 탐색 시작"),
            Some(focus_slice.to_owned()),
            Some("started"),
        );
        control.register_run_id(run_id.clone());

        let (event_tx, mut event_rx) = mpsc::channel::<RunnerStreamEvent>(64);
        let run_fut = runner_client.stream_run(&cli_request, event_tx);
        tokio::pin!(run_fut);

        let stream_result = loop {
            tokio::select! {
                () = control.cancel.cancelled() => {
                    let _ = tokio::time::timeout(
                        RUNNER_CANCEL_TIMEOUT,
                        runner_client.cancel_run(&run_id),
                    )
                    .await;
                    control.unregister_run_id(&run_id);
                    return SingleScoutOutcome::Cancelled;
                }
                maybe_ev = event_rx.recv() => {
                    if let Some(ev) = maybe_ev {
                        handle_assistant_stream_event(
                            ev,
                            &prefix,
                            session_id,
                            revision,
                            active_step,
                            control,
                            channel,
                        );
                    }
                }
                res = &mut run_fut => {
                    while let Ok(ev) = event_rx.try_recv() {
                        handle_assistant_stream_event(
                            ev,
                            &prefix,
                            session_id,
                            revision,
                            active_step,
                            control,
                            channel,
                        );
                    }
                    break res;
                }
            }
        };
        control.unregister_run_id(&run_id);

        if control.cancel.is_cancelled() {
            return SingleScoutOutcome::Cancelled;
        }
        if let Ok(resp) = stream_result
            && resp.execution_status == CliRunExecutionStatus::Completed
            && let Some(report) = resp
                .reply
                .as_deref()
                .map(str::trim)
                .filter(|text| !text.is_empty())
        {
            let allowed_skill_ids: Vec<&str> = scout_skills.iter().map(|s| s.id.as_str()).collect();
            let sanitized_report = sanitize_assistant_fact_report(
                report,
                verified_cap.prompt_workspace_path.is_some(),
                verified_cap.enable_web_search,
                &allowed_skill_ids,
            );
            publish_assistant_synthetic_event(
                session_id,
                revision,
                active_step,
                control,
                channel,
                format!("{prefix}브리프 전달 완료"),
                Some(focus_slice.to_owned()),
                Some("completed"),
            );
            return SingleScoutOutcome::Ready(AssistantScoutBrief {
                index: assistant_index,
                model: assistant.model_id.clone(),
                focus_slice: focus_slice.to_owned(),
                report: sanitized_report,
            });
        }
        warn!(
            session_id = %session_id,
            assistant_index,
            model = %assistant.model_id,
            "backstage discussion assistant degraded; proceeding with debater alone"
        );
        publish_assistant_synthetic_event(
            session_id,
            revision,
            active_step,
            control,
            channel,
            format!("{prefix}탐색 생략 (본체 단독 진행)"),
            Some(focus_slice.to_owned()),
            Some("degraded"),
        );
        SingleScoutOutcome::Degraded
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_step_with_retry(
        &self,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        step: &DiscussionStepWire,
        step_id: &StepIdentity,
        runner_instance_id: &str,
        seat: &super::wire::DiscussionSeatSpecWire,
        active_step: &DiscussionActiveStepWire,
        prompt: String,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> StepRunOutcome {
        self.execute_step_with_retry_budgeted(
            runner_client,
            process_runner,
            harness,
            record,
            step,
            step_id,
            runner_instance_id,
            seat,
            active_step,
            prompt,
            None,
            control,
            channel,
        )
        .await
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn execute_step_with_retry_budgeted(
        &self,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        step: &DiscussionStepWire,
        step_id: &StepIdentity,
        runner_instance_id: &str,
        seat: &super::wire::DiscussionSeatSpecWire,
        active_step: &DiscussionActiveStepWire,
        prompt: String,
        multiparty_retry_floor: Option<u32>,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> StepRunOutcome {
        let step_started = Instant::now();
        let session_id = record.response.session_id.as_str();
        let revision = record.response.revision;
        let fence = record.run_fence();
        let binary_override = resolve_binary_override(process_runner, seat.provider);
        let timeout_ms = u64::try_from(
            harness
                .timeouts
                .turn_timeout_for(&seat.effect, step.convergence_gate)
                .as_millis(),
        )
        .unwrap_or(1_800_000);
        let policy = ConnectionBackoffPolicy::default();

        let (effective_cwd, _) =
            resolve_execution_cwd(&self.data_root, record.response.workspace_path.as_deref());
        for attempt_idx in 0_u32..=1_u32 {
            let run_id = format!("disc-turn-{}", Uuid::now_v7());
            let attempt_id = AttemptIdentity {
                step_id: step_id.clone(),
                run_id: run_id.clone(),
                runner_instance_id: runner_instance_id.to_owned(),
            };
            let fence_reg = fence.clone();
            let attempt_reg = attempt_id.clone();
            let active_reg = active_step.clone();
            let reg_now = current_millis();
            match self
                .with_store(move |store| {
                    Ok(store.register_attempt(
                        &fence_reg,
                        &attempt_reg,
                        Some(&active_reg),
                        reg_now,
                    )?)
                })
                .await
            {
                Ok(
                    AttemptMutationOutcome::Applied(_) | AttemptMutationOutcome::AlreadyRegistered,
                ) => {}
                _ => return StepRunOutcome::FenceLost,
            }

            let cli_request = CliRunRequest {
                run_id: run_id.clone(),
                provider: seat.provider,
                binary_override: binary_override.clone(),
                model_id: seat.model_id.clone(),
                effect: seat.effect.clone(),
                workspace_path: effective_cwd.clone(),
                approval_mode: RunnerApprovalMode::ReadOnly,
                enable_web_search: record.response.enable_web_search,
                prompt: prompt.clone(),
                image_paths: record.response.image_paths.clone(),
                timeout_ms: Some(timeout_ms),
                env_context: RunnerEnvContext::default(),
            };
            let step_live = Arc::new(Mutex::new(Vec::new()));

            control.register_run_id(run_id.clone());
            #[cfg(any(test, feature = "test-support"))]
            self.panic_at_test_fault("panic:main_turn");
            let outcome = self
                .execute_streaming_turn(
                    runner_client,
                    &cli_request,
                    session_id,
                    revision,
                    active_step,
                    control,
                    &step_live,
                    channel,
                )
                .await;
            control.unregister_run_id(&run_id);
            let latency_ms = elapsed_millis_u64(step_started);
            let receipt_hint = classify_outcome_receipt(&outcome);

            match evaluate_turn_outcome(
                outcome,
                step.role,
                &seat.model_id,
                &step_live,
                latency_ms,
                attempt_id.clone(),
            ) {
                TurnAttemptDecision::Finish(StepRunOutcome::Completed(completed)) => {
                    return StepRunOutcome::Completed(completed);
                }
                TurnAttemptDecision::Finish(StepRunOutcome::Cancelled) => {
                    let (live_reply, _) = extract_live_progress(&step_live);
                    self.persist_draft_and_receipt(
                        &fence,
                        &attempt_id,
                        live_reply.as_deref(),
                        receipt_hint,
                        runner_client,
                    )
                    .await;
                    return StepRunOutcome::Cancelled;
                }
                TurnAttemptDecision::Finish(StepRunOutcome::QuotaExhausted(detail)) => {
                    self.persist_draft_and_receipt(
                        &fence,
                        &attempt_id,
                        detail.partial_reply.as_deref(),
                        receipt_hint,
                        runner_client,
                    )
                    .await;
                    return StepRunOutcome::QuotaExhausted(detail);
                }
                TurnAttemptDecision::Finish(StepRunOutcome::Failed(detail)) => {
                    self.persist_draft_and_receipt(
                        &fence,
                        &attempt_id,
                        detail.partial_reply.as_deref(),
                        receipt_hint,
                        runner_client,
                    )
                    .await;
                    return StepRunOutcome::Failed(detail);
                }
                TurnAttemptDecision::Finish(StepRunOutcome::FenceLost) => {
                    return StepRunOutcome::FenceLost;
                }
                TurnAttemptDecision::RetryTransient(fallback) => {
                    let receipt = self
                        .persist_draft_and_receipt(
                            &fence,
                            &attempt_id,
                            fallback.partial_reply.as_deref(),
                            receipt_hint,
                            runner_client,
                        )
                        .await;
                    if attempt_idx == 0 && receipt != AttemptReceipt::Unknown {
                        if let Some(floor) = multiparty_retry_floor {
                            let fence_retry = fence.clone();
                            let now_ms = current_millis();
                            let retry_budget = self
                                .with_store(move |store| {
                                    Ok(store.try_consume_optional_call_fenced(
                                        &fence_retry,
                                        floor,
                                        true,
                                        false,
                                        now_ms,
                                    )?)
                                })
                                .await;
                            if !matches!(retry_budget, Ok(Some(_))) {
                                return StepRunOutcome::Failed(fallback);
                            }
                        }
                        if !self
                            .sleep_backoff_with_live_event(
                                &policy,
                                session_id,
                                revision,
                                active_step,
                                control,
                                channel,
                            )
                            .await
                        {
                            return StepRunOutcome::Cancelled;
                        }
                        continue;
                    }
                    return StepRunOutcome::Failed(fallback);
                }
            }
        }

        StepRunOutcome::Failed(Box::new(TurnFailureDetail {
            message: "CLI 실행 재시도가 실패했어요.".to_owned(),
            partial_reply: None,
            partial_reasoning: None,
            run_id: format!("disc-turn-{}", Uuid::now_v7()),
            events: Vec::new(),
            latency_ms: elapsed_millis_u64(step_started),
        }))
    }

    async fn persist_draft_and_receipt(
        &self,
        fence: &RunFence,
        attempt: &AttemptIdentity,
        partial_reply: Option<&str>,
        receipt_hint: AttemptReceiptResolution,
        runner_client: &RunnerHttpClient,
    ) -> AttemptReceipt {
        if let Some(draft) = partial_reply.map(str::trim).filter(|text| !text.is_empty()) {
            let fence_draft = fence.clone();
            let attempt_draft = attempt.clone();
            let draft_owned = draft.to_owned();
            let now_ms = current_millis();
            let _ = self
                .with_store(move |store| {
                    Ok(store.persist_attempt_draft(
                        &fence_draft,
                        &attempt_draft,
                        &draft_owned,
                        now_ms,
                    )?)
                })
                .await;
        }
        let receipt = match receipt_hint {
            AttemptReceiptResolution::Direct(known) => known,
            AttemptReceiptResolution::CancelThenResolve => {
                match tokio::time::timeout(
                    RUNNER_CANCEL_TIMEOUT,
                    runner_client.cancel_run(&attempt.run_id),
                )
                .await
                {
                    Ok(Ok(_)) => AttemptReceipt::Reaped,
                    _ => AttemptReceipt::Unknown,
                }
            }
        };
        let fence_receipt = fence.clone();
        let attempt_receipt = attempt.clone();
        let now_ms = current_millis();
        let _ = self
            .with_store(move |store| {
                Ok(store.record_attempt_receipt(
                    &fence_receipt,
                    &attempt_receipt,
                    receipt,
                    now_ms,
                )?)
            })
            .await;
        receipt
    }

    async fn sleep_backoff_with_live_event(
        &self,
        policy: &ConnectionBackoffPolicy,
        session_id: &str,
        revision: u64,
        active_step: &DiscussionActiveStepWire,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let backoff_secs = compute_next_backoff_random(policy, 1, policy.initial_backoff_secs);
        let live_ev = DiscussionLiveEventWire {
            sequence: control.next_synthetic_sequence(),
            event_type: "discussion.backoff_retry".to_owned(),
            item_type: None,
            status: Some("retrying".to_owned()),
            action_kind: RunnerActionKind::Lifecycle,
            action_label: "일시적 오류 백오프 재시도 중".to_owned(),
            detail: Some(format!("{backoff_secs:.2}s 대기 후 1회 재시도")),
            reasoning_summary: None,
            text_preview: None,
        };
        if let Ok(mut guard) = control.live_events.lock() {
            if guard.len() >= MAX_LIVE_EVENTS_PER_STEP {
                guard.remove(0);
            }
            guard.push(live_ev.clone());
        }
        channel.publish_live_event(DiscussionStreamLiveEventWire {
            session_id: session_id.to_owned(),
            revision,
            step_index: active_step.step_index,
            role: active_step.role,
            participant_id: active_step.participant_id.clone(),
            event: live_ev,
        });

        tokio::select! {
            () = control.cancel.cancelled() => false,
            () = tokio::time::sleep(Duration::from_secs_f64(backoff_secs)) => true,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_streaming_turn(
        &self,
        runner_client: &RunnerHttpClient,
        cli_request: &CliRunRequest,
        session_id: &str,
        revision: u64,
        active_step: &DiscussionActiveStepWire,
        control: &Arc<ActiveSessionControl>,
        step_live: &Arc<Mutex<Vec<DiscussionLiveEventWire>>>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> TurnExecutionOutcome {
        let (event_tx, mut event_rx) = mpsc::channel::<RunnerStreamEvent>(64);
        let run_fut = runner_client.stream_run(cli_request, event_tx);
        tokio::pin!(run_fut);

        loop {
            tokio::select! {
                () = control.cancel.cancelled() => {
                    let cancel_ok = tokio::time::timeout(
                        RUNNER_CANCEL_TIMEOUT,
                        runner_client.cancel_run(&cli_request.run_id),
                    )
                    .await
                    .is_ok_and(|res| res.is_ok());
                    return TurnExecutionOutcome::Cancelled { reaped: cancel_ok };
                }
                maybe_ev = event_rx.recv() => {
                    if let Some(ev) = maybe_ev {
                        handle_runner_stream_event(
                            ev,
                            session_id,
                            revision,
                            active_step,
                            control,
                            step_live,
                            channel,
                        );
                    }
                }
                res = &mut run_fut => {
                    while let Ok(ev) = event_rx.try_recv() {
                        handle_runner_stream_event(
                            ev,
                            session_id,
                            revision,
                            active_step,
                            control,
                            step_live,
                            channel,
                        );
                    }
                    return map_stream_result(res, &cli_request.run_id, step_live);
                }
            }
        }
    }

    async fn finalize_aborted(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        reason: &str,
        stopped_by_user: bool,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        let has_ai_turns = record
            .response
            .turns
            .iter()
            .any(|turn| turn.role != DiscussionRole::Human);
        let status = if has_ai_turns {
            DiscussionStatus::Partial
        } else {
            DiscussionStatus::Unavailable
        };
        let message = if status == DiscussionStatus::Unavailable {
            Some(reason)
        } else {
            None
        };
        self.persist_terminal(
            session_id,
            record,
            status,
            message,
            None,
            stopped_by_user,
            control,
            channel,
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn mark_step_failed_and_finalize(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        failed_step_ids: &[StepIdentity],
        reason: &str,
        quota_exhausted_role: Option<DiscussionParticipantRole>,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        for failed_step_id in failed_step_ids {
            let fence = record.run_fence();
            let step_id_owned = failed_step_id.clone();
            let now_ms = current_millis();
            if let Ok(AttemptMutationOutcome::Applied(updated)) = self
                .with_store(move |store| {
                    Ok(store.mark_step_failed(&fence, &step_id_owned, now_ms)?)
                })
                .await
            {
                *record = *updated;
            }
        }
        self.finalize_failed(
            session_id,
            record,
            reason,
            quota_exhausted_role,
            control,
            channel,
        )
        .await;
    }

    async fn finalize_failed(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        reason: &str,
        quota_exhausted_role: Option<DiscussionParticipantRole>,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        let has_ai_turns = record
            .response
            .turns
            .iter()
            .any(|turn| turn.role != DiscussionRole::Human);
        let status = if has_ai_turns {
            DiscussionStatus::Partial
        } else {
            DiscussionStatus::Unavailable
        };
        self.persist_terminal(
            session_id,
            record,
            status,
            Some(reason),
            quota_exhausted_role,
            false,
            control,
            channel,
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_terminal(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        status: DiscussionStatus,
        unavailable_message: Option<&str>,
        quota_exhausted_role: Option<DiscussionParticipantRole>,
        stopped_by_user: bool,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        if let Ok(mut guard) = control.live_events.lock() {
            guard.clear();
        }
        let initial_fence = record.run_fence();
        let mut settled = false;
        for _ in 0..3 {
            let fence = initial_fence.clone();
            let owned_msg = unavailable_message.map(str::to_owned);
            #[cfg(any(test, feature = "test-support"))]
            let injected_failure = self.test_fault_active("fail:finish_fenced_run");
            #[cfg(not(any(test, feature = "test-support")))]
            let injected_failure = false;
            let result = if injected_failure {
                Err(DiscussionError::Unavailable)
            } else {
                self.with_store(move |store| {
                    Ok(store.finish_fenced_run(
                        &fence,
                        status,
                        owned_msg.as_deref(),
                        quota_exhausted_role,
                        stopped_by_user,
                        current_millis(),
                    )?)
                })
                .await
            };
            match result {
                Ok(Some(updated)) => {
                    *record = updated;
                    settled = true;
                    break;
                }
                Ok(None) => {
                    settled = true;
                    break;
                }
                Err(_) => {}
            }
        }
        if !settled {
            self.mark_orphaned(&initial_fence);
        }
        let sid = session_id.to_owned();
        if let Ok(Some(current)) = self
            .with_store(move |store| Ok(store.get_session(&sid)?))
            .await
        {
            *record = current;
        }
        let final_snapshot =
            self.overlay_runtime_fields(record.response.clone(), Some(record.run_generation));
        self.publish_terminal_if_owned(&initial_fence, channel, final_snapshot);
        if settled {
            self.cleanup_active(session_id, &initial_fence);
        }
    }

    fn cleanup_active(&self, session_id: &str, fence: &RunFence) {
        if let Ok(mut coord) = self.coordinator.lock() {
            if matches!(coord.active.get(session_id), Some(SessionSlot::Running { fence: current, .. }) if current == fence)
            {
                coord.active.remove(session_id);
            }
            if !coord.active.contains_key(session_id)
                && let Some(ch) = coord.channels.get(session_id)
                && ch.sender.receiver_count() == 0
            {
                coord.channels.remove(session_id);
            }
            sweep_idle_channels(&mut coord);
        }
    }

    fn overlay_runtime_fields(
        &self,
        mut response: DiscussionSessionResponse,
        generation: Option<u64>,
    ) -> DiscussionSessionResponse {
        if response.status != DiscussionStatus::Running {
            return response;
        }
        let Ok(coord) = self.coordinator.lock() else {
            return response;
        };
        match coord.active.get(&response.session_id) {
            Some(SessionSlot::Orphaned { fence }) if generation == Some(fence.generation) => {
                response.status = interrupted_status(&response);
                response.active_step = None;
                response.active_steps.clear();
            }
            Some(SessionSlot::Running { fence, control })
                if generation == Some(fence.generation) =>
            {
                if let Ok(live) = control.live_events.lock() {
                    response.live_events = live
                        .iter()
                        .cloned()
                        .map(|mut ev| {
                            super::handoff::sanitize_live_event_preview(&mut ev);
                            ev
                        })
                        .collect();
                }
            }
            _ => {}
        }
        response
    }

    fn broadcast_snapshot(&self, snapshot: &DiscussionSessionResponse) {
        if let Ok(coord) = self.coordinator.lock()
            && let Some(channel) = coord.channels.get(&snapshot.session_id)
        {
            channel.publish_snapshot(snapshot.clone());
        }
    }

    fn broadcast_done(&self, snapshot: &DiscussionSessionResponse) {
        if let Ok(coord) = self.coordinator.lock()
            && let Some(channel) = coord.channels.get(&snapshot.session_id)
        {
            channel.publish_done(DiscussionStreamDoneWire {
                session_id: snapshot.session_id.clone(),
                revision: snapshot.revision,
                status: snapshot.status,
            });
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn channel_count(&self) -> usize {
        self.coordinator
            .lock()
            .map_or(0, |coord| coord.channels.len())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn arm_test_fault(&self, point: &str) {
        if let Ok(mut faults) = self.test_faults.lock() {
            faults.insert(point.to_owned());
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn disarm_test_fault(&self, point: &str) {
        if let Ok(mut faults) = self.test_faults.lock() {
            faults.remove(point);
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn test_fault_active(&self, point: &str) -> bool {
        self.test_faults
            .lock()
            .is_ok_and(|faults| faults.contains(point))
    }

    #[cfg(any(test, feature = "test-support"))]
    fn panic_at_test_fault(&self, point: &str) {
        let armed = self
            .test_faults
            .lock()
            .is_ok_and(|mut faults| faults.remove(point));
        assert!(!armed, "injected discussion fault: {point}");
    }

    /// Holds a detached activation task while `hold:activation` is armed. The
    /// `holding:activation` marker tells a test that the task (not the request) owns the slot.
    #[cfg(any(test, feature = "test-support"))]
    async fn hold_activation_for_test(&self) {
        if !self.test_fault_active("hold:activation") {
            return;
        }
        self.arm_test_fault("holding:activation");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.test_fault_active("hold:activation") && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.disarm_test_fault("holding:activation");
    }

    /// Holds `delete_session` right after `stop_active_session_only` while `hold:delete_after_stop`
    /// is armed so tests can deterministically race a concurrent `resume_session` against cleanup.
    #[cfg(any(test, feature = "test-support"))]
    async fn hold_delete_after_stop_for_test(&self) {
        if !self.test_fault_active("hold:delete_after_stop") {
            return;
        }
        self.arm_test_fault("holding:delete_after_stop");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.test_fault_active("hold:delete_after_stop")
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.disarm_test_fault("holding:delete_after_stop");
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn slot_kind_for_test(&self, session_id: &str) -> Option<&'static str> {
        self.coordinator
            .lock()
            .ok()?
            .active
            .get(session_id)
            .map(|slot| match slot {
                SessionSlot::Activating { .. } => "activating",
                SessionSlot::Running { .. } => "running",
                SessionSlot::Orphaned { .. } => "orphaned",
            })
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn slot_count_for_test(&self) -> usize {
        self.coordinator
            .lock()
            .map_or(0, |coord| coord.active.len())
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn hold_all_run_permits_for_test(&self) -> Vec<OwnedSemaphorePermit> {
        let mut held = Vec::new();
        while let Ok(permit) = Arc::clone(&self.slots).try_acquire_owned() {
            held.push(permit);
        }
        held
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn broadcast_snapshot_for_test(&self, snapshot: &DiscussionSessionResponse) {
        self.broadcast_snapshot(snapshot);
    }

    /// Return the PostgreSQL backend PID currently owned by the discussion store worker.
    ///
    /// # Errors
    /// Returns [`DiscussionError`] when the store cannot be opened or queried.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn store_backend_pid(&self) -> Result<i32, DiscussionError> {
        self.with_store(|store| Ok(store.backend_pid()?)).await
    }

    async fn with_store<T, F>(&self, operation: F) -> Result<T, DiscussionError>
    where
        T: Send + 'static,
        F: FnOnce(&mut DiscussionStore) -> Result<T, DiscussionError> + Send + 'static,
    {
        let data_root = self.data_root.clone();
        let database_url = self.database_url.clone();
        let store_cell = Arc::clone(&self.store);
        let now_ms = current_millis();
        tokio::task::spawn_blocking(move || {
            let mut guard = store_cell
                .lock()
                .map_err(|_| DiscussionError::Unavailable)?;
            if guard.is_none() {
                let opened = match database_url.as_deref() {
                    Some(url) => DiscussionStore::open_with_database_url(&data_root, url, now_ms)?,
                    None => DiscussionStore::open(&data_root, now_ms)?,
                };
                *guard = Some(opened);
            }
            let Some(store) = guard.as_mut() else {
                return Err(DiscussionError::Unavailable);
            };
            operation(store)
        })
        .await
        .map_err(|_| DiscussionError::Unavailable)?
    }
}

fn reconcile_summary_status(
    store: &DiscussionStore,
    orphans: &HashMap<String, RunFence>,
    session_id: &str,
    status: &mut DiscussionStatus,
) -> Result<(), DiscussionError> {
    if let Some(fence) = orphans.get(session_id)
        && let Some(record) = store.get_session(session_id)?
        && record.run_generation == fence.generation
        && record.response.status == DiscussionStatus::Running
    {
        *status = interrupted_status(&record.response);
    }
    Ok(())
}

fn interrupted_status(response: &DiscussionSessionResponse) -> DiscussionStatus {
    if !response.live_events.is_empty()
        || response
            .turns
            .iter()
            .any(|turn| turn.role != DiscussionRole::Human)
    {
        DiscussionStatus::Partial
    } else {
        DiscussionStatus::Unavailable
    }
}

fn sweep_idle_channels(coord: &mut CoordinatorState) {
    let active = &coord.active;
    coord
        .channels
        .retain(|sid, ch| active.contains_key(sid) || ch.sender.receiver_count() > 0);
}

fn build_in_flight_moderator_compaction_item(
    session: &DiscussionSessionResponse,
    reply: &str,
    round_index: u32,
    up_to_turn_seq: u32,
) -> DiscussionCompactionItemWire {
    let (headline, summary_markdown) = parse_compaction_reply(reply, round_index);
    let provisional = DiscussionCompactionItemWire {
        compaction_id: format!("compact-mod-r{round_index}-t{up_to_turn_seq}"),
        round_index,
        up_to_turn_seq,
        source: DiscussionCompactionSource::Moderator,
        headline,
        summary_markdown,
        prompt_chars: 0,
        prompt_bytes: 0,
        budget_chars: 0,
        budget_bytes: 0,
        anchored_turn_seqs: Vec::new(),
        omitted_turn_seqs: Vec::new(),
        created_at_ms: current_millis().max(0),
    };
    let mut preview = session.compactions.clone();
    preview.push(provisional.clone());
    let metrics = inspect_prompt_compaction_metrics_with_compactions_for_preset(
        &session.goal,
        &session.turns,
        &preview,
        session.context_preset,
    );
    DiscussionCompactionItemWire {
        prompt_chars: metrics.prompt_chars,
        prompt_bytes: metrics.prompt_bytes,
        budget_chars: metrics.budget_chars,
        budget_bytes: metrics.budget_bytes,
        anchored_turn_seqs: metrics.anchored_turn_seqs,
        omitted_turn_seqs: metrics.omitted_turn_seqs,
        ..provisional
    }
}

const AUTO_MOD_CHECKPOINT_MIN_TURNS_SINCE_LAST: usize = 6;

#[must_use]
pub(crate) fn should_trigger_auto_moderator_checkpoint(
    session: &DiscussionSessionResponse,
) -> bool {
    let last_mod_seq = session
        .compactions
        .iter()
        .filter(|c| c.source == DiscussionCompactionSource::Moderator)
        .map(|c| c.up_to_turn_seq)
        .max()
        .unwrap_or(0);
    let new_turns_since_mod = session
        .turns
        .iter()
        .filter(|t| t.turn_seq > last_mod_seq)
        .count();
    if new_turns_since_mod < AUTO_MOD_CHECKPOINT_MIN_TURNS_SINCE_LAST {
        return false;
    }
    let has_agy_participant = session.spec.as_ref().is_some_and(|spec| {
        spec.participants.iter().any(|p| {
            p.provider
                == heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Agy
        })
    });
    let base_budget_bytes = session.context_preset.max_prompt_bytes();
    let budget_bytes = if has_agy_participant {
        base_budget_bytes.min(super::prompt::AGY_CLI_MAX_SAFE_PROMPT_BYTES)
    } else {
        base_budget_bytes
    };
    let metrics = inspect_prompt_compaction_metrics_with_compactions_for_preset(
        &session.goal,
        &session.turns,
        &session.compactions,
        session.context_preset,
    );
    metrics.prompt_bytes.saturating_mul(4) >= budget_bytes.saturating_mul(3)
        || !metrics.omitted_turn_seqs.is_empty()
}

fn blind_parallel_batch_indices(
    steps: &[DiscussionStepWire],
    cursor: usize,
) -> Option<(Vec<usize>, usize)> {
    let first = steps.get(cursor)?;
    if first.round != 1 || !first.blind_parallel {
        return None;
    }
    let mut end = cursor;
    let mut pending = Vec::with_capacity(5);
    let mut seen_roles = std::collections::HashSet::with_capacity(5);
    while let Some(step) = steps.get(end) {
        if step.round != 1 || !step.blind_parallel {
            break;
        }
        if step.status == DiscussionStepStatus::Pending
            && pending.len() < 5
            && seen_roles.insert(step.role)
        {
            pending.push(end);
        }
        end += 1;
    }
    (pending.len() >= 2).then_some((pending, end))
}

fn is_fork_moderator_conclusion(
    copied_turns: &[DiscussionTurnWire],
    copied_steps: &[DiscussionStepWire],
    copied_turn_attributions: &[DiscussionTurnAttributionWire],
    harness: &DiscussionHarnessResponse,
    round_counter: u32,
    max_rounds: u32,
) -> bool {
    let Some(last_turn) = copied_turns.last() else {
        return false;
    };
    if last_turn.role != DiscussionRole::Moderator {
        return false;
    }
    // A moderator turn whose structured envelope the engine rejected never concludes a branch.
    if copied_turn_attributions
        .iter()
        .any(|attr| attr.turn_seq == last_turn.turn_seq && !attr.envelope_valid)
    {
        return false;
    }
    match parse_gate_decision(
        &last_turn.text,
        &harness.convergence_gate.concluded_tag,
        &harness.convergence_gate.continue_tag,
    ) {
        GateDecision::Concluded => true,
        GateDecision::Continue => false,
        GateDecision::Missing => {
            copied_steps
                .last()
                .is_some_and(|step| step.convergence_gate)
                && round_counter >= max_rounds
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureDisposition {
    QuotaExhausted,
    Transient,
    NonRetryable,
}

fn classify_failure(
    error_code: Option<&str>,
    diagnostic: &str,
    client_error: Option<&RunnerClientError>,
    empty_reply: bool,
) -> FailureDisposition {
    if is_quota_exhausted_failure(error_code, diagnostic) {
        return FailureDisposition::QuotaExhausted;
    }

    if let Some(err) = client_error {
        return match err {
            RunnerClientError::Configuration
            | RunnerClientError::InvalidRequest
            | RunnerClientError::Timeout => FailureDisposition::NonRetryable,
            RunnerClientError::Unavailable
            | RunnerClientError::Disconnected
            | RunnerClientError::Protocol
            | RunnerClientError::Capacity => FailureDisposition::Transient,
            RunnerClientError::Rejected { status, .. } => {
                if *status >= 500 || *status == 429 {
                    FailureDisposition::Transient
                } else {
                    FailureDisposition::NonRetryable
                }
            }
        };
    }

    if let Some(code) = error_code
        && matches!(code, "CLI_AUTH_REQUIRED" | "CLI_TIMEOUT")
    {
        return FailureDisposition::NonRetryable;
    }
    if is_auth_failure_text(diagnostic) {
        return FailureDisposition::NonRetryable;
    }
    if error_code == Some("CLI_ROUTE_UNAVAILABLE") {
        let lower = diagnostic.to_ascii_lowercase();
        if lower.contains("model not found")
            || lower.contains("unknown model")
            || lower.contains("route unavailable")
        {
            return FailureDisposition::NonRetryable;
        }
        return FailureDisposition::Transient;
    }

    if empty_reply {
        return FailureDisposition::Transient;
    }

    FailureDisposition::Transient
}

fn is_quota_exhausted_failure(error_code: Option<&str>, diagnostic: &str) -> bool {
    [error_code.unwrap_or_default(), diagnostic]
        .into_iter()
        .any(contains_quota_marker)
}

fn contains_quota_marker(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if lower.contains("insufficient_quota")
        || lower.contains("quota")
        || lower.contains("usage limit")
        || lower.contains("billing")
        || lower.contains("0%")
        || lower.contains("exhausted")
    {
        return true;
    }
    if lower.contains("rate limit") {
        let without_phrase = lower.replacen("rate limit", "", 1);
        if without_phrase.contains("reset")
            || without_phrase.contains("limit")
            || without_phrase.contains("reached")
            || without_phrase.contains("exceeded")
        {
            return true;
        }
    }
    false
}

fn is_auth_failure_text(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("not logged in")
        || lower.contains("login required")
        || lower.contains("authentication required")
        || lower.contains("not authenticated")
        || lower.contains("unauthorized")
        || lower.contains("missing credentials")
}

fn format_quota_exhausted_message(
    role: DiscussionParticipantRole,
    model_id: &str,
    raw_reason: &str,
) -> String {
    format!(
        "{} ({}) 좌석의 사용 한도(쿼터)가 소진되어 토론이 일시 정지되었습니다. 해당 좌석의 모델을 교체한 뒤 '이어하기'를 눌러 계속 진행하세요. (원인: {})",
        participant_role_label(role),
        model_id,
        raw_reason
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptReceiptResolution {
    Direct(AttemptReceipt),
    CancelThenResolve,
}

fn classify_outcome_receipt(outcome: &TurnExecutionOutcome) -> AttemptReceiptResolution {
    match outcome {
        TurnExecutionOutcome::Completed(_) | TurnExecutionOutcome::Cancelled { reaped: true } => {
            AttemptReceiptResolution::Direct(AttemptReceipt::Reaped)
        }
        TurnExecutionOutcome::Cancelled { reaped: false } => {
            AttemptReceiptResolution::Direct(AttemptReceipt::Unknown)
        }
        TurnExecutionOutcome::Failed { client_error, .. } => match client_error {
            Some(
                RunnerClientError::Unavailable
                | RunnerClientError::Configuration
                | RunnerClientError::InvalidRequest
                | RunnerClientError::Rejected { .. },
            ) => AttemptReceiptResolution::Direct(AttemptReceipt::NoDispatch),
            Some(
                RunnerClientError::Disconnected
                | RunnerClientError::Protocol
                | RunnerClientError::Timeout
                | RunnerClientError::Capacity,
            ) => AttemptReceiptResolution::CancelThenResolve,
            None => AttemptReceiptResolution::Direct(AttemptReceipt::Reaped),
        },
    }
}

async fn resolve_runner_instance_id(
    runner_client: &RunnerHttpClient,
    runner_addr: std::net::SocketAddr,
) -> String {
    probe_runner_instance_id(runner_client, runner_addr)
        .await
        .unwrap_or_else(|| fallback_runner_instance_id(runner_addr))
}

fn fallback_runner_instance_id(runner_addr: std::net::SocketAddr) -> String {
    format!("runner-{runner_addr}")
}

/// Boot-qualified Runner instance id, or `None` when `/healthz` is unreachable or carries no
/// usable boot id (the caller then cannot prove which Runner process owns a run).
async fn probe_runner_instance_id(
    runner_client: &RunnerHttpClient,
    runner_addr: std::net::SocketAddr,
) -> Option<String> {
    let Ok(Ok(health)) =
        tokio::time::timeout(RUNNER_HEALTH_PROBE_TIMEOUT, runner_client.healthz()).await
    else {
        return None;
    };
    let clean_boot = health.boot_id.trim();
    if clean_boot.is_empty() || clean_boot.chars().any(char::is_control) {
        return None;
    }
    let candidate = format!("runner-{clean_boot}-{runner_addr}");
    (candidate.len() <= 128).then_some(candidate)
}

/// Durable Runner verdict for one `unknown` attempt during resume recovery.
async fn probe_unknown_attempt(
    runner_client: &RunnerHttpClient,
    attempt: &AttemptIdentity,
    _current_instance: &str,
    _fallback_instance: &str,
) -> bool {
    // A different boot id does not prove that an old CLI child stopped. Only an
    // explicit Runner response confirming absence permits redispatch.
    for probe in 0..UNKNOWN_ATTEMPT_CANCEL_PROBES {
        match tokio::time::timeout(
            RUNNER_CANCEL_TIMEOUT,
            runner_client.cancel_run(&attempt.run_id),
        )
        .await
        {
            // `cancelled=false`: the Runner has no active run with this id.
            Ok(Ok(resp)) if !resp.cancelled => return true,
            Ok(Ok(_)) => {
                if probe + 1 < UNKNOWN_ATTEMPT_CANCEL_PROBES {
                    tokio::time::sleep(UNKNOWN_ATTEMPT_REPROBE_DELAY).await;
                }
            }
            Ok(Err(_)) | Err(_) => return false,
        }
    }
    false
}

/// Bounded, char-safe, single-line rendering of a model-derived parse/validation error.
fn bounded_error_text(raw: &str) -> String {
    let flattened: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = flattened.trim();
    let mut out: String = trimmed.chars().take(MAX_SURFACED_ERROR_CHARS).collect();
    if trimmed.chars().count() > MAX_SURFACED_ERROR_CHARS {
        out.push('…');
    }
    out
}

struct StepCompletedDetail {
    attempt: AttemptIdentity,
    reply: String,
    reasoning_summary: Option<String>,
    run_id: String,
    events: Vec<CliRunEvent>,
    latency_ms: u64,
}

struct TurnFailureDetail {
    message: String,
    partial_reply: Option<String>,
    #[allow(dead_code)]
    partial_reasoning: Option<String>,
    #[allow(dead_code)]
    run_id: String,
    #[allow(dead_code)]
    events: Vec<CliRunEvent>,
    latency_ms: u64,
}

enum StepRunOutcome {
    Completed(Box<StepCompletedDetail>),
    QuotaExhausted(Box<TurnFailureDetail>),
    Failed(Box<TurnFailureDetail>),
    Cancelled,
    FenceLost,
}

enum TurnExecutionOutcome {
    Completed(Box<CliRunResponse>),
    Failed {
        detail: Box<TurnFailureDetail>,
        error_code: Option<String>,
        client_error: Option<RunnerClientError>,
    },
    Cancelled {
        reaped: bool,
    },
}

enum TurnAttemptDecision {
    Finish(StepRunOutcome),
    RetryTransient(Box<TurnFailureDetail>),
}

fn decide_failure_disposition(
    role: DiscussionParticipantRole,
    model_id: &str,
    error_code: Option<&str>,
    client_error: Option<&RunnerClientError>,
    empty_reply: bool,
    mut detail: Box<TurnFailureDetail>,
) -> TurnAttemptDecision {
    match classify_failure(error_code, &detail.message, client_error, empty_reply) {
        FailureDisposition::QuotaExhausted => {
            detail.message = format_quota_exhausted_message(role, model_id, &detail.message);
            TurnAttemptDecision::Finish(StepRunOutcome::QuotaExhausted(detail))
        }
        FailureDisposition::Transient => TurnAttemptDecision::RetryTransient(detail),
        FailureDisposition::NonRetryable => {
            TurnAttemptDecision::Finish(StepRunOutcome::Failed(detail))
        }
    }
}

fn evaluate_turn_outcome(
    outcome: TurnExecutionOutcome,
    role: DiscussionParticipantRole,
    model_id: &str,
    step_live: &Arc<Mutex<Vec<DiscussionLiveEventWire>>>,
    latency_ms: u64,
    attempt: AttemptIdentity,
) -> TurnAttemptDecision {
    match outcome {
        TurnExecutionOutcome::Cancelled { .. } => {
            TurnAttemptDecision::Finish(StepRunOutcome::Cancelled)
        }
        TurnExecutionOutcome::Failed {
            mut detail,
            error_code,
            client_error,
        } => {
            detail.latency_ms = latency_ms;
            decide_failure_disposition(
                role,
                model_id,
                error_code.as_deref(),
                client_error.as_ref(),
                detail.partial_reply.is_none(),
                detail,
            )
        }
        TurnExecutionOutcome::Completed(resp) => {
            let reply = resp
                .reply
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let (live_reply, live_reasoning) = extract_live_progress(step_live);
            let reasoning = resp
                .reasoning_summary
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or(live_reasoning);

            if resp.execution_status == CliRunExecutionStatus::Completed
                && let Some(reply_text) = reply
            {
                return TurnAttemptDecision::Finish(StepRunOutcome::Completed(Box::new(
                    StepCompletedDetail {
                        attempt,
                        reply: reply_text,
                        reasoning_summary: reasoning,
                        run_id: resp.run_id,
                        events: resp.events,
                        latency_ms,
                    },
                )));
            }

            let empty_reply = reply.is_none();
            let diag = resp
                .diagnostic
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map_or_else(
                    || {
                        if resp.execution_status == CliRunExecutionStatus::Completed {
                            "CLI 응답 본문이 비어 있어요.".to_owned()
                        } else {
                            format!("CLI 실행이 실패했습니다 ({:?}).", resp.execution_status)
                        }
                    },
                    str::to_owned,
                );
            let detail = Box::new(TurnFailureDetail {
                message: diag,
                partial_reply: reply.or(live_reply),
                partial_reasoning: reasoning,
                run_id: resp.run_id,
                events: resp.events,
                latency_ms,
            });
            decide_failure_disposition(
                role,
                model_id,
                resp.error_code.as_deref(),
                None,
                empty_reply,
                detail,
            )
        }
    }
}

fn map_stream_result(
    res: Result<CliRunResponse, RunnerClientError>,
    default_run_id: &str,
    step_live: &Arc<Mutex<Vec<DiscussionLiveEventWire>>>,
) -> TurnExecutionOutcome {
    match res {
        Ok(resp) => TurnExecutionOutcome::Completed(Box::new(resp)),
        Err(err) => {
            let (partial_reply, partial_reasoning) = extract_live_progress(step_live);
            let error_code = match &err {
                RunnerClientError::Rejected { code, .. } => code.clone(),
                _ => None,
            };
            let diag = match &err {
                RunnerClientError::Rejected {
                    message: Some(message),
                    ..
                } if !message.trim().is_empty() => message.trim().to_owned(),
                _ => describe_runner_error(&err),
            };
            TurnExecutionOutcome::Failed {
                detail: Box::new(TurnFailureDetail {
                    message: diag,
                    partial_reply,
                    partial_reasoning,
                    run_id: default_run_id.to_owned(),
                    events: Vec::new(),
                    latency_ms: 0,
                }),
                error_code,
                client_error: Some(err),
            }
        }
    }
}

fn unwrap_failure_outcome(outcome: StepRunOutcome) -> (bool, Option<TurnFailureDetail>) {
    match outcome {
        StepRunOutcome::QuotaExhausted(detail) => (true, Some(*detail)),
        StepRunOutcome::Failed(detail) => (false, Some(*detail)),
        StepRunOutcome::Completed(_) | StepRunOutcome::Cancelled | StepRunOutcome::FenceLost => {
            (false, None)
        }
    }
}

fn extract_live_progress(
    live_buf: &Arc<Mutex<Vec<DiscussionLiveEventWire>>>,
) -> (Option<String>, Option<String>) {
    let Ok(guard) = live_buf.lock() else {
        return (None, None);
    };
    let partial_reply = guard.iter().rev().find_map(|ev| {
        ev.text_preview
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    });
    let partial_reasoning = guard.iter().rev().find_map(|ev| {
        ev.reasoning_summary
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    });
    (partial_reply, partial_reasoning)
}

enum BackstageScoutAbort {
    Cancelled,
}

enum Pass1DelegationOutcome {
    CompletedDirect(StepRunOutcome),
    DispatchTasks(Vec<AssistantDelegationTask>),
    FallThroughNoScouts,
}

enum SingleScoutOutcome {
    Ready(AssistantScoutBrief),
    Degraded,
    Cancelled,
}

fn compute_scout_timeout_ms(harness: &DiscussionHarnessResponse, effect: &str) -> u64 {
    let turn_secs = harness.timeouts.turn_timeout_for(effect, false).as_secs();
    let scout_secs = (turn_secs / 2).clamp(30, 300);
    scout_secs.saturating_mul(1_000)
}

#[allow(clippy::too_many_arguments)]
fn publish_assistant_synthetic_event(
    session_id: &str,
    revision: u64,
    active_step: &DiscussionActiveStepWire,
    control: &Arc<ActiveSessionControl>,
    channel: &Arc<SessionRuntimeChannel>,
    action_label: String,
    detail: Option<String>,
    status: Option<&str>,
) {
    let wire_ev = DiscussionLiveEventWire {
        sequence: control.next_synthetic_sequence(),
        event_type: "discussion.assistant_scout".to_owned(),
        item_type: Some("assistant_scout".to_owned()),
        status: status.map(str::to_owned),
        action_kind: RunnerActionKind::Lifecycle,
        action_label,
        detail,
        reasoning_summary: None,
        text_preview: None,
    };
    if let Ok(mut guard) = control.live_events.lock() {
        if guard.len() >= MAX_LIVE_EVENTS_PER_STEP {
            guard.remove(0);
        }
        guard.push(wire_ev.clone());
    }
    channel.publish_live_event(DiscussionStreamLiveEventWire {
        session_id: session_id.to_owned(),
        revision,
        step_index: active_step.step_index,
        role: active_step.role,
        participant_id: active_step.participant_id.clone(),
        event: wire_ev,
    });
}

fn handle_assistant_stream_event(
    ev: RunnerStreamEvent,
    prefix: &str,
    session_id: &str,
    revision: u64,
    active_step: &DiscussionActiveStepWire,
    control: &Arc<ActiveSessionControl>,
    channel: &Arc<SessionRuntimeChannel>,
) {
    match ev {
        RunnerStreamEvent::Started(started) => {
            control.register_run_id(started.run_id);
        }
        RunnerStreamEvent::Live(live) => {
            let mut wire_ev = DiscussionLiveEventWire::from(live);
            wire_ev.sequence = control.next_synthetic_sequence();
            // AC09: Never leak private backstage scout queries, file paths, snippets, or reasoning
            // to public SSE. Map action_kind to static redacted Korean progress labels only.
            let redacted_label = match wire_ev.action_kind {
                RunnerActionKind::Search => "백스테이지 자료 검색 중",
                RunnerActionKind::Files => "백스테이지 문서 확인 중",
                RunnerActionKind::Thinking => "백스테이지 근거 정리 중",
                RunnerActionKind::Writing => "백스테이지 브리프 정리 중",
                RunnerActionKind::Tool => "백스테이지 도구 확인 중",
                RunnerActionKind::Lifecycle => "백스테이지 조사 진행 중",
            };
            wire_ev.action_label = format!("{prefix}{redacted_label}");
            wire_ev.detail = None;
            wire_ev.reasoning_summary = None;
            wire_ev.text_preview = None;
            if let Ok(mut guard) = control.live_events.lock() {
                if guard.len() >= MAX_LIVE_EVENTS_PER_STEP {
                    guard.remove(0);
                }
                guard.push(wire_ev.clone());
            }
            channel.publish_live_event(DiscussionStreamLiveEventWire {
                session_id: session_id.to_owned(),
                revision,
                step_index: active_step.step_index,
                role: active_step.role,
                participant_id: active_step.participant_id.clone(),
                event: wire_ev,
            });
        }
    }
}

fn handle_runner_stream_event(
    ev: RunnerStreamEvent,
    session_id: &str,
    revision: u64,
    active_step: &DiscussionActiveStepWire,
    control: &Arc<ActiveSessionControl>,
    step_live: &Arc<Mutex<Vec<DiscussionLiveEventWire>>>,
    channel: &Arc<SessionRuntimeChannel>,
) {
    match ev {
        RunnerStreamEvent::Started(started) => {
            control.register_run_id(started.run_id);
        }
        RunnerStreamEvent::Live(live) => {
            let mut wire_ev = DiscussionLiveEventWire::from(live);
            sanitize_live_event_preview(&mut wire_ev);
            if let Ok(mut guard) = step_live.lock() {
                if guard.len() >= MAX_LIVE_EVENTS_PER_STEP {
                    guard.remove(0);
                }
                guard.push(wire_ev.clone());
            }
            if let Ok(mut guard) = control.live_events.lock() {
                if guard.len() >= MAX_LIVE_EVENTS_PER_STEP {
                    guard.remove(0);
                }
                guard.push(wire_ev.clone());
            }
            channel.publish_live_event(DiscussionStreamLiveEventWire {
                session_id: session_id.to_owned(),
                revision,
                step_index: active_step.step_index,
                role: active_step.role,
                participant_id: active_step.participant_id.clone(),
                event: wire_ev,
            });
        }
    }
}

pub(super) fn ensure_provider_enabled(
    process_runner: &LocalProcessRunner,
    provider: RunnerProvider,
) -> Result<(), DiscussionError> {
    let resolver = process_runner
        .current_resolver()
        .map_err(|_| DiscussionError::Unavailable)?;
    if !resolver.is_runner_provider_enabled(provider) {
        return Err(DiscussionError::CliProviderDisabled(provider));
    }
    Ok(())
}

fn ensure_models_enabled(
    process_runner: &LocalProcessRunner,
    models: &DiscussionModelsWire,
) -> Result<(), DiscussionError> {
    for (_, seat) in models.active_seats() {
        ensure_provider_enabled(process_runner, seat.provider)?;
        if let Some(ref assistant) = seat.assistant {
            ensure_provider_enabled(process_runner, assistant.provider)?;
        }
    }
    Ok(())
}

fn ensure_participants_enabled(
    process_runner: &LocalProcessRunner,
    participants: &[DiscussionParticipantSpecWire],
) -> Result<(), DiscussionError> {
    for seat in participants {
        ensure_provider_enabled(process_runner, seat.provider)?;
        if let Some(ref assistant) = seat.assistant {
            ensure_provider_enabled(process_runner, assistant.provider)?;
        }
    }
    Ok(())
}

fn ensure_participant_swaps_enabled(
    process_runner: &LocalProcessRunner,
    swaps: &[super::wire::ParticipantModelSwapWire],
) -> Result<(), DiscussionError> {
    for swap in swaps {
        ensure_provider_enabled(process_runner, swap.provider)?;
    }
    Ok(())
}

fn resolve_binary_override(
    process_runner: &LocalProcessRunner,
    provider: RunnerProvider,
) -> Option<String> {
    let resolver = process_runner.current_resolver().ok()?;
    let path = match provider {
        RunnerProvider::Codex => resolver.codex_binary(),
        RunnerProvider::Agy => resolver.agy_binary(),
        RunnerProvider::Claude => resolver.claude_binary(),
    };
    if path.is_absolute() {
        path.to_str().map(str::to_owned)
    } else {
        None
    }
}

fn describe_runner_error(error: &RunnerClientError) -> String {
    match error {
        RunnerClientError::Unavailable | RunnerClientError::Disconnected => {
            "heterarchy-runner 데몬에 연결할 수 없어요.".to_owned()
        }
        RunnerClientError::Timeout => "CLI 실행 시간이 제한 시간을 초과했어요.".to_owned(),
        RunnerClientError::Capacity => "heterarchy-runner 동시 실행 한도에 도달했어요.".to_owned(),
        RunnerClientError::Protocol => {
            "heterarchy-runner SSE 스트림 형식이 올바르지 않아요.".to_owned()
        }
        RunnerClientError::Rejected {
            status, message, ..
        } => message.clone().unwrap_or_else(|| {
            format!("heterarchy-runner가 HTTP {status} 상태로 요청을 거부했어요.")
        }),
        RunnerClientError::Configuration | RunnerClientError::InvalidRequest => {
            "Runner 요청 구성이 유효하지 않아요.".to_owned()
        }
    }
}

async fn load_harness_blocking(
    harness_path: Option<PathBuf>,
    preset_id: Option<String>,
) -> Result<DiscussionHarnessResponse, DiscussionError> {
    tokio::task::spawn_blocking(move || match harness_path {
        Some(path) => crate::discussion_harness::load_from_path_preset(&path, preset_id.as_deref())
            .map_err(DiscussionError::from),
        None => crate::discussion_harness::load_default_preset(preset_id.as_deref())
            .map_err(DiscussionError::from),
    })
    .await
    .map_err(|_| DiscussionError::HarnessUnavailable)?
}

struct PlanHandoffLiveState {
    session_id: String,
    started_at: Instant,
    active_run_id: String,
    cancel_run_ids: Vec<String>,
    fallback_text_preview: Option<String>,
}

enum PlanHandoffStreamOutcome {
    Cancelled,
    Finished(Box<Result<CliRunResponse, RunnerClientError>>),
}

async fn run_plan_handoff_stream_worker(
    manager: DiscussionManager,
    prepared: PreparedModeratorPlanHandoff,
    cancel: CancellationToken,
    sse_tx: mpsc::Sender<DiscussionPlanHandoffStreamSignal>,
) {
    let initial_run_id = prepared.cli_request.run_id.clone();
    let mut live_state = PlanHandoffLiveState {
        session_id: prepared.session.session_id.clone(),
        started_at: Instant::now(),
        active_run_id: initial_run_id.clone(),
        cancel_run_ids: vec![initial_run_id],
        fallback_text_preview: None,
    };

    let outcome =
        drive_plan_handoff_runner_stream(&prepared, &cancel, &sse_tx, &mut live_state).await;

    match outcome {
        PlanHandoffStreamOutcome::Cancelled => {
            cancel_plan_handoff_runs(&prepared.runner_client, &live_state.cancel_run_ids).await;
        }
        PlanHandoffStreamOutcome::Finished(run_res) => {
            let mut terminal = resolve_plan_handoff_terminal(
                &prepared.session,
                *run_res,
                live_state.fallback_text_preview,
            );
            if let DiscussionPlanHandoffStreamSignal::Done(ref mut plan_resp) = terminal
                && let Err(err) = manager.persist_plan_history(plan_resp).await
            {
                warn!(?err, session_id = %plan_resp.session_id, "failed to persist streamed plan handoff history");
            }
            let _ = send_plan_handoff_signal(&sse_tx, &cancel, terminal).await;
        }
    }
}

async fn drive_plan_handoff_runner_stream(
    prepared: &PreparedModeratorPlanHandoff,
    cancel: &CancellationToken,
    sse_tx: &mpsc::Sender<DiscussionPlanHandoffStreamSignal>,
    live_state: &mut PlanHandoffLiveState,
) -> PlanHandoffStreamOutcome {
    let (event_tx, mut event_rx) = mpsc::channel::<RunnerStreamEvent>(PLAN_HANDOFF_STREAM_CAPACITY);
    let run_fut = prepared
        .runner_client
        .stream_run(&prepared.cli_request, event_tx);
    tokio::pin!(run_fut);
    let mut events_open = true;

    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                return PlanHandoffStreamOutcome::Cancelled;
            }
            maybe_ev = event_rx.recv(), if events_open => {
                match maybe_ev {
                    Some(ev) => {
                        if !forward_plan_handoff_runner_event(ev, live_state, sse_tx, cancel).await {
                            return PlanHandoffStreamOutcome::Cancelled;
                        }
                    }
                    None => {
                        events_open = false;
                    }
                }
            }
            res = &mut run_fut => {
                while let Ok(ev) = event_rx.try_recv() {
                    if !forward_plan_handoff_runner_event(ev, live_state, sse_tx, cancel).await {
                        return PlanHandoffStreamOutcome::Cancelled;
                    }
                }
                return PlanHandoffStreamOutcome::Finished(Box::new(res));
            }
        }
    }
}

async fn forward_plan_handoff_runner_event(
    ev: RunnerStreamEvent,
    live_state: &mut PlanHandoffLiveState,
    sse_tx: &mpsc::Sender<DiscussionPlanHandoffStreamSignal>,
    cancel: &CancellationToken,
) -> bool {
    match ev {
        RunnerStreamEvent::Started(started) => {
            let trimmed = started.run_id.trim();
            if !trimmed.is_empty() {
                trimmed.clone_into(&mut live_state.active_run_id);
                if !live_state.cancel_run_ids.iter().any(|id| id == trimmed) {
                    live_state.cancel_run_ids.push(trimmed.to_owned());
                }
            }
            true
        }
        RunnerStreamEvent::Live(live) => {
            let mut wire_event = DiscussionLiveEventWire::from(live);
            sanitize_live_event_preview(&mut wire_event);
            if let Some(preview) = non_empty_trimmed(wire_event.text_preview.as_deref()) {
                live_state.fallback_text_preview = Some(preview);
            }
            let payload = DiscussionPlanHandoffLiveEventWire {
                session_id: live_state.session_id.clone(),
                run_id: live_state.active_run_id.clone(),
                elapsed_ms: elapsed_millis_u64(live_state.started_at),
                event: wire_event,
            };
            send_plan_handoff_signal(
                sse_tx,
                cancel,
                DiscussionPlanHandoffStreamSignal::LiveEvent(payload),
            )
            .await
        }
    }
}

async fn send_plan_handoff_signal(
    sse_tx: &mpsc::Sender<DiscussionPlanHandoffStreamSignal>,
    cancel: &CancellationToken,
    signal: DiscussionPlanHandoffStreamSignal,
) -> bool {
    tokio::select! {
        () = cancel.cancelled() => false,
        res = sse_tx.send(signal) => res.is_ok(),
    }
}

async fn cancel_plan_handoff_runs(runner_client: &RunnerHttpClient, run_ids: &[String]) {
    for run_id in run_ids {
        let _ = tokio::time::timeout(RUNNER_CANCEL_TIMEOUT, runner_client.cancel_run(run_id)).await;
    }
}

fn resolve_plan_handoff_terminal(
    session: &DiscussionSessionResponse,
    run_res: Result<CliRunResponse, RunnerClientError>,
    fallback_text_preview: Option<String>,
) -> DiscussionPlanHandoffStreamSignal {
    match run_res {
        Ok(resp) => {
            if resp.execution_status != CliRunExecutionStatus::Completed {
                return DiscussionPlanHandoffStreamSignal::Error(
                    build_plan_handoff_runner_failure(&session.session_id, &resp),
                );
            }
            let reply = non_empty_trimmed(resp.reply.as_deref()).or(fallback_text_preview);
            match reply {
                Some(reply_text) => DiscussionPlanHandoffStreamSignal::Done(
                    build_plan_handoff_response(session, &reply_text),
                ),
                None => DiscussionPlanHandoffStreamSignal::Error(
                    build_plan_handoff_runner_failure(&session.session_id, &resp),
                ),
            }
        }
        Err(err) => DiscussionPlanHandoffStreamSignal::Error(build_plan_handoff_client_failure(
            &session.session_id,
            &err,
        )),
    }
}

fn build_plan_handoff_runner_failure(
    session_id: &str,
    resp: &CliRunResponse,
) -> DiscussionPlanHandoffErrorWire {
    let diag = non_empty_trimmed(resp.diagnostic.as_deref()).unwrap_or_else(|| {
        if resp.execution_status == CliRunExecutionStatus::Completed {
            "CLI 응답 본문이 비어 있어요.".to_owned()
        } else {
            format!("CLI 실행이 실패했습니다 ({:?}).", resp.execution_status)
        }
    });
    let empty_reply = resp.execution_status == CliRunExecutionStatus::Completed;
    let disposition = classify_failure(resp.error_code.as_deref(), &diag, None, empty_reply);
    let fallback_code = match disposition {
        FailureDisposition::QuotaExhausted => "QUOTA_EXHAUSTED",
        FailureDisposition::Transient | FailureDisposition::NonRetryable => {
            "ORCHESTRATION_UNAVAILABLE"
        }
    };
    DiscussionPlanHandoffErrorWire {
        session_id: session_id.to_owned(),
        code: resp
            .error_code
            .clone()
            .unwrap_or_else(|| fallback_code.to_owned()),
        message: diag,
        retryable: matches!(disposition, FailureDisposition::Transient),
    }
}

fn build_plan_handoff_client_failure(
    session_id: &str,
    err: &RunnerClientError,
) -> DiscussionPlanHandoffErrorWire {
    let (default_code, rejected_msg) = match err {
        RunnerClientError::Unavailable | RunnerClientError::Disconnected => {
            ("RUNNER_UNAVAILABLE", None)
        }
        RunnerClientError::Timeout => ("CLI_TIMEOUT", None),
        RunnerClientError::Capacity => ("RUNNER_CAPACITY", None),
        RunnerClientError::Protocol => ("RUNNER_PROTOCOL_ERROR", None),
        RunnerClientError::Rejected { code, message, .. } => (
            code.as_deref().unwrap_or("RUNNER_REJECTED"),
            non_empty_trimmed(message.as_deref()),
        ),
        RunnerClientError::Configuration | RunnerClientError::InvalidRequest => {
            ("INVALID_REQUEST", None)
        }
    };
    let message = rejected_msg.unwrap_or_else(|| describe_runner_error(err));
    let retryable = matches!(
        classify_failure(Some(default_code), &message, Some(err), false),
        FailureDisposition::Transient
    );
    DiscussionPlanHandoffErrorWire {
        session_id: session_id.to_owned(),
        code: default_code.to_owned(),
        message,
        retryable,
    }
}

fn elapsed_millis_u64(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn current_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Unified v0.2 Multi-Party 0..5 (+ 3.5 ResolutionDraft) Phase Engine
// ---------------------------------------------------------------------------

/// Resolve execution `cwd` for Runner CLI invocations (`AC05`, `AC24`).
///
/// - When a local workspace is explicitly attached (`workspace_path = Some(...)`), runs read-only
///   inside that workspace (`isolated_cwd = false`).
/// - When NO project is connected (`workspace_path = None`), returns `(None, true)` so
///   `heterarchy-runner` treats `workspace_bound = false`, creates an ephemeral `/tmp`
///   `TempIsolatedCwd` away from backend SQLite state, and activates strict unbound confinement
///   (`features.shell_tool=false` on Codex, `--mode plan --sandbox` on Agy).
pub(crate) fn resolve_execution_cwd(
    _data_root: &Path,
    workspace_path: Option<&str>,
) -> (Option<String>, bool) {
    if let Some(ws) = workspace_path
        .map(str::trim)
        .filter(|path| !path.is_empty())
    {
        return (Some(ws.to_owned()), false);
    }
    (None, true)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssistantCapabilityDenial {
    pub reason_code: &'static str,
    pub message: String,
}

impl std::fmt::Display for AssistantCapabilityDenial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.reason_code, self.message)
    }
}

impl std::error::Error for AssistantCapabilityDenial {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedAssistantCapability {
    pub confined_cwd: Option<String>,
    pub prompt_workspace_path: Option<String>,
    pub enable_web_search: bool,
    pub policy_note: Option<&'static str>,
}

fn is_forbidden_workspace_scope(path: &str) -> bool {
    let trimmed = path.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return true;
    }
    if Path::new(trimmed)
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return true;
    }
    let env_excluded = std::env::var_os(
        heterarchy_orchestration_runtime::execution_supervisor::EXCLUDED_BUILD_ROOT_ENV,
    )
    .map(std::path::PathBuf::from);
    let lower = trimmed.to_ascii_lowercase();
    heterarchy_orchestration_runtime::execution_supervisor::is_path_under_excluded_root(
        Path::new(trimmed),
        env_excluded.as_deref(),
    ) || lower.starts_with("/volumes/256.ssd/rustbuild")
        || lower == "/etc"
        || lower.starts_with("/etc/")
        || lower == "/private/etc"
        || lower.starts_with("/private/etc/")
        || lower.starts_with("/var/run")
        || lower.starts_with("/private/var/run")
        || lower.contains("/.ssh")
        || lower.contains("/.aws")
        || lower.contains("/.gnupg")
}

fn canonicalize_confined_workspace_dir(
    raw: &str,
    error_message: &str,
) -> Result<(PathBuf, String), AssistantCapabilityDenial> {
    if is_forbidden_workspace_scope(raw) {
        return Err(AssistantCapabilityDenial {
            reason_code: "scope_denied",
            message: error_message.to_owned(),
        });
    }
    let canonical = fs::canonicalize(Path::new(raw)).map_err(|_| AssistantCapabilityDenial {
        reason_code: "scope_denied",
        message: error_message.to_owned(),
    })?;
    if !canonical.is_dir() {
        return Err(AssistantCapabilityDenial {
            reason_code: "scope_denied",
            message: error_message.to_owned(),
        });
    }
    let Some(canonical_str) = canonical.to_str() else {
        return Err(AssistantCapabilityDenial {
            reason_code: "scope_denied",
            message: error_message.to_owned(),
        });
    };
    if is_forbidden_workspace_scope(canonical_str) {
        return Err(AssistantCapabilityDenial {
            reason_code: "scope_denied",
            message: error_message.to_owned(),
        });
    }
    let canonical_owned = canonical_str.to_owned();
    Ok((canonical, canonical_owned))
}

/// Verify provider read-only confinement and reference-scope boundaries before dispatching any
/// backstage assistant (`4.2 #4–#5`, `AC05`, `AC09`).
///
/// - Rejects non-debater seats, disallowed assistant models, non-read-only scopes, and forbidden
///   or escaping workspace paths.
/// - Disables `Agy` `read_url(*)` arbitrary outbound URL fetches on backstage scouts because CLI
///   permission globs cannot block SSRF (`169.254.169.254`, `127.0.0.1`) or URL exfiltration.
///
/// # Errors
/// Returns [`AssistantCapabilityDenial`] when ownership, model allowlist, read-only confinement, or path scope checks fail.
pub fn verify_assistant_runner_capability(
    data_root: &Path,
    is_debater_owner: bool,
    assistant: &DiscussionSeatAssistantSpecWire,
    session_workspace_path: Option<&str>,
    seat_scope: Option<&super::wire::DiscussionReferenceScopeWire>,
    spec_scope: Option<&super::wire::DiscussionReferenceScopeWire>,
    requested_web_search: bool,
) -> Result<VerifiedAssistantCapability, AssistantCapabilityDenial> {
    if !is_debater_owner {
        return Err(AssistantCapabilityDenial {
            reason_code: "non_debater_owner",
            message: "중재자 좌석은 백스테이지 조수를 실행할 수 없습니다.".to_owned(),
        });
    }
    if !super::wire::is_allowed_discussion_assistant_model(assistant.provider, &assistant.model_id)
    {
        return Err(AssistantCapabilityDenial {
            reason_code: "unsupported_capability",
            message: format!(
                "제공자({:?})의 조수 모델({})은 읽기 전용 최소 권한 검증 목록에 없습니다.",
                assistant.provider, assistant.model_id
            ),
        });
    }
    if seat_scope.is_some_and(|s| !s.read_only) || spec_scope.is_some_and(|s| !s.read_only) {
        return Err(AssistantCapabilityDenial {
            reason_code: "scope_denied",
            message: "조수는 readOnly=true 참조 범위에서만 실행할 수 있습니다.".to_owned(),
        });
    }

    let canonical_base = match session_workspace_path
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(ws) => Some(canonicalize_confined_workspace_dir(
            ws,
            "허용되지 않은 민감 경로·상위 디렉터리 탈출 경로에서는 조수를 실행하지 않습니다.",
        )?),
        None => None,
    };

    let effective_ws = if let Some(seat_ws) = seat_scope
        .and_then(|s| s.workspace_path.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let (canonical_seat, canonical_seat_str) = canonicalize_confined_workspace_dir(
            seat_ws,
            "좌석 참조 경로가 허용 범위를 벗어났습니다.",
        )?;
        let Some((canonical_room, _)) = canonical_base.as_ref() else {
            return Err(AssistantCapabilityDenial {
                reason_code: "scope_denied",
                message: "세션에 연결된 프로젝트 없이 좌석 단독 경로를 열 수 없습니다.".to_owned(),
            });
        };
        if !canonical_seat.starts_with(canonical_room) {
            return Err(AssistantCapabilityDenial {
                reason_code: "scope_denied",
                message: "좌석 참조 경로가 세션 프로젝트 루트 밖을 가리킵니다.".to_owned(),
            });
        }
        Some(canonical_seat_str)
    } else {
        canonical_base.map(|(_, path)| path)
    };

    let (confined_cwd, _) = resolve_execution_cwd(data_root, effective_ws.as_deref());
    let (enable_web_search, policy_note) = match assistant.provider {
        RunnerProvider::Codex | RunnerProvider::Claude => (requested_web_search, None),
        RunnerProvider::Agy => {
            if requested_web_search {
                (false, Some("agy_arbitrary_url_disabled"))
            } else {
                (false, None)
            }
        }
    };

    Ok(VerifiedAssistantCapability {
        confined_cwd,
        prompt_workspace_path: effective_ws,
        enable_web_search,
        policy_note,
    })
}

const MAX_BASELINE_FILE_BYTES: u64 = 256 * 1024;

fn read_bounded_regular_utf8_file(
    canonical_root: &Path,
    path: &Path,
    max_bytes: u64,
) -> Option<String> {
    let link_meta = fs::symlink_metadata(path).ok()?;
    let ft = link_meta.file_type();
    if ft.is_symlink() || !ft.is_file() || link_meta.len() > max_bytes {
        return None;
    }
    let canonical_file = fs::canonicalize(path).ok()?;
    if !canonical_file.starts_with(canonical_root) {
        return None;
    }
    let file = fs::File::open(&canonical_file).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > max_bytes {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if meta.dev() != link_meta.dev() || meta.ino() != link_meta.ino() {
            return None;
        }
    }
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(
        &mut std::io::Read::take(file, max_bytes.saturating_add(1)),
        &mut bytes,
    )
    .ok()?;
    if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > max_bytes {
        return None;
    }
    String::from_utf8(bytes).ok()
}

/// Capture an immutable `InputBaseline` at a phase boundary (`AC02`, `AC10`, `AC24`).
pub(crate) fn capture_input_baseline(
    data_root: &Path,
    goal: &str,
    epoch_number: u32,
    phase_id: &str,
    applied_intervention_seqs: &[u32],
    workspace_path: Option<&str>,
    now_ms: i64,
) -> DiscussionInputBaselineWire {
    let (resolved_cwd, isolated_cwd) = resolve_execution_cwd(data_root, workspace_path);
    let mut auto_instruction_hashes = Vec::new();
    let mut workspace_head_digest = None;

    if !isolated_cwd
        && let Some(ws) = workspace_path
        && let Ok(canonical_root) = fs::canonicalize(Path::new(ws))
        && canonical_root.is_dir()
    {
        for candidate in ["AGENTS.md", "GEMINI.md", ".agents/README.md"] {
            let file_path = canonical_root.join(candidate);
            if let Some(contents) =
                read_bounded_regular_utf8_file(&canonical_root, &file_path, MAX_BASELINE_FILE_BYTES)
            {
                auto_instruction_hashes.push(format!("{candidate}:{}", sha256_hex(&contents)));
            }
        }
        if let Some(head_raw) = read_bounded_regular_utf8_file(
            &canonical_root,
            &canonical_root.join(".git/HEAD"),
            MAX_BASELINE_FILE_BYTES,
        ) {
            workspace_head_digest = Some(sha256_hex(head_raw.trim()));
        }
    }

    DiscussionInputBaselineWire {
        baseline_id: format!("base-e{epoch_number}-{}", Uuid::now_v7()),
        epoch_number,
        phase_id: phase_id.to_owned(),
        goal_sha256: sha256_hex(goal),
        applied_intervention_seqs: applied_intervention_seqs.to_vec(),
        isolated_cwd,
        workspace_path: if isolated_cwd {
            resolved_cwd
        } else {
            workspace_path.map(str::to_owned)
        },
        workspace_head_digest,
        auto_instruction_hashes,
        captured_at_ms: now_ms,
    }
}

fn participant_id_for_legacy_role(
    spec: Option<&DiscussionSpecWire>,
    role: DiscussionParticipantRole,
) -> Option<&str> {
    let spec = spec?;
    let seat = match role {
        DiscussionParticipantRole::Moderator => spec.moderator(),
        debater => {
            let idx = debater.debater_index()?;
            (spec.debater_count() <= 5)
                .then(|| spec.debaters().nth(idx))
                .flatten()
        }
    }?;
    Some(&seat.participant_id)
}

fn collect_all_assistant_attached_skills(record: &StoredDiscussionRecord) -> Vec<&str> {
    let mut ids = Vec::new();
    if let Some(spec) = record.response.spec.as_ref() {
        for seat in &spec.participants {
            if let Some(assistant) = seat.assistant.as_ref() {
                for skill in &assistant.attached_skills {
                    ids.push(skill.as_str());
                }
            }
        }
    } else {
        for (role, seat) in record.response.models.active_seats() {
            if role == DiscussionParticipantRole::Moderator {
                continue;
            }
            if let Some(assistant) = seat.assistant.as_ref() {
                for skill in &assistant.attached_skills {
                    ids.push(skill.as_str());
                }
            }
        }
    }
    ids
}

fn scoped_skills_for_speaking_seat(
    record: &StoredDiscussionRecord,
    participant_id: Option<&str>,
    legacy_role: Option<DiscussionParticipantRole>,
) -> Vec<DiscussionSkillInstructionWire> {
    let spec_seat = participant_id.and_then(|pid| record.response.spec.as_ref()?.participant(pid));
    let seat_attached: &[String] = spec_seat.map_or(&[], |seat| seat.attached_skills.as_slice());
    let seat_assistant_attached: &[String] = spec_seat
        .and_then(|seat| seat.assistant.as_ref())
        .or_else(|| {
            legacy_role
                .filter(|role| *role != DiscussionParticipantRole::Moderator)
                .and_then(|role| record.response.models.seat(role))
                .and_then(|seat| seat.assistant.as_ref())
        })
        .map_or(&[], |assistant| assistant.attached_skills.as_slice());
    let all_assistant_skills = collect_all_assistant_attached_skills(record);
    resolve_skills_for_speaking_seat(
        &record.skill_instructions,
        participant_id,
        &record.response.attached_skills,
        seat_attached,
        seat_assistant_attached,
        &all_assistant_skills,
    )
    .into_iter()
    .cloned()
    .collect()
}

fn scoped_skills_for_assistant_scout(
    record: &StoredDiscussionRecord,
    owner_participant_id: Option<&str>,
    assistant: &DiscussionSeatAssistantSpecWire,
) -> Vec<DiscussionSkillInstructionWire> {
    let all_assistant_skills = collect_all_assistant_attached_skills(record);
    resolve_skills_for_assistant_scout(
        &record.skill_instructions,
        owner_participant_id,
        &record.response.attached_skills,
        &assistant.attached_skills,
        &all_assistant_skills,
    )
    .into_iter()
    .cloned()
    .collect()
}

/// Map a participant's seat role & position onto a backward-compatible `DiscussionParticipantRole`
/// for legacy step/turn wire projections while preserving exact `participantId` in attributions.
fn legacy_role_for_participant(
    participant: &DiscussionParticipantSpecWire,
    debater_idx: usize,
) -> DiscussionParticipantRole {
    match participant.role {
        DiscussionSeatRole::Moderator => DiscussionParticipantRole::Moderator,
        DiscussionSeatRole::Debater => match debater_idx % 5 {
            0 => DiscussionParticipantRole::A,
            1 => DiscussionParticipantRole::B,
            2 => DiscussionParticipantRole::C,
            3 => DiscussionParticipantRole::D,
            _ => DiscussionParticipantRole::E,
        },
    }
}

/// How a follow-up intervention on a non-running session proceeds.
enum MultiPartyFollowupGate {
    /// Not a paused multi-party session: the legacy activation path applies unchanged.
    Legacy,
    /// Multi-party paused mid-epoch: queue only; the next phase barrier after a resume consumes
    /// it (activating here would bypass the pending pause/budget decision).
    QueueOnly,
    /// Multi-party epoch finished and the continuation epoch is unfundable: park.
    Park {
        budget: DiscussionBudgetStateWire,
        message: String,
    },
    /// Multi-party epoch finished and the continuation epoch is fundable: activate the run.
    Start,
}

fn multi_party_followup_gate(response: &DiscussionSessionResponse) -> MultiPartyFollowupGate {
    if response.status == DiscussionStatus::Running
        || response.spec.is_none()
        || response.step_attributions.is_empty()
    {
        return MultiPartyFollowupGate::Legacy;
    }
    if !multi_party_epoch_finished(response) {
        return MultiPartyFollowupGate::QueueOnly;
    }
    let Some(budget) = response.budget.as_ref() else {
        return MultiPartyFollowupGate::Legacy;
    };
    if budget.can_start_epoch() {
        return MultiPartyFollowupGate::Start;
    }
    let next_epoch = working_epoch_number(response).saturating_add(1);
    let assistants = response.spec.as_ref().map_or(0, total_debater_assistants);
    let (min, max) = budget.epoch_start_shortfall(assistants);
    let mut waiting = budget.clone();
    waiting.clear_top_up_wait();
    waiting.mark_waiting_for_phase_top_up(&EpochPhaseIds::new(next_epoch).p2, min, max);
    MultiPartyFollowupGate::Park {
        budget: waiting,
        message: continuation_epoch_budget_message(next_epoch, min, max),
    }
}

/// The multi-party working epoch: one past the archived epochs.
fn working_epoch_number(response: &DiscussionSessionResponse) -> u32 {
    u32::try_from(response.epoch_archives.len())
        .unwrap_or(u32::MAX)
        .saturating_add(1)
}

/// Highest epoch with a completion row (`0` when none).
fn latest_completed_epoch(response: &DiscussionSessionResponse) -> u32 {
    response
        .epoch_completions
        .iter()
        .map(|c| c.epoch_number)
        .chain(response.latest_completion.iter().map(|c| c.epoch_number))
        .max()
        .unwrap_or(0)
}

/// Phase 1 ran to completion (a session without it can never be in a continuation epoch).
fn multi_party_phase1_complete(response: &DiscussionSessionResponse) -> bool {
    let mut phase1 = response
        .step_attributions
        .iter()
        .filter(|a| a.phase_kind == DiscussionPhaseKind::Phase1Opening)
        .peekable();
    phase1.peek().is_some()
        && phase1.all(|a| {
            response
                .steps
                .get(a.step_index)
                .is_some_and(|s| s.status == DiscussionStepStatus::Completed)
        })
}

/// A follow-up is pending after the latest completion: a queued intervention, or a human turn
/// committed after that completion's conclusion turn.
fn multi_party_followup_pending(response: &DiscussionSessionResponse) -> bool {
    let conclusion = response
        .epoch_completions
        .iter()
        .chain(response.latest_completion.iter())
        .max_by_key(|c| c.epoch_number)
        .map_or(0, |c| c.conclusion_turn_seq);
    response.pending_interventions_count > 0
        || response
            .turns
            .iter()
            .any(|t| t.role == DiscussionRole::Human && t.turn_seq > conclusion)
}

/// A multi-party session whose working epoch is finished (its completion row exists).
fn multi_party_epoch_finished(response: &DiscussionSessionResponse) -> bool {
    response.spec.is_some()
        && !response.step_attributions.is_empty()
        && latest_completed_epoch(response) >= working_epoch_number(response)
}

/// Archive of the working epoch's state before a continuation epoch resets it.
fn archive_working_epoch(
    response: &DiscussionSessionResponse,
    epoch_number: u32,
    now_ms: i64,
) -> DiscussionEpochArchiveWire {
    DiscussionEpochArchiveWire {
        epoch_number,
        archived_at_ms: now_ms,
        issues: response.issues.clone(),
        phase_plans: response.phase_plans.clone(),
        resolution_drafts: response.resolution_drafts.clone(),
        final_stances: response.final_stances.clone(),
        outcome_axes: response.outcome_axes.clone(),
    }
}

fn total_debater_assistants(spec: &DiscussionSpecWire) -> u32 {
    spec.debaters().map(|d| u32::from(d.assistant_count)).sum()
}

/// User-facing `budget_waiting` message for an unfundable continuation epoch.
fn continuation_epoch_budget_message(epoch: u32, min: u32, max: u32) -> String {
    format!(
        "후속 {epoch}회차를 시작하려면 호출 예산이 최소 {min}회 더 필요합니다(전체 진행 시 최대 {max}회). 예산을 추가해 재개하면 후속 회차를 진행하고, 추가 없이 재개하면 후속 회차 없이 이전 회차 결론으로 종료합니다."
    )
}

/// Epoch-scoped phase ids of the multi-party pipeline (`epoch-{k}:…`). Epoch 1 ids are the
/// historical `epoch-1:…` strings, byte-identical, so persisted epoch-1 rows resume unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
struct EpochPhaseIds {
    epoch: u32,
    p2: String,
    p3: String,
    /// Engine-derived rebuttal round: each debater answers the Phase 3 critiques of their claims.
    rebuttal: String,
    extra: String,
    p35: String,
    p35_r2: String,
    p4: String,
    p5: String,
}

impl EpochPhaseIds {
    fn new(epoch: u32) -> Self {
        let id = |suffix: &str| format!("epoch-{epoch}:{suffix}");
        Self {
            epoch,
            p2: id("phase_2_issue_structuring"),
            p3: id("phase_3_cross_review"),
            rebuttal: id("phase_3_rebuttal"),
            extra: id("phase_3_extra_cross_review"),
            p35: id("phase_3_5_resolution_draft"),
            p35_r2: id("phase_3_5_resolution_draft_r2"),
            p4: id("phase_4_final_stance"),
            p5: id("phase_5_synthesis"),
        }
    }
}

/// Epoch number of an epoch-scoped phase id (`epoch-{k}:…`).
fn epoch_of_phase_id(phase_id: &str) -> Option<u32> {
    phase_id
        .strip_prefix("epoch-")?
        .split_once(':')?
        .0
        .parse()
        .ok()
}

/// Rounds one epoch spans (Phase 1..=5): continuation epochs offset their rounds by this so the
/// timeline, which groups turns by round, never merges them into an earlier epoch's groups.
const MP_ROUNDS_PER_EPOCH: u32 = 5;

/// Timeline round of the phase whose epoch-1 round is `base_round`, in `epoch`.
const fn epoch_round(epoch: u32, base_round: u32) -> u32 {
    epoch
        .saturating_sub(1)
        .saturating_mul(MP_ROUNDS_PER_EPOCH)
        .saturating_add(base_round)
}

/// Continuation epoch steps carry a `{k}회차 · ` prefix and an epoch-offset round so the timeline
/// tells epochs apart. Idempotent: the prefix marks a step that was already placed.
fn label_continuation_epoch_step(step: &mut DiscussionStepWire, epoch: u32) {
    if epoch < 2 {
        return;
    }
    let prefix = format!("{epoch}회차 · ");
    if !step.short_label.starts_with(&prefix) {
        step.short_label.insert_str(0, &prefix);
        step.round = epoch_round(epoch, step.round);
    }
    if !step.title.starts_with(&prefix) {
        step.title.insert_str(0, &prefix);
    }
}

/// Phase 1 only exists in epoch 1 (continuation epochs start at Phase 2).
const MP_PHASE1_ID: &str = "epoch-1:phase_1_opening";

/// Static wording/shape of one debater phase step.
struct DebaterStepTemplate {
    round: u32,
    blind_parallel: bool,
    label_prefix: &'static str,
    title_prefix: &'static str,
    instruction: &'static str,
}

const PHASE3_STEP_TEMPLATE: DebaterStepTemplate = DebaterStepTemplate {
    round: 3,
    blind_parallel: false,
    label_prefix: "3단계 교차 검토",
    title_prefix: "3단계: 쟁점 교차 검토",
    instruction: "배정된 쟁점 질문에 유지/수정/철회/추가 확인 필요로 응답하라.",
};

const REBUTTAL_STEP_TEMPLATE: DebaterStepTemplate = DebaterStepTemplate {
    round: 3,
    blind_parallel: false,
    label_prefix: "3단계 재반박",
    title_prefix: "3단계: 교차 검토 반박에 대한 재반박",
    instruction: "교차 검토에서 당신의 주장에 제기된 반박 각각에 직접 답하라. 수용하면 revise 또는 withdraw, 유지하면 반대 근거와 함께 maintain으로 답하고, 반박한 상대 발언을 targetTurnSeq로 인용하라.",
};

const REASK_STEP_TEMPLATE: DebaterStepTemplate = DebaterStepTemplate {
    round: 3,
    blind_parallel: false,
    label_prefix: "3단계 재질문",
    title_prefix: "3단계 재질문(1/1): 미해답 쟁점 보완",
    instruction: "직전 교차 검토에서 미응답 또는 추가 확인 필요였던 질문에 직접 답변하거나 확인 불가 경계를 명시하라.",
};

const PHASE4_STEP_TEMPLATE: DebaterStepTemplate = DebaterStepTemplate {
    round: 4,
    blind_parallel: true,
    label_prefix: "4단계 최종 입장",
    title_prefix: "4단계: 잠정 결론안별 최종 입장",
    instruction: "확정된 3.5단계 ResolutionDraft(issueId, revision) 각각에 대해 명시적 최종 입장을 제출하라.",
};

/// Execution parameters shared by every debater batch phase.
struct DebaterPhaseRun<'a> {
    phase: DiscussionPhaseKind,
    phase_id: &'a str,
    template: &'a DebaterStepTemplate,
    use_closing_reserve: bool,
    mandatory_future_core_calls: u32,
    max_concurrency: usize,
}

/// What a debater phase still has to run, derived from persisted step attribution.
#[derive(Debug, Default, PartialEq, Eq)]
struct DebaterPhaseResume {
    /// Existing interrupted steps (`Pending`/`Running`/`Stopped`/`Failed`) re-run in place.
    rerun: Vec<usize>,
    /// Seats (participant, assigned issue ids) that need a newly appended step.
    fresh: Vec<(String, Vec<String>)>,
}

impl DebaterPhaseResume {
    fn fresh(seats: Vec<(String, Vec<String>)>) -> Self {
        Self {
            rerun: Vec::new(),
            fresh: seats,
        }
    }
}

fn step_completed(record: &StoredDiscussionRecord, step_index: usize) -> bool {
    record
        .response
        .steps
        .get(step_index)
        .is_some_and(|s| s.status == DiscussionStepStatus::Completed)
}

/// Step indices attributed to `phase_id`, in step order.
fn phase_step_indices(record: &StoredDiscussionRecord, phase_id: &str) -> Vec<usize> {
    let mut indices: Vec<usize> = record
        .response
        .step_attributions
        .iter()
        .filter(|a| a.phase_id == phase_id)
        .map(|a| a.step_index)
        .collect();
    indices.sort_unstable();
    indices
}

/// Latest step of a single-seat (moderator) phase when it was interrupted before completing.
fn incomplete_tail_step(record: &StoredDiscussionRecord, phase_id: &str) -> Option<usize> {
    phase_step_indices(record, phase_id)
        .last()
        .copied()
        .filter(|&idx| !step_completed(record, idx))
}

fn step_valid_turn_seq(
    record: &StoredDiscussionRecord,
    turn_attributions: &[DiscussionTurnAttributionWire],
    step_index: usize,
) -> Option<u32> {
    let step_id = record.step_ids.get(step_index)?;
    turn_attributions
        .iter()
        .rev()
        .find(|a| a.envelope_valid && a.step_id.as_deref() == Some(step_id.0.as_str()))
        .map(|a| a.turn_seq)
}

/// A committed turn for `step_index` carries a valid structured envelope.
fn step_has_valid_turn(
    record: &StoredDiscussionRecord,
    turn_attributions: &[DiscussionTurnAttributionWire],
    step_index: usize,
) -> bool {
    step_valid_turn_seq(record, turn_attributions, step_index).is_some()
}

/// Persisted text of the latest phase step whose turn carries a valid envelope.
fn latest_valid_phase_turn_text<'r>(
    record: &'r StoredDiscussionRecord,
    turn_attributions: &[DiscussionTurnAttributionWire],
    phase_id: &str,
) -> Option<&'r str> {
    phase_step_indices(record, phase_id)
        .into_iter()
        .rev()
        .find_map(|idx| step_valid_turn_seq(record, turn_attributions, idx))
        .and_then(|seq| record.response.turns.iter().find(|t| t.turn_seq == seq))
        .map(|t| t.text.as_str())
}

/// Resume plan for a debater phase that already has steps: per seat, the latest step decides.
/// Interrupted steps re-run in place; with `retry_invalid`, a completed step whose envelope was
/// rejected gets one new step (the rejected turn stays in the transcript).
fn plan_debater_phase_resume(
    record: &StoredDiscussionRecord,
    turn_attributions: &[DiscussionTurnAttributionWire],
    phase_id: &str,
    retry_invalid: bool,
) -> DebaterPhaseResume {
    let mut latest: BTreeMap<&str, &DiscussionStepAttributionWire> = BTreeMap::new();
    for attr in record
        .response
        .step_attributions
        .iter()
        .filter(|a| a.phase_id == phase_id)
    {
        let entry = latest.entry(attr.participant_id.as_str()).or_insert(attr);
        if attr.step_index > entry.step_index {
            *entry = attr;
        }
    }
    let mut resume = DebaterPhaseResume::default();
    for (participant_id, attr) in latest {
        if !step_completed(record, attr.step_index) {
            resume.rerun.push(attr.step_index);
        } else if retry_invalid && !step_has_valid_turn(record, turn_attributions, attr.step_index)
        {
            resume
                .fresh
                .push((participant_id.to_owned(), attr.assigned_issue_ids.clone()));
        }
    }
    resume.rerun.sort_unstable();
    resume
}

/// Bundled question lines per participant, and ordered `(participant, assigned issue ids)` seats.
type GroupedPlanAssignments = (HashMap<String, Vec<String>>, Vec<(String, Vec<String>)>);

/// Group plan assignments per participant: bundled question lines and ordered (seat, issues).
fn group_plan_assignments(
    assignments: &[DiscussionPhasePlanAssignmentWire],
    question_tag: Option<&str>,
) -> GroupedPlanAssignments {
    let mut questions: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut issues: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for assign in assignments {
        let line = match question_tag {
            Some(tag) => format!("[{tag} · {}] {}", assign.issue_id, assign.question),
            None => format!("[{}] {}", assign.issue_id, assign.question),
        };
        questions
            .entry(assign.participant_id.clone())
            .or_default()
            .push(line);
        issues
            .entry(assign.participant_id.clone())
            .or_default()
            .push(assign.issue_id.clone());
    }
    (
        questions.into_iter().collect(),
        issues.into_iter().collect(),
    )
}

/// Upper bound on the critique excerpt quoted in a derived rebuttal question.
const MAX_REBUTTAL_POINT_CHARS: usize = 600;

/// Committed `turnSeq -> participantId` attribution (who authored each turn).
fn turn_authors(turn_attributions: &[DiscussionTurnAttributionWire]) -> HashMap<u32, &str> {
    turn_attributions
        .iter()
        .map(|a| (a.turn_seq, a.participant_id.as_str()))
        .collect()
}

/// Sum of backstage assistants the seats of `assignments` would run (top-up range upper bound).
fn plan_assistant_calls(
    spec: &DiscussionSpecWire,
    assignments: &[DiscussionPhasePlanAssignmentWire],
) -> u32 {
    group_plan_assignments(assignments, None)
        .1
        .iter()
        .filter_map(|(pid, _)| spec.participant(pid))
        .map(|seat| u32::from(seat.assistant_count))
        .sum()
}

/// Derive the rebuttal round deterministically from durable Phase 3 data (no moderator call).
///
/// Every `issueResponses[]` entry of a valid Phase 3 turn whose `targetTurnSeq` was authored by a
/// different debater `D` asks `D` to answer that critique on its `issueId`. Without a usable
/// target, the cycle-1 assignment the critic answered decides (`D` = author of its
/// `sourceTurnSeq`). Assignments are merged per `(participantId, issueId)`.
fn derive_rebuttal_assignments(
    record: &StoredDiscussionRecord,
    debaters: &[DiscussionParticipantSpecWire],
    turn_attributions: &[DiscussionTurnAttributionWire],
    repaired_envelopes: &HashMap<u32, ParticipantTurnEnvelope>,
    cycle1_plan: Option<&DiscussionPhasePlanWire>,
    phase3_id: &str,
) -> Vec<DiscussionPhasePlanAssignmentWire> {
    let authors = turn_authors(turn_attributions);
    let debater = |pid: &str| debaters.iter().find(|d| d.participant_id == pid);
    let mut critic_turns: Vec<&DiscussionTurnAttributionWire> = turn_attributions
        .iter()
        .filter(|a| a.envelope_valid && a.phase_id.as_deref() == Some(phase3_id))
        .collect();
    critic_turns.sort_by_key(|a| a.turn_seq);

    let mut out: Vec<DiscussionPhasePlanAssignmentWire> = Vec::new();
    for attr in critic_turns {
        let critic = attr.participant_id.as_str();
        let Some(critic_seat) = debater(critic) else {
            continue;
        };
        let envelope = if let Some(env) = repaired_envelopes.get(&attr.turn_seq) {
            env.clone()
        } else if let Some((_, env)) = record
            .response
            .turns
            .iter()
            .find(|t| t.turn_seq == attr.turn_seq)
            .and_then(|t| parse_participant_turn_envelope(&t.text).ok())
        {
            env
        } else {
            continue;
        };
        let opponent_of = |seq: u32| {
            authors
                .get(&seq)
                .copied()
                .filter(|author| *author != critic && debater(author).is_some())
        };
        for resp in &envelope.issue_responses {
            let targeted = resp
                .target_turn_seq
                .and_then(|seq| opponent_of(seq).map(|author| (author, seq)));
            let target = targeted.or_else(|| {
                cycle1_plan?
                    .assignments
                    .iter()
                    .filter(|a| a.participant_id == critic && a.issue_id == resp.issue_id)
                    .find_map(|a| {
                        let seq = a.source_turn_seq?;
                        opponent_of(seq).map(|author| (author, seq))
                    })
            });
            let Some((author, target_seq)) = target else {
                continue;
            };
            let point_raw = resp
                .contested_point
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .unwrap_or_else(|| resp.summary.trim());
            let point: String = point_raw.chars().take(MAX_REBUTTAL_POINT_CHARS).collect();
            let question = format!(
                "{}({critic})이(가) Turn {}에서 당신의 Turn {target_seq} 주장을 반박했습니다: {point} — 이 반박에 직접 답하세요(수용하면 revise/withdraw, 유지하면 반대 근거와 함께 maintain). targetTurnSeq는 {}로 인용하세요.",
                critic_seat.display_name, attr.turn_seq, attr.turn_seq
            );
            if let Some(existing) = out
                .iter_mut()
                .find(|a| a.participant_id == author && a.issue_id == resp.issue_id)
            {
                existing.question.push('\n');
                existing.question.push_str(&question);
                continue;
            }
            out.push(DiscussionPhasePlanAssignmentWire {
                issue_id: resp.issue_id.clone(),
                source_claim_id: None,
                source_turn_seq: Some(attr.turn_seq),
                participant_id: author.to_owned(),
                required: true,
                question,
                parallelizable: true,
                max_response_chars: None,
                asked_by_participant_id: Some(critic.to_owned()),
            });
        }
    }
    out
}

fn build_debater_phase_steps(
    debaters: &[DiscussionParticipantSpecWire],
    seats: &[(String, Vec<String>)],
    start_idx: usize,
    run: &DebaterPhaseRun<'_>,
    baseline_id: &str,
) -> (Vec<DiscussionStepWire>, Vec<DiscussionStepAttributionWire>) {
    let template = run.template;
    let mut steps = Vec::new();
    let mut attrs = Vec::new();
    for (pid, issue_ids) in seats {
        let Some((d_idx, debater)) = debaters
            .iter()
            .enumerate()
            .find(|(_, d)| d.participant_id == *pid)
        else {
            continue;
        };
        let idx = start_idx + steps.len();
        steps.push(DiscussionStepWire {
            step_index: idx,
            round: template.round,
            role: legacy_role_for_participant(debater, d_idx),
            opening: false,
            blind_parallel: template.blind_parallel,
            convergence_gate: false,
            is_steering: false,
            short_label: format!("{} · {}", template.label_prefix, debater.display_name),
            title: format!("{} ({})", template.title_prefix, debater.participant_id),
            instruction: template.instruction.to_owned(),
            status: DiscussionStepStatus::Pending,
        });
        attrs.push(DiscussionStepAttributionWire {
            step_index: idx,
            step_id: String::new(),
            participant_id: debater.participant_id.clone(),
            phase_id: run.phase_id.to_owned(),
            phase_kind: run.phase,
            required: true,
            parallel_group: Some(run.phase_id.to_owned()),
            baseline_id: Some(baseline_id.to_owned()),
            assigned_issue_ids: issue_ids.clone(),
        });
    }
    (steps, attrs)
}

fn max_turn_seq(record: &StoredDiscussionRecord) -> u32 {
    record
        .response
        .turns
        .iter()
        .map(|t| t.turn_seq)
        .max()
        .unwrap_or(0)
}

/// Single parse-and-validate authority for a (refreshed) Phase 3.5 `ResolutionDraft` reply.
fn parse_and_validate_resolution_drafts(
    reply: &str,
    active_issues: &[DiscussionIssueWire],
    existing_drafts: &[DiscussionResolutionDraftWire],
    max_committed_turn_seq: u32,
) -> Result<(String, ModeratorResolutionDraftEnvelope), String> {
    let (prose, env) = parse_resolution_draft_envelope(reply).map_err(|e| e.to_string())?;
    validate_resolution_draft_in_context(
        &env,
        active_issues,
        existing_drafts,
        max_committed_turn_seq,
    )
    .map_err(|e| e.to_string())?;
    if env.drafts.is_empty() {
        return Err("ResolutionDraft envelope must publish at least one draft".to_owned());
    }
    Ok((prose, env))
}

fn build_phase1_multi_party_steps(
    spec: &DiscussionSpecWire,
    baseline_id: &str,
) -> (Vec<DiscussionStepWire>, Vec<DiscussionStepAttributionWire>) {
    let mut steps = Vec::new();
    let mut attrs = Vec::new();
    let phase_id = MP_PHASE1_ID.to_owned();
    for (debater_idx, debater) in spec.debaters().enumerate() {
        let step_index = steps.len();
        steps.push(DiscussionStepWire {
            step_index,
            round: 1,
            role: legacy_role_for_participant(debater, debater_idx),
            opening: true,
            blind_parallel: true,
            convergence_gate: false,
            is_steering: false,
            short_label: format!("1단계 독립 발제 · {}", debater.display_name),
            title: format!("1단계: 독립 발제 ({})", debater.participant_id),
            instruction: "다른 참가자의 초안을 보지 않고 동일한 InputBaseline에서 핵심 주장, 근거, 추론 경로, 주요 가정, 반증 조건, 미확인 사항을 제출하라.".to_owned(),
            status: DiscussionStepStatus::Pending,
        });
        attrs.push(DiscussionStepAttributionWire {
            step_index,
            step_id: String::new(),
            participant_id: debater.participant_id.clone(),
            phase_id: phase_id.clone(),
            phase_kind: DiscussionPhaseKind::Phase1Opening,
            required: true,
            parallel_group: Some(phase_id.clone()),
            baseline_id: Some(baseline_id.to_owned()),
            assigned_issue_ids: Vec::new(),
        });
    }
    (steps, attrs)
}

impl DiscussionManager {
    /// Execute a multi-party session (`2..=8` debaters + `1` moderator) through the v0.2
    /// `Phase 1 (Opening) -> Phase 2 (Issue Structuring & PhasePlan) -> Phase 3 (Cross Review) ->
    /// Phase 3.5 (ResolutionDraft / optional 2nd review) -> Phase 4 (Final Stance, Closing Reserve N) ->
    /// Phase 5 (Synthesis & 4-axis outcome, Closing Reserve 1)` pipeline.
    #[allow(clippy::too_many_arguments)]
    async fn run_multi_party_session_loop(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        harness: &DiscussionHarnessResponse,
        process_runner: &LocalProcessRunner,
        runner_client: &RunnerHttpClient,
        runner_instance_id: &str,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        // One worker runs consecutive epochs: an epoch that completed with a queued follow-up
        // loops back here and the transition starts the next one (or parks `budget_waiting`).
        loop {
            let Some(ids) = self
                .prepare_multi_party_epoch(session_id, record, control, channel)
                .await
            else {
                return;
            };
            if !Box::pin(self.run_multi_party_epoch(
                session_id,
                record,
                &ids,
                harness,
                process_runner,
                runner_client,
                runner_instance_id,
                control,
                channel,
            ))
            .await
            {
                return;
            }
        }
    }

    /// Decide which epoch this run works on. Epoch 1 (or an unfinished epoch `k`) runs as is.
    /// When the working epoch already has its completion row, a pending follow-up starts the
    /// next epoch in one fenced write (archive + reset + budget re-arm + dangling legacy steps
    /// dropped) if the budget funds its minimum; otherwise the run parks `budget_waiting` for the
    /// next epoch's Phase 2, or — resumed without a top-up while parked, or with nothing pending
    /// — finishes `completed` on the previous epoch's result. `None` means the run ended.
    #[allow(clippy::too_many_lines)]
    async fn prepare_multi_party_epoch(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> Option<EpochPhaseIds> {
        let working = working_epoch_number(&record.response);
        if latest_completed_epoch(&record.response) < working
            || !multi_party_phase1_complete(&record.response)
        {
            return Some(EpochPhaseIds::new(working));
        }
        let next = EpochPhaseIds::new(working.saturating_add(1));
        let Some(spec) = record.response.spec.clone() else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return None;
        };
        let Some(mut budget) = record.response.budget.clone() else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return None;
        };
        let waiting_on = budget.waiting_phase_id.clone();
        if !multi_party_followup_pending(&record.response) {
            budget.clear_top_up_wait();
            self.complete_multi_party_without_epoch(session_id, record, &budget, control, channel)
                .await;
            return None;
        }
        if budget.can_start_epoch() {
            budget.begin_epoch();
            let now_ms = current_millis();
            let archive = archive_working_epoch(&record.response, working, now_ms);
            let baseline = capture_input_baseline(
                &self.data_root,
                &record.response.goal,
                next.epoch,
                &next.p2,
                &[],
                record.response.workspace_path.as_deref(),
                now_ms,
            );
            let fence = record.run_fence();
            let outcome = self
                .with_store(move |store| {
                    Ok(store.begin_multi_party_epoch_fenced(
                        &fence, &archive, &budget, &baseline, now_ms,
                    )?)
                })
                .await;
            return if let Ok(AttemptMutationOutcome::Applied(updated)) = outcome {
                *record = *updated;
                channel.publish_snapshot(
                    self.overlay_runtime_fields(
                        record.response.clone(),
                        Some(record.run_generation),
                    ),
                );
                Some(next)
            } else {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                None
            };
        }
        if waiting_on.as_deref() == Some(next.p2.as_str()) {
            // Resumed without funding the parked continuation epoch: the user declined it, so
            // the previous epoch's conclusion stands.
            budget.clear_top_up_wait();
            self.complete_multi_party_without_epoch(session_id, record, &budget, control, channel)
                .await;
            return None;
        }
        let assistants = total_debater_assistants(&spec);
        let (min, max) = budget.epoch_start_shortfall(assistants);
        let mut waiting = budget;
        waiting.clear_top_up_wait();
        waiting.mark_waiting_for_phase_top_up(&next.p2, min, max);
        self.pause_multi_party_with_patch(
            session_id,
            record,
            "budget_waiting",
            &continuation_epoch_budget_message(next.epoch, min, max),
            MultiPartyStatePatch {
                budget: Some(waiting),
                ..MultiPartyStatePatch::default()
            },
            channel,
        )
        .await;
        None
    }

    /// Finish the run `completed` without a continuation epoch (pause cleared, previous epoch's
    /// result stands) and end the worker.
    async fn complete_multi_party_without_epoch(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        budget: &DiscussionBudgetStateWire,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        let fence = record.run_fence();
        let budget = budget.clone();
        let now_ms = current_millis();
        let outcome = self
            .with_store(move |store| {
                Ok(store.complete_multi_party_without_epoch_fenced(&fence, &budget, now_ms)?)
            })
            .await;
        let Ok(AttemptMutationOutcome::Applied(updated)) = outcome else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return;
        };
        *record = *updated;
        if let Ok(mut guard) = control.live_events.lock() {
            guard.clear();
        }
        let final_snapshot =
            self.overlay_runtime_fields(record.response.clone(), Some(record.run_generation));
        channel.publish_snapshot(final_snapshot.clone());
        channel.publish_done(DiscussionStreamDoneWire {
            session_id: session_id.to_owned(),
            revision: final_snapshot.revision,
            status: final_snapshot.status,
        });
        self.cleanup_active(session_id, &record.run_fence());
    }

    /// Multi-party phase barrier: queued interventions become `직접 개입` human turns before the
    /// next phase dispatches, so that phase's prompts carry them. `false` means the run stopped.
    async fn multi_party_intervention_barrier(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        round_index: u32,
        close_admission: bool,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let fence = record.run_fence();
        let now_ms = current_millis();
        let outcome = self
            .with_store(move |store| {
                Ok(store.consume_interventions_fenced(
                    &fence,
                    round_index,
                    "직접 개입",
                    close_admission,
                    now_ms,
                )?)
            })
            .await;
        match outcome {
            Ok(None) => true,
            Ok(Some(AttemptMutationOutcome::Applied(updated))) => {
                *record = *updated;
                channel.publish_snapshot(
                    self.overlay_runtime_fields(
                        record.response.clone(),
                        Some(record.run_generation),
                    ),
                );
                true
            }
            _ => {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                false
            }
        }
    }

    /// One multi-party epoch: Phase 1 (epoch 1 only) → 2 → 3 → rebuttal → 3.5 (+ re-ask and
    /// refreshed draft) → 4 → 5 → epoch completion. `true` means the epoch completed with a
    /// queued follow-up and the same run continues into the next epoch.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_multi_party_epoch(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        ids: &EpochPhaseIds,
        harness: &DiscussionHarnessResponse,
        process_runner: &LocalProcessRunner,
        runner_client: &RunnerHttpClient,
        runner_instance_id: &str,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let Some(spec) = record.response.spec.clone() else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        };
        let Some(moderator) = spec.moderator().cloned() else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        };
        let debaters: Vec<DiscussionParticipantSpecWire> = spec.debaters().cloned().collect();
        let Ok(mut budget) = record.response.budget.clone().map_or_else(
            || DiscussionBudgetStateWire::for_debater_count(debaters.len(), None),
            Ok,
        ) else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        };
        // A running session is not waiting for a top-up: a resume without extra budget proceeds
        // on what remains (optional phases degrade), so the waiting marker must not outlive it.
        // The optional phase the wait was for survives in `waiting_on` until its gate: still
        // unaffordable there means the user resumed without funding it (declined). A top-up
        // already cleared the marker (`apply_user_top_up`), so a too-small top-up asks again.
        let waiting_on: Option<String> = budget.waiting_phase_id.clone();
        budget.clear_top_up_wait();
        let baseline = record.response.current_baseline.clone().unwrap_or_else(|| {
            capture_input_baseline(
                &self.data_root,
                &record.response.goal,
                ids.epoch,
                if ids.epoch == 1 {
                    MP_PHASE1_ID
                } else {
                    ids.p2.as_str()
                },
                &[],
                record.response.workspace_path.as_deref(),
                current_millis(),
            )
        });
        let max_concurrency = usize::try_from(spec.max_concurrency).unwrap_or(2).max(1);
        let mut turn_attributions = record.response.turn_attributions.clone();
        let mut repaired_envelopes: HashMap<u32, ParticipantTurnEnvelope> = HashMap::new();
        let mut reask_skip_reason: Option<&'static str> = None;

        // ------------------------------------------------------------------
        // Phase 1: Blind Parallel Independent Opening (identical InputBaseline, AC02)
        // ------------------------------------------------------------------
        let phase1_indices: Vec<usize> = record
            .response
            .step_attributions
            .iter()
            .filter(|a| a.phase_kind == DiscussionPhaseKind::Phase1Opening)
            .filter(|a| {
                record
                    .response
                    .steps
                    .get(a.step_index)
                    .is_some_and(|s| s.status != DiscussionStepStatus::Completed)
            })
            .map(|a| a.step_index)
            .collect();

        // Continuation epochs never run (or re-run) Phase 1.
        if ids.epoch == 1 && !phase1_indices.is_empty() {
            let phase1_ok = Box::pin(self.execute_multi_party_parallel_batch(
                session_id,
                record,
                &spec,
                &mut budget,
                &baseline,
                DiscussionPhaseKind::Phase1Opening,
                MP_PHASE1_ID,
                &phase1_indices,
                &HashMap::new(),
                &[],
                false,
                1, // Protect Phase 2 Moderator IssueStructuring call (+ Draft(1) + Closing(N+1))
                max_concurrency,
                harness,
                process_runner,
                runner_client,
                runner_instance_id,
                &mut turn_attributions,
                &mut repaired_envelopes,
                control,
                channel,
            ))
            .await;
            if !phase1_ok {
                return false;
            }
        }

        // ------------------------------------------------------------------
        // Phase 2: Moderator Issue Structuring & PhasePlan (AC03, AC22)
        //
        // Resume contract for every later phase: persisted step attribution (phase_id + step
        // status + valid turn attribution) decides what still has to run. Interrupted steps are
        // re-run in place, completed steps with a rejected envelope get one new step, and a phase
        // whose results are persisted (or that a later phase already superseded) is skipped.
        // ------------------------------------------------------------------
        if control.cancel.is_cancelled() {
            self.finalize_aborted(
                session_id,
                record,
                "사용자가 토론을 중지했어요.",
                true,
                control,
                channel,
            )
            .await;
            return false;
        }
        if !self
            .multi_party_intervention_barrier(
                session_id,
                record,
                epoch_round(ids.epoch, 2),
                false,
                control,
                channel,
            )
            .await
        {
            return false;
        }
        let mut active_issues: Vec<DiscussionIssueWire> = record.response.issues.clone();
        let mut phase_plans: Vec<DiscussionPhasePlanWire> = record.response.phase_plans.clone();
        let later_phases_started = !phase_step_indices(record, &ids.p35).is_empty()
            || !record.response.resolution_drafts.is_empty();
        if active_issues.is_empty()
            && !later_phases_started
            && !budget.can_dispatch_optional_general(1)
        {
            // Phase 2 is a core phase: never skip it silently when its own call is unaffordable.
            // Nothing is dispatched; the top-up range covers the moderator call and, at most, one
            // cross-review call per debater.
            let required = budget.optional_general_shortfall(1);
            let debater_calls = u32::try_from(debaters.len()).unwrap_or(u32::MAX);
            let mut waiting = budget.clone();
            waiting.mark_waiting_for_top_up(required, required.saturating_add(debater_calls));
            self.pause_multi_party_with_patch(
                session_id,
                record,
                "budget_waiting",
                &format!(
                    "2단계 중재자 쟁점 정리를 실행할 일반 호출 예산이 없어 일시정지했습니다. 호출 예산을 {required}회 이상 추가한 뒤 재개하세요."
                ),
                MultiPartyStatePatch {
                    budget: Some(waiting),
                    turn_attributions: Some(turn_attributions.clone()),
                    ..MultiPartyStatePatch::default()
                },
                channel,
            )
            .await;
            return false;
        }
        if active_issues.is_empty() && budget.can_dispatch_optional_general(1) {
            let p2_idx = if let Some(idx) = incomplete_tail_step(record, &ids.p2) {
                idx
            } else {
                let phase2_step = DiscussionStepWire {
                    step_index: record.response.steps.len(),
                    round: 2,
                    role: DiscussionParticipantRole::Moderator,
                    opening: false,
                    blind_parallel: false,
                    convergence_gate: false,
                    is_steering: false,
                    short_label: "2단계 쟁점 정리 · 검토 계획".to_owned(),
                    title: "2단계: 쟁점 정리 및 교차 검토 계획 제안".to_owned(),
                    instruction: "1단계 독립 발제를 대조해 활성 쟁점(기본 최대 5개)과 대기 쟁점, 관련 참가자 질문 계획을 제안하라.".to_owned(),
                    status: DiscussionStepStatus::Pending,
                };
                let phase2_attr = DiscussionStepAttributionWire {
                    step_index: phase2_step.step_index,
                    step_id: String::new(),
                    participant_id: moderator.participant_id.clone(),
                    phase_id: ids.p2.clone(),
                    phase_kind: DiscussionPhaseKind::Phase2IssueStructuring,
                    required: true,
                    parallel_group: None,
                    baseline_id: Some(baseline.baseline_id.clone()),
                    assigned_issue_ids: Vec::new(),
                };
                if !self
                    .append_multi_party_steps_fenced(
                        session_id,
                        record,
                        &[phase2_step],
                        &[phase2_attr],
                        DiscussionPhaseKind::Phase2IssueStructuring,
                        &budget,
                        control,
                        channel,
                    )
                    .await
                {
                    return false;
                }
                record.response.steps.len() - 1
            };
            let max_seq_before_p2 = max_turn_seq(record);
            let p2_turn_authors: HashMap<u32, String> = turn_authors(&turn_attributions)
                .into_iter()
                .map(|(seq, pid)| (seq, pid.to_owned()))
                .collect();
            let p2_turn_author_refs: HashMap<u32, &str> = p2_turn_authors
                .iter()
                .map(|(seq, pid)| (*seq, pid.as_str()))
                .collect();
            // Stated in the prompt so the plan fits the budget left after this moderator call.
            let p2_assignee_cap = budget.plan_assignee_cap(false, 0);
            let Some(parsed_plan) = self
                .execute_moderator_structured_phase(
                    session_id,
                    record,
                    &spec,
                    &moderator,
                    &mut budget,
                    &baseline,
                    DiscussionPhaseKind::Phase2IssueStructuring,
                    &ids.p2,
                    p2_idx,
                    false,
                    Some(p2_assignee_cap),
                    harness,
                    process_runner,
                    runner_client,
                    runner_instance_id,
                    &mut turn_attributions,
                    |reply| {
                        // Structural validation only: a plan over budget is not a format error
                        // and must never spend the bounded format repair (checked below).
                        let (prose, plan) =
                            parse_phase_plan_envelope(reply).map_err(|e| e.to_string())?;
                        validate_phase_plan_before_dispatch(
                            &spec,
                            &plan,
                            max_seq_before_p2,
                            &p2_turn_author_refs,
                        )
                        .map_err(|err| match err {
                            DiscussionValidationError::InvalidInput(reason) => reason.to_owned(),
                        })?;
                        Ok((prose, plan))
                    },
                    control,
                    channel,
                )
                .await
            else {
                return false;
            };

            // Cap foreground active issues at 5 while preserving overflow in Backlog (`AC03`).
            let mut normalized_issues = Vec::new();
            for (idx, mut iss) in parsed_plan.issues.into_iter().enumerate() {
                if idx >= MAX_ACTIVE_DISCUSSION_ISSUES {
                    iss.status = DiscussionIssueStatus::Backlog;
                }
                normalized_issues.push(iss);
            }
            let mut deferred = parsed_plan.deferred_issues;
            for iss in &mut deferred {
                iss.status = DiscussionIssueStatus::Backlog;
            }
            active_issues = normalized_issues.clone();
            active_issues.extend(deferred.clone());

            let mut assignments = parsed_plan.assignments;
            for assign in &mut assignments {
                assign.asked_by_participant_id = Some(moderator.participant_id.clone());
            }
            let plan_wire = DiscussionPhasePlanWire {
                plan_id: format!("plan-{}", Uuid::now_v7()),
                phase_id: ids.p3.clone(),
                cycle_index: 1,
                baseline_id: baseline.baseline_id.clone(),
                issues: normalized_issues,
                assignments,
                deferred_issues: deferred,
            };
            let shortfall = phase_plan_budget_shortfall(&plan_wire.assignments, &budget);
            phase_plans.push(plan_wire);
            let mut patch = MultiPartyStatePatch {
                current_phase: Some(DiscussionPhaseKind::Phase2IssueStructuring),
                budget: Some(budget.clone()),
                issues: Some(active_issues.clone()),
                phase_plans: Some(phase_plans.clone()),
                turn_attributions: Some(turn_attributions.clone()),
                ..MultiPartyStatePatch::default()
            };
            if let Some(shortfall) = shortfall {
                // The validated plan is kept (persisted atomically with the pause and the charged
                // moderator call): resume skips Phase 2 and dispatches this plan in Phase 3 once
                // the top-up covers it, so no moderator call is spent twice.
                let assistant_calls: u32 = phase_plans
                    .last()
                    .map_or(0, |plan| plan_assistant_calls(&spec, &plan.assignments));
                let mut waiting = budget.clone();
                waiting.mark_waiting_for_phase_top_up(
                    &ids.p3,
                    shortfall.required_extra,
                    shortfall.required_extra.saturating_add(assistant_calls),
                );
                patch.budget = Some(waiting);
                self.pause_multi_party_with_patch(
                    session_id,
                    record,
                    "budget_waiting",
                    &format!(
                        "2단계 중재자 PhasePlan이 {}명에게 교차 검토를 배정했지만 남은 일반 호출 예산은 {}회뿐입니다. 이 계획을 실행하려면 호출 예산이 {}회 더 필요합니다. 예산을 추가해 재개하면 검증된 계획 그대로 3단계를 진행하고, 추가 없이 재개하면 교차 검토를 건너뜁니다.",
                        shortfall.needed, shortfall.available, shortfall.required_extra
                    ),
                    patch,
                    channel,
                )
                .await;
                return false;
            }
            let _ = self.persist_patch_fenced(record, patch, channel).await;
        }

        if !self
            .multi_party_intervention_barrier(
                session_id,
                record,
                epoch_round(ids.epoch, 3),
                true,
                control,
                channel,
            )
            .await
        {
            return false;
        }
        // ------------------------------------------------------------------
        // Phase 3: Directed Bundled Cross-Review (ONLY within optional general pool, AC23)
        // ------------------------------------------------------------------
        // Phase 2 never adds Phase 3.5 steps or drafts, so the pre-Phase-2 check still holds.
        if !later_phases_started
            && let Some(cycle1_plan) = phase_plans.iter().find(|p| p.phase_id == ids.p3).cloned()
            && !cycle1_plan.assignments.is_empty()
        {
            let (q_map, seats) = group_plan_assignments(&cycle1_plan.assignments, None);
            let started = !phase_step_indices(record, &ids.p3).is_empty();
            let needed = u32::try_from(seats.len()).unwrap_or(u32::MAX);
            // AC23: Never touch Closing Reserve (N+1) or protected Phase 3.5 Draft slot (1).
            let resume = if started {
                Some(plan_debater_phase_resume(
                    record,
                    &turn_attributions,
                    &ids.p3,
                    true,
                ))
            } else if needed > 0 && budget.can_dispatch_optional_general(needed) {
                Some(DebaterPhaseResume::fresh(seats))
            } else {
                if needed > 0 {
                    reask_skip_reason = Some("budget_insufficient");
                    if waiting_on.as_deref() == Some(ids.p3.as_str()) {
                        // Resumed without funding the kept plan: cross review is declined.
                        budget.decline_top_up(&ids.p3);
                        let _ = self
                            .persist_patch_fenced(
                                record,
                                MultiPartyStatePatch {
                                    budget: Some(budget.clone()),
                                    ..MultiPartyStatePatch::default()
                                },
                                channel,
                            )
                            .await;
                    }
                }
                None
            };
            if let Some(resume) = resume
                && !Box::pin(self.run_debater_phase(
                    session_id,
                    record,
                    &spec,
                    &debaters,
                    &mut budget,
                    &baseline,
                    DebaterPhaseRun {
                        phase: DiscussionPhaseKind::Phase3CrossReview,
                        phase_id: &ids.p3,
                        template: &PHASE3_STEP_TEMPLATE,
                        use_closing_reserve: false,
                        mandatory_future_core_calls: 0,
                        max_concurrency,
                    },
                    resume,
                    &q_map,
                    harness,
                    process_runner,
                    runner_client,
                    runner_instance_id,
                    &mut turn_attributions,
                    &mut repaired_envelopes,
                    control,
                    channel,
                ))
                .await
            {
                return false;
            }
        }

        if !self
            .multi_party_intervention_barrier(
                session_id,
                record,
                epoch_round(ids.epoch, 3),
                false,
                control,
                channel,
            )
            .await
        {
            return false;
        }
        // ------------------------------------------------------------------
        // Phase 3 rebuttal: each debater answers the critiques aimed at their own claims
        // (engine-derived from durable Phase 3 data, general pool only, draft slot protected)
        // ------------------------------------------------------------------
        if !later_phases_started
            && !Box::pin(self.run_rebuttal_round(
                session_id,
                record,
                &spec,
                &debaters,
                &mut budget,
                &baseline,
                &mut phase_plans,
                &active_issues,
                ids,
                waiting_on.as_deref(),
                max_concurrency,
                harness,
                process_runner,
                runner_client,
                runner_instance_id,
                &mut turn_attributions,
                &mut repaired_envelopes,
                control,
                channel,
            ))
            .await
        {
            return false;
        }

        if !self
            .multi_party_intervention_barrier(
                session_id,
                record,
                epoch_round(ids.epoch, 3),
                false,
                control,
                channel,
            )
            .await
        {
            return false;
        }
        // ------------------------------------------------------------------
        // Phase 3.5: Provisional ResolutionDraft(issueId, revision) Publication
        // + Bounded 1-Cycle Evaded-Question Re-Ask (`AC13`)
        // ------------------------------------------------------------------
        let mut resolution_drafts = record.response.resolution_drafts.clone();
        // Re-ask decision source: the fresh publication, or the persisted valid Phase 3.5 turn on
        // resume, so the decision is recomputed from the same durable inputs.
        let mut reask_source: Option<ModeratorResolutionDraftEnvelope> = None;
        let p35_slot = incomplete_tail_step(record, &ids.p35);
        if resolution_drafts.is_empty() && (p35_slot.is_some() || budget.can_dispatch_draft()) {
            let p35_idx = if let Some(idx) = p35_slot {
                idx
            } else {
                let p35_step = DiscussionStepWire {
                    step_index: record.response.steps.len(),
                    round: 3,
                    role: DiscussionParticipantRole::Moderator,
                    opening: false,
                    blind_parallel: false,
                    convergence_gate: false,
                    is_steering: false,
                    short_label: "3.5단계 잠정 결론안 발행".to_owned(),
                    title: "3.5단계: 쟁점별 잠정 결론안(ResolutionDraft) 발행".to_owned(),
                    instruction:
                        "각 활성 쟁점별 고유 issueId + revision 잠정 결론안과 적용 조건을 발행하라."
                            .to_owned(),
                    status: DiscussionStepStatus::Pending,
                };
                let p35_attr = DiscussionStepAttributionWire {
                    step_index: p35_step.step_index,
                    step_id: String::new(),
                    participant_id: moderator.participant_id.clone(),
                    phase_id: ids.p35.clone(),
                    phase_kind: DiscussionPhaseKind::Phase35ResolutionDraft,
                    required: true,
                    parallel_group: None,
                    baseline_id: Some(baseline.baseline_id.clone()),
                    assigned_issue_ids: Vec::new(),
                };
                if !self
                    .append_multi_party_steps_fenced(
                        session_id,
                        record,
                        &[p35_step],
                        &[p35_attr],
                        DiscussionPhaseKind::Phase35ResolutionDraft,
                        &budget,
                        control,
                        channel,
                    )
                    .await
                {
                    return false;
                }
                record.response.steps.len() - 1
            };
            let max_seq_before_p35 = max_turn_seq(record);
            // Extra review must leave +1 call for the refreshed draft after this publication.
            let p35_assignee_cap =
                if budget.extra_review_cycles_used < budget.max_extra_review_cycles {
                    budget.plan_assignee_cap(true, 1)
                } else {
                    0
                };
            let Some(parsed_drafts) = self
                .execute_moderator_structured_phase(
                    session_id,
                    record,
                    &spec,
                    &moderator,
                    &mut budget,
                    &baseline,
                    DiscussionPhaseKind::Phase35ResolutionDraft,
                    &ids.p35,
                    p35_idx,
                    false,
                    Some(p35_assignee_cap),
                    harness,
                    process_runner,
                    runner_client,
                    runner_instance_id,
                    &mut turn_attributions,
                    |reply| {
                        parse_and_validate_resolution_drafts(
                            reply,
                            &active_issues,
                            &resolution_drafts,
                            max_seq_before_p35,
                        )
                    },
                    control,
                    channel,
                )
                .await
            else {
                return false;
            };
            let published_seq = record.response.turns.last().map_or(0, |t| t.turn_seq);
            let now_ms = current_millis();
            resolution_drafts = parsed_drafts
                .drafts
                .iter()
                .cloned()
                .map(|d| DiscussionResolutionDraftWire {
                    issue_id: d.issue_id,
                    revision: d.revision,
                    statement: d.statement,
                    conditions: d.conditions,
                    cited_turns: d.cited_turns,
                    unresolved_points: d.unresolved_points,
                    published_turn_seq: published_seq,
                    published_at_ms: now_ms,
                })
                .collect();
            budget.draft_published = true;
            for draft in &resolution_drafts {
                if let Some(iss) = active_issues
                    .iter_mut()
                    .find(|i| i.issue_id == draft.issue_id)
                {
                    iss.current_draft_revision = Some(draft.revision);
                }
            }
            let _ = self
                .persist_patch_fenced(
                    record,
                    MultiPartyStatePatch {
                        current_phase: Some(DiscussionPhaseKind::Phase35ResolutionDraft),
                        budget: Some(budget.clone()),
                        issues: Some(active_issues.clone()),
                        resolution_drafts: Some(resolution_drafts.clone()),
                        turn_attributions: Some(turn_attributions.clone()),
                        ..MultiPartyStatePatch::default()
                    },
                    channel,
                )
                .await;
            reask_source = Some(parsed_drafts);
        } else if !resolution_drafts.is_empty() {
            reask_source = latest_valid_phase_turn_text(record, &turn_attributions, &ids.p35)
                .and_then(|text| parse_resolution_draft_envelope(text).ok())
                .map(|(_, env)| env);
        }

        if !self
            .multi_party_intervention_barrier(
                session_id,
                record,
                epoch_round(ids.epoch, 3),
                false,
                control,
                channel,
            )
            .await
        {
            return false;
        }
        // AC13: Bounded single extra cross-review re-ask cycle for evaded or needs_verification
        // required questions (either explicitly requested by Moderator or server-detected).
        let phase4_started = !phase_step_indices(record, &ids.p4).is_empty();
        let mut run_reask_cycle = false;
        if resolution_drafts.is_empty() {
            // Nothing published: Phase 4/5 below record unreviewed issues honestly.
        } else if phase_plans.iter().any(|p| p.phase_id == ids.extra) {
            // Cycle already started in a previous run: resume it unless Phase 4 superseded it.
            run_reask_cycle = !phase4_started;
        } else if let Some(source) = reask_source {
            let mut reask_assignments: Vec<DiscussionPhasePlanAssignmentWire> = Vec::new();
            let mut reask_keys: std::collections::HashSet<(String, String)> =
                std::collections::HashSet::new();
            if source.request_extra_cross_review {
                for assign in source.extra_review_assignments {
                    let valid_debater = debaters
                        .iter()
                        .any(|d| d.participant_id == assign.participant_id);
                    let valid_issue = active_issues.is_empty()
                        || active_issues.iter().any(|i| i.issue_id == assign.issue_id);
                    if valid_debater
                        && valid_issue
                        && !assign.question.trim().is_empty()
                        && reask_keys
                            .insert((assign.participant_id.clone(), assign.issue_id.clone()))
                    {
                        reask_assignments.push(DiscussionPhasePlanAssignmentWire {
                            asked_by_participant_id: Some(moderator.participant_id.clone()),
                            ..assign
                        });
                    }
                }
            }
            for evaded in find_evaded_required_assignments(
                &phase_plans,
                &record.response.turns,
                &turn_attributions,
                &repaired_envelopes,
            ) {
                if reask_keys.insert((evaded.participant_id.clone(), evaded.issue_id.clone())) {
                    reask_assignments.push(evaded);
                } else if let Some(existing) = reask_assignments.iter_mut().find(|a| {
                    a.participant_id == evaded.participant_id && a.issue_id == evaded.issue_id
                }) && !existing.question.contains(evaded.question.as_str())
                {
                    // Cross review and rebuttal obligations of one (seat, issue) share the single
                    // re-ask slot: ask both questions in it.
                    existing.question.push('\n');
                    existing.question.push_str(&evaded.question);
                }
            }

            if !reask_assignments.is_empty() {
                if budget.extra_review_cycles_used < budget.max_extra_review_cycles {
                    let extra_needed =
                        u32::try_from(group_plan_assignments(&reask_assignments, None).1.len())
                            .unwrap_or(u32::MAX);
                    // Preserve +1 call for the refreshed Phase 3.5 ResolutionDraft without touching
                    // Closing Reserve (N+1).
                    let reask_needed = extra_needed.saturating_add(1);
                    let unaffordable = !budget.can_dispatch_optional_general(reask_needed);
                    if unaffordable
                        && !phase4_started
                        && !budget.top_up_declined(&ids.extra)
                        && waiting_on.as_deref() != Some(ids.extra.as_str())
                    {
                        // Ask the user: fund the re-ask round or conclude without it. Nothing is
                        // persisted beyond the budget marker; resume recomputes the same re-ask
                        // set from the durable Phase 3.5 turn and plans.
                        let required = budget.optional_general_shortfall(reask_needed).max(1);
                        let available = reask_needed.saturating_sub(required);
                        let assistant_calls = plan_assistant_calls(&spec, &reask_assignments);
                        let mut waiting = budget.clone();
                        waiting.mark_waiting_for_phase_top_up(
                            &ids.extra,
                            required,
                            required.saturating_add(assistant_calls),
                        );
                        self.pause_multi_party_with_patch(
                            session_id,
                            record,
                            "budget_waiting",
                            &format!(
                                "잠정 결론안 이후 미응답·추가 확인 필요 질문이 남아 재질문 라운드(토론자 {extra_needed}명, 1회)가 필요하지만 일반 호출 예산이 부족해 일시정지했습니다. 재질문과 갱신 결론안 발행에는 일반 호출 {reask_needed}회가 필요하지만 남은 일반 호출 예산은 {available}회뿐이라, 호출 예산이 {required}회 더 필요합니다. 예산을 추가해 재개하면 재질문 라운드를 진행하고, 추가 없이 재개하면 재질문 라운드 없이 결론 단계로 넘어갑니다."
                            ),
                            MultiPartyStatePatch {
                                budget: Some(waiting),
                                turn_attributions: Some(turn_attributions.clone()),
                                ..MultiPartyStatePatch::default()
                            },
                            channel,
                        )
                        .await;
                        return false;
                    }
                    if unaffordable && waiting_on.as_deref() == Some(ids.extra.as_str()) {
                        // Resumed without funding the re-ask round: conclude without it.
                        budget.decline_top_up(&ids.extra);
                        let _ = self
                            .persist_patch_fenced(
                                record,
                                MultiPartyStatePatch {
                                    budget: Some(budget.clone()),
                                    ..MultiPartyStatePatch::default()
                                },
                                channel,
                            )
                            .await;
                    }
                    if extra_needed > 0 && !unaffordable {
                        if !phase4_started {
                            budget.extra_review_cycles_used += 1;
                            phase_plans.push(DiscussionPhasePlanWire {
                                plan_id: format!("plan-reask-{}", Uuid::now_v7()),
                                phase_id: ids.extra.clone(),
                                cycle_index: 2,
                                baseline_id: baseline.baseline_id.clone(),
                                issues: active_issues.clone(),
                                assignments: reask_assignments,
                                deferred_issues: Vec::new(),
                            });
                            let _ = self
                                .persist_patch_fenced(
                                    record,
                                    MultiPartyStatePatch {
                                        budget: Some(budget.clone()),
                                        phase_plans: Some(phase_plans.clone()),
                                        ..MultiPartyStatePatch::default()
                                    },
                                    channel,
                                )
                                .await;
                            run_reask_cycle = true;
                        }
                    } else {
                        reask_skip_reason = Some("budget_insufficient");
                    }
                } else {
                    reask_skip_reason = Some("reask_limit_reached");
                }
            }
        }

        if run_reask_cycle
            && let Some(extra_plan) = phase_plans
                .iter()
                .find(|p| p.phase_id == ids.extra)
                .cloned()
        {
            let (extra_q_map, extra_seats) =
                group_plan_assignments(&extra_plan.assignments, Some("재질문 1/1"));
            let resume = if phase_step_indices(record, &ids.extra).is_empty() {
                DebaterPhaseResume::fresh(extra_seats)
            } else {
                plan_debater_phase_resume(record, &turn_attributions, &ids.extra, true)
            };
            if !Box::pin(self.run_debater_phase(
                session_id,
                record,
                &spec,
                &debaters,
                &mut budget,
                &baseline,
                DebaterPhaseRun {
                    phase: DiscussionPhaseKind::Phase3CrossReview,
                    phase_id: &ids.extra,
                    template: &REASK_STEP_TEMPLATE,
                    use_closing_reserve: false,
                    // Protect 1 call for the refreshed Phase 3.5 ResolutionDraft!
                    mandatory_future_core_calls: 1,
                    max_concurrency,
                },
                resume,
                &extra_q_map,
                harness,
                process_runner,
                runner_client,
                runner_instance_id,
                &mut turn_attributions,
                &mut repaired_envelopes,
                control,
                channel,
            ))
            .await
            {
                return false;
            }

            // Refreshed Phase 3.5 ResolutionDraft after bounded extra cross-review.
            let r2_done = phase_step_indices(record, &ids.p35_r2)
                .last()
                .is_some_and(|&idx| {
                    step_completed(record, idx)
                        && step_has_valid_turn(record, &turn_attributions, idx)
                });
            if !r2_done {
                let p35_r2_idx = if let Some(idx) = incomplete_tail_step(record, &ids.p35_r2) {
                    idx
                } else {
                    let p35_r2_step = DiscussionStepWire {
                        step_index: record.response.steps.len(),
                        round: 3,
                        role: DiscussionParticipantRole::Moderator,
                        opening: false,
                        blind_parallel: false,
                        convergence_gate: false,
                        is_steering: false,
                        short_label: "3.5단계 갱신 결론안 발행".to_owned(),
                        title: "3.5단계: 재질문 반영 갱신 결론안(ResolutionDraft) 발행".to_owned(),
                        instruction:
                            "재질문 응답을 반영해 갱신된 잠정 결론안(revision 증가)을 발행하라."
                                .to_owned(),
                        status: DiscussionStepStatus::Pending,
                    };
                    let p35_r2_attr = DiscussionStepAttributionWire {
                        step_index: p35_r2_step.step_index,
                        step_id: String::new(),
                        participant_id: moderator.participant_id.clone(),
                        phase_id: ids.p35_r2.clone(),
                        phase_kind: DiscussionPhaseKind::Phase35ResolutionDraft,
                        required: true,
                        parallel_group: None,
                        baseline_id: Some(baseline.baseline_id.clone()),
                        assigned_issue_ids: Vec::new(),
                    };
                    if !self
                        .append_multi_party_steps_fenced(
                            session_id,
                            record,
                            &[p35_r2_step],
                            &[p35_r2_attr],
                            DiscussionPhaseKind::Phase35ResolutionDraft,
                            &budget,
                            control,
                            channel,
                        )
                        .await
                    {
                        return false;
                    }
                    record.response.steps.len() - 1
                };
                let max_seq_before_r2 = max_turn_seq(record);
                let Some(refreshed) = self
                    .execute_moderator_structured_phase(
                        session_id,
                        record,
                        &spec,
                        &moderator,
                        &mut budget,
                        &baseline,
                        DiscussionPhaseKind::Phase35ResolutionDraft,
                        &ids.p35_r2,
                        p35_r2_idx,
                        false,
                        None,
                        harness,
                        process_runner,
                        runner_client,
                        runner_instance_id,
                        &mut turn_attributions,
                        |reply| {
                            parse_and_validate_resolution_drafts(
                                reply,
                                &active_issues,
                                &resolution_drafts,
                                max_seq_before_r2,
                            )
                        },
                        control,
                        channel,
                    )
                    .await
                else {
                    return false;
                };
                let r2_seq = record.response.turns.last().map_or(0, |t| t.turn_seq);
                let r2_now = current_millis();
                for d in refreshed.drafts {
                    let updated_draft = DiscussionResolutionDraftWire {
                        issue_id: d.issue_id.clone(),
                        revision: d.revision,
                        statement: d.statement,
                        conditions: d.conditions,
                        cited_turns: d.cited_turns,
                        unresolved_points: d.unresolved_points,
                        published_turn_seq: r2_seq,
                        published_at_ms: r2_now,
                    };
                    if let Some(slot) = resolution_drafts
                        .iter_mut()
                        .find(|existing| existing.issue_id == d.issue_id)
                    {
                        *slot = updated_draft;
                    } else {
                        resolution_drafts.push(updated_draft);
                    }
                    if let Some(iss) = active_issues.iter_mut().find(|i| i.issue_id == d.issue_id) {
                        iss.current_draft_revision = Some(d.revision);
                    }
                }
                let _ = self
                    .persist_patch_fenced(
                        record,
                        MultiPartyStatePatch {
                            current_phase: Some(DiscussionPhaseKind::Phase35ResolutionDraft),
                            budget: Some(budget.clone()),
                            issues: Some(active_issues.clone()),
                            resolution_drafts: Some(resolution_drafts.clone()),
                            turn_attributions: Some(turn_attributions.clone()),
                            ..MultiPartyStatePatch::default()
                        },
                        channel,
                    )
                    .await;
            }
        }

        if !self
            .multi_party_intervention_barrier(
                session_id,
                record,
                epoch_round(ids.epoch, 4),
                false,
                control,
                channel,
            )
            .await
        {
            return false;
        }
        // ------------------------------------------------------------------
        // Phase 4: Final Stance Submission (Closing Reserve N calls — AC02, AC04, AC23)
        // ------------------------------------------------------------------
        let phase5_started = !phase_step_indices(record, &ids.p5).is_empty();
        let phase4_baseline = match record.response.current_baseline.clone() {
            Some(current) if phase4_started && current.phase_id == ids.p4 => current,
            _ => capture_input_baseline(
                &self.data_root,
                &record.response.goal,
                1,
                &ids.p4,
                &[],
                record.response.workspace_path.as_deref(),
                current_millis(),
            ),
        };
        let p4_resume = if !phase4_started {
            let draft_ids: Vec<String> = resolution_drafts
                .iter()
                .map(|d| d.issue_id.clone())
                .collect();
            Some(DebaterPhaseResume::fresh(
                debaters
                    .iter()
                    .map(|d| (d.participant_id.clone(), draft_ids.clone()))
                    .collect(),
            ))
        } else if !phase5_started {
            // Re-run only interrupted seats; a completed seat (valid or not) is final for Phase 4
            // and recorded honestly in the 4-axis outcome (`AC04`).
            Some(plan_debater_phase_resume(
                record,
                &turn_attributions,
                &ids.p4,
                false,
            ))
        } else {
            None
        };
        if let Some(resume) = p4_resume
            && !Box::pin(self.run_debater_phase(
                session_id,
                record,
                &spec,
                &debaters,
                &mut budget,
                &phase4_baseline,
                DebaterPhaseRun {
                    phase: DiscussionPhaseKind::Phase4FinalStance,
                    phase_id: &ids.p4,
                    template: &PHASE4_STEP_TEMPLATE,
                    use_closing_reserve: true, // uses Closing Reserve N calls (AC23)
                    mandatory_future_core_calls: 0,
                    max_concurrency,
                },
                resume,
                &HashMap::new(),
                harness,
                process_runner,
                runner_client,
                runner_instance_id,
                &mut turn_attributions,
                &mut repaired_envelopes,
                control,
                channel,
            ))
            .await
        {
            return false;
        }

        if !self
            .multi_party_intervention_barrier(
                session_id,
                record,
                epoch_round(ids.epoch, 5),
                false,
                control,
                channel,
            )
            .await
        {
            return false;
        }
        // ------------------------------------------------------------------
        // Phase 5: Moderator Synthesis & Machine-Verified 4-Axis Outcome (Closing Reserve 1 call)
        // ------------------------------------------------------------------
        let p5_done = phase_step_indices(record, &ids.p5)
            .last()
            .is_some_and(|&idx| {
                step_completed(record, idx) && step_has_valid_turn(record, &turn_attributions, idx)
            });
        if !p5_done {
            let p5_idx = if let Some(idx) = incomplete_tail_step(record, &ids.p5) {
                idx
            } else {
                let p5_step = DiscussionStepWire {
                    step_index: record.response.steps.len(),
                    round: 5,
                    role: DiscussionParticipantRole::Moderator,
                    opening: false,
                    blind_parallel: false,
                    convergence_gate: true,
                    is_steering: false,
                    short_label: "5단계 최종 종합".to_owned(),
                    title: "5단계: 최종 종합 및 종결".to_owned(),
                    instruction: "4단계 최종 입장을 인용해 최종 종합과 4축 결과를 제출하라."
                        .to_owned(),
                    status: DiscussionStepStatus::Pending,
                };
                let p5_attr = DiscussionStepAttributionWire {
                    step_index: p5_step.step_index,
                    step_id: String::new(),
                    participant_id: moderator.participant_id.clone(),
                    phase_id: ids.p5.clone(),
                    phase_kind: DiscussionPhaseKind::Phase5Synthesis,
                    required: true,
                    parallel_group: None,
                    baseline_id: Some(phase4_baseline.baseline_id.clone()),
                    assigned_issue_ids: resolution_drafts
                        .iter()
                        .map(|d| d.issue_id.clone())
                        .collect(),
                };
                if !self
                    .append_multi_party_steps_fenced(
                        session_id,
                        record,
                        &[p5_step],
                        &[p5_attr],
                        DiscussionPhaseKind::Phase5Synthesis,
                        &budget,
                        control,
                        channel,
                    )
                    .await
                {
                    return false;
                }
                record.response.steps.len() - 1
            };
            let Some(mut parsed_synth) = self
                .execute_moderator_structured_phase(
                    session_id,
                    record,
                    &spec,
                    &moderator,
                    &mut budget,
                    &phase4_baseline,
                    DiscussionPhaseKind::Phase5Synthesis,
                    &ids.p5,
                    p5_idx,
                    true, // uses final Closing Reserve call (AC23)
                    None,
                    harness,
                    process_runner,
                    runner_client,
                    runner_instance_id,
                    &mut turn_attributions,
                    |reply| {
                        let (prose, env) =
                            parse_synthesis_envelope(reply).map_err(|e| e.to_string())?;
                        validate_synthesis_in_context(&env, &resolution_drafts, &active_issues)
                            .map_err(|e| e.to_string())?;
                        Ok((prose, env))
                    },
                    control,
                    channel,
                )
                .await
            else {
                return false;
            };

            // AC15: Ensure any active issue lacking a published ResolutionDraft is never silently
            // omitted from `unreviewed_issues`.
            for iss in &active_issues {
                if iss.status == DiscussionIssueStatus::Active
                    && !resolution_drafts.iter().any(|d| d.issue_id == iss.issue_id)
                    && !parsed_synth.unreviewed_issues.contains(&iss.issue_id)
                {
                    parsed_synth.unreviewed_issues.push(iss.issue_id.clone());
                }
            }

            let unresolved_questions = evaluate_assigned_question_obligations(
                &phase_plans,
                &record.response.turns,
                &turn_attributions,
                &repaired_envelopes,
                reask_skip_reason,
            );
            // The outcome axes describe this epoch only: earlier epochs' turns and seat
            // failures stay in their archived outcome (epoch 1 sees exactly what it always did).
            let in_epoch = |phase_id: Option<&str>| {
                phase_id
                    .and_then(epoch_of_phase_id)
                    .map_or(ids.epoch == 1, |epoch| epoch == ids.epoch)
            };
            let epoch_turns: Vec<DiscussionTurnWire> = record
                .response
                .turns
                .iter()
                .filter(|t| {
                    turn_attributions
                        .iter()
                        .find(|a| a.turn_seq == t.turn_seq)
                        .is_none_or(|a| in_epoch(a.phase_id.as_deref()))
                })
                .cloned()
                .collect();
            let epoch_failures: Vec<DiscussionParticipantFailureWire> = record
                .response
                .participant_failures
                .iter()
                .filter(|f| in_epoch(f.phase_id.as_deref()))
                .cloned()
                .collect();
            let evidence_receipts = verify_evidence_receipts_from_turns(
                session_id,
                record.response.workspace_path.as_deref(),
                &epoch_turns,
                &turn_attributions,
                &repaired_envelopes,
                current_millis(),
            );
            let outcome_axes = evaluate_four_axis_outcome_with_evidence(
                &spec,
                &resolution_drafts,
                &record.response.final_stances,
                Some(&parsed_synth),
                &epoch_failures,
                &parsed_synth.termination_reason,
                &unresolved_questions,
                &evidence_receipts,
            );

            let _ = self
                .persist_patch_fenced(
                    record,
                    MultiPartyStatePatch {
                        current_phase: Some(DiscussionPhaseKind::Phase5Synthesis),
                        budget: Some(budget.clone()),
                        outcome_axes: Some(outcome_axes),
                        pause_reason: Some(None),
                        turn_attributions: Some(turn_attributions.clone()),
                        ..MultiPartyStatePatch::default()
                    },
                    channel,
                )
                .await;
        }

        let fence = record.run_fence();
        let _ = self
            .with_store(move |store| Ok(store.mark_applied_interventions_reviewed_fenced(&fence)?))
            .await;

        let still_running = self
            .finalize_fenced_after_commit(
                session_id,
                record,
                harness,
                current_millis(),
                control,
                channel,
            )
            .await;
        if !still_running {
            return false;
        }
        if latest_completed_epoch(&record.response) >= ids.epoch {
            // Epoch completed while a follow-up was queued: it is now a human turn and the run
            // stays `running`, so this worker continues into the next epoch.
            return true;
        }
        {
            // Safety net: the phase pipeline is finished but finalization left an unfinished
            // step. Never exit the worker with the session orphaned as `running`: pause visibly
            // so the operator can resume or fork.
            self.pause_multi_party_review_required(
                session_id,
                record,
                "review_required",
                "최종 종합 후 미완료 단계가 남아 있어 완료 처리를 보류하고 일시정지했습니다.",
                &budget,
                &turn_attributions,
                control,
                channel,
            )
            .await;
        }
        false
    }

    /// Phase 3 rebuttal round. The plan is derived once from durable Phase 3 turns and persisted
    /// before dispatch (resume reuses it). When it cannot be afforded the run pauses
    /// `budget_waiting` for this phase; resuming without funding it declines it for good.
    /// `false` means the run stopped/paused.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_rebuttal_round(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        spec: &DiscussionSpecWire,
        debaters: &[DiscussionParticipantSpecWire],
        budget: &mut DiscussionBudgetStateWire,
        baseline: &DiscussionInputBaselineWire,
        phase_plans: &mut Vec<DiscussionPhasePlanWire>,
        active_issues: &[DiscussionIssueWire],
        ids: &EpochPhaseIds,
        waiting_on: Option<&str>,
        max_concurrency: usize,
        harness: &DiscussionHarnessResponse,
        process_runner: &LocalProcessRunner,
        runner_client: &RunnerHttpClient,
        runner_instance_id: &str,
        turn_attributions: &mut Vec<DiscussionTurnAttributionWire>,
        repaired_envelopes: &mut HashMap<u32, ParticipantTurnEnvelope>,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let persisted = phase_plans
            .iter()
            .find(|p| p.phase_id == ids.rebuttal)
            .cloned();
        let newly_derived = persisted.is_none();
        let plan = persisted.unwrap_or_else(|| DiscussionPhasePlanWire {
            plan_id: format!("plan-rebuttal-{}", Uuid::now_v7()),
            phase_id: ids.rebuttal.clone(),
            cycle_index: 1,
            baseline_id: baseline.baseline_id.clone(),
            issues: active_issues.to_vec(),
            assignments: derive_rebuttal_assignments(
                record,
                debaters,
                turn_attributions,
                repaired_envelopes,
                phase_plans.iter().find(|p| p.phase_id == ids.p3),
                &ids.p3,
            ),
            deferred_issues: Vec::new(),
        });
        if plan.assignments.is_empty() {
            return true;
        }
        let (q_map, seats) = group_plan_assignments(&plan.assignments, None);
        let needed = u32::try_from(seats.len()).unwrap_or(u32::MAX);
        let resume = if !phase_step_indices(record, &ids.rebuttal).is_empty() {
            plan_debater_phase_resume(record, turn_attributions, &ids.rebuttal, true)
        } else if budget.can_dispatch_optional_general(needed) {
            DebaterPhaseResume::fresh(seats)
        } else if budget.top_up_declined(&ids.rebuttal) {
            return true;
        } else if waiting_on == Some(ids.rebuttal.as_str()) {
            // Resumed without funding the round: the user chose to conclude without it.
            budget.decline_top_up(&ids.rebuttal);
            if newly_derived {
                phase_plans.push(plan);
            }
            let _ = self
                .persist_patch_fenced(
                    record,
                    MultiPartyStatePatch {
                        budget: Some(budget.clone()),
                        phase_plans: Some(phase_plans.clone()),
                        ..MultiPartyStatePatch::default()
                    },
                    channel,
                )
                .await;
            return true;
        } else {
            let required = budget.optional_general_shortfall(needed).max(1);
            let available = needed.saturating_sub(required);
            let assistant_calls = plan_assistant_calls(spec, &plan.assignments);
            if newly_derived {
                phase_plans.push(plan);
            }
            let mut waiting = budget.clone();
            waiting.mark_waiting_for_phase_top_up(
                &ids.rebuttal,
                required,
                required.saturating_add(assistant_calls),
            );
            self.pause_multi_party_with_patch(
                session_id,
                record,
                "budget_waiting",
                &format!(
                    "교차 검토에서 반박을 받은 토론자 {needed}명이 답하는 3단계 재반박 라운드를 실행할 일반 호출 예산이 부족해 일시정지했습니다. 재반박에는 일반 호출 {needed}회가 필요하지만 남은 일반 호출 예산은 {available}회뿐이라, 호출 예산이 {required}회 더 필요합니다. 예산을 추가해 재개하면 3단계 재반박을 진행하고, 추가 없이 재개하면 3단계 재반박 없이 결론 단계로 넘어갑니다."
                ),
                MultiPartyStatePatch {
                    budget: Some(waiting),
                    phase_plans: Some(phase_plans.clone()),
                    turn_attributions: Some(turn_attributions.clone()),
                    ..MultiPartyStatePatch::default()
                },
                channel,
            )
            .await;
            return false;
        };
        if newly_derived {
            phase_plans.push(plan);
            if !self
                .persist_patch_fenced(
                    record,
                    MultiPartyStatePatch {
                        phase_plans: Some(phase_plans.clone()),
                        turn_attributions: Some(turn_attributions.clone()),
                        ..MultiPartyStatePatch::default()
                    },
                    channel,
                )
                .await
            {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                return false;
            }
        }
        Box::pin(self.run_debater_phase(
            session_id,
            record,
            spec,
            debaters,
            budget,
            baseline,
            DebaterPhaseRun {
                phase: DiscussionPhaseKind::Phase3CrossReview,
                phase_id: &ids.rebuttal,
                template: &REBUTTAL_STEP_TEMPLATE,
                use_closing_reserve: false,
                mandatory_future_core_calls: 0,
                max_concurrency,
            },
            resume,
            &q_map,
            harness,
            process_runner,
            runner_client,
            runner_instance_id,
            turn_attributions,
            repaired_envelopes,
            control,
            channel,
        ))
        .await
    }

    /// Append steps for `resume.fresh` seats and run them together with the interrupted
    /// `resume.rerun` steps as one bounded parallel batch. `false` means the run stopped/paused.
    #[allow(clippy::too_many_arguments)]
    async fn run_debater_phase(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        spec: &DiscussionSpecWire,
        debaters: &[DiscussionParticipantSpecWire],
        budget: &mut DiscussionBudgetStateWire,
        baseline: &DiscussionInputBaselineWire,
        run: DebaterPhaseRun<'_>,
        resume: DebaterPhaseResume,
        questions_by_participant: &HashMap<String, Vec<String>>,
        harness: &DiscussionHarnessResponse,
        process_runner: &LocalProcessRunner,
        runner_client: &RunnerHttpClient,
        runner_instance_id: &str,
        turn_attributions: &mut Vec<DiscussionTurnAttributionWire>,
        repaired_envelopes: &mut HashMap<u32, ParticipantTurnEnvelope>,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let mut indices = resume.rerun;
        if !resume.fresh.is_empty() {
            let start_idx = record.response.steps.len();
            let (steps, attrs) = build_debater_phase_steps(
                debaters,
                &resume.fresh,
                start_idx,
                &run,
                &baseline.baseline_id,
            );
            if !steps.is_empty() {
                if !self
                    .append_multi_party_steps_fenced(
                        session_id, record, &steps, &attrs, run.phase, budget, control, channel,
                    )
                    .await
                {
                    return false;
                }
                indices.extend(start_idx..start_idx + steps.len());
            }
        }
        if indices.is_empty() {
            return true;
        }
        let previous_turns = record.response.turns.clone();
        Box::pin(self.execute_multi_party_parallel_batch(
            session_id,
            record,
            spec,
            budget,
            baseline,
            run.phase,
            run.phase_id,
            &indices,
            questions_by_participant,
            &previous_turns,
            run.use_closing_reserve,
            run.mandatory_future_core_calls,
            run.max_concurrency,
            harness,
            process_runner,
            runner_client,
            runner_instance_id,
            turn_attributions,
            repaired_envelopes,
            control,
            channel,
        ))
        .await
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn execute_multi_party_parallel_batch(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        spec: &DiscussionSpecWire,
        budget: &mut DiscussionBudgetStateWire,
        baseline: &DiscussionInputBaselineWire,
        phase: DiscussionPhaseKind,
        phase_id: &str,
        step_indices: &[usize],
        questions_by_participant: &HashMap<String, Vec<String>>,
        previous_turns_snapshot: &[DiscussionTurnWire],
        use_closing_reserve: bool,
        mandatory_future_core_calls: u32,
        max_concurrency: usize,
        harness: &DiscussionHarnessResponse,
        process_runner: &LocalProcessRunner,
        runner_client: &RunnerHttpClient,
        runner_instance_id: &str,
        turn_attributions: &mut Vec<DiscussionTurnAttributionWire>,
        repaired_envelopes: &mut HashMap<u32, ParticipantTurnEnvelope>,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let sem = Arc::new(Semaphore::new(max_concurrency));
        let mut prepared_seats = Vec::with_capacity(step_indices.len());
        let record_snapshot = record.clone();
        // Calls reserved below are only spent once dispatched; a pause before dispatch persists
        // the pre-batch budget so undispatched seats are not charged.
        let budget_before_batch = budget.clone();

        for &step_idx in step_indices {
            let consumed = if use_closing_reserve {
                budget.consume_closing_call()
            } else {
                budget.consume_optional_general_call(
                    mandatory_future_core_calls,
                    false,
                    false,
                    false,
                )
            };
            if !consumed {
                self.pause_multi_party_review_required(
                    session_id,
                    record,
                    "budget_waiting",
                    "할당된 호출 예산 한도에 도달해 추가 실행을 중단했습니다.",
                    &budget_before_batch,
                    turn_attributions,
                    control,
                    channel,
                )
                .await;
                return false;
            }
            let Some(step) = record_snapshot.response.steps.get(step_idx).cloned() else {
                continue;
            };
            let Some(step_id) = record_snapshot.step_ids.get(step_idx).cloned() else {
                continue;
            };
            let Some(attr) = record_snapshot
                .response
                .step_attributions
                .iter()
                .find(|a| a.step_index == step_idx)
                .cloned()
            else {
                continue;
            };
            let Some(participant) = spec.participant(&attr.participant_id).cloned() else {
                continue;
            };
            let assigned_questions = questions_by_participant
                .get(&participant.participant_id)
                .cloned()
                .unwrap_or_default();
            let preflight_skills = scoped_skills_for_speaking_seat(
                &record_snapshot,
                Some(&participant.participant_id),
                None,
            );
            // Fail-closed preflight check on mandatory context budget BEFORE dispatching assistants or turns.
            let preflight = assemble_multi_party_prompt_with_bundle(
                &MultiPartyPromptInput {
                    spec,
                    participant: &participant,
                    phase,
                    phase_id,
                    goal: &record_snapshot.response.goal,
                    baseline,
                    issues: &record_snapshot.response.issues,
                    resolution_drafts: &record_snapshot.response.resolution_drafts,
                    assigned_questions: &assigned_questions,
                    skill_instructions: &preflight_skills,
                    previous_turns: previous_turns_snapshot,
                    turn_attributions,
                    assistant_briefs: &[],
                    plan_assignee_cap: None,
                    prior_epoch: None,
                },
                record_snapshot.frozen_prompt_bundle(),
            );
            if matches!(
                preflight,
                MultiPartyPromptAssembly::ContextLimitExceeded { .. }
            ) {
                self.pause_multi_party_review_required(
                    session_id,
                    record,
                    "context_limit_exceeded",
                    "필수 문맥(전원 1단계 핵심 주장·반증 및 활성 쟁점)이 상한을 초과해 일시정지했습니다.",
                    &budget_before_batch,
                    turn_attributions,
                    control,
                    channel,
                )
                .await;
                return false;
            }
            prepared_seats.push((step, step_id, participant, assigned_questions));
        }

        // Persist reserved core debater calls into SQLite BEFORE spawning parallel assistants/turns
        // so concurrent assistant reservations see the exact remaining optional budget (`AC10`).
        let _ = self
            .persist_patch_fenced(
                record,
                MultiPartyStatePatch {
                    current_phase: Some(phase),
                    current_baseline: Some(baseline.clone()),
                    budget: Some(budget.clone()),
                    ..MultiPartyStatePatch::default()
                },
                channel,
            )
            .await;

        let record_snapshot = record.clone();
        let turns_snapshot_vec = previous_turns_snapshot.to_vec();
        let turn_attrs_snapshot = turn_attributions.clone();
        let mut join_handles = Vec::with_capacity(prepared_seats.len());

        for (step, step_id, participant, assigned_questions) in prepared_seats {
            let active_step = DiscussionActiveStepWire {
                step_index: step.step_index,
                role: step.role,
                model: participant.model_id.clone(),
                label: step.short_label.clone(),
                title: step.title.clone(),
                round: step.round,
                participant_id: Some(participant.participant_id.clone()),
                phase_id: Some(phase_id.to_owned()),
            };
            let _ = self
                .mark_step_running_fenced(record, &step_id, Some(&active_step), channel)
                .await;

            let seat_wire = DiscussionSeatSpecWire {
                id: participant.model_id.clone(),
                label: Some(participant.display_name.clone()),
                provider: participant.provider,
                model_id: participant.model_id.clone(),
                effect: participant.effect.clone(),
                attached_skills: participant.attached_skills.clone(),
                assistant_count: participant.assistant_count,
                assistant: participant.assistant.clone(),
            };
            let manager = self.clone();
            let runner_client_c = runner_client.clone();
            let process_runner_c = process_runner.clone();
            let harness_c = harness.clone();
            let rec_c = record_snapshot.clone();
            let spec_c = spec.clone();
            let baseline_c = baseline.clone();
            let phase_id_c = phase_id.to_owned();
            let prev_turns_c = turns_snapshot_vec.clone();
            let turn_attrs_c = turn_attrs_snapshot.clone();
            let runner_inst_c = runner_instance_id.to_owned();
            let control_c = Arc::clone(control);
            let channel_c = Arc::clone(channel);
            let sem_c = Arc::clone(&sem);
            let retry_floor = (!use_closing_reserve).then_some(mandatory_future_core_calls);
            let handle_step_id = step_id.clone();

            join_handles.push((
                handle_step_id,
                AbortOnDropHandle::new(tokio::spawn(async move {
                    #[cfg(any(test, feature = "test-support"))]
                    manager.panic_at_test_fault(&format!(
                        "panic:parallel_seat:{}",
                        participant.participant_id
                    ));
                    // Stage 1: Backstage scouts run BEFORE acquiring the parent debater permit so a
                    // parent never holds a concurrency slot while awaiting its own scouts (`AC10`).
                    let private_briefs = match manager
                        .run_multiparty_seat_assistants(
                            &runner_client_c,
                            &process_runner_c,
                            &harness_c,
                            &rec_c,
                            &spec_c,
                            &participant,
                            phase,
                            &phase_id_c,
                            &baseline_c,
                            &step_id,
                            &active_step,
                            &assigned_questions,
                            &prev_turns_c,
                            &turn_attrs_c,
                            mandatory_future_core_calls,
                            &sem_c,
                            &control_c,
                            &channel_c,
                        )
                        .await
                    {
                        Ok(briefs) => briefs,
                        Err(BackstageScoutAbort::Cancelled) => {
                            return (
                                step,
                                step_id,
                                participant,
                                active_step,
                                StepRunOutcome::Cancelled,
                            );
                        }
                    };

                    let speaking_skills = scoped_skills_for_speaking_seat(
                        &rec_c,
                        Some(&participant.participant_id),
                        None,
                    );
                    let prompt = match assemble_multi_party_prompt_with_bundle(
                        &MultiPartyPromptInput {
                            spec: &spec_c,
                            participant: &participant,
                            phase,
                            phase_id: &phase_id_c,
                            goal: &rec_c.response.goal,
                            baseline: &baseline_c,
                            issues: &rec_c.response.issues,
                            resolution_drafts: &rec_c.response.resolution_drafts,
                            assigned_questions: &assigned_questions,
                            skill_instructions: &speaking_skills,
                            previous_turns: &prev_turns_c,
                            turn_attributions: &turn_attrs_c,
                            assistant_briefs: &private_briefs,
                            plan_assignee_cap: None,
                            prior_epoch: None,
                        },
                        rec_c.frozen_prompt_bundle(),
                    ) {
                        MultiPartyPromptAssembly::Ready { prompt, .. } => prompt,
                        MultiPartyPromptAssembly::ContextLimitExceeded { .. } => {
                            return (
                                step,
                                step_id,
                                participant,
                                active_step,
                                StepRunOutcome::Failed(Box::new(TurnFailureDetail {
                                    message: "필수 문맥 상한 초과".to_owned(),
                                    partial_reply: None,
                                    partial_reasoning: None,
                                    run_id: format!("disc-ctx-{}", Uuid::now_v7()),
                                    events: Vec::new(),
                                    latency_ms: 0,
                                })),
                            );
                        }
                    };

                    // Stage 2: Acquire 1 bounded concurrency slot for the debater turn itself.
                    let Ok(_permit) = sem_c.acquire_owned().await else {
                        return (
                            step,
                            step_id,
                            participant,
                            active_step,
                            StepRunOutcome::Cancelled,
                        );
                    };
                    let outcome = manager
                        .execute_step_with_retry_budgeted(
                            &runner_client_c,
                            &process_runner_c,
                            &harness_c,
                            &rec_c,
                            &step,
                            &step_id,
                            &runner_inst_c,
                            &seat_wire,
                            &active_step,
                            prompt,
                            retry_floor,
                            &control_c,
                            &channel_c,
                        )
                        .await;
                    (step, step_id, participant, active_step, outcome)
                })),
            ));
        }

        let mut failures: Vec<DiscussionParticipantFailureWire> = Vec::new();
        let mut new_final_stances: Vec<DiscussionFinalStanceWire> =
            record.response.final_stances.clone();
        let mut cancelled = false;
        let mut fence_lost = false;
        let mut worker_panicked = false;
        let mut panicked_step_ids: Vec<StepIdentity> = Vec::new();
        let mut quota_role: Option<DiscussionParticipantRole> = None;

        for (handle_step_id, handle) in join_handles {
            let Ok((step, step_id, participant, active_step, outcome)) = handle.await else {
                worker_panicked = true;
                panicked_step_ids.push(handle_step_id);
                continue;
            };
            if phase == DiscussionPhaseKind::Phase4FinalStance {
                // A failed replacement response cannot inherit an earlier support.
                new_final_stances
                    .retain(|stance| stance.participant_id != participant.participant_id);
            }
            match outcome {
                StepRunOutcome::Completed(mut completed) => {
                    let max_committed_seq = previous_turns_snapshot
                        .iter()
                        .map(|t| t.turn_seq)
                        .max()
                        .unwrap_or(0);
                    let parse_reply = |reply: &str| -> Result<_, super::prompt::TrailerParseError> {
                        let (prose, envelope) = parse_participant_turn_envelope(reply)?;
                        validate_participant_turn_in_context(
                            &envelope,
                            phase,
                            session_id,
                            &record_snapshot.response.issues,
                            &record_snapshot.response.resolution_drafts,
                            max_committed_seq,
                        )?;
                        Ok((prose, envelope))
                    };
                    let mut repaired = false;
                    let parsed = match parse_reply(&completed.reply) {
                        Ok(ok) => Ok(ok),
                        Err(err) => {
                            // AC10, AC22: At most 1 bounded format-repair call within optional general
                            // budget (atomically checked against SQLite so Closing/Draft reserves are untouched).
                            let fence_rep = record.run_fence();
                            let now_rep = current_millis();
                            let repair_budget = self
                                .with_store(move |store| {
                                    Ok(store.try_consume_optional_call_fenced(
                                        &fence_rep,
                                        mandatory_future_core_calls,
                                        false,
                                        true,
                                        now_rep,
                                    )?)
                                })
                                .await;
                            if let Ok(Some(updated_budget)) = repair_budget {
                                *budget = updated_budget;
                                let repair_prompt = build_format_repair_prompt(
                                    phase,
                                    &participant.participant_id,
                                    &completed.reply,
                                    &err.to_string(),
                                );
                                let seat_wire = DiscussionSeatSpecWire {
                                    id: participant.model_id.clone(),
                                    label: Some(participant.display_name.clone()),
                                    provider: participant.provider,
                                    model_id: participant.model_id.clone(),
                                    effect: participant.effect.clone(),
                                    attached_skills: Vec::new(),
                                    assistant_count: 0,
                                    assistant: None,
                                };
                                let _repair_permit = Arc::clone(&sem).acquire_owned().await.ok();
                                if let Some(repaired_reply) = self
                                    .run_single_repair_call(
                                        runner_client,
                                        process_runner,
                                        harness,
                                        record,
                                        &seat_wire,
                                        &active_step,
                                        repair_prompt,
                                        control,
                                        channel,
                                    )
                                    .await
                                {
                                    // Persist the repaired text only when it validates, so a
                                    // reload re-parses exactly what this run accepted; a failed
                                    // repair keeps the original reply as the transcript record.
                                    match parse_reply(&repaired_reply) {
                                        Ok(ok) => {
                                            completed.reply = repaired_reply;
                                            repaired = true;
                                            Ok(ok)
                                        }
                                        Err(repair_err) => Err(repair_err),
                                    }
                                } else {
                                    Err(err)
                                }
                            } else {
                                Err(err)
                            }
                        }
                    };

                    let (prose_text, envelope_valid, parsed_envelope) = match parsed {
                        Ok((prose, env)) => (Some(prose), true, Some(env)),
                        Err(err) => {
                            let surfaced = bounded_error_text(&err.to_string());
                            warn!(
                                session_id,
                                phase_id,
                                participant_id = %participant.participant_id,
                                error = %surfaced,
                                "multi-party participant envelope rejected"
                            );
                            failures.push(DiscussionParticipantFailureWire {
                                participant_id: participant.participant_id.clone(),
                                step_id: step_id.0.clone(),
                                phase_id: Some(phase_id.to_owned()),
                                required: true,
                                reason_code: "envelope_parse_failed".to_owned(),
                                message: surfaced,
                                retryable: true,
                                quota_exhausted: false,
                                failed_at_ms: current_millis(),
                            });
                            (None, false, None)
                        }
                    };

                    let fence = record.run_fence();
                    let turn_now = current_millis();
                    let role = DiscussionRole::from(step.role);
                    let model_id = participant.model_id.clone();
                    let label = step.short_label.clone();
                    let round = step.round;
                    let is_steering = step.is_steering;
                    let commit_res = self
                        .with_store(move |store| {
                            let turn = NewTurnRecord {
                                role,
                                model: &model_id,
                                text: &completed.reply,
                                reasoning_summary: completed.reasoning_summary.as_deref(),
                                job_id: &completed.run_id,
                                round_index: round,
                                step_label: Some(&label),
                                is_steering,
                                events: &completed.events,
                                latency_ms: Some(completed.latency_ms),
                                created_at_ms: turn_now,
                            };
                            Ok(store.commit_step_attempts(
                                &fence,
                                &[FencedTurnCommit {
                                    attempt: &completed.attempt,
                                    turn,
                                }],
                                turn_now,
                            )?)
                        })
                        .await;
                    if let Ok(AttemptMutationOutcome::Applied(updated)) = commit_res {
                        let committed_turn_seq =
                            updated.response.turns.last().map_or(0, |t| t.turn_seq);
                        *record = *updated;
                        turn_attributions.push(DiscussionTurnAttributionWire {
                            turn_seq: committed_turn_seq,
                            participant_id: participant.participant_id.clone(),
                            step_id: Some(step_id.0.clone()),
                            phase_id: Some(phase_id.to_owned()),
                            baseline_id: Some(baseline.baseline_id.clone()),
                            legacy_triad: false,
                            envelope_valid,
                            prose_text,
                            format_repaired: repaired,
                        });
                        if let Some(env) = parsed_envelope {
                            if phase == DiscussionPhaseKind::Phase4FinalStance {
                                for st in &env.final_stances {
                                    new_final_stances.push(DiscussionFinalStanceWire {
                                        participant_id: participant.participant_id.clone(),
                                        issue_id: st.issue_id.clone(),
                                        draft_revision: st.revision,
                                        stance: st.stance,
                                        condition_or_reason: st.condition_or_reason.clone(),
                                        changed_from_opening: st.changed_from_opening.clone(),
                                        turn_seq: Some(committed_turn_seq),
                                    });
                                }
                            }
                            if repaired {
                                repaired_envelopes.insert(committed_turn_seq, env);
                            }
                        }
                    } else {
                        fence_lost = true;
                    }
                }
                StepRunOutcome::QuotaExhausted(fail) => {
                    quota_role = Some(step.role);
                    failures.push(DiscussionParticipantFailureWire {
                        participant_id: participant.participant_id.clone(),
                        step_id: step_id.0.clone(),
                        phase_id: Some(phase_id.to_owned()),
                        required: true,
                        reason_code: "quota_exhausted".to_owned(),
                        message: fail.message,
                        retryable: false,
                        quota_exhausted: true,
                        failed_at_ms: current_millis(),
                    });
                }
                StepRunOutcome::Failed(fail) => {
                    failures.push(DiscussionParticipantFailureWire {
                        participant_id: participant.participant_id.clone(),
                        step_id: step_id.0.clone(),
                        phase_id: Some(phase_id.to_owned()),
                        required: true,
                        reason_code: "execution_failed".to_owned(),
                        message: fail.message,
                        retryable: true,
                        quota_exhausted: false,
                        failed_at_ms: current_millis(),
                    });
                }
                StepRunOutcome::Cancelled => cancelled = true,
                StepRunOutcome::FenceLost => fence_lost = true,
            }
        }

        if fence_lost {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        }
        if cancelled {
            self.finalize_aborted(
                session_id,
                record,
                "사용자가 토론을 중지했어요.",
                true,
                control,
                channel,
            )
            .await;
            return false;
        }

        // Sync in-memory `budget` and `assistant_receipts` from SQLite so concurrent assistant and
        // retry reservations made inside spawned tasks are never overwritten (`AC10`, `AC11`).
        let sid_sync = session_id.to_owned();
        if let Ok(Some(fresh)) = self
            .with_store(move |store| Ok(store.get_session(&sid_sync)?))
            .await
        {
            if let Some(fresh_budget) = fresh.response.budget.clone() {
                *budget = fresh_budget;
            }
            record.response.assistant_receipts = fresh.response.assistant_receipts;
        }

        // If a parallel seat panicked before registering any attempt row in SQLite for this
        // generation, it was certainly never dispatched to the Runner; refund its pre-deducted
        // call before persisting so resume is not stranded with phantom budget consumption.
        // Seats that panicked after attempt registration remain billed (fail-closed on query error).
        if !panicked_step_ids.is_empty() {
            let fence = record.run_fence();
            if let Ok(unregistered_count) = self
                .with_store(move |store| {
                    let mut count = 0_usize;
                    for panicked_step_id in &panicked_step_ids {
                        if !store.has_step_attempt_in_generation(&fence, panicked_step_id)? {
                            count += 1;
                        }
                    }
                    Ok(count)
                })
                .await
            {
                for _ in 0..unregistered_count {
                    if use_closing_reserve {
                        budget.refund_closing_call();
                    } else {
                        budget.refund_general_call();
                    }
                }
            }
        }

        let _ = self
            .persist_patch_fenced(
                record,
                MultiPartyStatePatch {
                    current_phase: Some(phase),
                    current_baseline: Some(baseline.clone()),
                    budget: Some(budget.clone()),
                    final_stances: Some(new_final_stances),
                    turn_attributions: Some(turn_attributions.clone()),
                    ..MultiPartyStatePatch::default()
                },
                channel,
            )
            .await;

        if worker_panicked {
            return false;
        }

        // AC17: Preserve ALL concurrent participant failures and pause in `needs_response`
        // (except in Phase 4 where failed seats are recorded as NoResponse in 4-axis outcome per AC04).
        if !failures.is_empty() && phase != DiscussionPhaseKind::Phase4FinalStance {
            let fence = record.run_fence();
            let now_ms = current_millis();
            let msg = format!(
                "{}명의 필수 참가자 응답이 실패해 일시정지했습니다. (일시정지 — 응답 필요)",
                failures.len()
            );
            let failures_clone = failures.clone();
            let msg_clone = msg.clone();
            let pause_patch = MultiPartyStatePatch {
                budget: Some(budget.clone()),
                turn_attributions: Some(turn_attributions.clone()),
                ..MultiPartyStatePatch::default()
            };
            #[cfg(any(test, feature = "test-support"))]
            let fail_pause = self.test_fault_active("fail:participant_pause");
            #[cfg(not(any(test, feature = "test-support")))]
            let fail_pause = false;
            let pause_result = if fail_pause {
                Err(DiscussionError::Unavailable)
            } else {
                self.with_store(move |store| {
                    Ok(store.record_participant_failures_and_pause(
                        &fence,
                        &failures_clone,
                        "needs_response",
                        &msg_clone,
                        quota_role,
                        Some(&pause_patch),
                        now_ms,
                    )?)
                })
                .await
            };
            if let Ok(Some(updated)) = pause_result {
                *record = updated;
                let snapshot = self
                    .overlay_runtime_fields(record.response.clone(), Some(record.run_generation));
                channel.publish_snapshot(snapshot.clone());
                channel.publish_done(DiscussionStreamDoneWire {
                    session_id: session_id.to_owned(),
                    revision: snapshot.revision,
                    status: snapshot.status,
                });
                self.cleanup_active(session_id, &record.run_fence());
            }
            return false;
        } else if !failures.is_empty() {
            // Phase 4: a failed seat counts as NoResponse (AC04). Close its step as `Failed` so the
            // finished pipeline can finalize instead of keeping a phantom `Running` step.
            for failure in &failures {
                let fence = record.run_fence();
                let step_id = StepIdentity(failure.step_id.clone());
                let now_ms = current_millis();
                if let Ok(AttemptMutationOutcome::Applied(updated)) = self
                    .with_store(move |store| Ok(store.mark_step_failed(&fence, &step_id, now_ms)?))
                    .await
                {
                    *record = *updated;
                }
            }
            let mut merged_failures = record.response.participant_failures.clone();
            merged_failures.extend(failures);
            let _ = self
                .persist_patch_fenced(
                    record,
                    MultiPartyStatePatch {
                        participant_failures: Some(merged_failures),
                        ..MultiPartyStatePatch::default()
                    },
                    channel,
                )
                .await;
        }

        true
    }

    /// Run one moderator structured phase step (`step_index`, appended or re-run on resume).
    ///
    /// `validate` is the single parse-and-validate authority for the phase: it decides both whether
    /// the bounded format-repair call is spent (parse OR context-validation failure, `AC22`) and the
    /// value handed back to the caller, so the caller never re-parses a reply that could disagree.
    /// Returns `Some(value)` with the turn committed and its attribution pushed in memory (the caller
    /// persists it with the phase state). Every other outcome pauses/terminates the run here with
    /// budget and attributions persisted.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn execute_moderator_structured_phase<T, V>(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        spec: &DiscussionSpecWire,
        moderator: &DiscussionParticipantSpecWire,
        budget: &mut DiscussionBudgetStateWire,
        baseline: &DiscussionInputBaselineWire,
        phase: DiscussionPhaseKind,
        phase_id: &str,
        step_index: usize,
        use_closing_reserve: bool,
        plan_assignee_cap: Option<u32>,
        harness: &DiscussionHarnessResponse,
        process_runner: &LocalProcessRunner,
        runner_client: &RunnerHttpClient,
        runner_instance_id: &str,
        turn_attributions: &mut Vec<DiscussionTurnAttributionWire>,
        validate: V,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> Option<T>
    where
        V: Fn(&str) -> Result<(String, T), String>,
    {
        let budget_before_call = budget.clone();
        let consumed = if use_closing_reserve {
            budget.consume_closing_call()
        } else {
            budget.consume_general_call(false, false, false)
        };
        if !consumed {
            self.pause_multi_party_review_required(
                session_id,
                record,
                "budget_waiting",
                "호출 예산 한도에 도달해 중재자 단계를 실행하지 못했습니다.",
                budget,
                turn_attributions,
                control,
                channel,
            )
            .await;
            return None;
        }
        let (Some(step), Some(step_id)) = (
            record.response.steps.get(step_index).cloned(),
            record.step_ids.get(step_index).cloned(),
        ) else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return None;
        };
        let moderator_skills =
            scoped_skills_for_speaking_seat(record, Some(&moderator.participant_id), None);
        let prompt = match assemble_multi_party_prompt_with_bundle(
            &MultiPartyPromptInput {
                spec,
                participant: moderator,
                phase,
                phase_id,
                goal: &record.response.goal,
                baseline,
                issues: &record.response.issues,
                resolution_drafts: &record.response.resolution_drafts,
                assigned_questions: &[],
                skill_instructions: &moderator_skills,
                previous_turns: &record.response.turns,
                turn_attributions,
                assistant_briefs: &[],
                plan_assignee_cap,
                prior_epoch: record.response.epoch_archives.last(),
            },
            record.frozen_prompt_bundle(),
        ) {
            MultiPartyPromptAssembly::Ready { prompt, .. } => prompt,
            MultiPartyPromptAssembly::ContextLimitExceeded { .. } => {
                // Nothing was dispatched: persist the pre-call budget.
                self.pause_multi_party_review_required(
                    session_id,
                    record,
                    "context_limit_exceeded",
                    "필수 문맥이 상한을 초과해 일시정지했습니다.",
                    &budget_before_call,
                    turn_attributions,
                    control,
                    channel,
                )
                .await;
                return None;
            }
        };
        let active_step = DiscussionActiveStepWire {
            step_index: step.step_index,
            role: step.role,
            model: moderator.model_id.clone(),
            label: step.short_label.clone(),
            title: step.title.clone(),
            round: step.round,
            participant_id: Some(moderator.participant_id.clone()),
            phase_id: Some(phase_id.to_owned()),
        };
        if !self
            .mark_step_running_fenced(record, &step_id, Some(&active_step), channel)
            .await
        {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return None;
        }
        let seat_wire = DiscussionSeatSpecWire {
            id: moderator.model_id.clone(),
            label: Some(moderator.display_name.clone()),
            provider: moderator.provider,
            model_id: moderator.model_id.clone(),
            effect: moderator.effect.clone(),
            attached_skills: moderator.attached_skills.clone(),
            assistant_count: 0,
            assistant: None,
        };
        let outcome = self
            .execute_step_with_retry(
                runner_client,
                process_runner,
                harness,
                record,
                &step,
                &step_id,
                runner_instance_id,
                &seat_wire,
                &active_step,
                prompt,
                control,
                channel,
            )
            .await;

        let mut completed = match outcome {
            StepRunOutcome::Completed(c) => *c,
            StepRunOutcome::Cancelled => {
                let _ = self
                    .persist_patch_fenced(
                        record,
                        MultiPartyStatePatch {
                            budget: Some(budget.clone()),
                            turn_attributions: Some(turn_attributions.clone()),
                            ..MultiPartyStatePatch::default()
                        },
                        channel,
                    )
                    .await;
                self.finalize_aborted(
                    session_id,
                    record,
                    "사용자가 토론을 중지했어요.",
                    true,
                    control,
                    channel,
                )
                .await;
                return None;
            }
            StepRunOutcome::FenceLost => {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                return None;
            }
            StepRunOutcome::QuotaExhausted(fail) | StepRunOutcome::Failed(fail) => {
                let fence = record.run_fence();
                let now_ms = current_millis();
                let message = bounded_error_text(&fail.message);
                warn!(
                    session_id,
                    phase_id,
                    error = %message,
                    "multi-party moderator step failed"
                );
                let failure = DiscussionParticipantFailureWire {
                    participant_id: moderator.participant_id.clone(),
                    step_id: step_id.0.clone(),
                    phase_id: Some(phase_id.to_owned()),
                    required: true,
                    reason_code: "moderator_failed".to_owned(),
                    message: message.clone(),
                    retryable: true,
                    quota_exhausted: false,
                    failed_at_ms: now_ms,
                };
                let pause_patch = MultiPartyStatePatch {
                    budget: Some(budget.clone()),
                    turn_attributions: Some(turn_attributions.clone()),
                    ..MultiPartyStatePatch::default()
                };
                #[cfg(any(test, feature = "test-support"))]
                if self.test_fault_active("fail:participant_pause") {
                    return None;
                }
                if let Ok(Some(updated)) = self
                    .with_store(move |store| {
                        Ok(store.record_participant_failures_and_pause(
                            &fence,
                            &[failure],
                            "needs_response",
                            &message,
                            Some(DiscussionParticipantRole::Moderator),
                            Some(&pause_patch),
                            now_ms,
                        )?)
                    })
                    .await
                {
                    *record = updated;
                    let snapshot = self.overlay_runtime_fields(
                        record.response.clone(),
                        Some(record.run_generation),
                    );
                    channel.publish_snapshot(snapshot.clone());
                    channel.publish_done(DiscussionStreamDoneWire {
                        session_id: session_id.to_owned(),
                        revision: snapshot.revision,
                        status: snapshot.status,
                    });
                    self.cleanup_active(session_id, &record.run_fence());
                }
                return None;
            }
        };

        // AC22: Validate the structured trailer (parse + context); at most 1 bounded repair call.
        let mut repaired = false;
        let validated = match validate(&completed.reply) {
            Ok(ok) => Ok(ok),
            Err(first_err) => {
                warn!(
                    session_id,
                    phase_id,
                    error = %bounded_error_text(&first_err),
                    "multi-party moderator envelope rejected; trying bounded format repair"
                );
                let repair_allowed = if phase == DiscussionPhaseKind::Phase2IssueStructuring {
                    // Preserve Phase 3.5 Draft Reserve (1) and Closing Reserve (N+1) (`AC10`, `AC23`).
                    budget.consume_optional_general_call(0, false, false, true)
                } else {
                    budget.consume_general_call(false, false, true)
                };
                if repair_allowed {
                    let repair_prompt = build_format_repair_prompt(
                        phase,
                        &moderator.participant_id,
                        &completed.reply,
                        &first_err,
                    );
                    match self
                        .run_single_repair_call(
                            runner_client,
                            process_runner,
                            harness,
                            record,
                            &seat_wire,
                            &active_step,
                            repair_prompt,
                            control,
                            channel,
                        )
                        .await
                    {
                        Some(repaired_reply) => match validate(&repaired_reply) {
                            Ok(ok) => {
                                completed.reply = repaired_reply;
                                repaired = true;
                                Ok(ok)
                            }
                            Err(repair_err) => {
                                Err(format!("{first_err} (형식 보정 후에도 실패: {repair_err})"))
                            }
                        },
                        None => Err(format!("{first_err} (형식 보정 호출 실패)")),
                    }
                } else {
                    Err(format!("{first_err} (형식 보정 예산 없음)"))
                }
            }
        };
        let (prose_text, value, failure_text) = match validated {
            Ok((prose, value)) => (Some(prose), Some(value), None),
            Err(err) => (None, None, Some(bounded_error_text(&err))),
        };

        let fence = record.run_fence();
        let turn_now = current_millis();
        let model_id = moderator.model_id.clone();
        let label = step.short_label.clone();
        let round = step.round;
        let commit_res = self
            .with_store(move |store| {
                let turn = NewTurnRecord {
                    role: DiscussionRole::Moderator,
                    model: &model_id,
                    text: &completed.reply,
                    reasoning_summary: completed.reasoning_summary.as_deref(),
                    job_id: &completed.run_id,
                    round_index: round,
                    step_label: Some(&label),
                    is_steering: false,
                    events: &completed.events,
                    latency_ms: Some(completed.latency_ms),
                    created_at_ms: turn_now,
                };
                Ok(store.commit_step_attempts(
                    &fence,
                    &[FencedTurnCommit {
                        attempt: &completed.attempt,
                        turn,
                    }],
                    turn_now,
                )?)
            })
            .await;
        let Ok(AttemptMutationOutcome::Applied(updated)) = commit_res else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return None;
        };
        let seq = updated.response.turns.last().map_or(0, |t| t.turn_seq);
        *record = *updated;
        turn_attributions.push(DiscussionTurnAttributionWire {
            turn_seq: seq,
            participant_id: moderator.participant_id.clone(),
            step_id: Some(step_id.0),
            phase_id: Some(phase_id.to_owned()),
            baseline_id: Some(baseline.baseline_id.clone()),
            legacy_triad: false,
            envelope_valid: value.is_some(),
            prose_text,
            format_repaired: repaired,
        });
        if let Some(err) = failure_text {
            let label = match phase {
                DiscussionPhaseKind::Phase2IssueStructuring => "2단계 중재자 정형 PhasePlan",
                DiscussionPhaseKind::Phase35ResolutionDraft => {
                    "3.5단계 잠정 결론안(ResolutionDraft) 정형 블록"
                }
                DiscussionPhaseKind::Phase5Synthesis => "5단계 최종 종합 정형 블록",
                _ => "중재자 정형 블록",
            };
            self.pause_multi_party_review_required(
                session_id,
                record,
                "review_required",
                &format!("{label} 검증에 실패해 일시정지했습니다: {err}"),
                budget,
                turn_attributions,
                control,
                channel,
            )
            .await;
            return None;
        }
        value
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_single_repair_call(
        &self,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        seat: &DiscussionSeatSpecWire,
        active_step: &DiscussionActiveStepWire,
        repair_prompt: String,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> Option<String> {
        let binary_override = resolve_binary_override(process_runner, seat.provider);
        let timeout_ms = u64::try_from(
            harness
                .timeouts
                .turn_timeout_for(&seat.effect, false)
                .as_millis(),
        )
        .unwrap_or(900_000);
        let (effective_cwd, _) =
            resolve_execution_cwd(&self.data_root, record.response.workspace_path.as_deref());
        let cli_request = CliRunRequest {
            run_id: format!("disc-repair-{}", Uuid::now_v7()),
            provider: seat.provider,
            binary_override,
            model_id: seat.model_id.clone(),
            effect: seat.effect.clone(),
            workspace_path: effective_cwd,
            approval_mode: RunnerApprovalMode::ReadOnly,
            enable_web_search: false,
            prompt: repair_prompt,
            image_paths: record.response.image_paths.clone(),
            timeout_ms: Some(timeout_ms),
            env_context: RunnerEnvContext::default(),
        };
        let repair_run_id = cli_request.run_id.clone();
        let session_id = record.response.session_id.as_str();
        // Register before dispatch (like backstage scouts) so stop/cancel can reap the repair
        // run even if the Runner never emits `started`.
        control.register_run_id(repair_run_id.clone());
        let step_live = Arc::new(Mutex::new(Vec::new()));
        let res = self
            .execute_streaming_turn(
                runner_client,
                &cli_request,
                session_id,
                record.response.revision,
                active_step,
                control,
                &step_live,
                channel,
            )
            .await;
        control.unregister_run_id(&repair_run_id);
        match res {
            TurnExecutionOutcome::Completed(resp)
                if resp.execution_status == CliRunExecutionStatus::Completed =>
            {
                let reply = non_empty_trimmed(resp.reply.as_deref());
                if reply.is_none() {
                    warn!(
                        session_id,
                        run_id = %repair_run_id,
                        "discussion format-repair run completed without a reply"
                    );
                }
                reply
            }
            TurnExecutionOutcome::Completed(resp) => {
                warn!(
                    session_id,
                    run_id = %repair_run_id,
                    execution_status = ?resp.execution_status,
                    error_code = ?resp.error_code,
                    "discussion format-repair run did not complete"
                );
                None
            }
            TurnExecutionOutcome::Failed {
                detail,
                error_code,
                client_error,
            } => {
                warn!(
                    session_id,
                    run_id = %repair_run_id,
                    error_code = ?error_code,
                    client_error = ?client_error,
                    message = %bounded_error_text(&detail.message),
                    "discussion format-repair run failed"
                );
                None
            }
            TurnExecutionOutcome::Cancelled { reaped } => {
                warn!(
                    session_id,
                    run_id = %repair_run_id,
                    reaped,
                    "discussion format-repair run cancelled"
                );
                None
            }
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_multiparty_seat_assistants(
        &self,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        spec: &DiscussionSpecWire,
        participant: &DiscussionParticipantSpecWire,
        phase: DiscussionPhaseKind,
        phase_id: &str,
        baseline: &DiscussionInputBaselineWire,
        step_id: &StepIdentity,
        active_step: &DiscussionActiveStepWire,
        assigned_questions: &[String],
        previous_turns: &[DiscussionTurnWire],
        turn_attributions: &[DiscussionTurnAttributionWire],
        mandatory_future_core_calls: u32,
        sem: &Arc<Semaphore>,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> Result<Vec<AssistantScoutBrief>, BackstageScoutAbort> {
        // Section 4.3, AC08, AC10: Moderator has zero assistants; assistant_count == 0 dispatches 0;
        // Closing phases (Phase 4/5) NEVER run assistants.
        if participant.role != DiscussionSeatRole::Debater || participant.assistant_count == 0 {
            return Ok(Vec::new());
        }
        if !matches!(
            phase,
            DiscussionPhaseKind::Phase1Opening | DiscussionPhaseKind::Phase3CrossReview
        ) {
            return Ok(Vec::new());
        }
        let Some(assistant) = participant.assistant.as_ref() else {
            return Ok(Vec::new());
        };
        if control.cancel.is_cancelled() {
            return Err(BackstageScoutAbort::Cancelled);
        }

        let session_id = record.response.session_id.as_str();
        let revision = record.response.revision;
        let fence = record.run_fence();
        let total = participant
            .assistant_count
            .min(MAX_DISCUSSION_ASSISTANTS_PER_SEAT);

        // In Phase 3, skip automatic scouting when no questions are assigned to this seat (`4.3`).
        if phase == DiscussionPhaseKind::Phase3CrossReview && assigned_questions.is_empty() {
            let skip_receipt = DiscussionAssistantReceiptWire {
                receipt_id: format!(
                    "asst-skip-{}-{}-{}",
                    participant.participant_id,
                    step_id.0,
                    Uuid::now_v7()
                ),
                participant_id: participant.participant_id.clone(),
                phase_id: phase_id.to_owned(),
                step_id: step_id.0.clone(),
                assistant_index: 1,
                assistant_total: total,
                provider: assistant.provider,
                model_id: assistant.model_id.clone(),
                status: DiscussionAssistantRunStatus::Skipped,
                reason_code: Some("no_questions_assigned".to_owned()),
                input_sha256: baseline.goal_sha256.clone(),
                budget_settled: true,
                latency_ms: None,
                updated_at_ms: current_millis(),
            };
            let fence_skip = fence.clone();
            let now_ms = skip_receipt.updated_at_ms;
            let _ = self
                .with_store(move |store| {
                    Ok(store.record_assistant_skip_fenced(&fence_skip, skip_receipt, now_ms)?)
                })
                .await;
            return Ok(Vec::new());
        }

        let verified_cap = match verify_assistant_runner_capability(
            &self.data_root,
            participant.role == DiscussionSeatRole::Debater,
            assistant,
            record.response.workspace_path.as_deref(),
            participant.reference_scope.as_ref(),
            spec.reference_scope.as_ref(),
            record.response.enable_web_search,
        ) {
            Ok(cap) => cap,
            Err(denial) => {
                for idx in 1..=total {
                    let skip_receipt = DiscussionAssistantReceiptWire {
                        receipt_id: format!(
                            "asst-cap-{}-{}-{idx}-{}",
                            participant.participant_id,
                            step_id.0,
                            Uuid::now_v7()
                        ),
                        participant_id: participant.participant_id.clone(),
                        phase_id: phase_id.to_owned(),
                        step_id: step_id.0.clone(),
                        assistant_index: idx,
                        assistant_total: total,
                        provider: assistant.provider,
                        model_id: assistant.model_id.clone(),
                        status: DiscussionAssistantRunStatus::Skipped,
                        reason_code: Some(denial.reason_code.to_owned()),
                        input_sha256: baseline.goal_sha256.clone(),
                        budget_settled: true,
                        latency_ms: None,
                        updated_at_ms: current_millis(),
                    };
                    let fence_skip = fence.clone();
                    let now_ms = skip_receipt.updated_at_ms;
                    let _ = self
                        .with_store(move |store| {
                            Ok(store.record_assistant_skip_fenced(
                                &fence_skip,
                                skip_receipt,
                                now_ms,
                            )?)
                        })
                        .await;
                }
                publish_assistant_synthetic_event(
                    session_id,
                    revision,
                    active_step,
                    control,
                    channel,
                    format!(
                        "[{} · 조수 {}] 제한 미충족으로 생략 ({})",
                        participant.participant_id, assistant.model_id, denial.reason_code
                    ),
                    None,
                    Some("skipped"),
                );
                return Ok(Vec::new());
            }
        };

        let scout_timeout_ms = compute_scout_timeout_ms(harness, &assistant.effect);
        let binary_override = resolve_binary_override(process_runner, assistant.provider);
        let mut accepted_briefs = Vec::with_capacity(usize::from(total));
        let mut seen_indices = std::collections::HashSet::new();

        // Execute slots under bounded `sem` permits (1 permit per active scout HTTP stream, released
        // immediately on completion so total session concurrency never exceeds `max_concurrency`).
        for idx in 1..=total {
            if control.cancel.is_cancelled() {
                return Err(BackstageScoutAbort::Cancelled);
            }
            let Ok(scout_permit) = sem.clone().acquire_owned().await else {
                return Err(BackstageScoutAbort::Cancelled);
            };
            let focus_slice = assistant_focus_slice(idx, total);
            let scout_skills = scoped_skills_for_assistant_scout(
                record,
                Some(&participant.participant_id),
                assistant,
            );
            let prompt = build_multiparty_assistant_scout_prompt_with_bundle(
                &MultiPartyAssistantScoutPromptInput {
                    harness,
                    participant_id: &participant.participant_id,
                    participant_display_name: &participant.display_name,
                    phase,
                    phase_id,
                    assistant_index: idx,
                    assistant_total: total,
                    focus_slice,
                    goal: &record.response.goal,
                    baseline_id: &baseline.baseline_id,
                    workspace_path: verified_cap.prompt_workspace_path.as_deref(),
                    skill_instructions: &scout_skills,
                    issues: &record.response.issues,
                    assigned_questions,
                    previous_turns,
                    turn_attributions,
                },
                record.frozen_prompt_bundle(),
            );
            let input_material = format!(
                "{session_id}|gen:{}|{phase_id}|{}|{}|{idx}|{}",
                fence.generation, participant.participant_id, step_id.0, prompt
            );
            let input_sha256 = sha256_hex(&input_material);
            let reservation_id = format!(
                "asst-res-{}-{}-{idx}-{}",
                participant.participant_id,
                step_id.0,
                Uuid::now_v7()
            );
            let run_id = format!(
                "disc-mp-assist-{}-{idx}-{}",
                participant.participant_id,
                Uuid::now_v7()
            );
            let now_ms = current_millis();
            let initial_receipt = DiscussionAssistantReceiptWire {
                receipt_id: reservation_id.clone(),
                participant_id: participant.participant_id.clone(),
                phase_id: phase_id.to_owned(),
                step_id: step_id.0.clone(),
                assistant_index: idx,
                assistant_total: total,
                provider: assistant.provider,
                model_id: assistant.model_id.clone(),
                status: DiscussionAssistantRunStatus::Running,
                reason_code: verified_cap.policy_note.map(str::to_owned),
                input_sha256: input_sha256.clone(),
                budget_settled: false,
                latency_ms: None,
                updated_at_ms: now_ms,
            };

            let fence_res = fence.clone();
            let res_id_c = reservation_id.clone();
            let phase_id_c = phase_id.to_owned();
            let pid_c = participant.participant_id.clone();
            let step_id_c = step_id.0.clone();
            let run_id_c = run_id.clone();
            let hash_c = input_sha256.clone();
            let reserve_out = self
                .with_store(move |store| {
                    Ok(store.reserve_assistant_call_fenced(
                        &fence_res,
                        mandatory_future_core_calls,
                        &AssistantAttemptReservationParams {
                            reservation_id: &res_id_c,
                            phase_id: &phase_id_c,
                            participant_id: &pid_c,
                            step_id: &step_id_c,
                            assistant_index: idx,
                            run_id: &run_id_c,
                            input_sha256: &hash_c,
                        },
                        initial_receipt,
                        now_ms,
                    )?)
                })
                .await;

            match reserve_out {
                Ok(AssistantReservationOutcome::Reserved) => {}
                Ok(AssistantReservationOutcome::BudgetSkipped) => {
                    drop(scout_permit);
                    publish_assistant_synthetic_event(
                        session_id,
                        revision,
                        active_step,
                        control,
                        channel,
                        format!(
                            "[{} · 조수 #{idx} · {}] 예산 보호로 생략 (종결·필수 호출 우선)",
                            participant.participant_id, assistant.model_id
                        ),
                        None,
                        Some("skipped"),
                    );
                    continue;
                }
                _ => {
                    drop(scout_permit);
                    return Ok(accepted_briefs);
                }
            }

            let prefix = format!(
                "[{} · 조수 #{idx} · {}] ",
                participant.participant_id, assistant.model_id
            );
            publish_assistant_synthetic_event(
                session_id,
                revision,
                active_step,
                control,
                channel,
                format!("{prefix}백스테이지 조사 중"),
                None,
                Some("started"),
            );

            let cli_request = CliRunRequest {
                run_id: run_id.clone(),
                provider: assistant.provider,
                binary_override: binary_override.clone(),
                model_id: assistant.model_id.clone(),
                effect: assistant.effect.clone(),
                workspace_path: verified_cap.confined_cwd.clone(),
                approval_mode: RunnerApprovalMode::ReadOnly,
                enable_web_search: verified_cap.enable_web_search,
                prompt,
                image_paths: record.response.image_paths.clone(),
                timeout_ms: Some(scout_timeout_ms),
                env_context: RunnerEnvContext::default(),
            };

            let started_at = Instant::now();
            control.register_run_id(run_id.clone());
            let (event_tx, mut event_rx) = mpsc::channel::<RunnerStreamEvent>(64);
            let run_fut = runner_client.stream_run(&cli_request, event_tx);
            tokio::pin!(run_fut);

            let mut was_cancelled = false;
            let mut cancel_confirmed = false;
            let stream_result: Option<Result<CliRunResponse, RunnerClientError>> = loop {
                tokio::select! {
                    () = control.cancel.cancelled() => {
                        was_cancelled = true;
                        if let Ok(Ok(_)) = tokio::time::timeout(
                            RUNNER_CANCEL_TIMEOUT,
                            runner_client.cancel_run(&run_id),
                        )
                        .await
                        {
                            cancel_confirmed = true;
                        }
                        break None;
                    }
                    maybe_ev = event_rx.recv() => {
                        if let Some(ev) = maybe_ev {
                            handle_assistant_stream_event(
                                ev,
                                &prefix,
                                session_id,
                                revision,
                                active_step,
                                control,
                                channel,
                            );
                        }
                    }
                    res = &mut run_fut => {
                        while let Ok(ev) = event_rx.try_recv() {
                            handle_assistant_stream_event(
                                ev,
                                &prefix,
                                session_id,
                                revision,
                                active_step,
                                control,
                                channel,
                            );
                        }
                        break Some(res);
                    }
                }
            };
            control.unregister_run_id(&run_id);
            let latency_ms = elapsed_millis_u64(started_at);
            // Release concurrency permit BEFORE SQLite settlement or next slot (`AC10`).
            drop(scout_permit);

            if was_cancelled || control.cancel.is_cancelled() {
                let reason = if cancel_confirmed {
                    "cancelled_confirmed"
                } else {
                    "cancel_requested"
                };
                let fence_settle = fence.clone();
                let res_id_c = reservation_id.clone();
                let phase_id_c = phase_id.to_owned();
                let pid_c = participant.participant_id.clone();
                let step_id_c = step_id.0.clone();
                let hash_c = input_sha256.clone();
                let settle_ms = current_millis();
                let _ = self
                    .with_store(move |store| {
                        Ok(
                            store.settle_assistant_call_fenced(&AssistantSettlementParams {
                                reservation_id: &res_id_c,
                                expected_fence: &fence_settle,
                                expected_phase_id: &phase_id_c,
                                expected_participant_id: &pid_c,
                                expected_step_id: &step_id_c,
                                expected_assistant_index: idx,
                                expected_input_sha256: &hash_c,
                                final_status: DiscussionAssistantRunStatus::Cancelled,
                                reason_code: Some(reason),
                                has_private_report: false,
                                latency_ms: Some(latency_ms),
                                now_ms: settle_ms,
                            })?,
                        )
                    })
                    .await;
                return Err(BackstageScoutAbort::Cancelled);
            }

            // AC11: Reap/probe Runner via `cancel_run` when transport drops or times out with
            // unknown outcome before settling! Failed/timed-out/unknown calls are settled once
            // (`settled = 1`, `budget_settled = true`) and are NEVER refunded as free.
            let effective_resp: Result<CliRunResponse, String> = match stream_result {
                Some(Ok(resp)) => Ok(resp),
                Some(Err(
                    RunnerClientError::Unavailable
                    | RunnerClientError::Configuration
                    | RunnerClientError::InvalidRequest
                    | RunnerClientError::Rejected { .. },
                )) => Err("no_dispatch_observed".to_owned()),
                Some(Err(err)) => match tokio::time::timeout(
                    RUNNER_CANCEL_TIMEOUT,
                    runner_client.cancel_run(&run_id),
                )
                .await
                {
                    Ok(Ok(cancel_resp)) if cancel_resp.cancelled => {
                        Err("stream_error_reaped".to_owned())
                    }
                    Ok(Ok(_)) => Err("stream_error_not_running".to_owned()),
                    _ => Err(format!("unknown_outcome_after_cancel_probe:{err}")),
                },
                None => Err("cancelled".to_owned()),
            };

            let (final_status, reason_code, clean_report) = match effective_resp {
                Ok(resp) if resp.execution_status == CliRunExecutionStatus::Completed => match resp
                    .reply
                    .as_deref()
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                {
                    Some(text) => (
                        DiscussionAssistantRunStatus::Completed,
                        verified_cap.policy_note.map(str::to_owned),
                        Some(text.to_owned()),
                    ),
                    None => (
                        DiscussionAssistantRunStatus::Failed,
                        Some("empty_reply".to_owned()),
                        None,
                    ),
                },
                Ok(resp) => {
                    let code = resp
                        .error_code
                        .unwrap_or_else(|| "cli_execution_failed".to_owned());
                    (DiscussionAssistantRunStatus::Failed, Some(code), None)
                }
                Err(code) => (DiscussionAssistantRunStatus::Failed, Some(code), None),
            };

            let fence_settle = fence.clone();
            let res_id_c = reservation_id.clone();
            let phase_id_c = phase_id.to_owned();
            let pid_c = participant.participant_id.clone();
            let step_id_c = step_id.0.clone();
            let hash_c = input_sha256.clone();
            let reason_c = reason_code.clone();
            let has_private_report = clean_report.is_some();
            let settle_ms = current_millis();
            let settle_res = self
                .with_store(move |store| {
                    Ok(
                        store.settle_assistant_call_fenced(&AssistantSettlementParams {
                            reservation_id: &res_id_c,
                            expected_fence: &fence_settle,
                            expected_phase_id: &phase_id_c,
                            expected_participant_id: &pid_c,
                            expected_step_id: &step_id_c,
                            expected_assistant_index: idx,
                            expected_input_sha256: &hash_c,
                            final_status,
                            reason_code: reason_c.as_deref(),
                            has_private_report,
                            latency_ms: Some(latency_ms),
                            now_ms: settle_ms,
                        })?,
                    )
                })
                .await;

            match (settle_res, clean_report) {
                (Ok(AssistantSettlementOutcome::AcceptedForPrompt), Some(report))
                    if seen_indices.insert(idx) =>
                {
                    publish_assistant_synthetic_event(
                        session_id,
                        revision,
                        active_step,
                        control,
                        channel,
                        format!("{prefix}조사 완료"),
                        None,
                        Some("completed"),
                    );
                    accepted_briefs.push(AssistantScoutBrief {
                        index: idx,
                        model: assistant.model_id.clone(),
                        focus_slice: focus_slice.to_owned(),
                        report,
                    });
                }
                _ => {
                    publish_assistant_synthetic_event(
                        session_id,
                        revision,
                        active_step,
                        control,
                        channel,
                        format!(
                            "{prefix}조사 실패·본체 단독 진행 ({})",
                            reason_code.as_deref().unwrap_or("degraded")
                        ),
                        None,
                        Some("failed"),
                    );
                }
            }
        }

        Ok(accepted_briefs)
    }

    #[allow(clippy::too_many_arguments)]
    async fn append_multi_party_steps_fenced(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        steps: &[DiscussionStepWire],
        attrs: &[DiscussionStepAttributionWire],
        phase: DiscussionPhaseKind,
        budget: &DiscussionBudgetStateWire,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let fence = record.run_fence();
        let mut steps_owned = steps.to_vec();
        for step in &mut steps_owned {
            let epoch = attrs
                .iter()
                .find(|a| a.step_index == step.step_index)
                .and_then(|a| epoch_of_phase_id(&a.phase_id))
                .unwrap_or(1);
            label_continuation_epoch_step(step, epoch);
        }
        let attrs_owned = attrs.to_vec();
        let patch = MultiPartyStatePatch {
            current_phase: Some(phase),
            budget: Some(budget.clone()),
            ..MultiPartyStatePatch::default()
        };
        let now_ms = current_millis();
        if let Ok(AttemptMutationOutcome::Applied(updated)) = self
            .with_store(move |store| {
                Ok(store.append_fenced_phase_steps(
                    &fence,
                    &steps_owned,
                    &attrs_owned,
                    &patch,
                    now_ms,
                )?)
            })
            .await
        {
            *record = *updated;
            channel.publish_snapshot(
                self.overlay_runtime_fields(record.response.clone(), Some(record.run_generation)),
            );
            true
        } else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            false
        }
    }

    async fn persist_patch_fenced(
        &self,
        record: &mut StoredDiscussionRecord,
        patch: MultiPartyStatePatch,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> bool {
        let fence = record.run_fence();
        let now_ms = current_millis();
        match self
            .with_store(move |store| {
                Ok(store.persist_multi_party_state_fenced(&fence, &patch, now_ms)?)
            })
            .await
        {
            Ok(AttemptMutationOutcome::Applied(updated)) => {
                *record = *updated;
                channel.publish_snapshot(
                    self.overlay_runtime_fields(
                        record.response.clone(),
                        Some(record.run_generation),
                    ),
                );
                true
            }
            _ => false,
        }
    }

    /// Pause the multi-party run, persisting the in-memory `budget` and `turn_attributions` in the
    /// same store transaction as the pause so spent calls and attempted turns are never lost.
    #[allow(clippy::too_many_arguments)]
    async fn pause_multi_party_review_required(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        pause_reason: &str,
        message: &str,
        budget: &DiscussionBudgetStateWire,
        turn_attributions: &[DiscussionTurnAttributionWire],
        _control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        self.pause_multi_party_with_patch(
            session_id,
            record,
            pause_reason,
            message,
            MultiPartyStatePatch {
                budget: Some(budget.clone()),
                turn_attributions: Some(turn_attributions.to_vec()),
                ..MultiPartyStatePatch::default()
            },
            channel,
        )
        .await;
    }

    /// Pause the multi-party run, writing `patch` (which must carry the in-memory budget and turn
    /// attributions) in the same store transaction as the pause.
    async fn pause_multi_party_with_patch(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        pause_reason: &str,
        message: &str,
        patch: MultiPartyStatePatch,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        warn!(
            session_id,
            phase = ?record.response.current_phase,
            pause_reason,
            message,
            "multi-party discussion paused"
        );
        let fence = record.run_fence();
        let reason_owned = pause_reason.to_owned();
        let msg_owned = message.to_owned();
        let now_ms = current_millis();
        #[cfg(any(test, feature = "test-support"))]
        if self.test_fault_active("fail:participant_pause") {
            return;
        }
        let outcome = self
            .with_store(move |store| {
                Ok(store.record_participant_failures_and_pause(
                    &fence,
                    &[],
                    &reason_owned,
                    &msg_owned,
                    None,
                    Some(&patch),
                    now_ms,
                )?)
            })
            .await;
        let Ok(Some(updated)) = outcome else {
            // Keep the Running slot: the supervisor reconciles this uncertain exit.
            return;
        };
        *record = updated;
        let final_snapshot =
            self.overlay_runtime_fields(record.response.clone(), Some(record.run_generation));
        channel.publish_snapshot(final_snapshot.clone());
        channel.publish_done(DiscussionStreamDoneWire {
            session_id: session_id.to_owned(),
            revision: final_snapshot.revision,
            status: final_snapshot.status,
        });
        self.cleanup_active(session_id, &record.run_fence());
    }
}

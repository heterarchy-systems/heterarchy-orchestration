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
use tracing::warn;
use uuid::Uuid;

use crate::discussion_harness::{
    DiscussionHarnessError, DiscussionHarnessResponse, DiscussionParticipantRole,
};

use super::backoff::{ConnectionBackoffPolicy, compute_next_backoff_random};
use super::handoff::{
    PreparedModeratorPlanHandoff, build_plan_handoff_response, ensure_synthesis_ready,
    non_empty_trimmed, prepare_moderator_plan_handoff, run_moderator_adr_draft,
    run_moderator_compaction, run_moderator_plan_handoff, sanitize_live_event_preview,
};
use super::personas::{self, PersonaRegistryError};
use super::prompt::{
    AssistantScoutBrief, AssistantScoutPromptInput, GateDecision,
    MultiPartyAssistantScoutPromptInput, MultiPartyPromptAssembly, MultiPartyPromptInput,
    PromptBuildInput, assemble_multi_party_prompt_with_bundle, assemble_step_prompt_with_bundle,
    assistant_focus_slice, build_adaptive_round_steps, build_assistant_scout_prompt_with_bundle,
    build_format_repair_prompt, build_human_followup_steps, build_initial_steps,
    build_injected_steering_step, build_multiparty_assistant_scout_prompt_with_bundle,
    derive_session_title, evaluate_assigned_question_obligations,
    evaluate_four_axis_outcome_with_evidence, find_evaded_required_assignments,
    parse_gate_decision, parse_participant_turn_envelope, parse_phase_plan_envelope,
    parse_resolution_draft_envelope, parse_synthesis_envelope, participant_role_label,
    resolve_skills_for_assistant_scout, resolve_skills_for_speaking_seat, should_continue_round,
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
};
use super::wire::{
    CreateDiscussionAdrDraftRequest, CreateDiscussionCompactionRequest, CreateDiscussionRequest,
    DiscussionActiveStepWire, DiscussionAdrDraftResponse, DiscussionAssistantReceiptWire,
    DiscussionAssistantRunStatus, DiscussionBudgetStateWire, DiscussionCompactionItemWire,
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
    DiscussionSeatAssistantSpecWire, DiscussionSeatRole, DiscussionSeatSpecWire,
    DiscussionSessionResponse, DiscussionSessionSummaryWire, DiscussionSkillInstructionWire,
    DiscussionSpecWire, DiscussionStatus, DiscussionStepAttributionWire, DiscussionStepStatus,
    DiscussionStepWire, DiscussionStreamDoneWire, DiscussionStreamLiveEventWire,
    DiscussionStreamSignal, DiscussionTurnAttributionWire, DiscussionTurnWire,
    DiscussionValidationError, ForkDiscussionRequest, MAX_ACTIVE_DISCUSSION_ISSUES,
    MAX_DISCUSSION_ASSISTANTS_PER_SEAT, MAX_LIVE_EVENTS_PER_STEP, ModeratorResolutionDraftEnvelope,
    ModeratorSystemPromptDeleteResponse, ModeratorSystemPromptItemWire, ParticipantTurnEnvelope,
    PlanDiscussionHandoffRequest, ResumeDiscussionRequest, StoredPromptBundleState,
    UpdateDiscussionRequest, UpsertDiscussionPersonaRequest, UpsertModeratorSystemPromptRequest,
    compute_spec_sha256, legacy_models_from_participants, models_contain_retired,
    normalize_create_request, participants_contain_retired, phase_plan_budget_shortfall,
    sha256_hex, validate_adr_draft_request, validate_create_compaction_request,
    validate_fork_request, validate_intervention_request, validate_moderator_prompt_upsert,
    validate_phase_plan_before_dispatch, validate_plan_handoff_request, validate_resume_request,
    validate_session_id, validate_update_request,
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
pub(crate) enum DiscussionError {
    InvalidInput(&'static str),
    UnknownPreset,
    HarnessUnavailable,
    NotFound,
    PersonaNotFound,
    ModeratorPromptNotFound,
    InvalidState,
    /// A previous Runner attempt is still `unknown` after the bounded recovery probe
    /// (runner unreachable or the run is still active), so resuming could duplicate work.
    UnresolvedAttempt,
    ResumeIncompatible {
        code: &'static str,
        message: &'static str,
    },
    Capacity,
    RunnerUnconfigured,
    Unavailable,
}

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
        let _ = self.latest_tx.send(Some(snapshot.clone()));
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
    active: HashMap<String, Arc<ActiveSessionControl>>,
    channels: HashMap<String, Arc<SessionRuntimeChannel>>,
    plan_handoff_tasks: HashMap<u64, JoinHandle<()>>,
    next_plan_handoff_task_id: u64,
}

type ActiveSessionLookup = Option<(
    Arc<ActiveSessionControl>,
    Option<Arc<SessionRuntimeChannel>>,
)>;

pub(crate) struct DiscussionSubscription {
    pub initial: DiscussionSessionResponse,
    pub rx: broadcast::Receiver<DiscussionStreamSignal>,
    pub latest_rx: watch::Receiver<Option<DiscussionSessionResponse>>,
}

/// Drop guard cancelling the attached stream token when an SSE client disconnects.
pub(crate) struct CancelOnDrop(pub(crate) CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub(crate) struct DiscussionPlanHandoffSubscription {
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
pub(crate) struct DiscussionManager {
    data_root: PathBuf,
    store: Arc<Mutex<Option<DiscussionStore>>>,
    coordinator: Arc<Mutex<CoordinatorState>>,
    slots: Arc<Semaphore>,
    plan_handoff_slots: Arc<Semaphore>,
}

impl std::fmt::Debug for DiscussionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiscussionManager")
            .field("data_root", &self.data_root)
            .finish_non_exhaustive()
    }
}

impl DiscussionManager {
    #[must_use]
    pub(crate) fn new(data_root: PathBuf) -> Self {
        Self {
            data_root,
            store: Arc::new(Mutex::new(None)),
            coordinator: Arc::new(Mutex::new(CoordinatorState::default())),
            slots: Arc::new(Semaphore::new(MAX_ACTIVE_DISCUSSIONS)),
            plan_handoff_slots: Arc::new(Semaphore::new(MAX_ACTIVE_PLAN_HANDOFF_STREAMS)),
        }
    }

    /// Initialize durable storage cleanly and reconcile any interrupted `running` rows.
    pub(crate) async fn warm_up(&self) {
        if let Err(error) = self.with_store(|_| Ok(())).await {
            warn!(?error, "discussion manager warmup failed");
        }
    }

    pub(crate) fn stop_admission(&self) {
        if let Ok(mut coord) = self.coordinator.lock() {
            coord.stopping = true;
            coord.shutdown.cancel();
            for control in coord.active.values() {
                control.cancel.cancel();
            }
        }
    }

    pub(crate) async fn drain(&self) {
        self.stop_admission();
        let (active_handles, handoff_handles): (Vec<JoinHandle<()>>, Vec<JoinHandle<()>>) = {
            let Ok(mut coord) = self.coordinator.lock() else {
                return;
            };
            let active = coord
                .active
                .values()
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

    pub(crate) async fn list_personas(
        &self,
    ) -> Result<Vec<DiscussionPersonaItemWire>, DiscussionError> {
        let root = self.data_root.clone();
        tokio::task::spawn_blocking(move || personas::list_personas(&root))
            .await
            .map_err(|_| DiscussionError::Unavailable)?
            .map_err(DiscussionError::from)
    }

    pub(crate) async fn upsert_persona(
        &self,
        request: UpsertDiscussionPersonaRequest,
    ) -> Result<DiscussionPersonaItemWire, DiscussionError> {
        let root = self.data_root.clone();
        tokio::task::spawn_blocking(move || personas::upsert_persona(&root, &request))
            .await
            .map_err(|_| DiscussionError::Unavailable)?
            .map_err(DiscussionError::from)
    }

    pub(crate) async fn delete_persona(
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

    pub(crate) async fn list_moderator_prompts(
        &self,
    ) -> Result<Vec<ModeratorSystemPromptItemWire>, DiscussionError> {
        self.with_store(|store| Ok(store.list_moderator_prompts()?))
            .await
    }

    pub(crate) async fn upsert_moderator_prompt(
        &self,
        request: UpsertModeratorSystemPromptRequest,
    ) -> Result<ModeratorSystemPromptItemWire, DiscussionError> {
        let validated = validate_moderator_prompt_upsert(request)?;
        let now_ms = current_millis();
        self.with_store(move |store| Ok(store.upsert_moderator_prompt(&validated, now_ms)?))
            .await
    }

    pub(crate) async fn delete_moderator_prompt(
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

    pub(crate) async fn list_sessions(
        &self,
        workspace_id: Option<&str>,
    ) -> Result<Vec<DiscussionSessionSummaryWire>, DiscussionError> {
        let ws = workspace_id
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        self.with_store(move |store| Ok(store.list_sessions(ws.as_deref())?))
            .await
    }

    pub(crate) async fn get_session(
        &self,
        session_id: &str,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        let id = session_id.to_owned();
        let record = self
            .with_store(move |store| Ok(store.get_session(&id)?))
            .await?
            .ok_or(DiscussionError::NotFound)?;
        Ok(self.overlay_runtime_fields(record.response))
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) async fn create_and_start(
        &self,
        request: CreateDiscussionRequest,
        harness: DiscussionHarnessResponse,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        let runner_addr = process_runner
            .runner_addr()
            .ok_or(DiscussionError::RunnerUnconfigured)?;
        let normalized_bundle = normalize_create_request(request, &harness)?;
        let normalized = normalized_bundle.request;
        let models = normalized_bundle.models;
        let mut participants = normalized_bundle.participants;
        let budget = normalized_bundle.budget;
        let max_concurrency = normalized_bundle.max_concurrency;
        let max_rounds = normalized_bundle.max_rounds;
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

        let session_id = format!("disc-{}", Uuid::now_v7());
        let request_id = normalized
            .request_id
            .clone()
            .unwrap_or_else(|| format!("req-{}", Uuid::now_v7()));
        let title = derive_session_title(&normalized.goal);
        let (initial_steps, initial_step_attrs) = if multi_party_explicit {
            build_phase1_multi_party_steps(&frozen_spec, &baseline.baseline_id)
        } else {
            (build_initial_steps(&harness, &normalized.goal), Vec::new())
        };

        let frozen_prompt_bundle =
            DiscussionFrozenPromptBundle::capture_current(&harness, None, false, now_ms);
        let permit = self.acquire_run_permit()?;
        let session_id_clone = session_id.clone();
        let preset_id = harness.active_preset_id.clone();
        let harness_version = harness.version.clone();
        let record = self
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
                    round_counter: 1,
                    max_rounds,
                    steps: &initial_steps,
                    now_ms,
                })?;
                let mut step_attrs = initial_step_attrs;
                for attr in &mut step_attrs {
                    if let Some(sid) = created.step_ids.get(attr.step_index) {
                        attr.step_id.clone_from(&sid.0);
                    }
                }
                let patch = MultiPartyStatePatch {
                    spec: Some(frozen_spec),
                    current_phase: Some(DiscussionPhaseKind::Phase1Opening),
                    current_baseline: Some(baseline),
                    budget: Some(budget),
                    step_attributions: (!step_attrs.is_empty()).then_some(step_attrs),
                    prompt_bundle: Some(frozen_prompt_bundle),
                    ..MultiPartyStatePatch::default()
                };
                Ok(store.set_initial_multi_party_state(&session_id_clone, &patch, now_ms)?)
            })
            .await?;

        self.spawn_worker(
            record.clone(),
            harness,
            harness_path,
            process_runner,
            runner_addr,
            0,
            permit,
        )?;

        Ok(self.overlay_runtime_fields(record.response))
    }

    pub(crate) async fn update_metadata(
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
        let snapshot = self.overlay_runtime_fields(record.response);
        self.broadcast_snapshot(&snapshot);
        Ok(snapshot)
    }

    pub(crate) async fn delete_session(
        &self,
        session_id: &str,
        process_runner: &LocalProcessRunner,
    ) -> Result<bool, DiscussionError> {
        validate_session_id(session_id)?;
        let _ = self
            .stop_active_session_only(session_id, process_runner)
            .await;
        let id = session_id.to_owned();
        let deleted = self
            .with_store(move |store| Ok(store.delete_session(&id)?))
            .await?;
        if let Ok(mut coord) = self.coordinator.lock() {
            coord.channels.remove(session_id);
            sweep_idle_channels(&mut coord);
        }
        Ok(deleted)
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) async fn resume_session(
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
        if self.lookup_active(session_id)?.is_some() {
            return Err(DiscussionError::InvalidState);
        }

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
            return Ok(self.overlay_runtime_fields(existing.response));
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

        // Multi-party sessions are phase-driven: a pause after every step completed (moderator
        // parse/validation failure, needs-response, budget wait) must stay resumable because the
        // multi-party loop decides from persisted phase attribution what runs next.
        let is_multi_party =
            !existing.response.step_attributions.is_empty() && existing.response.spec.is_some();
        if !is_multi_party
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
        let resume_outcome = self
            .with_store(move |store| {
                Ok(store.prepare_resume_latest(
                    &sid,
                    new_models.as_ref(),
                    |next_round, max_rounds, start_idx, goal| {
                        build_adaptive_round_steps(
                            &harness_for_store,
                            next_round,
                            max_rounds,
                            start_idx,
                            goal,
                        )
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
            ResumeSessionOutcome::NotFound => return Err(DiscussionError::NotFound),
            ResumeSessionOutcome::UnresolvedAttempt => {
                return Err(DiscussionError::UnresolvedAttempt);
            }
            ResumeSessionOutcome::InvalidState | ResumeSessionOutcome::UnattributedLegacyTurns => {
                return Err(DiscussionError::InvalidState);
            }
        };

        self.spawn_worker(
            updated.clone(),
            harness,
            harness_path,
            process_runner,
            runner_addr,
            authoritative_cursor,
            permit,
        )?;

        let snapshot = self.overlay_runtime_fields(updated.response);
        self.broadcast_snapshot(&snapshot);
        Ok(snapshot)
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) async fn fork_session(
        &self,
        parent_session_id: &str,
        request: ForkDiscussionRequest,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(parent_session_id)?;
        let req = validate_fork_request(request)?;

        let lookup_id = parent_session_id.to_owned();
        let parent = self
            .with_store(move |store| Ok(store.get_session(&lookup_id)?))
            .await?
            .ok_or(DiscussionError::NotFound)?;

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
        let copied_compactions: Vec<DiscussionCompactionItemWire> = parent
            .response
            .compactions
            .iter()
            .filter(|item| item.up_to_turn_seq <= effective_up_to_turn_seq)
            .cloned()
            .collect();

        // The store freezes the effective roster, instructions and copied protocol
        // state in the same transaction as the child. Dispatch receives that record.
        let models = if let Some(participants) = req.participants.as_ref() {
            legacy_models_from_participants(participants)?
        } else {
            req.models
                .clone()
                .unwrap_or_else(|| parent.response.models.clone())
        };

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
        let record = self
            .persist_fork_session(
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
            )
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
            copied_steps.extend(build_human_followup_steps(
                &harness,
                next_round,
                max_rounds,
                resume_index,
                &parent.response.goal,
            ));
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
        let record = self
            .persist_fork_session(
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
            )
            .await?;
        let authoritative_resume_index = record
            .response
            .steps
            .iter()
            .position(|step| step.status != DiscussionStepStatus::Completed)
            .unwrap_or(record.response.steps.len());
        self.spawn_worker(
            record.clone(),
            harness,
            harness_path,
            process_runner,
            runner_addr,
            authoritative_resume_index,
            permit,
        )?;
        Ok(self.overlay_runtime_fields(record.response))
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_fork_session(
        &self,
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
        let child_sid = format!("disc-{}", Uuid::now_v7());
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
                round_counter,
                max_rounds,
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
    /// a boot-qualified attempt from another Runner boot is `Reaped`; for the live instance a
    /// `cancelled=false` answer is `Reaped`; `cancelled=true` is re-probed (bounded) and stays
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

    pub(crate) async fn create_compaction(
        &self,
        session_id: &str,
        request: CreateDiscussionCompactionRequest,
        harness_path: Option<PathBuf>,
        process_runner: &LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        let focus_note = validate_create_compaction_request(request)?;
        if self.lookup_active(session_id)?.is_some() {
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
        let snapshot = self.overlay_runtime_fields(record.response);
        self.broadcast_snapshot(&snapshot);
        Ok(snapshot)
    }

    pub(crate) async fn plan_handoff(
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
            let snapshot = self.overlay_runtime_fields(updated.response);
            self.broadcast_snapshot(&snapshot);
        }
        Ok(())
    }

    pub(crate) async fn start_plan_handoff_stream(
        &self,
        session_id: &str,
        request: PlanDiscussionHandoffRequest,
        harness_path: Option<PathBuf>,
        process_runner: &LocalProcessRunner,
    ) -> Result<DiscussionPlanHandoffSubscription, DiscussionError> {
        validate_session_id(session_id)?;
        let extra = validate_plan_handoff_request(request)?;
        if self.lookup_active(session_id)?.is_some() {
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

    pub(crate) async fn adr_draft(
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

    #[allow(clippy::too_many_lines)]
    pub(crate) async fn submit_intervention(
        &self,
        session_id: &str,
        request: DiscussionInterventionRequest,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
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
        let existing = self.overlay_runtime_fields(existing_record.response.clone());
        if existing.status == DiscussionStatus::Unavailable {
            return Err(DiscussionError::InvalidState);
        }

        // AC19: Check whether a follow-up on a non-running multi-party session exceeds remaining budget.
        // Never auto-increase budget; merge into unstarted waiting Epoch and park in `budget_waiting`
        // with 0 model calls dispatched.
        let budget_insufficient_for_followup = existing.status != DiscussionStatus::Running
            && existing.budget.as_ref().is_some_and(|b| {
                !existing.step_attributions.is_empty() && b.total_calls_used() >= b.total_call_limit
            });

        let is_active = self.lookup_active(session_id)?.is_some();
        let mut prepared_followup: Option<(
            std::net::SocketAddr,
            DiscussionHarnessResponse,
            OwnedSemaphorePermit,
        )> = None;
        if !is_active
            && existing.status != DiscussionStatus::Running
            && !budget_insufficient_for_followup
        {
            if models_contain_retired(&existing.models) {
                return Err(DiscussionError::InvalidInput(
                    "Discussion session uses a retired model; swap seats before running follow-up.",
                ));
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

        match outcome {
            InterventionCommitOutcome::NotFound => Err(DiscussionError::NotFound),
            InterventionCommitOutcome::InvalidState => Err(DiscussionError::InvalidState),
            InterventionCommitOutcome::IdempotentReplay { record } => {
                Ok(self.overlay_runtime_fields(record.response))
            }
            InterventionCommitOutcome::QueuedInCurrentEpoch { record } => {
                let snapshot = self.overlay_runtime_fields(record.response);
                self.broadcast_snapshot(&snapshot);
                Ok(snapshot)
            }
            InterventionCommitOutcome::StartFollowup {
                record,
                resume_index,
            } => {
                if budget_insufficient_for_followup {
                    let n = record
                        .response
                        .spec
                        .as_ref()
                        .map_or(2, |s| u32::try_from(s.debater_count()).unwrap_or(2));
                    let sid_bw = session_id.to_owned();
                    let now_bw = current_millis();
                    let parked = self
                        .with_store(move |store| {
                            Ok(store.mark_budget_waiting(&sid_bw, n + 2, 3 * n + 3, now_bw)?)
                        })
                        .await?
                        .map(|r| r.response)
                        .unwrap_or(record.response);
                    let snapshot = self.overlay_runtime_fields(parked);
                    self.broadcast_snapshot(&snapshot);
                    return Ok(snapshot);
                }
                self.spawn_intervention_followup(
                    *record,
                    resume_index,
                    prepared_followup,
                    harness_path,
                    process_runner,
                )
                .await
            }
            InterventionCommitOutcome::ActivationRequired { record, .. } => {
                if budget_insufficient_for_followup {
                    let n = record
                        .response
                        .spec
                        .as_ref()
                        .map_or(2, |s| u32::try_from(s.debater_count()).unwrap_or(2));
                    let sid_bw = session_id.to_owned();
                    let now_bw = current_millis();
                    let parked = self
                        .with_store(move |store| {
                            Ok(store.mark_budget_waiting(&sid_bw, n + 2, 3 * n + 3, now_bw)?)
                        })
                        .await?
                        .map(|r| r.response)
                        .unwrap_or(record.response);
                    let snapshot = self.overlay_runtime_fields(parked);
                    self.broadcast_snapshot(&snapshot);
                    return Ok(snapshot);
                }
                Box::pin(self.activate_and_spawn_intervention_followup(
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

    async fn spawn_intervention_followup(
        &self,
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
        let snapshot = self.overlay_runtime_fields(record.response.clone());
        self.spawn_worker(
            record,
            harness,
            harness_path,
            process_runner,
            runner_addr,
            resume_index,
            permit,
        )?;
        self.broadcast_snapshot(&snapshot);
        Ok(snapshot)
    }

    async fn activate_and_spawn_intervention_followup(
        &self,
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
        let sid = session_id.to_owned();
        let harness_for_steps = harness.clone();
        let activation = self
            .with_store(move |store| {
                let build_steps = |next_round: u32, new_max: u32, resume_idx: usize, goal: &str| {
                    build_human_followup_steps(
                        &harness_for_steps,
                        next_round,
                        new_max,
                        resume_idx,
                        goal,
                    )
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
                self.spawn_intervention_followup(
                    *record,
                    resume_index,
                    Some((runner_addr, harness, permit)),
                    harness_path,
                    process_runner,
                )
                .await
            }
            RunActivationOutcome::NotFound => Err(DiscussionError::NotFound),
            RunActivationOutcome::UnresolvedAttempt => Err(DiscussionError::UnresolvedAttempt),
            RunActivationOutcome::InvalidState
            | RunActivationOutcome::StaleRevision
            | RunActivationOutcome::UnattributedLegacyTurns => Err(DiscussionError::InvalidState),
        }
    }

    pub(crate) async fn extension_decision(
        &self,
        session_id: &str,
        request: DiscussionExtensionDecisionRequest,
        harness_path: Option<PathBuf>,
        process_runner: LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        if self.lookup_active(session_id)?.is_some() {
            return Err(DiscussionError::InvalidState);
        }
        let existing = self.get_session(session_id).await?;
        if existing.pending_extension.is_none() || existing.status == DiscussionStatus::Running {
            return Err(DiscussionError::InvalidState);
        }
        if request.approve && models_contain_retired(&existing.models) {
            return Err(DiscussionError::InvalidInput(
                "Discussion session uses a retired model; swap seats before extending.",
            ));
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

        let sid = session_id.to_owned();
        let approve = request.approve;
        let extra_rounds = request.extra_rounds.unwrap_or(1).clamp(1, 3);
        let concluded_tag = harness.convergence_gate.concluded_tag.clone();
        let continue_tag = harness.convergence_gate.continue_tag.clone();
        let harness_for_steps = harness.clone();
        let now_ms = current_millis();

        let outcome = self
            .with_store(move |store| {
                Ok(store.apply_extension_decision(ExtensionDecisionParams {
                    session_id: &sid,
                    approve,
                    extra_rounds,
                    concluded_tag: &concluded_tag,
                    continue_tag: &continue_tag,
                    build_extra_steps: |next_round, new_max, resume_idx, goal| {
                        build_adaptive_round_steps(
                            &harness_for_steps,
                            next_round,
                            new_max,
                            resume_idx,
                            goal,
                        )
                    },
                    now_ms,
                })?)
            })
            .await?;

        match outcome {
            ExtensionDecisionOutcome::NotFound => Err(DiscussionError::NotFound),
            ExtensionDecisionOutcome::InvalidState => Err(DiscussionError::InvalidState),
            ExtensionDecisionOutcome::Approved {
                record,
                resume_index,
            } => {
                let Some((runner_addr, permit)) = prepared_run else {
                    return Err(DiscussionError::Unavailable);
                };
                self.spawn_worker(
                    *record.clone(),
                    harness,
                    harness_path,
                    process_runner,
                    runner_addr,
                    resume_index,
                    permit,
                )?;
                let snapshot = self.overlay_runtime_fields(record.response);
                self.broadcast_snapshot(&snapshot);
                Ok(snapshot)
            }
            ExtensionDecisionOutcome::DeclinedCompleted { record } => {
                let snapshot = self.overlay_runtime_fields(record.response);
                self.broadcast_snapshot(&snapshot);
                self.broadcast_done(&snapshot);
                Ok(snapshot)
            }
        }
    }

    pub(crate) async fn stop_session(
        &self,
        session_id: &str,
        process_runner: &LocalProcessRunner,
    ) -> Result<DiscussionSessionResponse, DiscussionError> {
        validate_session_id(session_id)?;
        self.stop_active_session_only(session_id, process_runner)
            .await?;

        for _ in 0..2 {
            let sid = session_id.to_owned();
            let record = self
                .with_store(move |store| Ok(store.get_session(&sid)?))
                .await?
                .ok_or(DiscussionError::NotFound)?;
            if record.response.status != DiscussionStatus::Running {
                return Ok(self.overlay_runtime_fields(record.response));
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
                let snapshot = self.overlay_runtime_fields(updated.response);
                self.broadcast_snapshot(&snapshot);
                self.broadcast_done(&snapshot);
                self.cleanup_active(session_id);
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
        Ok(self.overlay_runtime_fields(final_record.response))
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
            if let Some(control) = coord.active.get(session_id) {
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

    pub(crate) async fn subscribe(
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
            Some(c) if c.revision >= durable.revision => c,
            _ => durable,
        };
        let _ = channel.latest_tx.send(Some(initial.clone()));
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

    fn lookup_active(&self, session_id: &str) -> Result<ActiveSessionLookup, DiscussionError> {
        let Ok(coord) = self.coordinator.lock() else {
            return Err(DiscussionError::Unavailable);
        };
        if coord.stopping {
            return Err(DiscussionError::Unavailable);
        }
        Ok(coord.active.get(session_id).map(|control| {
            let channel = coord.channels.get(session_id).map(Arc::clone);
            (Arc::clone(control), channel)
        }))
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
    ) -> Result<(), DiscussionError> {
        let session_id = record.response.session_id.clone();
        let cancel = CancellationToken::new();
        let control = Arc::new(ActiveSessionControl::new(cancel.clone()));
        let channel = {
            let Ok(mut coord) = self.coordinator.lock() else {
                return Err(DiscussionError::Unavailable);
            };
            if coord.stopping || coord.active.contains_key(&session_id) {
                return Err(DiscussionError::InvalidState);
            }
            coord
                .active
                .insert(session_id.clone(), Arc::clone(&control));
            let ch = coord.channels.entry(session_id.clone()).or_insert_with(|| {
                Arc::new(SessionRuntimeChannel::new(Some(record.response.clone())))
            });
            let _ = ch.latest_tx.send(Some(record.response.clone()));
            Arc::clone(ch)
        };

        let manager = self.clone();
        let control_clone = Arc::clone(&control);
        let handle = tokio::spawn(async move {
            let _permit = permit;
            Box::pin(manager.run_session_loop(
                record,
                harness,
                process_runner,
                runner_addr,
                start_step_index,
                control_clone,
                channel,
            ))
            .await;
        });

        if let Ok(mut task_guard) = control.task.lock() {
            *task_guard = Some(handle);
        }
        Ok(())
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
                let now_ms = current_millis();
                let commit_res = self
                    .with_store(move |store| {
                        Ok(store.finalize_fenced_session(
                            &fence,
                            &concluded_tag,
                            &continue_tag,
                            |round, insert_at, goal| {
                                build_injected_steering_step(
                                    &harness_for_store,
                                    round,
                                    insert_at,
                                    goal,
                                )
                            },
                            |next_round, new_max, start_idx, goal| {
                                build_adaptive_round_steps(
                                    &harness_for_store,
                                    next_round,
                                    new_max,
                                    start_idx,
                                    goal,
                                )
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

            if is_blind_parallel_pair(&record.response.steps, step_cursor) {
                if !self
                    .run_blind_parallel_pair(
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
                step_cursor += 2;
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
        let seat = record.response.models.seat(step.role).clone();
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
        let assistant_briefs = match Self::run_backstage_assistants(
            &self.data_root,
            runner_client,
            process_runner,
            harness,
            record,
            &step,
            &seat,
            &active_step,
            previous_turns,
            control,
            channel,
        )
        .await
        {
            Ok(briefs) => briefs,
            Err(BackstageScoutAbort::Cancelled) => {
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
        };
        let speaker_participant_id =
            participant_id_for_legacy_role(record.response.spec.as_ref(), step.role);
        let speaking_skills =
            scoped_skills_for_speaking_seat(record, speaker_participant_id, Some(step.role));
        let prompt = assemble_step_prompt_with_bundle(
            &PromptBuildInput {
                harness,
                step: &step,
                goal: &record.response.goal,
                workspace_name: record.response.workspace_name.as_deref(),
                workspace_path: record.response.workspace_path.as_deref(),
                participant_id: speaker_participant_id,
                skill_instructions: &speaking_skills,
                personas: &record.response.personas,
                previous_turns,
                assistant_briefs: &assistant_briefs,
                round_counter: record.response.round_counter,
                max_rounds: record.response.max_rounds,
            },
            record.frozen_prompt_bundle(),
        );

        let outcome = self
            .execute_step_with_retry(
                runner_client,
                process_runner,
                harness,
                record,
                &step,
                &step_id,
                runner_instance_id,
                &seat,
                &active_step,
                prompt,
                control,
                channel,
            )
            .await;

        self.finish_single_step_outcome(
            session_id,
            record,
            harness,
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

        if step.convergence_gate
            && should_continue_round(
                &reply_for_gate,
                &harness.convergence_gate.concluded_tag,
                &harness.convergence_gate.continue_tag,
                record.response.round_counter,
                record.response.max_rounds,
            )
        {
            let next_round = record.response.round_counter.saturating_add(1);
            let adaptive = build_adaptive_round_steps(
                harness,
                next_round,
                record.response.max_rounds,
                step_cursor + 1,
                &record.response.goal,
            );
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
            } else {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                return false;
            }
        }

        self.finalize_fenced_after_commit(session_id, record, harness, turn_now, control, channel)
            .await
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
        let commit_res = self
            .with_store(move |store| {
                Ok(store.finalize_fenced_session(
                    &fence,
                    &concluded_tag,
                    &continue_tag,
                    |round, insert_at, goal| {
                        build_injected_steering_step(&harness_for_store, round, insert_at, goal)
                    },
                    |next_round, new_max, start_idx, goal| {
                        build_adaptive_round_steps(
                            &harness_for_store,
                            next_round,
                            new_max,
                            start_idx,
                            goal,
                        )
                    },
                    now_ms,
                )?)
            })
            .await;

        self.handle_step_commit_outcome(session_id, record, commit_res, control, channel)
            .await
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
            Ok(StepCommitOutcome::ContinueRunning(updated)) => {
                *record = *updated;
                channel.publish_snapshot(self.overlay_runtime_fields(record.response.clone()));
                true
            }
            Ok(
                StepCommitOutcome::PausedForExtension(updated)
                | StepCommitOutcome::EpochCompleted(updated),
            ) => {
                *record = *updated;
                let final_snapshot = self.overlay_runtime_fields(record.response.clone());
                channel.publish_snapshot(final_snapshot.clone());
                channel.publish_done(DiscussionStreamDoneWire {
                    session_id: session_id.to_owned(),
                    revision: final_snapshot.revision,
                    status: final_snapshot.status,
                });
                self.cleanup_active(session_id);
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
        if let Ok(mut guard) = control.live_events.lock() {
            guard.clear();
        }
        let fence = record.run_fence();
        let now_ms = current_millis();
        let fallback_msg = "토론 결과의 SQLite 트랜잭션 저장에 실패해 완료 처리를 보류했습니다.";
        if let Ok(Some(updated)) = self
            .with_store(move |store| {
                Ok(store.finish_fenced_run(
                    &fence,
                    DiscussionStatus::Partial,
                    Some(fallback_msg),
                    None,
                    false,
                    now_ms,
                )?)
            })
            .await
        {
            *record = updated;
        } else {
            let sid = session_id.to_owned();
            if let Ok(Some(current)) = self
                .with_store(move |store| Ok(store.get_session(&sid)?))
                .await
            {
                *record = current;
            } else {
                record.response.status = DiscussionStatus::Partial;
                record.response.active_step = None;
                record.response.active_steps.clear();
                record.response.unavailable_message = Some(fallback_msg.to_owned());
            }
        }
        let snapshot = self.overlay_runtime_fields(record.response.clone());
        channel.publish_snapshot(snapshot.clone());
        channel.publish_done(DiscussionStreamDoneWire {
            session_id: session_id.to_owned(),
            revision: snapshot.revision,
            status: snapshot.status,
        });
        self.cleanup_active(session_id);
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_blind_parallel_pair(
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
        let (Some(step0_id), Some(step1_id)) = (
            record.step_ids.get(step_cursor).cloned(),
            record.step_ids.get(step_cursor + 1).cloned(),
        ) else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        };
        let step0 = record.response.steps[step_cursor].clone();
        let step1 = record.response.steps[step_cursor + 1].clone();
        let seat0 = record.response.models.seat(step0.role).clone();
        let seat1 = record.response.models.seat(step1.role).clone();

        let active0 = DiscussionActiveStepWire {
            step_index: step0.step_index,
            role: step0.role,
            model: seat0.model_id.clone(),
            label: step0.short_label.clone(),
            title: step0.title.clone(),
            round: step0.round,
            participant_id: None,
            phase_id: None,
        };
        let active1 = DiscussionActiveStepWire {
            step_index: step1.step_index,
            role: step1.role,
            model: seat1.model_id.clone(),
            label: step1.short_label.clone(),
            title: step1.title.clone(),
            round: step1.round,
            participant_id: None,
            phase_id: None,
        };
        if let Ok(mut guard) = control.live_events.lock() {
            guard.clear();
        }

        if !self
            .mark_step_running_fenced(record, &step0_id, Some(&active0), channel)
            .await
            || !self
                .mark_step_running_fenced(record, &step1_id, Some(&active1), channel)
                .await
        {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return false;
        }

        let (outcome0, outcome1) = tokio::join!(
            self.run_blind_parallel_half(
                runner_client,
                process_runner,
                harness,
                record,
                &step0,
                &step0_id,
                runner_instance_id,
                &seat0,
                &active0,
                control,
                channel,
            ),
            self.run_blind_parallel_half(
                runner_client,
                process_runner,
                harness,
                record,
                &step1,
                &step1_id,
                runner_instance_id,
                &seat1,
                &active1,
                control,
                channel,
            ),
        );

        match (outcome0, outcome1) {
            (StepRunOutcome::Completed(c0), StepRunOutcome::Completed(c1)) => {
                let fence = record.run_fence();
                let turn_now = current_millis();
                let commit_attempt_res = self
                    .with_store(move |store| {
                        let commits = [
                            FencedTurnCommit {
                                attempt: &c0.attempt,
                                turn: NewTurnRecord {
                                    role: DiscussionRole::from(step0.role),
                                    model: &seat0.model_id,
                                    text: &c0.reply,
                                    reasoning_summary: c0.reasoning_summary.as_deref(),
                                    job_id: &c0.run_id,
                                    round_index: step0.round,
                                    step_label: Some(&step0.short_label),
                                    is_steering: step0.is_steering,
                                    events: &c0.events,
                                    latency_ms: Some(c0.latency_ms),
                                    created_at_ms: turn_now,
                                },
                            },
                            FencedTurnCommit {
                                attempt: &c1.attempt,
                                turn: NewTurnRecord {
                                    role: DiscussionRole::from(step1.role),
                                    model: &seat1.model_id,
                                    text: &c1.reply,
                                    reasoning_summary: c1.reasoning_summary.as_deref(),
                                    job_id: &c1.run_id,
                                    round_index: step1.round,
                                    step_label: Some(&step1.short_label),
                                    is_steering: step1.is_steering,
                                    events: &c1.events,
                                    latency_ms: Some(c1.latency_ms),
                                    created_at_ms: turn_now,
                                },
                            },
                        ];
                        Ok(store.commit_step_attempts(&fence, &commits, turn_now)?)
                    })
                    .await;
                if let Ok(AttemptMutationOutcome::Applied(updated)) = commit_attempt_res {
                    *record = *updated;
                    self.finalize_fenced_after_commit(
                        session_id, record, harness, turn_now, control, channel,
                    )
                    .await
                } else {
                    self.abort_on_commit_failure(session_id, record, control, channel)
                        .await;
                    false
                }
            }
            (StepRunOutcome::Completed(c0), other1) => {
                self.commit_completed_blind_half(record, &step0, &seat0.model_id, *c0)
                    .await;
                self.finalize_failed_blind_half(
                    session_id, record, &step1, &step1_id, other1, control, channel,
                )
                .await;
                false
            }
            (other0, StepRunOutcome::Completed(c1)) => {
                self.commit_completed_blind_half(record, &step1, &seat1.model_id, *c1)
                    .await;
                self.finalize_failed_blind_half(
                    session_id, record, &step0, &step0_id, other0, control, channel,
                )
                .await;
                false
            }
            (StepRunOutcome::FenceLost, _) | (_, StepRunOutcome::FenceLost) => {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
                false
            }
            (StepRunOutcome::Cancelled, _) | (_, StepRunOutcome::Cancelled) => {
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
            (other0, other1) => {
                let (quota0, fail0) = unwrap_failure_outcome(other0);
                let (quota1, fail1) = unwrap_failure_outcome(other1);
                let quota_role = if quota0 {
                    Some(step0.role)
                } else if quota1 {
                    Some(step1.role)
                } else {
                    None
                };
                if let Some(f0) = fail0 {
                    let primary_reason = if quota0 {
                        f0.message
                    } else if quota1 {
                        fail1.as_ref().map_or(f0.message, |f| f.message.clone())
                    } else {
                        f0.message
                    };
                    self.mark_step_failed_and_finalize(
                        session_id,
                        record,
                        &[step0_id, step1_id],
                        &primary_reason,
                        quota_role,
                        control,
                        channel,
                    )
                    .await;
                }
                false
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_failed_blind_half(
        &self,
        session_id: &str,
        record: &mut StoredDiscussionRecord,
        failed_step: &DiscussionStepWire,
        failed_step_id: &StepIdentity,
        outcome: StepRunOutcome,
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) {
        match outcome {
            StepRunOutcome::FenceLost => {
                self.abort_on_commit_failure(session_id, record, control, channel)
                    .await;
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
            }
            StepRunOutcome::QuotaExhausted(failure) => {
                self.mark_step_failed_and_finalize(
                    session_id,
                    record,
                    std::slice::from_ref(failed_step_id),
                    &failure.message,
                    Some(failed_step.role),
                    control,
                    channel,
                )
                .await;
            }
            StepRunOutcome::Failed(failure) => {
                self.mark_step_failed_and_finalize(
                    session_id,
                    record,
                    std::slice::from_ref(failed_step_id),
                    &failure.message,
                    None,
                    control,
                    channel,
                )
                .await;
            }
            StepRunOutcome::Completed(_) => {}
        }
    }

    async fn commit_completed_blind_half(
        &self,
        record: &mut StoredDiscussionRecord,
        step: &DiscussionStepWire,
        model_id: &str,
        completed: StepCompletedDetail,
    ) {
        let fence = record.run_fence();
        let role = DiscussionRole::from(step.role);
        let owned_model = model_id.to_owned();
        let step_round = step.round;
        let step_label = step.short_label.clone();
        let is_steering = step.is_steering;
        let now_ms = current_millis();
        if let Ok(AttemptMutationOutcome::Applied(updated)) = self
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
                    created_at_ms: now_ms,
                };
                Ok(store.commit_step_attempts(
                    &fence,
                    &[FencedTurnCommit {
                        attempt: &completed.attempt,
                        turn,
                    }],
                    now_ms,
                )?)
            })
            .await
        {
            *record = *updated;
        }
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
                channel.publish_snapshot(self.overlay_runtime_fields(record.response.clone()));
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
        let assistant_briefs = match Self::run_backstage_assistants(
            &self.data_root,
            runner_client,
            process_runner,
            harness,
            record,
            step,
            seat,
            active_step,
            &[],
            control,
            channel,
        )
        .await
        {
            Ok(briefs) => briefs,
            Err(BackstageScoutAbort::Cancelled) => return StepRunOutcome::Cancelled,
        };
        let speaker_participant_id =
            participant_id_for_legacy_role(record.response.spec.as_ref(), step.role);
        let speaking_skills =
            scoped_skills_for_speaking_seat(record, speaker_participant_id, Some(step.role));
        let prompt = assemble_step_prompt_with_bundle(
            &PromptBuildInput {
                harness,
                step,
                goal: &record.response.goal,
                workspace_name: record.response.workspace_name.as_deref(),
                workspace_path: record.response.workspace_path.as_deref(),
                participant_id: speaker_participant_id,
                skill_instructions: &speaking_skills,
                personas: &record.response.personas,
                previous_turns: &[],
                assistant_briefs: &assistant_briefs,
                round_counter: record.response.round_counter,
                max_rounds: record.response.max_rounds,
            },
            record.frozen_prompt_bundle(),
        );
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

    #[allow(clippy::too_many_arguments)]
    async fn run_backstage_assistants(
        data_root: &Path,
        runner_client: &RunnerHttpClient,
        process_runner: &LocalProcessRunner,
        harness: &DiscussionHarnessResponse,
        record: &StoredDiscussionRecord,
        step: &DiscussionStepWire,
        seat: &DiscussionSeatSpecWire,
        active_step: &DiscussionActiveStepWire,
        previous_turns: &[DiscussionTurnWire],
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> Result<Vec<AssistantScoutBrief>, BackstageScoutAbort> {
        if step.role == DiscussionParticipantRole::Moderator || seat.assistant_count == 0 {
            return Ok(Vec::new());
        }
        let Some(assistant) = seat.assistant.as_ref() else {
            return Ok(Vec::new());
        };
        if control.cancel.is_cancelled() {
            return Err(BackstageScoutAbort::Cancelled);
        }
        let seat_scope = active_step
            .participant_id
            .as_deref()
            .and_then(|pid| record.response.spec.as_ref()?.participant(pid))
            .and_then(|p| p.reference_scope.as_ref());
        let spec_scope = record
            .response
            .spec
            .as_ref()
            .and_then(|s| s.reference_scope.as_ref());
        let verified_cap = match verify_assistant_runner_capability(
            data_root,
            step.role != DiscussionParticipantRole::Moderator,
            assistant,
            record.response.workspace_path.as_deref(),
            seat_scope,
            spec_scope,
            record.response.enable_web_search,
        ) {
            Ok(cap) => cap,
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
                return Ok(Vec::new());
            }
        };
        let total = seat.assistant_count.min(MAX_DISCUSSION_ASSISTANTS_PER_SEAT);
        let scout_timeout_ms = compute_scout_timeout_ms(harness, &assistant.effect);
        let binary_override = resolve_binary_override(process_runner, assistant.provider);
        let binary_override_ref = binary_override.as_deref();
        let verified_cap_ref = &verified_cap;

        let run_slot = |idx: u8| async move {
            if idx > total {
                return None;
            }
            Some(
                Box::pin(Self::run_single_assistant_scout(
                    runner_client,
                    harness,
                    record,
                    step,
                    assistant,
                    verified_cap_ref,
                    binary_override_ref,
                    scout_timeout_ms,
                    idx,
                    total,
                    active_step,
                    previous_turns,
                    control,
                    channel,
                ))
                .await,
            )
        };

        let (o1, o2, o3) = tokio::join!(run_slot(1), run_slot(2), run_slot(3));
        let mut briefs = Vec::with_capacity(usize::from(total));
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
        binary_override: Option<&str>,
        scout_timeout_ms: u64,
        assistant_index: u8,
        assistant_total: u8,
        active_step: &DiscussionActiveStepWire,
        previous_turns: &[DiscussionTurnWire],
        control: &Arc<ActiveSessionControl>,
        channel: &Arc<SessionRuntimeChannel>,
    ) -> SingleScoutOutcome {
        let session_id = record.response.session_id.as_str();
        let revision = record.response.revision;
        let focus_slice = assistant_focus_slice(assistant_index, assistant_total);
        let prefix = format!("[조수 #{assistant_index} · {}] ", assistant.model_id);
        let owner_pid = active_step
            .participant_id
            .as_deref()
            .or_else(|| participant_id_for_legacy_role(record.response.spec.as_ref(), step.role));
        let scout_skills = scoped_skills_for_assistant_scout(record, owner_pid, assistant);
        let prompt = build_assistant_scout_prompt_with_bundle(
            &AssistantScoutPromptInput {
                harness,
                owner_role: step.role,
                step,
                assistant_index,
                assistant_total,
                focus_slice,
                goal: &record.response.goal,
                workspace_name: record.response.workspace_name.as_deref(),
                workspace_path: verified_cap.prompt_workspace_path.as_deref(),
                skill_instructions: &scout_skills,
                previous_turns,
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
                report: report.to_owned(),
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
        let fence = record.run_fence();
        let owned_msg = unavailable_message.map(str::to_owned);
        let now_ms = current_millis();
        if let Ok(Some(updated)) = self
            .with_store(move |store| {
                Ok(store.finish_fenced_run(
                    &fence,
                    status,
                    owned_msg.as_deref(),
                    quota_exhausted_role,
                    stopped_by_user,
                    now_ms,
                )?)
            })
            .await
        {
            *record = updated;
        } else {
            let sid = session_id.to_owned();
            if let Ok(Some(current)) = self
                .with_store(move |store| Ok(store.get_session(&sid)?))
                .await
            {
                *record = current;
            }
        }
        let final_snapshot = self.overlay_runtime_fields(record.response.clone());
        channel.publish_snapshot(final_snapshot.clone());
        channel.publish_done(DiscussionStreamDoneWire {
            session_id: session_id.to_owned(),
            revision: final_snapshot.revision,
            status: final_snapshot.status,
        });
        self.cleanup_active(session_id);
    }

    fn cleanup_active(&self, session_id: &str) {
        if let Ok(mut coord) = self.coordinator.lock() {
            coord.active.remove(session_id);
            if let Some(ch) = coord.channels.get(session_id)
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
    ) -> DiscussionSessionResponse {
        if response.status != DiscussionStatus::Running {
            return response;
        }
        let Ok(coord) = self.coordinator.lock() else {
            return response;
        };
        if let Some(control) = coord.active.get(&response.session_id)
            && let Ok(live) = control.live_events.lock()
        {
            response.live_events.clone_from(&live);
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

    #[cfg(test)]
    pub(super) fn channel_count(&self) -> usize {
        self.coordinator
            .lock()
            .map_or(0, |coord| coord.channels.len())
    }

    async fn with_store<T, F>(&self, operation: F) -> Result<T, DiscussionError>
    where
        T: Send + 'static,
        F: FnOnce(&mut DiscussionStore) -> Result<T, DiscussionError> + Send + 'static,
    {
        let data_root = self.data_root.clone();
        let store_cell = Arc::clone(&self.store);
        let now_ms = current_millis();
        tokio::task::spawn_blocking(move || {
            let mut guard = store_cell
                .lock()
                .map_err(|_| DiscussionError::Unavailable)?;
            if guard.is_none() {
                let opened = DiscussionStore::open(&data_root, now_ms)?;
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

fn sweep_idle_channels(coord: &mut CoordinatorState) {
    let active = &coord.active;
    coord
        .channels
        .retain(|sid, ch| active.contains_key(sid) || ch.sender.receiver_count() > 0);
}

fn is_blind_parallel_pair(steps: &[DiscussionStepWire], cursor: usize) -> bool {
    steps
        .get(cursor)
        .zip(steps.get(cursor + 1))
        .is_some_and(|(first, second)| {
            first.status == DiscussionStepStatus::Pending
                && second.status == DiscussionStepStatus::Pending
                && first.round == 1
                && second.round == 1
                && first.blind_parallel
                && second.blind_parallel
                && first.role != second.role
        })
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
                RunnerClientError::Protocol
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
    current_instance: &str,
    fallback_instance: &str,
) -> bool {
    // A boot-qualified id that differs from the live Runner proves the owning process restarted,
    // so its run cannot still be executing. Fallback ids carry no boot identity: probe instead.
    if attempt.runner_instance_id != current_instance
        && attempt.runner_instance_id != fallback_instance
    {
        return true;
    }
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
        RunnerClientError::Unavailable => "heterarchy-runner 데몬에 연결할 수 없어요.".to_owned(),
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
        RunnerClientError::Unavailable => ("RUNNER_UNAVAILABLE", None),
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
pub(crate) struct AssistantCapabilityDenial {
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
pub(crate) struct VerifiedAssistantCapability {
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
        || lower.contains("/.ssh")
        || lower.contains("/.aws")
        || lower.contains("/.gnupg")
}

/// Verify provider read-only confinement and reference-scope boundaries before dispatching any
/// backstage assistant (`4.2 #4–#5`, `AC05`, `AC09`).
///
/// - Rejects non-debater seats, disallowed assistant models, non-read-only scopes, and forbidden
///   or escaping workspace paths.
/// - Disables `Agy` `read_url(*)` arbitrary outbound URL fetches on backstage scouts because CLI
///   permission globs cannot block SSRF (`169.254.169.254`, `127.0.0.1`) or URL exfiltration.
pub(crate) fn verify_assistant_runner_capability(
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

    let base_ws = session_workspace_path
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(ws) = base_ws
        && is_forbidden_workspace_scope(ws)
    {
        return Err(AssistantCapabilityDenial {
            reason_code: "scope_denied",
            message:
                "허용되지 않은 민감 경로·상위 디렉터리 탈출 경로에서는 조수를 실행하지 않습니다."
                    .to_owned(),
        });
    }

    let effective_ws = if let Some(seat_ws) = seat_scope
        .and_then(|s| s.workspace_path.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if is_forbidden_workspace_scope(seat_ws) {
            return Err(AssistantCapabilityDenial {
                reason_code: "scope_denied",
                message: "좌석 참조 경로가 허용 범위를 벗어났습니다.".to_owned(),
            });
        }
        let Some(room_ws) = base_ws else {
            return Err(AssistantCapabilityDenial {
                reason_code: "scope_denied",
                message: "세션에 연결된 프로젝트 없이 좌석 단독 경로를 열 수 없습니다.".to_owned(),
            });
        };
        if !Path::new(seat_ws).starts_with(Path::new(room_ws)) {
            return Err(AssistantCapabilityDenial {
                reason_code: "scope_denied",
                message: "좌석 참조 경로가 세션 프로젝트 루트 밖을 가리킵니다.".to_owned(),
            });
        }
        Some(seat_ws)
    } else {
        base_ws
    };

    let (confined_cwd, _) = resolve_execution_cwd(data_root, effective_ws);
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
        prompt_workspace_path: effective_ws.map(str::to_owned),
        enable_web_search,
        policy_note,
    })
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

    if !isolated_cwd && let Some(ws) = workspace_path {
        let root = Path::new(ws);
        for candidate in ["AGENTS.md", "GEMINI.md", ".agents/README.md"] {
            let file_path = root.join(candidate);
            if let Ok(contents) = fs::read_to_string(&file_path) {
                auto_instruction_hashes.push(format!("{candidate}:{}", sha256_hex(&contents)));
            }
        }
        if let Ok(head_raw) = fs::read_to_string(root.join(".git/HEAD")) {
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
        DiscussionParticipantRole::A if spec.debater_count() == 2 => spec.debaters().next(),
        DiscussionParticipantRole::B if spec.debater_count() == 2 => spec.debaters().nth(1),
        DiscussionParticipantRole::A | DiscussionParticipantRole::B => None,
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
        for seat in [&record.response.models.a, &record.response.models.b] {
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
        .or(match legacy_role {
            Some(DiscussionParticipantRole::A) => record.response.models.a.assistant.as_ref(),
            Some(DiscussionParticipantRole::B) => record.response.models.b.assistant.as_ref(),
            _ => None,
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
        DiscussionSeatRole::Debater => {
            if debater_idx.is_multiple_of(2) {
                DiscussionParticipantRole::A
            } else {
                DiscussionParticipantRole::B
            }
        }
    }
}

const MP_PHASE2_ID: &str = "epoch-1:phase_2_issue_structuring";
const MP_PHASE3_ID: &str = "epoch-1:phase_3_cross_review";
const MP_EXTRA_REVIEW_ID: &str = "epoch-1:phase_3_extra_cross_review";
const MP_PHASE35_ID: &str = "epoch-1:phase_3_5_resolution_draft";
const MP_PHASE35_R2_ID: &str = "epoch-1:phase_3_5_resolution_draft_r2";
const MP_PHASE4_ID: &str = "epoch-1:phase_4_final_stance";
const MP_PHASE5_ID: &str = "epoch-1:phase_5_synthesis";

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
    let phase_id = "epoch-1:phase_1_opening".to_owned();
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
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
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
        let Some(spec) = record.response.spec.clone() else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return;
        };
        let Some(moderator) = spec.moderator().cloned() else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return;
        };
        let debaters: Vec<DiscussionParticipantSpecWire> = spec.debaters().cloned().collect();
        let Ok(mut budget) = record.response.budget.clone().map_or_else(
            || DiscussionBudgetStateWire::for_debater_count(debaters.len(), None),
            Ok,
        ) else {
            self.abort_on_commit_failure(session_id, record, control, channel)
                .await;
            return;
        };
        // A running session is not waiting for a top-up: a resume without extra budget proceeds
        // on what remains (optional phases degrade), so the waiting marker must not outlive it.
        budget.clear_top_up_wait();
        let baseline = record.response.current_baseline.clone().unwrap_or_else(|| {
            capture_input_baseline(
                &self.data_root,
                &record.response.goal,
                1,
                "epoch-1:phase_1_opening",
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

        if !phase1_indices.is_empty() {
            let phase1_ok = self
                .execute_multi_party_parallel_batch(
                    session_id,
                    record,
                    &spec,
                    &mut budget,
                    &baseline,
                    DiscussionPhaseKind::Phase1Opening,
                    "epoch-1:phase_1_opening",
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
                )
                .await;
            if !phase1_ok {
                return;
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
            return;
        }
        let mut active_issues: Vec<DiscussionIssueWire> = record.response.issues.clone();
        let mut phase_plans: Vec<DiscussionPhasePlanWire> = record.response.phase_plans.clone();
        let later_phases_started = !phase_step_indices(record, MP_PHASE35_ID).is_empty()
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
            return;
        }
        if active_issues.is_empty() && budget.can_dispatch_optional_general(1) {
            let p2_idx = if let Some(idx) = incomplete_tail_step(record, MP_PHASE2_ID) {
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
                    phase_id: MP_PHASE2_ID.to_owned(),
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
                    return;
                }
                record.response.steps.len() - 1
            };
            let max_seq_before_p2 = max_turn_seq(record);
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
                    MP_PHASE2_ID,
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
                        validate_phase_plan_before_dispatch(&spec, &plan, max_seq_before_p2)
                            .map_err(|err| match err {
                                DiscussionValidationError::InvalidInput(reason) => {
                                    reason.to_owned()
                                }
                            })?;
                        Ok((prose, plan))
                    },
                    control,
                    channel,
                )
                .await
            else {
                return;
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

            let plan_wire = DiscussionPhasePlanWire {
                plan_id: format!("plan-{}", Uuid::now_v7()),
                phase_id: MP_PHASE3_ID.to_owned(),
                cycle_index: 1,
                baseline_id: baseline.baseline_id.clone(),
                issues: normalized_issues,
                assignments: parsed_plan.assignments,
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
                let assistant_calls: u32 = phase_plans.last().map_or(0, |plan| {
                    group_plan_assignments(&plan.assignments, None)
                        .1
                        .iter()
                        .filter_map(|(pid, _)| spec.participant(pid))
                        .map(|seat| u32::from(seat.assistant_count))
                        .sum()
                });
                let mut waiting = budget.clone();
                waiting.mark_waiting_for_top_up(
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
                return;
            }
            let _ = self.persist_patch_fenced(record, patch, channel).await;
        }

        // ------------------------------------------------------------------
        // Phase 3: Directed Bundled Cross-Review (ONLY within optional general pool, AC23)
        // ------------------------------------------------------------------
        // Phase 2 never adds Phase 3.5 steps or drafts, so the pre-Phase-2 check still holds.
        if !later_phases_started
            && let Some(cycle1_plan) = phase_plans
                .iter()
                .find(|p| p.phase_id == MP_PHASE3_ID)
                .cloned()
            && !cycle1_plan.assignments.is_empty()
        {
            let (q_map, seats) = group_plan_assignments(&cycle1_plan.assignments, None);
            let started = !phase_step_indices(record, MP_PHASE3_ID).is_empty();
            let needed = u32::try_from(seats.len()).unwrap_or(u32::MAX);
            // AC23: Never touch Closing Reserve (N+1) or protected Phase 3.5 Draft slot (1).
            let resume = if started {
                Some(plan_debater_phase_resume(
                    record,
                    &turn_attributions,
                    MP_PHASE3_ID,
                    true,
                ))
            } else if needed > 0 && budget.can_dispatch_optional_general(needed) {
                Some(DebaterPhaseResume::fresh(seats))
            } else {
                if needed > 0 {
                    reask_skip_reason = Some("budget_insufficient");
                }
                None
            };
            if let Some(resume) = resume
                && !self
                    .run_debater_phase(
                        session_id,
                        record,
                        &spec,
                        &debaters,
                        &mut budget,
                        &baseline,
                        DebaterPhaseRun {
                            phase: DiscussionPhaseKind::Phase3CrossReview,
                            phase_id: MP_PHASE3_ID,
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
                    )
                    .await
            {
                return;
            }
        }

        // ------------------------------------------------------------------
        // Phase 3.5: Provisional ResolutionDraft(issueId, revision) Publication
        // + Bounded 1-Cycle Evaded-Question Re-Ask (`AC13`)
        // ------------------------------------------------------------------
        let mut resolution_drafts = record.response.resolution_drafts.clone();
        // Re-ask decision source: the fresh publication, or the persisted valid Phase 3.5 turn on
        // resume, so the decision is recomputed from the same durable inputs.
        let mut reask_source: Option<ModeratorResolutionDraftEnvelope> = None;
        let p35_slot = incomplete_tail_step(record, MP_PHASE35_ID);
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
                    phase_id: MP_PHASE35_ID.to_owned(),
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
                    return;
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
                    MP_PHASE35_ID,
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
                return;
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
            reask_source = latest_valid_phase_turn_text(record, &turn_attributions, MP_PHASE35_ID)
                .and_then(|text| parse_resolution_draft_envelope(text).ok())
                .map(|(_, env)| env);
        }

        // AC13: Bounded single extra cross-review re-ask cycle for evaded or needs_verification
        // required questions (either explicitly requested by Moderator or server-detected).
        let phase4_started = !phase_step_indices(record, MP_PHASE4_ID).is_empty();
        let mut run_reask_cycle = false;
        if resolution_drafts.is_empty() {
            // Nothing published: Phase 4/5 below record unreviewed issues honestly.
        } else if phase_plans.iter().any(|p| p.phase_id == MP_EXTRA_REVIEW_ID) {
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
                        reask_assignments.push(assign);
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
                }
            }

            if !reask_assignments.is_empty() {
                if budget.extra_review_cycles_used < budget.max_extra_review_cycles {
                    let extra_needed =
                        u32::try_from(group_plan_assignments(&reask_assignments, None).1.len())
                            .unwrap_or(u32::MAX);
                    // Preserve +1 call for the refreshed Phase 3.5 ResolutionDraft without touching
                    // Closing Reserve (N+1).
                    if extra_needed > 0
                        && budget.can_dispatch_optional_general(extra_needed.saturating_add(1))
                    {
                        if !phase4_started {
                            budget.extra_review_cycles_used += 1;
                            phase_plans.push(DiscussionPhasePlanWire {
                                plan_id: format!("plan-reask-{}", Uuid::now_v7()),
                                phase_id: MP_EXTRA_REVIEW_ID.to_owned(),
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
                .find(|p| p.phase_id == MP_EXTRA_REVIEW_ID)
                .cloned()
        {
            let (extra_q_map, extra_seats) =
                group_plan_assignments(&extra_plan.assignments, Some("재질문 1/1"));
            let resume = if phase_step_indices(record, MP_EXTRA_REVIEW_ID).is_empty() {
                DebaterPhaseResume::fresh(extra_seats)
            } else {
                plan_debater_phase_resume(record, &turn_attributions, MP_EXTRA_REVIEW_ID, true)
            };
            if !self
                .run_debater_phase(
                    session_id,
                    record,
                    &spec,
                    &debaters,
                    &mut budget,
                    &baseline,
                    DebaterPhaseRun {
                        phase: DiscussionPhaseKind::Phase3CrossReview,
                        phase_id: MP_EXTRA_REVIEW_ID,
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
                )
                .await
            {
                return;
            }

            // Refreshed Phase 3.5 ResolutionDraft after bounded extra cross-review.
            let r2_done = phase_step_indices(record, MP_PHASE35_R2_ID)
                .last()
                .is_some_and(|&idx| {
                    step_completed(record, idx)
                        && step_has_valid_turn(record, &turn_attributions, idx)
                });
            if !r2_done {
                let p35_r2_idx = if let Some(idx) = incomplete_tail_step(record, MP_PHASE35_R2_ID) {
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
                        phase_id: MP_PHASE35_R2_ID.to_owned(),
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
                        return;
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
                        MP_PHASE35_R2_ID,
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
                    return;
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

        // ------------------------------------------------------------------
        // Phase 4: Final Stance Submission (Closing Reserve N calls — AC02, AC04, AC23)
        // ------------------------------------------------------------------
        let phase5_started = !phase_step_indices(record, MP_PHASE5_ID).is_empty();
        let phase4_baseline = match record.response.current_baseline.clone() {
            Some(current) if phase4_started && current.phase_id == MP_PHASE4_ID => current,
            _ => capture_input_baseline(
                &self.data_root,
                &record.response.goal,
                1,
                MP_PHASE4_ID,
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
                MP_PHASE4_ID,
                false,
            ))
        } else {
            None
        };
        if let Some(resume) = p4_resume
            && !self
                .run_debater_phase(
                    session_id,
                    record,
                    &spec,
                    &debaters,
                    &mut budget,
                    &phase4_baseline,
                    DebaterPhaseRun {
                        phase: DiscussionPhaseKind::Phase4FinalStance,
                        phase_id: MP_PHASE4_ID,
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
                )
                .await
        {
            return;
        }

        // ------------------------------------------------------------------
        // Phase 5: Moderator Synthesis & Machine-Verified 4-Axis Outcome (Closing Reserve 1 call)
        // ------------------------------------------------------------------
        let p5_done = phase_step_indices(record, MP_PHASE5_ID)
            .last()
            .is_some_and(|&idx| {
                step_completed(record, idx) && step_has_valid_turn(record, &turn_attributions, idx)
            });
        if !p5_done {
            let p5_idx = if let Some(idx) = incomplete_tail_step(record, MP_PHASE5_ID) {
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
                    phase_id: MP_PHASE5_ID.to_owned(),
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
                    return;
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
                    MP_PHASE5_ID,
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
                return;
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
            let evidence_receipts = verify_evidence_receipts_from_turns(
                session_id,
                record.response.workspace_path.as_deref(),
                &record.response.turns,
                &turn_attributions,
                &repaired_envelopes,
                current_millis(),
            );
            let outcome_axes = evaluate_four_axis_outcome_with_evidence(
                &spec,
                &resolution_drafts,
                &record.response.final_stances,
                Some(&parsed_synth),
                &record.response.participant_failures,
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
        if still_running {
            // The phase pipeline is finished but finalization left work in `running` (an
            // incomplete step or a queued follow-up). Never exit the worker with the session
            // orphaned as `running`: pause visibly so the operator can resume or fork.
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
        self.execute_multi_party_parallel_batch(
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
        )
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

            join_handles.push(tokio::spawn(async move {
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
            }));
        }

        let mut failures: Vec<DiscussionParticipantFailureWire> = Vec::new();
        let mut new_final_stances: Vec<DiscussionFinalStanceWire> =
            record.response.final_stances.clone();
        let mut cancelled = false;
        let mut fence_lost = false;
        let mut quota_role: Option<DiscussionParticipantRole> = None;

        for handle in join_handles {
            let Ok((step, step_id, participant, active_step, outcome)) = handle.await else {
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
            if let Ok(Some(updated)) = self
                .with_store(move |store| {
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
            {
                *record = updated;
                let snapshot = self.overlay_runtime_fields(record.response.clone());
                channel.publish_snapshot(snapshot.clone());
                channel.publish_done(DiscussionStreamDoneWire {
                    session_id: session_id.to_owned(),
                    revision: snapshot.revision,
                    status: snapshot.status,
                });
                self.cleanup_active(session_id);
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
                    let snapshot = self.overlay_runtime_fields(record.response.clone());
                    channel.publish_snapshot(snapshot.clone());
                    channel.publish_done(DiscussionStreamDoneWire {
                        session_id: session_id.to_owned(),
                        revision: snapshot.revision,
                        status: snapshot.status,
                    });
                    self.cleanup_active(session_id);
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
                                private_report: None,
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
            let report_c = clean_report.clone();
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
                            private_report: report_c.as_deref(),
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
        let steps_owned = steps.to_vec();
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
            channel.publish_snapshot(self.overlay_runtime_fields(record.response.clone()));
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
                channel.publish_snapshot(self.overlay_runtime_fields(record.response.clone()));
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
        if let Ok(Some(updated)) = self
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
            .await
        {
            *record = updated;
        }
        let final_snapshot = self.overlay_runtime_fields(record.response.clone());
        channel.publish_snapshot(final_snapshot.clone());
        channel.publish_done(DiscussionStreamDoneWire {
            session_id: session_id.to_owned(),
            revision: final_snapshot.revision,
            status: final_snapshot.status,
        });
        self.cleanup_active(session_id);
    }
}

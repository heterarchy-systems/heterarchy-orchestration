//! Process-wide autonomous Swarm driver registry and background execution
//! loops (`AUTONOMOUS`, `STAGED_DAG_WAVES`, and `MANUAL_ROSTER`).
//!
//! Each launched or resumed Swarm run executes inside a tracked Tokio task
//! owned by [`SwarmAutonomousDriverRegistry`] with single-flight protection per
//! `swarm_run_id`, cooperative [`CancellationToken`] pause/abort, and zero locks
//! held across `.await`.

pub(crate) mod autonomous;
pub(crate) mod context;
pub(crate) mod staged_waves;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use heterarchy_orchestration_operations::SwarmRunState;
use heterarchy_orchestration_runtime::SwarmRuntimeDispatcher;
use heterarchy_orchestration_runtime::execution_supervisor::LocalProcessRunner;
use heterarchy_orchestration_runtime::swarm_autonomous::CoordinatorSynthesisDisposition;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use crate::ApiError;

const MAX_RETAINED_DRIVER_ENTRIES: usize = 256;
const MAX_RETAINED_LAUNCH_REPLAYS: usize = 512;

/// Live background driver execution state for one Swarm run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwarmDriverStatus {
    Running,
    Paused,
    Idle,
}

impl SwarmDriverStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "RUNNING",
            Self::Paused => "PAUSED",
            Self::Idle => "IDLE",
        }
    }
}

/// Execution style accepted by `POST /v1/workspaces/{workspace_id}/swarms/launch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwarmExecutionStyle {
    Autonomous,
    StagedDagWaves,
    ManualRoster,
}

impl SwarmExecutionStyle {
    /// Parse an optional wire `executionStyle` token, defaulting `None` to `Autonomous`.
    ///
    /// # Errors
    /// Rejects unrecognized execution style tokens.
    pub fn parse_optional(raw: Option<&str>) -> Result<Self, ApiError> {
        match raw.map(str::trim) {
            None | Some("AUTONOMOUS") => Ok(Self::Autonomous),
            Some("STAGED_DAG_WAVES") => Ok(Self::StagedDagWaves),
            Some("MANUAL_ROSTER") => Ok(Self::ManualRoster),
            _ => Err(ApiError::Runtime(
                heterarchy_orchestration_runtime::RuntimeError::InvalidInput,
            )),
        }
    }
}

#[derive(Debug)]
struct SwarmDriverEntry {
    generation: u64,
    status: SwarmDriverStatus,
    terminal_disposition: Option<CoordinatorSynthesisDisposition>,
    cancellation: Option<CancellationToken>,
    completed: Option<Arc<Notify>>,
    touched_order: u64,
}

#[derive(Debug, Default)]
struct RegistryState {
    next_generation: u64,
    next_order: u64,
    runs: BTreeMap<Uuid, SwarmDriverEntry>,
    launch_replays: BTreeMap<(Uuid, Uuid), (Uuid, u64)>,
}

impl RegistryState {
    fn next_order(&mut self) -> u64 {
        self.next_order = self.next_order.saturating_add(1);
        self.next_order
    }

    fn evict_idle_if_needed(&mut self) {
        if self.runs.len() <= MAX_RETAINED_DRIVER_ENTRIES {
            return;
        }
        let oldest_idle = self
            .runs
            .iter()
            .filter(|(_, entry)| {
                entry.status == SwarmDriverStatus::Idle && entry.cancellation.is_none()
            })
            .min_by_key(|(_, entry)| entry.touched_order)
            .map(|(&id, _)| id);
        if let Some(id) = oldest_idle {
            self.runs.remove(&id);
        }
    }

    fn evict_replays_if_needed(&mut self) {
        if self.launch_replays.len() <= MAX_RETAINED_LAUNCH_REPLAYS {
            return;
        }
        let oldest = self
            .launch_replays
            .iter()
            .min_by_key(|(_, (_, order))| *order)
            .map(|(&key, _)| key);
        if let Some(key) = oldest {
            self.launch_replays.remove(&key);
        }
    }
}

/// Process-wide owner of background [`SwarmRunDriver`] tasks, cooperative
/// cancellation tokens, status/disposition projections, and launch replay cache.
#[derive(Debug, Clone)]
pub(crate) struct SwarmAutonomousDriverRegistry {
    accepting: Arc<AtomicBool>,
    state: Arc<Mutex<RegistryState>>,
    tasks: TaskTracker,
}

impl SwarmAutonomousDriverRegistry {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            accepting: Arc::new(AtomicBool::new(true)),
            state: Arc::new(Mutex::new(RegistryState::default())),
            tasks: TaskTracker::new(),
        }
    }

    /// Look up an idempotent `(workspace_id, launch_request_id) -> swarm_run_id` replay entry.
    #[must_use]
    pub(crate) fn lookup_launch_replay(
        &self,
        workspace_id: Uuid,
        request_id: Uuid,
    ) -> Option<Uuid> {
        let guard = self.state.lock().ok()?;
        guard
            .launch_replays
            .get(&(workspace_id, request_id))
            .map(|&(run_id, _)| run_id)
    }

    /// Record `(workspace_id, launch_request_id) -> swarm_run_id` for idempotent replays.
    pub(crate) fn record_launch_replay(
        &self,
        workspace_id: Uuid,
        request_id: Uuid,
        swarm_run_id: Uuid,
    ) {
        if let Ok(mut guard) = self.state.lock() {
            let order = guard.next_order();
            guard
                .launch_replays
                .insert((workspace_id, request_id), (swarm_run_id, order));
            guard.evict_replays_if_needed();
        }
    }

    /// Project the live `(SwarmDriverStatus, Option<CoordinatorSynthesisDisposition>)` from
    /// in-memory driver state without synthesizing a fallback disposition before board tags
    /// are inspected.
    #[must_use]
    pub(crate) fn status_and_disposition(
        &self,
        swarm_run_id: Uuid,
        run_state: SwarmRunState,
    ) -> (SwarmDriverStatus, Option<CoordinatorSynthesisDisposition>) {
        let Ok(guard) = self.state.lock() else {
            return (SwarmDriverStatus::Idle, None);
        };
        let Some(entry) = guard.runs.get(&swarm_run_id) else {
            return (SwarmDriverStatus::Idle, None);
        };
        if entry.status == SwarmDriverStatus::Running {
            return (SwarmDriverStatus::Running, None);
        }
        if run_state.is_terminal() {
            return (SwarmDriverStatus::Idle, entry.terminal_disposition);
        }
        if entry.status == SwarmDriverStatus::Paused {
            return (SwarmDriverStatus::Paused, None);
        }
        (entry.status, entry.terminal_disposition)
    }

    /// Start one single-flight background driver for `swarm_run_id`.
    ///
    /// Returns `Ok(true)` if a fresh driver task was spawned, `Ok(false)` if a
    /// driver for `swarm_run_id` is already `RUNNING` (idempotent no-op).
    ///
    /// # Errors
    /// Returns [`ApiError::Unavailable`] when shutdown admission stop is active
    /// or the registry lock is poisoned.
    pub(crate) fn spawn_driver<F, Fut>(&self, swarm_run_id: Uuid, work: F) -> Result<bool, ApiError>
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: Future<Output = Option<CoordinatorSynthesisDisposition>> + Send + 'static,
    {
        if !self.accepting.load(Ordering::Acquire) {
            return Err(ApiError::Unavailable);
        }
        let (generation, token, completed) = {
            let mut guard = self.state.lock().map_err(|_| ApiError::Unavailable)?;
            if !self.accepting.load(Ordering::Acquire) {
                return Err(ApiError::Unavailable);
            }
            if guard
                .runs
                .get(&swarm_run_id)
                .is_some_and(|entry| entry.status == SwarmDriverStatus::Running)
            {
                return Ok(false);
            }
            guard.next_generation = guard.next_generation.saturating_add(1);
            let generation = guard.next_generation;
            let order = guard.next_order();
            let token = CancellationToken::new();
            let completed = Arc::new(Notify::new());
            guard.runs.insert(
                swarm_run_id,
                SwarmDriverEntry {
                    generation,
                    status: SwarmDriverStatus::Running,
                    terminal_disposition: None,
                    cancellation: Some(token.clone()),
                    completed: Some(Arc::clone(&completed)),
                    touched_order: order,
                },
            );
            guard.evict_idle_if_needed();
            (generation, token, completed)
        };

        let registry_state = Arc::clone(&self.state);
        let _tracked = self.tasks.spawn(async move {
            let mut finish_guard = DriverFinishGuard {
                state: registry_state,
                swarm_run_id,
                generation,
                completed,
                terminal_disposition: None,
            };
            let disposition = work(token).await;
            finish_guard.terminal_disposition = disposition;
            drop(finish_guard);
        });
        Ok(true)
    }

    /// Cooperatively pause an active driver for `swarm_run_id`, cancelling any
    /// in-flight supervised turn so it returns to `WAKE_QUEUED` while keeping
    /// `run.state == ACTIVE` and setting driver status to `PAUSED`.
    pub(crate) async fn pause_driver(
        &self,
        swarm_run_id: Uuid,
        dispatcher: &SwarmRuntimeDispatcher<LocalProcessRunner>,
        wait_budget: Duration,
    ) {
        let (token, completed) = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let order = guard.next_order();
            let entry = guard
                .runs
                .entry(swarm_run_id)
                .or_insert_with(|| SwarmDriverEntry {
                    generation: 0,
                    status: SwarmDriverStatus::Paused,
                    terminal_disposition: None,
                    cancellation: None,
                    completed: None,
                    touched_order: order,
                });
            entry.status = SwarmDriverStatus::Paused;
            entry.touched_order = order;
            (entry.cancellation.clone(), entry.completed.clone())
        };
        if let Some(cancel_token) = token {
            cancel_token.cancel();
        }
        let _ = dispatcher
            .pause_and_wait_inflight_run(swarm_run_id, wait_budget)
            .await;
        if let Some(notify) = completed {
            let _ = tokio::time::timeout(
                wait_budget,
                wait_until_driver_exits(&self.state, swarm_run_id, &notify),
            )
            .await;
        }
    }

    /// Cooperatively cancel and await any active driver and in-flight turns for
    /// an aborted Swarm run, marking driver status `IDLE`.
    pub(crate) async fn cancel_and_wait_driver(
        &self,
        swarm_run_id: Uuid,
        dispatcher: &SwarmRuntimeDispatcher<LocalProcessRunner>,
        wait_budget: Duration,
    ) {
        let (token, completed) = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let order = guard.next_order();
            if let Some(entry) = guard.runs.get_mut(&swarm_run_id) {
                entry.status = SwarmDriverStatus::Idle;
                entry.touched_order = order;
                (entry.cancellation.clone(), entry.completed.clone())
            } else {
                (None, None)
            }
        };
        if let Some(cancel_token) = token {
            cancel_token.cancel();
        }
        let _ = dispatcher
            .cancel_and_wait_inflight_run(swarm_run_id, wait_budget)
            .await;
        if let Some(notify) = completed {
            let _ = tokio::time::timeout(
                wait_budget,
                wait_until_driver_exits(&self.state, swarm_run_id, &notify),
            )
            .await;
        }
    }

    /// Stop admitting new autonomous drivers and signal cancellation for all active drivers.
    pub(crate) fn stop_admission(&self, dispatcher: &SwarmRuntimeDispatcher<LocalProcessRunner>) {
        self.accepting.store(false, Ordering::Release);
        let active: Vec<(Uuid, CancellationToken)> = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut items = Vec::new();
            for (&run_id, entry) in &mut guard.runs {
                if let Some(token) = entry.cancellation.clone() {
                    items.push((run_id, token));
                }
                if entry.status == SwarmDriverStatus::Running {
                    entry.status = SwarmDriverStatus::Idle;
                }
            }
            items
        };
        for (run_id, token) in active {
            token.cancel();
            let _ = dispatcher.cancel_inflight_run(run_id);
        }
    }

    /// Close and await all tracked background autonomous driver tasks during shutdown.
    pub(crate) async fn drain(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }
}

struct DriverFinishGuard {
    state: Arc<Mutex<RegistryState>>,
    swarm_run_id: Uuid,
    generation: u64,
    completed: Arc<Notify>,
    terminal_disposition: Option<CoordinatorSynthesisDisposition>,
}

impl Drop for DriverFinishGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.state.lock() {
            let order = guard.next_order();
            if let Some(entry) = guard.runs.get_mut(&self.swarm_run_id)
                && entry.generation == self.generation
            {
                if entry.status == SwarmDriverStatus::Running {
                    entry.status = SwarmDriverStatus::Idle;
                }
                if let Some(disposition) = self.terminal_disposition {
                    entry.terminal_disposition = Some(disposition);
                }
                entry.cancellation = None;
                entry.completed = None;
                entry.touched_order = order;
            }
        }
        self.completed.notify_waiters();
    }
}

async fn wait_until_driver_exits(
    state: &Arc<Mutex<RegistryState>>,
    swarm_run_id: Uuid,
    notify: &Arc<Notify>,
) {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let still_present = state.lock().is_ok_and(|guard| {
            guard.runs.get(&swarm_run_id).is_some_and(|entry| {
                entry
                    .completed
                    .as_ref()
                    .is_some_and(|active| Arc::ptr_eq(active, notify))
            })
        });
        if !still_present {
            return;
        }
        notified.await;
    }
}
